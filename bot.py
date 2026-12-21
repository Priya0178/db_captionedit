"""Admin-operated Telegram channel caption editor."""

import asyncio
import logging
import math
import os
import time
from pathlib import Path

from dotenv import load_dotenv
from pyrogram import filters, idle
from pyrogram.enums import ParseMode

from editor import Editor, MetadataGate, Paused
from fleet import RECHECK, Fleet, TeamEditor, bot_tokens
from media_pool import WAITS
from plugins.live_status import LiveStatus
from plugins.status_transport import StatusSender
from progress import Store, display

load_dotenv()
logging.basicConfig(level=logging.INFO)
LOG = logging.getLogger('captionbot')
CHANNEL_ID = int(os.environ['CHANNEL_ID'])
ADMINS = [int(x) for x in os.environ['ADMINS'].replace(',', ' ').split()]
if not ADMINS or CHANNEL_ID >= -1000000000000:
    raise ValueError('Set numeric ADMINS and the full Telegram channel ID starting with -100')
DATA_DIR = Path(os.getenv('DATA_DIR', '/data'))
DATA_DIR.mkdir(parents=True, exist_ok=True)
CHUNKS = int(os.getenv('MAX_CHUNKS', '4'))
RETRY_CHUNKS = int(os.getenv('RETRY_MAX_CHUNKS', '8'))
TIMEOUT = int(os.getenv('PROBE_TIMEOUT', '20'))
SESSION_REUSE = os.getenv('MEDIA_SESSION_REUSE', '1').strip()
if SESSION_REUSE not in ('0', '1'):
    raise ValueError('MEDIA_SESSION_REUSE must be 0 or 1')
METADATA_DELAY = float(os.getenv('METADATA_DELAY', '1'))
if not math.isfinite(METADATA_DELAY) or METADATA_DELAY < 0:
    raise ValueError('METADATA_DELAY must be finite and >= 0')
DELAY = float(os.getenv('EDIT_DELAY', '0.4'))
WORKERS = int(os.getenv('PROBE_WORKERS', '4'))
INTERVAL = int(os.getenv('PROGRESS_INTERVAL', '8'))
STATUS_RICH = os.getenv('STATUS_RICH', '1').strip()
if STATUS_RICH not in ('0', '1'):
    raise ValueError('STATUS_RICH must be 0 or 1')
status_sender = StatusSender(os.environ['BOT_TOKEN'].strip() if STATUS_RICH == '1' else None)
if not (
    1 <= CHUNKS <= RETRY_CHUNKS <= 8
    and TIMEOUT >= 1
    and math.isfinite(DELAY)
    and DELAY >= 0
    and 1 <= WORKERS <= 8
    and INTERVAL >= 5
):
    raise ValueError(
        'Check 1 <= MAX_CHUNKS <= RETRY_MAX_CHUNKS <= 8, PROBE_TIMEOUT (>=1), EDIT_DELAY (>=0), '
        'PROBE_WORKERS (1-8) and PROGRESS_INTERVAL (>=5)'
    )
store = Store(DATA_DIR, CHANNEL_ID)
metadata_gate = MetadataGate(store, METADATA_DELAY)
fleet = Fleet(
    bot_tokens(os.environ['BOT_TOKEN'], os.getenv('WORKER_BOT_TOKENS', '')),
    store,
    reuse_media=SESSION_REUSE == '1',
    api_id=int(os.environ['API_ID']),
    api_hash=os.environ['API_HASH'],
    workdir=str(DATA_DIR),
    max_concurrent_transmissions=WORKERS,
    sleep_threshold=0,
)
app = fleet.main.client
admin = filters.private & filters.user(ADMINS)
plain = {'parse_mode': ParseMode.DISABLED, 'disable_web_page_preview': True}
active = None
task = None
final_report = None
HELP = """🎬 Channel caption editor
/preview FIRST_ID LAST_ID — show up to 3 samples
/apply FIRST_ID LAST_ID — scan and replace captions
/bots [VIDEO_ID] — check all bots and optionally read a post without edits
/status — latest saved progress, per-bot stats and links
/issues [task] [page] — open issues for one task
/repair TASK_ID — verify and queue safe repairs for /resume
/recheck TASK_ID — verify failed captions while paused without editing
/retry TASK_ID — recheck all open issues for that task
/retry TASK_ID MESSAGE_ID — recheck just that post
/stop — pause safely
/resume — continue after a pause or restart, or retry failed edits
/status 5 and /resume 5 select task #5.
Use inclusive message IDs, for example /preview 1 20."""


async def cancel_final_report():
    global final_report
    if final_report is not None:
        previous, final_report = final_report, None
        previous.cancel()
        await asyncio.gather(previous, return_exceptions=True)


async def execute(editor, request, job, preview, *, recheck=False):
    global active, final_report
    try:
        await cancel_final_report()
        if recheck:
            status = await request.reply_text(f'Checking Task #{job.id} failures · No channel edits')
            try:
                text = await editor.recheck(job, repair=recheck == 'repair')
            except Paused:
                text = f'Recheck stopped. Saved results are safe. /status {job.id}'
            await status.edit_text(text, **plain)
            return
        if preview:
            status = await request.reply_text('Finding up to 3 video files…')
            try:
                shown = await editor.preview(request, *preview)
                await status.edit_text(f'Preview finished · {shown} samples · No channel edits')
            except Paused:
                await status.edit_text('Preview stopped.')
            return
        live = editor.live = LiveStatus(request, editor, job, INTERVAL, status_sender)
        retry = await live.refresh(initial=True)
        reporter = asyncio.create_task(live.run(retry))
        try:
            await editor.run(job)
            live.finished.set()
            retry = await reporter
            if retry:
                final_report = asyncio.create_task(live.retry_final(retry))
        finally:
            if not reporter.done():
                reporter.cancel()
                await asyncio.gather(reporter, return_exceptions=True)
    except Exception as exc:
        LOG.exception('Command failed')
        if job and (saved := store.load(job.id)).state == 'running':
            saved.state, saved.error = 'paused', type(exc).__name__
            store.save(saved)
        try:
            await request.reply_text(f'{type(exc).__name__} · Check /status and bot logs.')
        except Exception:
            LOG.exception('Failed to send error notice')
    finally:
        active = None


def number(args):
    if not args:
        return None
    if len(args) != 1 or not 1 <= int(args[0]) < 2**63:
        raise ValueError
    return int(args[0])


@app.on_message(
    admin
    & filters.command(
        [
            'preview',
            'apply',
            'resume',
            'status',
            'issues',
            'retry',
            'recheck',
            'repair',
            'stop',
            'start',
            'bots',
        ]
    )
)
async def handle(client, message):
    global active, task
    command, *args = message.command
    command = command.lower()
    if command == 'start':
        return await message.reply_text(HELP, **plain)
    if command == 'bots':
        try:
            mid = number(args)
            if mid and mid >= 2**31:
                raise ValueError
        except ValueError:
            return await message.reply_text('Use /bots or /bots VIDEO_ID.')
        if active or not fleet.ready or fleet.check_lock.locked():
            note = '\nRun the video check when idle.' if mid else ''
            return await message.reply_text(fleet.report() + note, **plain)
        return await message.reply_text(await fleet.check(mid), **plain)
    if command == 'stop':
        if not active:
            return await message.reply_text('No task running. Check /status.')
        active.stop.set()
        return await message.reply_text('Stopping after the current operation. Check /status.')
    if command in ('status', 'resume', 'issues'):
        try:
            if command == 'issues':
                page = number(args[1:]) or 1
                if page > 2**31:
                    raise ValueError
                args = args[:1]
            if command == 'issues' and not args:
                job = active.job if active and active.job else store.latest_created()
            else:
                job = store.load(number(args))
        except ValueError:
            return await message.reply_text(
                'Use /status [task], /resume [task] or /issues [task] [page].'
            )
        if not job:
            return await message.reply_text('No matching task. Use /start for commands.')
        if command == 'issues':
            return await message.reply_text(store.issues(job, page), **plain)
        if command == 'status':
            current = active if active and active.job and active.job.id == job.id else None
            live = getattr(current, 'live', None)
            sender = live.sender if live else status_sender
            text = live.render() if live else current.status() if current else display(job)
            try:
                reply = await sender.send(message, text)
            except WAITS as exc:
                LOG.warning('Manual status FloodWait %ss', exc.value)
                return
            except OSError:
                LOG.warning('Manual status request failed. Check /status again.')
                return
            if live:
                live.follow(message, reply)
            return reply
    if active:
        return await message.reply_text('A task is running. Use /status or /stop.')
    multi = len(fleet.accounts) > 1
    if multi:
        if not fleet.ready or fleet.check_lock.locked():
            return await message.reply_text('Checking bots. Use /bots in a moment.')
        if fleet.main.error == RECHECK and fleet.main.until <= time.time():
            await fleet.check()
            if active or not fleet.ready:
                return await message.reply_text('Check /status before starting a task.')
        if fleet.main.error:
            return await message.reply_text(f'Main bot unavailable ({fleet.main.error}). Check /bots.')
    preview = None
    if command in ('recheck', 'repair'):
        try:
            task_id = number(args)
        except ValueError:
            task_id = None
        if not task_id or not (job := store.load(task_id)):
            return await message.reply_text(f'Use /{command} TASK_ID for an existing task.')
        if job.retry_total or job.state not in ('paused', 'errors'):
            return await message.reply_text('Pause the original task before rechecking.')
        active = Editor(client, store, account=fleet.main)
        active.wait_until = max(active.wait_until, job.wait_until)
        task = asyncio.create_task(execute(active, message, job, None, recheck=command))
        return
    if command == 'retry':
        try:
            if len(args) not in (1, 2):
                raise ValueError
            task_id, mid = number(args[:1]), number(args[1:])
        except ValueError:
            return await message.reply_text('Use /retry TASK_ID or /retry TASK_ID MESSAGE_ID.')
        job = store.load(task_id)
        if not job:
            return await message.reply_text('No matching task in this channel.')
        try:
            store.retry(job, mid)
        except ValueError as exc:
            return await message.reply_text(str(exc), **plain)
    elif command == 'resume':
        if job.state == 'completed':
            hint = f' Use /retry {job.id} for open issues.' if job.issue_count else ''
            return await message.reply_text(f'Already completed · Task #{job.id}.{hint}', **plain)
        store.resume(job)
    else:
        try:
            first, last = map(int, args)
            if not 1 <= first <= last < 2**31:
                raise ValueError
        except ValueError:
            return await message.reply_text('Use /preview FIRST_ID LAST_ID or /apply FIRST_ID LAST_ID')
        if command == 'preview':
            preview, job = (first, last), None
        else:
            previous = store.load()
            if (
                previous
                and previous.state == 'paused'
                and (previous.first, previous.last) == (first, last)
            ):
                return await message.reply_text(f'This range is paused. Use /resume {previous.id}.')
            job = store.create(first, last)
    options = {
        'metadata_gate': metadata_gate,
        'workers': WORKERS,
        'delay': DELAY,
        'chunks': CHUNKS,
        'retry_chunks': RETRY_CHUNKS,
        'timeout': TIMEOUT,
    }
    active = (
        TeamEditor(fleet, store, **options)
        if multi
        else Editor(client, store, account=fleet.main, **options)
    )
    task = asyncio.create_task(execute(active, message, job, preview))


async def main():
    async with app:
        try:
            if app.me.id != fleet.main.bot_id or not app.me.is_bot:
                raise RuntimeError('Main session and BOT_TOKEN belong to different accounts.')
            LOG.info('Media session reuse %s', 'enabled' if SESSION_REUSE == '1' else 'disabled')
            await fleet.start()
            await idle()
        finally:
            fleet.ready = False
            try:
                if active:
                    active.stop.set()
                    try:
                        await asyncio.wait_for(task, 8)
                    except TimeoutError:
                        LOG.info('Shutdown. Check /status on restart.')
            finally:
                await cancel_final_report()
                await fleet.close()


if __name__ == '__main__':
    app.run(main())
