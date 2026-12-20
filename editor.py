"""Scan in batches, prepare captions concurrently and verify captions in each batch."""

import asyncio
import logging
import time
from collections import deque
from dataclasses import dataclass

from pyrogram.enums import MessageEntityType, ParseMode
from pyrogram.errors import (
    BadRequest,
    ChannelPrivate,
    ChatAdminRequired,
    FloodWait,
    MessageNotModified,
)
from pyrogram.types import Message, MessageEntity

from metadata import cached_quality, caption_details, format_caption, inspect_media
from progress import display

BATCH = 200
VERIFY_BATCH = 10
# Old cached heights can be relabelled. Rebuild queued captions made before the change.
DETAILS_PREFIX = 'v2:'
CAPTION_PREFIX = 'v5:'
VIDEO_EXTENSIONS = ('.mkv', '.mp4', '.avi', '.mov', '.webm', '.m4v', '.ts')
VIDEO_CONTAINERS = {'matroska', 'webm', 'mov', 'mp4', 'avi', 'mpeg', 'mpegts', 'flv', 'asf', 'ogg'}
LOG = logging.getLogger(__name__)


def bold_caption(text, prefix=''):
    # Telegram entity offsets and lengths count UTF-16 units, including both halves of emoji.
    return MessageEntity(
        type=MessageEntityType.BOLD,
        offset=len(prefix.encode('utf-16-le')) // 2,
        length=len(text.encode('utf-16-le')) // 2,
    )


def video_of(message):
    if not message or message.empty:
        return None
    if message.video:
        return message.video
    doc = message.document
    if doc and (
        (doc.mime_type or '').strip().lower().startswith('video/')
        or (doc.file_name or '').strip().lower().endswith(VIDEO_EXTENSIONS)
    ):
        return doc
    return None


def matches(message, caption):
    if message.caption != caption:
        return False
    length = len(caption.encode('utf-16-le')) // 2
    return any(
        e.type == MessageEntityType.BOLD and e.offset == 0 and e.length == length
        for e in message.caption_entities or []
    )


@dataclass
class Edit:
    mid: int
    message: Message | None
    caption: str | None
    outcome: str = ''
    reason: str | None = None


class Paused(Exception):
    pass


class Editor:
    def __init__(self, client, store, *, workers=4, delay=0.4, chunks=4, timeout=20, account=None):
        self.client = client
        self.store = store
        self.workers = workers
        self.delay = delay
        self.chunks = chunks
        self.timeout = timeout
        self.stop = asyncio.Event()
        self.job = None
        self.next_edit = 0
        self.account = account
        self.wait_until = account.until if account else 0
        self.stats = None
        self.probing = {}

    def check_stop(self):
        if self.stop.is_set():
            raise Paused

    async def wait(self, seconds):
        self.check_stop()
        if seconds > 0:
            try:
                await asyncio.wait_for(self.stop.wait(), seconds)
            except TimeoutError:
                return
            raise Paused

    def cooldown(self, seconds):
        self.wait_until = max(self.wait_until, time.time() + seconds + 1)
        if self.account:
            self.account.defer(self.wait_until)
            if self.stats is not None:
                self.stats['until'] = self.wait_until
                self.stats['floods'] += 1
        elif self.job:
            self.job.wait_until = self.wait_until
        if self.job:
            self.store.save(self.job)

    async def call(self, func, *args, confirming=False, **kwargs):
        """Share Telegram flood waits across the scan, probes and edits."""
        attempt = 0
        while True:
            while self.wait_until > time.time():
                await self.wait(self.wait_until - time.time())
            if not confirming:
                self.check_stop()
            try:
                return await func(*args, **kwargs)
            except FloodWait as exc:
                self.cooldown(exc.value)
            except OSError:
                if attempt == 3:
                    raise
                await self.wait(2**attempt)
                attempt += 1

    async def read_posts(self, ids, *, confirming=False):
        return await self.call(
            self.client.get_messages, self.store.channel, ids, replies=0, confirming=confirming
        )

    async def messages(self, ids, *, confirming=False, scan_read=None):
        # Never discard the good results of a partial batch. Re-read only missing IDs.
        found = {}
        missing = ids
        for attempt in range(3):
            if scan_read:
                result = await scan_read(missing, attempt)
            else:
                result = await self.read_posts(missing, confirming=confirming)
            found.update((m.id, m) for m in result if m and not m.empty)
            missing = [mid for mid in missing if mid not in found]
            if not missing or (confirming and self.stop.is_set()):
                break
            if attempt == 1:
                await self.wait(0.25)
        return found

    async def scan_window(self, start, last):
        ids = list(range(start, min(start + BATCH, last + 1)))
        return ids, await self.messages(ids)

    async def scan(self, job):
        while job.scanning:
            self.check_stop()
            ids, messages = await self.scan_window(job.first + job.scanned, job.last)
            files = [
                (mid, media.file_unique_id) for mid in ids if (media := video_of(messages.get(mid)))
            ]
            unavailable = [mid for mid in ids if mid not in messages]
            other_docs = [
                mid
                for mid in ids
                if (msg := messages.get(mid)) and not msg.video and msg.document and not video_of(msg)
            ]
            self.store.scanned(job, len(ids), files, unavailable, other_docs)
            await asyncio.sleep(0)

    async def details(self, media, *, refresh=False):
        key = f'{DETAILS_PREFIX}{self.chunks}:{media.file_unique_id}' if media.file_unique_id else None
        if key:
            cached = self.store.cached(key)
            if cached is not None and not refresh:
                return cached_quality(cached)
            if key in self.probing:
                return await self.probing[key]

        async def probe():
            data = await self.call(inspect_media, self.client, media, self.chunks, self.timeout)
            details = caption_details(data)
            if key and details:
                self.store.cache(key, details)
            if not details and key and cached:
                return cached_quality(cached)
            return details

        if not key:
            return await probe()
        task = self.probing[key] = asyncio.create_task(probe())
        try:
            return await task
        finally:
            self.probing.pop(key, None)

    def edit_media(self, message):
        if not message:
            return None
        # A single-post retry can inspect an otherwise unrecognized document.
        if self.job.retry_mid == message.id and message.document:
            return message.document
        return video_of(message)

    async def prepare(self, message, uid, target):
        media = self.edit_media(message)
        if not media:
            return None
        if not video_of(message):
            data = await self.call(inspect_media, self.client, media, self.chunks, self.timeout)
            containers = ((data.get('format') or {}).get('format_name') or '').split(',')
            details = caption_details(data)
            if details and VIDEO_CONTAINERS.intersection(containers):
                return format_caption(media.file_name, details)
            return None
        if self.job.retry_total:
            # A named post explicitly targets its current video. Bulk retry respects known media IDs.
            if self.job.retry_mid is None and uid and media.file_unique_id != uid:
                return None
            return format_caption(media.file_name, await self.details(media, refresh=True))
        if media.file_unique_id != uid:
            return None  # Replaced after the scan.
        if target and target.startswith(CAPTION_PREFIX):
            return target.removeprefix(CAPTION_PREFIX)
        return format_caption(media.file_name, await self.details(media))

    async def send(self, edit):
        message, caption = edit.message, edit.caption
        if message is None:
            edit.outcome, edit.reason = 'failed', 'Unavailable after scan'
            return
        if caption is None:
            edit.outcome, edit.reason = 'skipped', 'Media changed after scan'
            if self.job.retry_total:
                edit.reason = (
                    'Media changed, review before individual retry'
                    if video_of(message)
                    else 'No eligible video found'
                )
            return
        if matches(message, caption):
            edit.outcome = 'unchanged'
            return
        await self.wait(self.next_edit - time.monotonic())
        self.store.prepare(self.job, message, CAPTION_PREFIX + caption)

        async def submit():
            self.next_edit = time.monotonic() + self.delay
            try:
                await message.edit_caption(
                    caption,
                    parse_mode=ParseMode.DISABLED,
                    caption_entities=[bold_caption(caption)],
                    reply_markup=message.reply_markup,
                )
            except OSError:
                # A lost response may mean the edit already landed. Verify before any resend.
                LOG.warning('No edit response on %s, checking channel', edit.mid)

        try:
            await self.call(submit)
            edit.outcome = 'sent'
        except MessageNotModified:
            edit.outcome = 'not_modified'
        except (ChannelPrivate, ChatAdminRequired):
            raise
        except BadRequest as exc:
            LOG.warning('Edit failed on %s: %s', edit.mid, type(exc).__name__)
            edit.outcome, edit.reason = 'failed', type(exc).__name__

    async def verify(self, edits):
        """Count edits only after a fresh channel read. Keep the queue intact until then."""
        pending = [edit for edit in edits if edit.outcome in ('sent', 'not_modified')]
        for attempt in range(2):
            if not pending:
                break
            posts = await self.messages([edit.mid for edit in pending], confirming=True)
            retry = []
            for edit in pending:
                current = posts.get(edit.mid)
                media = self.edit_media(current)
                if current is None:
                    edit.outcome, edit.reason = 'failed', 'Could not verify edit'
                elif not media or media.file_unique_id != self.edit_media(edit.message).file_unique_id:
                    edit.outcome, edit.reason = 'skipped', 'Media replaced during edit'
                elif matches(current, edit.caption):
                    edit.outcome = 'edited' if edit.outcome == 'sent' else 'unchanged'
                elif current.caption != edit.message.caption and current.caption != edit.caption:
                    # Another admin changed this post. Never overwrite that change on an automatic retry.
                    edit.outcome, edit.reason = 'failed', 'Caption changed during edit'
                elif attempt or self.stop.is_set():
                    edit.outcome, edit.reason = 'failed', 'Caption or bold formatting not confirmed'
                else:
                    edit.message = current
                    await self.send(edit)
                    if edit.outcome in ('sent', 'not_modified'):
                        retry.append(edit)
            pending = retry

        for edit in edits:
            filename_only = edit.outcome in ('edited', 'unchanged') and edit.caption == format_caption(
                self.edit_media(edit.message).file_name, ''
            )
            if self.stats is not None:
                self.stats['checked'] += 1
                self.stats['edited'] += int(edit.outcome == 'edited')
                self.stats['last_id'] = edit.mid
            self.store.finish(self.job, edit.mid, edit.outcome, edit.reason, filename_only)

    async def edit_batch(self, rows):
        messages = await self.messages([row[0] for row in rows])
        pending = deque()
        iterator = iter(rows)

        def schedule():
            row = next(iterator, None)
            if row:
                mid, uid, target = row
                task = asyncio.create_task(self.prepare(messages.get(mid), uid, target))
                pending.append((mid, task))

        try:
            for _ in range(min(len(rows), self.workers)):
                schedule()
            staged = []
            last_check = time.monotonic()
            while pending:
                try:
                    self.check_stop()
                    mid, task = pending.popleft()
                    caption = await task
                    self.check_stop()
                    schedule()
                    edit = Edit(mid, messages.get(mid), caption)
                    await self.send(edit)
                    staged.append(edit)
                except Paused:
                    if staged:
                        await self.verify(staged)
                    raise
                if len(staged) >= VERIFY_BATCH or not pending or time.monotonic() - last_check >= 4:
                    await self.verify(staged)
                    staged.clear()
                    last_check = time.monotonic()
                await asyncio.sleep(0)
        finally:
            for _, task in pending:
                task.cancel()
            await asyncio.gather(*(task for _, task in pending), return_exceptions=True)

    def start_phase(self):
        self.since = time.monotonic()
        self.baseline = self.job.progress[0]

    def status(self):
        job = self.job
        count = job.progress[0]
        elapsed = time.monotonic() - self.since
        return display(job, (count - self.baseline) / elapsed if elapsed > 0 else 0)

    async def process_queue(self, job):
        while rows := self.store.batch(job, BATCH):
            await self.edit_batch(rows)

    async def run(self, job):
        self.job = job
        self.wait_until = max(self.wait_until, job.wait_until)
        self.start_phase()
        try:
            await self.scan(job)
            self.start_phase()
            await self.process_queue(job)
            if job.progress[0] != job.progress[1]:
                raise RuntimeError('Queue still has unfinished work')
            job.state = 'errors' if job.failed else 'completed'
        except Paused:
            job.state = 'paused'
        except asyncio.CancelledError:
            job.state = 'paused'
            raise
        except Exception as exc:
            LOG.exception('Task %s paused', job.id)
            # Reload the last commit if a database write or network call failed.
            self.job = job = self.store.load(job.id)
            job.state, job.error = 'paused', type(exc).__name__
        finally:
            self.store.save(job)

    async def preview(self, request, first, last):
        shown = 0
        for start in range(first, last + 1, BATCH):
            ids = list(range(start, min(start + BATCH, last + 1)))
            messages = await self.messages(ids)
            for mid in ids:
                if media := video_of(messages.get(mid)):
                    self.check_stop()
                    caption = format_caption(media.file_name, await self.details(media))
                    prefix = f'Message {mid}\n\n'
                    await self.call(
                        request.reply_text,
                        prefix + caption,
                        parse_mode=ParseMode.DISABLED,
                        entities=[bold_caption(caption, prefix)],
                    )
                    shown += 1
                    if shown == 3:
                        return shown
        return shown
