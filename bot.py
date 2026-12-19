"""Admin-operated Telegram channel caption editor."""
import asyncio
import logging
import os
import sqlite3
from pathlib import Path

from dotenv import load_dotenv
from pyrogram import Client, filters
from pyrogram.enums import ParseMode
from pyrogram.errors import FloodWait, MessageNotModified
from metadata import inspect_media, make_caption

load_dotenv()
logging.basicConfig(level=logging.INFO)
LOG = logging.getLogger('captionbot')
API_ID = int(os.environ['API_ID'])
API_HASH = os.environ['API_HASH']
BOT_TOKEN = os.environ['BOT_TOKEN']
CHANNEL_ID = int(os.environ['CHANNEL_ID'])
ADMINS = [int(x) for x in os.environ['ADMINS'].replace(',', ' ').split()]
if not ADMINS:
    raise ValueError('ADMINS must contain at least one Telegram user ID')
DATA_DIR = Path(os.getenv('DATA_DIR', '/data'))
DATA_DIR.mkdir(parents=True, exist_ok=True)
MAX_CHUNKS = int(os.getenv('MAX_CHUNKS', '4'))
TIMEOUT = int(os.getenv('PROBE_TIMEOUT', '20'))
DELAY = float(os.getenv('EDIT_DELAY', '1'))
if not 1 <= MAX_CHUNKS <= 8 or TIMEOUT < 1 or DELAY < 0:
    raise ValueError('Set MAX_CHUNKS to 1-8, PROBE_TIMEOUT >= 1 and EDIT_DELAY >= 0')
db = sqlite3.connect(DATA_DIR / 'captions.sqlite3')
db.execute('CREATE TABLE IF NOT EXISTS backups (chat_id INTEGER, message_id INTEGER, caption TEXT, entities TEXT, PRIMARY KEY(chat_id, message_id))')
db.commit()
app = Client('captionbot', api_id=API_ID, api_hash=API_HASH, bot_token=BOT_TOKEN, workdir=str(DATA_DIR))
lock = asyncio.Lock()
stop_requested = False


def backup(message):
    # Preserve original text and entity offsets for manual recovery.
    entities = getattr(message, 'caption_entities', None) or []
    import json
    saved = json.dumps([{'type': str(e.type), 'offset': e.offset, 'length': e.length, 'url': getattr(e, 'url', None)} for e in entities], ensure_ascii=False)
    db.execute('INSERT OR IGNORE INTO backups VALUES (?,?,?,?)', (message.chat.id, message.id, str(message.caption) if message.caption is not None else None, saved))
    db.commit()


async def process(client, request, first, last, apply):
    global stop_requested
    stop_requested = False
    count = {'seen': 0, 'video': 0, 'edited': 0, 'unchanged': 0, 'failed': 0}
    status = await request.reply_text('Starting scan...')
    for start in range(first, last + 1, 100):
        if stop_requested:
            break
        ids = list(range(start, min(start + 99, last) + 1))
        try:
            messages = await client.get_messages(CHANNEL_ID, ids)
        except FloodWait as exc:
            await asyncio.sleep(exc.value)
            messages = await client.get_messages(CHANNEL_ID, ids)
        except Exception:
            LOG.exception('Could not read message batch %s-%s', ids[0], ids[-1])
            count['failed'] += len(ids)
            continue
        for message in messages:
            if stop_requested:
                break
            count['seen'] += 1
            if not message or message.empty:
                continue
            media = message.video or message.document
            if not media:
                continue
            mime = getattr(media, 'mime_type', '') or ''
            name = getattr(media, 'file_name', '') or ''
            if not message.video and not (mime.startswith('video/') or name.lower().endswith(('.mkv', '.mp4', '.avi', '.mov', '.webm', '.m4v', '.ts'))):
                continue
            count['video'] += 1
            try:
                data = await inspect_media(client, media, MAX_CHUNKS, TIMEOUT)
                caption = make_caption(name, data)
                if apply:
                    backup(message)
                    try:
                        await message.edit_caption(caption, parse_mode=ParseMode.DISABLED, reply_markup=message.reply_markup)
                        count['edited'] += 1
                    except MessageNotModified:
                        count['unchanged'] += 1
                    except FloodWait as exc:
                        await asyncio.sleep(exc.value)
                        await message.edit_caption(caption, parse_mode=ParseMode.DISABLED, reply_markup=message.reply_markup)
                        count['edited'] += 1
                    await asyncio.sleep(DELAY)
                else:
                    if count['video'] <= 3:
                        await request.reply_text(f'Message {message.id}\n\n{caption}', parse_mode=ParseMode.DISABLED)
            except Exception:
                count['failed'] += 1
                LOG.exception('Failed on message %s', message.id)
            if count['seen'] % 100 == 0:
                try:
                    await status.edit_text('Scanning... ' + str(count))
                except Exception:
                    LOG.warning('Could not update progress message')
    await status.edit_text(('Stopped. ' if stop_requested else 'Finished. ') + str(count))


@app.on_message(filters.private & filters.user(ADMINS) & filters.command(['preview', 'apply']))
async def handle(client, message):
    if len(message.command) != 3:
        return await message.reply_text('Use /preview FIRST_ID LAST_ID or /apply FIRST_ID LAST_ID')
    try:
        first, last = map(int, message.command[1:])
        if first < 1 or last < first:
            raise ValueError()
    except ValueError:
        return await message.reply_text('Please provide a valid positive message ID range.')
    if lock.locked():
        return await message.reply_text('A scan is already running. Use /stop to stop it.')
    async with lock:
        await process(client, message, first, last, message.command[0].lower() == 'apply')


@app.on_message(filters.private & filters.user(ADMINS) & filters.command('stop'))
async def stop(client, message):
    global stop_requested
    stop_requested = True
    await message.reply_text('Stopping after the current file.')


@app.on_message(filters.private & filters.user(ADMINS) & filters.command('start'))
async def start(client, message):
    await message.reply_text('Use /preview FIRST_ID LAST_ID to inspect the first three proposed captions. Use /apply FIRST_ID LAST_ID to edit captions. Use /stop to stop after the current file.')


if __name__ == '__main__':
    app.run()
