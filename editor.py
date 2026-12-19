"""Scan in batches, prepare captions concurrently and apply them in ID order."""

import asyncio
import logging
import time
from collections import deque

from pyrogram.enums import MessageEntityType, ParseMode
from pyrogram.errors import (
    BadRequest,
    ChannelPrivate,
    ChatAdminRequired,
    FloodWait,
    MessageNotModified,
)
from pyrogram.types import MessageEntity

from metadata import caption_details, format_caption, inspect_media
from progress import display

BATCH = 200
# Reuse metadata across filenames, but rebuild older queued captions without a filename.
DETAILS_PREFIX = 'v2:'
CAPTION_PREFIX = 'v3:'
VIDEO_EXTENSIONS = ('.mkv', '.mp4', '.avi', '.mov', '.webm', '.m4v', '.ts')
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
        (doc.mime_type or '').startswith('video/')
        or (doc.file_name or '').lower().endswith(VIDEO_EXTENSIONS)
    ):
        return doc
    return None


class Paused(Exception):
    pass


class Editor:
    def __init__(self, client, store, *, workers=4, delay=0.4, chunks=4, timeout=20):
        self.client = client
        self.store = store
        self.workers = workers
        self.delay = delay
        self.chunks = chunks
        self.timeout = timeout
        self.stop = asyncio.Event()
        self.job = None
        self.next_edit = 0
        self.wait_until = 0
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
        if self.job:
            self.job.wait_until = self.wait_until
            self.store.save(self.job)

    async def call(self, func, *args, **kwargs):
        """Share Telegram flood waits across the scan, probes and edits."""
        attempt = 0
        while True:
            while self.wait_until > time.time():
                await self.wait(self.wait_until - time.time())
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

    async def messages(self, ids):
        result = await self.call(self.client.get_messages, self.store.channel, ids, replies=0)
        return {m.id: m for m in result if m and not m.empty}

    async def scan(self, job):
        while job.scanning:
            start = job.first + job.scanned
            ids = list(range(start, min(start + BATCH, job.last + 1)))
            messages = await self.messages(ids)
            files = [
                (mid, media.file_unique_id) for mid in ids if (media := video_of(messages.get(mid)))
            ]
            self.store.scanned(job, len(ids), files)
            await asyncio.sleep(0)

    async def details(self, media):
        key = f'{DETAILS_PREFIX}{self.chunks}:{media.file_unique_id}' if media.file_unique_id else None
        if key:
            cached = self.store.cached(key)
            if cached is not None:
                return cached
            if key in self.probing:
                return await self.probing[key]

        async def probe():
            data = await self.call(inspect_media, self.client, media, self.chunks, self.timeout)
            details = caption_details(data)
            if key and details:
                self.store.cache(key, details)
            return details

        if not key:
            return await probe()
        task = self.probing[key] = asyncio.create_task(probe())
        try:
            return await task
        finally:
            self.probing.pop(key, None)

    async def prepare(self, message, uid, target):
        media = video_of(message)
        if not media or media.file_unique_id != uid:
            return None  # Deleted or replaced after the scan.
        if target and target.startswith(CAPTION_PREFIX):
            return target.removeprefix(CAPTION_PREFIX)
        return format_caption(media.file_name, await self.details(media))

    async def edit(self, message, caption):
        if caption is None:
            return 'skipped'
        bold = bold_caption(caption)
        if message.caption == caption and any(
            e.type == bold.type and e.offset == 0 and e.length == bold.length
            for e in message.caption_entities or []
        ):
            return 'unchanged'
        await self.wait(self.next_edit - time.monotonic())
        self.store.prepare(self.job, message, CAPTION_PREFIX + caption)

        async def send():
            self.next_edit = time.monotonic() + self.delay
            return await message.edit_caption(
                caption,
                parse_mode=ParseMode.DISABLED,
                caption_entities=[bold],
                reply_markup=message.reply_markup,
            )

        try:
            await self.call(send)
        except MessageNotModified:
            return 'unchanged'
        return 'edited'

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
            while pending:
                self.check_stop()
                mid, task = pending.popleft()
                caption = await task
                self.check_stop()
                schedule()
                try:
                    result = await self.edit(messages.get(mid), caption)
                except (ChannelPrivate, ChatAdminRequired):
                    raise
                except BadRequest as exc:
                    LOG.warning('Edit failed on %s: %s', mid, type(exc).__name__)
                    self.store.finish(self.job, mid, 'failed', type(exc).__name__)
                else:
                    self.store.finish(self.job, mid, result)
                await asyncio.sleep(0)
        finally:
            for _, task in pending:
                task.cancel()
            await asyncio.gather(*(task for _, task in pending), return_exceptions=True)

    def start_phase(self):
        self.since = time.monotonic()
        self.baseline = self.job.scanned if self.job.scanning else self.job.processed

    def status(self):
        job = self.job
        count = job.scanned if job.scanning else job.processed
        elapsed = time.monotonic() - self.since
        return display(job, (count - self.baseline) / elapsed if elapsed > 0 else 0)

    async def run(self, job):
        self.job = job
        self.wait_until = job.wait_until
        self.start_phase()
        try:
            await self.scan(job)
            self.start_phase()
            while rows := self.store.batch(job, BATCH):
                await self.edit_batch(rows)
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
