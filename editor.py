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
    FileReferenceEmpty,
    FileReferenceExpired,
    FileReferenceInvalid,
    InternalServerError,
    MessageNotModified,
)
from pyrogram.types import Message, MessageEntity

from media_pool import WAITS, MediaReadError, rpc_name
from plugins.metadata import (
    CHUNK,
    cached_quality,
    caption_details,
    format_caption,
    inspect_media,
)
from progress import display

BATCH = 200
VERIFY_BATCH = 10
RECOVERY_PROBES = 50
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
    # Telegram may split bold spans around links and line breaks. Only whitespace
    # may remain unstyled. Entity offsets use UTF-16 units, including for emoji.
    spans = sorted(
        (e.offset, e.offset + e.length)
        for e in message.caption_entities or []
        if e.type == MessageEntityType.BOLD
    )
    if not spans:
        return False
    raw = caption.encode('utf-16-le')
    end = 0
    for start, stop in spans:
        if start < 0 or stop <= start or 2 * stop > len(raw):
            return False
        if start > end and raw[2 * end : 2 * start].decode('utf-16-le', 'replace').strip():
            return False
        end = max(end, stop)
    return not raw[2 * end :].decode('utf-16-le', 'replace').strip()


@dataclass
class Edit:
    mid: int
    message: Message | None
    caption: str | None
    outcome: str = ''
    reason: str | None = None


@dataclass
class Pace:
    gap: float
    last_flood: float = 0
    strikes: int = 0
    clean: int = 0
    last: float = float('-inf')


class MetadataGate:
    """Fair shared chunk spacing with independent account cooldowns."""

    def __init__(self, store, delay):
        self.store = store
        self.base = delay
        self.lock = asyncio.Lock()
        self.states = {
            bot: Pace(max(delay, gap), when, strikes)
            for bot, gap, when, strikes in store.db.execute(
                'SELECT bot, spacing, flooded, strikes FROM metadata_pacing WHERE channel=?',
                (store.channel,),
            )
        }
        # Older releases saved each affected account deadline in bot_waits too.
        # Preserve previous spacing without copying one account's wait to other bots.
        if -1 not in self.states:
            row = store.db.execute(
                'SELECT spacing FROM metadata_limits WHERE channel=?', (store.channel,)
            ).fetchone()
            self.states[-1] = Pace(max(delay, row[0]) if row else delay)
        self.shared = self.states[-1]

    def state(self, editor):
        key = editor.account.bot_id if editor.account else 0
        return self.states.setdefault(key, Pace(self.base))

    def save(self):
        with self.store.db:
            self.store.db.executemany(
                'INSERT OR REPLACE INTO metadata_pacing VALUES (?,?,?,?,?)',
                [
                    (self.store.channel, k, p.gap, p.last_flood, p.strikes)
                    for k, p in self.states.items()
                ],
            )

    def flood(self, editor, seconds):
        now = time.time()
        local = self.state(editor)
        for pace in (local, self.shared):
            pace.strikes = pace.strikes + 1 if pace.last_flood and now - pace.last_flood <= 3600 else 1
            pace.last_flood = now
            pace.clean = 0
            if pace is local or pace.strikes >= 2:
                pace.gap = min(max(self.base, 30 if pace is local else 16), max(2, pace.gap * 2))
        buffer = min(60, max(2, int(seconds * 0.1), 2 ** min(local.strikes, 6)))
        self.save()
        LOG.warning(
            '%s metadata wait=%ss buffer=%ss recent=%d local=%.2fs shared=%.2fs',
            editor.label,
            seconds,
            buffer,
            local.strikes,
            local.gap,
            self.shared.gap,
        )
        return buffer

    async def take(self, editor):
        local = self.state(editor)
        while True:
            editor.check_stop()
            # Never sleep on a private deadline while holding the fleet lock.
            remaining = max(editor.wait_until - time.time(), local.last + local.gap - time.monotonic())
            if remaining > 0:
                await editor.wait(remaining)
                continue
            async with self.lock:
                while True:
                    editor.check_stop()
                    now = time.monotonic()
                    if editor.wait_until > time.time() or local.last + local.gap > now:
                        break
                    remaining = self.shared.last + self.shared.gap - now
                    if remaining <= 0:
                        self.shared.last = local.last = now
                        return
                    await editor.wait(remaining)

    def success(self, editor):
        if editor.wait_until > time.time():
            return
        changed = False
        for pace in (self.state(editor), self.shared):
            if pace.gap <= self.base:
                continue
            pace.clean += 1
            if pace.clean >= RECOVERY_PROBES:
                pace.clean = 0
                pace.gap = max(self.base, pace.gap * 0.8)
                changed = True
        if changed:
            self.save()


class Paused(Exception):
    pass


class Editor:
    def __init__(
        self,
        client,
        store,
        *,
        workers=4,
        delay=0.4,
        chunks=4,
        retry_chunks=8,
        timeout=20,
        account=None,
        metadata_gate=None,
    ):
        self.client = client
        self.store = store
        self.workers = workers
        self.delay = delay
        self.chunks = chunks
        self.retry_chunks = retry_chunks
        self.misses = {}
        self.timeout = timeout
        self.stop = asyncio.Event()
        self.job = None
        self.next_edit = 0
        self.account = account
        self.label = account.label if account else 'Main'
        self.wait_until = account.until if account else 0
        self.stats = None
        self.probing = {}
        self.metadata_gate = metadata_gate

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

    def cooldown(self, seconds, operation='request', rpc=None):
        LOG.warning('%s FloodWait %ss during %s', self.label, seconds, operation)
        buffer = 1
        if operation == 'metadata' and self.metadata_gate:
            buffer = self.metadata_gate.flood(self, seconds)
        self.wait_until = max(self.wait_until, time.time() + seconds + buffer)
        if self.account:
            self.account.defer(self.wait_until)
            if self.stats is not None:
                self.stats['until'] = self.wait_until
                self.stats['floods'] += 1
                self.stats['operation'] = f'{operation} {rpc}' if rpc else operation
        elif self.job:
            self.job.wait_until = self.wait_until
        if self.job:
            self.store.save(self.job)

    async def call(self, func, *args, confirming=False, operation='request', **kwargs):
        """Share Telegram flood waits across the scan, probes and edits."""
        attempt = 0
        while True:
            while self.wait_until > time.time():
                await self.wait(self.wait_until - time.time())
            if not confirming:
                self.check_stop()
            try:
                if operation in ('read', 'verify'):
                    async with asyncio.timeout(60):
                        return await func(*args, **kwargs)
                return await func(*args, **kwargs)
            except WAITS as exc:
                self.cooldown(exc.value, operation, rpc_name(exc))
            except (OSError, InternalServerError):
                if attempt == (1 if operation == 'metadata' else 3):
                    raise
                await self.wait(2**attempt)
                attempt += 1

    async def read_posts(self, ids, *, confirming=False):
        return await self.call(
            self.client.get_messages,
            self.store.channel,
            ids,
            replies=0,
            confirming=confirming,
            operation='verify' if confirming else 'read',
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

    async def inspect(self, media, *, deep=False):
        limit = self.retry_chunks if deep else self.chunks
        gate = self.metadata_gate
        pool = getattr(self.account, 'pool', None)
        if not gate and not pool:
            return await self.call(
                inspect_media, self.client, media, limit, self.timeout, operation='metadata'
            )

        count = 0

        def received():
            nonlocal count
            count += 1

        def log_wait(exc):
            LOG.warning(
                '%s metadata chunks=%d/%d FloodWait=%ss rpc=%s dc=%s',
                self.label,
                count,
                limit,
                exc.value,
                rpc_name(exc),
                getattr(exc, 'media_dc', 'unknown'),
            )

        async def read_chunk(index, budget):
            async def fetch():
                # Queue locally before reserving a shared slot. A waiting account
                # never holds the shared gate during setup, transfer or cooldown.
                async with pool.lock:
                    if gate:
                        await gate.take(self)
                    else:
                        self.check_stop()
                    started = time.monotonic()
                    try:
                        async with asyncio.timeout(budget):
                            part = await pool.read(
                                media.file_id, index, CHUNK, file_size=media.file_size
                            )
                    except WAITS as exc:
                        log_wait(exc)
                        raise
                    except (FileReferenceEmpty, FileReferenceInvalid) as exc:
                        raise MediaReadError(type(exc).__name__) from None
                    return part, time.monotonic() - started

            return await self.call(fetch, operation='metadata')

        async def legacy():
            nonlocal count
            count = 0
            try:
                return await inspect_media(
                    self.client,
                    media,
                    limit,
                    self.timeout,
                    before_chunk=lambda: gate.take(self),
                    on_chunk=received,
                )
            except WAITS as exc:
                log_wait(exc)
                raise

        if pool:
            data = await inspect_media(
                self.client, media, limit, self.timeout, read_chunk=read_chunk, on_chunk=received
            )
        else:
            data = await self.call(legacy, operation='metadata')
        LOG.info('%s metadata chunks=%d/%d', self.label, count, limit)
        if gate and data:
            gate.success(self)
        return data

    async def details(self, media, *, refresh=False, mid=None):
        limit = self.retry_chunks if refresh else self.chunks
        key = f'{DETAILS_PREFIX}{limit}:{media.file_unique_id}' if media.file_unique_id else None
        cached = None
        if key:
            cached = self.store.cached(key)
            if cached is None:
                # A deeper success is also useful to subsequent ordinary jobs.
                keys = [
                    f'{DETAILS_PREFIX}{n}:{media.file_unique_id}'
                    for n in range(self.chunks, 9)
                    if n != limit
                ]
                if keys:
                    cached = self.store.cached_larger(keys)
            if cached is not None and not refresh:
                return cached_quality(cached)

        async def probe():
            data = await self.inspect(media, deep=refresh)
            details = caption_details(data)
            if key and details:
                self.store.cache(key, details)
            return details, getattr(data, 'reason', 'metadata unavailable')

        if not key:
            details, reason = await probe()
        elif key in self.probing:
            details, reason = await asyncio.shield(self.probing[key])
        else:
            task = self.probing[key] = asyncio.create_task(probe())
            try:
                details, reason = await task
            finally:
                self.probing.pop(key, None)
        if not details and cached:
            return cached_quality(cached)
        if not details and mid is not None:
            self.misses[mid] = reason
            LOG.info('%s message=%s filename only: %s', self.label, mid, reason)
        return details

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
            data = await self.inspect(media, deep=True)
            containers = ((data.get('format') or {}).get('format_name') or '').split(',')
            details = caption_details(data)
            if details and VIDEO_CONTAINERS.intersection(containers):
                return format_caption(media.file_name, details)
            return None
        if self.job.retry_total:
            if self.job.retry_mid is None and self.store.protected(self.job, message.id):
                return None
            # A named post explicitly targets its current video. Bulk retry respects known media IDs.
            if self.job.retry_mid is None and uid and media.file_unique_id != uid:
                return None
            details = await self.details(media, refresh=True, mid=message.id)
            if (
                not details
                and message.caption
                and message.caption != format_caption(media.file_name, '')
            ):
                # A failed retry must not downgrade an existing caption.
                raise MediaReadError('Caption preserved · ' + self.misses[message.id])
            return format_caption(media.file_name, details)
        if media.file_unique_id != uid:
            return None  # Replaced after the scan.
        if target and target.startswith(CAPTION_PREFIX):
            return target.removeprefix(CAPTION_PREFIX)
        return format_caption(media.file_name, await self.details(media, mid=message.id))

    async def send(self, edit):
        message, caption = edit.message, edit.caption
        if message is None:
            edit.outcome, edit.reason = 'failed', 'Unavailable after scan'
            return
        if caption is None:
            edit.outcome, edit.reason = 'skipped', 'Media changed after scan'
            if self.job.retry_total:
                if self.job.retry_mid is None and self.store.protected(self.job, edit.mid):
                    edit.reason = 'Caption changed before repair'
                    return
                edit.reason = (
                    'Media changed, review before individual retry'
                    if video_of(message)
                    else 'No eligible video found'
                )
            return
        if matches(message, caption):
            edit.outcome = 'unchanged'
            return
        guard = self.store.repair_guard(self.job, edit.mid)
        await self.wait(self.next_edit - time.monotonic())
        if guard:
            # A large job can leave minutes between the original batch read and this write.
            latest = (await self.messages([edit.mid])).get(edit.mid)
            media = video_of(latest)
            if latest is None:
                edit.outcome, edit.reason = 'failed', 'Could not verify edit'
                return
            if not media or media.file_unique_id != self.edit_media(message).file_unique_id:
                edit.outcome, edit.reason = 'skipped', 'Media replaced during edit'
                return
            if matches(latest, caption):
                edit.outcome = 'unchanged'
                return
            if latest.caption not in (guard[0], caption):
                edit.outcome, edit.reason = 'failed', 'Caption changed before repair'
                return
            message = edit.message = latest
        self.store.prepare(self.job, message, CAPTION_PREFIX + caption)

        async def submit():
            self.next_edit = time.monotonic() + self.delay
            try:
                async with asyncio.timeout(60):
                    await message.edit_caption(
                        caption,
                        parse_mode=ParseMode.DISABLED,
                        caption_entities=[bold_caption(caption)],
                        reply_markup=message.reply_markup,
                    )
            except (OSError, InternalServerError):
                # A lost response may mean the edit already landed. Verify before any resend.
                LOG.warning('No edit response on %s, checking channel', edit.mid)

        try:
            await self.call(submit, operation='edit')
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
        for attempt in range(3):
            if not pending:
                break
            if attempt and self.delay and not self.stop.is_set():
                # Allow a stale read to settle before sending any duplicate edit.
                await self.wait(1)
            posts = await self.messages([edit.mid for edit in pending], confirming=True)
            retry = []
            for edit in pending:
                current = posts.get(edit.mid)
                media = self.edit_media(current)
                if current is None:
                    if not attempt and not self.stop.is_set():
                        retry.append(edit)
                    else:
                        edit.outcome, edit.reason = 'failed', 'Could not verify edit'
                elif not media or media.file_unique_id != self.edit_media(edit.message).file_unique_id:
                    edit.outcome, edit.reason = 'skipped', 'Media replaced during edit'
                elif matches(current, edit.caption):
                    if not attempt and not self.stop.is_set():
                        retry.append(edit)
                        continue
                    edit.outcome = 'edited' if edit.outcome == 'sent' else 'unchanged'
                elif current.caption != edit.message.caption and current.caption != edit.caption:
                    # Another admin changed this post. Never overwrite that change on an automatic retry.
                    edit.outcome, edit.reason = 'failed', 'Caption changed during edit'
                elif not attempt and not self.stop.is_set():
                    retry.append(edit)
                elif attempt == 2 or self.stop.is_set() or edit.outcome == 'not_modified':
                    edit.outcome = 'failed'
                    edit.reason = (
                        'Bold formatting incomplete'
                        if current.caption == edit.caption
                        else 'Original caption still present'
                    )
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
                if edit.outcome == 'edited' and edit.message.caption == edit.caption:
                    self.stats['bold_only'] = self.stats.get('bold_only', 0) + 1
                self.stats['checked'] += 1
                self.stats['edited'] += int(edit.outcome == 'edited')
                self.stats['last_id'] = edit.mid
            if filename_only and edit.mid in self.misses:
                edit.reason = 'Filename only · ' + self.misses[edit.mid]
            self.store.finish(self.job, edit.mid, edit.outcome, edit.reason, filename_only)

    async def edit_batch(self, rows):
        self.misses.clear()
        messages = await self.messages([row[0] for row in rows])
        pending = deque()
        iterator = iter(rows)

        async def prepare_current(mid, uid, target):
            message = messages.get(mid)
            try:
                return await self.prepare(message, uid, target)
            except FileReferenceExpired:
                # A reference can expire during a long cooldown. Only re-read
                # this post and only retry a refreshed reference for the same file.
                fresh = (await self.messages([mid])).get(mid)
                old, new = self.edit_media(message), self.edit_media(fresh)
                if (
                    not old
                    or not new
                    or not old.file_unique_id
                    or old.file_unique_id != new.file_unique_id
                ):
                    raise MediaReadError('Media changed while refreshing file reference') from None
                if message.caption != fresh.caption:
                    raise MediaReadError('Caption changed during edit') from None
                if old.file_id == new.file_id:
                    raise MediaReadError('FileReferenceExpired') from None
                messages[mid] = fresh
                try:
                    return await self.prepare(fresh, uid, target)
                except FileReferenceExpired:
                    raise MediaReadError('FileReferenceExpired') from None

        def schedule():
            row = next(iterator, None)
            if row:
                mid, uid, target = row
                task = asyncio.create_task(prepare_current(mid, uid, target))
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
                    try:
                        caption = await task
                    except MediaReadError as exc:
                        self.check_stop()
                        schedule()
                        edit = Edit(mid, messages.get(mid), None, 'failed', str(exc))
                    else:
                        self.check_stop()
                        schedule()
                        edit = Edit(mid, messages.get(mid), caption)
                        await self.send(edit)
                    staged.append(edit)
                except Paused:
                    if staged:
                        await self.verify(staged)
                    raise
                if len(staged) >= VERIFY_BATCH or not pending or time.monotonic() - last_check >= 20:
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
        self.last_count = self.baseline
        self.last_change = self.since

    def status(self):
        job = self.job
        count = job.progress[0]
        now = time.monotonic()
        if self.last_count != count:
            self.last_count, self.last_change = count, now
        stalled = job.state == 'running' and now - self.last_change >= 60
        elapsed = now - self.since
        speed = (count - self.baseline) / elapsed if elapsed > 0 and not stalled else 0
        return self.render_status(job, speed, int(now - self.last_change) if stalled else 0)

    def initial_status(self, job):
        return self.render_status(job)

    def render_status(self, job, speed=0, stalled=0):
        editors = getattr(self, 'editors', [self])
        gate = self.metadata_gate
        pools = [e.account.pool for e in editors if getattr(e.account, 'pool', None)]
        return display(
            job,
            speed,
            live=True,
            stalled=stalled,
            gaps={e.label: gate.state(e).gap for e in editors} if gate else {},
            shared=gate.shared.gap if gate else None,
            recovery=(gate.shared.clean, RECOVERY_PROBES)
            if gate and gate.shared.gap > gate.base
            else None,
            sessions=(sum(p.opened for p in pools), sum(p.reused for p in pools)) if pools else None,
            wait_until=self.wait_until if not self.stats else 0,
        )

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
            # A saved table should show each bot's final gap, not a later task's delay.
            if self.metadata_gate:
                for worker in getattr(self, 'editors', ()):
                    stats = job.bots.get(str(worker.account.bot_id))
                    if stats is not None:
                        stats['gap'] = self.metadata_gate.state(worker).gap
            self.store.save(job)

    async def recheck(self, job, *, repair=False):
        """Read stored targets from this task without probing or sending edits."""
        if job.retry_total or job.state not in ('paused', 'errors'):
            raise ValueError('Pause the original task before rechecking.')
        self.job = job
        self.start_phase()
        after = checked = confirmed = different = incomplete = unavailable = scheduled = 0
        while rows := self.store.unconfirmed(job, after, BATCH):
            self.check_stop()
            posts = await self.messages([mid for mid, _, _ in rows])
            for mid, uid, target in rows:
                after = mid
                checked += 1
                current = posts.get(mid)
                media = video_of(current)
                if (
                    not uid
                    or not media
                    or media.file_unique_id != uid
                    or not target.startswith(CAPTION_PREFIX)
                ):
                    unavailable += 1
                    continue
                caption = target.removeprefix(CAPTION_PREFIX)
                if (
                    repair
                    and not matches(current, caption)
                    and self.store.schedule_repair(job, mid, current.caption, caption)
                ):
                    scheduled += 1
                elif current.caption != caption:
                    different += 1
                elif not matches(current, caption):
                    incomplete += 1
                else:
                    self.store.confirm_existing(job, mid, caption == format_caption(media.file_name, ''))
                    confirmed += 1
            await asyncio.sleep(0)
        return (
            f'Task #{job.id} · Rechecked {checked:,} · No channel edits\n'
            f'Already correct {confirmed:,} · Different text {different:,}\n'
            f'Incomplete bold {incomplete:,} · Unavailable or changed media {unavailable:,}\n'
            f'Queued for resume {scheduled:,} · Failed remaining {job.failed:,} · /status {job.id}'
        )

    async def preview(self, request, first, last):
        shown = 0
        for start in range(first, last + 1, BATCH):
            ids = list(range(start, min(start + BATCH, last + 1)))
            messages = await self.messages(ids)
            for mid in ids:
                if media := video_of(messages.get(mid)):
                    self.check_stop()
                    details = await self.details(media, refresh=True, mid=mid)
                    caption = format_caption(media.file_name, details)
                    note = '' if details else f' · {self.misses[mid]}'
                    prefix = f'Message {mid}{note}\n\n'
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
