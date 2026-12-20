"""Run independent Telegram bot sessions behind one admin interface."""

import asyncio
import logging
import math
import re
import time
from collections import Counter, deque
from dataclasses import dataclass, replace

from pyrogram import Client
from pyrogram.enums import ChatMemberStatus
from pyrogram.errors import FloodWait, RPCError

from editor import BATCH, Editor, Paused, video_of
from media_pool import MediaPool
from progress import Store

LOG = logging.getLogger(__name__)
RECHECK = 'Recheck after wait'


def bot_tokens(main, workers):
    tokens = [main.strip(), *re.split(r'[,\s]+', workers.strip())] if workers.strip() else [main.strip()]
    if len(tokens) > 5:
        raise ValueError('Set at most four extra tokens in WORKER_BOT_TOKENS.')
    ids = set()
    for token in tokens:
        if not re.fullmatch(r'[1-9][0-9]{0,17}:[A-Za-z0-9_-]+', token):
            raise ValueError('Check BOT_TOKEN and WORKER_BOT_TOKENS for invalid or empty entries.')
        bot_id = int(token.split(':', 1)[0])
        if bot_id in ids:
            raise ValueError('Each configured token must belong to a different bot.')
        ids.add(bot_id)
    return tokens


@dataclass
class Account:
    bot_id: int
    label: str
    client: Client
    store: Store
    error: str = 'Starting'
    until: float = 0
    pool: MediaPool | None = None

    def __post_init__(self):
        self.until = self.store.wait_for_bot(self.bot_id)

    def defer(self, deadline):
        self.until = max(self.until, deadline)
        self.store.save_wait(self.bot_id, self.until)

    async def check(self, mid=None):
        """Refresh permissions and optionally compare a video without editing it."""
        if not self.client.is_initialized:
            if not self.error or self.error in ('Starting', RECHECK):
                self.error = 'Offline'
            return
        if self.client.me.id != self.bot_id or not self.client.me.is_bot:
            self.error = 'Session ID mismatch'
            return
        if self.until > time.time():
            if self.error == 'Starting':
                self.error = RECHECK
            return

        async def read_video():
            return await asyncio.wait_for(
                self.client.get_messages(self.store.channel, [mid], replies=0), 20
            )

        try:
            membership = asyncio.wait_for(self.client.get_chat_member(self.store.channel, 'me'), 20)
            parallel = mid is not None and not self.error
            if parallel:
                # Both reads are independent on an already authenticated, healthy session.
                user, posts = await asyncio.gather(membership, read_video(), return_exceptions=True)
                waits = [r for r in (user, posts) if isinstance(r, FloodWait)]
                if waits:
                    raise max(waits, key=lambda exc: exc.value)
                for result in (user, posts):
                    if isinstance(result, BaseException):
                        raise result
            else:
                user = await membership
            allowed = user.status == ChatMemberStatus.OWNER or (
                user.status == ChatMemberStatus.ADMINISTRATOR
                and user.privileges
                and user.privileges.can_edit_messages
            )
            self.error = '' if allowed else 'Needs Edit Messages'
            if mid is not None and allowed:
                if not parallel:
                    posts = await read_video()
                if posts and posts[0] and posts[0].id == mid and (media := video_of(posts[0])):
                    return media.file_unique_id
        except FloodWait as exc:
            self.defer(time.time() + exc.value + 1)
            self.error = RECHECK
        except Exception as exc:  # noqa: BLE001 - isolate each client and redact Telegram errors
            self.error = type(exc).__name__

    async def start(self):
        try:
            await asyncio.wait_for(self.client.start(), 60)
        except Exception as exc:  # noqa: BLE001 - isolate each client and redact Telegram errors
            # Never log exception text from a sign-in attempt, which may contain a token.
            if isinstance(exc, FloodWait):
                self.defer(time.time() + exc.value + 1)
            self.error = type(exc).__name__
            LOG.warning('%s startup failed (%s)', self.label, self.error)
            await self.close()

    async def close(self):
        try:
            if self.client.is_initialized:
                await self.client.stop()
            elif self.client.is_connected:
                await self.client.disconnect()
        except Exception as exc:  # noqa: BLE001 - isolate each client and redact Telegram errors
            LOG.warning('%s shutdown failed (%s)', self.label, type(exc).__name__)


class Fleet:
    def __init__(self, tokens, store, *, reuse_media=False, **options):
        self.accounts = []
        self.ready = False
        self.check_lock = asyncio.Lock()
        for index, token in enumerate(tokens):
            bot_id = int(token.split(':', 1)[0])
            name = f'captionworker_{bot_id}' if index else 'captionbot'
            # Only the main bot handles commands. Token order never changes session ownership.
            client = Client(name, bot_token=token, no_updates=bool(index), **options)
            account = Account(bot_id, f'W{index}' if index else 'Main', client, store)
            if reuse_media:
                account.pool = MediaPool(client, account.label)
            self.accounts.append(account)

    @property
    def main(self):
        return self.accounts[0]

    async def start(self):
        # The main client is already running in its own context manager.
        await asyncio.gather(*(slot.start() for slot in self.accounts[1:]))
        await self.check()
        self.ready = True
        LOG.info('%s', self.report())

    async def check(self, mid=None):
        async with self.check_lock:
            samples = await asyncio.gather(*(slot.check(mid) for slot in self.accounts))
            if mid is None:
                return self.report()
            if not samples[0]:
                return (
                    self.report()
                    + f'\nMain could not read video {mid}. Check the ID and access. No edits.'
                )
            missing = [slot.label for slot, uid in zip(self.accounts, samples) if uid != samples[0]]
            matched = len(samples) - len(missing)
            text = f'\nVideo {mid} · {matched}/{len(samples)} matched · No edits'
            if missing:
                text += '\nCould not confirm the same video on ' + ', '.join(missing)
            return self.report() + text

    async def close(self):
        self.ready = False
        await asyncio.gather(*(slot.pool.close() for slot in self.accounts if slot.pool))
        await asyncio.gather(*(slot.close() for slot in self.accounts[1:]))

    def report(self):
        now = time.time()
        healthy = sum(not account.error and account.until <= now for account in self.accounts)
        lines = [f'🤖 Channel access · {healthy}/{len(self.accounts)} ready']
        for account in self.accounts:
            username = getattr(account.client.me, 'username', None)
            name = f'@{username}' if username else str(account.bot_id)
            wait = max(0, math.ceil(account.until - now))
            state = account.error or ('Waiting' if wait else 'Ready')
            if wait:
                state += f' · FloodWait {wait}s'
            lines.append(f'{account.label} · {name} · {state}')
        return '\n'.join(lines)


class TeamEditor(Editor):
    """Scan disjoint ranges in parallel, then share the verified edit queue."""

    def __init__(self, fleet, store, **options):
        super().__init__(fleet.main.client, store, account=fleet.main, **options)
        self.editors = [self]
        for account in fleet.accounts[1:]:
            editor = Editor(account.client, store, account=account, **options)
            editor.stop = self.stop
            editor.probing = self.probing
            self.editors.append(editor)
        self.rate_start = None

    def worker_stats(self, job):
        result = {}
        for editor in self.editors:
            account = editor.account
            key = str(account.bot_id)
            stats = {'checked': 0, 'edited': 0, 'floods': 0, 'last_id': None, 'scanned': 0}
            stats.update(job.bots.get(key, {}))
            stats.update(label=account.label, error=account.error, until=account.until, speed=0.0)
            result[key] = stats
        return result

    def initial_status(self, job):
        # Show the workers immediately, without committing a new task state.
        return self.render_status(replace(job, bots=self.worker_stats(job)))

    async def run(self, job):
        if job.wait_until:
            # Carry forward an existing single-bot cooldown when upgrading.
            self.account.defer(job.wait_until)
            job.wait_until = 0
        job.bots = self.worker_stats(job)
        for editor in self.editors:
            account = editor.account
            stats = job.bots[str(account.bot_id)]
            editor.job = job
            editor.stats = stats
            editor.wait_until = account.until
        self.store.save(job)
        await super().run(job)

    def update_rates(self):
        if self.rate_start is None:
            return
        elapsed = time.monotonic() - self.rate_start
        if elapsed > 0:
            for editor, baseline in zip(self.editors, self.baselines):
                stats = editor.stats
                stats['speed'] = round((stats['checked'] - baseline) / elapsed, 2)

    def status(self):
        self.update_rates()
        return super().status()

    async def recover(self, editor):
        account = editor.account
        if account.error != RECHECK or account.until > time.time():
            return
        await account.check()
        editor.wait_until = max(editor.wait_until, account.until)
        if account.error == RECHECK and account.until > time.time():
            editor.stats['floods'] += 1
            editor.stats['operation'] = 'permission check'
        editor.stats.update(error=account.error, until=editor.wait_until)
        self.store.save(self.job)
        LOG.info('%s permission recheck · %s', account.label, account.error or 'ready')

    async def recover_due(self):
        due = [e for e in self.editors if e.account.error == RECHECK and e.wait_until <= time.time()]
        if due:
            await asyncio.gather(*(self.recover(e) for e in due))

    def scanners(self):
        now = time.time()
        return [e for e in self.editors if not e.account.error and e.wait_until <= now]

    async def scan_window(self, start, last):
        # Keep only one bounded window in memory. Commit it as one contiguous checkpoint.
        await self.recover_due()
        width = BATCH * max(1, len(self.scanners()))
        ids = list(range(start, min(start + width, last + 1)))
        counts = Counter()

        async def read(missing, attempt):
            return await self.read_window(missing, attempt, counts)

        messages = await self.messages(ids, scan_read=read)
        # Publish counts only for a complete window. Gap retries don't inflate scan progress.
        for editor, count in counts.items():
            if editor.stats is not None:
                editor.stats['scanned'] += count
        return ids, messages

    async def read_window(self, ids, attempt, counts):
        # Repack gaps from all batches together, preserving both retries. Rotate readers
        # so a partial response from a worker can be checked by another account.
        posts = []
        pending = deque(ids[i : i + BATCH] for i in range(0, len(ids), BATCH))
        while pending:
            self.check_stop()
            readers = self.scanners() or [self]
            shift = attempt % len(readers)
            readers = readers[shift:] + readers[:shift]
            parts = [pending.popleft() for _ in range(min(len(readers), len(pending)))]
            requests = [e.read_posts(part) for e, part in zip(readers, parts)]
            results = await asyncio.gather(*requests, return_exceptions=True)
            self.check_stop()
            for editor, part, result in zip(readers, parts, results):
                if isinstance(result, (OSError, RPCError)) and editor is not self:
                    # Lost channel access must not turn an entire range into missing posts.
                    self.retire(editor, result)
                    editor = self
                    result = await self.read_posts(part)
                if isinstance(result, BaseException):
                    raise result
                if attempt == 0:
                    counts[editor] += len(part)
                posts.extend(result)
        return posts

    def retire(self, editor, exc):
        error = type(exc).__name__
        editor.account.error = editor.stats['error'] = error
        self.store.save(self.job)
        LOG.warning('%s unavailable (%s). Uncommitted rows remain queued.', editor.account.label, error)

    async def process_queue(self, job):
        self.baselines = [e.stats['checked'] for e in self.editors]
        self.rate_start = time.monotonic()
        try:
            while self.store.batch(job, 1):
                self.check_stop()
                await self.recover_due()
                available = [e for e in self.editors if e.account.error in ('', RECHECK)]
                now = time.time()
                available.sort(key=lambda e: max(now, e.wait_until))
                if not available:
                    raise ConnectionError('No editing bots available. Check /bots before /resume.')
                await self.dispatch(job, available)
                # If a client disconnected, only its unfinished rows remain for the next round.
        finally:
            self.update_rates()

    async def dispatch(self, job, available):
        done, total = job.progress
        if done >= total:
            raise RuntimeError('Pending IDs exceed saved task count')
        base, extra = divmod(total - done, len(available))
        cursor = 0
        remaining = total - done
        drained = asyncio.Event()

        async def consume(editor, width):
            nonlocal cursor, remaining
            # A waiting worker reserves no IDs. It may rejoin this same dispatch
            # even if another bot is still busy with a long batch.
            while editor.account.error == RECHECK or editor.wait_until > time.time():
                if self.stop.is_set() or drained.is_set():
                    return
                wait = editor.wait_until - time.time()
                if wait > 0:
                    try:
                        await asyncio.wait_for(drained.wait(), min(1.0, wait))
                    except TimeoutError:
                        pass
                else:
                    await self.recover(editor)
                    if editor.account.error not in ('', RECHECK):
                        return
            while not self.stop.is_set():
                # All tasks run on one event loop. No await between selecting and reserving rows.
                rows = self.store.batch(job, width, after=cursor)
                if not rows:
                    drained.set()
                    return
                cursor = rows[-1][0]
                remaining -= len(rows)
                if remaining <= 0:
                    drained.set()
                try:
                    # Re-fetch through the assigned account. Telegram file IDs are account-specific.
                    await editor.edit_batch(rows)
                except Paused:
                    return
                except (OSError, RPCError) as exc:
                    self.retire(editor, exc)
                    return

        async with asyncio.TaskGroup() as group:
            for index, editor in enumerate(available):
                width = min(BATCH, 20, base + int(index < extra))
                if width:
                    group.create_task(consume(editor, width))
