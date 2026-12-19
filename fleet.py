"""Run independent Telegram bot sessions behind one admin interface."""

import asyncio
import logging
import math
import re
import time
from dataclasses import dataclass

from pyrogram import Client
from pyrogram.enums import ChatMemberStatus
from pyrogram.errors import FloodWait, RPCError

from editor import BATCH, Editor, Paused, video_of
from progress import Store

LOG = logging.getLogger(__name__)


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

    def __post_init__(self):
        self.until = self.store.wait_for_bot(self.bot_id)

    def defer(self, deadline):
        self.until = max(self.until, deadline)
        self.store.save_wait(self.bot_id, self.until)

    async def check(self):
        """Check the authenticated identity and rights without editing any posts."""
        if not self.client.is_initialized:
            if not self.error or self.error == 'Starting':
                self.error = 'Offline'
            return
        if self.client.me.id != self.bot_id or not self.client.me.is_bot:
            self.error = 'Session ID mismatch'
            return
        if self.until > time.time():
            if self.error == 'Starting':
                self.error = 'Recheck after wait'
            return
        try:
            user = await asyncio.wait_for(self.client.get_chat_member(self.store.channel, 'me'), 20)
            allowed = user.status == ChatMemberStatus.OWNER or (
                user.status == ChatMemberStatus.ADMINISTRATOR
                and user.privileges
                and user.privileges.can_edit_messages
            )
            self.error = '' if allowed else 'Needs Edit Messages'
        except FloodWait as exc:
            self.defer(time.time() + exc.value + 1)
            self.error = 'Recheck after wait'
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

    async def sample(self, mid):
        if self.error or self.until > time.time():
            return None
        try:
            posts = await asyncio.wait_for(
                self.client.get_messages(self.store.channel, [mid], replies=0), 20
            )
        except FloodWait as exc:
            self.defer(time.time() + exc.value + 1)
            return None
        except (RPCError, OSError, ValueError) as exc:
            self.error = type(exc).__name__
            return None
        if posts and posts[0] and posts[0].id == mid and (media := video_of(posts[0])):
            return media.file_unique_id
        return None

    async def close(self):
        try:
            if self.client.is_initialized:
                await self.client.stop()
            elif self.client.is_connected:
                await self.client.disconnect()
        except Exception as exc:  # noqa: BLE001 - isolate each client and redact Telegram errors
            LOG.warning('%s shutdown failed (%s)', self.label, type(exc).__name__)


class Fleet:
    def __init__(self, tokens, store, **options):
        self.accounts = []
        self.ready = False
        self.check_lock = asyncio.Lock()
        for index, token in enumerate(tokens):
            bot_id = int(token.split(':', 1)[0])
            name = f'captionworker_{bot_id}' if index else 'captionbot'
            # Only the main bot handles commands. Token order never changes session ownership.
            client = Client(name, bot_token=token, no_updates=bool(index), **options)
            self.accounts.append(Account(bot_id, f'W{index}' if index else 'Main', client, store))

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
            await asyncio.gather(*(slot.check() for slot in self.accounts))
            if mid is None:
                return self.report()
            samples = await asyncio.gather(*(slot.sample(mid) for slot in self.accounts))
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
    """A single scanner and bounded, disjoint batches shared by the editing bots."""

    def __init__(self, fleet, store, **options):
        super().__init__(fleet.main.client, store, account=fleet.main, **options)
        self.editors = [self]
        for account in fleet.accounts[1:]:
            editor = Editor(account.client, store, account=account, **options)
            editor.stop = self.stop
            self.editors.append(editor)
        self.rate_start = None

    async def run(self, job):
        if job.wait_until:
            # Carry forward an existing single-bot cooldown when upgrading.
            self.account.defer(job.wait_until)
            job.wait_until = 0
        previous = job.bots
        job.bots = {}
        for editor in self.editors:
            account = editor.account
            key = str(account.bot_id)
            stats = previous.get(key, {'checked': 0, 'edited': 0, 'floods': 0, 'last_id': None})
            stats.update(label=account.label, error=account.error, until=account.until, speed=0.0)
            job.bots[key] = stats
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

    async def process_queue(self, job):
        self.baselines = [e.stats['checked'] for e in self.editors]
        self.rate_start = time.monotonic()
        try:
            while self.store.batch(job, 1):
                self.check_stop()
                available = [e for e in self.editors if not e.account.error]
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

        async def consume(editor, width):
            nonlocal cursor
            while not self.stop.is_set():
                # All tasks run on one event loop. No await between selecting and reserving rows.
                rows = self.store.batch(job, width, after=cursor)
                if not rows:
                    return
                cursor = rows[-1][0]
                try:
                    # Re-fetch through the assigned account. Telegram file IDs are account-specific.
                    await editor.edit_batch(rows)
                except Paused:
                    return
                except (OSError, RPCError) as exc:
                    error = type(exc).__name__
                    editor.account.error = editor.stats['error'] = error
                    self.store.save(job)
                    LOG.warning(
                        '%s unavailable (%s). Uncommitted rows remain queued.',
                        editor.account.label,
                        error,
                    )
                    return

        async with asyncio.TaskGroup() as group:
            for index, editor in enumerate(available):
                width = min(BATCH, base + int(index < extra))
                if width:
                    group.create_task(consume(editor, width))
