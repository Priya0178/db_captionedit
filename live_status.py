"""Refresh one private progress message independently of the edit queue."""

import asyncio
import logging
import math
import time

from pyrogram.enums import ParseMode
from pyrogram.errors import (
    MessageAuthorRequired,
    MessageEditTimeExpired,
    MessageIdInvalid,
    MessageNotModified,
    MsgIdInvalid,
)

from media_pool import WAITS
from progress import display

LOG = logging.getLogger(__name__)
PLAIN = {'parse_mode': ParseMode.DISABLED, 'disable_web_page_preview': True}
UNEDITABLE = (MessageIdInvalid, MsgIdInvalid, MessageEditTimeExpired, MessageAuthorRequired)


class LiveStatus:
    def __init__(self, request, editor, job, interval):
        self.request = request
        self.editor = editor
        self.job = job
        self.interval = interval
        self.timeout = min(15, interval)
        self.target = None
        self.errors = 0
        self.replaced_at = float('-inf')
        self.finished = asyncio.Event()

    def render(self, initial=False):
        job = self.editor.job or self.job
        text = display(job) if initial else self.editor.status()
        text += time.strftime('\n🕒 Updated %H:%M:%S UTC', time.gmtime())
        if job.state in ('completed', 'errors') and job.issue_count:
            extra = '\n\n' + self.editor.store.issues(job, compact=True)
            if len((text + extra).encode('utf-16-le')) <= 8192:
                text += extra
        return text

    def follow(self, request, message):
        # A /status lookup by a second admin must never move the owner's updates.
        owner = getattr(getattr(self.request, 'chat', None), 'id', None)
        if owner is not None and owner == request.chat.id and not self.finished.is_set():
            self.target = message
            self.errors = 0

    async def _write(self, text):
        target = self.target
        if target is not None:
            try:
                await target.edit_text(text, **PLAIN)
                return
            except UNEDITABLE as exc:
                if target is not self.target:
                    return
                LOG.warning('Task %s progress target unavailable (%s)', self.job.id, type(exc).__name__)
                self.target = None
        # Do not quote an old command that might also have been deleted.
        new = await self.request.reply_text(text, quote=False, **PLAIN)
        if self.target is None:
            self.target = new
            self.replaced_at = time.monotonic()

    async def refresh(self, *, initial=False):
        """Return seconds until a retry, or zero when the message is current."""
        remaining = self.editor.wait_until - time.time()
        if remaining > 0:
            return math.ceil(remaining)
        try:
            text = self.render(initial)
            async with asyncio.timeout(self.timeout):
                await self._write(text)
        except MessageNotModified:
            pass
        except WAITS as exc:
            self.editor.cooldown(exc.value, 'status')
            return max(1, math.ceil(self.editor.wait_until - time.time()))
        except Exception as exc:  # noqa: BLE001 - reporting failures must not interrupt caption processing
            self.errors += 1
            # A lost response can mean Telegram already applied the edit. Retry the
            # same message first. Limit replacements on a prolonged outage.
            if (
                self.errors >= 3
                and self.target is not None
                and time.monotonic() - self.replaced_at >= 120
            ):
                self.target = None
            delay = min(60, 5 * 2 ** min(self.errors - 1, 4))
            LOG.warning(
                'Task %s progress update failed (%s), retry in %ss',
                self.job.id,
                type(exc).__name__,
                delay,
            )
            return delay
        self.errors = 0
        return 0

    async def run(self, retry=0):
        # A single writer handles both periodic and final updates. Wake it on
        # completion instead of cancelling a Telegram edit already in flight.
        while not self.finished.is_set():
            try:
                await asyncio.wait_for(self.finished.wait(), retry or self.interval)
            except TimeoutError:
                if not self.finished.is_set():
                    retry = await self.refresh()
        return await self.refresh()

    async def retry_final(self, retry):
        # Never keep /resume blocked while the main bot is waiting for Telegram.
        for _ in range(3):
            await asyncio.sleep(retry)
            retry = await self.refresh()
            if not retry:
                return
        LOG.warning('Task %s final progress unavailable. Use /status %s.', self.job.id, self.job.id)
