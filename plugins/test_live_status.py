"""Progress updates with a fake Telegram chat and the production task editor."""

import asyncio
import os
import tempfile
import time
import unittest
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from pyrogram.errors import (
    FloodWait,
    MessageEditTimeExpired,
    MessageIdInvalid,
    MessageNotModified,
)

from editor import Editor
from plugins.live_status import LiveStatus
from plugins.test_fleet import CHANNEL
from progress import Store


def target():
    return SimpleNamespace(edit_text=AsyncMock())


def request(owner=11):
    return SimpleNamespace(chat=SimpleNamespace(id=owner), reply_text=AsyncMock(return_value=target()))


class LiveStatusTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name)
        self.store = Store(self.path, CHANNEL)
        self.addCleanup(self.store.db.close)
        self.job = self.store.create(101, 1100)
        self.job.total = self.job.scanned = 1000
        self.editor = Editor(None, self.store)
        self.editor.job = self.job
        self.editor.start_phase()
        self.request = request()
        self.live = LiveStatus(self.request, self.editor, self.job, 60)
        self.assertEqual(await self.live.refresh(initial=True), 0)
        self.first = self.live.target

    async def test_periodic_edits_continue_and_finish_on_same_message(self):
        self.live.interval = 0.01
        self.job.edited = 25

        async def tick(text, **kwargs):
            if self.first.edit_text.await_count == 5:
                self.job.edited = 1000
                self.job.state = 'completed'
                self.live.finished.set()

        self.first.edit_text.side_effect = tick
        self.assertEqual(await asyncio.wait_for(self.live.run(), 1), 0)
        self.assertEqual(self.first.edit_text.await_count, 6)
        self.request.reply_text.assert_awaited_once()
        self.assertIn('25 / 1,000', self.first.edit_text.await_args_list[0].args[0])
        self.assertIn('Updated', self.first.edit_text.await_args.args[0])
        self.assertIn('Completed', self.first.edit_text.await_args.args[0])

    async def test_deleted_or_expired_message_replaced_and_new_one_keeps_updating(self):
        for error in [MessageIdInvalid, MessageEditTimeExpired]:
            old = self.live.target
            old.edit_text.side_effect = error()
            new = self.request.reply_text.return_value = target()
            self.assertEqual(await self.live.refresh(), 0)
            self.assertIs(self.live.target, new)
            self.assertEqual(await self.live.refresh(), 0)
            new.edit_text.assert_awaited_once()
        self.assertEqual(self.request.reply_text.await_count, 3)

    async def test_one_timeout_recovers_without_second_message(self):
        self.live.timeout = 0.01

        async def stalled(*args, **kwargs):
            await asyncio.Event().wait()

        self.first.edit_text.side_effect = stalled
        self.assertEqual(await asyncio.wait_for(self.live.refresh(), 1), 5)
        self.first.edit_text.side_effect = None
        self.assertEqual(await self.live.refresh(), 0)
        self.assertEqual(self.live.errors, 0)
        self.request.reply_text.assert_awaited_once()

    async def test_repeated_timeout_recovers_on_replacement(self):
        self.first.edit_text.side_effect = TimeoutError
        self.live.replaced_at = time.monotonic() - 121
        self.assertEqual([await self.live.refresh() for _ in range(3)], [5, 10, 20])
        self.request.reply_text.return_value = target()
        self.assertEqual(await self.live.refresh(), 0)
        self.assertIsNot(self.live.target, self.first)
        self.assertEqual(self.request.reply_text.await_count, 2)
        self.live.target.edit_text.side_effect = TimeoutError
        for _ in range(4):
            await self.live.refresh()
        self.assertEqual(self.request.reply_text.await_count, 2)

    async def test_identical_text_and_temporary_render_failure(self):
        self.first.edit_text.side_effect = MessageNotModified()
        self.assertEqual(await self.live.refresh(), 0)
        with patch.object(self.editor, 'status', side_effect=ValueError):
            self.assertEqual(await self.live.refresh(), 5)
        self.assertEqual(await self.live.refresh(), 0)
        self.assertIs(self.live.target, self.first)

    async def test_main_wait_resumes_with_latest_data_and_no_polling(self):
        self.editor.wait_until = time.time() + 0.05
        self.assertEqual(await self.live.refresh(), 1)
        self.first.edit_text.assert_not_awaited()
        self.job.edited = 91
        await asyncio.sleep(0.06)
        self.assertEqual(await self.live.refresh(), 0)
        self.assertIn('91 / 1,000', self.first.edit_text.await_args.args[0])

    async def test_status_wait_respects_deadline_including_final_retry(self):
        self.first.edit_text.side_effect = [FloodWait(16), None]
        with patch('time.time', return_value=500):
            self.assertEqual(await self.live.refresh(), 17)
            self.assertEqual(self.store.load().wait_until, 517)
            self.live.finished.set()
            self.job.state = 'paused'
            self.assertEqual(await self.live.run(), 17)
        self.first.edit_text.assert_awaited_once()
        with (
            patch('time.time', return_value=517),
            patch('asyncio.sleep', new_callable=AsyncMock) as sleep,
        ):
            await self.live.retry_final(17)
            sleep.assert_awaited_once_with(17)
        self.assertIn('Paused', self.first.edit_text.await_args.args[0])

    async def test_initial_send_failure_then_recovers(self):
        req = request()
        live = LiveStatus(req, self.editor, self.job, 60)
        req.reply_text.side_effect = [ConnectionError(), target()]
        self.assertEqual(await live.refresh(initial=True), 5)
        self.assertIsNone(live.target)
        self.assertEqual(await live.refresh(), 0)
        self.assertIsNotNone(live.target)

    async def test_oversize_issue_list_keeps_summary_and_issues_command(self):
        self.job.state = 'errors'
        self.job.failed = 10
        with patch.object(self.store, 'issues', return_value='🎬' * 2200):
            self.assertEqual(await self.live.refresh(), 0)
        text = self.first.edit_text.await_args.args[0]
        self.assertLess(len(text.encode('utf-16-le')), 8192)
        self.assertIn('/issues 1', text)

    async def test_status_command_follows_newest_reply_in_owners_chat_only(self):
        env = {
            'API_ID': '1',
            'API_HASH': 'dummy',
            'BOT_TOKEN': '123:fake',
            'ADMINS': '11 22',
            'CHANNEL_ID': str(CHANNEL),
            'DATA_DIR': str(self.path / 'bot'),
            'WORKER_BOT_TOKENS': '',
        }
        spec = spec_from_file_location(
            'progress_test_bot', Path(__file__).resolve().parents[1] / 'bot.py'
        )
        bot = module_from_spec(spec)
        with patch.dict(os.environ, env):
            spec.loader.exec_module(bot)
        self.addCleanup(bot.store.db.close)
        bot.store = self.store
        bot.active = self.editor
        self.editor.live = self.live
        owner, other = request(), request(22)
        for msg in (owner, other):
            msg.command = ['status', '1']
            await bot.handle(None, msg)
        await self.live.refresh()
        self.first.edit_text.assert_not_awaited()
        owner.reply_text.return_value.edit_text.assert_awaited_once()
        other.reply_text.return_value.edit_text.assert_not_awaited()
