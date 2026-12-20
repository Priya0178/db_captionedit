"""Exercise task-specific issue lists using a local Telegram stand-in."""

import json
import tempfile
import unittest
from copy import copy
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from pyrogram.errors import BadRequest

from editor import Editor
from progress import Store, display
from test_editor import CHANNEL, DATA, video


class IssueTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        self.reopen()
        self.posts = {}
        self.client = SimpleNamespace(get_messages=AsyncMock(side_effect=self.fetch))
        mock = patch('editor.inspect_media', new_callable=AsyncMock, return_value=DATA)
        self.probe = mock.start()
        self.addCleanup(mock.stop)

    def reopen(self):
        self.store = Store(self.path, CHANNEL)
        self.addCleanup(self.store.db.close)

    async def fetch(self, channel, ids, replies):
        self.assertEqual(channel, CHANNEL)
        return [copy(self.posts[mid]) for mid in ids if mid in self.posts]

    def worker(self):
        return Editor(self.client, self.store, delay=0)

    async def test_retry_one_completed_filename_only_does_not_touch_other_task(self):
        self.posts = {mid: video(mid) for mid in [1, 2, 3]}
        self.probe.return_value = {}
        first = self.store.create(1, 2)
        await self.worker().run(first)
        self.assertEqual(first.state, 'completed')
        second = self.store.create(2, 3)
        self.assertEqual(self.store.latest_created().id, second.id)
        self.assertNotIn(first.link(1), self.store.issues(second))
        await self.worker().run(second)
        original = self.store.issues(second)
        self.assertIn('/retry 2 2', original)
        self.assertNotIn('/retry 1 ', original)
        self.reopen()
        first = self.store.load(first.id)
        self.store.retry(first, 2)
        self.probe.return_value = DATA
        self.client.get_messages.reset_mock()
        await self.worker().run(first)
        for call in self.client.get_messages.await_args_list:
            self.assertEqual(call.args[1], [2])
        self.assertIn('720p', self.posts[2].caption)
        self.assertEqual((first.total, first.processed, first.filename_only), (2, 2, 1))
        self.assertEqual((first.retry_done, first.retry_fixed), (1, 1))
        self.assertNotIn(first.link(2), self.store.issues(first))
        self.assertIn(first.link(1), self.store.issues(first))
        self.assertEqual(original, self.store.issues(second))
        self.reopen()
        self.assertEqual(self.store.latest_created().id, second.id)
        self.assertEqual(self.store.issues(self.store.latest_created()), original)
        self.assertEqual(
            self.store.db.execute('SELECT caption FROM backups WHERE message_id=2').fetchone()[0], 'old'
        )

    async def test_retry_open_issues_only_and_keep_unresolved_for_later(self):
        self.posts = {i: video(i) for i in (1, 2, 3)}
        self.posts[1].edit_caption.side_effect = BadRequest('failed')
        self.posts[2].edit_caption.side_effect = BadRequest('failed')
        job = self.store.create(1, 3)
        with self.assertLogs('editor', level='WARNING'):
            await self.worker().run(job)
        self.posts[1].edit_caption.side_effect = self.posts[1].save
        self.client.get_messages.reset_mock()
        self.store.retry(job)
        with self.assertLogs('editor', level='WARNING'):
            await self.worker().run(job)
        self.assertEqual(self.client.get_messages.await_args_list[0].args[1], [1, 2])
        self.assertEqual((job.retry_done, job.retry_fixed, job.failed, job.edited), (2, 1, 1, 2))
        self.assertNotIn(job.link(1), self.store.issues(job))
        self.assertIn(job.link(2), self.store.issues(job))
        self.posts[2].edit_caption.side_effect = self.posts[2].save
        self.store.resume(job)
        await self.worker().run(job)
        self.assertEqual((job.processed, job.edited, job.failed, job.issue_count), (3, 3, 0, 0))
        self.posts[3].edit_caption.assert_awaited_once()

    async def test_bulk_retry_recovers_initially_missing_ids_without_rescanning_range(self):
        job = self.store.create(1, 5)
        self.store.scanned(job, 5, [], unavailable=[2, 4], other_docs=[3])
        await self.worker().run(job)
        self.posts = {i: video(i) for i in range(1, 6)}
        self.posts[3].video = None
        self.posts[3].document = SimpleNamespace(file_name='a.zip', mime_type='application/zip')
        self.store.retry(job)
        await self.worker().run(job)
        self.assertEqual(self.client.get_messages.await_args_list[0].args[1], [2, 3, 4])
        self.assertEqual((job.edited, job.total, job.pending, job.unavailable), (2, 2, 0, 0))
        self.assertEqual((job.retry_done, job.retry_fixed, job.issue_count), (3, 2, 1))
        self.assertIn(job.link(3), self.store.issues(job))
        for mid in (1, 3, 5):
            self.posts[mid].edit_caption.assert_not_awaited()

    async def test_retry_is_scoped_and_rejects_unlisted_ids(self):
        first = self.store.create(1, 1)
        self.store.scanned(first, 1, [], unavailable=[1])
        await self.worker().run(first)
        second = self.store.create(1, 2)
        self.store.scanned(second, 2, [], unavailable=[2])
        await self.worker().run(second)
        with self.assertRaises(ValueError):
            self.store.retry(second, 1)
        self.assertEqual(self.store.load(second.id), second)
        other = Store(self.path, CHANNEL - 1)
        self.addCleanup(other.db.close)
        self.assertIsNone(other.load(first.id))
        self.assertIsNone(other.latest_created())

    async def test_retry_pause_and_restart_uses_saved_cursor(self):
        self.posts = {i: video(i) for i in range(1, 5)}
        job = self.store.create(1, 4)
        self.store.scanned(job, 4, [], unavailable=[1, 2, 3, 4])
        await self.worker().run(job)
        self.store.retry(job)
        worker = self.worker()

        def stop(*args, **kwargs):
            worker.stop.set()
            return self.posts[2].save(*args, **kwargs)

        self.posts[2].edit_caption.side_effect = stop
        await worker.run(job)
        self.assertEqual((job.state, job.retry_after, job.retry_fixed), ('paused', 2, 2))
        self.reopen()
        job = self.store.load(job.id)
        self.store.resume(job)
        self.client.get_messages.reset_mock()
        await self.worker().run(job)
        self.assertEqual(self.client.get_messages.await_args_list[0].args[1], [3, 4])
        self.assertEqual(
            (job.state, job.edited, job.retry_fixed, job.issue_count), ('completed', 4, 4, 0)
        )
        self.assertIn('Resolved 4', display(job))
        for post in self.posts.values():
            post.edit_caption.assert_awaited_once()

    async def test_legacy_completed_issues_are_retryable_after_upgrade(self):
        job = self.store.create(1, 2)
        job.scanned, job.total, job.edited = 2, 1, 1
        job.filename_only = job.unavailable = 1
        job.state = 'completed'
        legacy = vars(job).copy()
        for k in list(legacy):
            if k.startswith('retry_'):
                legacy.pop(k)
        with self.store.db as db:
            db.execute('UPDATE jobs SET data=? WHERE id=?', (json.dumps(legacy), job.id))
            db.execute('DROP TABLE issues')
            db.execute(
                'CREATE TABLE issues(job INTEGER, mid INTEGER, reason TEXT, PRIMARY KEY(job,mid))'
            )
            db.execute("INSERT INTO issues VALUES (1,1,'Filename only (metadata unavailable)')")
            db.execute("INSERT INTO issues VALUES (1,2,'Unavailable during scan')")
        self.reopen()
        job = self.store.load(1)
        self.assertIn('/retry 1 1', self.store.issues(job))
        self.posts = {i: video(i) for i in (1, 2)}
        self.store.retry(job)
        await self.worker().run(job)
        self.assertEqual((job.retry_fixed, job.total, job.edited, job.issue_count), (2, 2, 2, 0))
        self.assertIn('0 open issues', self.store.issues(job))

    async def test_retry_probes_again_and_keeps_filename_only_issue_when_unresolved(self):
        self.probe.return_value = {}
        self.posts[1] = video(1)
        job = self.store.create(1, 1)
        await self.worker().run(job)
        self.store.retry(job)
        await self.worker().run(job)
        self.assertEqual(self.probe.await_count, 2)
        self.assertEqual((job.total, job.edited, job.filename_only, job.retry_fixed), (1, 1, 1, 0))
        self.posts[1].edit_caption.assert_awaited_once()
        self.assertIn(job.link(1), self.store.issues(job))

    async def test_bulk_retry_does_not_overwrite_replaced_media(self):
        self.posts[1] = video(1)
        self.probe.return_value = {}
        job = self.store.create(1, 1)
        await self.worker().run(job)
        self.posts[1] = video(1, 'replacement')
        self.probe.return_value = DATA
        self.store.retry(job)
        await self.worker().run(job)
        self.posts[1].edit_caption.assert_not_awaited()
        self.assertEqual(job.issue_count, 1)
        self.store.retry(job, 1)
        await self.worker().run(job)
        self.posts[1].edit_caption.assert_awaited_once()
        self.assertEqual(job.issue_count, 0)

    async def test_bot_commands_default_to_active_then_newest_created(self):
        # Import the actual handlers without contacting Telegram or using deployment credentials.
        import os
        from importlib.util import module_from_spec, spec_from_file_location

        spec = spec_from_file_location('bot_under_test', Path(__file__).with_name('bot.py'))
        bot = module_from_spec(spec)
        env = {
            'API_ID': '1',
            'API_HASH': 'dummy',
            'BOT_TOKEN': '123:dummy',
            'WORKER_BOT_TOKENS': '',
            'ADMINS': '123',
            'CHANNEL_ID': str(CHANNEL),
            'DATA_DIR': str(self.path),
            'EDIT_DELAY': '0',
            'CHANNEL_EDIT_DELAY': '0',
            'CHANNEL_REQUEST_DELAY': '0',
        }
        with patch.dict(os.environ, env):
            spec.loader.exec_module(bot)
        self.addCleanup(bot.store.db.close)

        async def command(text):
            status = SimpleNamespace(edit_text=AsyncMock())
            message = SimpleNamespace(command=text.split(), reply_text=AsyncMock(return_value=status))
            await bot.handle(self.client, message)
            if bot.active:
                await bot.task
                return status.edit_text.await_args.args[0]
            return message.reply_text.await_args.args[0]

        self.posts = {i: video(i) for i in [5, 8, 9]}
        self.probe.return_value = {}
        first = await command('apply 5 5')
        self.assertIn('/retry 1 5', first)
        second = await command('apply 8 9')
        self.assertIn('/retry 2 8', second)
        self.assertNotIn('/retry 1 5', second)
        self.assertIn('Task #2', await command('issues'))
        self.assertIn('/retry 1 5', await command('issues 1'))
        self.assertIn('No matching', await command('retry 2 5'))
        self.assertIn('Use /retry', await command('retry'))
        self.assertIn('No matching', await command('retry 99'))
        self.probe.return_value = DATA
        result = await command('retry 1 5')
        self.assertIn('Resolved 1', result)
        self.assertIn('0 open issues', await command('issues 1'))
        self.assertIn('Task #2', await command('issues'))
        self.assertIn('2 open issues', await command('issues 2'))
        result = await command('retry 2')
        self.assertIn('Resolved 2', result)
        self.assertIn('0 open issues', await command('issues'))
        self.assertIsNone(self.store.load(3))

    async def test_individual_retry_checks_mislabeled_video_but_leaves_unknown_document_alone(self):
        for i in (1, 2):
            post = self.posts[i] = video(i)
            post.video, post.document = None, post.video
            post.document.file_name = f'{i}.bin'
            post.document.mime_type = 'application/octet-stream'
        job = self.store.create(1, 2)
        await self.worker().run(job)
        self.probe.assert_not_awaited()
        self.probe.side_effect = [
            {'streams': DATA['streams'], 'format': {'format_name': 'matroska,webm'}},
            {},
        ]
        for i in (1, 2):
            self.store.retry(job, i)
            await self.worker().run(job)
        self.assertEqual((job.edited, job.total, job.other_docs, job.issue_count), (1, 1, 1, 1))
        self.assertIn('720p', self.posts[1].caption)
        self.posts[2].edit_caption.assert_not_awaited()
        self.assertIn(job.link(2), self.store.issues(job))
