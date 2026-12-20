import asyncio
import json
import tempfile
import unittest
from copy import copy
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from pyrogram.enums import MessageEntityType
from pyrogram.errors import BadRequest, FloodWait, MessageNotModified

from editor import CAPTION_PREFIX, Editor, bold_caption
from progress import Store, display

CHANNEL = -1001234567890
DATA = {'streams': [{'codec_type': 'video', 'width': 1280, 'height': 720}]}


def video(mid, uid=None):
    media = SimpleNamespace(
        file_unique_id=uid or str(mid),
        file_name=f'{mid}.mkv',
        mime_type='video/x-matroska',
        file_size=5000000,
        file_id=str(mid),
    )
    post = SimpleNamespace(
        id=mid,
        empty=False,
        video=media,
        document=None,
        caption='old',
        caption_entities=[],
        reply_markup=None,
    )

    def apply_caption(caption, **kwargs):
        post.caption = caption
        post.caption_entities = kwargs['caption_entities']
        return copy(post)

    post.save = apply_caption
    post.edit_caption = AsyncMock(side_effect=apply_caption)
    return post


class EditorTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        self.reopen()
        self.messages = {}
        self.client = SimpleNamespace(get_messages=AsyncMock(side_effect=self.fetch))
        probe = patch('editor.inspect_media', new_callable=AsyncMock, return_value=DATA)
        self.probe = probe.start()
        self.addCleanup(probe.stop)
        self.editor = self.worker()

    def reopen(self):
        self.store = Store(self.path, CHANNEL)
        self.addCleanup(self.store.db.close)

    def worker(self):
        return Editor(self.client, self.store, delay=0, workers=3)

    async def fetch(self, channel, ids, replies):
        self.assertEqual(channel, CHANNEL)
        self.assertEqual(replies, 0)
        self.assertLessEqual(len(ids), 200)
        return [copy(self.messages[i]) for i in ids if i in self.messages]

    def snapshot(self):
        return json.loads((self.path / 'progress.json').read_text())

    async def test_scan_counts_only_video_and_tracks_real_edits(self):
        self.messages = {i: video(i) for i in (2, 4, 5, 6)}
        self.messages[4].document, self.messages[4].video = self.messages[4].video, None
        self.messages[5].caption = '5.mkv\n\n🎬720p ⏳None\n🔊None\n💬None'
        self.messages[5].caption_entities = [bold_caption(self.messages[5].caption)]

        def already_applied(*args, **kwargs):
            self.messages[6].save(*args, **kwargs)
            raise MessageNotModified()

        self.messages[6].edit_caption.side_effect = already_applied
        self.messages[7] = SimpleNamespace(id=7, empty=False, video=None, document=None)
        self.messages[8] = SimpleNamespace(id=8, empty=True)
        job = self.store.create(1, 10)
        self.assertIsNone(self.snapshot()['pending'])
        self.assertIsNone(self.snapshot()['last_edited_link'])
        await self.editor.run(job)
        self.assertEqual((job.scanned, job.total, job.edited, job.unchanged), (10, 4, 2, 2))
        self.messages[5].edit_caption.assert_not_awaited()
        snap = self.snapshot()
        self.assertEqual(snap['start_link'], 'https://t.me/c/1234567890/1')
        self.assertEqual(snap['last_edited_link'], 'https://t.me/c/1234567890/4')
        self.assertEqual(snap['last_processed_link'], 'https://t.me/c/1234567890/6')
        self.assertEqual(snap['pending'], 0)
        self.assertIn('100.0%', display(job))

    async def test_scan_error_and_resume_at_first_unread_batch(self):
        self.messages = {1: video(1), 255: video(255)}
        job = self.store.create(1, 300)
        first = [self.messages[1]] + [
            SimpleNamespace(id=i, empty=False, video=None, document=None) for i in range(2, 201)
        ]
        self.client.get_messages.side_effect = [first, RuntimeError('read failed')]
        with self.assertLogs('editor', level='ERROR'):
            await self.editor.run(job)
        self.assertEqual(self.snapshot()['scanned_to'], 200)
        self.assertEqual(self.snapshot()['state'], 'paused')
        self.reopen()
        job = self.store.load()
        self.store.resume(job)
        self.client.get_messages.side_effect = self.fetch
        await self.worker().run(job)
        self.assertEqual(self.client.get_messages.await_args_list[2].args[1][0], 201)
        self.assertEqual((job.total, job.edited), (2, 2))

    async def test_stop_resume_keeps_original_and_skips_finished_files(self):
        self.messages = {i: video(i) for i in range(1, 9)}

        def stop_after_send(*args, **kwargs):
            self.messages[2].save(*args, **kwargs)
            self.editor.stop.set()

        self.messages[2].edit_caption.side_effect = stop_after_send
        job = self.store.create(1, 8)
        await self.editor.run(job)
        self.assertEqual((job.state, job.last_edited, job.pending), ('paused', 2, 6))
        self.reopen()
        job = self.store.load()
        self.store.resume(job)
        await self.worker().run(job)
        self.assertEqual((job.state, job.edited, job.pending), ('completed', 8, 0))
        for message in self.messages.values():
            message.edit_caption.assert_awaited_once()
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM backups').fetchone()[0], 8)

    async def test_crash_after_telegram_accepted_before_sqlite_commit(self):
        msg = self.messages[5] = video(5)
        job = self.store.create(5, 5)
        self.store.scanned(job, 1, [(5, '5')])
        self.store.prepare(job, msg, CAPTION_PREFIX + 'new')
        msg.caption = 'new'
        msg.caption_entities = [bold_caption(msg.caption)]
        self.store.db.close()
        self.reopen()
        job = self.store.load()
        self.assertEqual(job.state, 'paused')
        self.store.resume(job)
        await self.worker().run(job)
        self.assertEqual(job.unchanged, 1)
        self.probe.assert_not_awaited()
        msg.edit_caption.assert_not_awaited()
        self.assertEqual(self.store.db.execute('SELECT caption FROM backups').fetchone()[0], 'old')

    async def test_retry_only_failed_and_skip_replaced_media(self):
        self.messages = {i: video(i) for i in range(1, 4)}
        self.messages[1].edit_caption.side_effect = BadRequest('error')
        job = self.store.create(1, 3)
        await self.editor.scan(job)
        self.messages[2] = video(2, 'changed')
        with self.assertLogs('editor', level='WARNING'):
            await self.editor.run(job)
        self.messages[1].edit_caption.side_effect = self.messages[1].save
        self.assertEqual((job.state, job.edited, job.skipped, job.failed), ('errors', 1, 1, 1))
        self.store.resume(job)
        await self.worker().run(job)
        self.assertEqual((job.state, job.edited, job.failed), ('completed', 2, 0))
        self.messages[2].edit_caption.assert_not_awaited()
        self.messages[3].edit_caption.assert_awaited_once()

    async def test_concurrent_probes_ordered_edits_and_duplicate_cache(self):
        busy = peak = 0
        sent = []

        async def probe(_client, media, *args):
            nonlocal busy, peak
            busy += 1
            peak = max(peak, busy)
            await asyncio.sleep(0.01 if media.file_id == '1' else 0)
            busy -= 1
            return DATA

        self.probe.side_effect = probe
        for i in range(1, 12):
            msg = self.messages[i] = video(i, str(i % 4))

            def record(*args, mid=i, **kwargs):
                sent.append(mid)
                return self.messages[mid].save(*args, **kwargs)

            msg.edit_caption.side_effect = record
        await self.editor.run(self.store.create(1, 11))
        self.assertEqual(sent, list(range(1, 12)))
        self.assertEqual(peak, 3)
        self.assertEqual(self.probe.await_count, 4)
        self.reopen()
        await self.worker().run(self.store.create(1, 11))
        self.assertEqual(self.probe.await_count, 4)

    async def test_flood_wait_stops_without_skipping_file(self):
        self.messages[1] = video(1)
        self.messages[1].edit_caption.side_effect = FloodWait(60)
        job = self.store.create(1, 1)
        running = asyncio.create_task(self.editor.run(job))
        async with asyncio.timeout(2):
            while not job.wait_until:
                await asyncio.sleep(0.01)
            self.editor.stop.set()
            await running
        self.assertEqual((job.state, job.pending, job.failed), ('paused', 1, 0))
        self.assertGreater(self.snapshot()['wait_until'], 0)

    async def test_preview_only_probes_three_and_keeps_job(self):
        self.messages = {i: video(i) for i in range(1, 10)}
        job = self.store.create(1, 100)
        request = SimpleNamespace(reply_text=AsyncMock())
        shown = await self.editor.preview(request, 1, 100)
        self.assertEqual((shown, self.probe.await_count), (3, 3))
        self.assertEqual(self.store.load(), job)
        for msg in self.messages.values():
            msg.edit_caption.assert_not_awaited()

    async def test_empty_scan_and_previous_job_lookup(self):
        job = self.store.create(1, 100)
        await self.editor.run(job)
        self.assertEqual((job.state, job.total), ('completed', 0))
        self.assertIn('100.0%', display(job))
        self.store.create(101, 200)
        self.assertEqual(self.store.load(job.id), job)
        self.assertIsNone(self.store.load(9999))

    async def test_scan_bar_never_rounds_up_to_complete(self):
        job = self.store.create(1, 100000)
        job.scanned = 99999
        self.assertIn('99.9%', display(job))
        self.assertNotIn('100.0%', display(job))

    async def test_repeated_flood_wait_retries_the_same_edit(self):
        msg = self.messages[1] = video(1)

        def limited(*args, **kwargs):
            if msg.edit_caption.await_count < 3:
                raise FloodWait(msg.edit_caption.await_count * 10)
            return msg.save(*args, **kwargs)

        msg.edit_caption.side_effect = limited
        job = self.store.create(1, 1)
        with patch('editor.time.time', return_value=100) as clock:

            async def advance(seconds):
                clock.return_value += max(0, seconds)

            self.editor.wait = advance
            await self.editor.run(job)
            self.assertEqual(clock.return_value, 132)
        self.assertEqual((job.edited, job.failed, job.pending), (1, 0, 0))
        self.assertEqual(msg.edit_caption.await_count, 3)

    async def test_preview_and_edit_apply_real_bold_even_when_text_matches(self):
        msg = self.messages[1] = video(1)
        msg.video.file_name = '🎞️ <Film> & **demo**.mkv'
        msg.caption = '🎞️ <Film> & **demo**.mkv\n\n🎬720p ⏳None\n🔊None\n💬None'
        msg.reply_markup = object()
        request = SimpleNamespace(reply_text=AsyncMock())
        await self.editor.preview(request, 1, 1)
        preview = request.reply_text.await_args
        self.assertEqual(preview.args[0], 'Message 1\n\n' + msg.caption)
        (entity,) = preview.kwargs['entities']
        self.assertEqual(entity.type, MessageEntityType.BOLD)
        self.assertEqual(entity.offset, len('Message 1\n\n'))
        expected_length = len(msg.caption.encode('utf-16-le')) // 2
        self.assertEqual(entity.length, expected_length)
        await self.editor.run(self.store.create(1, 1))
        edit = msg.edit_caption.await_args
        self.assertEqual(edit.args[0], msg.caption)
        self.assertIs(edit.kwargs['reply_markup'], msg.reply_markup)
        (entity,) = edit.kwargs['caption_entities']
        self.assertEqual(entity.type, MessageEntityType.BOLD)
        self.assertEqual((entity.offset, entity.length), (0, expected_length))

    async def test_old_cache_and_pending_target_are_rebuilt(self):
        msg = self.messages[1] = video(1)
        job = self.store.create(1, 1)
        self.store.scanned(job, 1, [(1, '1')])
        self.store.prepare(job, msg, '1.mkv\n\n🎬 Resolution: 1280x720 (720p)')
        self.store.cache('v1:4:1', '🎬 Resolution: 1280x720 (720p)')
        await self.editor.run(job)
        self.probe.assert_awaited_once()
        self.assertEqual(msg.edit_caption.await_args.args[0], '1.mkv\n\n🎬720p ⏳None\n🔊None\n💬None')

    async def test_resume_reuses_cached_details_with_each_filename(self):
        self.messages = {i: video(i, 'same') for i in (1, 2)}
        job = self.store.create(1, 2)
        await self.editor.scan(job)
        details = '🎬720p ⏳1h2m3s\n🔊Hindi\n💬English'
        self.store.cache('v2:4:same', details)
        self.store.prepare(job, self.messages[1], 'v2:' + details)
        self.store.prepare(job, self.messages[2], 'v3:2.mkv\n' + details)
        await self.editor.run(job)
        self.probe.assert_not_awaited()
        for mid, msg in self.messages.items():
            self.assertEqual(msg.edit_caption.await_args.args[0], f'{mid}.mkv\n\n{details}')

    async def test_bold_filename_fallback_is_literal(self):
        msg = self.messages[1] = video(1)
        msg.video.file_name = '🎬 <Clip> & **demo**.mkv'
        self.probe.return_value = {}
        await self.editor.run(self.store.create(1, 1))
        edit = msg.edit_caption.await_args
        self.assertEqual(edit.args[0], msg.video.file_name)
        (entity,) = edit.kwargs['caption_entities']
        self.assertEqual(entity.type, MessageEntityType.BOLD)
        self.assertEqual(entity.length, len(msg.video.file_name.encode('utf-16-le')) // 2)

    async def test_partial_batches_recover_only_missing_ids_at_each_phase(self):
        self.messages = {i: video(i) for i in (1, 2, 3)}
        responses = [[1], [2, 3], [1, 2], [3], [2, 3], [1], [1, 2, 3]]

        async def fetch(channel, ids, replies):
            return [copy(self.messages[i]) for i in responses.pop(0)]

        self.client.get_messages.side_effect = fetch
        job = self.store.create(1, 3)
        await self.editor.run(job)
        self.assertEqual((job.edited, job.unavailable, job.failed), (3, 0, 0))
        self.assertEqual(
            [call.args[1] for call in self.client.get_messages.await_args_list],
            [[1, 2, 3], [2, 3], [1, 2, 3], [3], [1, 2, 3], [1], [1, 2, 3]],
        )
        for msg in self.messages.values():
            msg.edit_caption.assert_awaited_once()

    async def test_unavailable_scan_ids_have_links_without_inflating_unchanged(self):
        self.messages = {1: video(1), 3: SimpleNamespace(id=3, empty=True)}
        job = self.store.create(1, 3)
        await self.editor.run(job)
        self.assertEqual((job.total, job.edited, job.unchanged, job.unavailable), (1, 1, 0, 2))
        self.assertIn('Unavailable IDs 2', display(job))
        self.reopen()
        report = self.store.issues(self.store.load())
        self.assertIn(job.link(2), report)
        self.assertIn(job.link(3), report)

    async def test_unchanged_old_caption_is_retried_and_verified(self):
        msg = self.messages[1] = video(1)

        def lost_first_send(*args, **kwargs):
            if msg.edit_caption.await_count == 1:
                return None
            return msg.save(*args, **kwargs)

        msg.edit_caption.side_effect = lost_first_send
        job = self.store.create(1, 1)
        await self.editor.run(job)
        self.assertEqual(msg.edit_caption.await_count, 2)
        self.assertEqual((job.edited, job.unchanged, job.failed), (1, 0, 0))
        self.assertIn('720p', msg.caption)

    async def test_unconfirmed_edit_is_retryable_and_never_reported_as_success(self):
        self.messages = {1: video(1), 2: video(2)}
        msg = self.messages[2]
        msg.edit_caption.side_effect = None
        msg.edit_caption.return_value = None
        job = self.store.create(1, 2)
        await self.editor.run(job)
        self.assertEqual(msg.edit_caption.await_count, 2)
        self.assertEqual((job.edited, job.unchanged, job.failed, job.last_edited), (1, 0, 1, 1))
        self.assertEqual(job.state, 'errors')
        self.assertIn(job.link(2), self.store.issues(job))
        self.reopen()
        job = self.store.load()
        msg.edit_caption.side_effect = msg.save
        self.store.resume(job)
        await self.worker().run(job)
        self.assertEqual((job.edited, job.failed, job.last_edited), (2, 0, 2))
        self.assertNotIn(job.link(2), self.store.issues(job))
        self.messages[1].edit_caption.assert_awaited_once()

    async def test_no_automatic_overwrite_when_caption_changes_during_confirmation(self):
        msg = self.messages[1] = video(1)

        def concurrent_change(*args, **kwargs):
            msg.caption = 'another admin edited this'

        msg.edit_caption.side_effect = concurrent_change
        job = self.store.create(1, 1)
        await self.editor.run(job)
        msg.edit_caption.assert_awaited_once()
        self.assertEqual((job.edited, job.failed), (0, 1))
        self.assertIn('Caption changed', self.store.issues(job))

    async def test_missing_after_scan_is_retryable(self):
        msg = self.messages[1] = video(1)
        job = self.store.create(1, 1)
        await self.editor.scan(job)
        self.messages.clear()
        await self.editor.run(job)
        self.assertEqual((job.failed, job.skipped, job.unchanged), (1, 0, 0))
        self.assertIn('Unavailable after scan', self.store.issues(job))
        self.messages[1] = msg
        self.store.resume(job)
        await self.worker().run(job)
        self.assertEqual((job.edited, job.failed), (1, 0))

    async def test_resume_relabels_v4_pending_target_and_v2_cache(self):
        msg = self.messages[1] = video(1)
        job = self.store.create(1, 1)
        self.store.scanned(job, 1, [(1, '1')])
        details = '🎬1440p ⏳1m30s\n🔊English\n💬None'
        self.store.cache('v2:4:1', details)
        self.store.prepare(job, msg, 'v4:1.mkv\n\n' + details)
        await self.editor.run(job)
        self.probe.assert_not_awaited()
        self.assertEqual(msg.caption, '1.mkv\n\n🎬4k ⏳1m30s\n🔊English\n💬None')

    async def test_filename_only_is_visible_as_subset(self):
        self.messages[1] = video(1)
        self.probe.return_value = {}
        job = self.store.create(1, 1)
        await self.editor.run(job)
        self.assertEqual((job.filename_only, job.edited, job.processed), (1, 1, 1))
        self.assertIn('Filename only', self.store.issues(job))

    async def test_lost_response_is_read_back_before_resending(self):
        msg = self.messages[1] = video(1)

        def timeout(*args, **kwargs):
            msg.save(*args, **kwargs)
            raise TimeoutError()

        msg.edit_caption.side_effect = timeout
        job = self.store.create(1, 1)
        with self.assertLogs('editor', level='WARNING'):
            await self.editor.run(job)
        msg.edit_caption.assert_awaited_once()
        self.assertEqual((job.edited, job.failed), (1, 0))

    async def test_other_documents_and_issue_pagination(self):
        msg = self.messages[1] = video(1)
        msg.video, msg.document = (
            None,
            SimpleNamespace(file_name='file.zip', mime_type='application/zip'),
        )
        job = self.store.create(1, 11)
        await self.editor.run(job)
        self.assertEqual((job.total, job.other_docs, job.unavailable), (0, 1, 10))
        msg.edit_caption.assert_not_awaited()
        page = self.store.issues(job)
        self.assertIn('Document not identified as video', page)
        self.assertIn(f'/issues {job.id} 2', page)
        self.assertIn(job.link(11), self.store.issues(job, 2))
