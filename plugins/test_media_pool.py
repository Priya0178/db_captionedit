"""Exercise the production metadata path with real Pyrofork file IDs and mock RPCs."""

import asyncio
import tempfile
import time
import unittest
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from pyrogram import raw
from pyrogram.errors import (
    AuthBytesInvalid,
    FileReferenceExpired,
    FloodPremiumWait,
    FloodWait,
)
from pyrogram.file_id import FileId, FileType

from editor import Editor, MetadataGate
from fleet import Fleet, TeamEditor
from media_pool import MediaReadError, rpc_name
from plugins.metadata import CHUNK
from plugins.test_fleet import CHANNEL, TOKENS, Channel, Session
from progress import Store

SAMPLE = b'a' * CHUNK
TRACKS = {
    'streams': [{'codec_type': 'video', 'height': 720}, {'codec_type': 'audio'}],
    'format': {'duration': '30', 'format_name': 'matroska,webm'},
}


def file_id(mid=1, dc=1, version=123):
    return FileId(
        file_type=FileType.VIDEO if mid % 2 else FileType.DOCUMENT,
        dc_id=dc,
        media_id=mid,
        access_hash=version,
        file_reference=b'private-reference',
    ).encode()


class PoolTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.store = Store(Path(directory.name), CHANNEL)
        self.addCleanup(self.store.db.close)
        self.channel = Channel()
        with patch('fleet.Client', side_effect=lambda *a, **kw: Session(self.channel, *a, **kw)):
            self.fleet = Fleet(TOKENS, self.store, reuse_media=True)
        self.addAsyncCleanup(self.fleet.close)
        await self.fleet.main.client.start()
        await self.fleet.start()
        self.connections = []
        self.requests = []
        self.failures = {}
        self.keys = self.enterContext(patch('media_pool.Auth'))
        self.keys.return_value.create = AsyncMock(return_value=b'opaque')
        self.enterContext(patch('media_pool.Session', side_effect=self.connect))
        self.probe = self.enterContext(patch('plugins.metadata.probe_prefix', return_value=TRACKS))
        self.gate = MetadataGate(self.store, 0)
        for slot in self.fleet.accounts:
            client = slot.client
            client.storage = SimpleNamespace(
                dc_id=AsyncMock(return_value=2), test_mode=AsyncMock(return_value=False)
            )
            client.invoke = self.handler(client, 2)
            original = client.post

            def post(mid, original=original):
                msg = original(mid)
                msg.video.file_id = file_id(mid)
                return msg

            client.post = post
        self.account = self.fleet.main
        self.client = self.account.client
        self.pool = self.account.pool
        self.editor = Editor(
            self.client, self.store, account=self.account, metadata_gate=self.gate, delay=0
        )

    def connect(self, client, dc, key, test_mode, is_media):
        self.assertTrue(is_media)
        connection = SimpleNamespace(
            start=AsyncMock(), stop=AsyncMock(), invoke=self.handler(client, dc)
        )
        self.connections.append(connection)
        return connection

    def handler(self, client, dc):
        async def handle(query, *, retries, sleep_threshold):
            self.assertEqual((retries, sleep_threshold), (0, 0))
            self.assertTrue(query.write())
            method = query.QUALNAME.removeprefix('functions.')
            self.requests.append((client.me.id, dc, method, getattr(query, 'offset', None)))
            await asyncio.sleep(0)
            if self.failures.get(method):
                exc = self.failures[method].pop(0)
                if exc:
                    raise exc
            if isinstance(query, raw.functions.auth.ExportAuthorization):
                self.assertEqual(dc, 2)
                return raw.types.auth.ExportedAuthorization(id=client.me.id, bytes=b'sensitive')
            if isinstance(query, raw.functions.auth.ImportAuthorization):
                self.assertEqual(query.id, client.me.id)
                return None
            self.assertIsInstance(query, raw.functions.upload.GetFile)
            self.assertEqual(query.limit, CHUNK)
            self.assertEqual(query.location.file_reference, b'private-reference')
            return raw.types.upload.File(type=raw.types.storage.FileUnknown(), mtime=0, bytes=SAMPLE)

        return handle

    async def test_five_bots_one_hundred_files_one_connection_each(self):
        team = TeamEditor(self.fleet, self.store, delay=0, workers=4, metadata_gate=self.gate)
        job = self.store.create(1, 100)
        await team.run(job)
        self.assertEqual((job.edited, job.failed, job.pending), (100, 0, 0))
        self.assertEqual(self.channel.edits, Counter(range(1, 101)))
        self.assertEqual(len(self.connections), 5)
        self.assertEqual(self.keys.call_count, 5)
        calls = Counter(x[2] for x in self.requests)
        self.assertEqual(
            calls, {'auth.ExportAuthorization': 5, 'auth.ImportAuthorization': 5, 'upload.GetFile': 100}
        )
        self.assertIn('opened 5 · reused 95', team.status())
        await self.fleet.close()
        for s in self.connections:
            s.stop.assert_awaited_once()

    async def test_home_dc_and_distinct_remote_connections(self):
        for dc in (2, 1, 3, 2, 1, 3):
            self.assertEqual(await self.pool.read(file_id(dc=dc), 0, CHUNK), SAMPLE)
        self.assertEqual(set(self.pool.sessions), {1, 3})
        self.assertEqual(self.keys.call_count, 2)

    async def test_every_rpc_reports_its_own_wait_and_keeps_unfinished_row(self):
        for i, method in enumerate(
            ('auth.ExportAuthorization', 'auth.ImportAuthorization', 'upload.GetFile')
        ):
            account = self.fleet.accounts[i]
            editor = Editor(account.client, self.store, account=account, metadata_gate=self.gate)
            job = self.store.create(i + 1, i + 1)
            self.failures[method] = [FloodWait(2063)]
            with self.assertLogs('editor', level='WARNING') as logs:
                task = asyncio.create_task(editor.run(job))
                async with asyncio.timeout(5):
                    while not editor.wait_until:
                        await asyncio.sleep(0.001)
                editor.stop.set()
                await asyncio.wait_for(task, 2)
            self.assertEqual((job.state, job.pending, job.failed), ('paused', 1, 0))
            self.assertGreater(self.store.wait_for_bot(account.bot_id), time.time() + 2120)
            self.assertFalse(self.channel.edits)
            line = ' '.join(logs.output)
            self.assertIn(f'{account.label} metadata chunks=0/4 FloodWait=2063s rpc={method} dc=1', line)
            self.assertNotIn('sensitive', line)
            self.assertNotIn('private-reference', line)
            if method != 'upload.GetFile':
                self.assertFalse(account.pool.sessions)
                self.connections[-1].stop.assert_awaited_once()
            else:
                self.assertEqual(len(account.pool.sessions), 1)

    async def test_flood_on_second_chunk_resumes_same_offset(self):
        self.probe.side_effect = [{}, TRACKS]
        self.failures['upload.GetFile'] = [None, FloodWait(1)]
        start = time.monotonic()
        with self.assertLogs('editor', level='WARNING') as logs:
            data = await asyncio.wait_for(self.editor.inspect(self.client.post(1).video), 6)
        self.assertGreaterEqual(time.monotonic() - start, 3)
        self.assertEqual(data, TRACKS)
        self.assertIn('chunks=1/4 FloodWait=1s rpc=upload.GetFile', ' '.join(logs.output))
        self.assertEqual([r[3] for r in self.requests if r[2] == 'upload.GetFile'], [0, CHUNK, CHUNK])
        self.assertEqual(len(self.connections), 1)

    async def test_invalid_import_and_disconnected_session_recover(self):
        self.failures['auth.ImportAuthorization'] = [AuthBytesInvalid()]
        with self.assertRaises(ConnectionError):
            await self.pool.read(file_id(), 0, CHUNK)
        self.assertFalse(self.pool.sessions)
        await self.pool.read(file_id(), 0, CHUNK)
        self.failures['upload.GetFile'] = [ConnectionError()]
        await self.editor.run(self.store.create(1, 1))
        self.assertEqual(len(self.connections), 3)
        for s in self.connections[:2]:
            s.stop.assert_awaited_once()
        self.assertEqual(self.channel.edits, Counter([1]))

    async def test_expired_reference_does_not_replace_caption(self):
        self.failures['upload.GetFile'] = [FileReferenceExpired()]
        job = self.store.create(1, 2)
        await self.editor.run(job)
        self.assertEqual((job.failed, job.edited, job.filename_only), (1, 1, 0))
        self.assertIn('FileReferenceExpired', self.store.issues(job))
        self.assertEqual(self.channel.edits, Counter([2]))
        self.assertEqual(self.client.post(1).caption, 'original')

    async def test_persistent_transport_error_preserves_queue(self):
        self.failures['upload.GetFile'] = [OSError(), OSError()]
        job = self.store.create(1, 1)
        with self.assertLogs('editor', level='ERROR'):
            await self.editor.run(job)
        job = self.store.load(job.id)
        self.assertEqual((job.state, job.pending, job.filename_only), ('paused', 1, 0))
        self.assertFalse(self.channel.edits)
        self.assertFalse(self.pool.sessions)
        self.store.resume(job)
        await self.editor.run(job)
        self.assertEqual(self.channel.edits, Counter([1]))

    async def test_cancel_during_import_closes_unpublished_session(self):
        self.failures['auth.ImportAuthorization'] = [asyncio.CancelledError()]
        with self.assertRaises(asyncio.CancelledError):
            await self.pool.read(file_id(), 0, CHUNK)
        self.connections[0].stop.assert_awaited_once()
        self.assertFalse(self.pool.sessions)

    async def test_reject_short_chunk_and_malformed_reference(self):
        with self.assertRaises(MediaReadError):
            await self.pool.read('invalid', 0, CHUNK)
        self.client.invoke = AsyncMock(
            return_value=raw.types.upload.File(type=raw.types.storage.FileUnknown(), mtime=0, bytes=b'x')
        )
        with self.assertRaises(MediaReadError):
            await self.pool.read(file_id(dc=2), 0, CHUNK)

    async def test_partial_final_block_must_match_document_size_exactly(self):
        self.client.invoke = AsyncMock(
            return_value=raw.types.upload.File(
                type=raw.types.storage.FileUnknown(), mtime=0, bytes=b'x' * 123
            )
        )
        actual = await self.pool.read(file_id(dc=2), 8, CHUNK, file_size=8 * CHUNK + 123)
        self.assertEqual(len(actual), 123)
        request = self.client.invoke.await_args.args[0]
        self.assertEqual((request.offset, request.limit), (8 * CHUNK, CHUNK))
        for size in (8 * CHUNK + 124, 8 * CHUNK + 122, 9 * CHUNK):
            with self.assertRaises(MediaReadError):
                await self.pool.read(file_id(dc=2), 8, CHUNK, file_size=size)
        self.client.invoke.reset_mock()
        with self.assertRaises(MediaReadError):
            await self.pool.read(file_id(dc=2), 9, CHUNK, file_size=8 * CHUNK + 123)
        self.client.invoke.assert_not_awaited()

    async def test_premium_wait_also_propagates(self):
        self.failures['upload.GetFile'] = [FloodPremiumWait(5)]
        with self.assertRaises(FloodPremiumWait) as raised:
            await self.pool.read(file_id(), 0, CHUNK)
        self.assertEqual(rpc_name(raised.exception), 'upload.GetFile')
        self.assertEqual(
            rpc_name(FloodWait(1, rpc_name='auth.ExportAuthorization')), 'auth.ExportAuthorization'
        )

    async def test_expired_reference_refreshed_once_after_wait(self):
        original = self.client.post

        def refreshed(mid):
            post = original(mid)
            if len(self.client.reads) >= 3:
                post.video.file_id = file_id(mid, version=456)
            return post

        self.client.post = refreshed
        self.failures['upload.GetFile'] = [FileReferenceExpired()]
        job = self.store.create(10, 10)
        await self.editor.run(job)
        self.assertEqual((job.edited, job.failed, job.filename_only), (1, 0, 0))
        self.assertEqual(self.channel.edits, Counter([10]))
        self.assertEqual(len(self.connections), 1)

    async def test_timeout_during_setup_leaves_no_cached_session(self):
        original = self.connect

        def blocking_session(*args, **kwargs):
            session = original(*args, **kwargs)
            session.start = asyncio.Event().wait
            return session

        with patch('media_pool.Session', side_effect=blocking_session), self.assertRaises(TimeoutError):
            async with asyncio.timeout(0.05):
                await self.pool.read(file_id(), 0, CHUNK)
        self.connections[0].stop.assert_awaited_once()
        self.assertFalse(self.pool.sessions)

    async def test_wait_while_concurrent_probes_queued_sends_no_more_requests(self):
        self.failures['upload.GetFile'] = [FloodWait(2037)]
        self.editor.workers = 4
        job = self.store.create(1, 4)
        task = asyncio.create_task(self.editor.run(job))
        try:
            async with asyncio.timeout(2):
                while not self.editor.wait_until:
                    await asyncio.sleep(0.01)
            await asyncio.sleep(0.05)
            self.assertEqual(sum(x[2] == 'upload.GetFile' for x in self.requests), 1)
        finally:
            self.editor.stop.set()
            await asyncio.wait_for(task, 2)
        self.assertEqual((job.pending, job.failed, job.edited), (4, 0, 0))

    async def test_no_overwrite_if_caption_changed_before_reference_refresh(self):
        original = self.client.post

        def edited(mid):
            post = original(mid)
            if len(self.client.reads) >= 3:
                post.caption = 'manually updated'
                post.video.file_id = file_id(mid, version=456)
            return post

        self.client.post = edited
        self.failures['upload.GetFile'] = [FileReferenceExpired()]
        job = self.store.create(11, 11)
        await self.editor.run(job)
        self.assertEqual((job.edited, job.failed), (0, 1))
        self.assertFalse(self.channel.edits)
        self.assertIn('Caption changed during edit', self.store.issues(job))
