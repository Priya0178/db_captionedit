"""Offline video document tests. All remote reads use deterministic stand-ins."""

import asyncio
import shutil
import subprocess
import tempfile
import unittest
from copy import copy
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from pyrogram.errors import FloodWait

from editor import Editor
from plugins.matroska import header_probe
from plugins.media_headers import Blocks, MissingBlock, movie_header
from plugins.metadata import (
    CHUNK,
    ProbeMiss,
    caption_details,
    inspect_media,
    probe_prefix,
)
from plugins.test_editor import CHANNEL, video
from plugins.test_matroska import EBML, INFO, SEGMENT, TRACKS
from progress import Store


def box(tag, data):
    return (len(data) + 8).to_bytes(4, 'big') + tag + data


def indexed_mkv(target):
    # The SeekPosition is relative to the first byte after the Segment header.
    pair = bytes.fromhex('53ab84') + TRACKS[:4] + bytes.fromhex('53ac84') + target.to_bytes(4, 'big')
    entry = bytes.fromhex('4dbb') + bytes([0x80 + len(pair)]) + pair
    seek = bytes.fromhex('114d9b74') + bytes([0x80 + len(entry)]) + entry
    return EBML + SEGMENT + seek + INFO + bytes.fromhex('1f43b675ff')


class IndexTests(unittest.IsolatedAsyncioTestCase):
    def test_seekhead_uses_declared_relative_position_and_validates_actual_id(self):
        pos = 9 * CHUNK + 23
        first = indexed_mkv(pos - len(EBML + SEGMENT))
        blocks = {0: first.ljust(CHUNK, b'\0')}
        self.assertEqual(header_probe(blocks, CHUNK, 10 * CHUNK), (None, 9))
        blocks[9] = b'\0' * 23 + INFO
        self.assertEqual(header_probe(blocks, CHUNK, 10 * CHUNK), (None, None))
        blocks[9] = b'\0' * 23 + TRACKS
        compact, needed = header_probe(blocks, CHUNK, 10 * CHUNK)
        self.assertIsNone(needed)
        self.assertTrue(compact.startswith(EBML + SEGMENT + INFO + TRACKS))

    def test_extended_mdat_and_missing_moov_are_bounded(self):
        target = 4098 * CHUNK
        first = b'\x00\x00\x00\x01mdat' + target.to_bytes(8, 'big') + b'moov'
        blocks = {0: first}
        with self.assertRaises(MissingBlock) as caught:
            movie_header(Blocks(blocks, CHUNK, target + 100))
        self.assertEqual(caught.exception.args[0], 4098)
        # A marker inside a sample is never treated as an index.
        self.assertIsNone(movie_header(Blocks(blocks, CHUNK, target)))
        for malformed in (b'\0\0\0\x06mdat', b'\xff\xff\xff\xffmoov', b'\0\0\0\x01mdat'):
            with self.assertRaises(ValueError):
                movie_header(Blocks({0: malformed}, CHUNK, 100))

    async def test_movie_read_is_paced_and_propagates_wait(self):
        first = (5 * CHUNK).to_bytes(4, 'big') + b'mdat'
        get = AsyncMock(side_effect=[(first, 0), FloodWait(10)])
        with patch('plugins.metadata.probe_prefix', return_value={}), self.assertRaises(FloodWait):
            await inspect_media(None, SimpleNamespace(file_size=6 * CHUNK), read_chunk=get)
        self.assertEqual([x.args[0] for x in get.await_args_list], [0, 5])

    async def test_legacy_stream_seeks_and_closes(self):
        offsets, closed = [], []

        async def stream(file_id, offset, limit):
            offsets.append(offset)
            try:
                yield (
                    (5 * CHUNK).to_bytes(4, 'big') + b'mdat'
                    if not offset
                    else box(b'moov', box(b'mvhd', b'x'))
                )
            finally:
                closed.append(offset)

        gate = AsyncMock()
        data = {'streams': [{'codec_type': 'video', 'height': 704}]}
        with patch('plugins.metadata.probe_prefix', side_effect=[{}, data]):
            result = await inspect_media(
                SimpleNamespace(stream_media=stream),
                SimpleNamespace(file_id='mock', file_size=6 * CHUNK),
                before_chunk=gate,
            )
        self.assertEqual(result, data)
        self.assertEqual(offsets, [0, 5])
        self.assertEqual(closed, offsets)
        self.assertEqual(gate.await_count, 2)

    async def test_retry_uses_extra_budget_while_normal_probe_remains_capped(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = Store(Path(tmp), CHANNEL)
            self.addCleanup(store.db.close)
            msg = video(10)
            msg.document, msg.video = msg.video, None
            msg.document.file_size = 20 * CHUNK
            reads = []

            async def stream(file_id, offset, limit):
                reads.append(limit)
                for _ in range(limit):
                    yield b'x'

            async def probe(parts):
                if len(parts) < 5:
                    return {}
                return {'streams': [{'codec_type': 'video', 'height': 704}]}

            async def messages(channel, ids, replies):
                return [copy(msg)]

            client = SimpleNamespace(get_messages=messages, stream_media=stream)
            job = store.create(10, 10)
            with patch('plugins.metadata.probe_prefix', new=probe):
                await Editor(client, store, delay=0).run(job)
                self.assertEqual(job.filename_only, 1)
                self.assertIn('4/4 chunks', store.issues(job))
                store.retry(job)
                await Editor(client, store, delay=0).run(job)
            self.assertEqual(reads, [4, 8])
            self.assertEqual((job.processed, job.issue_count, job.retry_fixed), (1, 0, 1))
            self.assertIn('720p', msg.caption)
            self.assertIsNotNone(store.cached('v2:8:10'))

    async def test_failure_diagnostics_and_no_downgrade_on_retry(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = Store(Path(tmp), CHANNEL)
            self.addCleanup(store.db.close)
            msg = video(100)

            async def messages(channel, ids, replies):
                return [copy(msg)]

            client = SimpleNamespace(get_messages=messages)
            job = store.create(100, 100)
            miss = ProbeMiss('MKV · missing index · 4/4 chunks')
            with patch('editor.inspect_media', return_value=miss):
                await Editor(client, store, delay=0).run(job)
                msg.caption = 'Manually added metadata'
                store.retry(job)
                await Editor(client, store, delay=0).run(job)
                self.assertEqual(msg.caption, 'Manually added metadata')
                self.assertIn('missing index', store.issues(job))
                self.assertEqual((job.filename_only, job.retry_fixed, job.issue_count), (1, 0, 1))
                req = SimpleNamespace(reply_text=AsyncMock())
                await Editor(client, store, delay=0).preview(req, 100, 100)
                self.assertIn('missing index', req.reply_text.await_args.args[0])
                msg.edit_caption.assert_awaited_once()

    @unittest.skipUnless(shutil.which('ffmpeg') and shutil.which('ffprobe'), 'needs FFmpeg')
    async def test_late_movie_header_recovers_document_on_first_pass(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'sub.srt').write_text('1\n00:00:00,000 --> 00:00:01,000\nHello\n')
            await asyncio.to_thread(
                subprocess.run,
                [
                    'ffmpeg',
                    '-nostdin',
                    '-v',
                    'error',
                    '-f',
                    'lavfi',
                    '-i',
                    'color=s=1280x704:r=1',
                    '-f',
                    'lavfi',
                    '-i',
                    'sine=frequency=300',
                    '-f',
                    'lavfi',
                    '-i',
                    'sine=frequency=500',
                    '-i',
                    'sub.srt',
                    '-map',
                    '0:v',
                    '-map',
                    '1:a',
                    '-map',
                    '2:a',
                    '-map',
                    '3:s',
                    '-metadata:s:a:0',
                    'language=hin',
                    '-metadata:s:a:1',
                    'language=eng',
                    '-metadata:s:s:0',
                    'language=eng',
                    '-t',
                    '5',
                    '-c:v',
                    'mpeg4',
                    '-c:a',
                    'aac',
                    '-c:s',
                    'mov_text',
                    'late.mp4',
                ],
                cwd=root,
                check=True,
                timeout=20,
            )
            raw = (root / 'late.mp4').read_bytes()
            offset = raw.index(b'moov') - 4
            padding = box(b'free', b'\0' * (7 * CHUNK))
            raw = raw[:offset] + padding + raw[offset:]
            self.assertFalse(caption_details(await probe_prefix([raw[: 4 * CHUNK]])))
            media = SimpleNamespace(
                file_size=len(raw), file_name='file.mkv', mime_type='application/octet-stream'
            )
            reads = []

            async def read(index, budget):
                part = raw[index * CHUNK : (index + 1) * CHUNK]
                reads.append((index, len(part)))
                return part, 0.01

            result = await inspect_media(None, media, read_chunk=read)
            self.assertEqual([i for i, n in reads], [0, 7])
            self.assertLess(sum(n for i, n in reads), 2 * CHUNK)
            self.assertEqual(caption_details(result), '🎬720p ⏳5s\n🔊Hindi, English\n💬English')
