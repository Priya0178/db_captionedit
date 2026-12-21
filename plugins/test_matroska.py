"""Bounded MKV recovery tests, using a local video when FFmpeg is installed."""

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
from plugins.metadata import CHUNK, caption_details, inspect_media, probe_prefix
from plugins.test_editor import CHANNEL, video
from progress import Store

EBML = bytes.fromhex('1a45dfa38b428288') + b'matroska'
SEGMENT = bytes.fromhex('18538067ff')
INFO = bytes.fromhex('1549a96683000102')
TRACKS = bytes.fromhex('1654ae6b8401020304')
ATTACHMENTS = bytes.fromhex('1941a469')
CLUSTER = bytes.fromhex('1f43b67580')
DATA = {'streams': [{'codec_type': 'video', 'height': 704}]}


def late_tracks():
    # A declared Attachments element ends 20 bytes into block 7. Intentionally
    # place a fake Tracks signature in its payload to catch unsafe byte searches.
    prefix = EBML + SEGMENT + INFO + ATTACHMENTS
    length = 7 * CHUNK + 20 - len(prefix) - 4
    first = prefix + ((1 << 28) | length).to_bytes(4, 'big') + TRACKS
    return {0: first.ljust(CHUNK, b'\0'), 7: (b'x' * 20 + TRACKS + CLUSTER).ljust(CHUNK, b'\0')}


class HeaderTests(unittest.IsolatedAsyncioTestCase):
    def test_requires_complete_elements_and_a_real_doctype(self):
        for block in (
            b'',
            b'not mkv',
            EBML + SEGMENT + INFO + TRACKS[:-1],
            EBML.replace(b'matroska', b'not-video') + SEGMENT + INFO + TRACKS,
            EBML + SEGMENT + b'\0' + INFO + TRACKS,
            EBML + SEGMENT + INFO + ATTACHMENTS + b'\xff' + TRACKS,
            EBML + SEGMENT + INFO + CLUSTER + TRACKS,
        ):
            self.assertIsNone(header_probe({0: block}, CHUNK, len(block))[0])

    def test_split_header_is_not_a_complete_track_list(self):
        full = EBML + SEGMENT + INFO + TRACKS
        for split in range(len(EBML), len(full)):
            partial = {0: full[:split]}
            self.assertEqual(header_probe(partial, split, len(full)), (None, 1))
            for pos in range(split, len(full), split):
                partial[pos // split] = full[pos : pos + split]
            self.assertEqual(header_probe(partial, split, len(full)), (full + CLUSTER, None))

    async def test_only_read_the_header_blocks_and_charge_each_one(self):
        blocks = late_tracks()
        read = AsyncMock(side_effect=lambda index, budget: (blocks[index], 0.01))
        seen = []
        with patch('plugins.metadata.probe_prefix', side_effect=[{}, DATA]) as probe:
            result = await inspect_media(
                None,
                SimpleNamespace(file_size=20 * CHUNK),
                max_chunks=2,
                read_chunk=read,
                on_chunk=lambda: seen.append(True),
            )
        self.assertEqual(result, DATA)
        self.assertEqual([call.args[0] for call in read.await_args_list], [0, 7])
        self.assertEqual(len(seen), 2)
        self.assertEqual(probe.await_args.args[0], [EBML + SEGMENT + INFO + TRACKS + CLUSTER])

    async def test_no_out_of_bounds_or_extra_reads(self):
        first = late_tracks()[0]
        for size, limit, expected in [
            (20 * CHUNK, 1, [0]),
            (7 * CHUNK + 100, 2, [0, 7]),
            (CHUNK, 4, []),
        ]:
            read = AsyncMock(
                side_effect=lambda i, budget, size=size: (first[: min(CHUNK, size - i * CHUNK)], 0)
            )
            with patch('plugins.metadata.probe_prefix', return_value={}):
                self.assertEqual(
                    await inspect_media(
                        None, SimpleNamespace(file_size=size), max_chunks=limit, read_chunk=read
                    ),
                    {},
                )
            self.assertEqual([call.args[0] for call in read.await_args_list], expected)
            self.assertLess(read.await_count * CHUNK, size)

    async def test_wait_and_transport_error_on_second_read_propagate(self):
        for exc in (FloodWait(10), TimeoutError()):
            read = AsyncMock(side_effect=[(late_tracks()[0], 0), exc])
            with patch('plugins.metadata.probe_prefix', return_value={}), self.assertRaises(type(exc)):
                await inspect_media(None, SimpleNamespace(file_size=10 * CHUNK), read_chunk=read)
            self.assertEqual(read.await_args.args[0], 7)

    async def test_successful_regular_probe_needs_no_header_recovery(self):
        data = {
            'streams': [{'codec_type': 'video', 'height': 704}, {'codec_type': 'audio'}],
            'format': {'format_name': 'matroska,webm', 'duration': '12'},
        }
        read = AsyncMock(return_value=(late_tracks()[0], 0))
        with (
            patch('plugins.metadata.probe_prefix', return_value=data),
            patch('plugins.metadata.header_probe') as fallback,
        ):
            self.assertEqual(
                await inspect_media(None, SimpleNamespace(file_size=10 * CHUNK), read_chunk=read), data
            )
        fallback.assert_not_called()
        read.assert_awaited_once()


@unittest.skipUnless(shutil.which('ffmpeg') and shutil.which('ffprobe'), 'needs FFmpeg')
class MkvRetryTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_embedded_attachment_recovers_only_the_listed_post(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            attachment = root / 'large.bin'
            with attachment.open('wb') as fh:
                fh.truncate(7 * CHUNK)
            (root / 'sample.srt').write_text('1\n00:00:00,000 --> 00:00:01,000\nHello\n')
            # No external media or live Telegram API calls.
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
                    'sample.srt',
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
                    'srt',
                    '-attach',
                    'large.bin',
                    '-metadata:s:t:0',
                    'mimetype=application/octet-stream',
                    'video.mkv',
                ],
                cwd=tmp,
                check=True,
                timeout=20,
            )
            path = root / 'video.mkv'
            post = video(12538)
            post.video.file_size = path.stat().st_size
            wanted = caption_details(await probe_prefix([path.read_bytes()]))
            self.assertEqual(wanted, '🎬720p ⏳5s\n🔊Hindi, English\n💬English')
            store = Store(root, CHANNEL)
            self.addCleanup(store.db.close)
            reads = []

            async def stream(file_id, offset, limit):
                with path.open('rb') as f:
                    for index in range(offset, offset + limit):
                        reads.append(index)
                        yield f.read(CHUNK)

            async def messages(channel, ids, replies):
                self.assertEqual(ids, [12538])
                return [copy(post)]

            client = SimpleNamespace(get_messages=messages, stream_media=stream)
            job = store.create(12538, 12539)
            store.scanned(job, 2, [(12538, '12538'), (12539, '12539')])
            store.finish(job, 12539, 'edited')
            with patch('editor.inspect_media', return_value={}):
                await Editor(client, store, delay=0).run(job)
            self.assertEqual((job.filename_only, job.issue_count), (1, 1))
            self.assertEqual(post.caption, '12538.mkv')
            store.retry(job)
            await Editor(client, store, delay=0).run(job)
            self.assertEqual(reads, [0])
            self.assertEqual(post.caption, '12538.mkv\n\n' + wanted)
            self.assertEqual((job.processed, job.edited, job.retry_fixed, job.issue_count), (2, 2, 1, 0))
            self.assertEqual(store.load(job.id).filename_only, 0)
