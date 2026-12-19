import unittest
from types import SimpleNamespace

from pyrogram.errors import FloodWait

from metadata import CHUNK, format_caption, inspect_media, make_caption


class MetadataTests(unittest.IsolatedAsyncioTestCase):
    def test_quality_ranges_include_both_boundaries(self):
        for height, expected in (
            (None, 'None'),
            (0, 'None'),
            (1, '480p'),
            (360, '480p'),
            (480, '480p'),
            (481, '720p'),
            (720, '720p'),
            (721, '1080p'),
            (1080, '1080p'),
            (1081, '4k'),
            (1440, '4k'),
            (2160, '4k'),
            (2161, '2161p'),
        ):
            with self.subTest(height=height):
                data = {'streams': [{'codec_type': 'video', 'height': height, 'duration': 5}]}
                self.assertEqual(
                    make_caption('file.mkv', data), f'file.mkv\n\n🎬{expected} ⏳5s\n🔊None\n💬None'
                )

    def test_exact_caption_and_separate_language_lists(self):
        data = {
            'streams': [
                {'codec_type': 'video', 'height': 100, 'disposition': {'attached_pic': 1}},
                {'codec_type': 'video', 'width': 854, 'height': 480},
                {'codec_type': 'audio', 'tags': {'language': 'hin'}},
                {'codec_type': 'audio', 'tags': {'language': 'eng'}},
                {'codec_type': 'audio', 'tags': {'language': 'HI-in'}},
                {'codec_type': 'audio', 'tags': {'language': 'und'}},
                {'codec_type': 'subtitle', 'tags': {'language': 'en'}},
                {'codec_type': 'subtitle', 'tags': {'language': 'ENG'}},
            ],
            'format': {'duration': '5704.28'},
        }
        self.assertEqual(
            make_caption('movie.mkv', data), 'movie.mkv\n\n🎬480p ⏳1h35m4s\n🔊Hindi, English\n💬English'
        )

    def test_missing_or_untagged_audio_does_not_inherit_subtitles(self):
        video = {'codec_type': 'video', 'height': 480, 'duration': 5704}
        sub = {'codec_type': 'subtitle', 'tags': {'language': 'eng'}}
        for audio in (
            [],
            [{'codec_type': 'audio'}],
            [{'codec_type': 'audio', 'tags': {'language': 'und'}}],
        ):
            data = {'streams': [video, sub, *audio], 'format': {'duration': 'N/A'}}
            self.assertEqual(
                make_caption('movie.mkv', data), 'movie.mkv\n\n🎬480p ⏳1h35m4s\n🔊None\n💬English'
            )

    def test_missing_subtitles_and_short_duration(self):
        streams = [
            {'codec_type': 'video', 'height': 1080},
            {'codec_type': 'audio', 'tags': {'language': 'hi'}},
        ]
        data = {'streams': streams, 'format': {'duration': '65.2'}}
        self.assertEqual(make_caption('movie.mkv', data), 'movie.mkv\n\n🎬1080p ⏳1m5s\n🔊Hindi\n💬None')
        data['format']['duration'] = '4'
        self.assertEqual(make_caption('movie.mkv', data), 'movie.mkv\n\n🎬1080p ⏳4s\n🔊Hindi\n💬None')

    def test_long_name_keeps_metadata_and_missing_name_keeps_layout(self):
        details = '🎬720p ⏳3s\n🔊Hindi\n💬None'
        caption = format_caption('x' * 2000, details)
        self.assertEqual(len(caption), 1024)
        self.assertTrue(caption.endswith('\n\n' + details))
        self.assertEqual(format_caption(None, details), details)

    def test_unavailable_metadata_preserves_filename(self):
        for data in ({}, {'streams': [{'codec_type': 'video'}]}, {'streams': [{'codec_type': 'audio'}]}):
            self.assertEqual(make_caption('movie.mkv', data), 'movie.mkv')
        self.assertLessEqual(len(make_caption('x' * 2000, {})), 1024)

    async def test_flood_wait_never_becomes_filename_fallback(self):
        class Client:
            async def stream_media(self, file_id, offset, limit):
                raise FloodWait(30)
                yield b''

        with self.assertRaises(FloodWait):
            await inspect_media(Client(), SimpleNamespace(file_id='x', file_size=CHUNK * 10))

    async def test_no_full_file_and_failed_stream_fallback(self):
        class Client:
            def __init__(self):
                self.calls = []

            async def stream_media(self, file_id, offset, limit):
                self.calls.append((offset, limit))
                raise RuntimeError('network')
                yield b''

        client = Client()
        result = await inspect_media(client, SimpleNamespace(file_id='x', file_size=CHUNK))
        self.assertEqual(result, {})
        self.assertEqual(client.calls, [])
        result = await inspect_media(client, SimpleNamespace(file_id='x', file_size=CHUNK + 1))
        self.assertEqual(result, {})
        self.assertEqual(client.calls, [(0, 1)])


if __name__ == '__main__':
    unittest.main()
