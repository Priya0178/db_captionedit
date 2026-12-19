import unittest
from types import SimpleNamespace

from pyrogram.errors import FloodWait

from metadata import CHUNK, inspect_media, make_caption


class MetadataTests(unittest.IsolatedAsyncioTestCase):
    def test_caption_languages_unknown_and_duration(self):
        data = {
            'streams': [
                {'codec_type': 'video', 'width': 1920, 'height': 1080},
                {'codec_type': 'audio', 'tags': {'language': 'hin'}},
                {'codec_type': 'audio', 'tags': {'language': 'und'}},
            ],
            'format': {'duration': '3661'},
        }
        result = make_caption('movie.mkv', data)
        for expected in ('1080p', '01:01:01', 'Hindi', 'Untagged audio tracks: 1'):
            self.assertIn(expected, result)
        self.assertEqual(make_caption('movie.mkv', {}), 'movie.mkv')
        self.assertLessEqual(len(make_caption('x' * 2000, data)), 1024)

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
