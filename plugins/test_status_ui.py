"""Offline tests for both Layout B renderers, including genuine Pyrofork parsing."""

import json
import time
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from pyrogram.enums import ParseMode
from pyrogram.errors import FloodWait
from pyrogram.parser import Parser

from editor import Editor
from plugins.live_status import LiveStatus
from plugins.status_transport import RichTarget, StatusSender
from progress import Job, display


def example():
    job = Job(
        19,
        -1001234567890,
        7001,
        8001,
        '2026-12-20T16:59:00+00:00',
        scanned=1001,
        total=1001,
        edited=243,
        unchanged=45,
        last_processed=7258,
        last_edited=7257,
    )
    for i, (checked, edited) in enumerate([(58, 49), (58, 49), (57, 48), (58, 49), (57, 48)]):
        job.bots[str(i)] = {
            'label': f'W{i}' if i else 'Main',
            'checked': checked,
            'edited': edited,
            'speed': 0.02,
            'floods': 0,
            'until': 0,
            'error': '',
        }
    return job


class ViewTests(unittest.IsolatedAsyncioTestCase):
    async def test_full_table_and_mobile_fallback(self):
        job = example()
        text = display(
            job,
            713 / 6540,
            gaps={s['label']: 2 for s in job.bots.values()},
            shared=6.55,
            recovery=(43, 50),
            sessions=(10, 233),
        )
        self.assertEqual(text.rich.count('<table striped compact>'), 2)
        self.assertEqual(text.rich.count('<tr>'), 9)
        for heading in ('Bot', 'Checked', 'Edited', 'Files/s', 'FW', 'Gap'):
            self.assertIn(f'<th>{heading}</th>', text.rich)
        self.assertIn('<td>Main</td><td align="right">58</td><td align="right">49</td>', text.rich)
        self.assertIn('<td>Pending</td><td align="right"><b>713</b>', text.rich)
        parsed = await Parser(None).parse(text, ParseMode.HTML)
        self.assertIn('MessageEntityPre', [type(entity).__name__ for entity in parsed['entities']])
        for result in (parsed['message'], text.rich):
            for value in (
                'Task #19 · Editing',
                '7001–8001',
                '20 Dec 2026',
                '288 / 1,001 files',
                '28.7%',
                '0.11 files/s',
                'ETA 01:49:00',
                'Unchanged',
                'Skipped',
                'Failed',
                'Open issues',
                'W4',
                '0 FloodWaits',
                '6.55s/chunk',
                '43/50',
                '7 probes left',
                'opened 10 · reused 233',
                '16:59 UTC',
                '/issues 19',
                'Updated',
            ):
                self.assertIn(value, result)
            self.assertEqual(result.count('2.00s'), 5)
        self.assertEqual([b['url'] for b in text.buttons], [job.link(mid) for mid in [7001, 7258, 7257]])
        self.assertLess(len(text.encode('utf-16-le')), 8192)

    async def test_scan_retry_and_sparse_legacy_stats(self):
        job = example()
        job.edited = job.unchanged = 0
        job.last_edited = job.last_processed = None
        job.scanned, job.total, job.unavailable = 100, 90, 2
        job.bots['4'].update(
            scanned=14,
            until=time.time() + 50,
            floods=2,
            operation='metadata',
            error='Recheck <after> & wait',
        )
        text = display(job)
        self.assertIn('IDs scanned', text.rich)
        self.assertIn('2 FloodWaits', text.rich)
        self.assertIn('Unavailable IDs 2 · Other posts 8', text)
        self.assertIn('⏳', text.rich)
        self.assertIn('(metadata)', text.rich)
        self.assertIn('Recheck &lt;after&gt; &amp; wait', text.rich)
        self.assertNotIn('<after>', text)
        self.assertEqual([b['url'] for b in text.buttons], [job.link(7001), job.link(7100)])
        job.scanned, job.retry_total, job.retry_done, job.retry_fixed = 1001, 5, 3, 2
        job.filename_only = job.bots['4']['bold_only'] = 1
        text = display(job)
        for value in (
            'Retrying issues',
            'Resolved 2',
            'Still open in selection 1',
            'Filename only 1',
            'Bold only 1',
        ):
            self.assertIn(value, text.rich)
        job.state = 'errors'
        text = display(job).with_issues('bad <a>\n' + job.link(7051) + '\n/retry 19 7051')
        self.assertIn(f'<a href="{job.link(7051)}">', text.rich)
        self.assertIn('bad &lt;a&gt;', text.rich)
        self.assertIn('/resume 19', text.rich)
        self.assertIn('/retry 19 7051', text.rich)


class TransportTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.job = example()
        self.request = SimpleNamespace(chat=SimpleNamespace(id=123), reply_text=AsyncMock())
        self.editor = Editor(None, Mock())
        self.editor.job = self.job
        self.editor.start_phase()
        self.sender = StatusSender('123:fake')
        self.live = LiveStatus(self.request, self.editor, self.job, 60, self.sender)
        self.http = self.enterContext(patch('plugins.status_transport.HTTPSConnection')).return_value
        self.response(200, message_id=65)

    def response(self, code, message_id=0, message=''):
        data = {
            'ok': code == 200,
            'result': {'message_id': message_id},
            'description': message,
            'parameters': {'retry_after': 17},
        }
        res = self.http.getresponse.return_value
        res.status, res.read.return_value = code, json.dumps(data).encode()

    async def test_send_edit_delete_and_restore(self):
        self.assertEqual(await self.live.refresh(initial=True), 0)
        method, path, body, _ = self.http.request.call_args.args
        self.assertEqual((method, path), ('POST', '/bot123:fake/sendRichMessage'))
        self.assertEqual(json.loads(body)['chat_id'], 123)
        self.assertEqual(self.live.target, RichTarget(123, 65))
        self.job.edited += 1
        self.assertEqual(await self.live.refresh(), 0)
        _, path, body, _ = self.http.request.call_args.args
        self.assertTrue(path.endswith('/editMessageText'))
        data = json.loads(body)
        self.assertNotIn('text', data)
        self.assertEqual(data['message_id'], 65)
        self.assertIn('289 / 1,001', data['rich_message']['html'])
        self.assertEqual(data['reply_markup']['inline_keyboard'], [display(self.job).buttons])
        self.response(400, message='Bad Request: message is not modified')
        self.assertEqual(await self.live.refresh(), 0)
        missing = Mock(status=400)
        missing.read.return_value = (
            b'{"ok":false, "description":"Bad Request: message to edit not found"}'
        )
        created = Mock(status=200)
        created.read.return_value = b'{"ok":true,"result":{"message_id":72}}'
        self.http.getresponse.side_effect = [missing, created]
        self.assertEqual(await self.live.refresh(), 0)
        self.assertTrue(self.http.request.call_args.args[1].endswith('/sendRichMessage'))
        self.assertEqual(self.live.target, RichTarget(123, 72))
        self.request.reply_text.assert_not_awaited()

    async def test_unsupported_rich_send_uses_same_html_message_afterwards(self):
        self.response(404)
        self.assertEqual(await self.live.refresh(initial=True), 0)
        self.assertEqual(await self.live.refresh(), 0)
        self.assertEqual(self.http.request.call_count, 1)
        self.request.reply_text.assert_awaited_once()
        message = self.request.reply_text.return_value
        kwargs = message.edit_text.await_args.kwargs
        self.assertEqual(kwargs['parse_mode'], ParseMode.HTML)
        keyboard = kwargs['reply_markup']
        self.assertEqual(
            [b.url for b in keyboard.inline_keyboard[0]], [b['url'] for b in display(self.job).buttons]
        )
        self.assertTrue((await keyboard.write(None)).write())

    async def test_unsupported_rich_edit_downgrades_only_this_target(self):
        await self.live.refresh(initial=True)
        self.response(400, message='unsupported rich_message')
        self.assertEqual(await self.live.refresh(), 0)
        self.assertEqual(await self.live.refresh(), 0)
        self.request.reply_text.return_value.edit_text.assert_awaited_once()
        self.response(200, message_id=99)
        self.assertEqual(await self.sender.send(self.request, display(self.job)), RichTarget(123, 99))

    async def test_wait_keeps_original_target_and_does_not_try_other_transport(self):
        await self.live.refresh(initial=True)
        self.response(429)
        self.assertEqual(await self.live.refresh(), 18)
        self.assertGreater(await self.live.refresh(), 0)
        with self.assertRaises(FloodWait):
            await self.sender.send(self.request, display(self.job))
        self.assertEqual(self.http.request.call_count, 2)
        self.request.reply_text.assert_not_awaited()
        self.assertEqual(self.live.target, RichTarget(123, 65))

    async def test_temporary_failure_retries_edit_in_place_and_redacts_errors(self):
        await self.live.refresh(initial=True)
        self.http.request.side_effect = OSError('123:fake')
        with self.assertLogs('live_status', level='WARNING') as log:
            self.assertEqual(await self.live.refresh(), 5)
        self.assertNotIn('123:fake', str(log.output))
        self.http.request.side_effect = None
        self.assertEqual(await self.live.refresh(), 0)
        self.assertEqual(self.live.target, RichTarget(123, 65))
        self.request.reply_text.assert_not_awaited()
