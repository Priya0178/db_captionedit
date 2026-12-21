"""Multi-client integration tests. No Telegram logins or live channel edits."""

import asyncio
import json
import os
import tempfile
import time
import unittest
from collections import Counter
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from pyrogram import Client
from pyrogram.enums import ChatMemberStatus, ChatType
from pyrogram.errors import ChatAdminRequired, FloodWait

from editor import MetadataGate
from fleet import Fleet, TeamEditor, bot_tokens
from progress import Store, display

CHANNEL = -1001234567890
TOKENS = [f'{i}:dummy' for i in range(100, 105)]
DATA = {'streams': [{'codec_type': 'video', 'height': 704, 'duration': '12'}]}


class Channel:
    def __init__(self):
        self.posts = {}
        self.edits = Counter()
        self.probes = Counter()
        self.bad_files = set()
        self.on_edit = None

    async def probe(
        self, client, media, chunks, timeout, before_chunk=None, on_chunk=None, read_chunk=None
    ):
        if not media.file_id.startswith(f'{client.me.id}:'):
            raise AssertionError('Cross-account file reference')
        self.probes[client.me.id] += 1
        await asyncio.sleep(0)
        return {} if media.file_unique_id in self.bad_files else DATA


class Session:
    def __init__(self, channel, name, *, bot_token, no_updates, **options):
        self.channel = channel
        self.name = name
        self.no_updates = no_updates
        self.me = SimpleNamespace(id=int(bot_token.split(':')[0]), is_bot=True, username=name)
        self.is_connected = self.is_initialized = False
        self.allowed = True
        self.reads = []

    async def start(self):
        self.is_connected = self.is_initialized = True
        return self

    async def stop(self):
        self.is_connected = self.is_initialized = False

    async def get_chat_member(self, channel, user):
        if channel != CHANNEL or user != 'me':
            raise AssertionError('Wrong channel or user')
        return SimpleNamespace(
            status=ChatMemberStatus.ADMINISTRATOR,
            privileges=SimpleNamespace(can_edit_messages=self.allowed),
        )

    async def get_messages(self, channel, ids, replies):
        if channel != CHANNEL or len(ids) > 200 or replies != 0 or not self.is_initialized:
            raise AssertionError('Unexpected Telegram read')
        self.reads.append(tuple(ids))
        await asyncio.sleep(0)
        return [self.post(mid) for mid in ids]

    def post(self, mid):
        caption, entities = self.channel.posts.get(mid, ('original', []))

        async def edit(text, **kwargs):
            if self.channel.on_edit:
                await self.channel.on_edit(self.me.id, mid)
            self.channel.edits[mid] += 1
            self.channel.posts[mid] = (text, kwargs['caption_entities'])

        return SimpleNamespace(
            id=mid,
            empty=False,
            video=SimpleNamespace(
                file_unique_id=str(mid),
                file_id=f'{self.me.id}:{mid}',
                file_name=f'{mid}.mkv',
                file_size=100_000_000,
            ),
            document=None,
            caption=caption,
            caption_entities=entities,
            edit_caption=edit,
            reply_markup=None,
        )


async def connect(channel, store):
    with patch('fleet.Client', side_effect=lambda *a, **kw: Session(channel, *a, **kw)):
        fleet = Fleet(TOKENS, store)
    await fleet.main.client.start()
    await fleet.start()
    return fleet


class FleetTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name)
        self.channel = Channel()
        self.enterContext(patch('editor.inspect_media', new=self.channel.probe))
        await self.reopen()

    async def reopen(self):
        if hasattr(self, 'store'):
            await self.fleet.close()
            self.store.db.close()
        self.store = Store(self.path, CHANNEL)
        self.addCleanup(self.store.db.close)
        self.fleet = await connect(self.channel, self.store)
        self.addAsyncCleanup(self.fleet.close)
        self.editor = TeamEditor(self.fleet, self.store, workers=2, delay=0)

    def test_token_validation(self):
        self.assertEqual(bot_tokens(TOKENS[0], ''), TOKENS[:1])
        self.assertEqual(bot_tokens(TOKENS[0], ', '.join(TOKENS[1:])), TOKENS)
        for invalid in ['100:secret', '101:x,101:y', 'bad_secret', '101:a,102:b,103:c,104:d,105:e']:
            with self.assertRaises(ValueError) as exc:
                bot_tokens(TOKENS[0], invalid)
            self.assertNotIn('secret', str(exc.exception))

    async def test_initial_worker_table_and_saved_gaps(self):
        gate = MetadataGate(self.store, 0)
        team = TeamEditor(self.fleet, self.store, delay=0, metadata_gate=gate)
        gate.state(team.editors[-1]).gap = 2
        job = self.store.create(100, 104)
        first = team.initial_status(job)
        self.assertIn('<th>IDs scanned</th>', first.rich)
        self.assertIn('<td>W4</td>', first.rich)
        self.assertFalse(job.bots)
        self.assertEqual(len(first.buttons), 1)
        with patch('editor.inspect_media', new=self.channel.probe):
            await team.run(job)
        gate.state(team.editors[-1]).gap = 8
        saved = display(self.store.load(job.id))
        self.assertIn('Completed', saved)
        self.assertIn('<th>Checked</th>', saved.rich)
        self.assertIn('2.00s', saved.rich)
        self.assertNotIn('8.00s', saved.rich)
        self.assertEqual(len(saved.buttons), 3)

    async def test_sessions_and_rights(self):
        slots = self.fleet.accounts
        self.assertEqual([s.client.no_updates for s in slots], [False, True, True, True, True])
        self.assertEqual(len({s.client.name for s in slots}), 5)
        self.assertIn('5/5 ready', self.fleet.report())
        slots[1].client.allowed = False
        slots[2].client.me.id = 999
        await self.fleet.check()
        self.assertIn('3/5 ready', self.fleet.report())
        self.assertIn('Needs Edit Messages', self.fleet.report())
        self.assertIn('Session ID mismatch', self.fleet.report())
        job = self.store.create(1, 8)
        await self.editor.run(job)
        self.assertEqual(job.edited, 8)
        self.assertFalse(slots[1].client.reads or slots[2].client.reads)
        slots[1].client.allowed = True
        await self.fleet.check()
        self.assertIn('4/5 ready', self.fleet.report())

    async def test_login_failure_isolated_and_redacted(self):
        await self.fleet.close()
        slot = self.fleet.accounts[1]
        slot.client.start = AsyncMock(side_effect=ValueError('101:secret'))
        with self.assertLogs('fleet', level='WARNING') as logs:
            await self.fleet.start()
        self.assertNotIn('secret', str(logs.output) + self.fleet.report())
        self.assertIn('4/5 ready', self.fleet.report())
        self.assertIn('ValueError', self.fleet.report())
        await self.fleet.close()
        self.assertTrue(self.fleet.main.client.is_initialized)
        self.assertFalse(any(s.client.is_initialized for s in self.fleet.accounts[1:]))

    async def test_five_concurrent_clients_unique_work_cache_and_status(self):
        # A barrier fails if even one client never starts its first edit.
        barrier = asyncio.Barrier(5)
        started = set()

        async def together(bot_id, mid):
            if bot_id not in started:
                started.add(bot_id)
                await barrier.wait()

        self.channel.on_edit = together
        job = self.store.create(1, 6)
        await asyncio.wait_for(self.editor.run(job), 4)
        self.assertEqual(job.state, 'completed')
        self.assertEqual(len(started), 5)
        self.assertEqual(len(self.channel.probes), 5)
        self.assertEqual(job.edited, 6)
        self.assertTrue(all(s['edited'] for s in job.bots.values()))
        self.assertIn('W4', self.editor.status())
        self.assertEqual(self.channel.posts[5][0], '5.mkv\n\n🎬720p ⏳12s\n🔊None\n💬None')
        self.assertEqual(sum(self.channel.probes.values()), 6)
        job = self.store.create(1, 6)
        await TeamEditor(self.fleet, self.store, delay=0).run(job)
        self.assertEqual((job.unchanged, job.edited), (6, 0))
        self.assertEqual(sum(self.channel.probes.values()), 6)
        self.assertEqual(self.channel.edits, Counter(range(1, 7)))

    async def test_pending_messages_reassigned_after_worker_disconnect(self):
        async def fail(bot_id, mid):
            if bot_id == 101 and mid == 23:
                raise ChatAdminRequired

        self.channel.on_edit = fail
        job = self.store.create(1, 100)
        with self.assertLogs('fleet', level='WARNING'):
            await self.editor.run(job)
        self.assertEqual(job.state, 'completed')
        self.assertEqual(job.bots['101']['error'], 'ChatAdminRequired')
        self.assertEqual((job.edited, job.unchanged, job.pending), (98, 2, 0))
        self.assertEqual(self.channel.edits, Counter(range(1, 101)))
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM backups').fetchone()[0], 100)
        self.assertEqual(sum(s['checked'] for s in job.bots.values()), 100)

    async def test_all_clients_fail_then_recover(self):
        async def denied(bot_id, mid):
            raise ChatAdminRequired

        self.channel.on_edit = denied
        job = self.store.create(1, 10)
        with self.assertLogs(level='WARNING'):
            await self.editor.run(job)
        saved = self.store.load()
        self.assertEqual((saved.state, saved.pending), ('paused', 10))
        self.assertIn('0/5 ready', self.fleet.report())
        self.assertTrue(all(s['error'] == 'ChatAdminRequired' for s in saved.bots.values()))
        self.channel.on_edit = None
        await self.fleet.check()
        self.store.resume(saved)
        await TeamEditor(self.fleet, self.store, delay=0).run(saved)
        self.assertEqual((saved.state, saved.edited), ('completed', 10))

    async def test_flood_wait_is_per_client_and_survives_restart(self):
        async def flood(bot_id, mid):
            if bot_id == 102:
                raise FloodWait(60)

        self.channel.on_edit = flood
        job = self.store.create(1, 10)
        run = asyncio.create_task(self.editor.run(job))
        try:
            async with asyncio.timeout(3):
                while job.processed < 8:
                    await asyncio.sleep(0.005)
            self.assertIn('FloodWait', self.fleet.report())
            self.assertIn('4/5 ready', self.fleet.report())
            self.assertIn('⏳', self.editor.status())
            self.assertEqual(job.bots['102']['floods'], 1)
            self.assertEqual(job.pending, 2)
        finally:
            self.editor.stop.set()
            await asyncio.wait_for(run, 2)
        await self.reopen()
        self.assertGreater(self.store.wait_for_bot(102), time.time())
        self.assertIn('FloodWait', self.fleet.report())
        saved = self.store.load()
        self.assertEqual(saved.state, 'paused')
        self.store.resume(saved)
        await self.editor.run(saved)
        self.assertEqual((saved.state, saved.edited), ('completed', 10))
        self.assertFalse(self.fleet.accounts[2].client.reads)
        self.assertEqual(self.channel.edits, Counter(range(1, 11)))

    async def test_retry_resume_preserves_out_of_order_gaps(self):
        job = self.store.create(1, 10)
        self.store.scanned(job, 10, [], unavailable=range(1, 11))
        job.state = 'completed'
        self.store.save(job)
        self.store.retry(job)
        gate = asyncio.Event()

        original = self.fleet.main.client.get_messages

        async def slow(*args, **kwargs):
            await gate.wait()
            return await original(*args, **kwargs)

        self.fleet.main.client.get_messages = slow
        run = asyncio.create_task(self.editor.run(job))
        try:
            async with asyncio.timeout(3):
                while job.retry_done < 8:
                    await asyncio.sleep(0.005)
        finally:
            self.editor.stop.set()
            gate.set()
            await asyncio.wait_for(run, 2)
        self.assertEqual(job.state, 'paused')
        self.assertGreater(job.retry_after, 2)
        with self.assertRaisesRegex(ValueError, '/resume'):
            self.store.retry(job, 1)
        self.assertEqual(self.store.batch(job, 10), [(1, None, None), (2, None, None)])
        await self.reopen()
        saved = self.store.load()
        self.store.resume(saved)
        await self.editor.run(saved)
        self.assertEqual(saved.retry_fixed, 10)
        self.assertEqual(saved.issue_count, 0)
        self.assertEqual(self.channel.edits, Counter(range(1, 11)))
        self.assertFalse(self.store.batch(saved, 1))
        self.assertEqual(json.loads(self.store.path.read_text())['retry_done'], 10)

    async def test_upgrade_old_interrupted_retry(self):
        job = self.store.create(1, 4)
        self.store.scanned(job, 4, [], unavailable=range(1, 5))
        job.retry_after = job.retry_done = 2
        job.retry_total = 4
        job.state = 'paused'
        self.store.save(job)
        self.store.resume(job)
        await self.editor.run(job)
        self.assertEqual((job.retry_done, job.retry_fixed), (4, 2))
        self.assertEqual(self.channel.edits, Counter([3, 4]))

    async def test_single_controller_starts_and_stops_all_five_clients(self):
        # Run the real app lifecycle with transport calls replaced at the Pyrofork boundary.
        env = {
            'API_ID': '1',
            'API_HASH': 'dummy',
            'BOT_TOKEN': TOKENS[0],
            'WORKER_BOT_TOKENS': ','.join(TOKENS[1:]),
            'ADMINS': '77',
            'CHANNEL_ID': str(CHANNEL),
            'DATA_DIR': str(self.path / 'controller'),
            'EDIT_DELAY': '0',
        }
        spec = spec_from_file_location('controller', Path(__file__).resolve().parents[1] / 'bot.py')
        bot = module_from_spec(spec)
        with patch.dict(os.environ, env), patch.object(Client, 'add_handler', autospec=True) as bind:
            spec.loader.exec_module(bot)
        self.addCleanup(bot.store.db.close)
        self.assertEqual(bind.call_count, 1)
        self.assertIs(bind.call_args.args[0], bot.app)
        sessions = []
        for slot in bot.fleet.accounts:
            client = slot.client
            transport = Session(
                self.channel, client.name, bot_token=client.bot_token, no_updates=client.no_updates
            )
            sessions.append(transport)

            async def start(client=client, transport=transport):
                await transport.start()
                client.is_initialized = client.is_connected = True
                client.me = transport.me
                return client

            async def stop(client=client, transport=transport):
                await transport.stop()
                client.is_initialized = client.is_connected = False

            client.start, client.stop = start, stop
            client.get_messages, client.get_chat_member = (
                transport.get_messages,
                transport.get_chat_member,
            )

        async def command(text, wait=True):
            status = SimpleNamespace(edit_text=AsyncMock())
            request = SimpleNamespace(command=text.split(), reply_text=AsyncMock(return_value=status))
            before = bot.task
            await bot.handle(bot.app, request)
            if before is not bot.task and wait:
                await asyncio.wait_for(bot.task, 4)
                return status.edit_text.await_args.args[0]
            if request.reply_text.await_count:
                return request.reply_text.await_args.args[0]

        async def run_commands():
            for user_id, allowed in [(99, False), (77, True)]:
                msg = SimpleNamespace(
                    chat=SimpleNamespace(type=ChatType.PRIVATE),
                    from_user=SimpleNamespace(id=user_id, is_self=False, usernames=[], username=None),
                )
                self.assertEqual(bool(await bot.admin(bot.app, msg)), allowed)
            self.assertIn('5/5 ready', await command('bots'))
            self.assertIn('5/5 matched', await command('bots 5'))
            self.assertIn('Use /bots', await command('bots 0'))
            self.assertIn('No channel edits', await command('preview 1 15'))
            self.assertFalse(self.channel.edits)
            self.assertIn('No matching task', await command('status'))
            self.channel.bad_files.add('5')
            await command('apply 1 15', wait=False)
            self.assertIn('A task is running', await command('apply 1 15'))
            self.assertIn('Stopping', await command('stop'))
            await bot.task
            self.assertIn('Paused', await command('status'))
            self.assertIn('No channel edits', await command('repair 1'))
            self.assertIn('No channel edits', await command('recheck 1'))
            self.assertIn('Completed', await command('resume 1'))
            self.assertIn('W4', await command('status'))
            self.assertIn('/retry 1 5', await command('issues 1'))
            self.assertTrue(all(s.reads for s in sessions))
            self.assertEqual(self.channel.edits, Counter(range(1, 16)))
            self.channel.bad_files.clear()
            self.assertIn('Resolved 1', await command('retry 1 5'))
            self.assertIn('0 open issues', await command('issues 1'))
            self.assertEqual(self.channel.edits[5], 2)
            bot.fleet.main.client.get_chat_member = AsyncMock(side_effect=ChatAdminRequired)
            self.assertIn('4/5 ready', await command('bots'))
            self.assertIn('Main bot unavailable', await command('apply 1 10'))
            self.assertIsNone(bot.store.load(2))

        bot.idle = run_commands
        with self.assertLogs('fleet', level='INFO'):
            await bot.main()
        self.assertFalse(any(c.is_initialized for c in sessions))
        self.assertFalse(bot.fleet.ready)

    async def test_video_check_is_read_only_and_flags_mismatch_and_flood_wait(self):
        slot = self.fleet.accounts[1]
        wrong = slot.client.post(7)
        wrong.video.file_unique_id = 'different'
        slot.client.get_messages = AsyncMock(return_value=[wrong])
        self.fleet.accounts[2].client.get_messages = AsyncMock(side_effect=FloodWait(25))
        result = await self.fleet.check(7)
        self.assertIn('3/5 matched', result)
        self.assertIn('W1, W2', result)
        self.assertIn('FloodWait', result)
        self.assertGreater(self.store.wait_for_bot(102), time.time())
        self.fleet.main.client.get_messages = AsyncMock(return_value=[])
        self.assertIn('Main could not read', await self.fleet.check(7))
        self.fleet.accounts[2].client.get_messages.assert_awaited_once()
        self.assertFalse(self.store.load())
        self.assertFalse(self.channel.edits or self.channel.probes)

    async def test_cancel_before_verification_recovers_without_resending(self):
        barrier = asyncio.Event()
        gate = asyncio.Event()

        async def delay_second_edit(bot_id, mid):
            if mid % 2 == 0:
                if len(self.channel.edits) == 5:
                    barrier.set()
                await gate.wait()

        self.channel.on_edit = delay_second_edit
        job = self.store.create(1, 10)
        run = asyncio.create_task(self.editor.run(job))
        try:
            await asyncio.wait_for(barrier.wait(), 3)
        finally:
            run.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await run
        self.assertEqual(job.pending, 10)
        self.assertEqual(len(self.channel.edits), 5)
        await self.reopen()
        saved = self.store.load()
        self.store.resume(saved)
        self.channel.on_edit = None
        await self.editor.run(saved)
        self.assertEqual((saved.edited, saved.unchanged, saved.issue_count), (5, 5, 0))
        self.assertEqual(self.channel.edits, Counter(range(1, 11)))

    async def test_more_than_five_batches_are_dispatched_dynamically(self):
        job = self.store.create(1, 38)
        with patch('fleet.BATCH', 3):
            await self.editor.run(job)
        self.assertEqual(self.channel.edits, Counter(range(1, 39)))
        self.assertEqual(sum(s['edited'] for s in job.bots.values()), 38)
        self.assertTrue(all(s['checked'] for s in job.bots.values()))
        self.assertEqual((job.pending, job.issue_count), (0, 0))

    async def test_scan_uses_five_concurrent_disjoint_batches_and_short_tail(self):
        barrier = asyncio.Barrier(5)
        for slot in self.fleet.accounts:
            client = slot.client

            async def read(*args, client=client, fetch=client.get_messages, **kwargs):
                if not client.reads:
                    await barrier.wait()
                return await fetch(*args, **kwargs)

            client.get_messages = read
        job = self.store.create(51, 1087)
        await asyncio.wait_for(self.editor.scan(job), 3)
        reads = [s.client.reads for s in self.fleet.accounts]
        self.assertEqual([len(r[0]) for r in reads], [200] * 5)
        self.assertEqual(len(reads[0][1]), 37)
        self.assertEqual(
            sorted(i for group in reads for batch in group for i in batch), list(range(51, 1088))
        )
        self.assertEqual((job.scanned, job.total, job.issue_count), (1037, 1037, 0))
        self.assertFalse(self.channel.probes or self.channel.edits)

    async def test_scan_packs_gaps_from_multiple_workers_into_two_targeted_retries(self):
        gaps = {1, 210, 411, 605, 805}
        seen = Counter()
        for slot in self.fleet.accounts:
            client = slot.client

            async def partial(channel, ids, replies, fetch=client.get_messages):
                posts = await fetch(channel, ids, replies)
                seen.update(ids)
                return [
                    p
                    for p in posts
                    if p.id not in gaps or (p.id != 805 and seen[p.id] >= (3 if p.id == 605 else 2))
                ]

            client.get_messages = partial
        job = self.store.create(1, 1000)
        await self.editor.scan(job)
        reads = [batch for s in self.fleet.accounts for batch in s.client.reads]
        self.assertEqual(len(reads), 7)
        self.assertIn(tuple(sorted(gaps)), reads)
        self.assertIn((605, 805), reads)
        self.assertTrue(all(seen[i] == 1 for i in range(1, 1001) if i not in gaps))
        self.assertEqual((job.total, job.unavailable, job.issue_count), (999, 1, 1))
        self.assertIn(job.link(805), self.store.issues(job))
        self.assertEqual(
            [r[0] for r in self.store.batch(job, 1000)], [i for i in range(1, 1001) if i != 805]
        )

    async def test_large_missing_ranges_stay_bounded(self):
        for slot in self.fleet.accounts:
            client = slot.client

            async def sparse(channel, ids, replies, fetch=client.get_messages):
                posts = await fetch(channel, ids, replies)
                return [p for p in posts if p.id % 3 == 0]

            client.get_messages = sparse
        job = self.store.create(1, 1000)
        await self.editor.scan(job)
        calls = [batch for s in self.fleet.accounts for batch in s.client.reads]
        self.assertTrue(all(0 < len(batch) <= 200 for batch in calls))
        seen = Counter(mid for batch in calls for mid in batch)
        self.assertTrue(all(seen[i] == (3 if i % 3 else 1) for i in range(1, 1001)))
        self.assertEqual((job.total, job.unavailable, job.issue_count), (333, 667, 667))

    async def test_scan_worker_loses_access_and_main_recovers_its_range(self):
        self.fleet.accounts[1].client.get_messages = AsyncMock(side_effect=ChatAdminRequired)
        job = self.store.create(1, 26)
        with patch('fleet.BATCH', 3), self.assertLogs('fleet', level='WARNING'):
            await self.editor.run(job)
        self.assertIn((4, 5, 6), self.fleet.main.client.reads)
        self.assertEqual(job.bots['101']['error'], 'ChatAdminRequired')
        self.assertEqual((job.state, job.scanned, job.issue_count), ('completed', 26, 0))
        self.assertEqual(sum(s['scanned'] for s in job.bots.values()), 26)
        self.assertEqual(job.bots['101']['scanned'], 0)
        self.assertEqual(self.channel.edits, Counter(range(1, 27)))

    async def test_scan_main_failure_resumes_before_the_incomplete_window(self):
        fetch = self.fleet.main.client.get_messages

        async def fail(channel, ids, replies):
            if ids[0] == 11:
                raise ChatAdminRequired
            return await fetch(channel, ids, replies)

        self.fleet.main.client.get_messages = fail
        job = self.store.create(1, 24)
        with patch('fleet.BATCH', 2), self.assertLogs('editor', level='ERROR'):
            await self.editor.run(job)
        self.assertEqual(self.store.load().state, 'paused')
        self.assertEqual(json.loads(self.store.path.read_text())['scanned_to'], 10)
        self.assertIn('IDs scanned', self.editor.status())
        self.assertTrue(all(s['scanned'] == 2 for s in self.store.load().bots.values()))
        self.assertEqual([r[0] for r in self.store.batch(job, 100)], list(range(1, 11)))
        self.assertFalse(self.channel.edits)
        await self.reopen()
        saved = self.store.load()
        self.store.resume(saved)
        await self.editor.run(saved)
        self.assertEqual(self.fleet.main.client.reads[0][0], 11)
        self.assertEqual((saved.state, saved.scanned, saved.issue_count), ('completed', 24, 0))
        self.assertEqual(sum(s['scanned'] for s in saved.bots.values()), 24)
        self.assertEqual(self.channel.edits, Counter(range(1, 25)))

    async def test_stop_during_flood_never_checkpoints_past_a_gap(self):
        self.fleet.accounts[2].client.get_messages = AsyncMock(side_effect=FloodWait(60))
        job = self.store.create(1, 20)
        with patch('fleet.BATCH', 2):
            run = asyncio.create_task(self.editor.run(job))
            try:
                async with asyncio.timeout(3):
                    while self.store.wait_for_bot(102) <= time.time():
                        await asyncio.sleep(0.005)
                self.assertIn('FloodWait', self.editor.status())
            finally:
                self.editor.stop.set()
                await asyncio.wait_for(run, 2)
        self.assertEqual((job.state, job.scanned, job.issue_count), ('paused', 0, 0))
        self.assertFalse(self.store.batch(job, 1))
        await self.reopen()
        saved = self.store.load()
        self.store.resume(saved)
        with patch('fleet.BATCH', 2):
            await self.editor.run(saved)
        self.assertFalse(self.fleet.accounts[2].client.reads)
        self.assertEqual((saved.state, saved.scanned, saved.issue_count), ('completed', 20, 0))
        self.assertEqual(self.channel.edits, Counter(range(1, 21)))

    async def test_bots_sample_overlaps_fresh_access_check_and_ignores_revoked_session(self):
        client = self.fleet.accounts[2].client
        barrier = asyncio.Barrier(2)
        member, read = client.get_chat_member, client.get_messages

        async def permission(*args, **kwargs):
            await barrier.wait()
            return await member(*args, **kwargs)

        async def sample(*args, **kwargs):
            await barrier.wait()
            return await read(*args, **kwargs)

        client.get_chat_member, client.get_messages = permission, sample
        client.allowed = False
        report = await asyncio.wait_for(self.fleet.check(9), 3)
        self.assertIn('4/5 ready', report)
        self.assertIn('4/5 matched', report)
        self.assertIn('Needs Edit Messages', report)
        self.assertFalse(self.channel.edits or self.channel.probes)

    async def test_bots_sample_honors_longer_of_two_simultaneous_flood_waits(self):
        client = self.fleet.accounts[1].client
        client.get_chat_member = AsyncMock(side_effect=FloodWait(5))
        client.get_messages = AsyncMock(side_effect=FloodWait(60))
        started = time.time()
        report = await self.fleet.check(123)
        self.assertIn('4/5 matched', report)
        self.assertGreaterEqual(self.store.wait_for_bot(101), started + 60)
        await self.fleet.check(123)
        client.get_messages.assert_awaited_once()
        client.get_chat_member.assert_awaited_once()
