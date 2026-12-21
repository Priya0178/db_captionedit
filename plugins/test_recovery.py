"""Offline regression tests for rate limits, recovery and paused legacy queues."""

import asyncio
import tempfile
import time
import unittest
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from pyrogram.errors import FloodWait

from editor import CAPTION_PREFIX, Editor, MetadataGate, Paused, bold_caption, matches
from fleet import RECHECK, TeamEditor
from plugins.test_fleet import CHANNEL, Channel, connect
from progress import Store

OLD_FAILURE = 'Caption or bold formatting not confirmed'
NAME = 'Movie.🎦.mkv'
INFO = '🎬720p ⏳12s\n🔊Hindi, English\n💬None'
TEXT = NAME + '\n\n' + INFO
SPLIT = [bold_caption(INFO, NAME + '\n\n'), bold_caption(NAME)]


class BulkTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name)
        self.channel = Channel()
        self.store = Store(self.path, CHANNEL)
        self.addCleanup(self.store.db.close)
        self.fleet = await connect(self.channel, self.store)
        self.addAsyncCleanup(self.fleet.close)
        self.client = self.fleet.main.client
        self.enterContext(patch('editor.inspect_media', new=self.channel.probe))

    def test_split_bold_utf16_whitespace_and_partial_formatting(self):
        self.assertTrue(matches(SimpleNamespace(caption=TEXT, caption_entities=SPLIT), TEXT))
        for entities in (
            [],
            SPLIT[:1],
            SPLIT[1:],
            [bold_caption(TEXT[:-1])],
            [bold_caption(TEXT + '!')],
        ):
            self.assertFalse(matches(SimpleNamespace(caption=TEXT, caption_entities=entities), TEXT))
        self.assertFalse(matches(SimpleNamespace(caption='old', caption_entities=SPLIT), TEXT))

    def legacy_task(self):
        job = self.store.create(245, 251)
        self.store.scanned(job, 7, [(i, str(i)) for i in range(245, 252)])
        for mid in range(245, 251):
            self.store.prepare(job, self.client.post(mid), CAPTION_PREFIX + TEXT)
            self.store.finish(job, mid, 'failed', OLD_FAILURE)
        job.state = 'paused'
        self.store.save(job)
        self.channel.posts[245] = (TEXT, SPLIT)
        self.channel.posts[246] = (TEXT, [])
        self.channel.posts[247] = ('manual correction', [])
        return job

    async def test_repair_keeps_original_progress_and_does_not_overwrite_new_text(self):
        job = self.legacy_task()
        report = self.store.issues(job)
        self.assertIn('6 × ' + OLD_FAILURE, report)
        self.assertNotIn('/retry ', report)
        checked = await Editor(self.client, self.store).recheck(job)
        self.assertIn('Already correct 1', checked)
        self.assertIn('Incomplete bold 1', checked)
        self.assertEqual((job.failed, job.unchanged, job.pending, job.last_processed), (5, 1, 1, 250))
        self.assertEqual(self.client.reads, [tuple(range(245, 251))])
        repair = await Editor(self.client, self.store).recheck(job, repair=True)
        self.assertIn('Queued for resume 4', repair)
        self.assertEqual((job.failed, job.pending, job.unchanged), (1, 5, 1))
        self.assertEqual([r[0] for r in self.store.batch(job, 10)], [246, 248, 249, 250, 251])
        self.assertFalse(self.channel.edits or self.channel.probes)
        self.channel.posts[248] = ('changed after repair request', [])
        self.store.db.close()
        store = Store(self.path, CHANNEL)
        self.addCleanup(store.db.close)
        saved = store.load()
        store.resume(saved)
        await Editor(self.client, store, delay=0).run(saved)
        self.assertEqual(self.channel.edits, Counter([246, 249, 250, 251]))
        self.assertEqual((saved.edited, saved.failed, saved.unchanged, saved.pending), (4, 2, 1, 0))
        self.assertEqual(saved.state, 'errors')
        self.assertIn('Caption changed before repair', store.issues(saved))
        self.assertIn('2 open issues', store.issues(saved))
        self.assertEqual(sum(self.channel.probes.values()), 1)
        self.assertEqual(store.db.execute('SELECT count(*) FROM repair_guard').fetchone()[0], 0)

    async def test_repair_retains_missing_ids_and_replacements(self):
        job = self.legacy_task()
        post = self.client.post(245)
        post.video.file_unique_id = 'replaced'
        self.client.get_messages = AsyncMock(return_value=[post])
        check = Editor(self.client, self.store)
        report = await check.recheck(job, repair=True)
        self.assertIn('Unavailable or changed media 6', report)
        self.assertEqual((job.failed, job.pending), (6, 1))
        self.assertFalse(self.channel.edits)

    async def test_stale_first_read_does_not_resend(self):
        job = self.store.create(1, 1)
        old = self.client.post(1)
        fetch = self.client.get_messages
        calls = 0

        async def stale(*args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 3:
                return [old]
            return await fetch(*args, **kwargs)

        self.client.get_messages = stale
        ed = Editor(self.client, self.store, delay=0)
        ed.wait = AsyncMock()
        await ed.run(job)
        self.assertEqual((calls, job.edited, job.failed), (4, 1, 0))
        self.assertEqual(self.channel.edits, Counter([1]))

    async def test_expired_startup_workers_rejoin_same_task(self):
        for slot in self.fleet.accounts[1:]:
            slot.error = RECHECK
            slot.until = time.time() - 1
        job = self.store.create(1, 100)
        await TeamEditor(self.fleet, self.store, delay=0).run(job)
        self.assertEqual([b['checked'] for b in job.bots.values()], [20] * 5)
        self.assertIn('5/5 ready', self.fleet.report())
        self.assertEqual(self.channel.edits, Counter(range(1, 101)))

    async def test_rejoin_during_dispatch_preserves_other_workers_reservations(self):
        slot = self.fleet.accounts[1]
        slot.error = RECHECK
        job = self.store.create(1, 40)
        self.store.scanned(job, 40, [(i, str(i)) for i in range(1, 41)])
        gate = asyncio.Event()

        async def hold(bot_id, mid):
            if bot_id == slot.bot_id:
                gate.set()
            await gate.wait()

        self.channel.on_edit = hold
        slot.until = time.time() + 0.1
        with patch('fleet.BATCH', 2):
            await asyncio.wait_for(TeamEditor(self.fleet, self.store, delay=0).run(job), 3)
        self.assertGreater(job.bots['101']['edited'], 0)
        self.assertEqual(self.channel.edits, Counter(range(1, 41)))

    async def test_recheck_flood_and_lost_rights_stay_excluded(self):
        first, second = self.fleet.accounts[1:3]
        first.error = second.error = RECHECK
        first.client.get_chat_member = AsyncMock(side_effect=FloodWait(30))
        second.client.allowed = False
        job = self.store.create(1, 20)
        await asyncio.wait_for(TeamEditor(self.fleet, self.store, delay=0).run(job), 2)
        self.assertFalse(first.client.reads or second.client.reads)
        self.assertEqual(first.error, RECHECK)
        self.assertEqual(second.error, 'Needs Edit Messages')
        self.assertGreater(self.store.wait_for_bot(first.bot_id), time.time())
        self.assertEqual(job.edited, 20)

    async def test_no_fake_eta_after_a_minute_without_progress(self):
        job = self.store.create(1, 10)
        editor = Editor(self.client, self.store)
        editor.job = job
        editor.start_phase()
        job.scanned = 1
        editor.status()
        editor.last_change -= 80
        text = editor.status()
        self.assertIn('ETA paused', text)
        self.assertNotIn('IDs/s', text)

    async def test_timeout_after_success_verifies_before_resending(self):
        from pyrogram.errors import InternalServerError

        original = self.client.post

        def post(mid):
            msg = original(mid)
            send = msg.edit_caption

            async def lost_response(*args, **kwargs):
                await send(*args, **kwargs)
                raise InternalServerError

            msg.edit_caption = lost_response
            return msg

        self.client.post = post
        job = self.store.create(1, 1)
        with self.assertLogs('editor', level='WARNING'):
            await Editor(self.client, self.store, delay=0).run(job)
        self.assertEqual(self.channel.edits, Counter([1]))
        self.assertEqual((job.edited, job.failed), (1, 0))

    async def test_repair_does_not_overwrite_admin_change_on_resume_or_bulk_retry(self):
        job = self.legacy_task()
        await Editor(self.client, self.store).recheck(job, repair=True)
        for _ in range(2):
            self.store.resume(job)
            await Editor(self.client, self.store, delay=0).run(job)
        self.assertEqual(job.failed, 1)
        self.store.retry(job)
        await Editor(self.client, self.store, delay=0).run(job)
        self.assertNotIn(247, self.channel.edits)
        self.assertEqual(self.channel.posts[247][0], 'manual correction')
        self.assertEqual(job.issue_count, 1)
        self.store.retry(job, 247)
        await Editor(self.client, self.store, delay=0).run(job)
        self.assertEqual(self.channel.edits[247], 1)
        self.assertEqual(job.issue_count, 0)

    async def test_paced_stop_after_send_unconfirmed_ids_are_recovered(self):
        async def pause(bot_id, mid):
            if len(self.channel.edits) == 22:
                editor.stop.set()

        self.channel.on_edit = pause
        job = self.store.create(1, 111)
        editor = TeamEditor(self.fleet, self.store, delay=0)
        await editor.run(job)
        self.assertEqual(job.state, 'paused')
        self.assertEqual(len(self.channel.edits), 23)
        self.channel.on_edit = None
        self.store.db.close()
        store = Store(self.path, CHANNEL)
        self.addCleanup(store.db.close)
        saved = store.load()
        store.resume(saved)
        fleet = await connect(self.channel, store)
        self.addAsyncCleanup(fleet.close)
        await TeamEditor(fleet, store, delay=0).run(saved)
        self.assertEqual((saved.state, saved.pending, saved.failed), ('completed', 0, 0))
        self.assertEqual(self.channel.edits, Counter(range(1, 112)))

    async def test_transient_success_cannot_hide_a_lost_edit(self):
        job = self.store.create(1, 1)
        fetch = self.client.get_messages
        calls = 0

        async def unstable(*args, **kwargs):
            nonlocal calls
            calls += 1
            posts = await fetch(*args, **kwargs)
            if calls >= 3:
                self.channel.posts.clear()
                if calls > 3:
                    return [self.client.post(1)]
            return posts

        self.client.get_messages = unstable
        await Editor(self.client, self.store, delay=0).run(job)
        self.assertEqual((job.edited, job.failed), (0, 1))
        self.assertEqual(self.channel.edits[1], 2)
        self.assertIn('Original caption still present', self.store.issues(job))

    async def test_metadata_cooldown_independent_persistent_and_stoppable(self):
        gate = MetadataGate(self.store, 1)
        team = TeamEditor(self.fleet, self.store, metadata_gate=gate)
        w = team.editors[1]
        w.cooldown(2989, 'metadata')
        saved = MetadataGate(self.store, 1)
        self.assertGreater(self.store.wait_for_bot(w.account.bot_id), time.time() + 2989)
        self.assertEqual(saved.state(w).gap, 2)
        self.assertEqual(saved.shared.gap, 1)
        self.assertEqual(team.wait_until, 0)
        wait = asyncio.create_task(saved.take(w))
        await asyncio.sleep(0.01)
        await asyncio.wait_for(saved.take(team), 0.2)
        self.assertFalse(wait.done())
        team.stop.set()
        with self.assertRaises(Paused):
            await asyncio.wait_for(wait, 1)
        w.wait_until = 0
        for _ in range(49):
            saved.success(w)
        self.assertEqual(saved.state(w).gap, 2)
        saved.success(w)
        self.assertAlmostEqual(MetadataGate(self.store, 1).state(w).gap, 1.6)

    async def test_escalating_wait_and_shared_slowdown_after_restart(self):
        team = TeamEditor(self.fleet, self.store, metadata_gate=MetadataGate(self.store, 1))
        w = team.editors[1]
        with patch('editor.time.time', return_value=2000000000):
            w.cooldown(3, 'metadata')
            self.assertEqual(w.wait_until, 2000000005)
        gate = w.metadata_gate = MetadataGate(self.store, 1)
        with patch('editor.time.time', return_value=2000000010):
            w.cooldown(10, 'metadata')
            self.assertEqual(w.wait_until, 2000000024)
        self.assertEqual((gate.state(w).gap, gate.state(team).gap, gate.shared.gap), (4, 1, 2))
        self.assertEqual(team.wait_until, 0)

    async def test_real_ten_second_metadata_retry_preserves_other_workers(self):
        from plugins.metadata import inspect_media

        team = TeamEditor(self.fleet, self.store, metadata_gate=MetadataGate(self.store, 0.01))
        w = team.editors[1]
        attempts = []

        async def stream(*args, **kwargs):
            attempts.append(time.monotonic())
            yield b'x'
            if len(attempts) == 1:
                raise FloodWait(10)

        w.client.stream_media = stream
        with (
            patch('editor.inspect_media', inspect_media),
            patch('plugins.metadata.probe_prefix', return_value={}),
            self.assertLogs('editor', level='WARNING') as logs,
        ):
            running = asyncio.create_task(w.inspect(w.client.post(1).video))
            await asyncio.sleep(0.1)
            self.assertGreater(w.wait_until, time.time() + 10)
            await asyncio.wait_for(
                asyncio.gather(*(team.metadata_gate.take(e) for e in team.editors if e is not w)), 1
            )
            self.assertFalse(running.done())
            await asyncio.wait_for(running, 15)
        self.assertIn('W1 metadata chunks=1/4 FloodWait=10s', ' '.join(logs.output))
        self.assertEqual(len(attempts), 2)
        self.assertGreaterEqual(attempts[1] - attempts[0], 12)

    async def test_five_bots_probe_same_media_once(self):
        team = TeamEditor(self.fleet, self.store, metadata_gate=MetadataGate(self.store, 1))
        results = await asyncio.gather(*(e.details(e.client.post(1).video) for e in team.editors))
        self.assertTrue(results[0])
        self.assertEqual(len(set(results)), 1)
        self.assertEqual(sum(self.channel.probes.values()), 1)
        self.assertEqual(await team.details(self.client.post(1).video), results[0])
        self.assertEqual(sum(self.channel.probes.values()), 1)

    async def test_shared_chunk_spacing_and_non_metadata_wait(self):
        gate = MetadataGate(self.store, 0.02)
        team = TeamEditor(self.fleet, self.store, metadata_gate=gate)
        start = time.monotonic()
        await asyncio.gather(*(gate.take(e) for e in team.editors))
        self.assertGreaterEqual(time.monotonic() - start, 0.078)
        team.cooldown(5, 'edit')
        self.assertEqual(gate.shared.strikes, 0)
        self.assertEqual(gate.shared.gap, 0.02)

    async def test_lower_chunk_limit_reuses_cached_details_but_refresh_still_probes(self):
        media = self.client.post(1).video
        self.store.cache('v2:4:1', INFO)
        editor = Editor(self.client, self.store, chunks=2)
        self.assertEqual(await editor.details(media), INFO)
        self.assertFalse(self.channel.probes)
        await editor.details(media, refresh=True)
        self.assertEqual(sum(self.channel.probes.values()), 1)

    async def test_recovery_every_50_shared_and_independent_probes(self):
        gate = MetadataGate(self.store, 1)
        team = TeamEditor(self.fleet, self.store, metadata_gate=gate)
        team.job = self.store.create(1, 1000)
        team.start_phase()
        gate.shared.gap = 16
        for editor in team.editors:
            gate.state(editor).gap = 2
        for i in range(49):
            gate.success(team.editors[i % 5])
        self.assertIn('shared 16.00s/chunk · recovery 49/50', team.status())
        gate.success(team.editors[4])
        self.assertIn('shared 12.80s/chunk · recovery 0/50', team.status())
        self.assertEqual(MetadataGate(self.store, 1).shared.gap, 12.8)
        self.assertTrue(all(gate.state(e).clean == 10 for e in team.editors))
        for i in range(50, 649):
            gate.success(team.editors[i % 5])
        self.assertGreater(gate.shared.gap, 1)
        gate.success(team.editors[4])
        self.assertEqual(gate.shared.gap, 1)
        self.assertNotIn('recovery ', team.status())
        self.assertTrue(all(gate.state(e).gap >= 1 for e in team.editors))

    async def test_flood_resets_recovery_and_waiting_probes_do_not_count(self):
        gate = MetadataGate(self.store, 1)
        team = TeamEditor(self.fleet, self.store, metadata_gate=gate)
        worker = team.editors[1]
        gate.state(worker).gap = 2
        gate.shared.gap = 16
        for _ in range(49):
            gate.success(worker)
        worker.cooldown(10, 'metadata')
        gate.success(worker)
        self.assertEqual((gate.state(worker).clean, gate.shared.clean), (0, 0))
        self.assertEqual((gate.state(worker).gap, gate.shared.gap), (4, 16))
        for _ in range(49):
            gate.success(team)
        self.assertEqual(gate.shared.gap, 16)
        gate.success(team)
        self.assertEqual(gate.shared.gap, 12.8)
        self.assertEqual(gate.state(worker).gap, 4)

    async def test_cache_hit_does_not_accelerate_shared_recovery(self):
        gate = MetadataGate(self.store, 1)
        gate.shared.gap = 16
        team = TeamEditor(self.fleet, self.store, metadata_gate=gate)
        media = self.client.post(1).video
        await team.details(media)
        for _ in range(50):
            await team.details(media)
        self.assertEqual((gate.shared.gap, gate.shared.clean), (16, 1))
