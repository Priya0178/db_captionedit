"""Offline load and restart test. Never connects to Telegram."""

import asyncio
import json
import tempfile
from pathlib import Path
from unittest.mock import patch

from fleet import TeamEditor
from plugins.test_fleet import CHANNEL, Channel, connect
from progress import Store

COUNT = 100_000
STOP_AT = 45_231


async def simulate(path):
    channel = Channel()

    async def on_edit(bot_id, mid):
        if mid in channel.edits:
            raise AssertionError(f'Duplicate post {mid} on bot {bot_id}')
        if len(channel.edits) + 1 == STOP_AT:
            editor.stop.set()

    channel.on_edit = on_edit
    for phase, expected in [('paused', STOP_AT), ('completed', COUNT)]:
        store = Store(path, CHANNEL)
        fleet = await connect(channel, store)
        editor = TeamEditor(fleet, store, workers=4, delay=0)
        try:
            if phase == 'paused':
                job = store.create(1, COUNT)
            else:
                job = store.load()
                assert job.state == 'paused' and job.pending == COUNT - STOP_AT
                store.resume(job)
            with patch('editor.inspect_media', new=channel.probe):
                await editor.run(job)
            snapshot = json.loads(store.path.read_text())
            assert snapshot['state'] == phase and snapshot['open_issues'] == 0
            assert snapshot['edited'] == expected == len(channel.edits)
            assert len(snapshot['bots']) == 5 and all(s['edited'] for s in snapshot['bots'].values())
            assert sum(s['edited'] for s in snapshot['bots'].values()) == expected
            assert store.db.execute('SELECT count(*) FROM backups').fetchone()[0] == expected
            assert store.db.execute('SELECT count(*) FROM queue').fetchone()[0] == COUNT - expected
            print(f'{phase} · {expected:,} edited · {job.pending:,} pending', flush=True)
        finally:
            await fleet.close()
            await fleet.main.client.stop()
            store.db.close()
    assert set(channel.edits) == set(range(1, COUNT + 1)) and max(channel.edits.values()) == 1
    print('All 100,000 posts verified without missing or duplicate edits.')


if __name__ == '__main__':
    if not __debug__:
        raise RuntimeError('Run tests with assertions enabled.')
    with tempfile.TemporaryDirectory() as directory:
        asyncio.run(simulate(Path(directory)))
