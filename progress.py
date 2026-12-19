"""Durable job and work queue, scoped to one Telegram channel."""

import json
import logging
import sqlite3
import time
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path

LOG = logging.getLogger(__name__)


def timestamp():
    return datetime.now(UTC).isoformat(timespec='microseconds')


@dataclass
class Job:
    id: int
    channel: int
    first: int
    last: int
    started: str
    scanned: int = 0
    total: int = 0
    edited: int = 0
    unchanged: int = 0
    skipped: int = 0
    failed: int = 0
    unavailable: int = 0
    other_docs: int = 0
    filename_only: int = 0
    last_processed: int | None = None
    last_edited: int | None = None
    state: str = 'running'
    error: str = ''
    wait_until: float = 0

    @property
    def size(self):
        return self.last - self.first + 1

    @property
    def scanning(self):
        return self.scanned < self.size

    @property
    def processed(self):
        return self.edited + self.unchanged + self.skipped + self.failed

    @property
    def pending(self):
        return self.total - self.processed

    def link(self, mid):
        if mid is not None:
            return f'https://t.me/c/{-self.channel - 10**12}/{mid}'

    def snapshot(self):
        scanned_to = self.first + self.scanned - 1 if self.scanned else None
        return {
            **asdict(self),
            'updated': timestamp(),
            'phase': 'scan' if self.scanning else 'edit',
            'start_link': self.link(self.first),
            'end_link': self.link(self.last),
            'scanned_to': scanned_to,
            'scanned_to_link': self.link(scanned_to),
            'last_processed_link': self.link(self.last_processed),
            'last_edited_link': self.link(self.last_edited),
            'processed': self.processed,
            'pending': None if self.scanning else self.pending,
        }


class Store:
    def __init__(self, directory: Path, channel: int):
        self.channel = channel
        self.path = directory / 'progress.json'
        self.db = sqlite3.connect(directory / 'captions.sqlite3')
        self.db.executescript("""
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS backups (
                chat_id INTEGER, message_id INTEGER, caption TEXT, entities TEXT,
                PRIMARY KEY(chat_id, message_id));
            CREATE TABLE IF NOT EXISTS jobs (
                id INTEGER PRIMARY KEY, channel INTEGER, updated TEXT, data TEXT);
            CREATE INDEX IF NOT EXISTS recent ON jobs(channel, updated DESC);
            CREATE TABLE IF NOT EXISTS queue (
                job INTEGER, mid INTEGER, uid TEXT, target TEXT, error TEXT,
                PRIMARY KEY(job, mid));
            CREATE INDEX IF NOT EXISTS pending ON queue(job, mid) WHERE error IS NULL;
            CREATE TABLE IF NOT EXISTS cache (key TEXT PRIMARY KEY, details TEXT);
            CREATE TABLE IF NOT EXISTS issues (
                job INTEGER, mid INTEGER, reason TEXT, PRIMARY KEY(job, mid));
        """)
        job = self.load()
        if job:
            if job.state == 'running':
                job.state, job.error = 'paused', 'Restart'
            self.save(job)

    def load(self, number=None):
        row = self.db.execute(
            """
            SELECT data FROM jobs WHERE channel=? AND (? IS NULL OR id=?)
            ORDER BY updated DESC LIMIT 1
        """,
            (self.channel, number, number),
        ).fetchone()
        return Job(**json.loads(row[0])) if row else None

    def create(self, first, last):
        with self.db:
            number = self.db.execute('INSERT INTO jobs(channel) VALUES (?)', (self.channel,)).lastrowid
            job = Job(number, self.channel, first, last, timestamp())
            self.save(job)
        return job

    def save(self, job):
        # Commit queue changes and counters together. The JSON mirror is never used for resume.
        snapshot = job.snapshot()
        self.db.execute(
            'UPDATE jobs SET updated=?, data=? WHERE id=?',
            (snapshot['updated'], json.dumps(asdict(job)), job.id),
        )
        self.db.commit()
        tmp = self.path.with_suffix('.tmp')
        try:
            tmp.write_text(json.dumps(snapshot, indent=2) + '\n', encoding='utf-8')
            tmp.replace(self.path)
        except OSError:
            LOG.exception('Could not refresh progress.json. SQLite checkpoint is intact.')

    def scanned(self, job, count, files, unavailable=(), other_docs=()):
        with self.db:
            self.db.executemany(
                'INSERT INTO queue(job, mid, uid) VALUES (?,?,?)',
                [(job.id, mid, uid) for mid, uid in files],
            )
            self.db.executemany(
                'INSERT INTO issues(job, mid, reason) VALUES (?,?,?)',
                [(job.id, mid, 'Unavailable during scan') for mid in unavailable],
            )
            self.db.executemany(
                'INSERT INTO issues(job, mid, reason) VALUES (?,?,?)',
                [(job.id, mid, 'Document not identified as video') for mid in other_docs],
            )
            job.other_docs += len(other_docs)
            job.unavailable += len(unavailable)
            job.scanned += count
            job.total += len(files)
            self.save(job)

    def batch(self, job, limit):
        return self.db.execute(
            """
            SELECT mid, uid, target FROM queue
            WHERE job=? AND error IS NULL ORDER BY mid LIMIT ?
        """,
            (job.id, limit),
        ).fetchall()

    def resume(self, job):
        with self.db:
            if not job.scanning and not job.pending and job.failed:
                self.db.execute(
                    'DELETE FROM issues WHERE job=? AND mid IN (SELECT mid FROM queue WHERE job=?)',
                    (job.id, job.id),
                )
                self.db.execute('UPDATE queue SET error=NULL WHERE job=?', (job.id,))
                job.failed = 0
            job.state, job.error = 'running', ''
            self.save(job)

    def prepare(self, job, message, caption):
        entities = [
            {'type': str(e.type), 'offset': e.offset, 'length': e.length, 'url': getattr(e, 'url', None)}
            for e in message.caption_entities or []
        ]
        with self.db:
            self.db.execute(
                'INSERT OR IGNORE INTO backups VALUES (?,?,?,?)',
                (job.channel, message.id, message.caption, json.dumps(entities)),
            )
            self.db.execute(
                'UPDATE queue SET target=? WHERE job=? AND mid=?', (caption, job.id, message.id)
            )

    def finish(self, job, mid, outcome, error=None, filename_only=False):
        with self.db:
            if outcome == 'failed':
                self.db.execute('UPDATE queue SET error=? WHERE job=? AND mid=?', (error, job.id, mid))
            else:
                self.db.execute('DELETE FROM queue WHERE job=? AND mid=?', (job.id, mid))
            if filename_only:
                job.filename_only += 1
                error = 'Filename only (metadata unavailable)'
            if error:
                self.db.execute('INSERT OR REPLACE INTO issues VALUES (?,?,?)', (job.id, mid, error))
            setattr(job, outcome, getattr(job, outcome) + 1)
            job.last_processed = mid
            if outcome == 'edited':
                job.last_edited = mid
            self.save(job)

    def issues(self, job, page=1):
        rows = self.db.execute(
            """
            SELECT mid, reason FROM issues WHERE job=?
            ORDER BY CASE reason
                WHEN 'Unavailable during scan' THEN 3
                WHEN 'Document not identified as video' THEN 2
                WHEN 'Filename only (metadata unavailable)' THEN 1
                ELSE 0 END, mid
            LIMIT 11 OFFSET ?
            """,
            (job.id, (page - 1) * 10),
        ).fetchall()
        lines = [f'Task #{job.id} · Issues · Page {page}']
        for mid, reason in rows[:10]:
            lines.append(f'{reason}\n{job.link(mid)}')
        if len(rows) > 10:
            lines.append(f'Next  /issues {job.id} {page + 1}')
        if not rows:
            lines.append('No recorded issues on this page.')
        return '\n\n'.join(lines)

    def cached(self, key):
        row = self.db.execute('SELECT details FROM cache WHERE key=?', (key,)).fetchone()
        return row[0] if row else None

    def cache(self, key, details):
        with self.db:
            self.db.execute('INSERT OR REPLACE INTO cache VALUES (?,?)', (key, details))


def display(job, speed=0):
    scan = job.scanning
    done, total = (job.scanned, job.size) if scan else (job.processed, job.total)
    # Avoid displaying 100% while files are still pending.
    percent = (done * 1000 // total) / 10 if total else 100
    filled = 16 * done // total if total else 16
    bar = '█' * filled + '░' * (16 - filled)
    status = {
        'running': 'Scanning' if scan else 'Editing',
        'paused': 'Paused',
        'completed': 'Completed',
        'errors': 'Finished with errors',
    }[job.state]
    lines = [
        f'🎬 Task #{job.id} · {status}',
        f'{bar} {percent:.1f}%',
        f'IDs {job.first}–{job.last}  ·  Started {job.started[:16].replace("T", " ")} UTC',
    ]
    if scan:
        lines += [f'🔎 IDs checked  {done:,} / {total:,}', f'📁 Video files found  {job.total:,}']
    else:
        lines += [
            f'📁 Files processed  {done:,} / {total:,}',
            f'✅ Edited {job.edited:,}  ·  Pending {job.pending:,}',
            f'⏭ Unchanged {job.unchanged:,}  ·  Skipped {job.skipped:,}',
            f'⚠️ Failed {job.failed:,}',
        ]
    other = job.scanned - job.total - job.unavailable
    if job.unavailable or other:
        lines.append(f'🔎 Unavailable IDs {job.unavailable:,}  ·  Other posts {other:,}')
    if job.filename_only:
        lines.append(f'📝 Filename only {job.filename_only:,} (included above)')
    if job.failed or job.skipped or job.unavailable or job.filename_only or job.other_docs:
        lines.append(f'View links  /issues {job.id}')
    wait = int(job.wait_until - time.time())
    if wait > 0:
        lines.append(f'⏳ Telegram wait  {wait}s')
    elif speed > 0 and done < total and job.state == 'running':
        seconds = int((total - done) / speed)
        lines.append(
            f'⚡ {speed:.2f} {"IDs" if scan else "files"}/s  ·  ETA {seconds // 3600:02}:{seconds // 60 % 60:02}:{seconds % 60:02}'
        )
    lines.append(f'🔗 Start  {job.link(job.first)}')
    if scan and done:
        lines.append(f'🔎 Scanned to  {job.link(job.first + done - 1)}')
    if job.last_processed:
        lines.append(f'📍 Last processed  {job.link(job.last_processed)}')
    lines.append(f'✏️ Last edited  {job.link(job.last_edited) or "—"}')
    if job.error:
        lines.append(job.error)
    if job.state in ('paused', 'errors'):
        lines.append(
            f'/resume {job.id}' + (' to retry failed files' if job.state == 'errors' else ' to continue')
        )
    return '\n'.join(lines)
