"""Durable job and work queue, scoped to one Telegram channel."""

import json
import logging
import sqlite3
import time
from dataclasses import asdict, dataclass, field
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
    retry_total: int = 0
    retry_done: int = 0
    retry_fixed: int = 0
    retry_after: int = 0
    retry_mid: int | None = None
    bots: dict = field(default_factory=dict)

    @property
    def issue_count(self):
        return self.failed + self.skipped + self.filename_only + self.unavailable + self.other_docs

    @property
    def progress(self):
        if self.retry_total:
            return self.retry_done, self.retry_total
        return (self.scanned, self.size) if self.scanning else (self.processed, self.total)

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
            'phase': 'retry' if self.retry_total else ('scan' if self.scanning else 'edit'),
            'open_issues': self.issue_count,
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
            CREATE TABLE IF NOT EXISTS metadata_pacing (
                channel INTEGER, bot INTEGER, spacing REAL, flooded REAL, strikes INTEGER,
                PRIMARY KEY(channel,bot));
            CREATE TABLE IF NOT EXISTS metadata_limits (
                channel INTEGER PRIMARY KEY, deadline REAL, spacing REAL);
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
            CREATE TABLE IF NOT EXISTS repair_guard (
                job INTEGER, mid INTEGER, caption TEXT, PRIMARY KEY(job, mid));
            CREATE TABLE IF NOT EXISTS retry_work (
                job INTEGER, mid INTEGER, PRIMARY KEY(job, mid));
            CREATE TABLE IF NOT EXISTS bot_waits (
                bot INTEGER PRIMARY KEY, deadline REAL);
            CREATE TABLE IF NOT EXISTS cache (key TEXT PRIMARY KEY, details TEXT);
            CREATE TABLE IF NOT EXISTS issues (
                job INTEGER, mid INTEGER, reason TEXT, kind TEXT, uid TEXT, PRIMARY KEY(job, mid));
        """)
        # Keep lists created by older deployments. Those rows only stored the reason.
        columns = {row[1] for row in self.db.execute('PRAGMA table_info(issues)')}
        if 'kind' not in columns:
            with self.db:
                self.db.execute('BEGIN')
                self.db.execute('ALTER TABLE issues ADD COLUMN kind TEXT')
                self.db.execute('ALTER TABLE issues ADD COLUMN uid TEXT')
                self.db.execute("""
                    UPDATE issues SET kind = CASE reason
                        WHEN 'Unavailable during scan' THEN 'unavailable'
                        WHEN 'Document not identified as video' THEN 'other_docs'
                        WHEN 'Filename only (metadata unavailable)' THEN 'filename_only'
                        WHEN 'Media changed after scan' THEN 'skipped'
                        WHEN 'Media replaced during edit' THEN 'skipped'
                        ELSE 'failed' END,
                    uid = (SELECT uid FROM queue q WHERE q.job=issues.job AND q.mid=issues.mid)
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
        if not row:
            return None
        data = json.loads(row[0])
        data.pop('pace_scale', None)
        return Job(**data)

    def wait_for_bot(self, bot_id):
        row = self.db.execute('SELECT deadline FROM bot_waits WHERE bot=?', (bot_id,)).fetchone()
        return row[0] if row else 0

    def save_wait(self, bot_id, deadline):
        with self.db:
            self.db.execute('INSERT OR REPLACE INTO bot_waits VALUES (?,?)', (bot_id, deadline))

    def latest_created(self):
        # Retrying an older task must not change the default issue list.
        row = self.db.execute(
            'SELECT data FROM jobs WHERE channel=? ORDER BY id DESC LIMIT 1', (self.channel,)
        ).fetchone()
        if not row:
            return None
        data = json.loads(row[0])
        data.pop('pace_scale', None)
        return Job(**data)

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
                'INSERT INTO issues(job, mid, reason, kind) VALUES (?,?,?,?)',
                [(job.id, mid, 'Unavailable during scan', 'unavailable') for mid in unavailable],
            )
            self.db.executemany(
                'INSERT INTO issues(job, mid, reason, kind) VALUES (?,?,?,?)',
                [(job.id, mid, 'Document not identified as video', 'other_docs') for mid in other_docs],
            )
            job.other_docs += len(other_docs)
            job.unavailable += len(unavailable)
            job.scanned += count
            job.total += len(files)
            self.save(job)

    def retry(self, job, mid=None):
        if job.retry_total > job.retry_done:
            raise ValueError(f'Continue the paused retry with /resume {job.id} first.')
        if job.scanning or job.pending:
            raise ValueError(f'Finish the original task with /resume {job.id} before retrying issues.')
        count = self.db.execute(
            'SELECT count(*) FROM issues WHERE job=? AND (? IS NULL OR mid=?)',
            (job.id, mid, mid),
        ).fetchone()[0]
        if not count:
            raise ValueError(f'No matching open issue in Task #{job.id}. Check /issues {job.id}.')
        with self.db:
            job.retry_total, job.retry_mid = count, mid
            job.retry_done = job.retry_fixed = job.retry_after = 0
            job.state, job.error = 'running', ''
            job.bots = {}
            self._select_retry(job)
            self.save(job)

    def _select_retry(self, job):
        # A single last-ID cursor cannot identify gaps when bots finish out of order.
        self.db.execute('DELETE FROM retry_work WHERE job=?', (job.id,))
        self.db.execute(
            """
            INSERT INTO retry_work(job, mid)
            SELECT job, mid FROM issues
            WHERE job=? AND mid>? AND (? IS NULL OR mid=?)
            """,
            (job.id, job.retry_after, job.retry_mid, job.retry_mid),
        )

    def batch(self, job, limit, after=0):
        if job.retry_total:
            return self.db.execute(
                """
                SELECT r.mid, i.uid, NULL FROM retry_work r
                JOIN issues i ON i.job=r.job AND i.mid=r.mid
                WHERE r.job=? AND r.mid>? ORDER BY r.mid LIMIT ?
                """,
                (job.id, after, limit),
            ).fetchall()
        return self.db.execute(
            """
            SELECT mid, uid, target FROM queue
            WHERE job=? AND mid>? AND error IS NULL ORDER BY mid LIMIT ?
            """,
            (job.id, after, limit),
        ).fetchall()

    def resume(self, job):
        with self.db:
            if job.retry_total > job.retry_done and not self.batch(job, 1):
                # Upgrade an interrupted single-bot retry saved before retry_work existed.
                self._select_retry(job)
            if job.retry_total and job.retry_done == job.retry_total:
                job.retry_total = job.retry_done = job.retry_fixed = job.retry_after = 0
                job.retry_mid = None
                job.bots = {}
            if not job.retry_total and not job.scanning and not job.pending and job.failed:
                rows = self.db.execute(
                    'UPDATE queue SET error=NULL WHERE job=? AND error IS NOT NULL AND error NOT IN (?,?)',
                    (job.id, 'Caption changed before repair', 'Caption changed during edit'),
                )
                job.failed -= rows.rowcount
                self.db.execute(
                    """DELETE FROM issues WHERE job=? AND kind='failed'
                       AND mid IN (SELECT mid FROM queue WHERE job=? AND error IS NULL)""",
                    (job.id, job.id),
                )
                job.bots = {}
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

    def _retry_result(self, job, mid, outcome, error, filename_only):
        """Replace one previous result without double-counting the same post."""
        (kind,) = self.db.execute(
            'SELECT kind FROM issues WHERE job=? AND mid=?', (job.id, mid)
        ).fetchone()
        job.retry_done += 1
        job.retry_after = mid
        self.db.execute('DELETE FROM retry_work WHERE job=? AND mid=?', (job.id, mid))
        if outcome in ('failed', 'skipped'):
            self.db.execute('UPDATE issues SET reason=? WHERE job=? AND mid=?', (error, job.id, mid))
            return False
        if not filename_only:
            job.retry_fixed += 1
        if kind in ('unavailable', 'other_docs'):
            job.total += 1  # This ID was outside the initial count of eligible videos.
        if kind.startswith('filename_'):
            if filename_only:
                self.db.execute(
                    "UPDATE issues SET reason='Filename only (metadata unavailable)' WHERE job=? AND mid=?",
                    (job.id, mid),
                )
                return False
            job.filename_only -= 1
            if kind == 'filename_only':
                # Legacy rows lack the original edited/unchanged split. Preserve that split.
                self.db.execute('DELETE FROM issues WHERE job=? AND mid=?', (job.id, mid))
                return False
            kind = kind.removeprefix('filename_')
        setattr(job, kind, getattr(job, kind) - 1)
        return True

    def finish(self, job, mid, outcome, error=None, filename_only=False):
        with self.db:
            self.db.execute('DELETE FROM repair_guard WHERE job=? AND mid=?', (job.id, mid))
            job.last_processed = mid
            if outcome == 'edited':
                job.last_edited = mid
            if job.retry_total and not self._retry_result(job, mid, outcome, error, filename_only):
                self.save(job)
                return
            if filename_only:
                job.filename_only += 1
                error = 'Filename only (metadata unavailable)'
            if error:
                kind = f'filename_{outcome}' if filename_only else outcome
                self.db.execute(
                    """
                    INSERT OR REPLACE INTO issues(job,mid,reason,kind,uid)
                    VALUES (?,?,?,?, (SELECT uid FROM queue WHERE job=? AND mid=?))
                    """,
                    (job.id, mid, error, kind, job.id, mid),
                )
            else:
                self.db.execute('DELETE FROM issues WHERE job=? AND mid=?', (job.id, mid))
            if outcome == 'failed':
                self.db.execute('UPDATE queue SET error=? WHERE job=? AND mid=?', (error, job.id, mid))
            else:
                self.db.execute('DELETE FROM queue WHERE job=? AND mid=?', (job.id, mid))
            setattr(job, outcome, getattr(job, outcome) + 1)
            self.save(job)

    def protected(self, job, mid):
        return bool(
            self.db.execute(
                'SELECT 1 FROM queue WHERE job=? AND mid=? AND error IN (?,?)',
                (job.id, mid, 'Caption changed before repair', 'Caption changed during edit'),
            ).fetchone()
        )

    def repair_guard(self, job, mid):
        return self.db.execute(
            'SELECT caption FROM repair_guard WHERE job=? AND mid=?', (job.id, mid)
        ).fetchone()

    def schedule_repair(self, job, mid, current, expected):
        # Don't turn a different caption added by another admin into an automatic retry.
        backup = self.db.execute(
            'SELECT caption FROM backups WHERE chat_id=? AND message_id=?', (job.channel, mid)
        ).fetchone()
        if current != expected and (not backup or backup[0] != current):
            with self.db:
                reason = 'Caption changed before repair'
                self.db.execute('UPDATE queue SET error=? WHERE job=? AND mid=?', (reason, job.id, mid))
                self.db.execute(
                    'UPDATE issues SET reason=? WHERE job=? AND mid=?', (reason, job.id, mid)
                )
            return False
        with self.db:
            row = self.db.execute(
                'UPDATE queue SET error=NULL WHERE job=? AND mid=? AND error IS NOT NULL',
                (job.id, mid),
            )
            if row.rowcount != 1:
                return False
            self.db.execute('INSERT OR REPLACE INTO repair_guard VALUES (?,?,?)', (job.id, mid, current))
            self.db.execute('DELETE FROM issues WHERE job=? AND mid=?', (job.id, mid))
            job.failed -= 1
            job.state = 'paused'
            self.save(job)
        return True

    def unconfirmed(self, job, after, limit):
        return self.db.execute(
            """
            SELECT mid, uid, target FROM queue WHERE job=? AND mid>? AND target IS NOT NULL
            AND error IN ('Caption or bold formatting not confirmed', 'Could not verify edit',
                          'Original caption still present', 'Bold formatting incomplete')
            ORDER BY mid LIMIT ?
            """,
            (job.id, after, limit),
        ).fetchall()

    def confirm_existing(self, job, mid, filename_only):
        # This is a read-back, not a new edit. Keep the existing scan and edit links.
        with self.db:
            row = self.db.execute(
                'DELETE FROM queue WHERE job=? AND mid=? AND error IS NOT NULL', (job.id, mid)
            )
            if row.rowcount != 1:
                return
            job.failed -= 1
            job.unchanged += 1
            if filename_only:
                job.filename_only += 1
                self.db.execute(
                    "UPDATE issues SET kind='filename_unchanged', reason='Filename only (metadata unavailable)' WHERE job=? AND mid=?",
                    (job.id, mid),
                )
            else:
                self.db.execute('DELETE FROM issues WHERE job=? AND mid=?', (job.id, mid))
            if not job.failed and not job.pending and not job.scanning:
                job.state, job.error = 'completed', ''
            self.save(job)

    def issues(self, job, page=1, *, compact=False):
        count = self.db.execute('SELECT count(*) FROM issues WHERE job=?', (job.id,)).fetchone()[0]
        rows = self.db.execute(
            """
            SELECT mid, reason FROM issues WHERE job=?
            ORDER BY CASE kind
                WHEN 'unavailable' THEN 3
                WHEN 'other_docs' THEN 2
                WHEN 'failed' THEN 0
                WHEN 'skipped' THEN 0
                ELSE 1 END, mid
            LIMIT 11 OFFSET ?
            """,
            (job.id, (page - 1) * 10),
        ).fetchall()
        lines = []
        if not compact:
            lines.append(f'Task #{job.id} · {count:,} open issues · Page {page}')
            if job.failed and page == 1:
                reasons = self.db.execute(
                    "SELECT reason, count(*) FROM issues WHERE job=? AND kind='failed' GROUP BY reason ORDER BY count(*) DESC LIMIT 5",
                    (job.id,),
                )
                lines.extend(f'{n:,} × {reason}' for reason, n in reasons)
                if not job.retry_total:
                    lines.append(f'Check existing captions while paused  /recheck {job.id}')
            if count and not job.pending and not job.scanning:
                lines.append(f'Retry all  /retry {job.id}')
        for mid, reason in rows[:10]:
            retry = '' if job.pending or job.scanning else f'\n/retry {job.id} {mid}'
            lines.append(f'{reason}\n{job.link(mid)}{retry}')
        if len(rows) > 10:
            lines.append(f'Next  /issues {job.id} {page + 1}')
        if not rows:
            lines.append('No recorded issues on this page.')
        return '\n\n'.join(lines)

    def cached(self, key):
        row = self.db.execute('SELECT details FROM cache WHERE key=?', (key,)).fetchone()
        return row[0] if row else None

    def cached_larger(self, keys):
        marks = ','.join('?' for _ in keys)
        row = self.db.execute(
            f'SELECT details FROM cache WHERE key IN ({marks}) ORDER BY key DESC LIMIT 1', keys
        ).fetchone()
        return row[0] if row else None

    def cache(self, key, details):
        with self.db:
            self.db.execute('INSERT OR REPLACE INTO cache VALUES (?,?)', (key, details))


def display(job, speed=0):
    scan = job.scanning
    done, total = job.progress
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
    if job.retry_total:
        status = {'running': 'Retrying issues', 'paused': 'Retry paused'}.get(
            job.state, 'Retry finished'
        )
    lines = [
        f'🎬 Task #{job.id} · {status}',
        f'{bar} {percent:.1f}%',
        f'IDs {job.first}–{job.last}  ·  Started {job.started[:16].replace("T", " ")} UTC',
    ]
    if job.retry_total:
        lines += [
            f'📁 Task files {job.total:,}  ·  Edited {job.edited:,}  ·  Failed {job.failed:,}',
            f'🔄 Checked {done:,} / {total:,} issues',
            f'✅ Resolved {job.retry_fixed:,}  ·  Still open in selection {done - job.retry_fixed:,}',
        ]
    elif scan:
        lines += [f'🔎 IDs checked  {done:,} / {total:,}', f'📁 Video files found  {job.total:,}']
    else:
        lines += [
            f'📁 Files processed  {done:,} / {total:,}',
            f'✅ Edited {job.edited:,}  ·  Pending {job.pending:,}',
            f'⏭ Unchanged {job.unchanged:,}  ·  Skipped {job.skipped:,}',
            f'⚠️ Failed {job.failed:,}',
        ]
    bold_only = sum(stats.get('bold_only', 0) for stats in job.bots.values())
    if bold_only:
        lines.append(f'Bold only {bold_only:,} (included in bot edits)')
    other = job.scanned - job.total - job.unavailable
    if job.unavailable or other:
        lines.append(f'🔎 Unavailable IDs {job.unavailable:,}  ·  Other posts {other:,}')
    if job.filename_only:
        lines.append(f'📝 Filename only {job.filename_only:,} (included above)')
    lines.append(f'📋 Open issues {job.issue_count:,}  ·  /issues {job.id}')
    if job.issue_count and job.state in ('completed', 'errors'):
        lines.append(f'Retry issues  /retry {job.id}')
    wait = int(job.wait_until - time.time())
    if wait > 0:
        lines.append(f'⏳ Telegram wait  {wait}s')
    elif speed > 0 and done < total and job.state == 'running':
        seconds = int((total - done) / speed)
        lines.append(
            f'⚡ {speed:.2f} {"IDs" if scan else "files"}/s  ·  ETA {seconds // 3600:02}:{seconds // 60 % 60:02}:{seconds % 60:02}'
        )
    if job.bots:
        lines.append(
            '🤖 Bots · IDs scanned · FloodWait'
            if scan
            else '🤖 Bots · checked · edited · files/s · FloodWait'
        )
        for stats in job.bots.values():
            wait = max(0, int(stats['until'] - time.time()))
            note = f' · {stats["error"]}' if stats['error'] else ''
            if wait:
                note += f' · ⏳ {wait}s'
                if stats.get('operation'):
                    note += f' ({stats["operation"]})'
            if scan:
                lines.append(f'{stats["label"]} · {stats.get("scanned", 0):,} · {stats["floods"]}{note}')
                continue
            lines.append(
                f'{stats["label"]} · {stats["checked"]:,} · {stats["edited"]:,} · '
                f'{stats["speed"]:.2f} · {stats["floods"]}{note}'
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
