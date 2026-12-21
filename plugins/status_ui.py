"""Layout B for Telegram rich messages and the Pyrogram HTML fallback."""

import math
import re
import time
from datetime import datetime
from html import escape


class StatusText(str):
    """The ordinary HTML view, its rich equivalent and common URL buttons."""

    def __new__(cls, html, rich, buttons):
        obj = super().__new__(cls, html)
        obj.rich = rich
        obj.buttons = buttons
        return obj

    def with_issues(self, sample):
        extra = escape(sample)
        html = f'{self}\n\n{extra}'
        if len(html.encode('utf-16-le')) > 8192:
            return self
        links = re.sub(r'(?m)^https://t[.]me/c/\d+/\d+$', r'<a href="\g<0>">\g<0></a>', extra)
        return StatusText(html, self.rich + '<p>' + links.replace('\n', '<br>') + '</p>', self.buttons)


class Layout:
    def __init__(self):
        self.html = []
        self.rich = []

    def line(self, text, tag='p'):
        text = escape(text)
        self.rich.append(f'<{tag}>' + text.replace('\n', '<br>') + f'</{tag}>')
        if tag == 'h3':
            text = f'<b>{text}</b>'
        elif tag == 'blockquote':
            text = f'<blockquote>{text}</blockquote>'
        self.html.append(text)

    def table(self, rows, *, header=None):
        self.rich.append('<table striped compact>')
        if header:
            self.rich.append('<tr>' + ''.join(f'<th>{col}</th>' for col in header) + '</tr>')
        for row in rows:
            cells = []
            for i, value in enumerate(row):
                number = i > 0 if header else i % 2
                value = escape(value)
                if not header and number:
                    value = f'<b>{value}</b>'
                cells.append(f'<td align="right">{value}</td>' if number else f'<td>{value}</td>')
            self.rich.append('<tr>' + ''.join(cells) + '</tr>')
        self.rich.append('</table>')
        if not header:
            for left, a, right, b in rows:
                self.html.append(f'{left} <b>{a}</b>  ·  {right} <b>{b}</b>')
            return
        # Keep the short headings readable in a narrow, fixed-width mobile view.
        short = (
            ('Bot', 'IDs', 'FW', 'Gap')
            if len(header) == 4
            else ('Bot', 'Chk', 'Edit', 'f/s', 'FW', 'Gap')
        )
        grid = [short, *rows]
        widths = [max(map(len, col)) for col in zip(*grid)]
        lines = [
            ' '.join(
                cell.rjust(w) if i else cell.ljust(w) for i, (cell, w) in enumerate(zip(row, widths))
            )
            for row in grid
        ]
        self.html.append('<pre>' + escape('\n'.join(lines)) + '</pre>')


def workers(view, job, gaps, now):
    bots = list(job.bots.values())
    if not bots:
        if gaps:
            view.line(' · '.join(f'{name} {gap:.2f}s' for name, gap in gaps.items()))
        return
    floods = sum(s['floods'] for s in bots)
    view.line(f'Workers · {floods:,} FloodWait' + ('' if floods == 1 else 's'), 'h3')
    scan = job.scanning and not job.retry_total
    header = (
        ('Bot', 'IDs scanned', 'FW', 'Gap')
        if scan
        else ('Bot', 'Checked', 'Edited', 'Files/s', 'FW', 'Gap')
    )
    rows, notes = [], []
    for stats in bots:
        name = stats['label']
        gap = gaps.get(name, stats.get('gap'))
        if scan:
            counts = (f'{stats.get("scanned", 0):,}',)
        else:
            counts = (f'{stats["checked"]:,}', f'{stats["edited"]:,}', f'{stats["speed"]:.2f}')
        rows.append((name, *counts, str(stats['floods']), '—' if gap is None else f'{gap:.2f}s'))
        note = [stats['error']] if stats.get('error') else []
        wait = math.ceil(stats['until'] - now)
        if wait > 0:
            operation = f' ({stats["operation"]})' if stats.get('operation') else ''
            note.append(f'⏳ {wait}s{operation}')
        if note:
            notes.append(' · '.join([name, *note]))
    view.table(rows, header=header)
    if scan:
        view.html.append('IDs scanned per bot')
    view.line('FW = FloodWait count · Gap = metadata delay')
    if notes:
        view.line('\n'.join(notes), 'blockquote')


def display(
    job,
    speed=0,
    *,
    stalled=0,
    gaps=None,
    shared=None,
    recovery=None,
    sessions=None,
    wait_until=0,
    live=False,
):
    now = time.time()
    scan = job.scanning and not job.retry_total
    done, total = job.progress
    # Truncate so the percentage never rounds up to 100 while work remains.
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
    view = Layout()
    view.line(f'🎬 Task #{job.id} · {status}', 'h3')
    started = datetime.fromisoformat(job.started)
    view.line(f'IDs {job.first}–{job.last} · {started:%d %b %Y}')
    unit = 'issues' if job.retry_total else 'IDs' if scan else 'files'
    view.line(f'{done:,} / {total:,} {unit} · {percent:.1f}%', 'h3')
    view.line(bar)

    wait = math.ceil(max(job.wait_until, wait_until) - now)
    if wait > 0:
        view.line(f'⏳ Telegram wait {wait}s')
    if stalled:
        view.line(f'No verified progress for {stalled}s · ETA paused')
    elif wait <= 0 and speed > 0 and done < total and job.state == 'running':
        seconds = int((total - done) / speed)
        eta = f'{seconds // 3600:02}:{seconds // 60 % 60:02}:{seconds % 60:02}'
        view.line(f'⚡ {speed:.2f} {unit}/s · ETA {eta}', 'h3')

    if scan:
        view.line(f'Video files found {job.total:,} · Open issues {job.issue_count:,}')
    else:
        if job.retry_total:
            view.line(
                f'Task files {job.total:,} · Resolved {job.retry_fixed:,} · Still open in selection {done - job.retry_fixed:,}'
            )
        view.table(
            [
                ('Edited', f'{job.edited:,}', 'Pending', f'{job.pending:,}'),
                ('Unchanged', f'{job.unchanged:,}', 'Skipped', f'{job.skipped:,}'),
                ('Failed', f'{job.failed:,}', 'Open issues', f'{job.issue_count:,}'),
            ]
        )
    bold_only = sum(stats.get('bold_only', 0) for stats in job.bots.values())
    if bold_only:
        view.line(f'Bold only {bold_only:,} (included in bot edits)')
    other = job.scanned - job.total - job.unavailable
    if job.unavailable or other:
        view.line(f'Unavailable IDs {job.unavailable:,} · Other posts {other:,}')
    if job.filename_only:
        view.line(f'Filename only {job.filename_only:,} (included above)')

    workers(view, job, gaps or {}, now)
    if shared is not None:
        metadata = f'Metadata · shared {shared:.2f}s/chunk'
        if recovery:
            clean, required = recovery
            metadata += f' · recovery {clean}/{required}\n{required - clean} probes left'
        view.line(metadata, 'blockquote')
    if sessions:
        view.line(f'Media DC sessions · opened {sessions[0]:,} · reused {sessions[1]:,}')
    view.line(f'Started {started:%H:%M} UTC · /issues {job.id}')
    if job.issue_count and job.state in ('completed', 'errors'):
        view.line(f'Retry issues  /retry {job.id}')
    if job.error:
        view.line(job.error)
    if job.state in ('paused', 'errors'):
        view.line(
            f'/resume {job.id}' + (' to retry failed files' if job.state == 'errors' else ' to continue')
        )

    links = [('Start', job.first)]
    if scan and done:
        links.append(('Scanned', job.first + done - 1))
    if job.last_processed:
        links.append(('Processed', job.last_processed))
    if job.last_edited:
        links.append(('Last edit', job.last_edited))
    else:
        view.line('Last edited —')
    if live or job.state == 'running':
        view.line(time.strftime('Updated %H:%M:%S UTC', time.gmtime(now)), 'footer')
    buttons = [{'text': f'{name} ↗ {mid}', 'url': job.link(mid)} for name, mid in links]
    return StatusText('\n'.join(view.html), ''.join(view.rich), buttons)
