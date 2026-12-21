"""Extract metadata from bounded media chunks without saving them to disk."""

import asyncio
import json
import logging
import re

from matroska import header_probe
from media_pool import WAITS

LOG = logging.getLogger(__name__)

CHUNK = 1024 * 1024
LANGUAGES = {
    code: name
    for name, codes in {
        'Hindi': 'hin hi',
        'English': 'eng en',
        'Tamil': 'tam ta',
        'Telugu': 'tel te',
        'Malayalam': 'mal ml',
        'Kannada': 'kan kn',
        'Spanish': 'spa es',
        'French': 'fra fre fr',
        'Japanese': 'jpn ja',
        'Korean': 'kor ko',
        'Bengali': 'ben bn',
        'Marathi': 'mar mr',
        'Punjabi': 'pan pa',
        'Urdu': 'urd ur',
        'Portuguese': 'por pt',
        'Gujarati': 'guj gu',
        'Chinese': 'zho chi zh',
        'German': 'deu ger de',
        'Arabic': 'ara ar',
        'Russian': 'rus ru',
        'Italian': 'ita it',
        'Thai': 'tha th',
        'Indonesian': 'ind id',
    }.items()
    for code in codes.split()
}


def languages(streams, kind):
    """Use only the requested stream type, preserving first occurrence order."""
    names = []
    for stream in streams:
        if stream.get('codec_type') != kind:
            continue
        tags = stream.get('tags') or {}
        raw = str(tags.get('language') or tags.get('LANGUAGE') or '').strip().lower()
        code = re.split('[-_]', raw, maxsplit=1)[0]
        if code in {'und', 'zxx', 'mul', 'mis'} or not re.fullmatch(r'[a-z]{2,3}', code):
            continue
        name = LANGUAGES.get(code, code)
        if name not in names:
            names.append(name)
    return ', '.join(names) or 'None'


def duration_text(*values):
    for value in values:
        try:
            seconds = int(float(value))
        except (ValueError, TypeError, OverflowError):
            continue
        if seconds > 0:
            hours, remainder = divmod(seconds, 3600)
            minutes, seconds = divmod(remainder, 60)
            h = f'{hours}h' if hours else ''
            m = f'{minutes}m' if hours or minutes else ''
            return f'{h}{m}{seconds}s'
    return 'None'


def quality_label(height):
    if type(height) is not int or height < 1:
        return 'None'
    for ceiling, label in ((480, '480p'), (720, '720p'), (1080, '1080p'), (2160, '4k')):
        if height <= ceiling:
            return label
    return f'{height}p'


def cached_quality(details):
    """Upgrade raw heights in old cached text without streaming the media again."""
    return re.sub(
        r'^🎬([0-9]{1,6})p(?= ⏳)',
        lambda match: '🎬' + quality_label(int(match[1])),
        details,
    )


def caption_details(data):
    streams = data.get('streams') or []
    video = next(
        (
            s
            for s in streams
            if s.get('codec_type') == 'video' and not (s.get('disposition') or {}).get('attached_pic')
        ),
        None,
    )
    if not video:
        return ''
    quality = quality_label(video.get('height'))
    duration = duration_text((data.get('format') or {}).get('duration'), video.get('duration'))
    audio = languages(streams, 'audio')
    subtitles = languages(streams, 'subtitle')
    if quality == duration == audio == subtitles == 'None':
        return ''
    return f'🎬{quality} ⏳{duration}\n🔊{audio}\n💬{subtitles}'


def format_caption(name, details):
    name = (name or '').strip()
    if not name or not details:
        return (name or details or 'File')[:1024]
    # Keep the metadata lines intact even when the filename is unusually long.
    suffix = '\n\n' + details[:1021]
    return name[: 1024 - len(suffix)] + suffix


def make_caption(name, data):
    return format_caption(name, caption_details(data))


async def probe_prefix(parts):
    proc = await asyncio.create_subprocess_exec(
        'ffprobe',
        '-v',
        'error',
        '-show_streams',
        '-show_format',
        '-of',
        'json',
        'pipe:0',
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        output, _ = await proc.communicate(b''.join(parts))
        try:
            return json.loads(output)
        except (json.JSONDecodeError, UnicodeDecodeError):
            # A truncated prefix can leave ffprobe with no JSON at all.
            return {}
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()


def ready(data):
    # Restrict early exit to header-based containers. Transport streams can
    # expose more tracks later in the prefix.
    fmt = data.get('format') or {}
    if not {'matroska', 'webm', 'mov', 'mp4'}.intersection(fmt.get('format_name', '').split(',')):
        return False
    streams = data.get('streams') or []
    return any(t.get('codec_type') == 'audio' for t in streams) and any(
        t.get('codec_type') == 'video'
        and t.get('height')
        and not (t.get('disposition') or {}).get('attached_pic')
        and duration_text(fmt.get('duration'), t.get('duration')) != 'None'
        for t in streams
    )


async def inspect_media(
    client, media, max_chunks=4, timeout=20, before_chunk=None, on_chunk=None, read_chunk=None
):
    """Probe a bounded prefix or MKV headers. Queue time is outside the I/O budget."""
    size = getattr(media, 'file_size', 0) or 0
    chunks = min(max_chunks, (size - 1) // CHUNK)
    if chunks < 1:
        LOG.info('Metadata unavailable: %s', 'size unknown' if size <= 0 else 'at or below 1 MiB')
        return {}
    blocks = {}
    next_index = 0
    check_header = True
    best = {}
    reason = 'no usable video details within chunk budget'
    loop = asyncio.get_running_loop()
    stream = None if read_chunk else client.stream_media(media.file_id, offset=0, limit=chunks)
    try:
        for n in range(1, chunks + 1):
            index = next_index
            next_index += 1
            if read_chunk:
                # Network errors and stop signals must never fall through to a
                # filename-only result. The caller handles waits outside the budget.
                part, elapsed = await read_chunk(index, timeout)
                timeout -= elapsed
            elif before_chunk:
                await before_chunk()
            if timeout <= 0:
                reason = 'probe time budget exhausted'
                break
            start = loop.time()
            try:
                async with asyncio.timeout(timeout):
                    if stream is not None:
                        part = await anext(stream, None)
                    if not part:
                        reason = 'empty media chunk'
                        break
                    blocks[index] = part
                    if on_chunk:
                        on_chunk()
                    contiguous = index == n - 1
                    if contiguous and (n == chunks or not (n & (n - 1))):
                        data = await probe_prefix(list(blocks.values()))
                        if ready(data):
                            return data
                        if not best or caption_details(data):
                            best = data
                    if check_header and not caption_details(best):
                        # A large embedded font or cover can hide the first Cluster
                        # even when complete headers are already in the first block.
                        header, needed = header_probe(blocks, CHUNK, size)
                        check_header = needed is not None
                        if check_header:
                            reason = 'incomplete MKV headers within chunk budget'
                        if header:
                            data = await probe_prefix([header])
                            reason = 'MKV headers had no usable video details'
                            if caption_details(data):
                                LOG.info('MKV header recovered chunks=%d/%d', n, max_chunks)
                                return data
                        # Only the pooled reader supports arbitrary blocks. Skip
                        # attachment bodies without increasing the chunk budget.
                        if (
                            read_chunk
                            and needed is not None
                            and needed > index
                            and (needed + 1) * CHUNK <= size
                        ):
                            next_index = needed
                        elif not contiguous:
                            break
            except WAITS:
                raise
            except Exception as exc:
                LOG.debug('Media probe failed', exc_info=True)
                reason = type(exc).__name__
                break
            timeout -= loop.time() - start
            if timeout <= 0:
                reason = 'probe time budget exhausted'
                break
    finally:
        if stream is not None:
            await stream.aclose()
    if not caption_details(best):
        LOG.info('Metadata unavailable: %s, chunks=%d/%d', reason, len(blocks), max_chunks)
    return best
