"""Extract metadata from bounded media chunks without saving them to disk."""

import asyncio
import json
import logging
import re

from media_pool import WAITS
from plugins.matroska import header_probe
from plugins.media_headers import MP4_START, Blocks, MissingBlock, movie_header

LOG = logging.getLogger('metadata')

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


class ProbeMiss(dict):
    """Empty probe output with a short, safe diagnostic for the admin."""

    def __init__(self, reason):
        super().__init__()
        self.reason = reason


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
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        output, errors = await proc.communicate(b''.join(parts))
        # Never pass raw ffprobe messages, filenames or file contents to the log.
        try:
            data = json.loads(output)
        except (json.JSONDecodeError, UnicodeDecodeError):
            data = {}
        if isinstance(data, dict) and data.get('streams'):
            return data
        if proc.returncode:
            for marker, reason in (
                (b'moov atom not found', 'MP4 index missing from prefix'),
                (b'EBML header parsing failed', 'invalid MKV header'),
                (b'File ended prematurely', 'truncated input'),
                (b'Invalid data found', 'unrecognized input'),
            ):
                if marker in errors:
                    return ProbeMiss(reason)
            return ProbeMiss('ffprobe could not parse data')
        return ProbeMiss('no streams identified')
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


def container_type(block):
    if block.startswith(b'\x1a\x45\xdf\xa3'):
        return 'MKV'
    if block[4:8] in MP4_START:
        return 'MP4/MOV'
    if block.startswith(b'RIFF'):
        return 'RIFF'
    if block.startswith((b'PK\x03\x04', b'Rar!', b'7z\xbc\xaf\x27\x1c')):
        return 'archive'
    if block.startswith(b'OggS'):
        return 'Ogg'
    if len(block) > 376 and block[0] == block[188] == block[376] == 0x47:
        return 'MPEG-TS'
    return 'unknown'


async def indexed_probe(kind, blocks, size):
    """Return real stream data, or the next 1 MiB block needed for the index."""
    if kind == 'MKV':
        header, needed = header_probe(blocks, CHUNK, size)
        if not header:
            return ProbeMiss('MKV headers incomplete or absent'), needed
        return await probe_prefix([header]), None
    try:
        movie = movie_header(Blocks(blocks, CHUNK, size))
    except MissingBlock as exc:
        return ProbeMiss('MP4 index incomplete'), exc.args[0]
    except ValueError:
        return ProbeMiss('invalid MP4 box layout'), None
    if not movie:
        return ProbeMiss('no MP4 movie header'), None
    data = await probe_prefix([movie.probe])
    if movie.height:
        for track in data.get('streams', []):
            if track.get('codec_type') == 'video' and not (track.get('disposition') or {}).get(
                'attached_pic'
            ):
                if not track.get('height'):
                    track['height'] = movie.height
                break
    return data, None


async def inspect_media(
    client, media, max_chunks=4, timeout=20, before_chunk=None, on_chunk=None, read_chunk=None
):
    """Read at most max_chunks unique blocks, always fewer bytes than the file.

    Use the original first-block fast path before consulting container indexes.
    A sparse block must never be appended to an unrelated prefix for ffprobe.
    """
    size = getattr(media, 'file_size', 0) or 0
    chunks = min(max_chunks, (size - 1) // CHUNK)
    if chunks < 1:
        return ProbeMiss('size unknown' if size <= 0 else 'at or below 1 MiB')
    blocks = {}
    next_index = 0
    try_index = True
    best = {}
    kind = 'unknown'
    reason = 'no usable video details'
    loop = asyncio.get_running_loop()
    stream = None
    stream_index = 0
    try:
        for n in range(1, chunks + 1):
            index = next_index
            if index in blocks or index * CHUNK >= size:
                break
            if read_chunk:
                # The editor handles transport errors, cooldowns and file reference
                # refresh. They must never turn into a filename-only success.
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
                    if not read_chunk:
                        if stream is None or index != stream_index:
                            if stream is not None:
                                await stream.aclose()
                            stream = client.stream_media(
                                media.file_id, offset=index, limit=chunks - n + 1
                            )
                        part = await anext(stream, None)
                        stream_index = index + 1
                    if not part:
                        reason = 'empty media chunk'
                        break
                    blocks[index] = part
                    if on_chunk:
                        on_chunk()
                    if n == 1:
                        kind = container_type(part)
                        try_index = kind in ('MKV', 'MP4/MOV')
                    contiguous = max(blocks) == n - 1
                    next_index = n
                    if contiguous and (n == chunks or not n & (n - 1)):
                        data = await probe_prefix([blocks[i] for i in range(n)])
                        if ready(data):
                            return data
                        if caption_details(data):
                            best = data
                        elif isinstance(data, ProbeMiss):
                            reason = data.reason
                    if try_index and not best:
                        data, needed = await indexed_probe(kind, blocks, size)
                        try_index = needed is not None
                        if caption_details(data):
                            LOG.info(
                                '%s header recovered chunks=%d/%d blocks=%s',
                                kind,
                                n,
                                max_chunks,
                                list(blocks),
                            )
                            return data
                        reason = getattr(data, 'reason', 'headers lack usable video details')
                        if needed is not None:
                            next_index = needed
                        elif not contiguous:
                            break
                    elif not contiguous:
                        break
            except WAITS:
                raise
            except (OSError, RuntimeError, ValueError) as exc:
                # A decoder or legacy stream failure is recoverable. Propagate
                # unrelated bugs and Telegram RPC errors to the job handler.
                reason = type(exc).__name__
                break
            timeout -= loop.time() - start
            if timeout <= 0:
                reason = 'probe time budget exhausted'
                break
    finally:
        if stream is not None:
            await stream.aclose()
    if best:
        return best
    LOG.info(
        'Metadata unavailable: format=%s reason=%s chunks=%d/%d blocks=%s',
        kind,
        reason,
        len(blocks),
        max_chunks,
        list(blocks),
    )
    return ProbeMiss(f'{kind} · {reason} · {len(blocks)}/{max_chunks} chunks')
