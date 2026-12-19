"""Extract metadata from a bounded prefix without saving the media to disk."""

import asyncio
import json
import logging
import re

from pyrogram.errors import FloodWait

CHUNK = 1024 * 1024
LANGUAGES = {
    'hin': 'Hindi',
    'eng': 'English',
    'tam': 'Tamil',
    'tel': 'Telugu',
    'mal': 'Malayalam',
    'kan': 'Kannada',
    'spa': 'Spanish',
    'fra': 'French',
    'jpn': 'Japanese',
    'kor': 'Korean',
    'ben': 'Bengali',
    'mar': 'Marathi',
    'pan': 'Punjabi',
    'urd': 'Urdu',
    'por': 'Portuguese',
}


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
    details = []
    width, height = video.get('width'), video.get('height')
    if isinstance(width, int) and isinstance(height, int) and width > 0 and height > 0:
        details.append(f'🎬 Resolution: {width}x{height} ({height}p)')
    try:
        duration = int(float((data.get('format') or {}).get('duration') or video.get('duration') or 0))
        if duration > 0:
            details.append(
                f'⏱ Duration: {duration // 3600:02}:{duration // 60 % 60:02}:{duration % 60:02}'
            )
    except (ValueError, TypeError, OverflowError):
        pass
    tracks = [s for s in streams if s.get('codec_type') == 'audio']
    if tracks:
        details.append(f'🔊 Audio tracks: {len(tracks)}')
        tags = []
        unknown = 0
        for track in tracks:
            code = str((track.get('tags') or {}).get('language') or '').strip().lower()
            if not re.fullmatch(r'[a-z]{2,3}', code) or code == 'und':
                unknown += 1
            else:
                language = LANGUAGES.get(code, code)
                if language not in tags:
                    tags.append(language)
        if tags:
            details.append('🌐 Languages: ' + ', '.join(tags))
        if unknown:
            details.append(f'❔ Untagged audio tracks: {unknown}')
    return '\n'.join(details)


def format_caption(name, details):
    name = (name or 'File').strip() or 'File'
    suffix = ('\n\n' + details)[:1023] if details else ''
    return name[: 1024 - len(suffix)] + suffix


def make_caption(name, data):
    return format_caption(name, caption_details(data))


async def inspect_media(client, media, max_chunks=4, timeout=20):
    """Never intentionally request a full media file, even for small files."""
    size = getattr(media, 'file_size', 0) or 0
    chunks = min(max_chunks, (size - 1) // CHUNK)
    if chunks < 1:
        return {}

    async def run():
        parts = []
        async for part in client.stream_media(media.file_id, offset=0, limit=chunks):
            parts.append(part)
        if not parts:
            return {}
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
            return json.loads(output)
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()

    try:
        return await asyncio.wait_for(run(), timeout)
    except FloodWait:
        raise
    except Exception as exc:
        logging.getLogger(__name__).debug('Metadata unavailable: %s', type(exc).__name__, exc_info=True)
        return {}
