"""Recover complete Matroska Info and Tracks without reading attachment bodies.

Only walk declared element boundaries. Never search compressed video, subtitles
or attachment bytes for marker strings. See RFC 9559, section 5.
"""

from plugins.media_headers import Blocks, MissingBlock

EBML = 0x1A45DFA3
SEGMENT = 0x18538067
SEEKHEAD = 0x114D9B74
CLUSTER = 0x1F43B675
INFO = 0x1549A966
TRACKS = 0x1654AE6B
VOID = 0xEC
CRC32 = 0xBF
# Allowed top-level elements before the media clusters. Skipping one does not
# require reading its body. In particular Attachments often contain large fonts.
SKIP = {VOID, CRC32, 0x1941A469, 0x1043A770, 0x1254C367, 0x1C53BB6B}


def header_probe(blocks, chunk_size, file_size):
    """Return (probe bytes, None) or (None, next needed block) or (None, None).

    blocks contains actual offsets in units of chunk_size. The caller decides
    whether the next block still fits its shared download and time budgets.
    """
    if not blocks[0].startswith(b'\x1a\x45\xdf\xa3'):
        return None, None

    read = Blocks(blocks, chunk_size, file_size).read

    def vint(pos, limit, *, identifier=False):
        if pos >= limit:
            raise ValueError
        width = 9 - read(pos, pos + 1)[0].bit_length()
        if width > (4 if identifier else 8) or pos + width > limit:
            raise ValueError
        value = int.from_bytes(read(pos, pos + width), 'big')
        if not identifier:
            mask = (1 << (7 * width)) - 1
            value &= mask
            if value == mask:
                value = None  # An unknown length is legal for Segment and Cluster.
        return value, pos + width

    def element(pos, limit):
        tag, pos = vint(pos, limit, identifier=True)
        size, start = vint(pos, limit)
        if size is None:
            if tag not in (SEGMENT, CLUSTER):
                raise ValueError
            return tag, start, limit
        if start + size > limit:
            raise ValueError
        return tag, start, start + size

    def positions(start, stop, base, limit):
        # SeekPosition is relative to the Segment payload, not the file.
        result = {}
        for _ in range(128):
            if start == stop:
                break
            kind, child, start = element(start, stop)
            if kind != 0x4DBB:  # Seek
                continue
            target = offset = None
            for _ in range(8):
                if child == start:
                    break
                key, pos, child = element(child, start)
                if key == 0x53AB and child - pos == 4:
                    target = int.from_bytes(read(pos, child), 'big')
                elif key == 0x53AC and 1 <= child - pos <= 8:
                    offset = base + int.from_bytes(read(pos, child), 'big')
            if target in (INFO, TRACKS) and offset is not None and base <= offset < limit:
                result[target] = offset
        return result

    try:
        tag, pos, header_end = element(0, file_size)
        if tag != EBML or header_end > 4096:
            return None, None
        for _ in range(32):
            tag, start, pos = element(pos, header_end)
            if tag == 0x4282:  # DocType
                if read(start, pos).rstrip(b'\0') not in (b'matroska', b'webm'):
                    return None, None
                break
        else:
            return None, None

        pos = header_end
        limit = file_size
        base = None
        seeks = {}
        found = {}
        for _ in range(256):  # Bound work on malformed files with many tiny elements.
            if pos == limit:
                break
            tag, start, end = element(pos, limit)
            if base is None:
                if tag == SEGMENT:
                    base = start
                    pos, limit = start, end
                    continue
                if tag not in (CRC32, VOID):
                    break
            elif tag == SEEKHEAD:
                if end - start <= 65536:
                    try:
                        seeks.update(positions(start, end, base, limit))
                    except ValueError:
                        pass  # A broken optional index must not hide inline tracks.
            elif tag in (INFO, TRACKS):
                if tag in found or start == end:
                    break
                found[tag] = read(pos, end)
                if INFO in found and TRACKS in found:
                    break
            elif tag not in SKIP:
                break
            pos = end

        # A cluster or unfamiliar element may precede the track definitions.
        # Follow only declared positions, and verify the element ID at each.
        for wanted in (INFO, TRACKS):
            if wanted in found:
                continue
            if wanted not in seeks:
                return None, None
            pos = seeks[wanted]
            tag, start, end = element(pos, limit)
            if tag != wanted or start == end:
                return None, None
            found[tag] = read(pos, end)
        # Keep the original headers, omit stale SeekHead offsets and terminate
        # with an empty Cluster so ffprobe can identify streams without packets.
        return (
            read(0, header_end)
            + b'\x18\x53\x80\x67\xff'
            + found[INFO]
            + found[TRACKS]
            + b'\x1f\x43\xb6\x75\x80'
        ), None
    except MissingBlock as exc:
        return None, exc.args[0]
    except ValueError:
        pass
    return None, None
