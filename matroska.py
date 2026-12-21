"""Recover complete Matroska Info and Tracks without reading attachment bodies.

Only walk declared element boundaries. Never search compressed video, subtitles
or attachment bytes for marker strings. See RFC 9559, section 5.
"""

EBML = 0x1A45DFA3
SEGMENT = 0x18538067
INFO = 0x1549A966
TRACKS = 0x1654AE6B
VOID = 0xEC
CRC32 = 0xBF
# Allowed top-level elements before the media clusters. Skipping one does not
# require reading its body. In particular Attachments often contain large fonts.
SKIP = {VOID, CRC32, 0x114D9B74, 0x1941A469, 0x1043A770, 0x1254C367, 0x1C53BB6B}


class _Missing(Exception):
    pass


def header_probe(blocks, chunk_size, file_size):
    """Return (probe bytes, None) or (None, next needed block) or (None, None).

    blocks contains actual offsets in units of chunk_size. The caller decides
    whether the next block still fits its shared download and time budgets.
    """
    if not blocks[0].startswith(b'\x1a\x45\xdf\xa3'):
        return None, None

    def read(start, end):
        pieces = []
        while start < end:
            index, offset = divmod(start, chunk_size)
            if index not in blocks:
                raise _Missing(index)
            count = min(end - start, chunk_size - offset)
            block = blocks[index]
            if offset + count > len(block):
                raise ValueError
            pieces.append(block[offset : offset + count])
            start += count
        return b''.join(pieces)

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
                value = None  # Unknown length is only accepted for Segment.
        return value, pos + width

    def element(pos, limit):
        tag, pos = vint(pos, limit, identifier=True)
        size, start = vint(pos, limit)
        if size is None:
            if tag != SEGMENT:
                raise ValueError
            return tag, start, limit
        if start + size > limit:
            raise ValueError
        return tag, start, start + size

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
        in_segment = False
        found = {}
        for _ in range(256):  # Bound work on malformed files with many tiny elements.
            tag, start, end = element(pos, limit)
            if not in_segment:
                if tag == SEGMENT:
                    in_segment = True
                    pos, limit = start, end
                    continue
                if tag not in (CRC32, VOID):
                    break
            elif tag in (INFO, TRACKS):
                if tag in found or start == end:
                    break
                found[tag] = read(pos, end)
                if INFO in found and TRACKS in found:
                    # ffprobe needs a Cluster boundary even if no packets are read.
                    # Retain the original headers, omit stale SeekHead offsets and
                    # terminate with an empty Cluster in an unknown-size Segment.
                    return (
                        read(0, header_end)
                        + b'\x18\x53\x80\x67\xff'
                        + found[INFO]
                        + found[TRACKS]
                        + b'\x1f\x43\xb6\x75\x80'
                    ), None
            elif tag not in SKIP:
                break
            pos = end
    except _Missing as exc:
        return None, exc.args[0]
    except ValueError:
        pass
    return None, None
