"""Read selected container headers from bounded, possibly nonadjacent blocks."""

from dataclasses import dataclass

MP4_START = {b'ftyp', b'wide', b'mdat', b'moov', b'free', b'skip'}


class MissingBlock(Exception):
    """The parser needs another block, subject to the caller's read budget."""


class Blocks:
    def __init__(self, blocks, chunk_size, file_size):
        self.blocks = blocks
        self.chunk_size = chunk_size
        self.size = file_size

    def read(self, start, end):
        if not 0 <= start <= end <= self.size:
            raise ValueError
        pieces = []
        while start < end:
            index, offset = divmod(start, self.chunk_size)
            if index not in self.blocks:
                raise MissingBlock(index)
            count = min(end - start, self.chunk_size - offset)
            block = self.blocks[index]
            if offset + count > len(block):
                raise ValueError
            pieces.append(block[offset : offset + count])
            start += count
        return b''.join(pieces)


@dataclass
class MovieHeader:
    probe: bytes
    height: int | None


def movie_header(source):
    """Follow MP4/MOV box sizes to moov, including 64-bit mdat on large files.

    Keep track descriptions for ffprobe, skipping packet offsets, timing and
    sample-size tables. In full-length movies those tables alone can exceed the
    entire read budget. Never look for the string 'moov' inside a video frame.
    """
    read = source.read
    remaining = 2048

    def boxes(start, end):
        nonlocal remaining
        while start < end:
            remaining -= 1
            if remaining < 0 or end - start < 8:
                raise ValueError
            head = read(start, start + 8)
            size = int.from_bytes(head[:4], 'big')
            payload = start + 8
            if size == 1:
                if end - payload < 8:
                    raise ValueError
                size = int.from_bytes(read(payload, payload + 8), 'big')
                payload += 8
            elif size == 0:
                size = end - start
            if not payload <= start + size <= end:
                raise ValueError
            yield head[4:], payload, start + size
            start += size

    def box(tag, payload):
        return (8 + len(payload)).to_bytes(4, 'big') + tag + payload

    paths = {
        b'moov': (b'mvhd', b'trak'),
        b'trak': (b'tkhd', b'mdia'),
        b'mdia': (b'mdhd', b'hdlr', b'elng', b'minf'),
        b'minf': (b'stbl',),
        b'stbl': (b'stsd',),
    }
    height = None

    def compact(parent, start, end, handler=None):
        nonlocal height
        children = []
        for tag, payload, stop in boxes(start, end):
            if tag not in paths[parent]:
                continue
            if tag in paths:
                value = compact(tag, payload, stop, handler)
            else:
                value = read(payload, stop)
                if tag == b'hdlr':
                    handler = value[8:12]
                # Some codecs report height=0 when probing without packets.
                # Use the first VisualSampleEntry's actual pixel dimensions.
                if (
                    tag == b'stsd'
                    and handler == b'vide'
                    and height is None
                    and len(value) >= 44
                    and int.from_bytes(value[4:8], 'big')
                ):
                    length = int.from_bytes(value[8:12], 'big')
                    if 36 <= length <= len(value) - 8:
                        height = int.from_bytes(value[42:44], 'big') or None
            children.append(box(tag, value))
        return b''.join(children)

    ftyp = b''
    for tag, start, end in boxes(0, source.size):
        if tag == b'ftyp' and end - start <= 4096:
            ftyp = box(tag, read(start, end))
        if tag == b'moov':
            movie = compact(tag, start, end)
            if movie:
                return MovieHeader(ftyp + box(tag, movie), height)
            break
    return None
