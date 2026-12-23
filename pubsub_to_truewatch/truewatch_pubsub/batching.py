"""Cut a group of lines into request bodies bounded by count and bytes.

Beam's Python GroupIntoBatches bounds a batch by element count and buffering time only, so the
byte bound (default 1 MiB raw, DataKit's max_raw_body_size) is applied here after grouping.
"""


def body_size(lines):
    """Size of b"\\n".join(lines) without building it."""
    return sum(len(x) for x in lines) + max(len(lines) - 1, 0)


def chunk_lines(lines, max_bytes, max_count):
    """Split lines, in order, into chunks whose joined body is <= max_bytes and len <= max_count.

    A single line larger than max_bytes becomes a chunk of its own (the converter already caps
    one line at MAX_LINE_BYTES); it is never dropped here.
    """
    if max_bytes < 1 or max_count < 1:
        raise ValueError("max_bytes and max_count must be positive")
    chunks, cur, cur_size = [], [], 0
    for line in lines:
        add = len(line) + (1 if cur else 0)
        if cur and (cur_size + add > max_bytes or len(cur) >= max_count):
            chunks.append(cur)
            cur, cur_size, add = [], 0, len(line)
        cur.append(line)
        cur_size += add
    if cur:
        chunks.append(cur)
    return chunks


def split_in_half(lines):
    mid = len(lines) // 2
    return lines[:mid], lines[mid:]
