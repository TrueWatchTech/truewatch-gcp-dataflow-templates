import pytest

from truewatch_pubsub.batching import body_size, chunk_lines, split_in_half


def lines(n, size):
    return [bytes([65 + i % 26]) * size for i in range(n)]


def test_body_size_matches_join():
    ls = lines(5, 7)
    assert body_size(ls) == len(b"\n".join(ls))
    assert body_size([]) == 0


def test_exact_byte_boundary_fits():
    # 4 lines of 9 bytes + 3 separators = 39 bytes
    ls = lines(4, 9)
    assert chunk_lines(ls, 39, 100) == [ls]


def test_one_byte_over_boundary_splits():
    ls = lines(4, 9)
    chunks = chunk_lines(ls, 38, 100)
    assert chunks == [ls[:3], ls[3:]]
    assert all(body_size(c) <= 38 for c in chunks)


def test_count_boundary():
    ls = lines(10, 1)
    assert [len(c) for c in chunk_lines(ls, 10_000, 3)] == [3, 3, 3, 1]
    assert [len(c) for c in chunk_lines(ls, 10_000, 10)] == [10]


def test_oversize_line_alone_never_dropped():
    big = b"x" * 100
    ls = [b"a", big, b"b"]
    chunks = chunk_lines(ls, 10, 100)
    assert chunks == [[b"a"], [big], [b"b"]]


def test_order_preserved_and_nothing_lost():
    ls = [bytes(str(i), "ascii") * (i % 7 + 1) for i in range(1000)]
    chunks = chunk_lines(ls, 1_000, 50)
    assert [x for c in chunks for x in c] == ls
    assert all(body_size(c) <= 1_000 and len(c) <= 50 for c in chunks)


def test_one_mib_default():
    ls = lines(3000, 1023)          # 1024 bytes per line incl. separator
    chunks = chunk_lines(ls, 1_048_576, 10_000)
    assert [len(c) for c in chunks] == [1024, 1024, 952]
    assert body_size(chunks[0]) == 1024 * 1023 + 1023 <= 1_048_576


def test_empty_and_invalid():
    assert chunk_lines([], 10, 10) == []
    with pytest.raises(ValueError):
        chunk_lines([b"a"], 0, 1)


def test_split_in_half():
    assert split_in_half([1, 2, 3]) == ([1], [2, 3])
