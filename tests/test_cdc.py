import hashlib
import random
from pathlib import Path

import pytest

from deltasync.chunking import GEAR_TABLE, FixedSizeChunker, GearChunker
from deltasync.models import Chunk

# Small sizes keep the pure-Python tests fast.
MIN, AVG, MAX = 1024, 4096, 16384


def chunker() -> GearChunker:
    return GearChunker(min_size=MIN, avg_size=AVG, max_size=MAX)


def random_bytes(n: int, seed: int = 0) -> bytes:
    return random.Random(seed).randbytes(n)


def write(tmp_path: Path, name: str, data: bytes) -> Path:
    p = tmp_path / name
    p.write_bytes(data)
    return p


def test_gear_table_is_fixed() -> None:
    # The table must never change, or every previously stored chunk boundary
    # would shift. Pin it with a hash of the whole table.
    assert len(GEAR_TABLE) == 256
    assert GEAR_TABLE[0] == 0x6E340B9CFFB37A98  # first 8 bytes of sha256(b"\x00")
    digest = hashlib.sha256(b"".join(v.to_bytes(8, "big") for v in GEAR_TABLE)).hexdigest()
    assert digest == "7ce4baec6e066f1eee67acca63cb8250455b2443d2642b67aa1183aa3e21f097"


def test_boundaries_are_deterministic(tmp_path: Path) -> None:
    data = random_bytes(300_000)
    a = chunker().chunk_file(write(tmp_path, "a", data))
    b = chunker().chunk_file(write(tmp_path, "b", data))  # same content, different file
    assert a == b
    assert len(a) > 10


def test_boundaries_known_values(tmp_path: Path) -> None:
    # Regression pin: if this changes, the algorithm changed (stored data
    # would no longer dedup against new uploads).
    chunks = chunker().chunk_file(write(tmp_path, "a", random_bytes(100_000, seed=42)))
    assert [c.length for c in chunks[:5]] == [1719, 7057, 7294, 2379, 2554]


def test_chunks_respect_min_and_max(tmp_path: Path) -> None:
    chunks = chunker().chunk_file(write(tmp_path, "a", random_bytes(500_000)))
    for c in chunks[:-1]:
        assert MIN < c.length <= MAX
    assert 0 < chunks[-1].length <= MAX


def test_max_size_forces_a_cut_on_uniform_data(tmp_path: Path) -> None:
    # Constant bytes give a constant hash that may never hit the threshold,
    # so max_size must kick in.
    chunks = chunker().chunk_file(write(tmp_path, "a", b"\x00" * (5 * MAX)))
    assert all(c.length <= MAX for c in chunks)
    assert sum(c.length for c in chunks) == 5 * MAX


def test_average_chunk_size_is_near_target(tmp_path: Path) -> None:
    data = random_bytes(2_000_000)
    chunks = chunker().chunk_file(write(tmp_path, "a", data))
    mean = len(data) / len(chunks)
    assert 0.75 * AVG < mean < 1.25 * AVG


def test_chunks_tile_the_file_and_hashes_match(tmp_path: Path) -> None:
    data = random_bytes(200_000)
    chunks = chunker().chunk_file(write(tmp_path, "a", data))
    offset = 0
    for c in chunks:
        assert c.offset == offset
        assert c.sha256 == hashlib.sha256(data[c.offset : c.offset + c.length]).hexdigest()
        offset += c.length
    assert offset == len(data)


def test_small_and_empty_files(tmp_path: Path) -> None:
    assert chunker().chunk_file(write(tmp_path, "e", b"")) == []
    assert chunker().chunk_file(write(tmp_path, "s", b"abc")) == [
        Chunk(0, 3, hashlib.sha256(b"abc").hexdigest())
    ]


def shared_fraction(before: list[Chunk], after: list[Chunk]) -> float:
    """Fraction of the new file's bytes that are in chunks the old file already had."""
    old = {c.sha256 for c in before}
    return sum(c.length for c in after if c.sha256 in old) / sum(c.length for c in after)


def test_insertion_preserves_most_chunks_with_cdc_but_not_fixed(tmp_path: Path) -> None:
    data = random_bytes(400_000)
    edited = data[:500] + b"INSERTED" + data[500:]
    a, b = write(tmp_path, "a", data), write(tmp_path, "b", edited)

    cdc = shared_fraction(chunker().chunk_file(a), chunker().chunk_file(b))
    fixed = shared_fraction(FixedSizeChunker(AVG).chunk_file(a), FixedSizeChunker(AVG).chunk_file(b))
    assert cdc > 0.9
    assert fixed < 0.05


@pytest.mark.parametrize("sizes", [(0, 10, 20), (10, 10, 20), (10, 11, 20), (10, 30, 20)])
def test_rejects_bad_sizes(sizes: tuple[int, int, int]) -> None:
    with pytest.raises(ValueError):
        GearChunker(*sizes)
