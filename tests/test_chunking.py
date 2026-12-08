import hashlib
import os
from pathlib import Path

import pytest

from deltasync.chunking import Chunker, FixedSizeChunker
from deltasync.models import Chunk


def write_file(tmp_path: Path, data: bytes) -> Path:
    path = tmp_path / "input.bin"
    path.write_bytes(data)
    return path


def reassemble(path: Path, chunks: list[Chunk]) -> bytes:
    data = path.read_bytes()
    return b"".join(data[c.offset : c.offset + c.length] for c in chunks)


def test_empty_file_has_no_chunks(tmp_path: Path) -> None:
    path = write_file(tmp_path, b"")
    assert FixedSizeChunker(chunk_size=4).chunk_file(path) == []


def test_file_smaller_than_chunk_size_is_one_chunk(tmp_path: Path) -> None:
    path = write_file(tmp_path, b"abc")
    chunks = FixedSizeChunker(chunk_size=4).chunk_file(path)
    assert chunks == [Chunk(0, 3, hashlib.sha256(b"abc").hexdigest())]


def test_exact_multiple_of_chunk_size(tmp_path: Path) -> None:
    path = write_file(tmp_path, b"aaaabbbb")
    chunks = FixedSizeChunker(chunk_size=4).chunk_file(path)
    assert [(c.offset, c.length) for c in chunks] == [(0, 4), (4, 4)]


def test_last_chunk_holds_the_remainder(tmp_path: Path) -> None:
    path = write_file(tmp_path, b"aaaabbbbcc")
    chunks = FixedSizeChunker(chunk_size=4).chunk_file(path)
    assert [(c.offset, c.length) for c in chunks] == [(0, 4), (4, 4), (8, 2)]


def test_hashes_match_chunk_bytes(tmp_path: Path) -> None:
    data = os.urandom(10_000)
    path = write_file(tmp_path, data)
    for c in FixedSizeChunker(chunk_size=1024).chunk_file(path):
        expected = hashlib.sha256(data[c.offset : c.offset + c.length]).hexdigest()
        assert c.sha256 == expected


def test_chunks_are_contiguous_and_reassemble_to_original(tmp_path: Path) -> None:
    data = os.urandom(10_000)
    path = write_file(tmp_path, data)
    chunks = FixedSizeChunker(chunk_size=1024).chunk_file(path)

    expected_offset = 0
    for c in chunks:
        assert c.offset == expected_offset
        expected_offset += c.length
    assert expected_offset == len(data)
    assert reassemble(path, chunks) == data


def test_identical_content_gives_identical_hashes(tmp_path: Path) -> None:
    # Two equal blocks must get the same hash: this is what enables dedup.
    path = write_file(tmp_path, b"x" * 8)
    a, b = FixedSizeChunker(chunk_size=4).chunk_file(path)
    assert a.sha256 == b.sha256


def test_chunking_is_deterministic(tmp_path: Path) -> None:
    path = write_file(tmp_path, os.urandom(5000))
    chunker = FixedSizeChunker(chunk_size=700)
    assert chunker.chunk_file(path) == chunker.chunk_file(path)


@pytest.mark.parametrize("bad_size", [0, -1])
def test_rejects_non_positive_chunk_size(bad_size: int) -> None:
    with pytest.raises(ValueError):
        FixedSizeChunker(chunk_size=bad_size)


def test_chunker_subclass_missing_chunk_file_cannot_be_created() -> None:
    class Incomplete(Chunker):
        pass

    with pytest.raises(TypeError):
        Incomplete()  # type: ignore[abstract]
