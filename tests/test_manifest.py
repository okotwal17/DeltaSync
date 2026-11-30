import pytest

from deltasync.chunking import Chunk
from deltasync.hashes import sha256_hex
from deltasync.manifest import Manifest

H1 = sha256_hex(b"aaaa")
H2 = sha256_hex(b"bb")


def test_from_chunks_keeps_order() -> None:
    chunks = [Chunk(0, 4, H1), Chunk(4, 2, H2)]
    m = Manifest.from_chunks(chunks)
    assert m.size == 6
    assert m.chunks == tuple(chunks)
    assert m.hashes == [H1, H2]


def test_json_round_trip() -> None:
    m = Manifest.from_chunks([Chunk(0, 4, H1), Chunk(4, 2, H2)])
    assert Manifest.from_json(m.to_json()) == m


def test_empty_file_manifest() -> None:
    m = Manifest.from_chunks([])
    assert m.size == 0
    assert Manifest.from_json(m.to_json()) == m


def test_rejects_size_that_does_not_match_chunks() -> None:
    with pytest.raises(ValueError):
        Manifest(size=7, chunks=(Chunk(0, 4, H1), Chunk(4, 2, H2)))


@pytest.mark.parametrize(
    "chunks",
    [
        (Chunk(1, 4, H1),),  # doesn't start at 0
        (Chunk(0, 4, H1), Chunk(5, 2, H2)),  # gap
        (Chunk(0, 4, H1), Chunk(3, 2, H2)),  # overlap
    ],
)
def test_rejects_chunks_that_do_not_tile_the_file(chunks: tuple[Chunk, ...]) -> None:
    with pytest.raises(ValueError):
        Manifest(size=sum(c.length for c in chunks), chunks=chunks)


def test_rejects_invalid_hash() -> None:
    with pytest.raises(ValueError):
        Manifest(size=4, chunks=(Chunk(0, 4, "not-a-hash"),))


def test_rejects_non_positive_length() -> None:
    with pytest.raises(ValueError):
        Manifest(size=0, chunks=(Chunk(0, 0, H1),))


def test_same_hash_may_appear_twice() -> None:
    # A file with repeated content references the same chunk twice.
    m = Manifest.from_chunks([Chunk(0, 4, H1), Chunk(4, 4, H1)])
    assert m.hashes == [H1, H1]
