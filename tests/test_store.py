from pathlib import Path

import pytest

from deltasync.hashes import sha256_hex
from deltasync.errors import ChunkNotFound
from deltasync.store import ChunkStore, GCSChunkStore, LocalChunkStore

DATA = b"hello chunk"
HASH = sha256_hex(DATA)


# Contract tests: every ChunkStore must pass these. Each test below runs once
# per backend in params; "gcs" uses the local GCS emulator (see conftest.py).
@pytest.fixture(params=["local", "gcs"])
def store(request: pytest.FixtureRequest, tmp_path: Path) -> ChunkStore:
    if request.param == "local":
        return LocalChunkStore(tmp_path / "chunks")
    if request.param == "gcs":
        return GCSChunkStore(request.getfixturevalue("gcs_bucket"))
    raise ValueError(request.param)


def test_new_store_has_nothing(store: ChunkStore) -> None:
    assert not store.has(HASH)


def test_put_then_has_and_get(store: ChunkStore) -> None:
    store.put(HASH, DATA)
    assert store.has(HASH)
    assert store.get(HASH) == DATA


def test_size_is_none_until_stored_then_byte_length(store: ChunkStore) -> None:
    assert store.size(HASH) is None
    store.put(HASH, DATA)
    assert store.size(HASH) == len(DATA)


def test_sizes_looks_up_many_chunks(store: ChunkStore) -> None:
    store.put(HASH, DATA)
    other = sha256_hex(b"not stored")
    assert store.sizes([HASH, other]) == {HASH: len(DATA), other: None}


def test_get_missing_raises_chunk_not_found(store: ChunkStore) -> None:
    with pytest.raises(ChunkNotFound):
        store.get(HASH)


def test_put_is_idempotent(store: ChunkStore) -> None:
    store.put(HASH, DATA)
    store.put(HASH, DATA)
    assert store.get(HASH) == DATA


@pytest.mark.parametrize(
    "bad_hash",
    ["", "abc", "../../etc/passwd", HASH.upper(), HASH + "0", "g" * 64],
)
def test_rejects_invalid_hashes(store: ChunkStore, bad_hash: str) -> None:
    with pytest.raises(ValueError):
        store.has(bad_hash)
    with pytest.raises(ValueError):
        store.size(bad_hash)
    with pytest.raises(ValueError):
        store.put(bad_hash, DATA)
    with pytest.raises(ValueError):
        store.get(bad_hash)


# LocalChunkStore-specific behavior.
def test_local_store_uses_fan_out_layout(tmp_path: Path) -> None:
    store = LocalChunkStore(tmp_path)
    store.put(HASH, DATA)
    assert (tmp_path / HASH[:2] / HASH).read_bytes() == DATA


def test_local_store_leaves_no_temp_files(tmp_path: Path) -> None:
    store = LocalChunkStore(tmp_path)
    store.put(HASH, DATA)
    assert list((tmp_path / HASH[:2]).iterdir()) == [tmp_path / HASH[:2] / HASH]


def test_store_missing_a_method_cannot_be_created() -> None:
    class Incomplete(ChunkStore):
        def size(self, sha256: str) -> int | None:
            return None

    with pytest.raises(TypeError):
        Incomplete()  # type: ignore[abstract]
