import random
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from deltasync.chunking import FixedSizeChunker, GearChunker
from deltasync.client import SyncClient
from deltasync.errors import IntegrityError, SyncError
from deltasync.store import LocalChunkStore

CHUNK = 1024


def random_bytes(n: int, seed: int = 0) -> bytes:
    return random.Random(seed).randbytes(n)


@pytest.fixture
def client(http: TestClient) -> SyncClient:
    return SyncClient(http, FixedSizeChunker(chunk_size=CHUNK))


def test_round_trip_bytes_match(client: SyncClient, tmp_path: Path) -> None:
    src = tmp_path / "src.bin"
    src.write_bytes(random_bytes(10 * CHUNK + 123))
    client.sync_file(src, "src.bin")

    dest = tmp_path / "restored.bin"
    client.restore("src.bin", dest)
    assert dest.read_bytes() == src.read_bytes()


def test_round_trip_with_cdc(http: TestClient, tmp_path: Path) -> None:
    client = SyncClient(http, GearChunker(min_size=256, avg_size=1024, max_size=4096))
    src = tmp_path / "src.bin"
    src.write_bytes(random_bytes(50_000))
    client.sync_file(src, "src.bin")
    client.restore("src.bin", tmp_path / "out.bin")
    assert (tmp_path / "out.bin").read_bytes() == src.read_bytes()


def test_round_trip_empty_file(client: SyncClient, tmp_path: Path) -> None:
    src = tmp_path / "empty"
    src.write_bytes(b"")
    client.sync_file(src, "empty")
    client.restore("empty", tmp_path / "out")
    assert (tmp_path / "out").read_bytes() == b""


def test_first_sync_uploads_everything(client: SyncClient, tmp_path: Path) -> None:
    src = tmp_path / "f"
    src.write_bytes(random_bytes(4 * CHUNK))
    r = client.sync_file(src, "f")
    assert (r.version, r.created) == (1, True)
    assert (r.chunks_uploaded, r.bytes_uploaded) == (4, 4 * CHUNK)


def test_unchanged_file_uploads_nothing(client: SyncClient, tmp_path: Path) -> None:
    src = tmp_path / "f"
    src.write_bytes(random_bytes(4 * CHUNK))
    client.sync_file(src, "f")
    r = client.sync_file(src, "f")
    assert (r.chunks_uploaded, r.bytes_uploaded) == (0, 0)
    assert (r.version, r.created) == (1, False)


def test_small_edit_uploads_only_the_changed_chunk(client: SyncClient, tmp_path: Path) -> None:
    data = bytearray(random_bytes(8 * CHUNK))
    src = tmp_path / "f"
    src.write_bytes(data)
    client.sync_file(src, "f")

    data[5 * CHUNK + 10] ^= 0xFF  # flip one byte inside chunk 5
    src.write_bytes(data)
    r = client.sync_file(src, "f")
    assert (r.chunks_uploaded, r.bytes_uploaded) == (1, CHUNK)
    assert r.version == 2

    client.restore("f", tmp_path / "out")
    assert (tmp_path / "out").read_bytes() == bytes(data)


def test_repeated_chunks_are_uploaded_once(client: SyncClient, tmp_path: Path) -> None:
    src = tmp_path / "f"
    src.write_bytes(b"z" * (5 * CHUNK))  # five identical chunks
    r = client.sync_file(src, "f")
    assert (r.chunks_total, r.chunks_uploaded) == (5, 1)


def test_identical_files_share_chunks(client: SyncClient, tmp_path: Path) -> None:
    data = random_bytes(3 * CHUNK)
    (tmp_path / "a").write_bytes(data)
    (tmp_path / "b").write_bytes(data)
    client.sync_file(tmp_path / "a", "a")
    r = client.sync_file(tmp_path / "b", "b")
    assert r.bytes_uploaded == 0  # dedup across files


def test_sync_folder_uses_relative_paths(client: SyncClient, tmp_path: Path) -> None:
    root = tmp_path / "folder"
    (root / "sub").mkdir(parents=True)
    (root / "a.txt").write_bytes(b"hello")
    (root / "sub" / "b.txt").write_bytes(b"world")
    reports = client.sync_folder(root)
    assert [r.remote_path for r in reports] == ["a.txt", "sub/b.txt"]

    client.restore("sub/b.txt", tmp_path / "b_out")
    assert (tmp_path / "b_out").read_bytes() == b"world"


def test_restore_detects_corrupted_chunk_on_server(
    client: SyncClient, store: LocalChunkStore, tmp_path: Path
) -> None:
    src = tmp_path / "f"
    src.write_bytes(random_bytes(2 * CHUNK))
    client.sync_file(src, "f")

    # Simulate disk corruption on the server: overwrite a stored chunk.
    first_hash = FixedSizeChunker(CHUNK).chunk_file(src)[0].sha256
    (store.root / first_hash[:2] / first_hash).write_bytes(b"garbage")

    dest = tmp_path / "out"
    with pytest.raises(IntegrityError):
        client.restore("f", dest)
    assert not dest.exists()  # no half-written file left behind
    assert not (tmp_path / "out.deltasync-tmp").exists()


def test_restore_unknown_file_raises(client: SyncClient, tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        client.restore("nope", tmp_path / "out")


def test_file_changed_during_sync_is_rejected(http: TestClient, tmp_path: Path) -> None:
    src = tmp_path / "f"
    src.write_bytes(random_bytes(2 * CHUNK))

    class ChangesFileAfterChunking(FixedSizeChunker):
        def chunk_file(self, path):  # type: ignore[no-untyped-def]
            chunks = super().chunk_file(path)
            src.write_bytes(random_bytes(2 * CHUNK, seed=1))  # file edited mid-sync
            return chunks

    with pytest.raises(SyncError):
        SyncClient(http, ChangesFileAfterChunking(CHUNK)).sync_file(src, "f")


def test_restore_an_older_version(client: SyncClient, tmp_path: Path) -> None:
    src = tmp_path / "f"
    old, new = random_bytes(3 * CHUNK), random_bytes(2 * CHUNK, seed=1)
    for data in (old, new):
        src.write_bytes(data)
        client.sync_file(src, "f")

    assert [v["version"] for v in client.versions("f")] == [1, 2]
    client.restore("f", tmp_path / "v1", version=1)
    client.restore("f", tmp_path / "latest")
    assert (tmp_path / "v1").read_bytes() == old
    assert (tmp_path / "latest").read_bytes() == new
    with pytest.raises(FileNotFoundError):
        client.restore("f", tmp_path / "v3", version=3)
    with pytest.raises(FileNotFoundError):
        client.versions("nope")


def test_hashes_are_asked_about_in_batches(
    client: SyncClient, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("deltasync.client.HASH_BATCH", 3)
    src = tmp_path / "f"
    src.write_bytes(random_bytes(10 * CHUNK))
    assert client.sync_file(src, "f").chunks_uploaded == 10
    assert client.sync_file(src, "f").chunks_uploaded == 0
