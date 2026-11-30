"""GCS-specific tests: end-to-end sync through a GCS-backed server, and direct
uploads with signed URLs (stage in pending/, verify, then promote to chunks/).

The ChunkStore contract tests in test_store.py also run against GCS. These
run against the local GCS emulator and are skipped if it isn't running.
"""

import random
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient
from google.cloud import storage
from google.oauth2 import service_account

from deltasync.chunking import FixedSizeChunker
from deltasync.client import IntegrityError, SyncClient
from deltasync.hashes import sha256_hex
from deltasync.metadata import MetadataDB
from deltasync.server import create_app
from deltasync.store import GCSChunkStore, LocalChunkStore
from tests.conftest import GCS_EMULATOR

CHUNK = 1024


def test_objects_are_named_prefix_plus_hash(gcs_bucket: storage.Bucket) -> None:
    store = GCSChunkStore(gcs_bucket, prefix="chunks/")
    store.put(sha256_hex(b"abc"), b"abc")
    assert [b.name for b in gcs_bucket.list_blobs()] == ["chunks/" + sha256_hex(b"abc")]


def test_put_never_overwrites_an_existing_object(gcs_bucket: storage.Bucket) -> None:
    store = GCSChunkStore(gcs_bucket)
    h = sha256_hex(b"abc")
    store.put(h, b"abc")
    store.put(h, b"different bytes")  # create-only precondition: ignored
    assert store.get(h) == b"abc"


@pytest.fixture
def gcs_client(tmp_path: Path, gcs_bucket: storage.Bucket) -> SyncClient:
    app = create_app(GCSChunkStore(gcs_bucket), MetadataDB(tmp_path / "meta.db"))
    return SyncClient(TestClient(app), FixedSizeChunker(chunk_size=CHUNK))


def test_sync_and_restore_through_gcs(gcs_client: SyncClient, tmp_path: Path) -> None:
    data = bytearray(random.Random(0).randbytes(8 * CHUNK + 100))
    src = tmp_path / "f.bin"
    src.write_bytes(data)
    first = gcs_client.sync_file(src, "f.bin")
    assert first.chunks_uploaded == 9

    data[3 * CHUNK] ^= 0xFF  # edit one chunk
    src.write_bytes(data)
    second = gcs_client.sync_file(src, "f.bin")
    assert (second.chunks_uploaded, second.version) == (1, 2)

    gcs_client.restore("f.bin", tmp_path / "out.bin")
    assert (tmp_path / "out.bin").read_bytes() == bytes(data)


def test_corrupted_upload_is_rejected_before_reaching_gcs(
    tmp_path: Path, gcs_bucket: storage.Bucket
) -> None:
    http = TestClient(create_app(GCSChunkStore(gcs_bucket), MetadataDB(tmp_path / "meta.db")))
    h = sha256_hex(b"real bytes")
    assert http.put(f"/chunks/{h}", content=b"wrong bytes").status_code == 400
    assert list(gcs_bucket.list_blobs()) == []


def test_restore_detects_object_corrupted_in_gcs(
    gcs_client: SyncClient, gcs_bucket: storage.Bucket, tmp_path: Path
) -> None:
    src = tmp_path / "f.bin"
    src.write_bytes(random.Random(1).randbytes(2 * CHUNK))
    gcs_client.sync_file(src, "f.bin")
    # Overwrite one stored object directly in the bucket (simulated corruption).
    blob = next(iter(gcs_bucket.list_blobs()))
    blob.upload_from_string(b"garbage")
    with pytest.raises(IntegrityError):
        gcs_client.restore("f.bin", tmp_path / "out.bin")


# ---------------------------------------------------------------------------
# Direct uploads (signed URLs) with stage-then-verify
# ---------------------------------------------------------------------------


@pytest.fixture
def direct_store(gcs_bucket: storage.Bucket, fake_signing_credentials: service_account.Credentials) -> GCSChunkStore:
    return GCSChunkStore(gcs_bucket, signing_credentials=fake_signing_credentials, url_endpoint=GCS_EMULATOR)


@pytest.fixture
def direct_http(tmp_path: Path, direct_store: GCSChunkStore) -> TestClient:
    return TestClient(create_app(direct_store, MetadataDB(tmp_path / "meta.db"), direct_uploads=True))


def object_names(bucket: storage.Bucket, prefix: str) -> list[str]:
    return [b.name for b in bucket.list_blobs(prefix=prefix)]


def test_missing_returns_signed_urls_to_pending_objects(direct_http: TestClient) -> None:
    h = sha256_hex(b"abc")
    body = direct_http.post("/chunks/missing", json={"hashes": [h]}).json()
    assert body["missing"] == [h]
    url = body["uploads"][h]["url"]
    assert url.startswith(f"{GCS_EMULATOR}/") and f"/pending/{h}/" in url
    assert "X-Goog-Signature=" in url
    assert body["uploads"][h]["headers"]["Content-Type"] == "application/octet-stream"


def test_direct_sync_round_trip(
    direct_http: TestClient, gcs_bucket: storage.Bucket, tmp_path: Path
) -> None:
    client = SyncClient(direct_http, FixedSizeChunker(chunk_size=CHUNK))
    data = bytearray(random.Random(2).randbytes(6 * CHUNK))
    src = tmp_path / "f.bin"
    src.write_bytes(data)
    assert client.sync_file(src, "f.bin").chunks_uploaded == 6
    assert len(object_names(gcs_bucket, "chunks/")) == 6
    assert object_names(gcs_bucket, "pending/") == []  # all promoted and cleaned up

    data[2 * CHUNK] ^= 0xFF
    src.write_bytes(data)
    assert client.sync_file(src, "f.bin").chunks_uploaded == 1

    client.restore("f.bin", tmp_path / "out.bin")
    assert (tmp_path / "out.bin").read_bytes() == bytes(data)


def test_wrong_bytes_uploaded_to_signed_url_never_become_a_chunk(
    direct_http: TestClient, gcs_bucket: storage.Bucket
) -> None:
    real = b"the real chunk"
    h = sha256_hex(real)
    target = direct_http.post("/chunks/missing", json={"hashes": [h]}).json()["uploads"][h]
    # A malicious or buggy client uploads different bytes under this hash.
    r = httpx.put(target["url"], content=b"poisoned bytes", headers=target["headers"])
    assert r.status_code == 200  # storage accepts it into pending/...

    manifest = {"size": len(real), "chunks": [{"offset": 0, "length": len(real), "sha256": h}]}
    r = direct_http.put("/files/f/manifest", json=manifest)
    assert r.status_code == 409  # ...but the server refuses to commit it
    assert object_names(gcs_bucket, "chunks/") == []
    assert object_names(gcs_bucket, "pending/") == []  # bad upload deleted


def test_bad_and_good_pending_uploads_for_same_chunk(
    direct_http: TestClient, gcs_bucket: storage.Bucket
) -> None:
    real = b"the real chunk"
    h = sha256_hex(real)
    bad = direct_http.post("/chunks/missing", json={"hashes": [h]}).json()["uploads"][h]
    good = direct_http.post("/chunks/missing", json={"hashes": [h]}).json()["uploads"][h]
    httpx.put(bad["url"], content=b"poisoned", headers=bad["headers"])
    httpx.put(good["url"], content=real, headers=good["headers"])

    manifest = {"size": len(real), "chunks": [{"offset": 0, "length": len(real), "sha256": h}]}
    assert direct_http.put("/files/f/manifest", json=manifest).status_code == 200
    assert gcs_bucket.blob(f"chunks/{h}").download_as_bytes() == real
    assert object_names(gcs_bucket, "pending/") == []


def test_direct_uploads_require_a_store_that_supports_them(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        create_app(LocalChunkStore(tmp_path / "c"), MetadataDB(tmp_path / "m.db"), direct_uploads=True)
