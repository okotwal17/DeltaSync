"""GCS-specific tests: end-to-end sync through a GCS-backed server, and direct
uploads with signed URLs (stage in pending/, verify, then promote to chunks/).

The ChunkStore contract tests in test_store.py also run against GCS. These
run against the local GCS emulator and are skipped if it isn't running.
"""

import random
import threading
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient
from google.cloud import storage
from google.oauth2 import service_account

from deltasync.chunking import FixedSizeChunker
from deltasync.client import SyncClient
from deltasync.errors import IntegrityError, SyncError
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
# Direct transfers (signed URLs): uploads are staged, then verified
# ---------------------------------------------------------------------------


@pytest.fixture
def direct_store(gcs_bucket: storage.Bucket, fake_signing_credentials: service_account.Credentials) -> GCSChunkStore:
    return GCSChunkStore(gcs_bucket, signing_credentials=fake_signing_credentials, url_endpoint=GCS_EMULATOR)


@pytest.fixture
def direct_http(tmp_path: Path, direct_store: GCSChunkStore) -> TestClient:
    return TestClient(create_app(direct_store, MetadataDB(tmp_path / "meta.db"), direct_transfers=True))


def object_names(bucket: storage.Bucket, prefix: str) -> list[str]:
    return [b.name for b in bucket.list_blobs(prefix=prefix)]


def test_upload_urls_are_signed_and_point_to_pending(direct_http: TestClient) -> None:
    h = sha256_hex(b"abc")
    body = direct_http.post("/chunks/missing", json={"hashes": [h]}).json()
    assert body == {"missing": [h], "direct": True}
    body = direct_http.post("/chunks/upload-urls", json={"hashes": [h]}).json()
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
    target = direct_http.post("/chunks/upload-urls", json={"hashes": [h]}).json()["uploads"][h]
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
    bad = direct_http.post("/chunks/upload-urls", json={"hashes": [h]}).json()["uploads"][h]
    good = direct_http.post("/chunks/upload-urls", json={"hashes": [h]}).json()["uploads"][h]
    httpx.put(bad["url"], content=b"poisoned", headers=bad["headers"])
    httpx.put(good["url"], content=real, headers=good["headers"])

    manifest = {"size": len(real), "chunks": [{"offset": 0, "length": len(real), "sha256": h}]}
    assert direct_http.put("/files/f/manifest", json=manifest).status_code == 200
    assert gcs_bucket.blob(f"chunks/{h}").download_as_bytes() == real
    assert object_names(gcs_bucket, "pending/") == []


def test_direct_transfers_require_a_store_that_supports_them(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        create_app(LocalChunkStore(tmp_path / "c"), MetadataDB(tmp_path / "m.db"), direct_transfers=True)


class FlakyStorage(httpx.BaseTransport):
    """Cloud storage connection that can fail or corrupt chosen uploads, and records requests."""

    def __init__(self, fail_after: int | None = None, status: int | None = None, corrupt_first: int = 0) -> None:
        self.real = httpx.HTTPTransport()
        self.fail_after = fail_after  # let this many uploads through, then fail
        self.status = status  # fail with this HTTP status instead of a dropped connection
        self.corrupt_first = corrupt_first  # replace the bytes of this many uploads
        self.methods: list[str] = []
        self.lock = threading.Lock()  # uploads come from several threads

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        with self.lock:
            self.methods.append(request.method)
            n = len(self.methods)
        if self.fail_after is not None and n > self.fail_after:
            if self.status is not None:
                return httpx.Response(self.status, text="expired", request=request)
            raise httpx.ConnectError("wifi died", request=request)
        if n <= self.corrupt_first:
            request = httpx.Request("PUT", request.url, headers={"Content-Type": "application/octet-stream"}, content=b"bad")
        return self.real.handle_request(request)


def direct_client(http: TestClient, storage_transport: FlakyStorage) -> SyncClient:
    return SyncClient(http, FixedSizeChunker(chunk_size=CHUNK), httpx.Client(transport=storage_transport))


def random_file(path: Path, chunks: int, seed: int = 3) -> bytes:
    data = random.Random(seed).randbytes(chunks * CHUNK)
    path.write_bytes(data)
    return data


def test_urls_are_requested_in_batches(
    direct_http: TestClient, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("deltasync.client.URL_BATCH", 4)
    asked: list[tuple[str, int]] = []
    real_post = direct_http.post

    def spy(url: str, json: dict) -> httpx.Response:
        asked.append((url, len(json["hashes"])))
        return real_post(url, json=json)

    monkeypatch.setattr(direct_http, "post", spy)
    client = direct_client(direct_http, FlakyStorage())
    data = random_file(tmp_path / "f", chunks=10)
    client.sync_file(tmp_path / "f", "f")
    client.restore("f", tmp_path / "out")
    assert (tmp_path / "out").read_bytes() == data
    assert [n for url, n in asked if url == "/chunks/upload-urls"] == [4, 4, 2]
    assert [n for url, n in asked if url == "/chunks/download-urls"] == [4, 4, 2]


@pytest.mark.parametrize("status", [None, 400])  # connection lost / URL expired
def test_interrupted_sync_resumes_without_uploading_finished_chunks_again(
    direct_http: TestClient, gcs_bucket: storage.Bucket, tmp_path: Path, status: int | None
) -> None:
    data = random_file(tmp_path / "f", chunks=20)
    with pytest.raises((httpx.ConnectError, SyncError)):
        direct_client(direct_http, FlakyStorage(fail_after=12, status=status)).sync_file(tmp_path / "f", "f")
    assert len(object_names(gcs_bucket, "pending/")) == 12
    assert direct_http.get("/files/f/manifest").status_code == 404  # no version yet

    client = direct_client(direct_http, FlakyStorage())
    assert client.sync_file(tmp_path / "f", "f").chunks_uploaded == 8  # only the rest
    assert object_names(gcs_bucket, "pending/") == []
    client.restore("f", tmp_path / "out")
    assert (tmp_path / "out").read_bytes() == data


def test_rejected_chunks_are_uploaded_again_automatically(direct_http: TestClient, tmp_path: Path) -> None:
    data = random_file(tmp_path / "f", chunks=10)
    client = direct_client(direct_http, FlakyStorage(corrupt_first=3))
    assert client.sync_file(tmp_path / "f", "f").chunks_uploaded == 10 + 3
    client.restore("f", tmp_path / "out")
    assert (tmp_path / "out").read_bytes() == data


def test_sync_gives_up_if_chunks_are_rejected_twice(
    direct_http: TestClient, gcs_bucket: storage.Bucket, tmp_path: Path
) -> None:
    random_file(tmp_path / "f", chunks=2)
    with pytest.raises(SyncError):
        direct_client(direct_http, FlakyStorage(corrupt_first=4)).sync_file(tmp_path / "f", "f")
    assert direct_http.get("/files/f/manifest").status_code == 404
    assert object_names(gcs_bucket, "") == []


def test_direct_restore_downloads_from_storage_not_the_server(
    direct_http: TestClient, direct_store: GCSChunkStore, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = random_file(tmp_path / "f", chunks=3) + b"z" * (3 * CHUNK)  # ends with a repeated chunk
    (tmp_path / "f").write_bytes(data)
    transport = FlakyStorage()
    client = direct_client(direct_http, transport)
    client.sync_file(tmp_path / "f", "f")

    def not_allowed(sha256: str) -> bytes:
        raise AssertionError("chunk bytes went through the server")

    monkeypatch.setattr(direct_store, "get", not_allowed)
    client.restore("f", tmp_path / "out")
    assert (tmp_path / "out").read_bytes() == data
    assert transport.methods.count("GET") == 6


def test_direct_restore_detects_corruption(
    direct_http: TestClient, gcs_bucket: storage.Bucket, tmp_path: Path
) -> None:
    random_file(tmp_path / "f", chunks=3)
    client = direct_client(direct_http, FlakyStorage())
    client.sync_file(tmp_path / "f", "f")
    next(iter(gcs_bucket.list_blobs(prefix="chunks/"))).upload_from_string(b"garbage")
    with pytest.raises(IntegrityError):
        client.restore("f", tmp_path / "out")
    assert not (tmp_path / "out").exists()
    assert not (tmp_path / "out.deltasync-tmp").exists()
