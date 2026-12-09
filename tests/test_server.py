from pathlib import Path

from fastapi.testclient import TestClient

from deltasync.hashes import sha256_hex
from deltasync.metadata import MetadataDB
from deltasync.server import create_app
from deltasync.store import MAX_CHUNK_SIZE, LocalChunkStore

A, B = b"aaaa", b"bb"
HA, HB = sha256_hex(A), sha256_hex(B)


def manifest_body(*parts: bytes) -> dict:
    chunks, offset = [], 0
    for p in parts:
        chunks.append({"offset": offset, "length": len(p), "sha256": sha256_hex(p)})
        offset += len(p)
    return {"size": offset, "chunks": chunks}


def test_missing_returns_only_unknown_hashes(http: TestClient) -> None:
    http.put(f"/chunks/{HA}", content=A)
    r = http.post("/chunks/missing", json={"hashes": [HA, HB, HB]})
    assert r.status_code == 200
    assert r.json() == {"missing": [HB], "direct": False}  # deduplicated, known one filtered out


def test_missing_rejects_malformed_hash(http: TestClient) -> None:
    r = http.post("/chunks/missing", json={"hashes": ["../etc/passwd"]})
    assert r.status_code == 400


def test_upload_and_download_chunk(http: TestClient) -> None:
    assert http.put(f"/chunks/{HA}", content=A).status_code == 201
    r = http.get(f"/chunks/{HA}")
    assert r.status_code == 200
    assert r.content == A


def test_corrupted_chunk_is_rejected_and_not_stored(http: TestClient, store: LocalChunkStore) -> None:
    corrupted = b"aaaX"  # bytes that do NOT hash to HA
    r = http.put(f"/chunks/{HA}", content=corrupted)
    assert r.status_code == 400
    assert not store.has(HA)
    # And the real bytes can still be uploaded afterwards.
    assert http.put(f"/chunks/{HA}", content=A).status_code == 201
    assert store.get(HA) == A


def test_oversized_chunk_is_rejected(http: TestClient) -> None:
    data = b"x" * (MAX_CHUNK_SIZE + 1)
    assert http.put(f"/chunks/{sha256_hex(data)}", content=data).status_code == 413


def test_get_unknown_chunk_is_404(http: TestClient) -> None:
    assert http.get(f"/chunks/{HA}").status_code == 404


def test_commit_rejected_when_a_chunk_is_missing(http: TestClient) -> None:
    http.put(f"/chunks/{HA}", content=A)
    r = http.put("/files/notes.txt/manifest", json=manifest_body(A, B))
    assert r.status_code == 409
    assert r.json()["detail"]["missing"] == [HB]
    assert http.get("/files/notes.txt/manifest").status_code == 404  # nothing committed


def test_commit_then_fetch_manifest(http: TestClient) -> None:
    http.put(f"/chunks/{HA}", content=A)
    http.put(f"/chunks/{HB}", content=B)
    r = http.put("/files/notes.txt/manifest", json=manifest_body(A, B))
    assert r.status_code == 200
    assert r.json() == {"path": "notes.txt", "version": 1, "created": True}

    r = http.get("/files/notes.txt/manifest")
    assert r.json() == {"path": "notes.txt", "version": 1, "direct": False, **manifest_body(A, B)}


def test_versions_increment_and_latest_wins(http: TestClient) -> None:
    http.put(f"/chunks/{HA}", content=A)
    http.put(f"/chunks/{HB}", content=B)
    assert http.put("/files/f/manifest", json=manifest_body(A)).json()["version"] == 1
    assert http.put("/files/f/manifest", json=manifest_body(A, B)).json()["version"] == 2
    assert http.get("/files/f/manifest").json()["size"] == 6


def test_committing_identical_manifest_does_not_create_a_version(http: TestClient) -> None:
    http.put(f"/chunks/{HA}", content=A)
    http.put("/files/f/manifest", json=manifest_body(A))
    r = http.put("/files/f/manifest", json=manifest_body(A))
    assert r.json() == {"path": "f", "version": 1, "created": False}


def test_nested_paths(http: TestClient) -> None:
    http.put(f"/chunks/{HA}", content=A)
    assert http.put("/files/docs/2026/a.txt/manifest", json=manifest_body(A)).status_code == 200
    assert http.get("/files/docs/2026/a.txt/manifest").json()["path"] == "docs/2026/a.txt"


def test_invalid_manifest_is_422(http: TestClient) -> None:
    body = manifest_body(A)
    body["size"] = 99  # doesn't match the chunks
    assert http.put("/files/f/manifest", json=body).status_code == 422


def test_empty_file_can_be_committed(http: TestClient) -> None:
    r = http.put("/files/empty.txt/manifest", json={"size": 0, "chunks": []})
    assert r.status_code == 200


def test_metadata_survives_restart(tmp_path: Path) -> None:
    store = LocalChunkStore(tmp_path / "chunks")
    store.put(HA, A)
    db_path = tmp_path / "meta.db"
    TestClient(create_app(store, MetadataDB(db_path))).put("/files/f/manifest", json=manifest_body(A))
    # A brand-new app on the same database file still knows about the file.
    fresh = TestClient(create_app(store, MetadataDB(db_path)))
    assert fresh.get("/files/f/manifest").json()["version"] == 1


def test_verification_is_on_by_default_and_only_skippable_explicitly(tmp_path: Path) -> None:
    store = LocalChunkStore(tmp_path / "chunks")
    db = MetadataDB(tmp_path / "meta.db")
    assert TestClient(create_app(store, db)).put(f"/chunks/{HA}", content=b"wrong").status_code == 400
    unsafe = TestClient(create_app(store, db, verify_uploads=False))
    assert unsafe.put(f"/chunks/{HA}", content=b"wrong").status_code == 201


def test_metadata_db_creates_its_folder(tmp_path: Path) -> None:
    # With a GCS store nothing else creates the data folder.
    MetadataDB(tmp_path / "does" / "not" / "exist" / "meta.db")
    assert (tmp_path / "does" / "not" / "exist" / "meta.db").exists()


def test_commit_rejects_lengths_that_do_not_match_stored_chunks(http: TestClient) -> None:
    http.put(f"/chunks/{HA}", content=A)  # 4 bytes
    lying = {"size": 10, "chunks": [{"offset": 0, "length": 10, "sha256": HA}]}
    r = http.put("/files/f/manifest", json=lying)
    assert r.status_code == 400
    assert r.json()["detail"]["chunks"] == [HA]
    assert http.get("/files/f/manifest").status_code == 404  # no version created


def test_old_versions_can_be_listed_and_fetched(http: TestClient) -> None:
    http.put(f"/chunks/{HA}", content=A)
    http.put(f"/chunks/{HB}", content=B)
    http.put("/files/d/f/manifest", json=manifest_body(A))
    http.put("/files/d/f/manifest", json=manifest_body(A, B))

    listed = http.get("/files/d/f/versions").json()["versions"]
    assert [(v["version"], v["size"]) for v in listed] == [(1, 4), (2, 6)]
    old = http.get("/files/d/f/manifest", params={"version": 1}).json()
    assert (old["version"], old["size"]) == (1, 4)


def test_unknown_version_or_file_is_404(http: TestClient) -> None:
    http.put("/files/f/manifest", json={"size": 0, "chunks": []})
    assert http.get("/files/f/manifest", params={"version": 2}).status_code == 404
    assert http.get("/files/nope/versions").status_code == 404


def test_signed_url_endpoints_do_not_exist_without_direct_transfers(http: TestClient) -> None:
    for endpoint in ("upload-urls", "download-urls"):
        assert http.post(f"/chunks/{endpoint}", json={"hashes": [HA]}).status_code in (404, 405)
