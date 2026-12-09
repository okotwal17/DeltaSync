"""The API endpoints: the URLs a client can call.

    POST /chunks/missing            which of these hashes don't you have?
    PUT  /chunks/{sha256}           upload one chunk through the server (body = raw bytes)
    GET  /chunks/{sha256}           download one chunk
    PUT  /files/{path}/manifest     commit a new version of a file
    GET  /files/{path}/manifest     latest version's manifest (or ?version=N)
    GET  /files/{path}/versions     list of all versions of a file

Only with direct transfers (chunk bytes go straight to/from cloud storage):
    POST /chunks/upload-urls        signed upload URLs for these chunks
    POST /chunks/download-urls      signed download URLs for these chunks
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

from fastapi import APIRouter, HTTPException, Request, Response

from deltasync.errors import ChunkNotFound
from deltasync.hashes import is_sha256_hex, sha256_hex
from deltasync.models import (
    CommitResponse,
    DownloadUrlsResponse,
    FileManifestResponse,
    HashList,
    Manifest,
    MissingResponse,
    UploadTarget,
    UploadUrlsResponse,
    VersionsResponse,
)
from deltasync.store import MAX_CHUNK_SIZE, PARALLEL_REQUESTS, DirectTransferStore

# Endpoints are attached to a router, and create_app() in server.py adds the
# router to the app. It also puts the store, database and settings in
# app.state, where the endpoints read them.
router = APIRouter()
direct_router = APIRouter()  # only added when direct transfers are on


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def require_valid_hashes(hashes: list[str]) -> None:
    """Answer the request with a 400 error if any of these isn't a SHA-256 hash."""
    for h in hashes:
        if not is_sha256_hex(h):
            raise HTTPException(400, f"not a valid SHA-256 hex digest: {h!r}")


def promote_uploads(store: DirectTransferStore, hashes: list[str]) -> list[str]:
    """Verify directly uploaded chunks. Returns the hashes that are now stored.

    Chunks uploaded with signed URLs are still pending: check their SHA-256
    (several at once) and promote the valid ones to real chunks.
    """
    with ThreadPoolExecutor(PARALLEL_REQUESTS) as pool:
        promoted = list(pool.map(store.promote_pending, hashes))
    return [h for h, ok in zip(hashes, promoted) if ok]


def upload_target_if_needed(store: DirectTransferStore, sha256: str) -> UploadTarget | None:
    """A signed upload URL, or None if an earlier, interrupted sync already uploaded the chunk."""
    if store.has_pending(sha256):
        return None
    return store.upload_target(sha256)


# ---------------------------------------------------------------------------
# Endpoints: chunks
# ---------------------------------------------------------------------------


@router.post("/chunks/missing")
def missing_chunks(req: HashList, request: Request) -> MissingResponse:
    """Say which of these chunks the server doesn't have.

    First step of a sync: the client then uploads only the missing chunks.
    """
    state = request.app.state
    require_valid_hashes(req.hashes)
    # dict.fromkeys removes duplicates while keeping the order.
    sizes = state.store.sizes(dict.fromkeys(req.hashes))
    missing = [h for h, size in sizes.items() if size is None]
    return MissingResponse(missing=missing, direct=state.direct_transfers)


# async because reading the raw request body is an async operation.
# The hashing and disk write below run on the event loop; for one 1 MiB
# chunk that's ~ a millisecond, acceptable for this project.
@router.put("/chunks/{sha256}", status_code=201)
async def put_chunk(sha256: str, request: Request) -> dict[str, int | str]:
    """Receive one chunk, check its hash, and store it.

    Used during a sync when chunks go through this server (no direct transfers).
    """
    state = request.app.state
    require_valid_hashes([sha256])
    data = await request.body()
    if len(data) > MAX_CHUNK_SIZE:
        raise HTTPException(413, f"chunk larger than {MAX_CHUNK_SIZE} bytes")
    # Never trust the client: the bytes must actually hash to the name.
    # Otherwise a buggy or malicious client could poison the store, and
    # since put() skips hashes it already has, the bad bytes would stay forever.
    if state.verify_uploads:
        actual = sha256_hex(data)
        if actual != sha256:
            raise HTTPException(400, f"body hashes to {actual}, not {sha256}")
    state.store.put(sha256, data)
    return {"sha256": sha256, "length": len(data)}


@router.get("/chunks/{sha256}")
def get_chunk(sha256: str, request: Request) -> Response:
    """Send back the bytes of one chunk.

    Used during a restore when chunks go through this server (no direct transfers).
    """
    require_valid_hashes([sha256])
    try:
        data = request.app.state.store.get(sha256)
    except ChunkNotFound:
        raise HTTPException(404, "chunk not found") from None
    return Response(content=data, media_type="application/octet-stream")


# ---------------------------------------------------------------------------
# Endpoints: files
# ---------------------------------------------------------------------------


# {path:path} lets the path contain slashes, e.g. /files/docs/a.txt/manifest.
# FastAPI builds the Manifest from the JSON body, which runs its checks
# (no gaps, sizes add up). If they fail, the client gets a 422.
@router.put("/files/{path:path}/manifest")
def commit_manifest(path: str, manifest: Manifest, request: Request) -> CommitResponse:
    """Save a new version of a file, after checking that all its chunks are stored.

    Last step of a sync. If nothing changed since the latest version, no new one is saved.
    """
    state = request.app.state
    # Stored size of every referenced chunk (None = not stored).
    sizes = state.store.sizes(dict.fromkeys(manifest.hashes))
    if state.direct_transfers:
        unverified = [h for h, size in sizes.items() if size is None]
        sizes.update(state.store.sizes(promote_uploads(state.store, unverified)))

    # A version may only point at chunks that really exist, with the
    # lengths the manifest claims, so every committed version can be restored.
    missing = [h for h, size in sizes.items() if size is None]
    if missing:
        raise HTTPException(409, {"message": "manifest references missing chunks", "missing": missing})
    wrong = list(dict.fromkeys(c.sha256 for c in manifest.chunks if c.length != sizes[c.sha256]))
    if wrong:
        raise HTTPException(400, {"message": "chunk lengths don't match the stored chunks", "chunks": wrong})

    version, created = state.db.commit(path, manifest)
    return CommitResponse(path=path, version=version, created=created)


@router.get("/files/{path:path}/manifest")
def get_manifest(path: str, request: Request, version: int | None = None) -> FileManifestResponse:
    """Send back a file's chunk list: the latest version, or the one asked for.

    First step of a restore: it tells the client which chunks to download.
    """
    state = request.app.state
    found = state.db.get(path, version)
    if found is None:
        raise HTTPException(404, "file or version not found")
    number, manifest = found
    return FileManifestResponse(
        path=path,
        version=number,
        size=manifest.size,
        chunks=list(manifest.chunks),
        direct=state.direct_transfers,
    )


@router.get("/files/{path:path}/versions")
def list_versions(path: str, request: Request) -> VersionsResponse:
    """List every saved version of a file, oldest first.

    Used by the `versions` command, to see what can be restored.
    """
    versions = request.app.state.db.versions(path)
    if not versions:
        raise HTTPException(404, "file not found")
    return VersionsResponse(path=path, versions=versions)


# ---------------------------------------------------------------------------
# Endpoints: signed URLs (only with direct transfers)
# ---------------------------------------------------------------------------
#
# Clients ask for URLs in small batches, just before using them, because
# the URLs expire. Creating a URL can itself be a network request (Google
# signs it for us), so each batch is handled several at a time.


@direct_router.post("/chunks/upload-urls")
def upload_urls(req: HashList, request: Request) -> UploadUrlsResponse:
    """Give the client signed links to upload chunks straight to cloud storage.

    Used during a sync instead of PUT /chunks/{sha256}. Chunks that are already
    uploaded and waiting to be verified get no link, so a sync can resume.
    """
    store = request.app.state.store
    require_valid_hashes(req.hashes)
    with ThreadPoolExecutor(PARALLEL_REQUESTS) as pool:
        targets = list(pool.map(lambda h: upload_target_if_needed(store, h), req.hashes))
    return UploadUrlsResponse(uploads={h: t for h, t in zip(req.hashes, targets) if t is not None})


@direct_router.post("/chunks/download-urls")
def download_urls(req: HashList, request: Request) -> DownloadUrlsResponse:
    """Give the client signed links to download chunks straight from cloud storage.

    Used during a restore instead of GET /chunks/{sha256}.
    """
    store = request.app.state.store
    require_valid_hashes(req.hashes)
    with ThreadPoolExecutor(PARALLEL_REQUESTS) as pool:
        urls = list(pool.map(store.download_url, req.hashes))
    return DownloadUrlsResponse(urls=dict(zip(req.hashes, urls)))
