"""FastAPI server: receives chunks and manifests, serves them back for restore.

Endpoints:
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

from fastapi import FastAPI, HTTPException, Request, Response
from pydantic import BaseModel

from deltasync.chunking import Chunk
from deltasync.hashes import is_sha256_hex, sha256_hex
from deltasync.manifest import Manifest
from deltasync.metadata import MetadataDB
from deltasync.store import (
    MAX_CHUNK_SIZE,
    PARALLEL_REQUESTS,
    ChunkNotFound,
    ChunkStore,
    DirectTransferStore,
)


# Request/response shapes. FastAPI validates incoming JSON against these
# and returns 422 automatically if the shape is wrong.
class HashList(BaseModel):
    hashes: list[str]


class UploadTargetModel(BaseModel):
    url: str
    headers: dict[str, str]


class MissingResponse(BaseModel):
    missing: list[str]
    # True: upload using /chunks/upload-urls. False: use PUT /chunks/{sha256}.
    direct: bool


class UploadUrlsResponse(BaseModel):
    # Chunks that are already uploaded and waiting to be verified are left out.
    uploads: dict[str, UploadTargetModel]


class DownloadUrlsResponse(BaseModel):
    urls: dict[str, str]


class ChunkModel(BaseModel):
    offset: int
    length: int
    sha256: str


class ManifestModel(BaseModel):
    size: int
    chunks: list[ChunkModel]


class CommitResponse(BaseModel):
    path: str
    version: int
    created: bool  # False if the manifest matched the latest version


class FileManifestResponse(ManifestModel):
    path: str
    version: int
    # True: download using /chunks/download-urls. False: use GET /chunks/{sha256}.
    direct: bool


class VersionModel(BaseModel):
    version: int
    size: int
    created_at: str


class VersionsResponse(BaseModel):
    path: str
    versions: list[VersionModel]


def require_valid_hash(sha256: str) -> None:
    if not is_sha256_hex(sha256):
        raise HTTPException(400, f"not a valid SHA-256 hex digest: {sha256!r}")


def create_app(
    store: ChunkStore,
    db: MetadataDB,
    verify_uploads: bool = True,
    direct_transfers: bool = False,
) -> FastAPI:
    """Build the app around a given store and database (tests pass temp ones).

    verify_uploads=False skips the SHA-256 check on chunk upload. It exists
    only so a benchmark can measure what the check costs; never turn it off
    for real use.

    direct_transfers=True hands clients signed URLs so chunk bytes go straight
    to and from storage instead of through this server. Needs a DirectTransferStore. The
    uploads are still verified: at manifest commit, before they become chunks.
    """
    if direct_transfers and not isinstance(store, DirectTransferStore):
        raise ValueError(f"{type(store).__name__} does not support direct transfers")
    app = FastAPI(title="DeltaSync")

    @app.post("/chunks/missing")
    def missing_chunks(req: HashList) -> MissingResponse:
        for h in req.hashes:
            require_valid_hash(h)
        # dict.fromkeys removes duplicates while keeping the order.
        sizes = store.sizes(dict.fromkeys(req.hashes))
        return MissingResponse(missing=[h for h, size in sizes.items() if size is None], direct=direct_transfers)

    if direct_transfers:
        assert isinstance(store, DirectTransferStore)
        add_direct_transfer_routes(app, store)

    # async because reading the raw request body is an async operation.
    # The hashing and disk write below run on the event loop; for one 1 MiB
    # chunk that's ~ a millisecond, acceptable for this project.
    @app.put("/chunks/{sha256}", status_code=201)
    async def put_chunk(sha256: str, request: Request) -> dict[str, int | str]:
        require_valid_hash(sha256)
        data = await request.body()
        if len(data) > MAX_CHUNK_SIZE:
            raise HTTPException(413, f"chunk larger than {MAX_CHUNK_SIZE} bytes")
        # Never trust the client: the bytes must actually hash to the name.
        # Otherwise a buggy or malicious client could poison the store, and
        # since put() skips hashes it already has, the bad bytes would stay forever.
        if verify_uploads:
            actual = sha256_hex(data)
            if actual != sha256:
                raise HTTPException(400, f"body hashes to {actual}, not {sha256}")
        store.put(sha256, data)
        return {"sha256": sha256, "length": len(data)}

    @app.get("/chunks/{sha256}")
    def get_chunk(sha256: str) -> Response:
        require_valid_hash(sha256)
        try:
            data = store.get(sha256)
        except ChunkNotFound:
            raise HTTPException(404, "chunk not found") from None
        return Response(content=data, media_type="application/octet-stream")

    # {path:path} lets the path contain slashes, e.g. /files/docs/a.txt/manifest.
    @app.put("/files/{path:path}/manifest")
    def commit_manifest(path: str, body: ManifestModel) -> CommitResponse:
        try:
            manifest = Manifest(
                size=body.size,
                chunks=tuple(Chunk(c.offset, c.length, c.sha256) for c in body.chunks),
            )
        except ValueError as e:
            raise HTTPException(400, str(e)) from None

        # Stored size of every referenced chunk (None = not stored).
        sizes = store.sizes(dict.fromkeys(manifest.hashes))
        if direct_transfers:
            # Chunks uploaded with signed URLs are still pending: verify their
            # SHA-256 now (several at once) and promote the valid ones to real chunks.
            assert isinstance(store, DirectTransferStore)
            unverified = [h for h, size in sizes.items() if size is None]
            with ThreadPoolExecutor(PARALLEL_REQUESTS) as pool:
                promoted = list(pool.map(store.promote_pending, unverified))
            sizes.update(store.sizes(h for h, ok in zip(unverified, promoted) if ok))

        # A version may only point at chunks that really exist, with the
        # lengths the manifest claims, so every committed version can be restored.
        missing = [h for h, size in sizes.items() if size is None]
        if missing:
            raise HTTPException(409, {"message": "manifest references missing chunks", "missing": missing})
        wrong = list(dict.fromkeys(c.sha256 for c in manifest.chunks if c.length != sizes[c.sha256]))
        if wrong:
            raise HTTPException(400, {"message": "chunk lengths don't match the stored chunks", "chunks": wrong})

        version, created = db.commit(path, manifest)
        return CommitResponse(path=path, version=version, created=created)

    @app.get("/files/{path:path}/manifest")
    def get_manifest(path: str, version: int | None = None) -> FileManifestResponse:
        found = db.get(path, version)
        if found is None:
            raise HTTPException(404, "file or version not found")
        number, manifest = found
        return FileManifestResponse(path=path, version=number, direct=direct_transfers, **manifest.to_dict())

    @app.get("/files/{path:path}/versions")
    def list_versions(path: str) -> VersionsResponse:
        versions = db.versions(path)
        if not versions:
            raise HTTPException(404, "file not found")
        return VersionsResponse(
            path=path,
            versions=[VersionModel(version=v.version, size=v.size, created_at=v.created_at) for v in versions],
        )

    return app


def add_direct_transfer_routes(app: FastAPI, store: DirectTransferStore) -> None:
    """Endpoints that hand out signed URLs.

    Clients ask for URLs in small batches, just before using them, because
    the URLs expire. Creating a URL can itself be a network request (Google
    signs it for us), so each batch is handled several at a time.
    """

    @app.post("/chunks/upload-urls")
    def upload_urls(req: HashList) -> UploadUrlsResponse:
        for h in req.hashes:
            require_valid_hash(h)

        def target(h: str) -> UploadTargetModel | None:
            if store.has_pending(h):
                return None  # uploaded by an earlier, interrupted sync
            t = store.upload_target(h)
            return UploadTargetModel(url=t.url, headers=t.headers)

        with ThreadPoolExecutor(PARALLEL_REQUESTS) as pool:
            targets = list(pool.map(target, req.hashes))
        return UploadUrlsResponse(uploads={h: t for h, t in zip(req.hashes, targets) if t is not None})

    @app.post("/chunks/download-urls")
    def download_urls(req: HashList) -> DownloadUrlsResponse:
        for h in req.hashes:
            require_valid_hash(h)
        with ThreadPoolExecutor(PARALLEL_REQUESTS) as pool:
            return DownloadUrlsResponse(urls=dict(zip(req.hashes, pool.map(store.download_url, req.hashes))))
