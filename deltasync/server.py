"""FastAPI server: receives chunks and manifests, serves them back for restore.

Endpoints:
    POST /chunks/missing            which of these hashes don't you have?
                                    (with direct uploads: also a signed upload URL for each)
    PUT  /chunks/{sha256}           upload one chunk through the server (body = raw bytes)
    GET  /chunks/{sha256}           download one chunk
    PUT  /files/{path}/manifest     commit a new version of a file
    GET  /files/{path}/manifest     latest version's manifest
"""

from __future__ import annotations

from fastapi import FastAPI, HTTPException, Request, Response
from pydantic import BaseModel

from deltasync.chunking import Chunk
from deltasync.hashes import is_sha256_hex, sha256_hex
from deltasync.manifest import Manifest
from deltasync.metadata import MetadataDB
from deltasync.store import MAX_CHUNK_SIZE, ChunkNotFound, ChunkStore, DirectUploadStore


# Request/response shapes. FastAPI validates incoming JSON against these
# and returns 422 automatically if the shape is wrong.
class MissingRequest(BaseModel):
    hashes: list[str]


class UploadTargetModel(BaseModel):
    url: str
    headers: dict[str, str]


class MissingResponse(BaseModel):
    missing: list[str]
    # Only with direct uploads: where to PUT each missing chunk. When absent,
    # clients upload through PUT /chunks/{sha256} instead.
    uploads: dict[str, UploadTargetModel] | None = None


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


def require_valid_hash(sha256: str) -> None:
    if not is_sha256_hex(sha256):
        raise HTTPException(400, f"not a valid SHA-256 hex digest: {sha256!r}")


def create_app(
    store: ChunkStore,
    db: MetadataDB,
    verify_uploads: bool = True,
    direct_uploads: bool = False,
) -> FastAPI:
    """Build the app around a given store and database (tests pass temp ones).

    verify_uploads=False skips the SHA-256 check on chunk upload. It exists
    only so a benchmark can measure what the check costs; never turn it off
    for real use.

    direct_uploads=True hands clients signed URLs so chunk bytes go straight
    to storage instead of through this server. Needs a DirectUploadStore. The
    bytes are still verified: at manifest commit, before they become chunks.
    """
    if direct_uploads and not isinstance(store, DirectUploadStore):
        raise ValueError(f"{type(store).__name__} does not support direct uploads")
    app = FastAPI(title="DeltaSync")

    @app.post("/chunks/missing", response_model_exclude_none=True)
    def missing_chunks(req: MissingRequest) -> MissingResponse:
        for h in req.hashes:
            require_valid_hash(h)
        # dict.fromkeys removes duplicates while keeping the order.
        missing = [h for h in dict.fromkeys(req.hashes) if not store.has(h)]
        if not direct_uploads:
            return MissingResponse(missing=missing)
        assert isinstance(store, DirectUploadStore)
        uploads = {}
        for h in missing:
            target = store.upload_target(h)
            uploads[h] = UploadTargetModel(url=target.url, headers=target.headers)
        return MissingResponse(missing=missing, uploads=uploads)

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
        sizes = {h: store.size(h) for h in dict.fromkeys(manifest.hashes)}
        if direct_uploads:
            # Chunks uploaded with signed URLs are still pending: verify their
            # SHA-256 now and promote the valid ones to real chunks.
            assert isinstance(store, DirectUploadStore)
            for h, size in sizes.items():
                if size is None and store.promote_pending(h):
                    sizes[h] = store.size(h)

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
    def get_manifest(path: str) -> FileManifestResponse:
        latest = db.latest(path)
        if latest is None:
            raise HTTPException(404, "file not found")
        version, manifest = latest
        return FileManifestResponse(path=path, version=version, **manifest.to_dict())

    return app
