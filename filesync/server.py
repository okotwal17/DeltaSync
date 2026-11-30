"""FastAPI server: receives chunks and manifests, serves them back for restore.

Endpoints:
    POST /chunks/missing            which of these hashes don't you have?
    PUT  /chunks/{sha256}           upload one chunk (body = raw bytes)
    GET  /chunks/{sha256}           download one chunk
    PUT  /files/{path}/manifest     commit a new version of a file
    GET  /files/{path}/manifest     latest version's manifest
"""

from __future__ import annotations

from fastapi import FastAPI, HTTPException, Request, Response
from pydantic import BaseModel

from filesync.chunking import Chunk
from filesync.hashes import is_sha256_hex, sha256_hex
from filesync.manifest import Manifest
from filesync.metadata import MetadataDB
from filesync.store import ChunkNotFound, ChunkStore

MAX_CHUNK_SIZE = 16 * 1024 * 1024  # reject uploads above 16 MiB


# Request/response shapes. FastAPI validates incoming JSON against these
# and returns 422 automatically if the shape is wrong.
class MissingRequest(BaseModel):
    hashes: list[str]


class MissingResponse(BaseModel):
    missing: list[str]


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


def create_app(store: ChunkStore, db: MetadataDB) -> FastAPI:
    """Build the app around a given store and database (tests pass temp ones)."""
    app = FastAPI(title="FileSync")

    @app.post("/chunks/missing")
    def missing_chunks(req: MissingRequest) -> MissingResponse:
        for h in req.hashes:
            require_valid_hash(h)
        # dict.fromkeys removes duplicates while keeping the order.
        return MissingResponse(missing=[h for h in dict.fromkeys(req.hashes) if not store.has(h)])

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

        # A version may only point at chunks that really exist, so every
        # committed version can always be restored.
        missing = [h for h in dict.fromkeys(manifest.hashes) if not store.has(h)]
        if missing:
            raise HTTPException(409, {"message": "manifest references missing chunks", "missing": missing})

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
