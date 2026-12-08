"""The data classes shared by the rest of the code.

These only hold data. Classes that do work (chunkers, stores, the database,
the client) stay in their own files.

Two kinds:
  - dataclasses: used everywhere, including inside the API messages below
  - BaseModel classes: the JSON bodies of requests and responses. FastAPI
    checks incoming JSON against them and returns 422 if it doesn't fit.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from typing import Any

from pydantic import BaseModel

from deltasync.hashes import is_sha256_hex


# frozen=True means the fields can't be changed after the object is created.
@dataclass(frozen=True)
class Chunk:
    offset: int  # byte position in the file where this chunk starts
    length: int  # number of bytes in the chunk
    sha256: str  # hex SHA-256 of the chunk's bytes: its identity


@dataclass(frozen=True)
class Manifest:
    """One version of a file: its total size plus its ordered list of chunks.

    Restoring the file means fetching each chunk by hash, in order, and
    concatenating them. As JSON:
        {"size": 10, "chunks": [{"offset": 0, "length": 4, "sha256": "61be..."}, ...]}
    """

    size: int  # total bytes in the file
    chunks: tuple[Chunk, ...]  # in file order

    def __post_init__(self) -> None:
        # Validate on construction so an invalid Manifest object can't exist.
        # The chunks must tile the file exactly: start at 0, no gaps, no
        # overlaps, and end at `size`.
        expected_offset = 0
        for c in self.chunks:
            if not is_sha256_hex(c.sha256):
                raise ValueError(f"invalid chunk hash: {c.sha256!r}")
            if c.length <= 0:
                raise ValueError(f"chunk length must be positive: {c.length}")
            if c.offset != expected_offset:
                raise ValueError(f"chunk at offset {c.offset}, expected {expected_offset}")
            expected_offset += c.length
        if expected_offset != self.size:
            raise ValueError(f"chunks cover {expected_offset} bytes, but size is {self.size}")

    @classmethod
    def from_chunks(cls, chunks: list[Chunk]) -> Manifest:
        """Build a manifest directly from a chunker's output."""
        return cls(size=sum(c.length for c in chunks), chunks=tuple(chunks))

    @property
    def hashes(self) -> list[str]:
        return [c.sha256 for c in self.chunks]

    def to_dict(self) -> dict[str, Any]:
        return {"size": self.size, "chunks": [asdict(c) for c in self.chunks]}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Manifest:
        chunks = tuple(Chunk(c["offset"], c["length"], c["sha256"]) for c in data["chunks"])
        return cls(size=data["size"], chunks=chunks)

    # to_json and from_json are only used by tests for now. Kept in case we
    # later want to save or send a manifest as JSON text.
    def to_json(self) -> str:
        return json.dumps(self.to_dict())

    @classmethod
    def from_json(cls, text: str) -> Manifest:
        return cls.from_dict(json.loads(text))


@dataclass(frozen=True)
class VersionInfo:
    version: int
    size: int
    created_at: str  # UTC, ISO 8601


@dataclass(frozen=True)
class UploadTarget:
    """Where and how a client uploads one chunk directly to storage."""

    url: str
    headers: dict[str, str]  # the client must send exactly these headers


@dataclass(frozen=True)
class SyncReport:
    """What happened when the client synced one file."""

    remote_path: str
    version: int
    created: bool  # False if the server already had this exact version
    file_size: int
    chunks_total: int
    chunks_uploaded: int
    bytes_uploaded: int
    seconds: float


# ---------------------------------------------------------------------------
# API requests and responses
# ---------------------------------------------------------------------------


class HashList(BaseModel):
    hashes: list[str]


class MissingResponse(BaseModel):
    missing: list[str]
    # True: upload using /chunks/upload-urls. False: use PUT /chunks/{sha256}.
    direct: bool


class UploadUrlsResponse(BaseModel):
    # Chunks that are already uploaded and waiting to be verified are left out.
    uploads: dict[str, UploadTarget]


class DownloadUrlsResponse(BaseModel):
    urls: dict[str, str]


class CommitResponse(BaseModel):
    path: str
    version: int
    created: bool  # False if the manifest matched the latest version


class FileManifestResponse(BaseModel):
    path: str
    version: int
    size: int
    chunks: list[Chunk]
    # True: download using /chunks/download-urls. False: use GET /chunks/{sha256}.
    direct: bool


class VersionsResponse(BaseModel):
    path: str
    versions: list[VersionInfo]
