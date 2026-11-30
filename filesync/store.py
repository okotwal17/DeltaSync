"""ChunkStore: where chunk bytes live, keyed by their SHA-256 hash.

The store only knows "hash -> bytes". It knows nothing about files, paths,
or versions; that metadata lives in SQLite (see the server).
"""

from __future__ import annotations

import os
import tempfile
from abc import ABC, abstractmethod
from pathlib import Path

from filesync.hashes import is_sha256_hex


class ChunkNotFound(KeyError):
    """Raised by get() when the store has no chunk with that hash."""


class ChunkStore(ABC):
    """Interface every storage backend implements (local disk now, GCS later)."""

    @abstractmethod
    def has(self, sha256: str) -> bool:
        """True if a chunk with this hash is stored."""

    @abstractmethod
    def put(self, sha256: str, data: bytes) -> None:
        """Store data under sha256. Storing an existing hash again is a no-op.

        The caller is responsible for checking that sha256 is really the hash
        of data (the server does this before calling put).
        """

    @abstractmethod
    def get(self, sha256: str) -> bytes:
        """Return the chunk's bytes, or raise ChunkNotFound."""


class LocalChunkStore(ChunkStore):
    """Stores each chunk as a file: <root>/<first 2 hex chars>/<full hash>.

    The 2-character subfolder ("fan-out") spreads chunks over 256 folders so
    no single folder ends up holding millions of files.
    """

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, sha256: str) -> Path:
        # The hash becomes part of a file path, so reject anything that isn't
        # a real hex digest: a value like "../../etc/passwd" must never get through.
        if not is_sha256_hex(sha256):
            raise ValueError(f"not a valid SHA-256 hex digest: {sha256!r}")
        return self.root / sha256[:2] / sha256

    def has(self, sha256: str) -> bool:
        return self._path(sha256).exists()

    def put(self, sha256: str, data: bytes) -> None:
        path = self._path(sha256)
        if path.exists():
            return  # same hash means same bytes, so there is nothing to do
        path.parent.mkdir(exist_ok=True)

        # Write to a temp file in the same folder, then atomically rename it
        # into place. A crash mid-write leaves only a stray temp file, never
        # a half-written chunk under a real hash.
        fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=".tmp-")
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(data)
            os.replace(tmp_name, path)
        except BaseException:
            Path(tmp_name).unlink(missing_ok=True)
            raise

    def get(self, sha256: str) -> bytes:
        try:
            return self._path(sha256).read_bytes()
        except FileNotFoundError:
            raise ChunkNotFound(sha256) from None
