"""ChunkStore: where chunk bytes live, keyed by their SHA-256 hash.

The store only knows "hash -> bytes". It knows nothing about files, paths,
or versions; that metadata lives in SQLite (see the server).
"""

from __future__ import annotations

import os
import tempfile
import uuid
from abc import ABC, abstractmethod
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path

from google.api_core import exceptions as gcs_errors
from google.cloud import storage

from google.auth.credentials import Credentials

from deltasync.hashes import is_sha256_hex, sha256_hex

MAX_CHUNK_SIZE = 16 * 1024 * 1024  # largest chunk any store accepts (16 MiB)
PARALLEL_REQUESTS = 8  # how many requests we send to cloud storage at the same time


class ChunkNotFound(KeyError):
    """Raised by get() when the store has no chunk with that hash."""


class ChunkStore(ABC):
    """Interface every storage backend implements (local disk, Google Cloud Storage)."""

    @abstractmethod
    def size(self, sha256: str) -> int | None:
        """Size in bytes of the stored chunk, or None if it isn't stored."""

    def has(self, sha256: str) -> bool:
        """True if a chunk with this hash is stored."""
        return self.size(sha256) is not None

    def sizes(self, hashes: Iterable[str]) -> dict[str, int | None]:
        """size() for many chunks. Stores where each lookup is slow can override this."""
        return {h: self.size(h) for h in hashes}

    @abstractmethod
    def put(self, sha256: str, data: bytes) -> None:
        """Store data under sha256. Storing an existing hash again is a no-op.

        The caller is responsible for checking that sha256 is really the hash
        of data (the server does this before calling put).
        """

    @abstractmethod
    def get(self, sha256: str) -> bytes:
        """Return the chunk's bytes, or raise ChunkNotFound."""


@dataclass(frozen=True)
class UploadTarget:
    """Where and how a client uploads one chunk directly to storage."""

    url: str
    headers: dict[str, str]  # the client must send exactly these headers


class DirectTransferStore(ABC):
    """Extra capability for stores that clients can upload to and download from directly.

    Clients never write to the final chunk location. They upload to a
    "pending" location; the server later checks the bytes really hash to the
    chunk's name and only then promotes them. So clients can't store wrong
    bytes under a hash, even though the server never received the upload.
    """

    @abstractmethod
    def upload_target(self, sha256: str) -> UploadTarget:
        """A short-lived URL a client can PUT the chunk's bytes to."""

    @abstractmethod
    def download_url(self, sha256: str) -> str:
        """A short-lived URL a client can GET the chunk's bytes from."""

    @abstractmethod
    def has_pending(self, sha256: str) -> bool:
        """True if an upload for sha256 is waiting to be verified.

        Its bytes may still be wrong. This only tells a client that is
        resuming a sync that it doesn't need to upload the chunk again yet.
        """

    @abstractmethod
    def promote_pending(self, sha256: str) -> bool:
        """Verify pending uploads for sha256 and store the first valid one.

        Returns True if the chunk is now stored. Pending uploads whose bytes
        don't match the hash are deleted.
        """


def require_valid_hash(sha256: str) -> None:
    """Reject anything that isn't a 64-char lowercase hex digest.

    The hash becomes part of a file path or object name, so a value like
    "../../etc/passwd" must never get through.
    """
    if not is_sha256_hex(sha256):
        raise ValueError(f"not a valid SHA-256 hex digest: {sha256!r}")


class LocalChunkStore(ChunkStore):
    """Stores each chunk as a file: <root>/<first 2 hex chars>/<full hash>.

    The 2-character subfolder ("fan-out") spreads chunks over 256 folders so
    no single folder ends up holding millions of files.
    """

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, sha256: str) -> Path:
        require_valid_hash(sha256)
        return self.root / sha256[:2] / sha256

    def size(self, sha256: str) -> int | None:
        try:
            return self._path(sha256).stat().st_size
        except FileNotFoundError:
            return None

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


class GCSChunkStore(ChunkStore, DirectTransferStore):
    """Stores each chunk as an object in a Google Cloud Storage bucket: chunks/<hash>.

    GCS is a flat key -> blob store, so no fan-out folders are needed. The
    bucket must already exist. Set STORAGE_EMULATOR_HOST to point the
    google-cloud-storage library at a local emulator instead of real GCS.

    Direct uploads (signed URLs) go to pending/<hash>/<random id>, and are only
    copied to chunks/<hash> after promote_pending() has checked their SHA-256.
    """

    def __init__(
        self,
        bucket: storage.Bucket,
        prefix: str = "chunks/",
        pending_prefix: str = "pending/",
        url_ttl: timedelta = timedelta(minutes=15),
        signing_credentials: Credentials | None = None,
        url_endpoint: str | None = None,
    ) -> None:
        self.bucket = bucket
        self.prefix = prefix
        self.pending_prefix = pending_prefix
        self.url_ttl = url_ttl
        # Signing a URL needs a service account identity. None means "use the
        # bucket's client credentials" (works with impersonated credentials).
        # Tests pass a throwaway key and the emulator's address instead.
        self.signing_credentials = signing_credentials
        self.url_endpoint = url_endpoint

    def _blob(self, sha256: str) -> storage.Blob:
        require_valid_hash(sha256)
        return self.bucket.blob(self.prefix + sha256)

    def size(self, sha256: str) -> int | None:
        # get_blob fetches the object's metadata (one request), or returns
        # None if it doesn't exist. The metadata includes the size.
        blob = self.bucket.get_blob(self._blob(sha256).name)
        return None if blob is None else blob.size

    def sizes(self, hashes: Iterable[str]) -> dict[str, int | None]:
        # Each lookup is a network request, so do several at once.
        hashes = list(hashes)
        with ThreadPoolExecutor(PARALLEL_REQUESTS) as pool:
            return dict(zip(hashes, pool.map(self.size, hashes)))

    def put(self, sha256: str, data: bytes) -> None:
        # if_generation_match=0 means "only create this object if it doesn't
        # exist yet". GCS checks that atomically on its side, so two clients
        # uploading the same chunk at once can't overwrite each other, and a
        # repeated put is a no-op, like LocalChunkStore. A single-request
        # upload is all-or-nothing, so there is no half-written object.
        try:
            self._blob(sha256).upload_from_string(
                data, content_type="application/octet-stream", if_generation_match=0
            )
        except gcs_errors.PreconditionFailed:
            pass  # already stored: same hash means same bytes

    def get(self, sha256: str) -> bytes:
        try:
            return self._blob(sha256).download_as_bytes()
        except gcs_errors.NotFound:
            raise ChunkNotFound(sha256) from None

    def upload_target(self, sha256: str) -> UploadTarget:
        require_valid_hash(sha256)
        # A random id per upload, so two clients uploading the same chunk at
        # once each get their own pending object.
        blob = self.bucket.blob(f"{self.pending_prefix}{sha256}/{uuid.uuid4().hex}")
        # Signed headers are part of the signature: GCS rejects the upload if
        # the client doesn't send them, and enforces the size range itself.
        headers = {
            "Content-Type": "application/octet-stream",
            "x-goog-content-length-range": f"0,{MAX_CHUNK_SIZE}",
        }
        url = blob.generate_signed_url(
            version="v4",
            method="PUT",
            expiration=self.url_ttl,
            content_type=headers["Content-Type"],
            headers={"x-goog-content-length-range": headers["x-goog-content-length-range"]},
            credentials=self.signing_credentials,
            api_access_endpoint=self.url_endpoint,
        )
        return UploadTarget(url=url, headers=headers)

    def download_url(self, sha256: str) -> str:
        return self._blob(sha256).generate_signed_url(
            version="v4",
            method="GET",
            expiration=self.url_ttl,
            credentials=self.signing_credentials,
            api_access_endpoint=self.url_endpoint,
        )

    def has_pending(self, sha256: str) -> bool:
        require_valid_hash(sha256)
        blobs = self.bucket.list_blobs(prefix=f"{self.pending_prefix}{sha256}/", max_results=1)
        return next(iter(blobs), None) is not None

    def promote_pending(self, sha256: str) -> bool:
        require_valid_hash(sha256)
        final = self._blob(sha256)
        stored = final.exists()
        for pending in self.bucket.list_blobs(prefix=f"{self.pending_prefix}{sha256}/"):
            if not stored:
                # The server reads the bytes back from GCS and checks them. If
                # the server runs in the same region as the bucket, this read
                # stays inside Google's network.
                data = pending.download_as_bytes()
                if len(data) <= MAX_CHUNK_SIZE and sha256_hex(data) == sha256:
                    try:
                        # Server-side copy: GCS copies the object internally,
                        # the bytes are not uploaded again.
                        self.bucket.copy_blob(pending, self.bucket, final.name, if_generation_match=0)
                    except gcs_errors.PreconditionFailed:
                        pass  # another commit promoted it first
                    stored = True
            # Valid and now copied, duplicate, or wrong bytes: either way the
            # pending object is no longer needed.
            try:
                pending.delete()
            except gcs_errors.NotFound:
                pass  # a concurrent commit already cleaned it up
        return stored
