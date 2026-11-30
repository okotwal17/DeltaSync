"""Sync client: upload only the chunks the server is missing, and restore files.

sync_file:  chunk -> ask server which hashes are missing -> upload those
            chunks (re-read from disk by offset) -> commit the manifest.
            Chunks go either through the server (PUT /chunks/{hash}) or, if
            the server hands out signed URLs, straight to cloud storage.
restore:    fetch manifest -> fetch each chunk -> verify its hash -> write.
"""

from __future__ import annotations

import os
import time
from dataclasses import dataclass
from pathlib import Path

import httpx

from deltasync.chunking import Chunker
from deltasync.hashes import sha256_hex
from deltasync.manifest import Manifest


class SyncError(Exception):
    """The server rejected something the client sent."""


class IntegrityError(SyncError):
    """Downloaded data doesn't match what the manifest says it should be."""


@dataclass(frozen=True)
class SyncReport:
    remote_path: str
    version: int
    created: bool  # False if the server already had this exact version
    file_size: int
    chunks_total: int
    chunks_uploaded: int
    bytes_uploaded: int
    seconds: float


class SyncClient:
    def __init__(
        self, http: httpx.Client, chunker: Chunker, storage_http: httpx.Client | None = None
    ) -> None:
        # Taking an httpx.Client (instead of a URL) lets tests pass FastAPI's
        # TestClient, which talks to the app in-process with no real server.
        self.http = http
        self.chunker = chunker
        # Separate client for direct uploads to cloud storage (signed URLs
        # point at storage, not at our server).
        self.storage_http = storage_http or httpx.Client(timeout=120)

    def sync_file(self, local_path: str | Path, remote_path: str) -> SyncReport:
        start = time.perf_counter()
        chunks = self.chunker.chunk_file(local_path)
        manifest = Manifest.from_chunks(chunks)

        # 1. Which chunks does the server not have yet?
        unique_hashes = list(dict.fromkeys(manifest.hashes))
        r = self.http.post("/chunks/missing", json={"hashes": unique_hashes})
        self._check(r)
        body = r.json()
        missing = set(body["missing"])
        uploads = body.get("uploads")  # signed URLs, if the server uses direct uploads

        # 2. Upload only those. A chunk repeated inside the file is sent once.
        bytes_uploaded = chunks_uploaded = 0
        with open(local_path, "rb") as f:
            for c in chunks:
                if c.sha256 not in missing:
                    continue
                f.seek(c.offset)
                data = f.read(c.length)
                if uploads is None:
                    # Through the server. If the file changed since chunking,
                    # data won't match the hash and the server rejects it (400).
                    self._check(self.http.put(f"/chunks/{c.sha256}", content=data))
                else:
                    # Straight to storage. A wrong upload is caught at commit,
                    # when the server verifies pending chunks (409 missing).
                    target = uploads[c.sha256]
                    self._check(self.storage_http.put(target["url"], content=data, headers=target["headers"]))
                missing.discard(c.sha256)
                bytes_uploaded += len(data)
                chunks_uploaded += 1

        # 3. Commit the manifest last: the server only accepts it once every
        #    chunk exists, so a half-finished sync never becomes a version.
        r = self.http.put(f"/files/{remote_path}/manifest", json=manifest.to_dict())
        self._check(r)
        result = r.json()

        return SyncReport(
            remote_path=remote_path,
            version=result["version"],
            created=result["created"],
            file_size=manifest.size,
            chunks_total=len(chunks),
            chunks_uploaded=chunks_uploaded,
            bytes_uploaded=bytes_uploaded,
            seconds=time.perf_counter() - start,
        )

    def sync_folder(self, folder: str | Path, remote_prefix: str = "") -> list[SyncReport]:
        """Sync every regular file under folder (sorted, so runs are repeatable)."""
        root = Path(folder)
        reports = []
        for path in sorted(p for p in root.rglob("*") if p.is_file()):
            remote = remote_prefix + path.relative_to(root).as_posix()
            reports.append(self.sync_file(path, remote))
        return reports

    def restore(self, remote_path: str, dest: str | Path) -> Manifest:
        r = self.http.get(f"/files/{remote_path}/manifest")
        if r.status_code == 404:
            raise FileNotFoundError(f"no such file on server: {remote_path}")
        self._check(r)
        body = r.json()
        manifest = Manifest.from_dict(body)

        # Write to a temp file and rename at the end, so a failed restore
        # never leaves a half-written file at dest.
        dest = Path(dest)
        tmp = dest.with_name(dest.name + ".deltasync-tmp")
        try:
            with open(tmp, "wb") as f:
                for c in manifest.chunks:
                    r = self.http.get(f"/chunks/{c.sha256}")
                    self._check(r)
                    data = r.content
                    # Don't trust the server either: verify every chunk.
                    if len(data) != c.length or sha256_hex(data) != c.sha256:
                        raise IntegrityError(f"chunk {c.sha256} at offset {c.offset} is corrupted")
                    f.write(data)
            os.replace(tmp, dest)
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
        return manifest

    @staticmethod
    def _check(r: httpx.Response) -> None:
        if r.is_error:
            raise SyncError(f"{r.request.method} {r.request.url.path} -> {r.status_code}: {r.text}")
