"""Sync client: upload only the chunks the server is missing, and restore files.

sync_file:  chunk -> ask server which hashes are missing -> upload those
            chunks (re-read from disk by offset) -> commit the manifest.
restore:    fetch manifest -> fetch each chunk -> verify its hash -> write.

Chunk bytes travel one of two ways; the server says which:
  - through the server, one chunk at a time
  - directly to/from cloud storage with signed URLs, several at a time. URLs
    expire, so they are requested in batches, just before they are used.
"""

from __future__ import annotations

import os
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

import httpx

from deltasync.chunking import Chunk, Chunker
from deltasync.hashes import sha256_hex
from deltasync.manifest import Manifest

URL_BATCH = 64  # signed URLs requested at a time
PARALLEL_TRANSFERS = 8  # chunks uploaded or downloaded at the same time
HASH_BATCH = 1000  # hashes per "which are missing?" request


class SyncError(Exception):
    """The server rejected something the client sent."""


class IntegrityError(SyncError):
    """Downloaded data doesn't match what the manifest says it should be."""


def batches(items: list[Chunk], size: int) -> Iterator[list[Chunk]]:
    for i in range(0, len(items), size):
        yield items[i : i + size]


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
        # Separate client for direct transfers (signed URLs point at cloud
        # storage, not at our server).
        self.storage_http = storage_http or httpx.Client(timeout=120)

    def sync_file(self, local_path: str | Path, remote_path: str) -> SyncReport:
        start = time.perf_counter()
        chunks = self.chunker.chunk_file(local_path)
        manifest = Manifest.from_chunks(chunks)

        # 1. Which chunks does the server not have yet? One Chunk per hash, so
        #    a chunk repeated inside the file is only asked about and sent once.
        unique = list({c.sha256: c for c in chunks}.values())
        missing: list[Chunk] = []
        direct = False
        for batch in batches(unique, HASH_BATCH):
            r = self.http.post("/chunks/missing", json={"hashes": [c.sha256 for c in batch]})
            self._check(r)
            body = r.json()
            direct = body["direct"]
            absent = set(body["missing"])
            missing += [c for c in batch if c.sha256 in absent]

        # 2. Upload only those.
        upload = self._upload_direct if direct else self._upload_via_server
        uploaded = upload(local_path, missing)

        # 3. Commit the manifest last: the server only accepts it once every
        #    chunk exists, so a half-finished sync never becomes a version.
        r = self._commit(remote_path, manifest)
        if direct and r.status_code == 409:
            # The server verifies direct uploads now, and some had wrong bytes
            # (it deleted those). Upload just those again and retry once.
            rejected = set(r.json()["detail"]["missing"])
            uploaded += self._upload_direct(local_path, [c for c in unique if c.sha256 in rejected])
            r = self._commit(remote_path, manifest)
        self._check(r)
        result = r.json()

        return SyncReport(
            remote_path=remote_path,
            version=result["version"],
            created=result["created"],
            file_size=manifest.size,
            chunks_total=len(chunks),
            chunks_uploaded=len(uploaded),
            bytes_uploaded=sum(c.length for c in uploaded),
            seconds=time.perf_counter() - start,
        )

    def _commit(self, remote_path: str, manifest: Manifest) -> httpx.Response:
        return self.http.put(f"/files/{remote_path}/manifest", json=manifest.to_dict())

    def _upload_via_server(self, local_path: str | Path, chunks: list[Chunk]) -> list[Chunk]:
        """Upload chunks one by one through our server. Returns the chunks sent."""
        with open(local_path, "rb") as f:
            for c in chunks:
                f.seek(c.offset)
                # If the file changed since chunking, the bytes won't match
                # the hash and the server rejects them (400).
                self._check(self.http.put(f"/chunks/{c.sha256}", content=f.read(c.length)))
        return chunks

    def _upload_direct(self, local_path: str | Path, chunks: list[Chunk]) -> list[Chunk]:
        """Upload chunks straight to cloud storage. Returns the chunks sent.

        Chunks that an earlier, interrupted sync already uploaded get no URL
        from the server and are skipped.
        """

        def upload_one(c: Chunk, target: dict) -> None:
            # Each thread opens the file itself: a shared file object has only
            # one position, so threads would read from the wrong place.
            with open(local_path, "rb") as f:
                f.seek(c.offset)
                data = f.read(c.length)
            self._check(self.storage_http.put(target["url"], content=data, headers=target["headers"]))

        sent: list[Chunk] = []
        with ThreadPoolExecutor(PARALLEL_TRANSFERS) as pool:
            for batch in batches(chunks, URL_BATCH):
                r = self.http.post("/chunks/upload-urls", json={"hashes": [c.sha256 for c in batch]})
                self._check(r)
                targets = r.json()["uploads"]
                to_send = [c for c in batch if c.sha256 in targets]
                # list() waits for the whole batch and raises if any upload failed.
                list(pool.map(lambda c: upload_one(c, targets[c.sha256]), to_send))
                sent += to_send
        return sent

    def sync_folder(self, folder: str | Path, remote_prefix: str = "") -> list[SyncReport]:
        """Sync every regular file under folder (sorted, so runs are repeatable)."""
        root = Path(folder)
        reports = []
        for path in sorted(p for p in root.rglob("*") if p.is_file()):
            remote = remote_prefix + path.relative_to(root).as_posix()
            reports.append(self.sync_file(path, remote))
        return reports

    def versions(self, remote_path: str) -> list[dict]:
        """All versions of a file, oldest first: version, size, created_at."""
        r = self.http.get(f"/files/{remote_path}/versions")
        if r.status_code == 404:
            raise FileNotFoundError(f"no such file on server: {remote_path}")
        self._check(r)
        return r.json()["versions"]

    def restore(self, remote_path: str, dest: str | Path, version: int | None = None) -> Manifest:
        """Download a file to dest: the latest version, or a specific one."""
        params = {} if version is None else {"version": version}
        r = self.http.get(f"/files/{remote_path}/manifest", params=params)
        if r.status_code == 404:
            wanted = remote_path if version is None else f"{remote_path} version {version}"
            raise FileNotFoundError(f"no such file on server: {wanted}")
        self._check(r)
        body = r.json()
        manifest = Manifest.from_dict(body)

        # Write to a temp file and rename at the end, so a failed restore
        # never leaves a half-written file at dest.
        dest = Path(dest)
        tmp = dest.with_name(dest.name + ".deltasync-tmp")
        try:
            tmp.write_bytes(b"")
            if body["direct"]:
                self._download_direct(tmp, manifest)
            else:
                self._download_via_server(tmp, manifest)
            os.replace(tmp, dest)
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
        return manifest

    def _download_via_server(self, tmp: Path, manifest: Manifest) -> None:
        with open(tmp, "wb") as f:
            for c in manifest.chunks:
                f.write(self._fetch(self.http, f"/chunks/{c.sha256}", c))

    def _download_direct(self, tmp: Path, manifest: Manifest) -> None:
        def download_one(c: Chunk, url: str) -> None:
            data = self._fetch(self.storage_http, url, c)
            # Chunks finish in any order, so each is written at its own offset.
            with open(tmp, "r+b") as f:
                f.seek(c.offset)
                f.write(data)

        with ThreadPoolExecutor(PARALLEL_TRANSFERS) as pool:
            for batch in batches(list(manifest.chunks), URL_BATCH):
                r = self.http.post("/chunks/download-urls", json={"hashes": [c.sha256 for c in batch]})
                self._check(r)
                urls = r.json()["urls"]
                list(pool.map(lambda c: download_one(c, urls[c.sha256]), batch))

    def _fetch(self, http: httpx.Client, url: str, c: Chunk) -> bytes:
        """Download one chunk and verify it: don't trust the server or the storage."""
        r = http.get(url)
        self._check(r)
        data = r.content
        if len(data) != c.length or sha256_hex(data) != c.sha256:
            raise IntegrityError(f"chunk {c.sha256} at offset {c.offset} is corrupted")
        return data

    @staticmethod
    def _check(r: httpx.Response) -> None:
        if r.is_error:
            raise SyncError(f"{r.request.method} {r.request.url.path} -> {r.status_code}: {r.text}")
