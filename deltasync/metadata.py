"""SQLite metadata: which versions of which files exist, and their manifests.

Chunk bytes are NOT stored here (they live in a ChunkStore). This database
only records, for each file version, the ordered list of chunk hashes.

Schema:
    versions        one row per committed version of a file
    version_chunks  the manifest of each version, one row per chunk, in order

The manifest is stored as rows (not as one JSON blob) so that later we can ask
"which versions reference chunk X?", which garbage collection will need.
"""

from __future__ import annotations

import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import NamedTuple

from deltasync.chunking import Chunk
from deltasync.manifest import Manifest

SCHEMA = """
CREATE TABLE IF NOT EXISTS versions (
    id         INTEGER PRIMARY KEY,
    path       TEXT    NOT NULL,
    version    INTEGER NOT NULL,
    size       INTEGER NOT NULL,
    created_at TEXT    NOT NULL,
    UNIQUE (path, version)
);
CREATE TABLE IF NOT EXISTS version_chunks (
    version_id  INTEGER NOT NULL REFERENCES versions(id),
    idx         INTEGER NOT NULL,  -- position of the chunk in the file
    byte_offset INTEGER NOT NULL,  -- ("offset" is an SQL keyword)
    length      INTEGER NOT NULL,
    sha256      TEXT    NOT NULL,
    PRIMARY KEY (version_id, idx)
);
"""


class VersionInfo(NamedTuple):
    version: int
    size: int
    created_at: str  # UTC, ISO 8601


class MetadataDB:
    def __init__(self, db_path: str | Path) -> None:
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self.db_path = str(db_path)
        with closing(self._connect()) as conn:
            conn.executescript(SCHEMA)

    def _connect(self) -> sqlite3.Connection:
        # A new connection per operation: simple, and safe because FastAPI
        # runs request handlers on several threads (a sqlite3 connection must
        # not be shared between threads by default).
        # isolation_level=None means we control transactions with explicit BEGIN/COMMIT.
        return sqlite3.connect(self.db_path, isolation_level=None)

    def get(self, path: str, version: int | None = None) -> tuple[int, Manifest] | None:
        """Return (version number, manifest) of one version (default: the newest), or None."""
        with closing(self._connect()) as conn:
            return self._get(conn, path, version)

    def versions(self, path: str) -> list[VersionInfo]:
        """All versions of `path`, oldest first (empty if the file doesn't exist)."""
        with closing(self._connect()) as conn:
            rows = conn.execute(
                "SELECT version, size, created_at FROM versions WHERE path = ? ORDER BY version", (path,)
            ).fetchall()
        return [VersionInfo(*row) for row in rows]

    def commit(self, path: str, manifest: Manifest) -> tuple[int, bool]:
        """Record a new version of `path`. Returns (version, created).

        If the manifest is identical to the latest version, nothing is written
        and (latest version, False) is returned, so re-syncing an unchanged
        file doesn't pile up duplicate versions.
        """
        with closing(self._connect()) as conn:
            # BEGIN IMMEDIATE takes the write lock now, so two clients
            # committing the same path at once can't both compute the same
            # "next version" number.
            conn.execute("BEGIN IMMEDIATE")
            try:
                latest = self._get(conn, path)
                if latest is not None and latest[1] == manifest:
                    conn.execute("COMMIT")
                    return latest[0], False

                version = 1 if latest is None else latest[0] + 1
                cur = conn.execute(
                    "INSERT INTO versions (path, version, size, created_at) VALUES (?, ?, ?, ?)",
                    (path, version, manifest.size, datetime.now(timezone.utc).isoformat()),
                )
                version_id = cur.lastrowid
                conn.executemany(
                    "INSERT INTO version_chunks (version_id, idx, byte_offset, length, sha256)"
                    " VALUES (?, ?, ?, ?, ?)",
                    [(version_id, i, c.offset, c.length, c.sha256) for i, c in enumerate(manifest.chunks)],
                )
                conn.execute("COMMIT")
                return version, True
            except BaseException:
                conn.execute("ROLLBACK")
                raise

    @staticmethod
    def _get(
        conn: sqlite3.Connection, path: str, version: int | None = None
    ) -> tuple[int, Manifest] | None:
        # With no version given, the first condition is true for every row,
        # so this picks the highest version number.
        row = conn.execute(
            "SELECT id, version, size FROM versions WHERE path = ? AND (? IS NULL OR version = ?)"
            " ORDER BY version DESC LIMIT 1",
            (path, version, version),
        ).fetchone()
        if row is None:
            return None
        version_id, number, size = row
        rows = conn.execute(
            "SELECT byte_offset, length, sha256 FROM version_chunks WHERE version_id = ? ORDER BY idx",
            (version_id,),
        ).fetchall()
        chunks = tuple(Chunk(offset, length, sha256) for offset, length, sha256 in rows)
        return number, Manifest(size=size, chunks=chunks)
