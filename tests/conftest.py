"""Shared fixtures: a server backed by temp storage, reachable via TestClient.

TestClient calls the FastAPI app in-process (no real network), and it is an
httpx.Client, so the sync client can use it exactly like a real connection.
"""

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from filesync.metadata import MetadataDB
from filesync.server import create_app
from filesync.store import LocalChunkStore


@pytest.fixture
def store(tmp_path: Path) -> LocalChunkStore:
    return LocalChunkStore(tmp_path / "server" / "chunks")


@pytest.fixture
def http(tmp_path: Path, store: LocalChunkStore) -> TestClient:
    db = MetadataDB(tmp_path / "server" / "meta.db")
    return TestClient(create_app(store, db))
