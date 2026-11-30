"""Shared fixtures: a server backed by temp storage, reachable via TestClient.

TestClient calls the FastAPI app in-process (no real network), and it is an
httpx.Client, so the sync client can use it exactly like a real connection.

GCS tests run against a local emulator (fake-gcs-server in Docker) and are
skipped if it isn't running. Start it with:
    docker run -d --name deltasync-fake-gcs -p 4443:4443 fsouza/fake-gcs-server -scheme http -port 4443
"""

import os
import uuid
from collections.abc import Iterator
from pathlib import Path

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi.testclient import TestClient
from google.cloud import storage
from google.oauth2 import service_account

from deltasync.metadata import MetadataDB
from deltasync.server import create_app
from deltasync.store import LocalChunkStore


@pytest.fixture
def store(tmp_path: Path) -> LocalChunkStore:
    return LocalChunkStore(tmp_path / "server" / "chunks")


@pytest.fixture
def http(tmp_path: Path, store: LocalChunkStore) -> TestClient:
    db = MetadataDB(tmp_path / "server" / "meta.db")
    return TestClient(create_app(store, db))


GCS_EMULATOR = os.environ.get("STORAGE_EMULATOR_HOST", "http://localhost:4443")


@pytest.fixture
def gcs_bucket(monkeypatch: pytest.MonkeyPatch) -> Iterator[storage.Bucket]:
    """A fresh, empty bucket in the GCS emulator, deleted after the test."""
    try:
        httpx.get(f"{GCS_EMULATOR}/storage/v1/b", timeout=1)
    except httpx.TransportError:
        pytest.skip(f"GCS emulator not running at {GCS_EMULATOR}")
    # Makes google-cloud-storage talk to the emulator, never to real GCS.
    monkeypatch.setenv("STORAGE_EMULATOR_HOST", GCS_EMULATOR)
    bucket = storage.Client().create_bucket(f"test-{uuid.uuid4().hex[:16]}")
    yield bucket
    bucket.delete(force=True)


@pytest.fixture(scope="session")
def fake_signing_credentials() -> service_account.Credentials:
    """A throwaway service-account identity, only used to sign URLs for the emulator.

    The key is generated fresh for each test run and never leaves this process.
    The emulator doesn't check signatures; real GCS would reject these URLs.
    """
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    ).decode()
    return service_account.Credentials.from_service_account_info({
        "type": "service_account",
        "client_email": "test-signer@example.iam.gserviceaccount.com",
        "private_key": pem,
        "token_uri": "https://oauth2.googleapis.com/token",
        "project_id": "test",
    })
