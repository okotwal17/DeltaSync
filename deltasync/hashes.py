"""SHA-256 helpers shared by the chunkers, the store, and the manifest."""

import hashlib
import re

_SHA256_HEX = re.compile(r"[0-9a-f]{64}")


def sha256_hex(data: bytes) -> str:
    """The chunk's identity: hex SHA-256 of its bytes."""
    return hashlib.sha256(data).hexdigest()


def is_sha256_hex(value: str) -> bool:
    """True if value looks like a SHA-256 hex digest (64 lowercase hex chars)."""
    return _SHA256_HEX.fullmatch(value) is not None
