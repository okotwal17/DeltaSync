"""Manifest: the description of one version of a file.

A manifest is the file's total size plus its ordered list of chunks (the same
Chunk(offset, length, sha256) the chunker produces). Restoring the file means
fetching each chunk by hash, in order, and concatenating them.

JSON format:
    {"size": 10, "chunks": [{"offset": 0, "length": 4, "sha256": "61be..."}, ...]}
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from deltasync.chunking import Chunk
from deltasync.hashes import is_sha256_hex


@dataclass(frozen=True)
class Manifest:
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
        return {"size": self.size, "chunks": [c._asdict() for c in self.chunks]}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Manifest:
        chunks = tuple(Chunk(c["offset"], c["length"], c["sha256"]) for c in data["chunks"])
        return cls(size=data["size"], chunks=chunks)

    def to_json(self) -> str:
        return json.dumps(self.to_dict())

    @classmethod
    def from_json(cls, text: str) -> Manifest:
        return cls.from_dict(json.loads(text))
