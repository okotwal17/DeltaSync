"""Chunkers: split a file into chunks, each identified by its SHA-256 hash.

Every chunker shares one interface: given a file path, return an ordered list
of Chunk(offset, length, sha256). The chunks are contiguous and together cover
the whole file, so concatenating them in order reproduces the file exactly.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path
from typing import NamedTuple

from filesync.hashes import sha256_hex

DEFAULT_CHUNK_SIZE = 1024 * 1024  # 1 MiB


class Chunk(NamedTuple):
    offset: int  # byte position in the file where this chunk starts
    length: int  # number of bytes in the chunk
    sha256: str  # hex SHA-256 of the chunk's bytes: its identity


class Chunker(ABC):
    """Base class for all chunkers. Subclasses must implement chunk_file.

    Python refuses to instantiate a subclass that is missing an abstract
    method, so an incomplete chunker fails immediately, not mid-sync.
    """

    @abstractmethod
    def chunk_file(self, path: str | Path) -> list[Chunk]:
        """Return the file's chunks in order, covering every byte exactly once."""


class FixedSizeChunker(Chunker):
    """Cuts the file every `chunk_size` bytes. The last chunk may be shorter."""

    def __init__(self, chunk_size: int = DEFAULT_CHUNK_SIZE) -> None:
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        self.chunk_size = chunk_size

    def chunk_file(self, path: str | Path) -> list[Chunk]:
        chunks: list[Chunk] = []
        offset = 0
        with open(path, "rb") as f:
            # Read one chunk at a time so memory use stays at one chunk,
            # no matter how large the file is.
            while data := f.read(self.chunk_size):
                chunks.append(Chunk(offset, len(data), sha256_hex(data)))
                offset += len(data)
        return chunks
