"""Chunkers: split a file into chunks, each identified by its SHA-256 hash.

Every chunker shares one interface: given a file path, return an ordered list
of Chunk(offset, length, sha256). The chunks are contiguous and together cover
the whole file, so concatenating them in order reproduces the file exactly.
"""

from __future__ import annotations

import hashlib
import mmap
import os
import subprocess
from abc import ABC, abstractmethod
from pathlib import Path
from typing import NamedTuple

from deltasync.hashes import sha256_hex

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


# ---------------------------------------------------------------------------
# Content-defined chunking (CDC) with a Gear rolling hash
# ---------------------------------------------------------------------------
#
# Fixed-size chunking cuts at byte 0, N, 2N, ... so inserting one byte shifts
# every later chunk and changes every later hash. CDC instead cuts where the
# *content* looks a certain way, so after an insertion the cut points move
# with the data and most chunks come out identical.
#
# Two different hashes with two different jobs:
#   - Gear rolling hash: cheap, updated once per byte, only used to decide
#     WHERE to cut. Collisions don't matter here.
#   - SHA-256: expensive, computed once per finished chunk, used as the chunk's
#     IDENTITY. Collisions must be practically impossible here.

MASK64 = (1 << 64) - 1


def _make_gear_table() -> tuple[int, ...]:
    """256 pseudo-random 64-bit values, one per possible byte value.

    Derived from SHA-256 instead of random.seed(...) so any implementation
    (e.g. the later C++ chunker) can rebuild the exact same table and find
    the exact same cut points.
    """
    return tuple(
        int.from_bytes(hashlib.sha256(bytes([i])).digest()[:8], "big") for i in range(256)
    )


GEAR_TABLE = _make_gear_table()


class GearChunker(Chunker):
    """Content-defined chunker.

    For each chunk:
      1. Skip the first min_size bytes (no cut allowed there, so no tiny chunks).
      2. Feed each following byte into the rolling hash:
             h = ((h << 1) + GEAR_TABLE[byte]) mod 2**64
         Shifting left by one each step means a byte's influence drops out of
         the 64-bit hash after 64 more bytes, so h depends only on the most
         recent ~64 bytes: a sliding window over the content.
      3. Cut right after the byte where h < threshold. h behaves like a random
         64-bit number, so each byte has probability threshold / 2**64
         = 1 / (avg_size - min_size) of being a cut point. That makes the
         average chunk about min_size + (avg_size - min_size) = avg_size.
      4. If no cut is found by max_size bytes, cut there anyway.
    """

    def __init__(
        self,
        min_size: int = 256 * 1024,
        avg_size: int = 1024 * 1024,
        max_size: int = 4 * 1024 * 1024,
    ) -> None:
        if not 0 < min_size < avg_size <= max_size:
            raise ValueError("need 0 < min_size < avg_size <= max_size")
        self.min_size = min_size
        self.avg_size = avg_size
        self.max_size = max_size
        self.threshold = (1 << 64) // (avg_size - min_size)

    def find_cut(self, data: bytes | mmap.mmap, start: int, end: int) -> int:
        """Return the end position of the chunk starting at `start` (data[start:end] is available)."""
        limit = min(start + self.max_size, end)
        pos = start + self.min_size
        if pos >= limit:
            return limit
        # Local variables are faster than attribute lookups in this hot loop.
        h = 0
        gear = GEAR_TABLE
        threshold = self.threshold
        for byte in data[pos:limit]:
            h = ((h << 1) + gear[byte]) & MASK64
            pos += 1
            if h < threshold:
                return pos
        return limit

    def chunk_file(self, path: str | Path) -> list[Chunk]:
        size = os.path.getsize(path)
        if size == 0:
            return []  # mmap can't map an empty file
        chunks: list[Chunk] = []
        with open(path, "rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as data:
            # mmap lets us slice the file like a bytes object without reading
            # it all into memory; the OS pages it in as we touch it.
            start = 0
            while start < size:
                end = self.find_cut(data, start, size)
                chunks.append(Chunk(start, end - start, sha256_hex(data[start:end])))
                start = end
        return chunks


# ---------------------------------------------------------------------------
# C++ content-defined chunker (same algorithm, run as a subprocess)
# ---------------------------------------------------------------------------

DEFAULT_CPP_BINARY = Path(__file__).resolve().parent.parent / "cpp" / "build" / "deltasync_chunker"


class CppChunker(Chunker):
    """Runs cpp/chunker.cpp, which finds the same cut points as GearChunker.

    The binary prints one "offset length sha256" line per chunk; this class
    parses that into Chunk tuples. Build it with:  make -C cpp
    """

    def __init__(
        self,
        min_size: int = 256 * 1024,
        avg_size: int = 1024 * 1024,
        max_size: int = 4 * 1024 * 1024,
        binary: str | Path = DEFAULT_CPP_BINARY,
    ) -> None:
        # Reuse GearChunker's validation so both accept exactly the same sizes.
        GearChunker(min_size, avg_size, max_size)
        self.min_size = min_size
        self.avg_size = avg_size
        self.max_size = max_size
        self.binary = Path(binary)
        if not self.binary.exists():
            raise FileNotFoundError(f"C++ chunker not built: {self.binary} (run: make -C cpp)")

    def chunk_file(self, path: str | Path) -> list[Chunk]:
        result = subprocess.run(
            [str(self.binary), str(path), str(self.min_size), str(self.avg_size), str(self.max_size)],
            capture_output=True,
            text=True,
        )
        if result.returncode != 0:
            raise RuntimeError(f"C++ chunker failed ({result.returncode}): {result.stderr.strip()}")
        chunks = []
        for line in result.stdout.splitlines():
            offset, length, sha256 = line.split()
            chunks.append(Chunk(int(offset), int(length), sha256))
        return chunks
