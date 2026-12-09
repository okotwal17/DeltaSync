"""The C++ chunker must produce exactly the same chunks as the Python GearChunker."""

import hashlib
import random
import subprocess
from pathlib import Path

import pytest

from deltasync.chunking import DEFAULT_CPP_BINARY, CppChunker, GearChunker

REPO_ROOT = Path(__file__).resolve().parent.parent
MIN, AVG, MAX = 1024, 4096, 16384  # small sizes so the Python side stays fast


@pytest.fixture(scope="session", autouse=True)
def build_cpp_chunker() -> None:
    """Build the binary once per test run (make only rebuilds if chunker.cpp changed)."""
    result = subprocess.run(["make", "-C", str(REPO_ROOT / "cpp")], capture_output=True, text=True)
    if result.returncode != 0 or not DEFAULT_CPP_BINARY.exists():
        pytest.skip(f"could not build C++ chunker:\n{result.stdout}{result.stderr}")


def random_bytes(n: int, seed: int) -> bytes:
    return random.Random(seed).randbytes(n)


def write(tmp_path: Path, data: bytes) -> Path:
    p = tmp_path / "input.bin"
    p.write_bytes(data)
    return p


CASES = {
    "empty": b"",
    "one_byte": b"x",
    "below_min": random_bytes(MIN - 1, seed=1),
    "exactly_min": random_bytes(MIN, seed=2),
    "min_plus_one": random_bytes(MIN + 1, seed=3),
    "exactly_max": random_bytes(MAX, seed=4),
    "all_zeros": b"\x00" * (5 * MAX + 7),  # forces max-size cuts
    "all_ff": b"\xff" * (3 * MAX),
    "text_like": b"the quick brown fox jumps over the lazy dog\n" * 5000,
    **{f"random_seed_{s}": random_bytes(300_000 + s * 7919, seed=s) for s in range(10, 20)},
}


@pytest.mark.parametrize("name", CASES)
def test_cpp_matches_python(tmp_path: Path, name: str) -> None:
    path = write(tmp_path, CASES[name])
    expected = GearChunker(MIN, AVG, MAX).chunk_file(path)
    assert CppChunker(MIN, AVG, MAX).chunk_file(path) == expected


def test_cpp_matches_python_with_default_sizes(tmp_path: Path) -> None:
    path = write(tmp_path, random_bytes(6_000_000, seed=99))
    expected = GearChunker().chunk_file(path)
    assert len(expected) > 2
    assert CppChunker().chunk_file(path) == expected


def test_cpp_matches_python_with_closest_allowed_sizes(tmp_path: Path) -> None:
    # avg = min + 2 gives the largest threshold that fits in a uint64 (2**63).
    path = write(tmp_path, random_bytes(5000, seed=5))
    assert CppChunker(10, 12, 50).chunk_file(path) == GearChunker(10, 12, 50).chunk_file(path)


def test_cpp_hashes_are_real_sha256(tmp_path: Path) -> None:
    # Integrity: check every chunk hash against Python's hashlib directly.
    data = random_bytes(500_000, seed=7)
    path = write(tmp_path, data)
    chunks = CppChunker(MIN, AVG, MAX).chunk_file(path)
    assert sum(c.length for c in chunks) == len(data)
    for c in chunks:
        assert c.sha256 == hashlib.sha256(data[c.offset : c.offset + c.length]).hexdigest()


def test_missing_input_file_raises(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match="cannot open"):
        CppChunker(MIN, AVG, MAX).chunk_file(tmp_path / "nope.bin")


def test_missing_binary_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="make -C cpp"):
        CppChunker(binary=tmp_path / "not_built")


def test_rejects_bad_sizes() -> None:
    with pytest.raises(ValueError):
        CppChunker(10, 10, 20)


def test_binary_rejects_bad_arguments(tmp_path: Path) -> None:
    path = write(tmp_path, b"abc")
    for args in (
        ["x"],
        [str(path), "10", "10", "20"],
        [str(path), "10", "11", "20"],
        [str(path), "-1", "10", "20"],
        [str(path), "a", "10", "20"],
    ):
        r = subprocess.run([str(DEFAULT_CPP_BINARY), *args], capture_output=True)
        assert r.returncode == 2, args
