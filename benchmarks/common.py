"""Shared benchmark helpers: machine info, a real server subprocess, results output."""

from __future__ import annotations

import contextlib
import json
import os
import platform
import random
import socket
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

REPO_ROOT = Path(__file__).resolve().parent.parent
RESULTS_DIR = REPO_ROOT / "benchmarks" / "results"
DATA_DIR = REPO_ROOT / "benchmarks" / "data"  # gitignored scratch space

sys.path.insert(0, str(REPO_ROOT))  # so `import deltasync` works when run as a script

MB = 1_000_000  # all "MB" in results are decimal megabytes

# File sizes every size-sweep benchmark runs at, so we can see whether a rate
# (MB/s, bytes per edit) stays constant as the file grows.
SIZES_MB = [1, 10, 100, 1000]
# The pure-Python CDC chunker runs at ~21 MB/s, so 1000 MB would take ~50 s
# per pass. It finds exactly the same chunks as the C++ one (see tests), so
# above this size only its speed is unmeasured, not its chunking behavior.
CDC_PYTHON_MAX_MB = 100


def chunkers_for(size_bytes: int) -> dict[str, tuple[Any, dict[str, int]]]:
    """standard_chunkers(), minus the pure-Python CDC chunker for large files."""
    chunkers = standard_chunkers()
    if size_bytes > CDC_PYTHON_MAX_MB * MB:
        del chunkers["cdc_python"]
    return chunkers


def standard_chunkers() -> dict[str, tuple[Any, dict[str, int]]]:
    """The chunkers every benchmark compares: name -> (chunker, its parameters)."""
    from deltasync.chunking import CppChunker, FixedSizeChunker, GearChunker

    fixed, cdc, cpp = FixedSizeChunker(), GearChunker(), CppChunker()
    return {
        "fixed": (fixed, {"chunk_size": fixed.chunk_size}),
        "cdc_python": (cdc, {"min_size": cdc.min_size, "avg_size": cdc.avg_size, "max_size": cdc.max_size}),
        "cdc_cpp": (cpp, {"min_size": cpp.min_size, "avg_size": cpp.avg_size, "max_size": cpp.max_size}),
    }


def _sysctl(name: str) -> str | None:
    try:
        return subprocess.run(["sysctl", "-n", name], capture_output=True, text=True, check=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def machine_info() -> dict[str, Any]:
    mem = _sysctl("hw.memsize")
    return {
        "platform": platform.platform(),
        "machine": platform.machine(),
        "cpu": _sysctl("machdep.cpu.brand_string") or platform.processor(),
        "cpu_count": os.cpu_count(),
        "memory_gb": round(int(mem) / 1e9, 1) if mem else None,
        "python": platform.python_version(),
    }


def random_bytes(size: int, seed: int) -> bytes:
    """Deterministic random bytes, generated in 16 MB blocks.

    (random.randbytes can't produce ~270 MB or more in a single call.)
    """
    rng = random.Random(seed)
    block = 16 * MB
    return b"".join(rng.randbytes(min(block, size - i)) for i in range(0, size, block))


def random_file(path: Path, size: int, seed: int) -> bytes:
    data = random_bytes(size, seed)
    path.write_bytes(data)
    return data


@contextlib.contextmanager
def scratch_dir() -> Iterator[Path]:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=DATA_DIR) as d:
        yield Path(d)


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def stored_bytes(data_dir: Path) -> int:
    """Total size of all chunk files a server has stored under data_dir."""
    return sum(p.stat().st_size for p in (data_dir / "chunks").rglob("*") if p.is_file())


class ThrottledTransport(httpx.BaseTransport):
    """Simulates a slower network on top of a real localhost connection.

    After each real request completes, sleeps for one round trip plus the time
    the request and response bodies would take at `mbit_per_s`. This models
    bandwidth and latency only (no congestion, packet loss, or TCP slow start),
    so results are labeled "simulated network" everywhere.
    """

    def __init__(self, mbit_per_s: float, rtt_ms: float) -> None:
        self.inner = httpx.HTTPTransport()
        self.bytes_per_s = mbit_per_s * 1_000_000 / 8
        self.rtt_s = rtt_ms / 1000

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        response = self.inner.handle_request(request)
        response.read()
        transferred = len(request.content) + len(response.content)
        time.sleep(self.rtt_s + transferred / self.bytes_per_s)
        return response

    def close(self) -> None:
        self.inner.close()


@contextlib.contextmanager
def running_server(data_dir: Path, verify_uploads: bool = True) -> Iterator[httpx.Client]:
    """Start a real uvicorn server in a subprocess; yield an HTTP client for it."""
    port = _free_port()
    cmd = [sys.executable, "-m", "deltasync.cli", "serve", "--data-dir", str(data_dir),
           "--port", str(port), "--log-level", "warning"]
    if not verify_uploads:
        cmd.append("--unsafe-skip-verify")
    proc = subprocess.Popen(cmd, cwd=REPO_ROOT)
    base = f"http://127.0.0.1:{port}"
    try:
        for _ in range(100):
            try:
                httpx.get(f"{base}/docs", timeout=1)
                break
            except httpx.TransportError:
                time.sleep(0.1)
        else:
            raise RuntimeError("server did not start")
        with httpx.Client(base_url=base, timeout=600) as http:
            yield http
    finally:
        proc.terminate()
        proc.wait()


def write_results(name: str, payload: dict[str, Any]) -> Path:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out = RESULTS_DIR / f"{name}.json"
    payload = {
        "benchmark": name,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "machine": machine_info(),
        **payload,
    }
    out.write_text(json.dumps(payload, indent=2) + "\n")
    print(f"wrote {out.relative_to(REPO_ROOT)}")
    return out
