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

sys.path.insert(0, str(REPO_ROOT))  # so `import filesync` works when run as a script

MB = 1_000_000  # all "MB" in results are decimal megabytes


def standard_chunkers() -> dict[str, tuple[Any, dict[str, int]]]:
    """The chunkers every benchmark compares: name -> (chunker, its parameters)."""
    from filesync.chunking import CppChunker, FixedSizeChunker, GearChunker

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


def random_file(path: Path, size: int, seed: int) -> bytes:
    data = random.Random(seed).randbytes(size)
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


@contextlib.contextmanager
def running_server(data_dir: Path) -> Iterator[httpx.Client]:
    """Start a real uvicorn server in a subprocess; yield an HTTP client for it."""
    port = _free_port()
    proc = subprocess.Popen(
        [sys.executable, "-m", "filesync.cli", "serve", "--data-dir", str(data_dir),
         "--port", str(port), "--log-level", "warning"],
        cwd=REPO_ROOT,
    )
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
        with httpx.Client(base_url=base, timeout=120) as http:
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
