"""Benchmark: sync a folder where nothing changed since the last sync.

The client has no local cache of previous results, so it still re-reads and
re-hashes every file; the server then reports nothing missing and every
commit is a no-op. This measures that cost.

    python benchmarks/bench_no_change.py [--files 100] [--file-mb 1] [--reps 3]
"""

from __future__ import annotations

import argparse
import statistics
import time

from common import MB, random_file, running_server, scratch_dir, write_results

from filesync.chunking import Chunker, FixedSizeChunker, GearChunker
from filesync.client import SyncClient


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--files", type=int, default=100)
    ap.add_argument("--file-mb", type=int, default=1)
    ap.add_argument("--reps", type=int, default=3)
    args = ap.parse_args()
    file_size = args.file_mb * MB

    fixed, cdc = FixedSizeChunker(), GearChunker()
    chunkers: dict[str, tuple[Chunker, dict]] = {
        "fixed": (fixed, {"chunk_size": fixed.chunk_size}),
        "cdc": (cdc, {"min_size": cdc.min_size, "avg_size": cdc.avg_size, "max_size": cdc.max_size}),
    }
    results = {}
    for name, (chunker, params) in chunkers.items():
        with scratch_dir() as tmp:
            folder = tmp / "folder"
            folder.mkdir()
            for i in range(args.files):
                random_file(folder / f"file_{i:04d}.bin", file_size, seed=i)
            with running_server(tmp / "server") as http:
                client = SyncClient(http, chunker)
                start = time.perf_counter()
                client.sync_folder(folder)
                initial = time.perf_counter() - start

                times, uploaded = [], []
                for _ in range(args.reps):
                    start = time.perf_counter()
                    reports = client.sync_folder(folder)
                    times.append(time.perf_counter() - start)
                    uploaded.append(sum(r.bytes_uploaded for r in reports))
                    assert not any(r.created for r in reports)
        results[name] = {
            "chunker_params": params,
            "initial_sync_seconds": initial,
            "no_change_sync_seconds": times,
            "median_no_change_sync_seconds": statistics.median(times),
            "bytes_uploaded_per_no_change_sync": uploaded,
        }
        print(f"[{name}] no-change sync median {statistics.median(times):.3f}s")

    write_results(
        "no_change",
        {
            "conditions": {
                "folder": f"{args.files} files x {file_size} bytes of random data",
                "network": "server on localhost (127.0.0.1), real HTTP via uvicorn",
                "client_cache": "none: every file is re-read and re-hashed on each sync",
                "reps": args.reps,
            },
            "results": results,
        },
    )


if __name__ == "__main__":
    main()
