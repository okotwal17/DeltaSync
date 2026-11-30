"""Benchmark: sync a folder where nothing changed since the last sync.

The same 100 MB total is laid out three ways (100 x 1 MB, 10 x 10 MB,
1 x 100 MB) to separate the per-byte cost (re-reading and re-hashing) from
the per-file cost (HTTP requests, and process start for the C++ chunker).
The client has no local cache, so it re-hashes every file on every sync.

    python benchmarks/bench_no_change.py [--reps 3]
"""

from __future__ import annotations

import argparse
import statistics
import time

from common import MB, random_file, running_server, scratch_dir, standard_chunkers, write_results

from deltasync.client import SyncClient

LAYOUTS = [(100, 1), (10, 10), (1, 100)]  # (number of files, MB per file)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--reps", type=int, default=3)
    args = ap.parse_args()

    by_layout = {}
    for n_files, file_mb in LAYOUTS:
        key = f"{n_files}x{file_mb}MB"
        rows = {}
        for name, (chunker, params) in standard_chunkers().items():
            with scratch_dir() as tmp:
                folder = tmp / "folder"
                folder.mkdir()
                for i in range(n_files):
                    random_file(folder / f"file_{i:04d}.bin", file_mb * MB, seed=i)
                with running_server(tmp / "server") as http:
                    client = SyncClient(http, chunker)
                    client.sync_folder(folder)
                    times = []
                    for _ in range(args.reps):
                        start = time.perf_counter()
                        reports = client.sync_folder(folder)
                        times.append(time.perf_counter() - start)
                        assert sum(r.bytes_uploaded for r in reports) == 0
                        assert not any(r.created for r in reports)
            median = statistics.median(times)
            rows[name] = {
                "chunker_params": params,
                "seconds": times,
                "median_seconds": median,
                "mb_per_s": n_files * file_mb / median,
                "ms_per_file": 1000 * median / n_files,
            }
            print(f"[{key}] {name}: {median:.3f}s ({rows[name]['mb_per_s']:.0f} MB/s)")
        by_layout[key] = rows

    write_results(
        "no_change",
        {
            "conditions": {
                "folders": "100 MB of random data as 100 x 1 MB, 10 x 10 MB, and 1 x 100 MB files",
                "network": "server on localhost (127.0.0.1), real HTTP via uvicorn",
                "client_cache": "none: every file is re-read and re-hashed on each sync",
                "uploaded": "0 bytes in every timed run (asserted)",
                "reps": args.reps,
            },
            "by_layout": by_layout,
        },
    )


if __name__ == "__main__":
    main()
