"""Benchmark: first-sync (upload) and restore (download) throughput across file sizes.

First sync uploads every chunk to an empty server. Restore downloads every
chunk, verifies its SHA-256 and length, and writes the file. Both on localhost.

    python benchmarks/bench_restore.py [--reps 3]
"""

from __future__ import annotations

import argparse
import statistics
import time

from common import MB, SIZES_MB, random_file, running_server, scratch_dir, standard_chunkers, write_results

from deltasync.client import SyncClient

CHUNKERS = ["fixed", "cdc_cpp"]  # restore doesn't depend on the chunker's speed; cdc_python adds nothing


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sizes-mb", type=int, nargs="+", default=SIZES_MB)
    ap.add_argument("--reps", type=int, default=3)
    args = ap.parse_args()

    chunkers = standard_chunkers()
    by_size = {}
    for size_mb in args.sizes_mb:
        rows = {}
        for name in CHUNKERS:
            chunker, params = chunkers[name]
            sync_times, restore_times = [], []
            for rep in range(args.reps):
                with scratch_dir() as tmp:
                    src = tmp / "src.bin"
                    random_file(src, size_mb * MB, seed=rep)
                    with running_server(tmp / "server") as http:
                        client = SyncClient(http, chunker)
                        sync_times.append(client.sync_file(src, "src.bin").seconds)
                        dest = tmp / "restored.bin"
                        start = time.perf_counter()
                        client.restore("src.bin", dest)
                        restore_times.append(time.perf_counter() - start)
                    assert dest.read_bytes() == src.read_bytes()
            rows[name] = {
                "chunker_params": params,
                "first_sync_seconds": sync_times,
                "restore_seconds": restore_times,
                "first_sync_mb_per_s": size_mb / statistics.median(sync_times),
                "restore_mb_per_s": size_mb / statistics.median(restore_times),
            }
            print(f"[{size_mb} MB] {name}: sync {rows[name]['first_sync_mb_per_s']:.0f} MB/s, "
                  f"restore {rows[name]['restore_mb_per_s']:.0f} MB/s")
        by_size[str(size_mb)] = rows

    write_results(
        "restore",
        {
            "conditions": {
                "file_sizes_mb": args.sizes_mb,
                "file_content": "random bytes, seed = rep number",
                "first_sync": "SyncClient.sync_file to an empty server (chunk + upload every chunk + commit)",
                "restore": "SyncClient.restore (download + verify every chunk + write file), "
                "restored bytes checked equal to the source",
                "network": "server on localhost (127.0.0.1), real HTTP via uvicorn; no bandwidth limit",
                "mb_per_s": "file size / median seconds",
                "reps": args.reps,
            },
            "by_size_mb": by_size,
        },
    )


if __name__ == "__main__":
    main()
