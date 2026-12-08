"""Benchmark: sync a file, make a small in-place edit, sync again. Across file sizes.

Compares the second (incremental) sync against a full re-upload of the edited
file to an empty server, using the same client code. The number expected to
stay constant across sizes is the bytes uploaded per edit (about one chunk).

    python benchmarks/bench_edit_sync.py [--reps 3]
"""

from __future__ import annotations

import argparse
import statistics

from common import MB, SIZES_MB, chunkers_for, random_file, running_server, scratch_dir, write_results

from deltasync.chunking import Chunker
from deltasync.client import SyncClient
from deltasync.models import SyncReport

EDIT_BYTES = 16


def report_dict(r: SyncReport) -> dict:
    return {
        "seconds": r.seconds,
        "bytes_uploaded": r.bytes_uploaded,
        "chunks_uploaded": r.chunks_uploaded,
        "chunks_total": r.chunks_total,
    }


def run_one(chunker: Chunker, size: int, seed: int) -> dict:
    with scratch_dir() as tmp:
        path = tmp / "big.bin"
        data = bytearray(random_file(path, size, seed))

        with running_server(tmp / "server") as http:
            client = SyncClient(http, chunker)
            client.sync_file(path, "big.bin")

            # Small in-place edit: flip EDIT_BYTES bytes in the middle of the file.
            mid = size // 2
            data[mid : mid + EDIT_BYTES] = bytes(b ^ 0xFF for b in data[mid : mid + EDIT_BYTES])
            path.write_bytes(data)
            incremental = client.sync_file(path, "big.bin")
        del data

        # Baseline: the same edited file uploaded in full to an empty server.
        with running_server(tmp / "server_full") as http:
            full = SyncClient(http, chunker).sync_file(path, "big.bin")

    return {"seed": seed, "incremental_sync": report_dict(incremental), "full_reupload": report_dict(full)}


def summarize(runs: list[dict], size: int) -> dict:
    inc = statistics.median(r["incremental_sync"]["seconds"] for r in runs)
    full = statistics.median(r["full_reupload"]["seconds"] for r in runs)
    inc_bytes = statistics.median(r["incremental_sync"]["bytes_uploaded"] for r in runs)
    return {
        "median_incremental_seconds": inc,
        "median_full_reupload_seconds": full,
        "time_speedup": full / inc,
        "median_bytes_uploaded_per_edit": inc_bytes,
        "bytes_reduction": size / inc_bytes,
        "incremental_percent_of_file": 100 * inc_bytes / size,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sizes-mb", type=int, nargs="+", default=SIZES_MB)
    ap.add_argument("--reps", type=int, default=3)
    args = ap.parse_args()

    by_size = {}
    for size_mb in args.sizes_mb:
        size = size_mb * MB
        rows = {}
        for name, (chunker, params) in chunkers_for(size).items():
            runs = [run_one(chunker, size, seed=rep) for rep in range(args.reps)]
            rows[name] = {"chunker_params": params, "summary": summarize(runs, size), "runs": runs}
            s = rows[name]["summary"]
            print(f"[{size_mb} MB] {name}: {s['median_bytes_uploaded_per_edit']:.0f} B/edit, "
                  f"{s['time_speedup']:.2f}x time")
        by_size[str(size_mb)] = rows

    write_results(
        "edit_sync",
        {
            "conditions": {
                "file_sizes_mb": args.sizes_mb,
                "file_content": "random bytes (benchmarks/common.py random_bytes), seed = rep number",
                "edit": f"flip {EDIT_BYTES} bytes in place at the middle of the file",
                "baseline": "full re-upload of the edited file to an empty server, same client code",
                "network": "server on localhost (127.0.0.1), real HTTP via uvicorn; no bandwidth limit",
                "timing": "wall clock of SyncClient.sync_file: chunking + hashing + HTTP + commit",
                "cdc_python_limit": "cdc_python only run up to 100 MB",
                "reps": args.reps,
            },
            "by_size_mb": by_size,
        },
    )


if __name__ == "__main__":
    main()
