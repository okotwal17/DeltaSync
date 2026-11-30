"""Benchmark: sync a large file, make a small in-place edit, sync again.

Compares the second (incremental) sync against a full re-upload of the edited
file to an empty server, using the same client code. Run for both chunkers.

    python benchmarks/bench_edit_sync.py [--size-mb 100] [--reps 3]
"""

from __future__ import annotations

import argparse
import statistics

from common import MB, random_file, running_server, scratch_dir, write_results

from filesync.chunking import Chunker, FixedSizeChunker, GearChunker
from filesync.client import SyncClient, SyncReport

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
            initial = client.sync_file(path, "big.bin")

            # Small in-place edit: overwrite EDIT_BYTES in the middle of the file.
            mid = size // 2
            data[mid : mid + EDIT_BYTES] = bytes(b ^ 0xFF for b in data[mid : mid + EDIT_BYTES])
            path.write_bytes(data)
            incremental = client.sync_file(path, "big.bin")

        # Baseline: the same edited file uploaded in full to an empty server.
        with running_server(tmp / "server_full") as http:
            full = SyncClient(http, chunker).sync_file(path, "big.bin")

    return {
        "seed": seed,
        "initial_sync": report_dict(initial),
        "incremental_sync": report_dict(incremental),
        "full_reupload": report_dict(full),
    }


def summarize(runs: list[dict], size: int) -> dict:
    inc = statistics.median(r["incremental_sync"]["seconds"] for r in runs)
    full = statistics.median(r["full_reupload"]["seconds"] for r in runs)
    inc_bytes = statistics.median(r["incremental_sync"]["bytes_uploaded"] for r in runs)
    full_bytes = statistics.median(r["full_reupload"]["bytes_uploaded"] for r in runs)
    return {
        "median_incremental_seconds": inc,
        "median_full_reupload_seconds": full,
        "time_speedup": full / inc,
        "median_incremental_bytes": inc_bytes,
        "median_full_reupload_bytes": full_bytes,
        "bytes_reduction": full_bytes / inc_bytes if inc_bytes else None,
        "incremental_percent_of_file": 100 * inc_bytes / size,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--size-mb", type=int, default=100)
    ap.add_argument("--reps", type=int, default=3)
    args = ap.parse_args()
    size = args.size_mb * MB

    chunkers: dict[str, tuple[Chunker, dict]] = {
        "fixed": (FixedSizeChunker(), {"chunk_size": FixedSizeChunker().chunk_size}),
        "cdc": (GearChunker(), {"min_size": GearChunker().min_size, "avg_size": GearChunker().avg_size,
                                "max_size": GearChunker().max_size}),
    }
    results = {}
    for name, (chunker, params) in chunkers.items():
        runs = []
        for rep in range(args.reps):
            print(f"[{name}] rep {rep + 1}/{args.reps}")
            runs.append(run_one(chunker, size, seed=rep))
        results[name] = {"chunker_params": params, "summary": summarize(runs, size), "runs": runs}
        print(f"[{name}] {results[name]['summary']}")

    write_results(
        "edit_sync",
        {
            "conditions": {
                "file_size_bytes": size,
                "file_content": "random bytes (random.Random(seed).randbytes)",
                "edit": f"overwrite {EDIT_BYTES} bytes in place at the middle of the file",
                "baseline": "full re-upload of the edited file to an empty server, same client code",
                "network": "server on localhost (127.0.0.1), real HTTP via uvicorn; no bandwidth limit",
                "timing": "wall clock of SyncClient.sync_file: chunking + hashing + HTTP + commit",
                "reps": args.reps,
            },
            "results": results,
        },
    )


if __name__ == "__main__":
    main()
