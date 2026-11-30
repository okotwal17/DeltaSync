"""Benchmark: insert a few bytes near the start of a file, then re-sync.

Measures how much of the file gets re-uploaded with fixed-size chunking vs
content-defined chunking (bytes reported by real syncs against a real server).

    python benchmarks/bench_insertion.py [--size-mb 100]
"""

from __future__ import annotations

import argparse

from common import MB, random_file, running_server, scratch_dir, write_results

from filesync.chunking import Chunker, FixedSizeChunker, GearChunker
from filesync.client import SyncClient

INSERT = b"HELLO!"  # 6 bytes
INSERT_AT = 1000  # byte offset, near the start
SEEDS = [0, 1, 2]


def run_one(chunker: Chunker, size: int, seed: int) -> dict:
    with scratch_dir() as tmp:
        path = tmp / "f.bin"
        data = random_file(path, size, seed)
        with running_server(tmp / "server") as http:
            client = SyncClient(http, chunker)
            client.sync_file(path, "f.bin")
            path.write_bytes(data[:INSERT_AT] + INSERT + data[INSERT_AT:])
            r = client.sync_file(path, "f.bin")
    return {
        "seed": seed,
        "new_file_size": r.file_size,
        "bytes_uploaded": r.bytes_uploaded,
        "chunks_uploaded": r.chunks_uploaded,
        "chunks_total": r.chunks_total,
        "percent_reuploaded": 100 * r.bytes_uploaded / r.file_size,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--size-mb", type=int, default=100)
    args = ap.parse_args()
    size = args.size_mb * MB

    fixed, cdc = FixedSizeChunker(), GearChunker()
    chunkers: dict[str, tuple[Chunker, dict]] = {
        "fixed": (fixed, {"chunk_size": fixed.chunk_size}),
        "cdc": (cdc, {"min_size": cdc.min_size, "avg_size": cdc.avg_size, "max_size": cdc.max_size}),
    }
    results = {}
    for name, (chunker, params) in chunkers.items():
        runs = [run_one(chunker, size, seed) for seed in SEEDS]
        pcts = [r["percent_reuploaded"] for r in runs]
        results[name] = {
            "chunker_params": params,
            "percent_reuploaded_min": min(pcts),
            "percent_reuploaded_max": max(pcts),
            "percent_reuploaded_mean": sum(pcts) / len(pcts),
            "runs": runs,
        }
        print(f"[{name}] re-uploaded {min(pcts):.3f}% .. {max(pcts):.3f}%")

    write_results(
        "insertion",
        {
            "conditions": {
                "file_size_bytes": size,
                "file_content": "random bytes (random.Random(seed).randbytes)",
                "edit": f"insert {len(INSERT)} bytes at offset {INSERT_AT}",
                "measurement": "bytes uploaded by the second sync / size of the edited file",
                "seeds": SEEDS,
            },
            "results": results,
        },
    )


if __name__ == "__main__":
    main()
