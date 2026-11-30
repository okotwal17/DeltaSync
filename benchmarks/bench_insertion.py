"""Benchmark: insert a few bytes near the start of a file, then re-sync. Across file sizes.

Measures bytes re-uploaded with fixed-size chunking vs content-defined
chunking, from real syncs against a real server. With CDC, the bytes
re-uploaded per insertion should stay about one chunk regardless of file size;
with fixed chunks, everything after the insertion is re-uploaded.

    python benchmarks/bench_insertion.py
"""

from __future__ import annotations

import argparse
import statistics

from common import MB, SIZES_MB, chunkers_for, random_file, running_server, scratch_dir, write_results

from deltasync.chunking import Chunker
from deltasync.client import SyncClient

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
            del data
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
    ap.add_argument("--sizes-mb", type=int, nargs="+", default=SIZES_MB)
    args = ap.parse_args()

    by_size = {}
    for size_mb in args.sizes_mb:
        size = size_mb * MB
        rows = {}
        for name, (chunker, params) in chunkers_for(size).items():
            runs = [run_one(chunker, size, seed) for seed in SEEDS]
            uploaded = [r["bytes_uploaded"] for r in runs]
            pcts = [r["percent_reuploaded"] for r in runs]
            rows[name] = {
                "chunker_params": params,
                "mean_bytes_uploaded": statistics.mean(uploaded),
                "min_bytes_uploaded": min(uploaded),
                "max_bytes_uploaded": max(uploaded),
                "mean_chunks_uploaded": statistics.mean(r["chunks_uploaded"] for r in runs),
                "percent_reuploaded_mean": statistics.mean(pcts),
                "percent_reuploaded_min": min(pcts),
                "percent_reuploaded_max": max(pcts),
                "runs": runs,
            }
            print(f"[{size_mb} MB] {name}: mean {rows[name]['mean_bytes_uploaded']:.0f} B "
                  f"({rows[name]['percent_reuploaded_mean']:.3f}%)")
        by_size[str(size_mb)] = rows

    write_results(
        "insertion",
        {
            "conditions": {
                "file_sizes_mb": args.sizes_mb,
                "file_content": "random bytes (benchmarks/common.py random_bytes, 16 MB blocks of random.Random(seed).randbytes)",
                "edit": f"insert {len(INSERT)} bytes at offset {INSERT_AT}",
                "measurement": "bytes uploaded by the second sync (and as % of the edited file's size)",
                "seeds": SEEDS,
                "cdc_python_limit": "cdc_python only run up to 100 MB",
            },
            "by_size_mb": by_size,
        },
    )


if __name__ == "__main__":
    main()
