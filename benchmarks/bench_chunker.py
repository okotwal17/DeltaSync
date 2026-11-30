"""Benchmark: chunker throughput (MB/s), including SHA-256 of every chunk.

Measures the pure-Python chunkers. The C++ chunker will be added here later
so the speedup can be computed from the same run.

    python benchmarks/bench_chunker.py [--size-mb 100] [--reps 3]
"""

from __future__ import annotations

import argparse
import statistics
import time

from common import MB, random_file, scratch_dir, write_results

from filesync.chunking import Chunker, FixedSizeChunker, GearChunker


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--size-mb", type=int, default=100)
    ap.add_argument("--reps", type=int, default=3)
    args = ap.parse_args()
    size = args.size_mb * MB

    fixed, cdc = FixedSizeChunker(), GearChunker()
    chunkers: dict[str, tuple[Chunker, dict]] = {
        "fixed_python": (fixed, {"chunk_size": fixed.chunk_size}),
        "cdc_python": (cdc, {"min_size": cdc.min_size, "avg_size": cdc.avg_size, "max_size": cdc.max_size}),
    }

    results = {}
    with scratch_dir() as tmp:
        path = tmp / "big.bin"
        random_file(path, size, seed=0)
        for name, (chunker, params) in chunkers.items():
            chunker.chunk_file(path)  # warm-up: file is in the OS page cache for every timed run
            times, n_chunks = [], 0
            for rep in range(args.reps):
                start = time.perf_counter()
                chunks = chunker.chunk_file(path)
                times.append(time.perf_counter() - start)
                n_chunks = len(chunks)
            results[name] = {
                "chunker_params": params,
                "seconds": times,
                "median_seconds": statistics.median(times),
                "median_mb_per_s": size / MB / statistics.median(times),
                "chunks": n_chunks,
                "mean_chunk_bytes": size / n_chunks,
            }
            print(f"[{name}] {results[name]['median_mb_per_s']:.1f} MB/s, {n_chunks} chunks")

    write_results(
        "chunker",
        {
            "conditions": {
                "file_size_bytes": size,
                "file_content": "random bytes, seed 0",
                "measurement": "wall clock of chunk_file() (finding cut points + SHA-256 of each chunk), "
                "file in OS page cache (one warm-up run first)",
                "reps": args.reps,
            },
            "results": results,
        },
    )


if __name__ == "__main__":
    main()
