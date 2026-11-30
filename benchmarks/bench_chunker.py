"""Benchmark: chunker throughput (MB/s), including SHA-256 of every chunk.

Compares fixed-size, pure-Python CDC, and C++ CDC on the same file in the
same run, and checks that the C++ chunker returns exactly the same chunks as
the Python one. Build the C++ chunker first: make -C cpp

    python benchmarks/bench_chunker.py [--size-mb 100] [--reps 3]
"""

from __future__ import annotations

import argparse
import statistics
import time

from common import MB, random_file, scratch_dir, standard_chunkers, write_results

STARTUP_REPS = 20


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--size-mb", type=int, default=100)
    ap.add_argument("--reps", type=int, default=3)
    args = ap.parse_args()
    size = args.size_mb * MB

    chunkers = standard_chunkers()
    results = {}
    outputs = {}
    with scratch_dir() as tmp:
        path = tmp / "big.bin"
        random_file(path, size, seed=0)
        for name, (chunker, params) in chunkers.items():
            chunker.chunk_file(path)  # warm-up: file is in the OS page cache for every timed run
            times = []
            for _ in range(args.reps):
                start = time.perf_counter()
                outputs[name] = chunker.chunk_file(path)
                times.append(time.perf_counter() - start)
            results[name] = {
                "chunker_params": params,
                "seconds": times,
                "median_seconds": statistics.median(times),
                "median_mb_per_s": size / MB / statistics.median(times),
                "chunks": len(outputs[name]),
                "mean_chunk_bytes": size / len(outputs[name]),
            }
            print(f"[{name}] {results[name]['median_mb_per_s']:.1f} MB/s, {len(outputs[name])} chunks")

        # Fixed per-call cost of the C++ chunker (starting a process), measured on a 1-byte file.
        tiny = tmp / "tiny.bin"
        tiny.write_bytes(b"x")
        cpp = chunkers["cdc_cpp"][0]
        startup = []
        for _ in range(STARTUP_REPS):
            start = time.perf_counter()
            cpp.chunk_file(tiny)
            startup.append(time.perf_counter() - start)

    identical = outputs["cdc_cpp"] == outputs["cdc_python"]
    speedup = results["cdc_python"]["median_seconds"] / results["cdc_cpp"]["median_seconds"]
    print(f"C++ vs Python CDC: {speedup:.1f}x, identical chunks: {identical}")

    write_results(
        "chunker",
        {
            "conditions": {
                "file_size_bytes": size,
                "file_content": "random bytes, seed 0",
                "measurement": "wall clock of chunk_file() (finding cut points + SHA-256 of each chunk), "
                "file in OS page cache (one warm-up run first). cdc_cpp includes starting the "
                "subprocess and parsing its output in Python.",
                "cpp_build": "make -C cpp (-O2, Apple clang, OpenSSL libcrypto for SHA-256)",
                "reps": args.reps,
            },
            "results": results,
            "cdc_cpp_vs_cdc_python": {
                "speedup": speedup,
                "identical_chunks": identical,
            },
            "cdc_cpp_startup": {
                "description": f"chunk_file() on a 1-byte file, {STARTUP_REPS} runs",
                "median_seconds": statistics.median(startup),
            },
        },
    )


if __name__ == "__main__":
    main()
