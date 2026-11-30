"""Benchmark: chunker throughput (MB/s) across file sizes.

Throughput includes finding cut points and SHA-256 of every chunk. Runs at
several file sizes to check that MB/s is roughly constant. Also checks that the
C++ chunker returns exactly the same chunks as the Python one, and measures
the C++ chunker's fixed per-call cost (starting a process).

    make -C cpp && python benchmarks/bench_chunker.py [--reps 3]
"""

from __future__ import annotations

import argparse
import statistics
import time

from common import MB, SIZES_MB, chunkers_for, random_file, scratch_dir, write_results

STARTUP_REPS = 20


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sizes-mb", type=int, nargs="+", default=SIZES_MB)
    ap.add_argument("--reps", type=int, default=3)
    args = ap.parse_args()

    by_size = {}
    for size_mb in args.sizes_mb:
        size = size_mb * MB
        rows, outputs = {}, {}
        with scratch_dir() as tmp:
            path = tmp / "big.bin"
            random_file(path, size, seed=0)
            for name, (chunker, params) in chunkers_for(size).items():
                chunker.chunk_file(path)  # warm-up: file is in the OS page cache for every timed run
                times = []
                for _ in range(args.reps):
                    start = time.perf_counter()
                    outputs[name] = chunker.chunk_file(path)
                    times.append(time.perf_counter() - start)
                rows[name] = {
                    "chunker_params": params,
                    "seconds": times,
                    "median_seconds": statistics.median(times),
                    "median_mb_per_s": size_mb / statistics.median(times),
                    "chunks": len(outputs[name]),
                }
                print(f"[{size_mb} MB] {name}: {rows[name]['median_mb_per_s']:.1f} MB/s")
        entry: dict = {"chunkers": rows}
        if "cdc_python" in outputs:
            entry["cdc_cpp_identical_to_cdc_python"] = outputs["cdc_cpp"] == outputs["cdc_python"]
            entry["cdc_cpp_speedup_vs_cdc_python"] = (
                rows["cdc_python"]["median_seconds"] / rows["cdc_cpp"]["median_seconds"]
            )
            print(f"[{size_mb} MB] C++ vs Python: {entry['cdc_cpp_speedup_vs_cdc_python']:.1f}x, "
                  f"identical: {entry['cdc_cpp_identical_to_cdc_python']}")
        by_size[str(size_mb)] = entry

    # How constant is each chunker's throughput across sizes?
    summary = {}
    for name in ("fixed", "cdc_python", "cdc_cpp"):
        rates = {s: e["chunkers"][name]["median_mb_per_s"] for s, e in by_size.items() if name in e["chunkers"]}
        summary[name] = {"mb_per_s_by_size": rates, "min_mb_per_s": min(rates.values()),
                         "max_mb_per_s": max(rates.values())}

    # Fixed per-call cost of the C++ chunker (starting a process), on a 1-byte file.
    with scratch_dir() as tmp:
        tiny = tmp / "tiny.bin"
        tiny.write_bytes(b"x")
        cpp = chunkers_for(1)["cdc_cpp"][0]
        startup = []
        for _ in range(STARTUP_REPS):
            start = time.perf_counter()
            cpp.chunk_file(tiny)
            startup.append(time.perf_counter() - start)

    write_results(
        "chunker",
        {
            "conditions": {
                "file_sizes_mb": args.sizes_mb,
                "file_content": "random bytes, seed 0",
                "measurement": "wall clock of chunk_file() (finding cut points + SHA-256 of each chunk), "
                "file in OS page cache (one warm-up run first). cdc_cpp includes starting the "
                "subprocess and parsing its output in Python.",
                "cdc_python_limit": "cdc_python only run up to 100 MB (it takes ~50 s per pass at 1000 MB)",
                "cpp_build": "make -C cpp (-O2, Apple clang, OpenSSL libcrypto for SHA-256)",
                "reps": args.reps,
            },
            "by_size_mb": by_size,
            "summary": summary,
            "cdc_cpp_startup": {
                "description": f"chunk_file() on a 1-byte file, {STARTUP_REPS} runs",
                "median_seconds": statistics.median(startup),
            },
        },
    )


if __name__ == "__main__":
    main()
