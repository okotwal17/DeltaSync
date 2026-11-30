"""Benchmark: what does verifying every uploaded chunk's SHA-256 cost the server?

Uploads the same set of 1 MiB chunks to a server with verification on (the
default) and off (--unsafe-skip-verify, benchmark only), and compares upload
throughput. Chunk hashes are computed before timing starts, so only the
server-side check differs between the two.

    python benchmarks/bench_verify_cost.py [--reps 3]
"""

from __future__ import annotations

import argparse
import statistics
import time

from common import MB, random_bytes, running_server, scratch_dir, write_results

from deltasync.hashes import sha256_hex

CHUNK = 1024 * 1024
SIZES_MB = [100, 1000]


def upload_all(verify: bool, chunks: list[tuple[str, bytes]]) -> float:
    with scratch_dir() as tmp, running_server(tmp / "server", verify_uploads=verify) as http:
        start = time.perf_counter()
        for h, data in chunks:
            r = http.put(f"/chunks/{h}", content=data)
            r.raise_for_status()
        return time.perf_counter() - start


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--reps", type=int, default=3)
    args = ap.parse_args()

    by_size = {}
    for size_mb in SIZES_MB:
        data = random_bytes(size_mb * MB, seed=0)
        chunks = [(sha256_hex(data[i : i + CHUNK]), data[i : i + CHUNK]) for i in range(0, len(data), CHUNK)]
        del data
        times: dict[str, list[float]] = {"verify_on": [], "verify_off": []}
        for _ in range(args.reps):  # alternate so drift affects both equally
            times["verify_on"].append(upload_all(True, chunks))
            times["verify_off"].append(upload_all(False, chunks))
        on, off = statistics.median(times["verify_on"]), statistics.median(times["verify_off"])
        by_size[str(size_mb)] = {
            "chunks": len(chunks),
            "seconds": times,
            "verify_on_mb_per_s": size_mb / on,
            "verify_off_mb_per_s": size_mb / off,
            "overhead_percent": 100 * (on - off) / off,
        }
        print(f"[{size_mb} MB] on {size_mb / on:.0f} MB/s, off {size_mb / off:.0f} MB/s, "
              f"overhead {by_size[str(size_mb)]['overhead_percent']:.1f}%")

    write_results(
        "verify_cost",
        {
            "conditions": {
                "data": "random bytes split into 1 MiB chunks, uploaded with PUT /chunks/{hash} one at a time",
                "network": "server on localhost (127.0.0.1), real HTTP via uvicorn",
                "comparison": "server verifying SHA-256 of each upload (default) vs --unsafe-skip-verify",
                "overhead_percent": "(median time with verification - without) / without",
                "reps": args.reps,
            },
            "by_size_mb": by_size,
        },
    )


if __name__ == "__main__":
    main()
