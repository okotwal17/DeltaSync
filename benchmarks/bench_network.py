"""Benchmark: edit sync vs full re-upload on a SIMULATED slower network.

Same edit as bench_edit_sync (flip 16 bytes in the middle), but the client's
HTTP traffic goes through ThrottledTransport, which adds one round-trip time
per request plus transfer time at a fixed bandwidth. Uses the C++ CDC chunker.

This is a model of a network link, not a real one: no congestion, packet loss,
or TCP slow start. Results are labeled "simulated" wherever they're reported.

    python benchmarks/bench_network.py
"""

from __future__ import annotations

import argparse

import httpx
from common import MB, ThrottledTransport, random_file, running_server, scratch_dir, standard_chunkers, write_results

from deltasync.client import SyncClient

SIZES_MB = [10, 100]  # 1000 MB at 20 Mbit/s would take ~7 minutes per full upload
LINKS = [(20, 20), (100, 20)]  # (Mbit/s, round-trip ms)
EDIT_BYTES = 16


def run_one(size_mb: int, mbit: float, rtt_ms: float) -> dict:
    chunker = standard_chunkers()["cdc_cpp"][0]
    size = size_mb * MB
    with scratch_dir() as tmp:
        path = tmp / "f.bin"
        data = bytearray(random_file(path, size, seed=0))
        with running_server(tmp / "server") as fast:
            # Setup at full localhost speed: the first sync is not what we measure.
            SyncClient(fast, chunker).sync_file(path, "f.bin")
            mid = size // 2
            data[mid : mid + EDIT_BYTES] = bytes(b ^ 0xFF for b in data[mid : mid + EDIT_BYTES])
            path.write_bytes(data)
            with httpx.Client(base_url=fast.base_url, timeout=3600,
                              transport=ThrottledTransport(mbit, rtt_ms)) as slow:
                incremental = SyncClient(slow, chunker).sync_file(path, "f.bin")

        with running_server(tmp / "server_full") as fast:
            with httpx.Client(base_url=fast.base_url, timeout=3600,
                              transport=ThrottledTransport(mbit, rtt_ms)) as slow:
                full = SyncClient(slow, chunker).sync_file(path, "f.bin")

    return {
        "incremental_seconds": incremental.seconds,
        "incremental_bytes_uploaded": incremental.bytes_uploaded,
        "full_reupload_seconds": full.seconds,
        "full_reupload_bytes_uploaded": full.bytes_uploaded,
        "time_speedup": full.seconds / incremental.seconds,
    }


def main() -> None:
    argparse.ArgumentParser().parse_args()
    results = {}
    for mbit, rtt in LINKS:
        link = f"{mbit}Mbit_{rtt}ms"
        results[link] = {}
        for size_mb in SIZES_MB:
            r = run_one(size_mb, mbit, rtt)
            results[link][str(size_mb)] = r
            print(f"[{link}] {size_mb} MB: edit {r['incremental_seconds']:.2f}s vs "
                  f"full {r['full_reupload_seconds']:.2f}s = {r['time_speedup']:.1f}x")

    write_results(
        "network",
        {
            "conditions": {
                "network": "SIMULATED: real localhost HTTP plus, per request, a sleep of one round trip "
                "+ (request + response bytes) / bandwidth (ThrottledTransport in benchmarks/common.py). "
                "No congestion, loss, or TCP slow start is modeled.",
                "links": [{"mbit_per_s": m, "rtt_ms": r} for m, r in LINKS],
                "file_sizes_mb": SIZES_MB,
                "file_content": "random bytes, seed 0",
                "edit": f"flip {EDIT_BYTES} bytes in place at the middle of the file",
                "chunker": "cdc_cpp (min 256 KiB, avg 1 MiB, max 4 MiB)",
                "baseline": "full upload of the edited file to an empty server over the same simulated link",
                "reps": 1,
            },
            "by_link": results,
        },
    )


if __name__ == "__main__":
    main()
