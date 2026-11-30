"""Benchmark: storage saved on real data (consecutive CPython source releases).

Syncs 10 consecutive CPython 3.12.x source tarballs (decompressed to .tar)
as successive versions of one file, and measures how many bytes are uploaded
for each version and how much the server stores in total, for fixed-size and
content-defined chunking.

The tarballs are downloaded from python.org into benchmarks/data/cpython/
(gitignored) and only decompressed, never extracted or run.

    python benchmarks/bench_dedup.py
"""

from __future__ import annotations

import gzip
import hashlib
import shutil

import httpx
from common import DATA_DIR, running_server, scratch_dir, standard_chunkers, stored_bytes, write_results

from deltasync.client import SyncClient

VERSIONS = [f"3.12.{i}" for i in range(10)]  # 3.12.0 .. 3.12.9
URL = "https://www.python.org/ftp/python/{v}/Python-{v}.tgz"
CHUNKERS = ["fixed", "cdc_cpp"]  # cdc_python finds the same chunks as cdc_cpp


def fetch(version: str) -> dict:
    folder = DATA_DIR / "cpython"
    folder.mkdir(parents=True, exist_ok=True)
    tgz, tar = folder / f"Python-{version}.tgz", folder / f"Python-{version}.tar"
    if not tgz.exists():
        print(f"downloading {version}")
        with httpx.stream("GET", URL.format(v=version), follow_redirects=True, timeout=120) as r:
            r.raise_for_status()
            with open(tgz.with_suffix(".part"), "wb") as f:
                for block in r.iter_bytes():
                    f.write(block)
        tgz.with_suffix(".part").rename(tgz)
    if not tar.exists():
        with gzip.open(tgz, "rb") as src, open(tar, "wb") as dst:
            shutil.copyfileobj(src, dst)
    return {
        "version": version,
        "url": URL.format(v=version),
        "tgz_sha256": hashlib.sha256(tgz.read_bytes()).hexdigest(),
        "tgz_bytes": tgz.stat().st_size,
        "tar_bytes": tar.stat().st_size,
        "tar_path": tar,
    }


def main() -> None:
    files = [fetch(v) for v in VERSIONS]
    logical = sum(f["tar_bytes"] for f in files)
    chunkers = standard_chunkers()

    results = {}
    for name in CHUNKERS:
        chunker, params = chunkers[name]
        per_version = []
        with scratch_dir() as tmp:
            with running_server(tmp / "server") as http:
                client = SyncClient(http, chunker)
                for f in files:
                    r = client.sync_file(f["tar_path"], "cpython.tar")
                    per_version.append({
                        "version": f["version"],
                        "tar_bytes": f["tar_bytes"],
                        "bytes_uploaded": r.bytes_uploaded,
                        "percent_uploaded": 100 * r.bytes_uploaded / f["tar_bytes"],
                    })
            stored = stored_bytes(tmp / "server")
        later = per_version[1:]
        results[name] = {
            "chunker_params": params,
            "stored_bytes": stored,
            "stored_percent_of_logical": 100 * stored / logical,
            "dedup_ratio": logical / stored,
            "later_versions_mean_percent_uploaded": sum(v["percent_uploaded"] for v in later) / len(later),
            "per_version": per_version,
        }
        print(f"[{name}] stored {stored / 1e6:.1f} MB of {logical / 1e6:.1f} MB "
              f"({results[name]['stored_percent_of_logical']:.1f}%), later versions upload "
              f"{results[name]['later_versions_mean_percent_uploaded']:.1f}% each on average")

    write_results(
        "dedup",
        {
            "conditions": {
                "data": "CPython 3.12.0-3.12.9 source tarballs from python.org, gzip-decompressed to .tar, "
                "synced in order as versions of one file",
                "logical_bytes": "sum of the 10 .tar sizes",
                "stored_bytes": "total size of chunk files on the server after all 10 syncs",
                "compressed_baseline_bytes": "sum of the 10 .tgz sizes (storing each release compressed, no dedup)",
                "note": "the server does not compress chunks",
            },
            "files": [{k: v for k, v in f.items() if k != "tar_path"} for f in files],
            "logical_bytes": logical,
            "compressed_baseline_bytes": sum(f["tgz_bytes"] for f in files),
            "results": results,
        },
    )


if __name__ == "__main__":
    main()
