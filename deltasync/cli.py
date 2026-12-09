"""Command line interface.

    python -m deltasync.cli serve   --data-dir data --port 8000
    python -m deltasync.cli sync    ./myfolder         --server http://127.0.0.1:8000
    python -m deltasync.cli sync    ./notes.txt        --remote notes.txt
    python -m deltasync.cli restore notes.txt ./out.txt
    python -m deltasync.cli versions notes.txt
    python -m deltasync.cli restore notes.txt ./old.txt --version 1
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import httpx

from deltasync.chunking import Chunker, CppChunker, FixedSizeChunker, GearChunker
from deltasync.client import SyncClient
from deltasync.errors import SyncError
from deltasync.models import SyncReport

DEFAULT_SERVER = "http://127.0.0.1:8000"


def make_chunker(name: str) -> Chunker:
    if name == "fixed":
        return FixedSizeChunker()
    if name == "cdc":
        return GearChunker()
    if name == "cdc-cpp":
        return CppChunker()  # same chunks as "cdc", computed by cpp/chunker.cpp
    raise ValueError(f"unknown chunker: {name}")


def cmd_serve(args: argparse.Namespace) -> None:
    import uvicorn

    from deltasync.metadata import MetadataDB
    from deltasync.server import create_app
    from deltasync.store import ChunkStore, GCSChunkStore, LocalChunkStore

    data_dir = Path(args.data_dir)
    store: ChunkStore
    if args.store == "gcs":
        from google.cloud import storage

        # Credentials come from the environment (Application Default
        # Credentials), or STORAGE_EMULATOR_HOST for the local emulator.
        bucket = storage.Client().bucket(args.gcs_bucket)
        # Fail fast if the bucket is missing or inaccessible. Listing (at most
        # one) object only needs object permissions, so the service account
        # can stay limited to Storage Object Admin on this one bucket.
        next(iter(bucket.list_blobs(max_results=1)), None)
        store = GCSChunkStore(bucket)
    else:
        store = LocalChunkStore(data_dir / "chunks")
    app = create_app(
        store,
        MetadataDB(data_dir / "meta.db"),
        verify_uploads=not args.unsafe_skip_verify,
        direct_transfers=args.direct_transfers,
    )
    uvicorn.run(app, host=args.host, port=args.port, log_level=args.log_level)


def print_report(r: SyncReport) -> None:
    status = f"v{r.version}" if r.created else f"v{r.version} (unchanged)"
    print(
        f"{r.remote_path}: {status}, uploaded {r.chunks_uploaded}/{r.chunks_total} chunks, "
        f"{r.bytes_uploaded}/{r.file_size} bytes, {r.seconds:.3f}s"
    )


def cmd_sync(args: argparse.Namespace) -> None:
    path = Path(args.path)
    # With direct transfers the server verifies all new chunks while we wait
    # for the commit, which can take minutes for a big file: hence the long
    # read timeout. Connecting and sending still time out after 60 s.
    with httpx.Client(base_url=args.server, timeout=httpx.Timeout(60, read=3600)) as http:
        client = SyncClient(http, make_chunker(args.chunker))
        if path.is_dir():
            for report in client.sync_folder(path):
                print_report(report)
        else:
            print_report(client.sync_file(path, args.remote or path.name))


def cmd_restore(args: argparse.Namespace) -> None:
    with httpx.Client(base_url=args.server, timeout=60) as http:
        manifest = SyncClient(http, make_chunker("fixed")).restore(args.remote, args.dest, args.version)
    print(f"restored {args.remote} -> {args.dest} ({manifest.size} bytes)")


def cmd_versions(args: argparse.Namespace) -> None:
    with httpx.Client(base_url=args.server, timeout=60) as http:
        for v in SyncClient(http, make_chunker("fixed")).versions(args.remote):
            print(f"v{v['version']}  {v['size']} bytes  {v['created_at']}")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="deltasync")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("serve", help="run the server")
    p.add_argument("--data-dir", default="data")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8000)
    p.add_argument("--log-level", default="info")
    p.add_argument("--store", choices=["local", "gcs"], default="local",
                   help="where chunk bytes go (metadata is always SQLite in --data-dir)")
    p.add_argument("--gcs-bucket", help="bucket name, required with --store gcs")
    p.add_argument("--direct-transfers", action="store_true",
                   help="with --store gcs: clients upload and download chunks straight to/from GCS via signed URLs")
    p.add_argument(
        "--unsafe-skip-verify",
        action="store_true",
        help="benchmarking only: accept chunks without checking their SHA-256",
    )
    p.set_defaults(func=cmd_serve)

    p = sub.add_parser("sync", help="sync a file or folder to the server")
    p.add_argument("path")
    p.add_argument("--remote", help="remote name for a single file (default: its file name)")
    p.add_argument("--server", default=DEFAULT_SERVER)
    p.add_argument("--chunker", choices=["fixed", "cdc", "cdc-cpp"], default="cdc")
    p.set_defaults(func=cmd_sync)

    p = sub.add_parser("restore", help="download a file from the server")
    p.add_argument("remote")
    p.add_argument("dest")
    p.add_argument("--version", type=int, help="version number to restore (default: latest)")
    p.add_argument("--server", default=DEFAULT_SERVER)
    p.set_defaults(func=cmd_restore)

    p = sub.add_parser("versions", help="list the versions of a file on the server")
    p.add_argument("remote")
    p.add_argument("--server", default=DEFAULT_SERVER)
    p.set_defaults(func=cmd_versions)

    args = parser.parse_args(argv)
    if getattr(args, "store", None) == "gcs" and not args.gcs_bucket:
        parser.error("--gcs-bucket is required with --store gcs")
    if getattr(args, "direct_transfers", False) and args.store != "gcs":
        parser.error("--direct-transfers requires --store gcs")
    try:
        args.func(args)
    except httpx.ConnectError as e:
        sys.exit(f"error: could not connect to {e.request.url.host} (is the server running?)")
    except (SyncError, OSError, httpx.HTTPError) as e:
        # Expected problems (missing file, rejected upload, timeout): print one
        # line and exit with status 1. Anything else is a bug, so keep its traceback.
        sys.exit(f"error: {e}")


if __name__ == "__main__":
    main()
