# FileSync

A small Dropbox-style file sync service. Files are split into chunks, each
chunk is stored once under its SHA-256 hash, and a sync uploads only the
chunks the server does not already have.

Written in Python 3.11 with FastAPI and SQLite. This is a learning/portfolio
project, not production software.

## How it works

```
 client                                    server
 ──────                                    ──────
 file ─► Chunker ─► [Chunk(offset, length, sha256), ...]
                       │
   1. POST /chunks/missing  {hashes}  ───►  ChunkStore.has() for each
                       ◄───  {missing}
   2. PUT /chunks/{hash}  (only missing) ►  verify sha256(body) == hash
                                            ChunkStore.put()
   3. PUT /files/{path}/manifest  ──────►  all chunks present? → SQLite: new version

 restore: GET /files/{path}/manifest, then GET /chunks/{hash} for each chunk,
          verify each hash, concatenate, write to a temp file, rename into place.
```

| Module | Responsibility |
|---|---|
| `filesync/chunking.py` | `Chunker` interface; `FixedSizeChunker`; `GearChunker` (content-defined); `CppChunker` (runs the C++ binary) |
| `cpp/chunker.cpp` | The same content-defined chunker in C++, run as a subprocess |
| `filesync/hashes.py` | SHA-256 helpers shared by everything else |
| `filesync/store.py` | `ChunkStore` interface (`has` / `put` / `get`); `LocalChunkStore` on disk |
| `filesync/manifest.py` | `Manifest`: a file version as an ordered, validated list of chunks |
| `filesync/metadata.py` | SQLite: file versions and their manifests |
| `filesync/server.py` | FastAPI endpoints |
| `filesync/client.py` | `SyncClient`: sync a file or folder, restore a file |
| `filesync/cli.py` | `serve`, `sync`, `restore` commands |

## Design decisions and tradeoffs

**Content-addressed chunks.** A chunk's name is the SHA-256 of its bytes.
Identical data gets the identical name, so deduplication is automatic: within
one file, across files, and across versions. It also makes `put` idempotent:
if the name already exists, the bytes are already there. The cost is that a
chunk can't be edited in place; any change produces a new chunk.

**Validate hashes on upload.** The server re-hashes every uploaded chunk and
rejects it (400) if it doesn't match the name it was uploaded under. Since
`put` skips hashes it already has, a wrong chunk stored under a hash would
otherwise never be repaired, and every file using that hash would restore
incorrectly. The client also re-checks every chunk on restore, so it does not
have to trust the server either.

**Metadata separate from bytes.** Chunk bytes are large and write-once; they go
in a `ChunkStore` (local disk now, object storage later). File names,
versions and manifests are small and queried often; they go in SQLite. The
store knows nothing about files, so swapping the backend is a single class.
Manifests are stored as rows (one per chunk) rather than a JSON blob, so a
future garbage collector can query which versions reference a chunk.

**Commit the manifest last.** The server only accepts a manifest if every chunk
it references exists (409 otherwise). An interrupted sync leaves some extra
chunks but never a version that can't be restored.

**Rolling hash vs SHA-256.** Content-defined chunking uses two hashes with
different jobs. The Gear rolling hash is updated once per byte with a shift
and an add, and is only used to decide *where* to cut; collisions there are
harmless. SHA-256 is computed once per finished chunk and is the chunk's
*identity*; collisions there must be practically impossible. Cut points
depend only on nearby content (the last ~64 bytes), so after an insertion the
cut points move with the data and later chunks keep their hashes. Fixed-size
chunks cut at fixed offsets, so an insertion shifts every later chunk.

**C++ chunker as a subprocess.** The C++ chunker is a separate program that
prints `offset length sha256` per chunk; Python runs it and parses the output.
This keeps the build simple (one `make`, no Python extension module) and the
interface tiny. The cost is starting a process for every file (2.81 ms, see
results), which matters for folders with many small files. It must find
exactly the same cut points as the Python chunker, otherwise data chunked by
one would not deduplicate against data chunked by the other; the tests compare
the two on many inputs.

**Atomic writes.** Both the store and restore write to a temp file and then
rename it into place, so a crash never leaves a partial chunk or partial file
under its real name.

Known simplifications: chunks are uploaded one at a time; there is no
authentication; the client keeps no local cache, so every sync re-reads and
re-hashes every file (see the no-change result below).

## Results

All numbers come from the JSON files in `benchmarks/results/`, produced by
the scripts in `benchmarks/` (all four were run in one session on
2026-11-29). Values are truncated, not rounded; the files hold the exact
measurements.

**Machine:** Apple M4 (10 cores), 16 GiB RAM, macOS 26.5.2, Python 3.11.13,
C++ built with Apple clang `-O2` and OpenSSL 3.6.1.
**Network:** client and server on the same machine (127.0.0.1), real HTTP via
uvicorn. There is no network bandwidth limit, which makes uploading very
cheap; on a real network the time difference between uploading ~1 MB and
100 MB would be much larger.
**Data:** random bytes. **Chunk sizes:** fixed = 1 MiB; CDC (Python and C++)
= min 256 KiB, average 1 MiB, max 4 MiB.

### Edit sync (`edit_sync.json`)
100 MB file, overwrite 16 bytes in place in the middle, sync again. Baseline:
the same edited file uploaded in full to an empty server with the same client.
Median of 3 runs.

| Chunker | Bytes uploaded (edit sync) | Bytes uploaded (full) | Edit sync time | Full re-upload time | Speedup |
|---|---|---|---|---|---|
| Fixed 1 MiB | 1,048,576 (1.04% of file) | 100,000,000 | 0.040 s | 0.181 s | 4.50x |
| CDC (Python) | 1,149,461 (1.14% of file) | 100,000,000 | 4.64 s | 4.96 s | 1.06x |
| CDC (C++) | 1,149,461 (1.14% of file) | 100,000,000 | 0.083 s | 0.226 s | 2.72x |

All chunkers send ~1% of the file (95.3x fewer bytes for fixed, 86.9x for
CDC). The time speedup depends on how much of the sync is spent chunking:
with the pure-Python CDC chunker, chunking takes almost the whole sync, so the
speedup is only 1.06x. The C++ chunker removes most of that cost.

### Insertion (`insertion.json`)
100 MB file, insert 6 bytes at offset 1000, sync again. 3 random files (seeds 0, 1, 2).

| Chunker | Re-uploaded (min – max over 3 files) | Mean |
|---|---|---|
| Fixed 1 MiB | 100% – 100% | 100% |
| CDC (Python) | 0.33% – 2.27% | 0.99% |
| CDC (C++) | 0.33% – 2.27% | 0.99% |

In every CDC run exactly one chunk was re-uploaded; the range comes from the
size of the chunk containing the insertion (CDC chunk sizes vary between
256 KiB and 4 MiB). The Python and C++ results are identical because they
find the same cut points.

### Chunker throughput (`chunker.json`)
100 MB file already in the OS page cache, includes SHA-256 of every chunk.
Median of 3 runs. The C++ time includes starting the process and parsing its
output in Python.

| Chunker | Throughput | Chunks | Mean chunk size |
|---|---|---|---|
| Fixed 1 MiB (Python) | 2827 MB/s | 96 | 1,041,666 bytes |
| CDC (pure Python) | 20.9 MB/s | 95 | 1,052,631 bytes |
| CDC (C++) | 1348 MB/s | 95 | 1,052,631 bytes |

- C++ CDC vs Python CDC: **64.3x faster**, and the C++ chunk list was
  identical to the Python one (same offsets, lengths and SHA-256 hashes).
- Starting the C++ process costs a median of 2.81 ms per call (measured on a
  1-byte file, 20 runs). That is a fixed cost per file.
- The fixed chunker is essentially just SHA-256, which runs in OpenSSL's C
  code. The Python CDC chunker runs its per-byte loop in the interpreter,
  which is the bottleneck.

### No-change sync (`no_change.json`)
Folder of 100 files × 1 MB of random data, already synced; sync again with
nothing changed. Median of 3 runs. 0 bytes uploaded in every run.

| Chunker | No-change sync time |
|---|---|
| Fixed 1 MiB | 0.160 s |
| CDC (Python) | 4.04 s |
| CDC (C++) | 0.548 s |

The client has no local cache, so it re-hashes all 100 MB every time. For
C++, one process is started per file; 100 files × the 2.81 ms startup cost
measured above is 0.281 s, about half of the 0.548 s.

## How to run and test

```bash
python3.11 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

make -C cpp                              # build the C++ chunker (needs OpenSSL + pkg-config)
pytest                                   # run the tests (also builds the C++ chunker)

python -m filesync.cli serve --data-dir data          # terminal 1
python -m filesync.cli sync ./some_folder             # terminal 2
python -m filesync.cli sync ./notes.txt --chunker fixed   # or cdc (default), cdc-cpp
python -m filesync.cli restore notes.txt ./restored.txt

python benchmarks/bench_chunker.py       # each writes benchmarks/results/<name>.json
python benchmarks/bench_insertion.py
python benchmarks/bench_edit_sync.py
python benchmarks/bench_no_change.py
```

## Future work

- C++ chunker as an in-process extension (e.g. pybind11) to avoid the per-file process start
- Google Cloud Storage backend with signed URLs so clients upload directly to storage
- File watcher using OS change notifications (inotify or FSEvents) to sync automatically
- Resumable uploads and conflict handling
- Garbage collection of unreferenced chunks
- AI-assisted organizing of files into folders (rules first, LLM fallback, measured accuracy)
