# DeltaSync

A small Dropbox/Google Drive-style file sync service. Files are split into chunks, each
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
| `deltasync/chunking.py` | `Chunker` interface; `FixedSizeChunker`; `GearChunker` (content-defined); `CppChunker` (runs the C++ binary) |
| `cpp/chunker.cpp` | The same content-defined chunker in C++, run as a subprocess |
| `deltasync/hashes.py` | SHA-256 helpers shared by everything else |
| `deltasync/errors.py` | The project's own error types |
| `deltasync/store.py` | `ChunkStore` interface (`size` / `put` / `get`); `LocalChunkStore` on disk; `GCSChunkStore` in a Google Cloud Storage bucket |
| `deltasync/models.py` | Shared data classes: `Chunk`, `Manifest` (a file version as an ordered, validated list of chunks), and the API's request and response bodies |
| `deltasync/metadata.py` | SQLite: file versions and their manifests |
| `deltasync/server.py` | `create_app`: builds the FastAPI server around a store and a database |
| `deltasync/endpoints.py` | The API endpoints |
| `deltasync/client.py` | `SyncClient`: sync a file or folder, list versions, restore any version |
| `deltasync/cli.py` | `serve`, `sync`, `restore`, `versions` commands |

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
in a `ChunkStore` (local disk, or a Google Cloud Storage bucket). File names,
versions and manifests are small and queried often; they go in SQLite. The
store knows nothing about files, so swapping the backend is a single class.
Manifests are stored as rows (one per chunk) rather than a JSON blob, so a
future garbage collector can query which versions reference a chunk.

**Commit the manifest last.** The server only accepts a manifest if every chunk
it references exists (409 otherwise) and has exactly the length the manifest
claims (400 otherwise). An interrupted or buggy sync leaves some extra chunks
but never a version that can't be restored.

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

**GCS backend.** `GCSChunkStore` stores each chunk as the object
`chunks/<sha256>`. `put` uploads with `if_generation_match=0` ("create only if
it doesn't exist"), which GCS checks atomically, so concurrent uploads of the
same chunk can't overwrite each other and repeated puts are no-ops. Both stores
pass the same contract tests (`tests/test_store.py`); the automated GCS tests
run against a local emulator (fake-gcs-server).

**Direct transfers with signed URLs (stage, then verify).** With
`--direct-transfers`, the server hands out short-lived signed URLs and clients
send chunk bytes straight to GCS and download them straight from GCS, so
they don't pass through the server on the way. Clients can't be trusted to
upload the right bytes, so upload URLs point at a staging name,
`pending/<sha256>/<random id>`, never at `chunks/`. When the manifest is
committed, the server reads each pending object (8 at a time), checks its
SHA-256, and only then copies it to `chunks/<sha256>` (a server-side copy
inside GCS) and deletes the pending object. Wrong bytes are deleted and the
commit fails with 409; the client uploads those chunks again and retries once.
On restore, the client checks every chunk's SHA-256 itself, as always.
The signature also fixes the object name, the content type and a maximum size
(16 MiB), which GCS enforces itself. The cost: the server still reads every
new chunk once, and the client waits for that at commit. Deployed in the same
region as the bucket, that read stays inside Google's network; run on a
laptop, it downloads every new chunk.

**URLs in batches, and resuming.** Signed URLs expire after 15 minutes, so the
client asks for 64 at a time, just before using them, and transfers 8 chunks
at once. If a sync is interrupted, the chunks that arrived are still in
`pending/`; the next sync gets no URL for those and uploads only the rest.
They are still verified at commit like any other upload.

**Version history.** Every changed sync adds a version and old ones are kept, so
`restore --version N` can bring back any of them. Versions share unchanged
chunks. Nothing is ever deleted yet, so storage only grows.

Checked manually against a real bucket (us-central1) on 2026-11-30: sync,
edit + re-sync and restore worked (restored file byte-identical); wrong bytes
uploaded to a signed URL were rejected at commit (409); GCS itself rejected an
upload without the signed headers (400), an upload over 16 MiB (400), and a
signed URL edited to point at `chunks/` (403); `pending/` was empty after
every sync.

Checked again on 2026-12-07 after adding batches, resuming, direct downloads
and version history (5 MiB file, 80 chunks of 64 KiB): a sync cut off after 30
chunks resumed by uploading only the other 50; a deliberately corrupted upload
was rejected and re-sent automatically; the latest version and version 1 were
restored byte-identical, downloaded directly from GCS; and a download URL
edited to point at another chunk was refused (403).

**Atomic writes.** Both the store and restore write to a temp file and then
rename it into place, so a crash never leaves a partial chunk or partial file
under its real name.

Known simplifications: without direct transfers, chunks are sent one at a
time; there is no
authentication; the client keeps no local cache, so every sync re-reads and
re-hashes every file (see the no-change result below).

## Results

All numbers come from the JSON files in `benchmarks/results/`, produced by
the scripts in `benchmarks/` (all run in one session on 2026-11-30). Values
are truncated, not rounded; the files hold the exact measurements.

**Machine:** Apple M4 (10 cores), 16 GiB RAM, macOS 26.5.2, Python 3.11.13,
C++ built with Apple clang `-O2` and OpenSSL 3.6.1.
**Network:** client and server on the same machine (127.0.0.1), real HTTP via
uvicorn, no bandwidth limit, except in the simulated-network section.
**Data:** random bytes unless stated. **Chunk sizes:** fixed = 1 MiB; CDC
(Python and C++) = min 256 KiB, average 1 MiB, max 4 MiB. The pure-Python CDC
chunker was only run up to 100 MB (it would take ~50 s per pass at 1000 MB).
The C++ and Python CDC chunkers produce identical chunks (checked at every
size where both ran, and in the tests), so their bytes-uploaded results are
the same.

Most benchmarks run at 1, 10, 100 and 1000 MB to show which numbers stay
constant as files grow and which don't.

### Chunker throughput (`chunker.json`)
File already in the OS page cache; includes SHA-256 of every chunk; C++
includes starting the process and parsing its output. Median of 3 runs. MB/s.

| File size | Fixed | CDC (Python) | CDC (C++) | C++ vs Python |
|---|---|---|---|---|
| 1 MB | 2850 | 33.5 | 276 | 8.2x |
| 10 MB | 3053 | 23.8 | 1085 | 45.5x |
| 100 MB | 2883 | 20.7 | 1383 | 66.6x |
| 1000 MB | 2833 | not run | 1435 | – |

- Fixed is flat (~2.8–3.0 GB/s): it is essentially SHA-256 in OpenSSL.
- C++ CDC levels off at ~1.4 GB/s from 100 MB up. On small files the
  process start (median 2.94 ms, measured on a 1-byte file) dominates, so the
  C++ vs Python speedup depends on file size.

### Insertion (`insertion.json`)
Insert 6 bytes at offset 1000, sync again. Mean of 3 random files per size.

| File size | Fixed: bytes re-uploaded | CDC: bytes re-uploaded |
|---|---|---|
| 1 MB | 1,000,006 (100%) | 575,065 (57.5%) |
| 10 MB | 10,000,006 (100%) | 998,737 (9.98%) |
| 100 MB | 100,000,006 (100%) | 998,737 (0.99%) |
| 1000 MB | 1,000,000,006 (100%) | 998,737 (0.0998%) |

With CDC, an insertion costs about one chunk (here 330,920 – 2,271,024 bytes
depending on the file) no matter how large the file is; with fixed chunks the
whole file is re-uploaded. Note that the test files share their first bytes
across sizes (same seeds), so the CDC figure for 10–1000 MB comes from the
same 3 data samples.

### Edit sync (`edit_sync.json`)
Flip 16 bytes in the middle of the file, sync again. Baseline: the edited file
uploaded in full to an empty server with the same client. Median of 3 runs.

| File size | Chunker | Bytes uploaded | Less data than full | Edit sync | Full upload | Speedup |
|---|---|---|---|---|---|---|
| 1 MB | Fixed | 1,000,000 | 1.0x | 0.0037 s | 0.0106 s | 2.84x |
| 1 MB | CDC (C++) | 605,737 | 1.65x | 0.0080 s | 0.0161 s | 1.99x |
| 10 MB | Fixed | 1,048,576 | 9.53x | 0.0075 s | 0.0277 s | 3.68x |
| 10 MB | CDC (Python) | 1,232,807 | 8.11x | 0.438 s | 0.460 s | 1.04x |
| 10 MB | CDC (C++) | 1,232,807 | 8.11x | 0.0152 s | 0.0377 s | 2.47x |
| 100 MB | Fixed | 1,048,576 | 95.3x | 0.0395 s | 0.179 s | 4.55x |
| 100 MB | CDC (Python) | 1,149,461 | 86.9x | 4.89 s | 5.02 s | 1.02x |
| 100 MB | CDC (C++) | 1,149,461 | 86.9x | 0.0831 s | 0.218 s | 2.62x |
| 1000 MB | Fixed | 1,048,576 | 953.6x | 0.367 s | 1.61 s | 4.39x |
| 1000 MB | CDC (C++) | 668,816 | 1495.1x | 0.763 s | 2.02 s | 2.65x |

(1 MB CDC (Python): 605,737 bytes, 1.29x.) Bytes uploaded per edit stays at
about one chunk (0.6–1.2 MB) at every size, so the "less data" ratio grows
with file size. The time speedup on localhost stays between ~2x and ~4.5x
because uploading is nearly free here; the time saved is mostly hashing and
request overhead. Python CDC's speedup is ~1x because its chunking takes
almost the whole sync.

### Edit sync on a simulated slower network (`network.json`)
Same 16-byte edit, C++ CDC, but the client's requests go through a
`ThrottledTransport` that adds one round trip (20 ms) per request plus
transfer time at a fixed bandwidth. **This is a simulation** (no congestion,
loss or TCP slow start). 1 run each.

| Link | File size | Bytes uploaded | Edit sync | Full upload | Speedup |
|---|---|---|---|---|---|
| 20 Mbit/s, 20 ms | 10 MB | 1,331,381 | 0.623 s | 4.46 s | 7.17x |
| 20 Mbit/s, 20 ms | 100 MB | 348,236 | 0.299 s | 43.0 s | 143.5x |
| 100 Mbit/s, 20 ms | 10 MB | 1,331,381 | 0.196 s | 1.23 s | 6.28x |
| 100 Mbit/s, 20 ms | 100 MB | 348,236 | 0.175 s | 10.9 s | 62.2x |

When bandwidth is the bottleneck, the speedup roughly tracks the bytes
saved, so it grows with file size. The 100 MB edit happened to land in a
smaller chunk than the 10 MB edit, which is why it uploaded fewer bytes.

### First sync and restore throughput (`restore.json`)
First sync = chunk and upload everything to an empty server. Restore =
download, verify every chunk's hash, write the file (checked byte-identical).
Median of 3 runs. MB/s.

| File size | Fixed: sync / restore | CDC (C++): sync / restore |
|---|---|---|
| 1 MB | 90.5 / 381 | 61.7 / 260 |
| 10 MB | 359 / 687 | 278 / 668 |
| 100 MB | 577 / 884 | 451 / 861 |
| 1000 MB | 610 / 594 | 483 / 845 |

Rates level off from ~100 MB; small files are dominated by per-request
overhead. The fixed-chunker restore at 1000 MB (594 MB/s) is lower than at
100 MB; the cause was not investigated.

### No-change sync (`no_change.json`)
Sync a folder again with nothing changed (0 bytes uploaded in every run). The
same 100 MB of random data laid out as different numbers of files. Median of
3 runs.

| Layout | Fixed | CDC (Python) | CDC (C++) |
|---|---|---|---|
| 100 files × 1 MB | 0.169 s | 4.18 s | 0.551 s |
| 10 files × 10 MB | 0.049 s | 4.82 s | 0.122 s |
| 1 file × 100 MB | 0.037 s | 4.92 s | 0.079 s |

The client keeps no local cache, so every file is re-hashed on every sync.
Python CDC is dominated by per-byte cost (~4–5 s per 100 MB however it is
split). Fixed and C++ are dominated by per-file cost when files are small:
two HTTP requests per file, plus a process start per file for C++.

### Cost of verifying uploads (`verify_cost.json`)
Upload the same 1 MiB chunks one at a time, with the server's SHA-256 check
on (default) vs off (`--unsafe-skip-verify`). Median of 3 runs.

| Data | Verify on | Verify off | Overhead |
|---|---|---|---|
| 100 MB | 836 MB/s | 1107 MB/s | 32.4% |
| 1000 MB | 844 MB/s | 1167 MB/s | 38.2% |

On localhost, hashing is a large share of the per-chunk work, so
verification costs about a third of upload throughput. On a real network,
where transfer time dominates, the relative cost would be much smaller (not
measured). Verification stays on: without it, one bad upload permanently
corrupts every file that uses that chunk.

### Storage on real data (`dedup.json`)
10 consecutive CPython source releases (3.12.0 – 3.12.9) from python.org,
gzip-decompressed to `.tar` (1,044,981,760 bytes in total), synced in order as
versions of one file.

| Chunker | Stored | Later versions: mean uploaded per version |
|---|---|---|
| Fixed 1 MiB | 100.0% of total | 100.0% |
| CDC (C++) | 95.7% of total | 95.3% |

Deduplication barely helped here. In a tar archive every file has a header
with its modification time, every file's timestamp changes between releases,
and the median file is ~5 KB, so almost every 1 MiB chunk contains a changed
header. For comparison, the 10 original `.tgz` files total 270,916,875 bytes
(25.9% of the `.tar` total); DeltaSync does not compress chunks. Smaller chunks
or syncing the source tree as individual files (which is what a sync client
would do) should dedup much better, but neither has been benchmarked yet.

## How to run and test

```bash
python3.11 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

make -C cpp                              # build the C++ chunker (needs OpenSSL + pkg-config)
pytest                                   # run the tests (also builds the C++ chunker)

python -m deltasync.cli serve --data-dir data          # terminal 1
python -m deltasync.cli sync ./some_folder             # terminal 2
python -m deltasync.cli sync ./notes.txt --chunker fixed   # or cdc (default), cdc-cpp
python -m deltasync.cli restore notes.txt ./restored.txt
python -m deltasync.cli versions notes.txt                 # list versions
python -m deltasync.cli restore notes.txt ./old.txt --version 1

# Google Cloud Storage backend, using a local emulator (no Google account needed)
docker run -d --name deltasync-fake-gcs -p 4443:4443 fsouza/fake-gcs-server -scheme http -port 4443
export STORAGE_EMULATOR_HOST=http://localhost:4443
curl -X POST -H 'Content-Type: application/json' -d '{"name":"deltasync-demo"}' \
     "$STORAGE_EMULATOR_HOST/storage/v1/b?project=demo"          # create a bucket
python -m deltasync.cli serve --store gcs --gcs-bucket deltasync-demo --data-dir data
# (the GCS tests run automatically when the emulator is up, and are skipped otherwise)

# Real GCS with direct transfers: needs Application Default Credentials for a
# service account with Storage Object Admin on the bucket, e.g.
#   gcloud auth application-default login --impersonate-service-account=<sa-email>
python -m deltasync.cli serve --store gcs --gcs-bucket <bucket> --direct-transfers --data-dir data

python benchmarks/bench_chunker.py       # each writes benchmarks/results/<name>.json
python benchmarks/bench_insertion.py
python benchmarks/bench_edit_sync.py
python benchmarks/bench_no_change.py
python benchmarks/bench_restore.py
python benchmarks/bench_verify_cost.py
python benchmarks/bench_network.py       # simulated bandwidth + latency
python benchmarks/bench_dedup.py         # downloads ~270 MB of CPython releases
```

## Future work

- C++ chunker as an in-process extension (e.g. pybind11) to avoid the per-file process start
- A lifecycle rule to expire abandoned `pending/` uploads
- Verify uploads in background workers, so the client doesn't wait at commit
- File watcher using OS change notifications (inotify or FSEvents) to sync automatically
- Conflict handling
- Deleting files, and garbage collection of unreferenced chunks
- AI-assisted organizing of files into folders (rules first, LLM fallback, measured accuracy)
