# Architecture

> Maintainers: update this document whenever code behavior or design changes.
> Conventions and doc rules live in [spec.md](spec.md).

## 1. Goals & non-goals

**Goals (v1, standalone mode)**

- Mount an S3-compatible bucket/prefix as a native local drive on Linux and macOS
- Zero-footprint directory listing; byte-range streaming reads for huge files
- Sparse block cache with LRU eviction and sequential readahead
- Pipelined writes: chunks upload before close; partial files readable mid-upload ("pre-upload access")
- Crash-safe write journaling and recovery
- One static binary, `ospacefs`, CGO-free; it starts itself as the daemon `ospacefsd` (ADR-018)

**Non-goals (v1)**

- Multi-user sync, distributed locks, presence → phase 2 (control plane)
- Content-defined chunking / dedup (FastCDC) → later; fixed 4 MiB blocks now
- Windows (WinFsp/ProjFS), FileProvider integration on macOS
- End-to-end encryption (design keeps a `store` seam where it can be added)

## 2. Stack

| Concern | Choice | Notes |
|---|---|---|
| Language | Go ≥ 1.23 | I/O-bound workload; goroutines fit parallel chunk fetch/upload |
| FUSE binding | `jacobsa/fuse` | Pure Go FUSE protocol impl; battle-tested via gcsfuse v3 |
| macOS mounting | **Loopback NFS** via `willscott/go-nfs` (ADR-012) | Daemon serves NFSv3 on 127.0.0.1 and mounts it non-root; zero external deps. FUSE-T rejected per ISSUE-001 |
| Linux mounting | `/dev/fuse` directly | No libfuse C dependency |
| Local metadata | SQLite WAL via `modernc.org/sqlite` | CGO-free → trivial cross-compilation |
| Object storage | `minio-go` behind internal interface | Covers S3/R2/Wasabi/MinIO; clean Range GET |
| Dev/test storage | Real Cloudflare R2 + memory adapter | Creds via `.env` (gitignored); unit tests never need creds (ADR-011) |
| Logging / config | `log/slog`, YAML | stdlib-first |

## 3. Component model

```
ospacefs (CLI — sole user surface, ADR-013/018)
├── cli         Kong commands: config, spaces, mount/unmount, status, cache, logs
└── daemonctl   spawn/supervise detached ospacefsd; PID/state registry; wait-ready

ospacefsd
├── admin      localhost HTTP: /readyz, /v1/status, pprof (Prometheus deferred)
├── vfs        transport glue: jacobsa/fuse server (Linux, RW) + internal/vfs/nfs
│              loopback NFS export (macOS). Shared ADR-017 registry in
│              internal/vfs/writes. Platform quirks quarantined here.
├── fscore     platform-agnostic filesystem core: inode table, path resolution,
│              attribute policy, open-handle bookkeeping. Testable without mounts.
├── meta       SQLite (WAL): file tree + block index + LRU stats + intent journal.
├── cache      sparse-file data store, block presence bitmap, LRU eviction,
│              readahead window, singleflight dedupe of concurrent misses.
├── store      object storage interface + adapters:
│              s3 (minio-go), memory (tests). Range GET / PUT / delete / list.
├── pipeline   write path: dirty-block staging, bounded parallel flusher,
│              manifest versioning (CAS), GC of superseded blocks.
└── control    gRPC client stub — compiled but inert in v1 (phase 2).
```

Dependency direction: `vfs → fscore → {meta, cache, pipeline} → store`.
Nothing imports `vfs`; only `cmd/ospacefsd` wires everything. Users invoke
`ospacefs`, which spawns `ospacefsd` (ADR-018).

## 4. Data model

### 4.1 Object storage layout

```
s3://bucket/spaces/{space}/files/{file-uuid}.manifest.json
s3://bucket/spaces/{space}/blocks/{sha256-of-block}
```

- **Content-addressed blocks**: key = hex sha256 of block bytes. Gives dedup-ready
  storage, safe concurrent uploads (same content → same key), and idempotent retries.
- Blocks are immutable. A file edit creates *new* blocks and a new manifest version;
  old blocks are GC'd asynchronously.

### 4.2 Manifest schema (v1)

```json
{
  "version": 7,
  "file_uuid": "0192f3a4-b5c6-7890-abcd-ef0123456789",
  "space": "projects",
  "path": "renders/shot_010.mov",
  "size": 10737418240,
  "block_size": 4194304,
  "mtime_unix": 1779000000,
  "writer": "ospacefsd@host-a",
  "blocks": [
    { "idx": 0, "key": "<hex sha256>", "len": 4194304 },
    { "idx": 1, "key": "<hex sha256>", "len": 4194304 }
  ]
}
```

Rules:

- The manifest is the **single source of truth** for file size/mtime/content mapping.
- Updates are atomic by CAS: writer re-reads manifest version before replacing;
  on conflict, rebase (v1 strategy: last-writer-wins at manifest level; per-file
  advisory locking arrives with the control plane).
- Last block may be short (`len < block_size`).

### 4.2b Manifest schema (v2, CDC — M5, ADR-019)

```json
{
  "version": 8,
  "file_uuid": "0192f3a4-b5c6-7890-abcd-ef0123456789",
  "space": "projects",
  "path": "renders/shot_010.mov",
  "size": 10737418240,
  "block_size": 4194304,
  "mtime_unix": 1779000000,
  "writer": "ospacefsd@host-a",
  "blocks": [
    { "idx": 0, "off": 0, "key": "<hex sha256>", "len": 3909098 },
    { "idx": 1, "off": 3909098, "key": "<hex sha256>", "len": 4516702 }
  ],
  "chunking": { "algo": "fastcdc-v1.0.0", "target_size": 4194304,
                "min_size": 1048576, "max_size": 16777216 },
  "chunk_hash": "sha256",
  "file_hash": "blake3-<64 hex>"
}
```

- `chunking == nil` means v1 (§4.2). V1 documents predate stored offsets:
  `Decode` derives `off = idx × block_size` (canonical v1 semantics; any
  stored `off` in a chunking-less document is overwritten, never trusted).
- v2 rules: `block_size` carries the chunker target (must equal
  `chunking.target_size`); `chunk_hash` is `""` (default) or `"sha256"` —
  chunk keys stay hex sha256, so identical bytes keep identical keys across
  the v1→v2 re-chunk (no key migration); `file_hash` is `""` (absent, v1)
  or `"blake3-<hex>"` (whole-file identity, computed T5-06).
- Validation is contiguity-based, not count-based: `off[0] == 0`,
  `off[i+1] == off[i] + len[i]`, lengths sum to `size`; every chunk within
  `[1, max_size]`, non-final chunks `≥ min_size` (only the tail may be
  short). `proto` checks wire structure only — which `algo` strings this
  daemon can cut is enforced by `internal/chunker` (the legacy unversioned
  `"fastcdc"` cuts different boundaries and must never be recorded).
- Dual-read: new code reads v1 and v2; all new commits write v2 (T5-03).
  The per-space block layout (§4.1) and CAS/GC discipline are unchanged.

### 4.3 Local SQLite schema (sketch)

```sql
-- schema_migrations(id INTEGER PRIMARY KEY, version INT)

files(
  file_uuid TEXT PRIMARY KEY,
  space     TEXT NOT NULL,
  path      TEXT NOT NULL,
  size      INTEGER NOT NULL,
  mtime     INTEGER NOT NULL,
  mversion  INTEGER NOT NULL,          -- remote manifest version seen locally
  PRIMARY KEY(space, file_uuid),        -- v3: identity is per-space
  UNIQUE(space, path)
)

blocks_cached(                         -- v4+v5: one row per cached block
  space TEXT, file_uuid TEXT, idx INTEGER,
  len INTEGER NOT NULL,               -- actual bytes (final block short)
  block_size INTEGER NOT NULL,        -- for eviction offset math
  last_access INTEGER NOT NULL,       -- unix seconds, LRU input
  mversion INTEGER NOT NULL,          -- staleness guard vs manifest version
  PRIMARY KEY(file_uuid, idx)
)

journal(                              -- intent journal (crash recovery)
  id INTEGER PRIMARY KEY,
  space TEXT NOT NULL,                -- file identity is per-space (v3)
  file_uuid TEXT NOT NULL,
  op TEXT NOT NULL,                   -- 'stage_block' | 'manifest_commit'
  payload BLOB NOT NULL,              -- op-specific JSON
  created_at INTEGER NOT NULL
)

kv(key TEXT PRIMARY KEY, value BLOB)  -- cache totals, schema meta
```

### 4.4 Local sparse cache

```
$XDG_CACHE_HOME/open-spacefs/spaces/{space}/data/{file_uuid}.sparse
```

One OS-sparse file per remote file. Block `i` lives at offset `i × block_size`.
Presence is tracked in SQLite, not the filesystem, so the sparse files can be
truncated/regenerated freely.

## 5. Core flows

### 5.1 Read

```
kernel read(fd, 128K)
  → vfs maps to logical blocks [b0..bn] (block_size = 4 MiB)
  → cache lookup (SQLite presence)
      hit  → serve from sparse file offset
      miss → singleflight per (file_uuid, idx):
             GET object bytes=[idx*bs, min(size,(idx+1)*bs)-1]
             → verify sha256 → write into sparse file → mark present, touch LRU
  → async readahead: on 2 sequential hits, prefetch next N=3 blocks (bounded queue)
```

Notes (as implemented, M2):
- Transports adapt to `cache.CachedReader`, which wraps any `BlockSource`
  (`*fscore.FileReader` satisfies it). The NFS transport keeps ONE long-lived
  CachedReader per path inside a small LRU; go-nfs opens/closes a billy.File per
  kernel READ op, so op-level Close is a no-op and the LRU calls `Release()`
  (unpin, keep usable) on eviction — never `Close()` on a shared reader.
- **Sub-block serving (T2-D1):** kernels issue READ RPCs far smaller than a block
  (macOS negotiates rsize=32 KiB). Hits serve the exact requested range from the
  sparse file (`Cache.ReadRange`); a hit must never materialize its whole 4 MiB
  block. Misses still fetch whole manifest-sized blocks under `singleflight`
  (concurrent duplicates collapse to one network GET) and write fill-through;
  cache-write failures are logged and non-fatal.
- **LRU bookkeeping is off the read path:** touches are batched by a time gate
  into one `UPDATE … WHERE last_access <= unixepoch()-30` sweep at most every
  30 s (per-RPC touch transactions serialized behind SQLite's single writer and
  dominated served latency until removed). meta.DB uses one pooled connection
  with the hot presence query prepared once — multi-connection pools re-acquire
  fcntl POSIX locks per fresh connection under bursty load.
- Adaptive readahead: window starts at 1, grows by 1 every 2nd sequential read
  up to config maxReadahead (default 3), resets on a random jump; prefetch runs
  in background goroutines tracked per reader and probes upcoming indexes with
  ONE range-presence query, skipping resident blocks entirely.
- Staleness guard: cached rows carry the manifest version they were filled
  against; a version change invalidates that file's rows lazily on next touch.
- Buffer pooling was evaluated and deferred: one allocation per unique block
  fetch is negligible against network cost (revisit with profiles).

### 5.2 Write (pipelined)

```
write(fd, buf)
  → dirty-block staging in RAM pool (blocks spill to staging dir when pool is full)
  → flusher (bounded concurrency ≈ 8) uploads completed dirty blocks as they fill:
       PUT blocks/{sha256}   (idempotent if retried)
       journal stage_block
  → fsync/close:
       upload remaining tail block(s)
       compute new block list → new manifest {version+1} → PUT manifest (CAS)
       journal manifest_commit → clear dirty state
```

- Readers elsewhere can already read uploaded blocks through their own manifests? No —
  **pre-upload access** is same-daemon only: kernel READ RPCs arrive as `billy.Open`
  (not the write handle), so `openRO` serves a live write session via `overlayROFile`
  until/alongside the committed snapshot. Cross-client visibility lands with the
  control plane. Documented honestly as v1 scope.
- Truncate: adjust manifest size; dropped-tail blocks GC'd. Extend past EOF writes zero-fill
  blocks lazily (sparse zeros served without upload until written).

Notes (as implemented, T3-01 — details in ADR-014):

- **Sessions are keyed by (space, uuid), not by handle:** go-nfs opens/closes a fresh
  billy.File per kernel WRITE RPC and never sees application close/fsync
  (specs/research/2026-08-25-go-nfs-write-validation.md). All writable state lives in
  `pipeline.Session` behind `Staging.Open/Lookup`; per-RPC write files are thin views.
- **Two-tier staging:** block buffers live in a daemon-wide RAM pool
  (`cache.staging_pool_bytes`, default 256 MiB); on pressure, whole blocks spill to
  `<cache.dir>/staging/spaces/{space}/{uuid}.staging` (block i at i×block_size). Spilled
  blocks read back transparently; spill files are disposable (recovery discards them).
- **Dense buffers, implicit zeros:** an unwritten prefix inside a written block reads as
  zeros — POSIX sparse-write semantics without presence bitmaps. Geometric `grow`
  (4 KiB…block size) must keep `len(buf)` equal to the reserved prefix: a reslice
  that is returned but not stored makes the next realloc's `copy` drop the
  96–128 KiB window (NFS wsize 32 KiB; first mismatch at byte 98,305).
- **Flusher** (`pipeline.Flusher`): uploads only complete blocks with bounded parallelism
  (`cache.flush_concurrency`, default 8); content-addressed idempotent PUTs; transient
  errors retried with backoff, permanent failures leave blocks dirty for commit-time
  retry. Snapshots carry a mutation generation — rewrites during upload are detected and
  the newer bytes re-enqueue (object store converges to newest content). Tail blocks wait
  for the commit step (T3-02).
- **Journal seam:** flushers report successful PUTs through an optional `Journal`
  interface; T3-03 provides the SQLite implementation.
- COMMIT (NFS fsync) is a protocol no-op in go-nfs v0.0.4 — durability is driven by the
  flusher cadence plus the commit policy, never by client fsync.
- **Manifest commit (T3-02, ADR-015):** `Committer.Commit` freezes a consistent view of
  the session, composes each logical block from uploaded keys / staged bytes merged with
  their committed remainder / untouched base blocks (truncate-shrink materializes cut
  straddling blocks; extension holes become dense zero blocks), validates, and PUTs
  manifest version+1 with an optimistic read-confirm-rebase CAS loop. Sessions stay live:
  writes after the freeze belong to the next commit, and committed blocks flip to
  uploaded state so idle re-commits are no-ops.
- **Superseded-block GC (T3-02):** keys dropped by a commit go to `pipeline.GC`, which
  deletes asynchronously after a grace window (`cache.gc_grace_seconds`, default 300 s —
  in-flight readers may still hold the old manifest) and a final RefChecker consult so
  content shared across files survives (blocks are content-addressed). A nil RefChecker
  retains everything; orphans and crash debris are backstopped by the T3-03 mount sweep.
- **CDC commits (T5-03, ADR-019):** `Committer.CommitCDC` (armed by `EnableCDC`;
  daemon still uses v1 `Commit`) cuts v2 manifests: spans covering staged ranges
  (plus shrink straddles, extension tails, and shrink-then-regrow discard zones)
  are assembled via spill-dir temp files (bounded RAM, crash-swept with staging),
  cut with `fastcdc-v1.0.0` (`internal/chunker`, pooled buffers, synchronous
  per-chunk upload), and uploaded only when HEAD misses; clean spans reuse base
  chunks verbatim (POSIX has no inserts, so offsets never shift). Base reuse and
  clean-hole reads are gated below the frozen truncate low-water mark (v1
  reuses across it — see T5-D1); staged zero-prefixes over existing data require
  the backfill hook (same discipline as v1 partial overwrites), enforced loudly
  at compose time. Sessions from `Staging.OpenCDC` report no `CompleteBlocks`,
  so the flusher never uploads fixed staging blocks for them (orphan keys).
  Write-during-compose aborts the attempt for a bounded retry (CAS-style).
- **Transport wiring (T3-04, ADR-017):** mutable state lives in `internal/vfs/writes`
  (path-keyed registry shared by NFS and FUSE). NFS (`internal/vfs/nfs`) wraps it
  with billy handles (stateless per-RPC views — go-nfs opens a fresh handle per
  WRITE). FUSE (`internal/vfs`) maps Create/Write/SetAttr/Unlink/… onto the same
  registry and additionally commits on flush/fsync/close. Created files register
  in tree/meta instantly. Commits are sweeper-driven (500 ms tick: idle ≥3 s or
  dirty ≥5 s); complete blocks upload continuously via the flusher; `Flush`/
  `Sync` force drain+commit. Partial overwrites backfill their block's committed
  prefix below the truncate low-water mark. Overlay reads resume at `off+total`
  after partial staged fills. AppleDouble/`.DS_Store` traffic is sunk.
  billy.Change (NFS): Chmod acks, Chtimes refreshes local mtime only, chown refuses.
  Kernel reads of a dirty path use an overlay reader so a missing first manifest
  is not mapped to NFS3ERR_ACCESS. `ospacefsd -nfs-soft` opts the Darwin mount
  into bounded retries (`soft,timeo=50,retrans=2`) so a kill -9 returns an
  error instead of wedging the client; default mounts stay hard. Hybrid defaults:
  `-transport` empty ⇒ `nfs` on darwin, `fuse` on linux.

### 5.3 Crash recovery

On mount start (implemented T3-03, ADR-016 — `pipeline.Recover`, wired into
`ospacefsd` before space load):

1. Journal replay/clean: stage_block entries newer than their file's last
   manifest_commit count as interrupted writes; all processed entries are cleared.
   Nothing is ever *replayed* — block PUTs are idempotent and manifest commits atomic,
   so recovery only classifies evidence and discards it.
2. Sweep: every staging spill file under `staging/spaces/<space>` is stale at mount
   time (no sessions exist while the daemon starts) and is removed wholesale.
3. Orphan scan (throttled): block objects not referenced by any current manifest are
   deleted, bounded per sweep (`MaxOrphanDeletes`, default 1000) with leftovers deferred
   to the next mount.

The runtime journal is fed by the flusher through `GroupJournal`: entries are acked
from RAM (POSIX durability contract) and drained to SQLite in one transaction every
~5 ms / 64 KiB; `Flush()` forces a synchronous drain for fsync-class callers. Losing
unflushed entries on a crash only defers orphan detection to the next sweep. Between
mounts, the runtime GC (grace window + RefChecker, ADR-015) reclaims superseded blocks;
the mount-time orphan scan is the backstop for crash debris and anything the runtime
GC deferred or leaked.

### 5.4 Eviction

- Target cache budget from config (bytes). Background evictor wakes on threshold breach:
  evict lowest `last_access` first, whole blocks, skipping blocks pinned by open handles
  or dirty staging. Sparse files are punched (`F_PUNCHHOLE`/`fallocate(FALLOC_FL_PUNCH_HOLE)`).

### 5.5 Attribute caching

`getattr` storms are throttled with per-inode TTL (default 1s, config up to 5s).
Mutating ops invalidate immediately.

## 6. Platform notes

| | Linux | macOS |
|---|---|---|
| Driver | `/dev/fuse` via jacobsa/fuse (RW via shared ADR-017 write registry) | Loopback NFSv3 served by ospacefsd (`willscott/go-nfs`) |
| Install | `fuse3` pkg (distro) | none |
| Mount/unmount | fusermount-style, in-process; non-root | `/sbin/mount` + `diskutil unmount`, both non-root |
| Known caveats | tune `max_readahead`/`max_write` mount options; FUSE also commits on flush/fsync/close (in addition to the idle sweeper) | NFSv3 semantics: no xattrs (no Finder tags — AppleDouble companions are sunk, ADR-017), actimeo-governed attr freshness, use `locallocks` for POSIX locks when writing; modes/owners not persisted (Chmod acks, chown EPERM); empty dirs are session-local |

## 7. Performance engineering notes

- All hot-path buffers pooled (`sync.Pool`); zero-copy slicing between kernel reads and cache.
- Readahead window adaptive: 1→8 blocks based on observed sequential ratio.
- Flusher concurrency configurable; default 8 parallel PUTs.
- Metrics (M4): `GET /v1/status` exposes cache hit/miss/evict/bytes/budget; `pprof` on
  localhost admin port. Prometheus `/metrics` deferred.

## 8. Testing strategy

- **Unit:** chunk math, manifest codec, LRU, journal replay, fscore tree ops (no I/O).
- **Integration (tag `integration`):** real Cloudflare R2 via env creds (ADR-011); store adapter CRUD +
  range correctness; fscore against memory store.
- **Manual/FUSE demos:** scripts under `deploy/dev/` seed data and run scripted
  `ls/cat/dd/mpv` flows on real mounts (macOS + Linux instructions).
- **Perf harness (M4):** `fio` profiles (seq 1M, rand 4K, rand 1M) recorded in CI artifacts.

## 9. Open questions

- License choice (MIT vs Apache-2.0) — T0-01.

**Resolved:** module path is `github.com/tejaswankalluri/open-spacefs` (repo:
https://github.com/tejaswankalluri/open-spacefs).
