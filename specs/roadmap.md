# Roadmap

> Status legend: ⬜ not started · 🟨 in progress · ✅ done
> **Current milestone: M6 — Storage v3 (ADR-020)**; M5 chunker landed, remainder superseded (M4 closed 2026-08-29; open items: T0-08/T1-D2/T2-D2 deferred)

---

## M0 — Project Scaffold 🟨

**Goal:** a buildable, tested, linted skeleton with dev infrastructure ready.

Deliverables:
- Monorepo scaffold per `architecture.md` §3 (packages compile, no behavior yet)
- `ospacefsd` / `ospacefs` binaries that start, log via slog, load YAML config, exit cleanly
- Makefile: `build`, `test`, `test-integration`, `lint`, `check-storage`, `clean`
- `.env`-based R2 credential loading + storage connectivity smoke check
- CI: build + test + lint on push/PR
- `store.Backend` interface + memory adapter + S3 adapter (with integration tests)

Exit demo: `make build && ./bin/ospacefsd --version` runs;
S3 adapter integration test passes against real R2 (ADR-011).

## M1 — Read-Only Virtual Drive ✅

**Goal:** mount a space read-only; directory tree and file reads stream from object storage.

Deliverables:
- Manifest schema + codec (`proto/`)
- SQLite meta layer: migrations, file-tree CRUD
- fscore inode/path resolution, attribute policy
- vfs mount/unmount lifecycle — macOS via loopback NFS (ADR-012), Linux via FUSE
- getattr / readdir / open / read wired to store Range GETs (no cache yet)
- Attribute TTL caching
- Integration test mounting in CI (Linux) + manual demo scripts

Exit demo: seed the R2 dev bucket with a synthetic tree incl. one ≥10 MB file; `ls -R` instant,
`cat`/`dd` reads correct ranges; works on both OSes.

## M2 — Sparse Cache & Streaming Performance ✅

**Goal:** production-feel read path: sparse block cache, LRU eviction, readahead.

Deliverables:
- Sparse-file cache + presence bitmap + LRU + singleflight dedupe
- Sequential readahead (adaptive window)
- Eviction honoring pinned/dirty blocks; hole-punching
- Benchmarks vs M1 baseline

Exit demo: scrub a 10 GB video in mpv/VLC — cold seeks land < ~150 ms after first touch;
replay achieves >90% cache hit rate; eviction keeps cache under budget.
→ **Met 2026-08-25 at 320 MiB scale** (specs/benchmarks/M2-baseline.md): warm replay
100% hit rate, rand-1M p95 = 110 ms, budget enforced; 10 GiB leg deferred to T2-D2
(R2 free-tier storage cap).

## M3 — Write Path & Crash Safety ✅

**Goal:** full POSIX-ish write support with pipelined uploads and crash recovery.

Deliverables:
- create/write/truncate/rename/unlink/fsync semantics
- Dirty-block staging + bounded parallel flusher
- Manifest versioning with CAS + async GC of superseded blocks
- Intent journal + recovery sweep on mount

Exit demo: copy a 5 GB file into the drive while playing its head locally (pre-upload access);
`kill -9` mid-write then remount → clean state, no corruption.
→ **Met 2026-08-28 at 96 MiB + 24 MiB crash stream** (`deploy/dev/demo-write.sh`,
space `m3demo`): pre-upload sha over a streamed copy, kill -9 remount with
recovery sweep, space left empty. 5 GB roadmap bar does not fit the 10 GB
free tier (same honest reduction as M2's 10 GiB → T2-D2).

## M4 — CLI Product Surface & Observability ✅

**Goal:** `ospacefs` is the only tool users touch. It configures storage, discovers
spaces, and mounts/manages drives by supervising background `ospacefsd` processes —
users never invoke the daemon directly (ADR-013 / ADR-018).

Deliverables:
- Extensible command framework (Kong): consistent help/flags, scriptable `--json`,
  stable exit codes
- `ospacefs config` — set/get S3 credentials, endpoint, bucket, cache budget (persisted at
  `~/.config/open-spacefs/config.yaml`, mode 0600; `SPACEFS_*` env overrides still win);
  `config verify` connectivity probe (absorbs `check-storage`)
- `ospacefs spaces list` — enumerate spaces in the configured bucket/prefix
- `ospacefs mount <space> [--at DIR]` — spawn + supervise a detached ospacefsd, wait until
  the mount is live; default mountpoint `~/OpenSpaceFS/<space>`; duplicate-mount guard and
  stale/poisoned-mountpoint recovery; `ospacefs logs [space]` tails the daemon log
- `ospacefs unmount <space|dir>` — graceful stop, clean unmount, registry cleanup
- `ospacefs status` — mounted spaces, daemon PID/liveness, cache stats (hits/budget),
  version; backed by localhost HTTP admin (`/readyz`, `/v1/status`, pprof; Prometheus deferred)
- `ospacefs cache clear [--space]` / `cache stats`
- Tuning notes (attr TTLs, readahead, flusher concurrency) vs the M2 baseline

Exit demo: from a clean checkout, using ONLY `ospacefs`: configure creds → list spaces →
mount `m2bench` → read/hash a seeded file → `status` shows live cache stats → `unmount`
leaves zero processes and no mount-table residue.
→ **Met 2026-08-29** via `deploy/dev/demo-cli.sh` (space `m2bench`).

## M5 — FastCDC Chunking & File Dedup (per-space) ⬜

**Goal:** replace fixed 4 MiB blocks with content-defined chunking so edits
resync (small changes reuse most chunks) and identical content dedups across
files **within a space**, with a whole-file identity hash alongside per-chunk
hashes. Cross-space dedup is explicitly out (needs a store-layout
restructure — deferred, see Non-goals). Standalone only — no control-plane
dependency. Supersedes ADR-004 (fixed blocks); ADR-005 layout unchanged.

**Background / constraints:**
- v1 (M1–M4): fixed `block_size` (default 4 MiB), `off = idx × block_size`,
  per-space keys `spaces/{space}/blocks/{sha256}`, manifest v1 (`block_size`,
  sequential `idx/len`). Cache sparse layout, committer math, eviction, and GC
  (`SpaceRefs`, space-scoped orphan sweep) all assume fixed geometry.
- ADR-004 already promised a migration tool when CDC lands — M5 delivers it.

**Deliverables:**

- Chunker: `PlakarKorp/go-cdc-chunkers` pinned to versioned algo
  `fastcdc-v1.0.0` via `NewChunkerBuffer` (caller-pooled buffers) — **decided
  by eval** (64–128 MiB corpora at 1/4/16 MiB: avg chunk ≈ target on every
  corpus, 1-byte prepend/mid-insert reuse 93%+, byte-exact reassembly,
  deterministic, race-clean, `CGO_ENABLED=0` build green). Rejected:
  `kalbasit/fastcdc` (avg ~2–3× over target with max-outs, resync 28–72% —
  fails the exit bar; normalization sweep 0–3 had no effect) and in-house
  FastCDC (no reason: chunking already ≫ R2 bandwidth). Record as ADR with
  ADR-004 supersede. Params `target/min/max` (default 4/1/16 MiB, all
  configurable); manifest records the exact algo string (legacy `fastcdc`
  cuts differently at identical params — never use the unversioned name).
  Chunk bytes are always copied out before async flusher PUT (`Next`
  invalidates prior slices).
- Manifest v2 (additive, backward-compatible read):
  - `chunking: { algo: "fastcdc-v1.0.0", target, min, max }`, per-chunk
    `{ idx, off, key, len }` with explicit byte offsets (no `idx × size` math);
  - `chunk_hash: "sha256"` (unchanged — existing blocks stay valid),
    `file_hash: "blake3-<hex>"` whole-file identity complementing chunk keys;
  - v1 manifests remain readable (dual-read); all new commits write v2.
  - `proto.Validate` enforces contiguity via `off/len`, exact size sum.
- Block store layout **unchanged**: per-space keys
  `spaces/{space}/blocks/{sha256}`. Dedup converges within a space (duplicate
  file / re-uploaded content → same keys, PUT skipped on HEAD/exists hit).
  No key migration: re-chunked-but-identical bytes keep identical keys.
- Write path (pipeline): CDC cut on staged bytes (boundary resync on edit, not
  full re-chunk); flusher stays idempotent-PUT; committer composes variable
  chunks, merges staged/unchanged ranges, keeps freeze-snapshot + optimistic
  CAS + grace-window GC semantics from ADR-015.
- Read path (cache/fscore): offset-based sparse serving (`ReadRange` by
  chunk `off/len`, not `idx × bs`); SQLite migration adds chunk `off` (+ file
  hash) columns; LRU/eviction account variable lengths; readahead window
  expressed in bytes with a block-count cap.
- GC + recovery: per-space `SpaceRefs` + space-scoped orphan sweep stay as-is
  (still bounded per sweep); only the geometry assumption changes, not the
  scope. Journal ops unchanged (keys only, no geometry).
- CLI + observability: `ospacefs status` / `GET /v1/status` report
  logical-vs-stored bytes + dedup ratio + shared-chunk counts;
  `ospacefs config` gains `cache.chunker_{target,min,max}` knobs;
  tuning notes vs the M2 baseline in `specs/benchmarks/M5-dedup.md`.
- Migration tooling: offline `ospacefs migrate --space S [--dry-run]`
  re-chunks v1 → v2 idempotently (same content → same keys, no re-upload on
  rerun — only new-boundary chunks upload); dead fixed-blocks GC'd after
  grace; rollback = old manifests untouched until commit confirms.

**Non-goals (stay out of M5):** control plane (Postgres/Redis/gRPC), packaging,
metadata-heavy inline-small-file work, E2E encryption (store seam untouched),
Windows backend, chunk-encryption or erasure coding, **cross-space / global
dedup** (needs block-store layout restructure: global key namespace +
cross-space RefChecker/sweep — deferred to a later milestone).

Exit demo: on free-tier-safe corpora (≤ ~500 MiB total, single space):
duplicate a ~100 MiB image to a second path in the same space → stored bytes
≈ 1× (second PUT skips on exists); insert 1 byte at offset 0 of a ~100 MiB
file → new version reuses >90% chunk keys (vs ~0% under fixed 4 MiB shift);
`file_hash` (blake3) verifies on read-back; remount reads byte-exact; shared
blocks survive GC after deleting one copy (RefChecker + sweep proof);
`demo-dedup.sh` prints `PASS: M5 exit demo complete`, space left clean.

## Phase 2 (remaining, deferred) ⬜

- **M6 Control plane:** Go gRPC server, Postgres metadata authority, Redis distributed
  locks + watch streams; daemon switches manifest source to control plane.
- **M7 Packaging & distribution:** Homebrew formula/cask, .deb/.rpm, launchd agent +
  systemd user unit, signed binaries.
- **Metadata-heavy dev-tree workloads:** make `npm i`, `cargo build`, and similar
  bursty creators of tens of thousands of tiny files (caches, registries, toolchains)
  first-class citizens. Builds on M3's journal + snapshot foundation:
  - inline small files (≤64 KiB) directly in packed-index entries — no per-file
    block/manifest objects for the long tail
  - batched commit sessions tuned for metadata bursts; atomic multi-op commit records
    via the journal (directory renames, mass create/unlink never half-land)
  - in-process presence memo replacing per-RPC SQLite lookups (documented
    single-daemon-per-space assumption)
  - per-directory lazy loading for 100k+-file trees; local-snapshot remounts that skip
    the network entirely when epoch is unchanged
  - documented scratch-dir guidance (`cargo target/`, `node_modules/.cache` stay local)
  - snapshot schema upgrades for large trees (pattern-proven by Spacedrive's library
    design): dedicated directory-path table instead of per-entry path strings,
    precomputed aggregate columns (size/count), O(1) hierarchy closure queries
  Success bar: builds running inside a mounted tree complete atomically and survive
  `kill -9`; mounting a 50k-file space takes < ~2 s; metadata throughput within an
  order of magnitude of local NVMe.
- **Deferred tracks (not M5):** cross-space/global dedup (store-layout restructure);
  E2E encryption at the store seam; Windows backend.

---

## Scope guardrails

Anything outside a milestone's deliverables is out of scope until an ADR amends the roadmap.
Phase 2 items must not leak v1 dependencies (e.g., no hard dependency on Postgres/Redis).
