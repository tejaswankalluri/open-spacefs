# Roadmap

> Status legend: ⬜ not started · 🟨 in progress · ✅ done
> **Current milestone: M4 — CLI Product Surface & Observability** (open items: T0-08/T1-D2/T2-D2 deferred)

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

## M4 — CLI Product Surface & Observability 🟨

**Goal:** `ospacefs` is the only tool users touch. It configures storage, discovers
spaces, and mounts/manages drives by supervising background `ospacefsd` processes —
users never invoke the daemon directly (ADR-013).

Deliverables:
- Extensible command framework: subcommand registry so new commands plug in without core
  changes; consistent help/flags, scriptable `--json` output, stable exit codes
- `ospacefs config` — set/get S3 credentials, endpoint, bucket, cache budget (persisted at
  `~/.config/open-spacefs/config.yaml`, mode 0600; `SPACEFS_*` env overrides still win);
  `config verify` connectivity probe (absorbs `check-storage`)
- `ospacefs spaces list` — enumerate spaces in the configured bucket/prefix
- `ospacefs mount <space> [--at DIR]` — spawn + supervise a detached ospacefsd, wait until
  the mount is live; default mountpoint `~/OpenSpaceFS/<space>`; duplicate-mount guard and
  stale/poisoned-mountpoint recovery; `ospacefs logs [space]` tails the daemon log
- `ospacefs unmount <space|dir>` — graceful stop, clean unmount, registry cleanup
- `ospacefs status` — mounted spaces, daemon PID/liveness, cache stats (hits/budget),
  version; backed by a local status channel on the daemon (localhost HTTP or Unix socket)
  that also serves Prometheus metrics + pprof admin port
- `ospacefs cache clear [--space]`
- Tuning pass (attr TTLs, readahead window, flusher concurrency) + benchmark re-run vs
  the M2 baseline

Exit demo: from a clean checkout, using ONLY `ospacefs`: configure creds → list spaces →
mount `m2bench` → read/hash a seeded file → `status` shows live cache stats → `unmount`
leaves zero processes and no mount-table residue.

## Phase 2 (deferred) ⬜

- **M5 Control plane:** Go gRPC server, Postgres metadata authority, Redis distributed
  locks + watch streams; daemon switches manifest source to control plane.
- **M6 Packaging & distribution:** Homebrew formula/cask, .deb/.rpm, launchd agent +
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
- FastCDC chunking + cross-file/cross-space dedup keyed on content-addressed
  identities (BLAKE3-class hashing of whole files, complementing per-block sha256);
  E2E encryption at the store seam; Windows backend.

---

## Scope guardrails

Anything outside a milestone's deliverables is out of scope until an ADR amends the roadmap.
Phase 2 items must not leak v1 dependencies (e.g., no hard dependency on Postgres/Redis).
