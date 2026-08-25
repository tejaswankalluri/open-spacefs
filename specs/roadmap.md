# Roadmap

> Status legend: ⬜ not started · 🟨 in progress · ✅ done
> **Current milestone: M3 — Write Path & Crash Safety** (open items: T0-08/T1-D2/T2-D2 deferred)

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

## M3 — Write Path & Crash Safety ⬜

**Goal:** full POSIX-ish write support with pipelined uploads and crash recovery.

Deliverables:
- create/write/truncate/rename/unlink/fsync semantics
- Dirty-block staging + bounded parallel flusher
- Manifest versioning with CAS + async GC of superseded blocks
- Intent journal + recovery sweep on mount

Exit demo: copy a 5 GB file into the drive while playing its head locally (pre-upload access);
`kill -9` mid-write then remount → clean state, no corruption.

## M4 — CLI Polish & Observability ⬜

**Goal:** daily-drivable tooling and introspection.

Deliverables:
- CLI: `mount/unmount/status/cache clear/config validate`
- Prometheus metrics endpoint, pprof admin port
- fio benchmark harness + recorded baselines
- Tuning pass (attr TTLs, readahead, flusher concurrency)

Exit demo: `ospacefs status` shows live metrics; benchmark report committed.

## Phase 2 (deferred) ⬜

- **M5 Control plane:** Go gRPC server, Postgres metadata authority, Redis distributed
  locks + watch streams; daemon switches manifest source to control plane.
- **M6 Packaging & distribution:** Homebrew formula/cask, .deb/.rpm, launchd agent +
  systemd user unit, signed binaries.
- FastCDC chunking + cross-file dedup; E2E encryption at the store seam; Windows backend.

---

## Scope guardrails

Anything outside a milestone's deliverables is out of scope until an ADR amends the roadmap.
Phase 2 items must not leak v1 dependencies (e.g., no hard dependency on Postgres/Redis).
