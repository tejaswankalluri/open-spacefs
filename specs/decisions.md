# Decisions — Architecture Decision Records

> One ADR per non-obvious choice (spec.md Golden Rule 3). Accepted ADRs are immutable;
> supersede with a new ADR. Format: Status / Date / Context / Decision / Consequences.

---

## ADR-001: Implementation language is Go

**Status:** Accepted · **Date:** 2026-08-24

**Context:** SpaceFS-style VFS daemons are I/O-bound (S3 RTTs dominate); candidates were
Go, Rust, C++. Precedents: gcsfuse, rclone mount, goofys are Go and production-proven.

**Decision:** Build v1 in Go ≥ 1.23.

**Consequences:** Fast iteration, goroutines fit parallel chunk fetch/upload, single static
binary, CGO-free build possible. GC jitter possible on p99.9 — mitigated by pooled buffers.
Hot-path packages (`cache`, `pipeline`) stay isolated so a future Rust rewrite of those
components wouldn't ripple through the codebase.

## ADR-002: FUSE binding is `jacobsa/fuse`

**Status:** Accepted · **Date:** 2026-08-24

**Context:** `bazil.org/fuse` dormant since 2023; `jacobsa/fuse` actively maintained
(powers gcsfuse v3), pure-Go protocol implementation.

**Decision:** Use `jacobsa/fuse`; talk to `/dev/fuse` directly on Linux (no libfuse C dep).

**Consequences:** Battle-tested kernel protocol handling; no cgo. API is lower-level than
bazil — mitigated by keeping `internal/vfs` thin and pushing logic into `fscore`.

## ADR-003: macOS mounting via FUSE-T by default

**Status:** Accepted · **Date:** 2026-08-24

**Context:** macFUSE requires a kext + Recovery-mode approval — bad distribution story.
FUSE-T is kext-less (local NFS server), brew-installable, actively maintained.

**Decision:** Default macOS driver is FUSE-T; support macFUSE as optional fallback.
Platform quirks quarantined in `internal/vfs`.

**Consequences:** No kext approval prompts; NFS semantics may differ on edge ops
(xattrs, mmap-heavy apps) — accepted for v1, workarounds live in vfs layer only.

## ADR-004: Fixed 4 MiB blocks; FastCDC deferred

**Status:** Accepted · **Date:** 2026-08-24

**Context:** Content-defined chunking pays off mainly with dedup, which is post-v1.

**Decision:** Fixed 4 MiB blocks (configurable) in v1. FastCDC deferred to Phase 2.

**Consequences:** Simple chunk math, predictable manifests. Re-chunking later invalidates
existing manifests → migration tool will be needed when CDC lands.

## ADR-005: Content-addressed block layout + manifest CAS

**Status:** Accepted · **Date:** 2026-08-24

**Context:** S3 objects are immutable; random-write into a large object is impossible.

**Decision:** Blocks stored as `spaces/{space}/blocks/{sha256}`; per-file manifest at
`spaces/{space}/files/{uuid}.manifest.json` is the source of truth, updated atomically
by version CAS. Superseded blocks GC'd asynchronously.

**Consequences:** Idempotent uploads/retries, dedup-ready, safe concurrent uploaders.
Cost: manifest indirection on every open, orphan-sweep complexity (handled by journal +
mount-time sweep).

## ADR-006: v1 is standalone direct-to-S3; control plane deferred

**Status:** Accepted · **Date:** 2026-08-24

**Context:** Multi-user sync/locks need Postgres/Redis/gRPC control plane — long lead time.

**Decision:** v1 daemon talks directly to object storage with local credentials.
`internal/control` gRPC client stub exists from M0 so the seam is real but inert.
Cross-client pre-upload visibility explicitly out of v1 scope.

**Consequences:** Fastest path to working product; single-user semantics until M5.
Manifest-level last-writer-wins until distributed locks exist.

## ADR-007: Local metadata in SQLite via `modernc.org/sqlite`

**Status:** Accepted · **Date:** 2026-08-24

**Context:** Need local tree/block-index/LRU/journal storage. CGO (`mattn/go-sqlite3`)
complicates cross-compilation.

**Decision:** SQLite in WAL mode via the pure-Go driver.

**Consequences:** CGO-free builds, trivial cross-platform release artifacts. Pure-Go driver
is somewhat slower than mattn under heavy write contention — acceptable for metadata-scale
workloads; WAL + single-writer discipline applies.

## ADR-008: Dev storage backend is Dockerized MinIO

**Status:** Accepted · **Date:** 2026-08-24

**Context:** Need S3-API-compatible dev target without cloud costs or creds sprawl.

**Decision:** docker-compose MinIO + seed scripts under `deploy/dev/`; all integration
tests run against it (tag `integration`). Real R2/S3 verified once before releases via config swap.

**Consequences:** Free/fast iteration; identical API surface to prod targets.

## ADR-009: Naming — repo/module/binaries

**Status:** Accepted · **Date:** 2026-08-24

**Context:** Upstream product "SpaceFS" exists commercially; we need distinct naming.

**Decision:** Repo/module `github.com/tejaswankalluri/open-spacefs`; binaries `ospacefsd`
(daemon) and `ospacefs` (CLI); display name "Open-SpaceFS".

**Consequences:** No collision with spacefs.com branding; binary names short and unambiguous.
