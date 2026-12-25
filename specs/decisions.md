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

**Status:** Superseded by [ADR-011](#adr-011-devtest-storage-is-real-cloudflare-r2) · **Date:** 2026-08-24

**Context:** Need S3-API-compatible dev target without cloud costs or creds sprawl.

**Decision:** ~~docker-compose MinIO + seed scripts under `deploy/dev/`~~ — see ADR-011.

## ADR-011: Dev/test storage is real Cloudflare R2

**Status:** Accepted (supersedes ADR-008) · **Date:** 2026-08-24

**Context:** Docker is not installed on the primary dev machine; user declined a local
container runtime (Colima) after evaluating options and prefers to provide real
Cloudflare R2 credentials instead.

**Decision:** Development and integration tests run against a real R2 bucket.
Credentials come from `.env` (gitignored) loaded by config; unit tests always use the
in-memory store backend so no creds are needed for `make test`. Integration tests
(tag `integration`) are gated on env presence and skip cleanly when unset.
A dedicated dev bucket/prefix is used; tests only touch keys under their own prefix.

**Consequences:** No VM/Docker dependency at all; integration tests exercise the exact
production API from day one. Costs: R2 has no egress fees; storage for test fixtures is
negligible but must be cleaned up (tests delete their prefix). Requires network access
for integration runs; CI needs secrets injected (deferred until repo CI is set up).

## ADR-009: Naming — repo/module/binaries

**Status:** Accepted · **Date:** 2026-08-24

**Context:** Upstream product "SpaceFS" exists commercially; we need distinct naming.

**Decision:** Repo/module `github.com/tejaswankalluri/open-spacefs`; binaries `ospacefsd`
(daemon) and `ospacefs` (CLI); display name "Open-SpaceFS".

**Consequences:** No collision with spacefs.com branding; binary names short and unambiguous.

## ADR-010: License is Apache-2.0

**Status:** Accepted · **Date:** 2026-08-24

**Context:** T0-01 required choosing between permissive licenses. Research findings:
MIT is silent on patents (no explicit grant, no retaliation clause) — a friction point in
enterprise OSS intake reviews; Apache-2.0 is the settled default for infrastructure/systems
software (Kubernetes, Envoy, gcsfuse) and adds an explicit trademark carve-out (§6), which
matters given the deliberate naming distance from spacefs.com (ADR-009). MIT's only real
advantages are brevity and GPLv2 compatibility, neither relevant here.

**Decision:** License Open-SpaceFS under Apache-2.0. Ship canonical `LICENSE` text,
a `NOTICE` file ("The Open-SpaceFS Authors"), no per-file license headers.
Contributions will use DCO (`Signed-off-by`) rather than a CLA when external
contributors arrive.

**Consequences:** Downstream gets patent grant protection; redistributors must preserve
NOTICE and mark changes. Apache-2.0 is GPL v3-compatible but not GPLv2-compatible —
acceptable; no GPLv2-only embedding anticipated.
# ADR-012: macOS transport is loopback NFS via willscott/go-nfs

**Status:** Accepted · **Date:** 2026-08-25
**Supersedes:** the macOS half of ADR-003 (FUSE-T default); Linux keeps jacobsa/fuse

## Context

ISSUE-001 proved jacobsa/fuse ↔ FUSE-T 1.2.7 (closed-source `go-nfsv4`) cannot mount on
this machine, with two distinct failure modes (silent death; false-success SMB backend).
Isolation testing exonerated Open-SpaceFS code. Separately, a full validation of
`willscott/go-nfs` v0.0.4 passed every check against the macOS kernel NFS client,
including non-root mounting (`specs/research/2026-08-25-go-nfs-validation.md`).

Because FUSE-T's mechanism *is* an internal NFS bridge, direct loopback NFS removes hops
rather than adding them: equal-or-better performance is structural, not aspirational.

## Decision

On macOS, `ospacefsd` exposes spaces by serving NFSv3 itself with `willscott/go-nfs`
over a random loopback TCP port and then invoking `/sbin/mount` with explicit
`port=`/`mountport=` options (non-root). On Linux, mounting remains FUSE via
jacobsa (`internal/vfs`, unchanged). Selection: `-transport nfs|fuse`, defaulting to
`nfs` on darwin and `fuse` on linux.

The FS logic stays in `fscore`; the new `internal/vfs/nfs` package adapts it to
`billy.Filesystem`. Read-only enforcement moves from mount flags into the adapter
(NFSv3 has no read-only export flag we control) — mutating methods return EROFS.

## Consequences

+ No kexts, no third-party installers, no closed-source binaries in the data path
+ Works today on macOS 15.x; known go-nfs/macOS-26.4 handshake issues (TigerFS #34)
  must be re-verified when we target 26+
− NFSv3 semantics: no xattrs (Finder tags absent), TTL-based coherence via client
  actimeo, locking via locallocks — acceptable for v1 media/AI workloads
− Mount/unmount lifecycle is now ours to orchestrate (exec + wait + diskutil fallback)
− Poisoned-mountpoint failure mode documented; scripts/tests must use fresh dirs

## Reversibility

`internal/vfs` keeps both transports behind the daemon wiring; nothing in
`fscore/meta/cache/pipeline/store` knows which transport is active.

---

## ADR-013: CLI-managed daemon — `ospacefs` is the sole user surface

**Date:** 2026-08-25 · **Status:** accepted

### Context

Until M3, driving Open-SpaceFS means hand-running `ospacefsd -mount <dir> -space <s>`
and managing PIDs, mountpoints, and shutdown manually. That is untenable for daily use,
unfriendly to non-terminal users, and awkward for M6 packaging (launchd/systemd units
want a supervised, restartable model). Users think in terms of one tool.

### Decision

`ospacefs` becomes the only documented user interface. The CLI owns:

- configuration storage (`~/.config/open-spacefs/config.yaml`, 0600; env overrides win)
- space discovery against the configured bucket
- daemon lifecycle: spawning detached `ospacefsd` children, a local PID/state registry,
  wait-for-mount readiness, duplicate-mount guards, stale-state recovery, graceful stop
- introspection via a local status channel on the daemon (localhost HTTP or Unix socket;
  exact mechanism chosen at implementation), which also serves Prometheus metrics/pprof

The command layer uses an extensible subcommand registry so future commands (cache,
sync, snapshot, …) plug in without core changes. `ospacefsd` keeps its current flags for
development/debugging but is no longer documented as user-facing.

### Consequences

+ One learning surface; scriptable (`--json`, stable exit codes); natural fit for M6
  launchd/systemd integration (CLI re-execs/monitors the daemon)
+ Registry enables crash detection and self-healing mounts
− CLI grows real responsibilities (process supervision, registry hygiene) — new failure
  modes to test
− Daemon needs a controlled local status endpoint (authz trivial: loopback + uid)
− Breaking change for existing docs/scripts that invoke the daemon directly

### Reversibility

Daemon flags and behavior are unchanged; the CLI is a supervision layer over the same
exec boundary. Reverting means documenting direct daemon use again — no data-format or
wire changes involved.

---

## ADR-014: Write staging — path-keyed sessions, RAM pool + spill dir, generation-guarded flusher

**Date:** 2026-08-25 · **Status:** accepted

### Context

M3 introduces the write path (architecture §5.2). The go-nfs write-op probe
(specs/research/2026-08-25-go-nfs-write-validation.md) proved the transport opens and
closes a fresh billy.File per kernel WRITE RPC and never reports application close/fsync,
so writable state cannot live in file-handle objects and durability signals must be
daemon-internal. Staged bytes need a home before their manifest commit (T3-02), bounded
memory, and safety against rewrites racing uploads.

### Decision

`internal/pipeline` owns all dirty state:

1. **Sessions are keyed by (space, uuid), never by OS handle.** Transports look sessions
   up through a registry (`Staging.Open/Lookup`) per RPC — the write-path mirror of the
   read path's `readerCache`.
2. **Two-tier storage for staged bytes.** A daemon-wide RAM pool (default 256 MiB,
   config `cache.staging_pool_bytes`) holds block buffers; on overflow, whole blocks spill
   oldest-index-first to `<cache.dir>/staging/spaces/{space}/{uuid}.staging`, one sparse
   file per session with block i at offset i×block_size — same layout discipline as the
   read cache (§4.4). Spill files are process-local and never authoritative: recovery
   discards uncommitted staging (T3-03 sweep).
3. **Blocks are dense buffers with implicit zero holes** — an unwritten prefix inside a
   written block reads as zeros, matching POSIX sparse-write semantics without per-byte
   bitmaps.
4. **The flusher uploads only complete blocks**, bounded parallelism (default 8 workers,
   config `cache.flush_concurrency`), content-addressed idempotent PUTs, transient-error
   retry with backoff. Each snapshot carries the block's mutation generation; if a rewrite
   lands mid-upload the result is discarded and the newer bytes re-enqueue, so object
   storage converges to the newest content. Tail blocks upload at commit time (T3-02).
5. **Journal seam, minimal:** flushers notify an optional `Journal.StageBlock` interface;
   nil until T3-03 supplies the SQLite intent journal.

### Consequences

+ Writes work correctly under the handle-per-RPC transport; no close/fsync dependency
+ Memory bounded regardless of write volume; spill layout mirrors the proven cache design
+ Rewrite-during-upload races are detected by generations, not hoped away
− Pre-upload access of uploaded-but-uncommitted blocks costs a network GET back (v1
  trade-off; local retention could be revisited with profiles)
− Concurrent overwrite + upload does redundant PUTs (idempotent, rare)
− Staging spill files are lost on crash — acceptable: POSIX allows losing unflushed data,
  and T3-03's mount-time sweep makes this explicit

### Reversibility

Session API is internal; spill layout is disposable by design. Changing pool policy or
upload triggers touches only `internal/pipeline`.

---

## ADR-015: Manifest commit protocol — freeze-snapshot, optimistic version CAS, grace-window GC

**Date:** 2026-08-25 · **Status:** accepted

### Context

With staging landed (ADR-014), staged bytes must become visible as manifest
versions (architecture §4.2), and blocks a new version no longer references must
be reclaimed. Two constraints shape the design: object storage exposes no
conditional PUT through our `Backend` interface, and go-nfs gives the daemon no
close/fsync signal — applications may keep writing through a "commit".

### Decision

1. **Freeze-snapshot commits.** `Committer.Commit` captures a consistent
   FrozenView (size + per-block generation/key state) under the session lock,
   then composes against it. Writes landing after the freeze belong to the next
   commit; block bytes are clamped to the frozen extent (a concurrent append may
   leak into a block's bytes but never past its committed length). Sessions stay
   live across commits.
2. **Composition merges three sources per logical block:** uploaded keys still
   current at their frozen generation; staged bytes merged with whatever range
   of the *committed* block they do not cover; untouched blocks reused verbatim
   from the base manifest when lengths match. Truncate-shrink materializes cut
   straddling blocks from their committed prefix; extension holes materialize
   dense zero-filled blocks (content addressing dedupes repeated zeros).
3. **Optimistic CAS with rebase:** read remote → compose → PUT → confirm-read;
   on detected drift the loop rebases onto the newer remote (bounded 3 attempts).
   This is last-writer-wins at file level exactly as §4.2 prescribes for v1;
   it cannot detect a race that lands between our PUT and the confirm read —
   accepted under the single-daemon-per-space assumption. Upgrade path: ETag
   If-Match conditional PUT once Backend grows it.
4. **No-op commits are free:** if composition matches the stored manifest
   byte-for-byte at the block level, nothing is PUT and the version stands.
5. **Async GC with two safety valves** (`pipeline.GC`): superseded keys wait out
   a configurable grace window (default 300 s, `cache.gc_grace_seconds`) so
   in-flight readers holding the old manifest finish, then a final RefChecker
   consult skips deletion while any other file references the content
   (cross-file dedup is real since blocks are content-addressed). Nil RefChecker
   retains everything — leaking beats data loss; T3-03's mount-time orphan scan
   remains the backstop for both leaks and crash debris.

### Consequences

+ Commits are correct under continuous writes and never destroy concurrent
  writers' work when conflicts are detected
+ Shared content survives file edits; readers never race deletions
− Optimistic CAS has an undetectable clobber window without conditional PUTs
− Blocks orphaned by mid-commit rewrites are invisible to diff-based GC until
  the T3-03 mount sweep
− Zero-extension files pay one upload per distinct zero-run length (deduped by
  content hashing thereafter)

### Reversibility

Commit/GC logic is confined to `internal/pipeline`; manifests remain plain v1
documents. Swapping optimistic CAS for conditional PUTs later changes only the
committer's write step.

---

## ADR-016: Intent journal lives in local SQLite; RAM-acked group commit; mount-time recovery policy

**Date:** 2026-08-25 · **Status:** accepted

### Context

T3-03 needs crash safety for in-flight writes (architecture §5.3). The handoff
question was where the journal lives — local staging dir or object store — and how
entries reach it without taxing the hot write path. Constraints: object PUTs and
manifest commits are already atomic, so journaling can never be what prevents
corruption; its job is to make recovery *precise* and cheap, and to survive only
long enough for the next mount to classify leftovers.

### Decision

1. **Location: local SQLite** (`journal` table, migration v6), not the object store.
   The journal is daemon-private scratch, not cross-client state: other machines must
   never replay our intents (they reconcile through manifests alone). Object-store
   journaling would add a PUT before every upload batch and churn R2 free-tier storage;
   SQLite rides infrastructure that exists (ADR-007) and dies with the machine exactly
   when its usefulness does. Schema adds `space` alongside §4.3's sketch because file
   identity is per-space since migration v3.
2. **Group-commit batching** (`pipeline.GroupJournal`): entries are acked from RAM —
   per the POSIX contract, write()/fsync() acknowledgment does not promise journal
   durability — and drained as one SQLite transaction every ~5 ms or 64 KiB, whichever
   first. `Flush()` forces synchronous drain for fsync-class seams (T3-04). Losing
   unflushed entries on kill -9 can only defer orphan detection to the next sweep.
3. **Recovery is classification + cleanup, never replay**: stage_block entries newer
   than their file's manifest_commit ⇒ interrupted write (discard evidence, spill files
   die, idempotent block PUTs become orphans); otherwise completed. All processed
   entries are cleared. Staging spill files are wiped wholesale at mount because no
   sessions exist while the daemon starts. Orphan scan deletes unreferenced block
   objects bounded per sweep (default 1000) so a pathological bucket cannot hang the
   mount; leftovers wait for the next one.
4. **Journal ops are versioned strings with JSON payloads** (`stage_block {idx,key}`,
   `manifest_commit {version}`). Payload shape is advisory — op presence and ordering
   drive recovery — so adding fields never breaks older daemons.

### Consequences

+ Zero added latency on the write path; batching makes journaling ~free
+ Recovery is deterministic, bounded, and logged with counts (observability)
− Unflushed entries can be lost on crash (accepted: consequences are orphans only)
− Orphan cleanup may take multiple mounts under the deletion bound (acceptable;
  free-tier pressure makes runaway orphans implausible)

### Reversibility

Table and payloads are additive migrations; switching to an object-store journal later
would only serve cross-client coordination, which is explicitly control-plane scope
(Phase 2) where this design gets revisited anyway.

---

## ADR-017: NFS write-semantics wiring — path-keyed sessions, sweeper-driven commits, sunk AppleDouble traffic

**Date:** 2026-08-26 · **Status:** accepted

### Context

T3-04 connects the pipeline (ADR-014/015/016) to the transport seams identified by
the write-op probe. Hard constraints from that research: one billy.File per WRITE
RPC with no close/fsync signal; go-nfs Lstats a path immediately after CREATE;
SETATTR-size arrives as OpenFile(O_WRONLY|O_EXCL)+Truncate+Close; chmod/chown/
utimes need billy.Change or cp/tar fail post-write.

### Decision

1. **All mutable state lives in a path-keyed registry** (`writer.byPath`); rwFile
   handles are stateless per-RPC views (offset cursor only). The registry is also
   authoritative for files that have never committed — rename/remove of such files
   work through it before tree/meta know them.
2. **Created files become visible instantly**: Create registers tree + meta rows at
   zero size synchronously. go-nfs Lstats within the CREATE RPC; deferring visibility
   to the first commit returns EIO to every shell.
3. **Commits are sweeper-driven**: no close/fsync exists upstream, so a 500 ms sweep
   commits sessions idle ≥3 s (`CommitIdle`) or dirty ≥5 s (`maxDirtyAge`, keeps
   pre-upload access fresh under continuous writes). Complete blocks upload via the
   flusher as soon as they fill (generation-deduped). `Sync()` forces
   journal-drain + wait-idle + commit for direct callers; the NFS COMMIT op remains an
   upstream no-op (documented honestly).
4. **Partial overwrites backfill from committed data**: first touch of a block in an
   existing file seeds the committed prefix below the session's low-water mark
   (smallest truncate ever applied), so overwriting [10..13) preserves neighbors
   instead of dense-zeroing them. Backfilled bytes count as staged length; failures
   leave the block unstaged and reads self-heal through the committed reader.
5. **Overlay reads resume at `off+total`** after a partial staged fill followed by
   ErrNotStaged — restarting at the loop-top `cur` re-reads committed data from the
   range start (found live: byte at block boundary showed stale content while n/err
   looked healthy).
6. **AppleDouble / .DS_Store traffic is accepted and discarded** via sinkFile:
   macOS xattr probes create+write+remove companions constantly; persisting them
   would churn manifests and R2 storage. Stat on such paths stays ENOENT.
7. **billy.Change is implemented with v1 semantics**: Chmod acks without storing
   (served modes fixed 0644/0755 — unblocks cp/tar/rsync), Chtimes refreshes local
   meta/tree mtime only (no version churn), Chown/Lchown refuse (EPERM).
8. **Empty directories are in-memory only** (mkdir works this session; the tree
   rebuilds from file manifests at mount). Directory rename refuses EPERM; rmdir of
   non-empty ENOTEMPTY; removing a file prunes emptied parent dirs from the tree.
9. **Rename replaces targets POSIX-style** (session release + manifest delete +
   GC enqueue of orphaned blocks) and follows active dirty sessions, including ones
   never committed. A clean file's stored manifest is rewritten immediately (version
   bump carrying only Path); dirty ones publish the new path at commit.

### Consequences

+ Full echo/cp/dd/mv/rm/truncate flows work through Finder-grade kernel traffic
+ Storage converges under concurrent overwrite/upload races; readers self-heal
− Sweeper cadence (3 s idle / 5 s max-age) bounds cross-process visibility latency —
  fsync cannot tighten it because COMMIT never reaches us
− Empty dirs vanish on remount; modes/owners are not persisted (v1 scope)

### Follow-up (2026-08-29): shared registry + Linux FUSE RW

The path-keyed registry moved to `internal/vfs/writes` and is shared by NFS
(macOS default) and FUSE (Linux default). Hybrid transport selection is unchanged
(ADR-012). On FUSE, flush/fsync/close additionally force commit (the sweeper
remains for mid-write visibility).

### Reversibility

Registry/sweeper parameters are constants local to `internal/vfs/writes`; persisting modes
or real directories later means manifest-schema additions (new migration ADR), not
structural change.

---

## ADR-018: Kong CLI, localhost admin HTTP, and per-space mount registry

**Date:** 2026-08-29 · **Status:** accepted

### Context

ADR-013 left the CLI framework, status-channel transport, and registry layout
unspecified. M4 needs concrete choices so `ospacefs` can supervise detached
`ospacefsd` processes with wait-ready, status JSON, and pprof.

### Decision

1. **CLI parser is Kong** (`github.com/alecthomas/kong`). Commands are Go structs
   with tags under `internal/cli`. Global `--json` and stable exit codes
   (`0` ok · `1` runtime · `2` usage · `3` not configured · `4` not mounted ·
   `5` already mounted · `6` daemon died/timeout). `ospacefsd` keeps stdlib
   `flag` for developer debugging and stays free of Kong.
2. **Status channel is localhost HTTP.** The CLI allocates a free port and passes
   `-admin-addr 127.0.0.1:PORT` to the daemon. The daemon serves:
   - `GET /readyz` — 200 after mount is live
   - `GET /v1/status` — JSON (version, space, mount, cache.Stats, …)
   - `/debug/pprof/*` — stdlib pprof
   Authz is bind-to-loopback only (uid-local trust). Prometheus `/metrics` is
   deferred (cache stats remain available via `/v1/status` and `ospacefs status`).
3. **Mount registry** lives under `~/.local/state/open-spacefs/mounts/{space}.json`
   (XDG state; logs under `…/logs/`). Each entry records pid, mountpoint,
   admin_addr, log_path, started_at. Stale PIDs are scrubbed on next mount.
4. **Config** persists at `~/.config/open-spacefs/config.yaml` mode 0600;
   `SPACEFS_*` env overrides still win. Default mountpoint is `~/OpenSpaceFS/<space>`.
5. **Detach model:** Setsid + stdout/stderr → log file; CLI polls `/readyz` then exits.
6. **One program** *(amended 2026-12-26, T6-18)*: `ospacefs` contains the daemon and starts itself
   under the name `ospacefsd`, never another file. All versions know a daemon by that name, so it
   must stay. `cmd/ospacefsd` is only for scripts.
7. **Settings** *(amended 2026-12-26, T6-18)*: config.yaml, then the file that `SPACEFS_ENV_FILE`
   names, then the variables; the later ones win. No `.env` is read by itself: it can come with a
   foreign project. Only `setup` and `config set` write config.yaml.

### Consequences

+ One dependency for the product CLI; pprof works with stock tooling
+ No port-discovery race (CLI owns the port)
− Registry hygiene is CLI responsibility (crash → stale entries until next mount)
− Secrets in config.yaml require 0600 + redacted `config get` (opt-in `--show-secrets`)
− Prometheus scrape endpoint deferred; use `/v1/status` until then

### Reversibility

Daemon flags remain usable without the CLI. Switching the status channel to a Unix
socket later would only change `-admin-addr` semantics and the registry field.

---

## ADR-019: FastCDC via PlakarKorp/go-cdc-chunkers (per-space dedup, manifest v2)

**Date:** 2026-09-03 · **Status:** accepted
**Supersedes:** ADR-004 (fixed 4 MiB blocks); ADR-005 layout unchanged

### Context

ADR-004 fixed v1 at 4 MiB blocks and deferred content-defined chunking to
Phase 2 with a promised migration tool. M5 scopes exactly that — but
per-space only: cross-space dedup needs a global key namespace plus a
cross-space RefChecker/sweep (a store-layout restructure), so it is deferred.
A September 2026 eval harness (scratch, not committed) compared the two
candidate pure-Go libraries at M5 params (min 1 MiB / target 4 MiB / max
16 MiB) over 64–128 MiB random, 1 MiB-periodic pattern, textlike, and mixed
corpora, measuring reassembly, geometry, sha-keyed resync on 1-byte
prepend/mid-insert edits, indexed retrieval, concurrency under `-race`, and
`CGO_ENABLED=0` builds.

### Decision

1. **Library is `PlakarKorp/go-cdc-chunkers` v1.1.0** (ISC, pure Go, no CGO in
   dep closure — verified via `CGO_ENABLED=0` build + CgoFiles scan).
   Alone it beat the alternative where it matters: avg chunk ≈ target on
   every corpus (pattern 4.0 MiB) and 1-byte-edit reuse **93%+**, vs
   `kalbasit/fastcdc` v1.0.0 averaging ~2–3× over target with max-outs and
   28–72% reuse (its normalization sweep 0–3 had no effect at this scale).
   In-house FastCDC rejected: chunking already runs ~30× R2 cold-fill
   bandwidth; the subtleties (masks, normalization) are easy to get wrong,
   as the comparison demonstrated.
2. **Pin the versioned algo `fastcdc-v1.0.0`** (never bare `fastcdc` —
   legacy cuts differently at identical params, proven in-eval: 32 vs 8
   chunks on the same 32 MiB file). Manifest v2 records the exact algo
   string alongside `target/min/max` (defaults 4/1/16 MiB, configurable).
3. **Use `NewChunkerBuffer` with caller-pooled buffers** (one per worker;
   bit-identical to `NewChunker` in-eval). A live chunker otherwise holds
   2×MaxSize (32 MiB at our max) — pooling keeps peak memory proportional
   to flusher concurrency, not chunker count.
4. **Manifest v2 is additive with dual-read:** per-chunk `{idx, off, key,
   len}` (explicit offsets — no `idx × size` math), `chunk_hash: "sha256"`
   unchanged, new `file_hash: "blake3-<hex>"` whole-file identity. v1 stays
   readable; new commits write v2. `proto.Validate` enforces `off/len`
   contiguity + exact size sum.
5. **Store layout unchanged** (ADR-005 holds): per-space
   `spaces/{space}/blocks/{sha256}`. Dedup converges within a space;
   PUTs are skipped on HEAD/exists hits. No key migration — identical bytes
   keep identical keys across the re-chunk.
6. **Copy-before-PUT rule:** both libs' `Next` may invalidate prior slices
   (confirmed for kalbasit, defensively assumed for plakar) — the adapter
   copies chunk bytes before handing them to the async flusher.
7. **GC scope unchanged:** per-space `SpaceRefs` + space-scoped bounded
   sweep; only the geometry assumption changes.

### Consequences

+ Edit-resync (the M5 exit bar) met by measurement, not hope; chunk
  granularity tracks target across corpora; dedup + migration need no layout
  change, so M5 ships without a flag day
+ Pooled buffers + PUT-skip bound the cost at scale; versioned algo string
  makes future chunker changes migratable per-manifest
− One more dependency + transitive `zeebo/blake3` (used by the lib for
  keyed tables only); ISC requires preserving its copyright in `NOTICE`
− Plakar validates sizes lazily (constructor accepts odd params) — our
  config layer must reject bad `target/min/max` before any chunker is built
− Whole-file BLAKE3 library choice still open (T5-06); the lib's bundled
  blake3 is *not* automatically the file-hash implementation

### Reversibility

Algo identity is per-manifest data, not code structure: adopting another
chunker later means a new algo string + the same v1→v2-style migration.
v1 manifests remain readable throughout, so M5 can be rolled back by
committing v1 manifests again.

---

## ADR-020: Storage v3 — packs, metadata log, chunk-keyed cache

**Date:** 2026-12-24 · **Status:** accepted
**Supersedes:** ADR-005 (object layout), ADR-014/015/016 (staging, commit/GC, recovery)
for v3 spaces, and ADR-019 §2 defaults and §5. The `fastcdc-v1.0.0` library choice stands.

### Context

Measured on the M5 tree: 5 store requests per small-file commit, two GETs per file at
mount, a full manifest re-read per GC check, serial chunk uploads, and sessions that
outlive their commit. Target: ≤10 machines, ~1M files and ~10 TB per space.

### Decision

1. **Strangler migration.** v3 lives in new packages beside v1/v2. The daemon switches
   only at T6-16; old packages are deleted afterwards, in a separate task.
2. **Object layout**, under `spaces/{space}/v3/`:
   - `ROOT` — small JSON: format, checkpoint seq, root page ref, GC lease. CAS by ETag.
   - `log/{seq:016x}` — immutable commit segments, created with `If-None-Match: *`.
   - `packs/{id}` — immutable, ≤16 MiB target, random 128-bit hex id, footer index.
     Kinds: `data` and `meta` (checkpoint pages).
3. **Chunks:** SHA-256 identity; FastCDC min 256 KiB / target 1 MiB / max 4 MiB. Files
   below min are one chunk.
4. **A file record embeds chunk locations** (hash, len, pack, off), so reads never need
   a drive-wide index. The local dedup index is a cache: a miss costs a duplicate
   upload, never correctness. Legacy blocks are located by object key.
5. **Namespace is inode-based:** entries keyed by (parent inode, name), so renaming a
   directory is one record.
6. **Commit order:** packs durable → segment PUT. On a lost race the writer applies the
   missing segments, revalidates, and retries at the next seq. An ambiguous PUT result is
   resolved by reading the segment back and comparing its writer id + nonce.
7. **Conflicts:** each content update carries the base version. A mismatch commits the
   later content as `name (conflict <host> <date>)`; no edit is silently dropped.
8. **Small payloads** (≤64 KiB per chunk, ≤1 MiB per segment) may travel inline in the
   segment and are folded into packs at checkpoint.
9. **Checkpoints** are copy-on-write pages sorted by (parent inode, name). Only changed
   pages are rewritten; large folders span pages. Mounts load pages on demand.
10. **GC:** one lease holder. Pack states live → retiring → deleted, all via the log.
    Commits referencing a retiring pack fail revalidation and re-upload. Deletion waits a
    grace period; unlogged packs are orphans only after 48 h by server time. Compaction
    logs a remap; readers that get a 404 catch up with the log and retry.
11. **Local durability:** writes append to a shared local WAL. `close()` = in the OS page
    cache (survives a daemon crash); `fsync()` = fdatasync, group-batched (survives power
    loss). Upload is asynchronous. Startup replays the WAL and never wipes it.
12. **Cache** is keyed by chunk hash: RAM tier plus disk tier, shared across files and
    versions.

### Consequences

+ Requests scale with bytes and commit batches, not file count; mounts are lazy
+ Several mounts can write one space with a total commit order
− One log per space caps commits (est. 10–20/s): not a design for hundreds of machines
− Builds before v3 cannot read v3 data and must not write to a migrated space
− Compaction traffic grows with rewrite-heavy workloads

### Reversibility

v1/v2 objects are imported, not rewritten, and kept until the owner approves removal.
Before that point rollback loses only changes made after migration.

**Update 2026-12-25:** the owner decided against a migration. A v3 drive starts empty; files of
an old drive are copied by hand with both mounted. The old drive stays as it is.

---

## ADR-021: Pack format v1 and the full chunk reference

**Date:** 2026-12-24 · **Status:** accepted
**Amends:** ADR-020 §4 (fields a file record embeds per chunk).

### Decision

1. Pack format v1 is frozen as specified in the `internal/pack` package doc, including a
   48-byte trailer whose frame never changes, so any reader can tell damage from a pack
   written by a newer build.
2. A chunk reference has seven fields: hash, pack, offset, stored length, logical length,
   codec, cipher. File records persist all of them. Codec and cipher must be 0 in v1.
3. The hash always covers logical (plain) bytes, so dedup survives future compression.
4. Read planning merges ranges up to 512 KiB apart: a 4 KiB GET on the owner's R2 bucket
   took about 450 ms (median).

### Consequences

+ Compression or per-chunk encryption can be added without moving existing data
− Builds without a codec cannot read any chunk of a pack that uses it
− Footers list plain SHA-256 hashes, so bucket access reveals whether a known file is
  stored, even if encryption is added; hiding that needs format v2

### Reversibility

A new version number. Readers of v1 refuse it cleanly as unsupported.

---

## ADR-022: Local write log format v1 and its rules for callers

**Date:** 2026-12-25 · **Status:** accepted
**Extends:** ADR-020 §11 (local durability).

### Decision

1. The log format is frozen as specified in the `internal/wal` package doc and pinned by a
   fixture from an independent encoder.
2. Append survives a daemon crash; Sync survives power loss. After a failed fsync the log
   refuses new data until it is reopened, because lost pages can look clean.
3. Damage to data that was provably synced stops Open with an error and changes nothing.
4. A record is identified by (log ID, Seq). A log directory must never be copied or
   restored and then used: both copies would hand out the same Seqs.
5. Callers must call Compact, skip Seqs they know are committed when replaying, and
   upload from full, checksummed reads only.

### Consequences

+ A crash, full disk or disk error can't silently drop or reorder acknowledged writes
− One damaged old record blocks the whole log; a salvage tool is needed before v3 is
  the default (T6-D5)
− Not yet run on a real Mac, a really full disk, btrfs or APFS

---

## ADR-023: Metadata log format v1 and amendments to ADR-020

**Date:** 2026-12-25 · **Status:** accepted
**Amends:** ADR-020 §2, §4, §6, §7, §10 and its commit-rate estimate.

### Decision

1. The segment and ROOT formats are frozen as specified in the `internal/metalog` package
   doc and pinned by a fixture from an independent encoder. Readers stop at a record type
   they don't know. Type 14 is reserved and stays unused.
2. **Ambiguous PUT:** the writer repeats the same key and bytes until the result is known.
   It never moves on while an earlier attempt could still land.
3. **ROOT** also holds the log id, a revision, the nonces of recent updates, the log floor
   with its time, and the checkpoint nonce.
4. **Truncation:** raise the log floor first, never above the checkpoint; keep segments
   below it for at least 48 h; then delete from the start.
5. **Orphan packs** are retired through the log (added → retiring → deleted), so a late
   commit can't refer to a pack that is being deleted.
6. **Conflict copies** keep their extension: `report (conflict <host> <date>).txt`. A file
   id and version are never published under a second transaction id.
7. **Records carry the place of the inode they change**, so a machine with only some
   folders loaded can apply every segment. A writer loads what it needs before it decides.
8. **Paged content** stores the length each page covers, so a random read goes straight to
   its page.
9. **A segment that doesn't fit stops the reader.** It is never skipped: partly loaded
   machines can't see every misfit and would silently diverge.
10. **Newer formats of ROOT** (added with T6-D7 part A). The outer fields `magic`, `format`,
    `sha256` and `body`, their order, and what the checksum covers are frozen for every
    future format. So is the spelling: the whole file is what Go's `json.Marshal` writes. A
    build that meets a higher format stops: it adds no segment, replaces no ROOT, deletes
    nothing, and keeps its write log. This is how a repair closes a drive to older builds.
11. **ROOT is read again every 10 minutes**, by the local clocks and by the server's time. A
    commit stored later than that after ROOT was raised is never reported as done. So after
    twice that time a listing has everything that was ever reported as done, unless the store
    lost it. Later builds may shorten the interval, never lengthen it, and a repair waits for
    the oldest build in use. Builds from before this rule trust a ROOT for an hour; while one
    may be in use, the wait is 2 hours. Without the server's time no repair may begin.
12. **The log is listed once an hour** to notice lost segments, independently of item 11,
    because LIST is the scarce request. Reading ROOT costs up to 4,320 class B requests a
    month for a machine that is always on, 0.04 % of the free amount.
13. **Waits before something is deleted** (truncation, removing a drive) are constants of
    2 hours. They are at least twice the longest time that any build in use trusts a ROOT,
    and do not shrink with the interval.
14. **No inode number is published unjudged** (added with T6-D20). A segment that creates an
    inode that exists stops every complete state for good. So before a writer publishes a
    Create, it must know that the number is free. If its state is partly loaded and doesn't know
    the number, it looks it up in the checkpoint. The one exception is a number that the same
    open Log has made itself and that no segment has used since: it was random, and the Log has
    seen every segment from then on. The exception ends when a segment uses the number, when the
    state jumps to a checkpoint, and when the Log is closed. This covers copied and restored
    state folders. The number of a removed inode is free again for all states alike. The number
    of a merged or replaced folder is not. The format is unchanged, and readers still never skip
    a segment that doesn't fit. Builds from before this rule can publish a taken number, so none
    of them may write to a v3 drive that holds real data.

### Consequences

+ No acknowledged change was lost or applied twice in the simulated crash, late-PUT and
  partition worlds of two reviews
− About 1 commit/s on the owner's R2 link (measured), not the 10-20/s ADR-020 estimated.
  Throughput comes from batching: 1,000 creates took 10 PUTs and 9.9 s
− With 10 busy writers a much slower one can wait minutes for its turn
− A machine with a damaged local index could publish a segment that all others refuse.
  Guards before v3 holds real data: check neighbouring rows on every miss (T6-08), rebuild
  the local state before blaming the log and check it before writing a checkpoint
  (T6-11), and a repair command (T6-D7)
− Log deletion needs the server's time from the store API first (T6-D8)
− After a restart, new files that were still waiting cost reads of the checkpoint: for 1,000
  files, 54 on a drive of 200,000 files and 363 (44 MB) with a million (simulated). New files
  otherwise cost none.

## ADR-024: Checkpoint format v1 and its rules for deletion

**Date:** 2026-12-25 · **Status:** accepted
**Extends:** ADR-020 (checkpoints), ADR-021 (chunk reference), ADR-023 §3-§5.

### Decision

1. **Frozen** as specified in the `internal/checkpoint` package doc and pinned by a fixture
   from an independent encoder. ROOT names a top page, that names map pages, and those name
   leaf pages, each by pack, place, length and SHA-256.
2. **Pages** start with 16 bytes: magic `OSFSPAGE`, u16 version 1, kind (1 top, 2 map,
   3 leaf), table, run, three reserved zero bytes. A reader refuses as unsupported any other
   version, a reserved bit, an unknown flag or another number of tables. A new table
   therefore needs no new page version: the top page counts 11 instead of 10, and old builds
   refuse the checkpoint. Any other change that an old build must not miss gets a new version.
3. **Encoding:** integers are little-endian, those inside keys big-endian so that they sort.
   Uvarints have their shortest form. Keys ascend strictly as bytes; each is stored as the
   length of the longest prefix it shares with the one before, and the rest. The first key
   of a list shares nothing. The flags of a file row are bit values: 1 has an origin, 2 has
   a long content.
4. **Limits:** page 4 MiB (`MaxPage`), key 512 bytes, all keys of a page written out 4 MiB,
   content inside an entry 512 bytes. Longer contents are in table 2, in parts of 1 MiB.
5. **Two runs** per table. A row in the second hides the one with the same key in the first;
   an empty value there means removed. The first run has no empty values.
6. **Digest** of a table: the sum of the SHA-256 of its rows, as 256-bit little-endian
   numbers modulo 2^256. A row's hash covers u8 table, u32 little-endian key length, key and
   value. For table 2 the digest is zero, because each entry has the hash of its content.
7. **References** to pages have a codec and a cipher byte, both 0 in v1. A build that does
   not know a value reports the page as unsupported. It never skips it or shows an empty
   folder.
8. **`created`** in the top page comes from the writer's clock and is only a hint for when to
   write the next checkpoint. Nothing is deleted because of it.
9. **Old packs:** the top page lists the packs that are no longer used. One may be deleted
   48 hours, by the server's clock, after ROOT is known to have had a checkpoint without it;
   the age of the pack does not count. An entry leaves the list once its pack does not
   exist, or when the list is cut. A meta pack that nobody names may only go if two sweeps
   at least 48 hours apart both found it unnamed. Before that deletion ROOT is changed and
   all lists are read again.
10. **Reused space names:** a new space has a new log id. It is in ROOT, in the top page and
    in the first segment, so an old checkpoint is never taken for one of the new space.
    Whoever deletes segments compares it at least once a minute. A single request that is
    still on its way can hit the new space, so a deleted space's name must not be used
    again right away, and better never.
11. **The writer's choice**, not part of the format: leaf size (32 KiB), where maps end, when
    runs are merged, when packs are emptied and how many there may be, the order of pages in
    a pack, the size of the hot part (1 MiB), the length of the dropped list (20,000) and
    when a checkpoint is made.

### Consequences

+ Any machine can write a checkpoint, whatever it has loaded, from the last one and the log
+ A mount of 1M files took 2.2 s at 450 ms per request, in 49 requests (simulated)
− Scattered changes cost far more than their size: 1,000 changes at 1M files wrote 0.66 MiB
  and read 51 MB
− An old build cannot open a checkpoint with a new table, codec or cipher at all
− A log with an inode number used twice blocks all checkpoints until it is repaired
  (T6-D7). Mounts go on meanwhile

### Reversibility

A new page version or table count, which v1 readers refuse cleanly. The log below the
checkpoint is deleted 48 hours or more later, so after that the checkpoint is the only copy
of the old state.

---

## ADR-025: Payload format of `internal/ingest` in the write log

**Status:** Accepted, 2026-12-25 (T6-09)

**Context.** `internal/wal` keeps records with a type, a header and a payload, and knows nothing
of their meaning. `internal/ingest` stores in them every change that is not in the shared log yet.
A build finds records of older builds after an update, and of newer ones after a step back.

**Decision.**

*Encoding.* Each payload begins with a version byte, 1. Integers are uvarints; a u64 and a time
(nanoseconds) are 8 bytes, little-endian; a str is its length and bytes; a flag is one byte, 0 or
1; seqs are a count and ascending numbers, each as the difference to the one before. The layouts
are in the package doc, section "Records". `testdata/records_v1.golden` pins them; it is made by
`testdata/records_v1.py`, which knows only that doc (`TestGolden`).

*Header.* `Header.File` is u64 id | u64 other, little-endian. id is the inode that the record is
about, 0 for types 1, 9 and 10. other is the time of the write in types 3 and 4, the id of the
replaced inode in type 7, otherwise 0. `Header.Offset` is the position in type 3 and the new size
in type 4, otherwise 0. An id names an inode within one write log for good: the first inode number
of what was created here, otherwise random. The number in the shared log can change, the id never
does.

*Types.*

| Type | Name | Payload after the version byte |
|---|---|---|
| 1 | stream | 16 bytes, a `TxnID.Stream`, stored before its first use |
| 2 | base | info: what the pending changes of an inode build on |
| 3 | data | the bytes |
| 4 | truncate | nothing |
| 5 | create | id, u8 type, parent, str name, str name of the parent, mode, time, str link target |
| 6 | setattr | id, flag [mode], flag [time] |
| 7 | rename | id, old parent, str old name, parent, str name, str name of the parent, id of the replaced inode or 0 |
| 8 | remove | id, parent, str name |
| 9 | intent | u64 ID of the write log, 16 bytes stream, N, time credit, seqs of the records it covers, count of operations with their u8 kind (1 create, 2 write, 3 setattr, 4 rename, 5 remove, 6 add pack) |
| 10 | done | u64 ID of the write log, time credit, sent, seqs still needed, seqs of those that are late, count of new inode numbers, each old, new, before |
| 11 | next | info, takes the place of the base |
| 12 | lost | nothing: a change of this inode is missing |

*Rules.*
1. A commit is stored as an intent (9) and synced before it is submitted. After a crash it is
   submitted again under the same TxnID. A commit is read as it was sent: renames folded into a
   creation, and merged changes of attributes, count as the intent says.
2. The last done record (10) alone says which older records are still needed; all others are
   finished, even if a power loss brings them back. A next record (11) counts only once a later
   done record lists it.
3. If a done record cannot be read, nobody knows what before it is finished. All inodes with a
   record before it are set aside, and nothing before it is ever finished by that process (the
   barrier). It stops counting once a later done record does not list it.
4. Seqs mean something only together with the ID of their write log, so types 9 and 10 carry it.
   In any other log they count as unreadable. Whoever salvages a log has to call `Adopt`, which
   translates them and writes type 12 for each inode of which a change may be missing.
5. An inode number belongs to one TxnID for good. If a number turns out to be taken, the inode
   gets another one, stored in type 10 as old, new, before: in records before the Seq `before`,
   old means new; in later ones it means what others have under old. `before` = 0 stands for the
   done record itself, which does not know its own Seq.
6. Nothing names a new number before its creation has landed as ours, except in the same
   transaction. A replaced file is exempt, as its random version guards it. Symlinks and folders
   have no version (T6-D32).
7. Late content, and late new names, go beside a newer change and never replace it. Late renames,
   removals and attributes of what is in the log are only reported.

*What a build does with what it cannot read* (damage, an unknown type, another version byte):
- With an id: it sets aside all records of that inode and of those tied to it, keeps them, reports
  them (Parked, Flush fails), and goes on with everything else. A build that can read them carries
  on later.
- Without an id: it reports the record, keeps it, and goes on.
- An intent (9): no open commit is submitted again; the changes are sent as new ones, at worst as
  second copies.
- A done record (10): rule 3.
- Type 12 counts as unreadable for every build, for good.

*What may never change.*
- Numbers of types and of operations are never reused.
- The meaning of `Header.File` (id first, then the replaced id for a rename). A new type about an
  inode has its id there, and an inode that must not be used without it as other. Otherwise an
  older build could not set its records aside.
- The bytes of data records are not read at Open. So a new layout of data needs a new type, not
  only a new version byte.
- A change in what "finished" means needs a new version of the done record.
- Type 12 stays empty and unreadable.
- Uploads read each record with its header from the disk (`ReadRecord`) and compare type and id,
  so both must stay in the header.

**What the drive gets for changed numbers:** `OnNumber(old, new)` before anything is sent under
the new number; `Numbers`/`WithNumbers`, so that a call with an outdated number does nothing;
`OnLanded` for each outcome; `Stat.LogIno`, `Written`, `Ver` and `New`; `Config.Damaged` for a
part of the checkpoint that cannot be read.

**Consequences.**
- An older build after a newer one leaves alone what it does not know, and loses nothing. The user
  sees those files as the shared log has them until the newer build is back.
- After damage, files can be there twice. Nothing is mixed.
- A copied write log ends the stream of a running original, which then goes on in a new one. Files
  that were unsent when it was copied are there twice (T6-D31).
- Accepted: a program reads a file and replaces it by rename. What another machine saved in
  between is replaced without an event. A file system cannot know what a program has read.
