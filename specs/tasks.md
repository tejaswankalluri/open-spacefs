# Tasks

> Ground truth of work state. Update every session — rules in [spec.md](spec.md) §3.
> States: `- [ ]` todo · `- [ ] (in progress)` · `- [x]` done.
> Every task lists its verification method. Discovered work → § Discovered Tasks.

**Current milestone: M6 — Storage v3 (ADR-020)** — M5 superseded in part

---

## M0 — Project Scaffold

- [x] T0-01 Choose license (MIT vs Apache-2.0), add `LICENSE`, reference from README.
  *Verify: file present, `make lint` unaffected.* → **Done 2026-08-24**: Apache-2.0 chosen
  after research (ADR-010); `LICENSE` + `NOTICE` added; README updated.
- [x] T0-02 Init Go module `github.com/tejaswankalluri/open-spacefs` (Go ≥ 1.23), `.gitignore`.
  *Verify: `go build ./...` succeeds on empty packages.* → **Done 2026-08-24**: go.mod
  created (go 1.26.4 toolchain), `.gitignore` added, `go build ./...` exits clean.
- [x] T0-03 Makefile: `build`, `test`, `test-integration` (tag-gated), `lint`
  (gofmt/vet/staticcheck), `check-storage`, `clean`. Binaries land in `bin/`.
  *Verify: run each target once.* → **Done 2026-08-24**: all targets executed green.
- [x] T0-04 `cmd/ospacefsd` + `cmd/ospacefs` skeletons: `--version`, slog init, config load,
  graceful shutdown on SIGINT/SIGTERM.
  *Verify: start/stop both binaries; logs appear.* → **Done 2026-08-24**: version stamped
  via ldflags; SIGINT → `ospacefsd stopped`, exit 0 (verified manually).
- [ ] T0-05 `internal/logging`: slog setup (JSON/text, level flag).
  *Verify: unit test for level/format selection.*
- [ ] T0-06 `internal/config`: YAML loader with defaults, validation, clear errors
  (storage endpoint/keys/bucket, cache budget/block size, mount opts).
  *Verify: table-driven unit tests incl. invalid configs.*
- [x] T0-07 `deploy/dev/env.example` + `.env` loader for R2 creds (endpoint, access key,
  secret, bucket, prefix) and `make check-storage` connectivity smoke (head bucket,
  put/get/delete probe object). *Verify: smoke passes against real R2; `.env` gitignored.*
  → **Done 2026-08-24**: probe OK against real bucket; `.env` confirmed gitignored.
- [ ] T0-08 CI workflow: build + test + lint on push/PR.
  *Verify: green run on GitHub Actions.* — **Deferred by owner 2026-08-24**; revisit
  before M1 exit demo (mount test in CI was its M1 companion).
- [ ] T0-09 `internal/store.Backend` interface + memory adapter + unit tests
  (Put/Get range/Delete/List semantics).
  *Verify: `go test ./internal/store/...`.*
- [x] T0-10 S3 adapter (`minio-go`) behind the interface + integration tests
  (tag `integration`, skipped without env creds) incl. Range GET correctness and
  retry classification. Tests use an isolated key prefix and clean up after themselves.
  *Verify: `make test-integration` against real R2.*
  → **Done 2026-08-24**: PASS against real R2 (full/mid/tail/eof ranges, stat, list,
  idempotent delete, prefix cleanup).

## M1 — Read-Only Virtual Drive

Dependencies: M0 done.

- [x] T1-01 Manifest types + JSON codec + validation (schema in architecture §4.2),
  round-trip tests. *Verify: unit tests.* → **Done 2026-08-24**: `proto` package;
  invariants enforced at Decode (contiguity, exact size sums, hex sha256 keys).
- [x] T1-02 `internal/meta`: migration framework + `files` + `kv` tables CRUD.
  *Verify: unit tests against temp SQLite file.* → **Done 2026-08-24**: append-only
  migrations, WAL via DSN pragmas + BUSY retry, concurrent-upsert test green.
- [x] T1-03 `internal/fscore`: inode table, path→inode resolution, attribute policy,
  backed by an in-memory manifest source. *Verify: unit tests, no FUSE needed.*
  → **Done 2026-08-24**: tree + FileReader + LoadSpace, 100% unit-tested.
- [x] (2026-08-25) T1-04 `internal/vfs`: mount/unmount lifecycle — macOS now mounts via
  the NFS transport (ADR-012); FUSE path retained for Linux, code complete + unit-tested,
  kernel verification on Linux still pending CI/manual run.
- [x] (2026-08-25) T1-05 getattr/readdir — verified through live NFS mount (`ls -laR`).
- [x] (2026-08-25) T1-06 open/read streaming — verified: cat/dd/hash over live mount;
  byte-perfect incl. positioned reads at block boundaries.
- [x] (2026-08-25) T1-07 attr TTL — superseded on macOS by kernel NFS attr caching
  (actimeo); FUSE-side TTL implementation retained for Linux.
~~T1-05/T1-06/T1-07 (original unchecked copies)~~ *superseded by the checked
2026-08-25 entries above — kept for history per spec §3.*

- [ ] T1-08 CI mount integration test (Linux runner with fuse3, gated job).
  *Verify: green CI run exercising ls/cat through a real mount.*
- [x] T1-09 Demo scripts `deploy/dev/demo-read.sh` (seed → mount → read → unmount).
  *Verify: run end-to-end locally.* → **Done 2026-08-25**: one-command demo; seeds a
  throwaway space, asserts tree/content/hash/RO-enforcement, clean SIGTERM unmount.
- [x] T1-10 **M1 exit demo** — executed on macOS 2026-08-25 via `deploy/dev/demo-read.sh`:
  PASS (tree, contents, 10 MiB sha256 match, RO enforcement, clean unmount).
  *Linux leg deferred* → tracked as T1-D2 (no Linux machine available; FUSE path is
  unit-tested and code-complete).

## M2 — Sparse Cache & Streaming Performance

Dependencies: M1 exit demo passed.

- [x] T2-01 Sparse-file cache engine + presence bitmap in SQLite.
  *Verify: unit tests incl. partial-block reads.* → **Done 2026-08-25**: `internal/cache`
  sparse-file-per-uuid engine, presence/LRU/version in `blocks_cached` (migrations v4/v5),
  staleness guard invalidates on manifest-version change; partial-block reads unit-tested.
- [x] T2-02 LRU tracking + background eviction worker (budget, pin open/dirty blocks,
  hole-punching). *Verify: unit test eviction order; manual budget breach.* → **Done
  2026-08-25**: evictor kicks at 95%, drains to 80%, pins honored, hole-punching via
  F_PUNCHHOLE/fallocate (`punch_darwin|linux|other.go`); byte budget persisted to kv.
- [x] T2-03 singleflight miss dedupe + pooled IO buffers.
  *Verify: concurrent-miss unit test asserts single fetch.* → **Done 2026-08-25**:
  CachedReader singleflight; concurrent-miss test asserts one BlockSource fetch.
- [x] T2-04 Adaptive sequential readahead (window 1→N).
  *Verify: benchmark shows improved cold seq throughput vs T2-03 state.* → **Done
  2026-08-25**: adaptive window 1→maxReadahead; warm replay measured ~430× faster than
  cold scrub (specs/benchmarks/M2-baseline.md); fio seq profile in T2-06 harness confirms.
- [x] T2-05 Cache accounting + status plumbing for CLI/metrics.
  *Verify: internal status endpoint reports hit rate/budget.* → **Done 2026-08-25**:
  Cache.Stats() (bytes/hits/misses/evictions/pins) wired into daemon; user-facing
  `ospacefs status` surface intentionally lands with M4 CLI polish.
- [x] T2-06 fio benchmark harness + baseline doc (seq 1M / rand 4K / rand 1M).
  *Verify: report committed under `specs/benchmarks/`.* → **Done 2026-08-25**:
  harness `deploy/dev/bench.sh` (fio 3.42); raw JSON under
  specs/benchmarks/2026-08-25-m2-fio*/; analysis + tables in M2-baseline.md.
  Warm served path post-T2-D1: seq 25.5 MiB/s, rand-1M 21 MiB/s, rand-4K 5481 IOPS.
- [x] T2-07 **M2 exit demo**: scrub + replay metrics recorded.
  *Verify: roadmap M2 exit criteria met.* → **Done 2026-08-25 at 320 MiB scale**:
  warm replay 100% hit rate (`Misses=0`), rand-1M p95 = 110 ms (<150 ms bar),
  eviction budget unit-tested + byte counter persisted. 10 GiB leg deferred to
  T2-D2 (free storage tier is 10 GB total; a 10 GiB space cannot fit).

## M3 — Write Path & Crash Safety

- [x] T3-01 Dirty-block staging + bounded parallel flusher.
  *Verify: unit tests for split math, overlay reads, spill round-trip, retry
  classification, bounded concurrency, overwrite-during-upload convergence
  (`go test -race ./internal/pipeline/`).*
  → **Done 2026-08-25**: `internal/pipeline` (Staging/Session/Flusher per ADR-014);
  path-keyed sessions chosen after the go-nfs write-op probe
  (specs/research/2026-08-25-go-nfs-write-validation.md): one billy.File per WRITE RPC,
  no close/fsync signal. RAM pool + spill layout, generation-guarded uploads,
  Journal seam stubbed for T3-03. Full suite green incl. -race; lint clean.
  Daemon wiring + config knobs land with T3-04.
- [x] T3-02 Manifest CAS versioning + async GC of superseded blocks.
  *Verify: unit tests — new-file commit, edit reusing untouched blocks, staged-prefix/
  committed-suffix merge, truncate-shrink GC, zero-extension materialization, no-op
  commit, CAS conflict rebase over a competing writer, RefChecker retention of shared
  blocks, freeze-vs-concurrent-write clamp, empty-file manifest
  (`go test -race ./internal/pipeline/`).*
  → **Done 2026-08-25**: `pipeline.Committer` (freeze-snapshot commits per ADR-015;
  optimistic read-confirm-rebase CAS bounded at 3 attempts; no-op detection) +
  `pipeline.GC` (grace window `cache.gc_grace_seconds`, default 300 s, plus RefChecker
  seam wired by T3-04; nil retains everything). Sessions stay live through commits and
  committed blocks flip to uploaded state. Config gains gc_grace_seconds with validation;
  Session.Open now carries the publish path. Full suite green incl. -race; lint clean.
  Daemon wiring (tree refresh on commit, fscore-backed RefChecker) lands with T3-04.
- [x] T3-03 Intent journal + recovery sweep on mount; **group-commit batching**.
  *Verify: unit tests — journal CRUD/reopen, batch+threshold+forced flush,
  interrupted-vs-completed classification, orphan bound, staging wipe,
  flusher→journal round trip (`go test -race ./internal/{meta,pipeline}/`);
  live: real-R2 mount logs `recovery sweep complete` and reads work after.*
  → **Done 2026-08-25**: `meta` migration v6 (journal table, append-only) + CRUD;
  `pipeline.GroupJournal` (RAM-acked entries, one-txn drain every ~5 ms / 64 KiB,
  Flush() = fsync seam) implementing the Journal interface; `pipeline.Recover`
  (classify journal → wipe stale staging spill files → bounded orphan scan,
  default 1000 deletes/mount) wired into ospacefsd before space load per ADR-016
  (local SQLite journal, never object-store; recovery classifies, never replays).
  Live smoke on m1demo: sweep logged and reclaimed 12 orphaned blocks of old-session
  debris (~50 MiB free-tier storage); clean SIGTERM. Full suite green incl. -race;
  lint clean. fsync()/vfs wiring of GroupJournal lands with T3-04.
- [x] T3-04 create/write/truncate/rename/unlink/fsync semantics.
  *Verify: unit suite (per-RPC handle sequences, O_TRUNC, SETATTR-size flow,
  overlay staged+committed+zero reads, rename incl. target replacement and
  active dirty sessions, remove+GC enqueue, `._*` sink, mkdir/rmdir/prune,
  billy.Change acks, Sync force-commit; `go test -race ./...`); live: real-R2
  mount battery echo/dd-2MiB-sha/append/mv/truncate/rm all pass, clean unmount.*
  → **Done 2026-08-26**: path-keyed registry per ADR-017 (now `internal/vfs/writes`,
  originally `internal/vfs/nfs/writer.go`) — handles are transport-specific views,
  sweeper-driven commits (idle ≥3 s / dirty ≥5 s), created files visible in tree/meta
  instantly (go-nfs Lstats inside CREATE), partial overwrites backfill committed
  prefix below the truncate low-water mark, overlay reads resume at off+total after
  partial staged fills, AppleDouble sunk via sinkFile, billy.Change (Chmod ack,
  Chtimes local-only, chown EPERM), rename replaces targets POSIX-style and
  follows uncommitted sessions. fscore gains Tree.Remove (parent pruning) /
  AddDir; pipeline gains Sessions()/SetPath()/BlockGen(), Journal.ManifestCommitted,
  SpaceRefs TTL ref-checker. Daemon wires the full write stack (mode=read-write).
  Two live-only bugs found by the smoke test and fixed: CREATE→EIO from deferred
  tree visibility, and overlay fallback re-reading from range start (found via a
  leg-trace harness; also fixed backfill not extending block length).
  Cleanup verified: recovery sweep reclaimed smoke-test orphans on remount.
  → **2026-08-29**: registry extracted to `internal/vfs/writes`; Linux FUSE wired
  RW on the same stack (flush/fsync/close also commit). macOS NFS path unchanged.
- [x] T3-05 Pre-upload access demo + kill -9 recovery script; **M3 exit demo**
  *Verify: `SPACE_NAME=m3demo PRE_MB=96 bash deploy/dev/demo-write.sh` reaches
  `PASS: M3 exit demo complete` twice; space left empty; no leftover mounts or
  ospacefsd processes.*
  → **Done 2026-08-28**: `deploy/dev/demo-write.sh` (96 MiB copy + 24 MiB crash
  stream; roadmap 5 GB reduced for the 10 GB free tier). Daemon owns the NFS
  mount (`-nfs-soft` for bounded retries on kill -9). Three live bugs closed
  while running it: (1) geometric `Session.grow` dropped the 96–128 KiB NFS
  write because a cap-reslice did not store `len(b.buf)` — first mismatch at
  byte 98,305; (2) kernel READ (`billy.Open`) fetched a not-yet-published
  manifest and go-nfs mapped that to EACCES — live sessions now serve
  `overlayROFile`; (3) Phase C `ls | grep -v '^$'` exited 1 on an empty dir
  under `pipefail`. Also landed with the T3-04 follow-ups already in the
  working tree (ghost-row reconcile, unlink-vs-commit rollback, create-over-
  existing retire, O_TRUNC publish, submitted-map mutex). 96 MiB demo passed
  twice on 2026-08-28; `m3demo` left empty.

## M4 — CLI Product Surface & Observability *(ADR-013 / ADR-018)*

- [x] T4-01 Extensible CLI command framework (Kong, --json, stable exit codes)
  *Verify: `ospacefs --help`; unknown command → exit 2; unit tests in `internal/cli`.*
  → **Done 2026-08-29**: Kong root under `internal/cli`; exit codes 0–6.
- [x] T4-02 `ospacefs config` — creds/endpoint/bucket/cache persisted 0600 with env
  overrides; `config verify` probe (absorbs check-storage)
  *Verify: set/get round-trip mode 0600; `make check-storage` → `config verify`.*
  → **Done 2026-08-29**.
- [x] T4-03 `ospacefs spaces list` — bucket prefix discovery
  *Verify: lists demo/m1demo/m2bench against live R2; `--json`.*
  → **Done 2026-08-29**: `store.ListSpaceNames`.
- [x] T4-04 `ospacefs mount/unmount/logs` — spawn+supervise detached ospacefsd,
  wait-ready, PID/state registry, duplicate guard, poisoned-mountpoint recovery
  *Verify: mount → live process + mount table; duplicate fails; unmount cleans up.*
  → **Done 2026-08-29**: `internal/daemonctl` + registry under `~/.local/state/open-spacefs/`.
- [x] T4-05 Daemon local status channel; `ospacefs status`; pprof endpoints
  (Prometheus `/metrics` deferred)
  *Verify: `status --json` shows live cache stats; `/readyz` + `/v1/status` + pprof.*
  → **Done 2026-08-29**: `internal/admin` on `-admin-addr`.
- [x] T4-06 `ospacefs cache clear/stats` surfacing Cache.Stats()
  *Verify: stats from live mount; clear requires unmounted space.*
  → **Done 2026-08-29**.
- [x] T4-07 Tuning pass (attr TTL, readahead, flusher concurrency); benchmark notes
  *Verify: knobs documented + wired; procedure in specs/benchmarks/M4-tuning.md.*
  → **Done 2026-08-29**.
- [x] **M4 exit demo** — `deploy/dev/demo-cli.sh` (CLI-only path)
  *Verify: PASS line; zero leftover mounts/PIDs.*
  → **Done 2026-08-29** against `m2bench`.

## M5 — FastCDC Chunking & File Dedup (per-space) *(ADR-019)*

Dependencies: M4 exit demo passed. Scope: per-space only; cross-space/global
dedup deferred (store-layout restructure).

- [x] T5-01 Chunker dependency + adapter (`PlakarKorp/go-cdc-chunkers`
  v1.1.0, algo `fastcdc-v1.0.0`, `NewChunkerBuffer` pooled per worker,
  `target/min/max` default 4/1/16 MiB with config validation, mandatory
  copy-before-PUT).
  *Verify: unit tests — determinism, geometry bounds, 1-byte-edit resync ≥90%
  at ≥64 MiB scale, pooled==plain, `go test -race ./internal/chunker/`;
  `CGO_ENABLED=0 go build ./...`; `NOTICE` carries ISC attribution.*
  → **Done 2026-09-03**: `internal/chunker` (New/Split/SplitReader, `*[]byte`
  pool per SA6002, eager Validate); 11 tests green incl. -race;
  resync 93%+ prepend/mid at 64 MiB; `make build` + full `make test` green;
  `CGO_ENABLED=0` build ok; gofumpt/vet/staticcheck clean on the package;
  `NOTICE` attributes ISC. Note: repo-wide `make lint` still flags 6
  pre-existing files (untouched by this task — verified via stash).
- [x] T5-02 Manifest v2 codec (`proto/`): `chunking{algo,target,min,max}`,
  per-chunk `{idx,off,key,len}`, `chunk_hash:"sha256"`,
  `file_hash:"blake3-<hex>"`; `Validate` contiguity via `off/len`; dual-read
  v1/v2 (new commits write v2).
  *Verify: round-trip + invalid-geometry unit tests (`go test ./proto/`).*
  → **Done 2026-09-03**: `Block.Off` always serialized; `ChunkingParams`,
  `ChunkHash` (""|"sha256"), `FileHash` (""|"blake3-<hex>") on Manifest;
  `Decode` derives v1 offs canonically (stored offs overwritten);
  strict `Validate` (v1 fixed geometry incl. off check; v2 contiguity +
  [min,max] bounds, tail may be short; `block_size==target`); `BlockSpan`
  reads stored offs (both gens); `IsCDC()` helper; unknown algos pass
  structurally (support enforced by consumers, locked by test). 18 proto
  tests green incl. -race (byte-exact v1 fixture, ~40 v2 breakers, null
  chunking, unknown-field tolerance). One-line prod fix: `committer.build`
  stamps `Off` (v1 JSON gains explicit off; readers tolerate). Full suite
  green; arch §4.2b documents v2.
- [x] T5-03 Pipeline write path on CDC: cut staged bytes on content
  boundaries (resync, not full re-chunk); committer composes variable chunks
  keeping freeze-snapshot + optimistic CAS + grace-window GC (ADR-015);
  PUT skipped on HEAD/exists hit.
  *Verify: `go test -race ./internal/pipeline/` (edit-reuse, prepend-shift,
  duplicate-converges, tail-chunk, no-op commit).*
  → **Done 2026-09-03**: `CommitCDC` (+`EnableCDC`; v1 `Commit`/daemon wiring
  untouched) with base-anchored span splice (no shifts — POSIX overwrites
  only), spill-temp assembly (bounded RAM), streaming cut+upload, Stat-skip,
  per-span tail repair (extend-or-merge), stale-freeze bounded retry;
  `Staging.OpenCDC` + `blockCommitted` + flusher gate via `CompleteBlocks`;
  backfill guard (loud, not silent zeros) + lowWater-gated reuse/holes (fixes
  the v1-latent sparse-truncate class in the CDC path — v1 itself filed as
  T5-D1). 21 tests green incl. -race (reuse ≥0.8/0.75 measured, dup PUTs==0,
  GC reclaim via waitGone, CAS rebase across v1→v2 geometries, racing
  appends, journal entries, 15-case span table). Full suite green;
  gofumpt/vet/staticcheck clean on touched pkgs; `CGO_ENABLED=0` ok.
  T5-01 amended additively (`chunker.SplitFunc` + tests). Daemon still
  commits v1 (CDC opt-in lands with T5-04 read path).
- [ ] (in progress) T5-04 Read path offset-based: `ReadRange` by chunk `off/len`
  (no `idx × bs`); SQLite migration adds chunk `off` (+ file hash) columns;
  LRU/eviction account variable lengths; readahead window in bytes with a
  block-count cap.
  *Verify: cache unit tests incl. sub-chunk reads spanning CDC boundaries;
  BenchmarkWarmSubBlock vs M2 baseline.*
- [ ] T5-05 GC + recovery for mixed v1/v2 (per-space `SpaceRefs` + bounded
  space-scoped sweep unchanged in scope; variable-length aware).
  *Verify: shared-chunk retention + orphan-reclaim unit tests; live remount
  sweep reclaims dead fixed-blocks, keeps shared chunks.*
- [ ] T5-06 Whole-file BLAKE3 identity: hash-lib choice (spike; bundled
  `zeebo/blake3` not automatically it), commit-time compute, verify on
  read-back, surfaced in manifest + status.
  *Verify: unit tests — hash matches streaming reference; mismatch rejected.*
- [ ] T5-07 CLI + observability: `cache.chunker_{target,min,max}` knobs via
  `ospacefs config`; `status`/`GET /v1/status` report logical-vs-stored
  bytes, dedup ratio, shared-chunk counts; `specs/benchmarks/M5-dedup.md`.
  *Verify: `status --json` on a deduped space shows ratio >1.*
- [ ] (dropped 2026-12-25, no migration) T5-08 Offline migration `ospacefs migrate --space S [--dry-run]`:
  v1 → v2 idempotent (rerun uploads nothing new); dead fixed-blocks GC'd
  after grace; rollback = old manifests untouched until commit confirms.
  *Verify: migrate twice against live R2; second run zero PUTs; v1 space
  still readable pre-cutover.*
- [ ] **M5 exit demo** — `deploy/dev/demo-dedup.sh` (single space, ≤500 MiB)
  *Verify: PASS line; same-space 100 MiB dup stores ≈1×; 1-byte head insert
  reuses >90% keys; file_hash verifies; remount byte-exact; shared blocks
  survive one-copy delete; space left clean, zero leftover mounts/PIDs.*

## Phase 2 *(remaining, deferred — do not start without roadmap amendment)*

Control plane (gRPC/Postgres/Redis), packaging (brew/deb/rpm/launchd/systemd),
cross-space/global dedup (store-layout restructure), E2E encryption, Windows
backend, metadata-heavy dev-tree workloads (npm i / cargo build at 10k+-file scale —
see roadmap Phase 2; incl. snapshot schema upgrades: directory-path table, aggregate
columns, closure-table hierarchy).

---

## M6 — Storage v3 (ADR-020)

Replaces the remaining M5 work: T5-04 landed as groundwork; T5-05…T5-08 are superseded
by the tasks below. Integration branch: `m6-scale`.

**Workflow for every task**
1. *Implement* on branch `t6-NN`, in its own worktree, touching only the files it owns.
2. *Test:* unit tests plus failure cases; `go test -race` on touched packages, `go vet`, gofmt.
3. *Peer review* by a different agent that did not write the code. It reads the diff, runs
   the tests, and tries to break it. Verdict: APPROVE or CHANGES with file:line reasons.
4. *Fix* and re-review until approved.
5. *Merge* by the coordinator only, after the full race suite passes on the merged tree.
   Task boxes and the session log are updated by the coordinator to avoid conflicts.

**Live R2 runs:** the owner's bucket is on Cloudflare's free tier (per month: 10 GB, 1M
writes/lists, 10M reads). Only the coordinator runs live tests, each under 500 MB and
20,000 requests, cleaned up afterwards. Soak, load and large-file tests run on local storage.

**Wave 0 — base (coordinator)**
- [x] T6-01 Commit the M5 tree in pieces, fix the two red tests, stop the daemon enabling CDC.
  *Verify: full race suite green.* → **Done 2026-12-24**.

**Wave 1 — independent foundations (parallel)**
- [x] T6-02 Scale harness. Owns `internal/scaletest/`. Counting/latency/fault-injecting
  Backend wrapper; request-count baselines for today's paths; v3 budgets as skipped tests.
  *Verify: reproduces 5 requests/small file and 2 GETs/file at mount.*
  → **Done 2026-12-25**: three review rounds. Measured per 5 KiB file with the cache on:
  5 requests per commit, 6 through the registry or NFS backend, 8 on a real FUSE mount.
- [x] T6-03 Store. Owns `internal/store/`. Conditional PUT (`If-None-Match`, `If-Match`),
  ETag reads, paged listing after a key, GET without the extra HEAD.
  *Verify: shared conformance tests on memory + S3 adapter against a fake HTTP server.*
  → **Done 2026-12-24**: two review rounds; live R2 run passed (one winner per key in 5 races of 10).
- [x] T6-04 Pack format. Owns `internal/pack/`. Builder, footer index, range planning,
  corruption detection. *Verify: round-trip, fuzzed footer, truncation and bit-flip tests.*
  → **Done 2026-12-24**: two review rounds; format v1 frozen (ADR-021).
- [x] T6-05 Local WAL. Owns `internal/wal/`. Append, group fsync, replay, torn-tail
  handling, space reclaim, disk cap with backpressure.
  *Verify: kill -9 subprocess test; every synced record survives.*
  → **Done 2026-12-25**: four review rounds, log format v1 frozen (ADR-022). No synced
  record lost in 850 kill -9 rounds and tens of thousands of simulated crash histories.
- [x] T6-06 Chunk cache. Owns `internal/chunkcache/`. RAM + disk tiers, real LRU-class
  eviction, single-flight fill, hash check on fill.
  *Verify: budget held under concurrent load; survives restart; race-clean.*
  → **Done 2026-12-25**: three review rounds. Survives repeated scans and 60 kill -9
  rounds; damaged files were always a miss, never wrong data.

**Wave 2 — metadata and write path**
- [x] T6-07 Log records, segment codec, conditional append, catch-up, conflicts. Owns
  `internal/metalog/`. Needs T6-03, T6-04. *Verify: N concurrent writers, no lost commit.*
  → **Done 2026-12-25**: two review rounds, format v1 frozen (ADR-023). Live R2: 1,000
  creates in 10 PUTs and 9.9 s; three writers converged at 0.68 commits/s.
- [x] T6-08 Dedup index and local namespace DB. Owns `internal/nsdb/`. Needs T6-07 record types.
  → **Done 2026-12-25**: two review rounds. 1M files: open 1 ms, lookup p99 under 50 µs,
  11-20k creates/s depending on load (goal 20k). No segment lost in 1,523 simulated power
  losses. Known: one flipped bit in a page's cell count can still hide rows (T6-D10).
- [x] T6-09 Streaming ingest: WAL → FastCDC → parallel packs → group commit. Owns
  `internal/ingest/`. Needs T6-04, T6-05, T6-07, T6-08.
  → **Done 2026-12-25** (0786466): format in ADR-025; follow-ups in T6-D24, a rare mix-up with a new
  conflict copy in T6-D35. 970 random runs of the review passed. The soak (2,800 runs) found one
  case, which needs damage and a salvage (T6-D24, 18), so it did not hold up the merge.
  Not run: files of 1 GiB (`-large`), macOS. The real R2 comes with T6-16.

**Wave 3 — scale-out**
- [x] T6-11 Paged checkpoints and on-demand folders. Needs T6-07, T6-08.
  A machine runs the full index check before it writes a checkpoint, and stores the state
  digest in it. On a divergence it rebuilds its local state before it blames the log.
  → **Done 2026-12-25** (`internal/checkpoint/`): two review rounds, format v1 frozen in
  ADR-024. 1M files mount in 2.2 s with 49 requests (simulated 450 ms). First checkpoint of
  1M files about 30 s and 880 MiB of memory. For T6-15: `Examine` says what to do about an
  error; after a failed checkpoint pause 1 minute, doubling up to 1 hour; after
  `NoCheckpoints` no more tries until the next mount; keep one `Truncator`.
- [x] T6-12 Read path: file record → chunk cache → merged range reads. Needs T6-06, T6-07.
  → **Done 2026-12-25**: three review rounds. Against simulated links at least as fast as
  today's reader, about 3x for one stream at 450 ms. 1 GiB in 191 GETs; 1,000 small files
  that were packed together in 1. Not yet run on live R2 (T6-16).
- [ ] T6-13 GC lease, retiring, remap, compaction. Needs T6-11.
  The grace period before a pack is deleted must outlast any running fetch, and remaps must
  outlive every open file handle that still holds old content.
  Done 2026-12-25: a paused checkpoint writer publishes no deleted packs; the planner
  (`internal/collector/`), which reads only. Open: lease, the step that carries out a plan,
  a way out of `ErrHistory`, an alarm that all machines obey, compaction. **Off by default**;
  the conditions are B1-B5, T6-D17, a 21-day test drive with 3 machines and a dry run on the
  real drive.
  Step 1, done 2026-12-26 (8f6b478), reviewed: `ospacefs cleanup NAME` shows what a drive takes
  and what is left over; a mounted drive makes a checkpoint for it first. Tried on R2.
  Step 2, done 2026-12-26 (101febb), reviewed, off by default: `ospacefs cleanup NAME --on|--off|--now`,
  lease, alarm for all machines, deletion of all kinds of packs, a sweep a day in the daemon. No
  step needs all machines to be on the new version (tested against v0.1.0). Measured with a moved
  clock for a space that is mounted every day: a deleted large file is gone after 15 to 16 days, 8 to
  9 above the size limit, `--now` can free it after 3 to 4. Tried on R2 except for the deletion
  itself, which needs days.
  Step 3, done 2026-12-26 (76d88dc), reviewed, 390 random histories: old log segments go too, behind
  the same switch, about two weeks after they were stored. **That frees small files only in part**
  (measured with the whole bucket searched for 45 days): what was moved into a pack stays while
  anything in the pack is used, and the first checkpoint keeps the content of small files in its
  pages, hidden by a marker.
  Step 4, done 2026-12-26 (97f9652, texts 143dd8f), reviewed, 390 random histories, in turns with the
  real v0.1.0 code and on R2: small files are not kept in the pages of a checkpoint any more, and
  pages in which much is hidden are written again. **For every space, without a switch.** The first
  checkpoint of 10,000 small files takes 1.2 instead of 41.7 MB; deleted small files are gone from
  the whole bucket after about 16 days, if nothing else in their pack is used. Up to 1 MiB of
  hidden content and about 8 MiB in half-used packs can stay.
  Later (P1 of the review): with dozens of files of 10 GB and more the rule writes more than needed
  (71 MiB in 100 checkpoints, 481 at 70 GB each); a tested patch is in `.git/review-artifacts/t6-13`.
  Step 5, done 2026-12-26 (131f77c), reviewed twice, 480 random histories, and on R2 in turns with
  v0.1.0 (the copy and the reading after it; not the deletion, which comes days later): packs of
  which at most half is in use are emptied, so files that share one with others can go, and old
  parts of a large file that was changed in part. Only with `cleanup --on`. It begins after the next
  checkpoint, in a quiet space up to a day later. Meanwhile the copies take up room as well.
  What stays: packs of which more than half is in use; everything if the gain is under 1 MiB or a
  twentieth of the space (64 MiB at most); packs of files with more than 32,768 chunks.
  Known limits: above 8 GB it copies only 64 MiB until the packs from before are deleted, so that can
  take months. A computer that changed part of a file offline while the end of the log was lost
  may have to park that change (from reading, not tested). The random histories do not notice a
  wait that is one day too short; TestUnnamed, TestAtOnce and TestFullDrive do.
  Known limit: two computers that take turns every two to three weeks may wait for months. Remaps
  of moved chunks stay for ever; from about 1 million on that matters (90 MB for a new machine),
  then ForgetPack has to be built.
  Small things of `cleanup`, later: no time limit for the whole sweep; leftover v1/v2 blocks are not
  in the total; if ROOT can't be written it takes 86 s and gives an unfitting reason; it doesn't
  say that it waits for a checkpoint; `--seen` accepts an ID that doesn't exist.
- [ ] T6-42 Desktop app with Wails v3. **Wanted by the owner 2026-12-26.** For people who don't use a
  terminal; it wraps the CLI. One repository, two projects: `desktop/` has a go.mod of its own, so
  that who installs the CLI gets nothing of Wails (a test checks it). First version: setup screen
  for R2 or S3, home page with the drives and their size, new drive, mount, unmount, open folder,
  sync, menu in the top bar, dark and light. Clean, minimal, modern. Branch t6-desktop.
  Merged 2026-12-26: what it needs from the CLI (`setup --stdin`, sizes in `spaces list --json`, errors
  as JSON). WebKitGTK 6 needs its sandbox, which Ubuntu 24.04 only allows with an AppArmor profile:
  so the app comes as a .deb.
  First version merged 2026-12-26 (e406679), reviewed: list with sizes, setup, new space,
  settings, menu in the top bar, light and dark, .deb with the AppArmor profile, sandbox always on.
  Open: the first start with the sandbox (needs the installed package), a switch for the cleanup,
  how it is released, the build with cgo instead of the experimental one; about twenty rare messages
  that still name a command; a screen for changes that cannot be uploaded; after a change of the
  bucket the old names stay for a moment; one hanging daemon slows actions on other spaces.
  Users read "space" instead of "drive" everywhere since 2026-12-26; in the code it stays a drive.
- [x] T6-50 Packages for the major Linux systems. **Wanted by the owner 2026-12-26.** .deb, .rpm,
  .pkg.tar.zst and .apk of the command, and all but .apk of the app; amd64 and arm64; `make packages`
  (deploy/packages, with nfpm). The release workflow builds them in a job without rights to write,
  tries them in eight systems (try.sh) and publishes them from another job.
  → **Done 2026-12-26**, reviewed. Tried in containers: command with a mounted space on Debian 12/13,
  Ubuntu 22.04/24.04, Fedora 45, AlmaLinux 10, openSUSE Leap 16/Tumbleweed, Arch, Alpine; the window
  of the app on all but AlmaLinux (no Xvfb there) and Alpine (no glibc). The .deb switches its
  AppArmor profile off for AppArmor before 4.0, and on again when that gets newer.
  Open: the workflow has not run in this form; arm64 was never run; SELinux of a real Fedora; no
  signatures and no package repository (COPR, AUR, PPA need accounts of the owner), so no updates by
  themselves.
- [x] T6-51 README as a front page: logo, picture, quick start; details in docs/. **Wanted by the
  owner 2026-12-26.** The picture comes from `DESKTOP_PICTURES=docs/images` and TestPageReadme.
- [x] T6-52 The app shows its version, at the end of the settings. **Wanted by the owner 2026-12-26.**
  It is set at the build, as for the command. If the app uses an ospacefs of another version, it
  says which one and where it is.
- [x] T6-14 Import of v1/v2 manifests. Needs T6-07.
  → Done 2026-12-25 and removed again the same day (T6-17): the owner decided that old drives
  are not migrated. The code is in the history, last in 99ef54b (`internal/importer/`).

**Wave 4 — switch over**
- [x] T6-15 VFS integration and kernel caching on FUSE. Needs T6-09, T6-12.
  → **Done 2026-12-25** (8bd9d60, texts 56d67c8): `internal/drive` and `internal/vfs/fusefs`, both
  reviewed. Follow-ups in T6-D21, T6-D23, T6-D33, T6-D35. Tested on Linux 7.0 only; before 6.15
  listings come without attributes and writes through a map are untested. Speeds and known limits
  in .git/agent-tools/t6-15-report.md. The real R2 comes with T6-16.
- [x] T6-16 Daemon switch, crash matrix, multi-mount soak, live R2 run.
  Design 2026-12-25. First usable version: new v3 drives through `ospacefs create` and
  `mount`, with status, sync and forget. Before real files are copied to a v3 drive:
  `rescue`, `changes`, `cleanup`, a 1-hour soak and the live run. Old drives go on as they
  are.
  **Base merged 2026-12-25:** texts for every error, the shared types, start and registry of
  daemons with a lock per drive, the socket of the new daemon, a fake S3 server for tests.
  `cache clear` no longer deletes waiting files if the entry of a drive is damaged.
  **Commands merged 2026-12-25** (create, mount, unmount, status, sync, forget), hidden until
  the daemon of v3 exists; tested against a fake one. Open: the daemon.
  **Owner's decision 2026-12-25: no migration of old drives.** Dropped: `move`, `copy-out` for old
  drives, the import (T6-14), the way back, the daily look at old manifests and
  the look at the fence in the old path. Whoever has an old drive mounts both and copies the
  files. Kept: old programs must refuse a v3 drive, `rescue` and reading out a damaged v3
  drive, the soaks and the live run, now before real files are copied to a v3 drive.
  First trials of the daemon on R2 2026-12-25 (t6-16-daemon, 577efe7): good. Review findings that
  can wait (.git/review-artifacts/t6-16-daemon): the forced unmount at a signal is skipped if
  saving takes 5 s; only 20 s of upload after a foreign unmount, and "There may be changes"
  with none left; a late command can empty the socket in the registry entry; a drive in a
  copied bucket needs `forget` first.
  → **Daemon merged 2026-12-25** (e8d3fcd), reviewed: the first version of v3 to try, on Linux, with
  files that also exist elsewhere. Soak: 20 minutes, two computers, 53 kills, network cuts, no wrong
  file. Follow-ups in T6-D37. Still to come before real files: 1-hour soak, `rescue`,
  `changes`, `cleanup`, T6-D35.
- [ ] T6-17 Remove what v3 replaces. **Approved by the owner 2026-12-25.** In two parts:
  1. → **Done 2026-12-25:** `internal/importer` and its texts, 10,000 lines. The fence, which
     makes old programs refuse a v3 drive, is now `internal/fence`, tested with the old code and
     with the released one (5d96ff5, 252853e). Until the daemon of T6-16 is merged nothing on
     m6-scale notices a missing fence; nothing there mounts v3 either.
     Look at again when v3 is stable: `LegacyChunk`/`ChunkLegacy` and reading v1/v2 blocks, which
     nothing makes any more; `pack.Open`, which only `rescue` may need.
  2. Only when v3 has replaced it in daily use: the v1/v2 write paths and the old cache
     (`pipeline`, `vfs/writes`, `vfs/nfs`, `fscore`, `cache`, `meta`). Until then it is the
     version that the owner uses, and macOS has no other.
- [x] T6-18 One program and one command to install it. **Wanted by the owner 2026-12-25.** `ospacefs`
  has the daemon in it, so `go install .../cmd/ospacefs@latest` is enough; version numbers;
  `ospacefs setup` for the keys; `mount` of an unknown name makes no old drive on Linux; release
  files for linux amd64 and arm64 with checksums and licences, a workflow for tags, install.sh,
  README. First release v0.1.0, published only with the owner's OK. Before it: T6-D11.
  Tried 2026-12-25: `go install .../cmd/...@m6-scale` works in an empty folder, 78 s, two programs.
  → **Built 2026-12-26** (43fbec5, 19eeec6, 27aaf29), reviewed twice. `ospacefs` starts itself as
  `ospacefsd` through /proc/self/exe; no other `ospacefsd` is ever started. Only `setup` and
  `config set` write config.yaml. **No `.env` of the current folder is read any more**, as it can
  belong to a foreign project and ran code or changed the bucket; `SPACEFS_ENV_FILE` names a file,
  and only `SPACEFS_*` is taken from it. Open before the tag: merge to `main`, start the workflow
  by hand (never run yet; its runner has an older kernel), the owner's OK.
  Later: say when variables choose another place than config.yaml; pasting all answers of `setup`
  at once shows the secret; staged files of an old drive under another cache folder are not
  found; an old drive with only deleted files is refused; arm64 is built and never run.

**Later — macOS** (no Mac to test on since 2026-12-25; Linux goes first)
macOS code must keep compiling. v3 stays off by default there until tested on a real Mac.
- [ ] T6-10 go-nfs durability fix (honest WRITE stability + COMMIT). Owns the go-nfs patch
  and `internal/vfs/nfs/`. Needs T6-05.

## Discovered Tasks

- [x] T6-D1 Conditional-write check follow-ups (`internal/store/condcheck.go`).
  → **Done 2026-12-25**: every racer connects before any sends; a two-step server with a
  1-20 ms gap was caught in every run, also with slow connects. Passed twice on live R2.
  Left for T6-16: shorten the clean-up limit after a cancel (up to 10 s on a dead
  network), and log how many racers won, lost or failed.
- [ ] T6-D2 v1 manifests are written with an unconditional PUT (`putManifest`,
  `rewriteManifestPath`), so a repeat after a lost response can overwrite a newer
  manifest from another machine. v3 avoids this by design. *Fix only if v1/v2 is used
  from several machines before the switch.*
- [ ] T6-D7 Repair of a poisoned log, in two parts. Design reviewed 2026-12-25; it replaces
  the void record (type 14) of ADR-023 by a healed checkpoint.
  **Part A, done 2026-12-25 (metalog; the drive rules come with T6-15):** tests that today's build stops cleanly at a ROOT of a newer
  format, keeps its write log and reports nothing as saved that isn't; ROOT is read every
  10 minutes; in `internal/drive` no rebuild and a clear message then. No new format.
  **Part B, after T6-16:** `ospacefs repair`: a dry run that names every affected file, then
  freeze by raising ROOT's format, wait, write the healed checkpoint, one swap of ROOT.
  Needs all machines updated. Covers a reused inode number and lost segments too, and a
  damaged page of a checkpoint: today it stops all further checkpoints.
- [x] T6-D8 Server time from the store API (Date of a PUT and of the ROOT GET).
  **Before log deletion is enabled (T6-11, T6-13).**
  → **Done 2026-12-25**: `store.WithServerTime`, `StoredRoot.ServerTime` and `MayTruncate`.
  R2 sends `Date` with PUT, 412, GET, HEAD and 404 (checked live). The 48 h rule alone was
  unsafe if a machine stalls during the PUT; the floor must also have been in ROOT for 2 h.
  T6-11 has to use these before deletion is switched on.
- [x] T6-D6 Keep enough R2 connections open (`internal/store/s3.go`).
  → **Done 2026-12-25**: 128 idle connections per host instead of 16; five bursts of 48
  parallel requests open 48 connections instead of 176. Live R2 store tests pass. The
  daemon should call `Close` on the backend when it stops (T6-16).
- [x] T6-D9 Cheaper catch-up in `internal/metalog/`. Ask for segment pos+1 with a HEAD
  (class B) and LIST (class A, 1M a month free) only if it exists; the log has no gaps.
  Then lower `missingFor` in the read path from 10 s to about 1 s. **Before T6-16.**
  → **Done 2026-12-25**: catch-up GETs the next 1, 2, then 4 segments and LISTs only when all
  exist, or once an hour. A commit looks at the following segment in parallel with its PUT,
  so it can't land in a gap unnoticed (one class B request per commit). Checked live on R2.
  Polling rule for T6-16 in metalog's doc.go. Known limit: the loss of the newest segments,
  or of several in a row, is noticed late.
- [x] T6-D10 Local index hardening (`internal/nsdb/`). A flipped bit in a page's cell count
  hides rows from a lookup, and one in a small index makes a partly loaded database look
  complete; either can publish a segment that others refuse. **Before v3 holds real data.**
  → **Done 2026-12-25**: a checksum for every page, checked at every read; old frames in the
  WAL are noticed; a list of all written checksums finds writes that the disk has lost.
  Schema version 5. 2,400 trials with random damage: no wrong answer and no false alarm on
  the last version. Stays unnoticed: an old page that is first read after a kill; a lost
  write of the WAL header together with the frames after it; a flip in the -shm file
  (belongs into doc.go). Idea for later: a row count and sum per table in `meta`.
- [ ] T6-D14 Save one round trip when mounting (`internal/checkpoint/mount.go`): give the Log
  the ROOT read first if it is at most 10 s old, with its server time and that of each
  fetched segment. Prototype of the T6-11 reviewer: 4.8 to about 4.1 round trips at
  200,000 files, no false success at any sleep point. After T6-16.
- [x] T6-D12 Faster loading of very large folders in `internal/nsdb/`. A folder of 200,000 files
  takes about 19 s, 12 s of it CPU in `fillInode` (4-5 lookups per row that mostly find
  nothing, single-row INSERTs, 40 commits). Bulk Fill for one folder with sorted entries,
  one range query for what is known, INSERTs of about 100 rows. Goal: under 4 s.
  After T6-D10.
  → **Done 2026-12-25**: 29 % less CPU at 200,000 files, about half if most names are known.
  No schema change, so under 4 s was dropped as a goal. Worth adding later: the reviewer's
  `TestD12Errors` and `TestD12UnknownFolder` (.git/review-artifacts/t6-d12).
- [x] T6-D13 `metalog.MemState` refuses a segment that nsdb and the checkpoint fold accept: a
  folder emptied, then removed and created again twice in one segment ("directory has -1
  entries"). `Log` and the resolver use the same `layer`. Found in T6-11, round 2.
  *States that disagree make machines diverge, so before T6-16.*
  → **Done 2026-12-25**: checked with a model without layers over 1,550 histories; correct
  logs replay the same on old and new builds. For T6-13: `Settled` followed by `DropStream`
  of one stream before the next commit publishes the floor again (harmless).
- [x] T6-D11 Old client (v1/v2): the orphan sweep at mount works from a manifest list that can
  be minutes old and deletes without checking again (`pipeline/recover.go`,
  `deleteOrphans`), so mounting on one machine while another saves can delete the new
  file's blocks. Found in the T6-14 review; the same is possible in the GC of a running
  client (`refs.go`). *Fix before the next release if v1/v2 stays in use.*
  → **Done 2026-12-26** (4fda65d, 796d641), reviewed twice. A block is deleted only if it is in no
  manifest and was uploaded 72 h before the manifests were listed, by the server's clock; a manifest
  is stored only within 48 h of the upload of its blocks. This comes on top of `gc_grace_seconds`.
  The clean-up at mount ends after 10 s. **For the release notes:** all machines that share an old
  drive need this version, and deleted data keeps its space for at least 72 h. Known gaps: a DELETE
  that is cut off can land later (after a network outage perhaps not only seconds later), and takes
  the block with it if the same content was saved again meanwhile, after 72 h unused; from about
  100,000 blocks on (estimate) nothing is cleaned up at mount; at 100 ms per request one mount
  deletes about 400 blocks, so a machine that never runs for 72 h at a stretch can gain garbage.
  Test gaps: a mount given up during the clean-up, `maybeStored` after a failed PUT.
- [x] T6-D5 Write log salvage tool (`internal/wal/`, `OpenSalvage`).
  → **Done 2026-12-25**: four review rounds. Reads a damaged log without changing it, writes
  the readable records to a new log, and swaps it in with one atomic exchange or not at all
  (killed 3,750 times, a complete log was always in place). The command comes in T6-16;
  its steps are in the `Salvage` doc comment. Small follow-up: `Rewrite` should check that
  the directory is still the one examined, or it can report losses that aren't real.
- [ ] T6-D15 Compare chunking algorithms before v3 holds real files (T6-16); a change later
  means that edited files find fewer of their old chunks again. `jc-v1.1.0` of the library
  we use (go-cdc-chunkers) against `fastcdc-v1.0.0`, at 256 KiB / 1 MiB / 4 MiB. First
  measurement on a busy laptop, 256 MiB of random data, one core: fastcdc-v1.0.0 325-380
  MB/s, jc (legacy) 1,270-1,630 MB/s, SHA-256 460 MB/s. Not a bottleneck for uploads, so
  switch only if reuse after edits is as good and the chunk sizes stay close to 1 MiB.
- [ ] T6-D16 Skip versions that nobody needs (`internal/ingest/`). A file that is saved many
  times while offline is uploaded once per save: 200 saves of 1 MiB through a temporary
  file and rename took 200 MiB and 31 minutes, 2 MiB and 25 s when saved in place. Drop
  versions in between that were never sent. After T6-09. Found in its second review (N9).
- [x] T6-D17 Ingest and packs that the collector has refused or deleted (`internal/ingest/`).
  **Before deletion of packs is switched on (T6-13).** After a refusal keep the packs that
  were accepted, or a slow upload starts over again and again (repro in the T6-13 design
  review); an event after several refusals; a complete later save replaces a parked change
  of the same file; list, save elsewhere and discard parked changes.
  → **Done 2026-12-26** (249cb28, commands in 30aff50: `ospacefs changes list|save|discard`), reviewed
  with crashes, full disk, damaged records and v0.1.0 on the same write log. A change is parked if
  the log has a pack that it needs as deleted. Not done, all small: Waiting and Delayed events only
  reach the log, not `status`; Discard holds up renames for as long as it waits for the disk;
  `tied` is quadratic with very many parked files; ForgetPack, if it is ever built, must not make
  a change park whose content is still there; an upper limit for the debt in TestCreditStuck;
  missing tests for the planted mistakes in `.git/review-artifacts/t6-d17`; a rename of a file with
  a parked change that is deleted later waits until Discard. T6-D28 is still open. While an
  unmounted space finishes its uploads, `changes save` is nearly always refused.
- [x] T6-D18 `ospacefs unmount` can stop a program that has nothing to do with it
  (`internal/daemonctl/`): the registry knows a daemon only by its process number, which can
  belong to another program after a restart of the computer; SIGTERM, then SIGKILL after
  15 s. Store the start time of the process and signal only a match. In the current
  version too. Found in the T6-16 design.
  Later, all rare: a folder name that is not valid UTF-8 in an entry of an older build; a
  "cannot tell" that lasts because of another user's process; one state folder shared by a
  container and its host.
- [x] T6-D19 In the current version, `ospacefs unmount` can lose the last changes
  (`internal/vfs/mount.go`, `internal/vfs/writes`, `internal/daemonctl`): the daemon uploads
  for at most 15 s and is killed then, `unmount` reports success, and the next mount
  deletes the files that wait for upload. Show how much is left, wait for it, and say so
  if something was not uploaded. Never delete staged files of a stop that was not clean.
  v3 does not have this. Found in the review of T6-D18.
  Also in this task, found 2026-12-25 while building it: a save during the background upload
  of the same file can be replaced by the older state; a change in the middle of a file whose
  stored version cannot be read right then stores zeros around it. Both without an error.
  → **Done 2026-12-25**, after three reviews: `unmount` waits as long as uploads get on, keeps
  what could not be uploaded in `unsaved/` and says so; the kernel's write-back cache is off;
  `rm` and `mv` change the bucket first. Follow-ups: T6-D22, T6-D25, T6-D27. T6-D26 is older.
- [x] T6-D20 A machine never publishes an inode number that it has not judged
  (`internal/metalog`). Today a number that the partly loaded state does not know counts as
  free, so a copied or restored state folder can create one that is taken, and then no
  machine can replay the log any more. Look up every number that this open Log has not handed
  out itself. No format change. **Before the first release of v3**, as older builds in use
  would keep the gap. Found in the review of T6-15.
  → **Done 2026-12-25**: ADR-023 item 14, `(*Log).NewIno`. 10,000 new files cost no extra
  request; 1,000 left over from before a restart cost 54 reads at 200,000 files.
- [ ] T6-D21 Follow-ups for `internal/drive` from its review (none loses data). After T6-15.
  **Before the owner uses it daily:** status says that the number of waiting changes is not
  known during a repair, not 0; a write log that cannot be opened again shows up as a problem;
  closing wakes calls that wait for a repair; `d.times` and `touch.inos` stop growing.
  Then: the format file is written under the lock; `newMark` is synced; a running checkpoint
  stops when the drive becomes held; no `x.Close()` with `d.mu` held; waiting renames and
  removals behind a full write log can be cancelled; tests for the planted mistakes 02, 03, 04,
  05, 16, 17 and 18 of the review.
  Also: merging thousands of folders is slow (3,000 took 18 s, one stat can wait 1.6 s);
  the upload of a file whose ID was given up can wait until the next round of the keeper;
  `TestMergeMany` (3,000 folders) and `TestMarksWhileFull` fail on a busy machine. In today's
  version `TestUnmountOld/the_daemon_ends_by_itself` (cli) does the same.
- [ ] T6-D24 Follow-ups for `internal/ingest` from its reviews. 2 comes first, it matters for tens of
  thousands of files. Tests named R09 are in .git/review-artifacts/t6-09.
  1. Open gets slow with the square of the number of renumbered new files or folders: 8,000
     folders 6.6 s, files 0.14 s. `orderSteps` should run once after the loop.
     `TestR09ManyNumbers`
  2. `spread` and `Adopt` get slow with the square of the number of files (N18).
     `TestR09AdoptMany`, `TestR09AsideMany`
  3. In a crash loop, the rest of a commit that was cut in half is sent again without taking
     credit: 26 to 29 requests in 200 crashes with -race, 0 without. `TestCredit` counts them.
  4. A folder that was set aside sends a rename with `Replace` = the user's folder of that name.
     The log doesn't replace it, not even an empty one, as it stands under another name; the
     change should not name it at all. Seeds 430150 and 440167 (430090 looks the same, not
     analysed to the end). `TestLateFolderReplaces` passes.
  5. After a restart, a rename onto a new file also waits for what the file that it replaces
     waited for. Needless, nothing gets lost. Seed 200540 with -model.nsdb. `TestNeedlessWait`
  6. A new file can be unreadable for a moment after a restart until its rename has landed, and
     cause one unnecessary conflict event. Seeds 430076 and 420215, no directed test.
  7. A type 12 mark, or a change that is parked or set aside, keeps Flush failing for good, and
     no command shows or drops it (N20). Needs List, Save and Discard; the design is in my final
     report. No test.
  8. A folder that is behind (N15); OpenBase with another version (N16) and a stale read (N17);
     the contract of Adopt (N19). `TestR09FolderBehind`, `TestR09OpenBaseTwo`
  9. A replaced conflict copy comes back once after a crash (N21). `TestR09CopyUsed`
  10. A new folder whose creation can't be read and that is gone in the log: files put into it
      are set aside, and unrelated commits are sent twice (T6-D28 fixes the second half). No
      test of its own.
  11. A creation whose number lies in a damaged page of the checkpoint, and that is in a commit
      already, stops the upload. No test.
  12. SetAttr keeps the caller's pointers for mode and time; it should copy the values. No test.
  13. After a restart, a refused creation of 10 nested folders needs one commit per level; many
      separate saves over unsent files go one by one (100 saves: 100 commits). Measured by hand.
      10,000 files in 40 new levels took 3.5 minutes (simulated, 8 s with a Flush).
  14. The replay check compares nodes and not inode numbers, so it could miss a missing order
      between a late node and a newer one of the same file. 610 random runs with the stricter
      version found nothing. No test.
  15. `TestFullVariants` has a fixed limit of 25 s and fails on a busy machine; it should watch
      for progress. The default suite takes 35 to 46 s instead of 20 s, the race suite 2 to 4
      minutes instead of 90 s.
  16. Mutants that need to be planted again, as they didn't compile or their code has changed:
      fold, seen, spread-folder, blocked-first, b10-any, b11-loopread, newer-false.
  17. Better way for T6-D35 without a network: take over each outcome as it comes, not the whole
      group at once.
  18. **Before a command salvages a log.** A file can come back without its first bytes,
      unreported, hiding the good one: a power loss brings back a part of its finished records,
      the done record that calls them finished can't be read, and a salvage loses that done
      record. Seed 700554 with -model.nsdb, `TestLostBarrier`; both ways are fixed in 2d7c176
      (t6-d24-barrier), not reviewed; also to run: -race and longer random runs with a salvage.
      Also there: an older complete state of the file can come back as a conflict copy. Without
      damage it can't happen (two agents, separately).
- [x] T6-D26 **Loses data in today's version.** Blocks of a deleted or changed file are deleted from
  the bucket although a new file uses them. A delete queues the blocks for 5 s (an edit for
  300 s); `ensureChunk` finds such a block still there and doesn't upload it; the GC then asks
  `SpaceRefs`, whose list of manifests is up to 30 s old, or the new file has no manifest yet.
  `close` has reported success. Seen: 60 small files deleted, 10 copied back after 1 s, all 10
  without blocks (`TestRV9SomeFilesComeBack`, `TestRV8DeleteAndCopyAgain` in
  .git/review-artifacts/t6-d19). Fix within one daemon: a commit takes the key off the GC's list
  before it skips or uploads a block, and waits if it is just being deleted, in `ensureChunk`
  and `Flusher.PutBlock`; also for the forced clean-up at the end. Two machines: see T6-D11.
  → **Done 2026-12-25**: claims in `internal/pipeline/claims.go`, a list of manifests that is begun
  after the key was queued; 1,000 deletes cost about 6,000 requests instead of 242,000. An upload
  of old content could count for a file that was emptied and written anew; fixed as well.
- [ ] T6-D30 Follow-ups of T6-D26 (tests in .git/review-artifacts/t6-d26):
  1. Only the import cared, which is dropped, so low priority: a block can be longer than its manifest says (write 100
     bytes, longer by truncate, sync, shorter again). Reading is right, but the importer leaves
     the file out. The importer is gone since T6-17.
  2. A DELETE without an answer that arrives after the block was uploaded again loses the block.
     Use the client without repeats (`once`) for blocks, and look again after the manifest.
  3. Tests for planted mistakes that lose content and that nothing catches: "no list" counts as
     "not in use"; a list counts for longer than 30 s; a write only raises the block's own number.
  4. A block that nobody needs can stay until the next mount if the list gets too old in between.
- [ ] T6-D27 Follow-ups of T6-D19 (tests in .git/review-artifacts/t6-d19):
  1. Soon: a program that reads a file while it is deleted or replaced can get an I/O error
     (`TestRV8ReaderSlowManifest`); for `rm` this is new since T6-D19.
  2. `unmount --force` can report success if the daemon is killed while it stores the last files
     (`TestRV7KilledDuringForce`). The daemon should write down at its end which files are
     neither uploaded nor kept; without that note `unmount` reports an error.
  3. A failed truncate stays pending if the time of the file is set just then (from reading).
  4. A waiting `mv` holds up all others, and `ls` of the same folder; two files of one name
     after a kill between the steps of `mv`; a manifest upload that was given up can arrive
     after `rm` and bring the file back.
     Soon: if the delete of the replaced file fails, its changes were uploaded after the new
     file, and the daemon ends before it has deleted it, the old content wins at the next mount
     and hides the new one, which is still in the bucket.
  5. Tests for planted mistakes that nothing catches (mut3-result.txt): readers keep the old
     version after an upload (take over `TestRV2Holes`); a read behind the stored end doesn't
     clear the buffer; a write while the daemon stops is accepted; the old name is not uploaded
     again when `mv` fails here after its upload; a write in the middle of a file during an
     upload counts as an append. Not tried yet: a full disk, 90 s shutdown with large files.
- [ ] T6-D28 Safety net in `internal/ingest` for commit records that are whole but don't fit what
  replay has worked out. **Before real files go on a v3 drive.** Today one such record makes all
  open commits count as unreadable, and everything is sent again (B14, B17, B18: second copies).
  The record holds the transaction's ID, all its operations and the numbers of the write log
  records it covers, so no format changes. Instead: only this commit is treated apart; the first
  commit after Open sends it exactly as recorded under the same ID, which finds the old outcome
  or lands it now, and nothing else goes before it. Landed: the changes it covers are finished.
  Refused: they go on as new ones. A counter in Stats, a line in LastErr and the log, and tests
  fail on any count above 0. Not covered: a file that replay has dropped with its deletion can
  come back once; missing or damaged records; two commits that create one number.
- [ ] T6-D29 Today's version: fewer requests for the clean-up. A single change or delete still costs
  one GET per file in the space, because the GC reads all manifests before it deletes blocks.
  With 10,000 files, about 1,000 separate changes a month use up R2's 10 million free reads.
  Wait longer after changes, so that one reading serves many of them (for example once an hour,
  and at the end), and ask the list for what has changed instead of reading every manifest.
  v3 has no manifest per file and doesn't need this. Also: the GC section of
  specs/architecture.md after T6-D26.
- [ ] T6-D31 Notice a copied state folder (backup, cloned machine, restored folder) when it is
  opened, and give it an identity of its own before it sends anything. **Before real files go
  on a v3 drive.** Several bugs in `internal/ingest` needed two processes with one write log
  (B14, B16, B19, B20: second copies, a file in the wrong folder, a lost change). Each is fixed
  for itself; this closes the kind. Must also cover a copy taken while the drive is in use, and
  must not lose what is only in the copy. Input: the report of T6-09.
  From the review: a copy must neither end the old stream nor send anything under the old
  numbers when it is opened. A snapshot of a whole machine, or a folder put back in its old
  place, looks like the original from inside, so noticing it needs a mark in the bucket. The
  fixes of B19 and B20 stay in any case.
  Also open there: an editor saves twice while offline over a file that is in the log already, and
  the number of the first save is taken. Then the first save gets the name and the newest one
  lands beside it as a conflict copy, with an event (`TestReplacedNumberTaken`). If this task
  doesn't cover that, the whole chain has to go into one transaction.
  From the author of T6-09:
  - What identifies a log today: the random ID of the write log (`WAL.ID`, in every intent and
    done record), the stream IDs with their transaction numbers (types 1 and 9), and the ids and
    inode numbers in the records. A copy has all of them unchanged, so from inside it can't be
    told from the original; that takes a mark outside, such as in the bucket.
  - What a copy would have to change before it sends anything: a new write log ID, with its done
    records and intents translated as `Adopt` does; a stream of its own, without ending the
    inherited one; and new inode numbers for everything that isn't sent yet. An open commit is
    the hard case: the original can send it too.
  - It would have prevented B14, B15, B19, B20 and the cases with a number that was taken: the
    replaced file (`TestReplacedNumberTaken`), the chain of saves, the hidden second file (seed
    91182), and the replaced file with a rename of its own (`TestR09Mixed` with -r09.sound
    -r09.take, seed 130021). Not B17, B18 and B21, which need no copy.
- [ ] T6-D32 `Rename.resolve` in `internal/metalog`: a target that is not a file must never match a
  `ReplaceSeen` other than 0. Today a rename over one of our own new files whose number belongs
  to somebody else's symlink replaces that symlink. **Before real files go on a v3 drive**: this
  rule decides how each machine replays the log, so machines with different builds would come
  to different trees. Needs a note in ADR-023 and a test with an old and a new log.
- [x] T6-D33 Load the small files of a folder together. **First after T6-15.**
  Measured on R2 2026-12-25 (577efe7, one run, laptop busy) with a React/Vite project of 4,377
  files, 75 MB: `npm install` 19.3 s on the drive, 17.6 s on the local disk; build 9.4 s and
  7.3 s. On an empty second computer the first build takes 192 s, with about 220 reads one after
  the other, the next one 11 s. `readpath.WarmUp` does it with few requests and is tested, but
  the drive never calls it. Better, by the
  author of T6-15: after the second miss in the same pack fetch the whole pack (16 MiB at most);
  its footer lists hash, place and length, and the cache finds chunks by hash. The files of this
  build lie in at most about 20 packs. It needs a limit for scattered reads, must not push
  out what is in use, and the file asked for must not wait for the whole pack.
  → **Done 2026-12-25** (d52c5fb), reviewed. On the real R2, 1,000 files of 4 KiB and one of
  50 MiB: first read on a second computer 80 s instead of 18 minutes, with 73 GETs; after a restart
  of the daemon 8 s with the mount, 7 GETs. At most 2 whole packs are fetched at a time; it pauses
  if the line is slow, or if 1 GiB in an hour was fetched and hardly read. Daemon defaults: GOGC=50 and
  64 MiB for the RAM part of the chunk cache.
- [ ] T6-D34 Limits seen with npm, for the README: no hard links (EPERM; esbuild falls back to its
  start script); a file watcher does not notice changes of another computer, the files are
  right. Later: can the kernel be told so that inotify reports them?
- [x] T6-D35 Two programs and a brand-new conflict copy. **After v0.1, before real files**
  (begun on t6-d35, e377d0a: ingest gives `ErrLanding` and the drive waits; state in
  .git/agent-tools/t6-09-report.md). Found in the review of T6-15 (`TestRVApplyGap`, `TestRVGapNoRepair` in
  .git/review-artifacts/t6-15), fails every time when the gap is forced. Another machine's save
  turns the open version of program A into a copy; before ingest has taken over that outcome,
  program B opens the copy and writes, and A writes too. After a repair, or when one handle of A
  is closed and another stays open, A goes on in B's version. No write is lost, but A's are
  spread over two files. The gap was 0.1-34 ms in tests, but it can last as long as a network
  failure if the log splits the group over two segments (by reading). A crash or restart does
  not lead there, as no file stays open, but B's change then has no name until it is uploaded;
  after that it is a second copy, with an event. Proposal: ingest does not show an entry whose
  version is that of a write in the commit under way, as it does for new files already
  (`Ingest.child`). Does not hold up the merges of T6-09 and T6-15: nobody uses v3 yet.
  → **Done** (9b83582), reviewed twice. Who changes a brand-new conflict copy waits until ingest has
  taken over the outcome, mostly milliseconds, at most 10 s (then EBUSY, nothing done; only if the
  network goes away in the middle of a commit). One machine alone never waits. Known limits: a page
  of a mapped file does not wait, so the copy can still become two files, with nothing lost; a copy
  that a third machine has changed again is not recognised. Later: `engine.load` should check its
  time limit before each repeat, not only while it waits.
- [x] T6-D36 Reading without a network. **First after v0.1, with T6-D33.** What is uploaded is not
  put into the chunk cache, so a file that was saved here cannot be opened without a network
  until it has been read here once (EIO). Ingest has the chunks in its hands: put them into the
  cache when they land. Also: the first GET of a read gives up after a few seconds, long before
  `ReadTimeout` (60 s), so a short outage of the Wi-Fi ends a build with EIO; a read should go on
  trying for longer. Found by the soak of T6-16 (`TestV3Soak`, 2026-12-25).
  → **Done 2026-12-25** with T6-D33: uploaded packs go into the chunk cache (10% of a full one),
  and a GET that a reader waits for is repeated until `ReadTimeout`. Soak with network cuts: no
  failed read in 8 minutes, before 370 in 20 minutes.
- [ ] T6-D37 Follow-ups for the daemon of v3 from its review (none loses data in normal use):
  1. → **Done 2026-12-25** (81dc408): each of two `sync` at the same time names every file that nobody
     had been told of when it began. Gap: `ospacefs` dies after the answer and before it prints it.
  2. `mount` of an unknown name makes a drive of the old format. Say "run `ospacefs create` first"
     instead. → **Done 2026-12-26** in T6-18.
  3. Drive also visible through a bind mount: a daemon that hangs after a kill is not freed.
  4. `/debug/pprof` can be read by other users of the computer (no secrets found).
  5. After a failed mount the text can speak of changes that may not be uploaded, with none left;
     `--json` lists a crashed drive under "mounts" and "waiting".
  6. Tests: the mount probes when the kernel hangs, no access to the connection, a dead mount seen
     by statfs only, planted mistakes for the new code, CRASH_FULL=1, a disk that is really full,
     kernels before 6.15. Delete trydrive when nothing uses it.
  7. The review findings under T6-16 that can wait.
  8. → **Done 2026-12-25** (f126c61, db682b8): the bucket is on disk, about 4 GB in 12 hours. From
     3 hours on it compares the memory of one daemon in the last hour with the second.
     **Owner, 2026-12-25: no 12-hour runs, to spare the SSD; one hour at most.** So the memory over many
     hours stays untested; look at it in daily use. The run begun at 23:45 was stopped after 13 minutes
     without a failure. It does not see a leak below about 8 MB an hour, and only logs the
     open cache files, 2 to 3 more with each start (T6-D38).
- [x] T6-D38 Follow-ups for the fast reading (T6-D33) from its review, none loses data:
  1. The short last chunk of a large file counts as a small file: reading the start and end of
     60 photos of 3 MB fetched 220 MB instead of 65 MB, with 72 requests instead of 120.
  2. If the disk of the cache hangs, each uploaded pack waits 2 s for it; skip the cache for a while.
  3. Reading the same cached files again and again raises the limit of 1 GiB for unused data.
  4. Take over the reviewer's tests for the planted mistakes that were not found, and the one with
     overwritten buffers (.git/review-artifacts/t6-d33).
  5. Each start of the daemon leaves up to 4 small files of the cache behind, all of them open: 81
     after 60 starts in the soak. They are only removed with the budget; put small ones together.
  → **Done 2026-12-26** (14035bd), all five, reviewed: 65 MB for the 60 photos, 10 GETs for 1,000
  small files, at most 7 segments after 60 starts. Later: after a restart a half-full segment with
  ordinary chunks can go on as one for unread ones, which are pushed out earlier.
- [x] T6-D39 A conflict copy that cannot be opened. **Done 2026-12-25** (d2be53e), reviewed. If a program
  closes a file just when the drive finds out that it became a conflict copy, the forgotten node
  gets the number of the copy, and each open says "file no longer exists" until the daemon starts
  again. The content is safe. Needs a second machine. Found in the review of T6-D35
  (`TestR09Dropped`, trial fix in .git/review-artifacts/t6-d35).
- [ ] T6-D40 A file replaced by a late rename, found 2026-12-26 with `TestFoldAsSent` (once in about
  500 runs; v0.1.0 has it too). A folder made here and one that another machine has renamed to the
  same name become one folder. A program that still holds the ID of the other one, and renames onto
  a name that is in both, then replaces a file that it may not know of, without a conflict copy or
  a message. By path it can't happen: the old name is gone. It is the same with any file that
  arrives just before a rename onto its name, and as on any file system the target of that moment
  is replaced. So this is no fault of the merge of folders; keeping both would need a rule for all
  renames onto a file that has just arrived. Rare, decide later.
- [x] T6-D41 Go 1.27 (`go 1.27.0`, `toolchain go1.27.5`). **Done 2026-12-26.** No change of the code. The
  tests found three that depended on timing or order, all with Go 1.26 too: `TestDiskFaultsPassThrough`
  and `TestReadReleased` are repaired; `twoFolders` (`TestFoldAsSent`)
  as well (0daa698).
- [x] T6-D42 `unmount` sometimes said that the daemon was still running (exit code 1), although it had
  uploaded everything and ended. **Done 2026-12-26** (e08e8ee). The threads that were left were counted
  in the list /proc/PID/task; if one ends while it is read, the kernel leaves out those after it.
  Now the number comes from /proc/PID/stat, with the state. Later: a message that fits if the path
  of the socket is too long (a very long XDG_RUNTIME_DIR); `systemProcKilled` reads the same list.
- [ ] T6-D43 `TestFolderOfSmallFiles` (`internal/readpath`) wants exactly 10 GETs and sees 11 or 12 in about
  one run of four on a busy machine. Not from a change of the code (the same program byte for
  byte). Is it only the test, or do readers get more requests than needed if they are slow?
  `TestNoSweep` has the same: 3 GETs instead of 2 in 7 of 200 runs. The content is always right.
- [x] T6-D44 A file that is written once and then stays open was not uploaded after 30 s, only when it was
  closed or something else changed in the space. Also in v0.1.0; there `ospacefs sync` helps.
  **Done 2026-12-26** (4a38232). A program that writes less often than every 30 s can cost up to twice
  as many requests now, at most about 260,000 a month and space.
- [x] T6-D45 `keeper` (`internal/drive/poll.go`) slept for 20 times as long as its last check took. If one
  was slow (busy machine, bad network), that was up to 10 minutes, in which an uploaded file still
  counted as changed. Also in v0.1.0. **Done 2026-12-26** (d5fa704): 5 s at most. For a closed file it made
  no difference. For one that a program keeps open, changes of others were seen late, and a write
  in that time became a needless conflict copy. Nothing was lost.
  And a1d0561: `sync` and `unmount` no longer say "upload stopped" just after ROOT is right again.
- [x] T6-D46 After a mount with unsent changes whose old pack is gone, the upload could wait for 30 s before it
  began: `Drive.Open` set the engine without the lock and before `ready` existed. Also in v0.1.0.
  Nothing was lost. **Done 2026-12-26** (d37a62b), reviewed, the whole of `drive` with -race: 123 of 123
  (in parts; in one process it needs more than 4 GB). `cleanup --now` says what is left over and
  when it goes, and the texts say that it can take months above 8 GB.
- [ ] T6-D47 Two pending nodes can have the same file number after a restart: a change became a conflict copy,
  the process ended before it knew that, and then both the file and the copy were written. Also in
  v0.1.0. Found by `checkReplay` in `TestWorld`. **Tests done 2026-12-26** (0aa3268, narrower in d5563a2):
  `TestTwoNodes` shows that the upload loses nothing. What is left is T6-D48. Using the rule of the replay
  in the running process as well did not help (tried).
- [ ] T6-D48 A file can change under its name between a look and a delete, and then the delete hits a text that the
  user has not seen: after a conflict the text of the other computer, after T6-D47 one of their own.
  There is no copy and no message. Also in v0.1.0, and like in other synced folders. In README.md.
  Confirmed by a test (`.git/review-artifacts/t6-d47/review09_look_test.go`). To decide: keep what a
  delete or a replacing rename hits, if it came from elsewhere a short time ago, as a conflict copy or
  in a list that can be brought back. Needs a design (settling and replay).
- [ ] T6-D50 **A read fails with EIO if the program gets a signal and the bucket needs more than a second.**
  Measured with v0.2.1 on 2026-12-26. The kernel sends an interrupt for any signal, also a harmless one:
  Go programs send themselves SIGURG all the time. `interruptGrace` in fusefs ends the request 1 s later,
  and the program sees EIO. On R2 in 2 of 5 cold reads of 3,000 files with 256 threads; on a slow local
  bucket once SIGURG was sent, never without. The files are right, the next read works. Only a program
  that is being killed should end a read early.
- [ ] T6-D51 **Opening files gets slower with many threads.** v0.2.1 on a laptop (i5-1135G7), hot files of 4 KiB:
  27,500/s with 8 threads, 6,100-6,900/s with 256. `nsdb.read` keeps 8 connections (`maxIdle`) and opens
  a new one for each reader above that: about 60% of the CPU. Tried with at most 8 readers at once:
  32,700/s with 256 threads, and 12,900 instead of 4,200-5,000/s after a new mount (one run each). It
  needs a check that no read waits for another one inside it. After that: do not ask SQLite for each open.
- [ ] T6-D52 With 30,000 files of 4 KiB in 100 folders, 256 threads and 40 ms to the bucket, a new computer sent
  22,800 GETs (1,035 files/s); without the delay about 1,000. So the sweeps of T6-D33 did not help
  there. With 3,000 files and 150 ms they did (about 250 GETs). Find out why. It costs free requests.
  On R2, 3,000 files took 23 s, and the mount before that up to 16 s.
  Tools for all three: `.git/review-artifacts/bench-v021`.
- [ ] T6-D49 `TestWorld/80054` once: `checkTouch` says that two new files "have a name in common and no order". They have
  one name in two folders that became one in the log. Not again in 150 runs. By reading, the second one gets
  a conflict name and is reported. Dump: `.git/review-artifacts/t6-d47/name-in-common-80054.txt`.
- [ ] T6-D25 Today's version, found while fixing T6-D19:
  1. A file that was stored and then grew with a gap behind its end (sparse files: disk images,
     some databases and downloads) was stored too short, with bytes in the wrong place. T6-D19
     stops that, but files stored that way before stay damaged. Find them (size of the manifest
     against its blocks) and name them in `status` or a check.
  2. `rm -r` reports errors although everything is deleted: the drive drops a folder as soon as
     it is empty, so `rm` no longer finds it.
- [ ] T6-D23 Follow-ups for `internal/vfs/fusefs` from its review. After T6-15.
  Reading only the start of many files (previews) fetches far more than it uses: 182 MiB for
  3 MiB with 24 files; dates outside 1678 to 2262 are stored wrong; new folders don't inherit
  setgid; one slow read can delay all notifications; `trydrive` leaves a dead mount when its
  terminal is closed. Not tested yet: other users, retries of the notifier, memory with many
  open files, 100,000 files after a restart.
  From the last review: the sentence on `syncfs` in the package doc (it starts sending mapped
  changes, but returns before they have arrived); TestAppendStaleEnd fails now and then on a
  busy machine; TestLateAnswer and TestLateListing should skip on kernels whose listings carry
  no attributes (6.8), before CI runs them.
- [ ] T6-D22 Today's version: if the answer of the bucket to a rename or truncate is lost, the
  program hears of a failure although the bucket has changed, and the drive then shows
  something else than the bucket (`internal/vfs/writes`). Look again before giving up. v3 does
  not have this. Found in the review of T6-D19; its tests are `TestRV...Ambiguous`.
- [ ] T6-D4 Chunk cache: move eviction to the background. On a saturated disk 1 MiB misses
  still wait about 1-2 s at p99; small misses are fine. Not needed before the switch.
- [x] T6-D3 Scale harness follow-ups (`internal/scaletest/`). **With T6-11:** add a cold
  mount with GETs faulted on metadata packs only, which must fail, so a process-wide page
  cache can't hide metadata reads. Also: raw network errors injected before a conditional
  PUT should be ambiguous, cap the Gate's total hold time, keep read errors while peeking.
  → **Done 2026-12-25** with T6-11.

- [ ] T5-D1 v1 commit resurrects truncated-away bytes on shrink-then-sparse-
  regrow: fixed `compose` reuses untouched base blocks (and merges base
  suffixes) without consulting the truncate low-water mark, so e.g.
  truncate(0) + write at 5 MiB publishes the old blocks 0–1 instead of
  zeros (proven 2026-09-03 with a throwaway probe: seed 2×512 KiB,
  truncate 0, write 8 B at 5 MiB → manifest references old keys in
  [0,1 MiB)). CDC path is immune (lowWater-gated reuse/holes + discard
  seeds, locked by TestCDCSparseAfterFullTruncate). Fix = gate v1 reuse
  and base-merge reads below frozen lowWater (FrozenView.LowWater already
  carried); verify with the probe as a regression test + full suite.
  *Verify: new TestCommitSparseAfterTruncate asserting zeros; `go test
  -race ./internal/pipeline/`; live daemon still on v1 until T5-04, so fix
  before any v1 production reliance debate — narrow, corruption-class.*

- [ ] T2-D3 In-process block-presence memo: map-backed lookup replacing the one
      remaining per-RPC SQLite query (`IsBlockCached`); SQLite stays as
      checkpoint/persistence; evictor + WriteBlock keep memo coherent. Requires
      documenting single-daemon-per-space assumption. Target: rand-4K warm
      IOPS ~5.5k → 8–10k. *Verify: BenchmarkWarmSubBlock + fio rand-4K delta.*

- [x] T3-D1 Eviction sweeps could interleave (background evictor kicked per WriteBlock
  plus any direct caller) and double-evict past the low watermark using stale byte
  counters — reproduced as a consistent TestEvictionHonorsLRUAndPins failure. Fixed by
  serializing `evictToTarget` with a per-Cache mutex.
  *Verify: `go test -count=10 -run 'TestEviction|TestBudget' ./internal/cache/`.*
  → **Done 2026-08-25.**
- [x] T3-D2 TestCachedReaderHitMissAndDedupe shared one destination buffer across
  concurrent ReadAt goroutines — violates the io.ReaderAt concurrency contract; race
  detector fired once scheduling exposed it. Fixed test-side (per-goroutine buffers).
  *Verify: `go test -race -count=3 ./internal/cache/`.* → **Done 2026-08-25.**
- [ ] T2-D2 Run the M2 exit scrub at true 10 GiB scale when bucket storage allows
  (R2 free tier caps at 10 GB total). Until then M2 exit stands on the 320 MiB
  demonstration in M2-baseline.md. *Verify: bench.sh JSON at 10 GiB scale.*
- [x] T2-D1 Served-path performance defects found during first real fio run:
  whole-block materialization per 32 KiB NFS RPC; per-hit SQLite write txns
  serializing the read path (91% of CPU); prefetch re-reading resident blocks;
  connection churn / fcntl lock storms. Fixed via `Cache.ReadRange` exact-range
  serving, gated batched `TouchAllStale`, range presence probe, single prepared
  connection. Warm fio: 3–7× across profiles; dd replay 81 s → 18 s.
  *Verify: BenchmarkWarmSubBlock 13 ms → 2.0 ms/op; live table in M2-baseline.md.*
  → **Done 2026-08-25.**
- [x] T1-D2 Verify FUSE transport on a real Linux host (fuse3) to close M1's Linux leg;
  also re-check go-nfs behavior on macOS 26.x before broad release.
  *Verify: demo-read.sh passes with TRANSPORT=fuse on Linux.*
  → **Done 2026-08-29 (Linux leg)**: Ubuntu 24.04 host — `ospacefs mount` uses FUSE
  `rw` / mode=read-write (shared `internal/vfs/writes`); text + 4 MiB copy, sha match,
  unmount, remount, sha match again. macOS NFS still green via `demo-cli.sh`.
  macOS 26.x go-nfs re-check remains open.
- [x] T1-D1 Resolve macOS mount transport — jacobsa/fuse ↔ FUSE-T 1.2.7 broken upstream
  (proven via hellofs isolation). Full evidence, repro, and fix directions in
  [specs/issues/ISSUE-001-fuset-mount-failure.md](issues/ISSUE-001-fuset-mount-failure.md).
  → **Done 2026-08-25**: library validated standalone first (see
  specs/research/2026-08-25-go-nfs-validation.md), then integrated per ADR-012.
  ISSUE-001 §8 acceptance checklist passes end-to-end against live R2.

---

## Session Log

**2026-09-03 — T5-03: CDC write path landed**

`CommitCDC`/`EnableCDC` + `Staging.OpenCDC` + `blockCommitted` + flusher
gate + `chunker.SplitFunc`. 21 CDC tests green incl. `-race` (edit-reuse,
shift, dup-converge with 0 PUTs, tail/empty, no-op stability, shrink incl.
boundary + GC reclaim, extend, mixed v1→v2, CAS rebase, racing appends,
journal entries, backfill guard, sparse-after-truncate, 15-case spans).
Found live while testing: (1) my own concurrent-assertion compared unequal
lengths (impl was correct — firstDiff=-1); (2) staged zero-prefixes over
existing data need the backfill discipline → loud guard, not silent zeros;
(3) genuine latent v1 corruption (shrink-then-sparse-regrow resurrects
truncated bytes — proven by probe, CDC immune) filed as T5-D1, not fixed
here. Full suite + `-race` green; lint trio clean on touched pkgs (repo-wide
`make lint` still red on the same 6 pre-existing files); `CGO_ENABLED=0` ok;
architecture §5.2 CDC note added.
**Next:** T5-04 read path offset-based (then daemon opts into CDC).
Blockers: none (T5-D1 tracked separately).

**2026-09-03 — T5-02: manifest v2 codec landed**

`proto` gains `Block.Off` (always serialized), `ChunkingParams`,
`ChunkHash`/`FileHash` with format validation, v1-off derivation in
`Decode`, strict split `validateV1`/`validateV2`, offset-based `BlockSpan`,
`IsCDC()`. 18 tests incl. byte-exact v1 fixture, bogus-off overwrite lock,
~40 v2 breakers, structural-acceptance of unknown algos. Strict validation
surfaced two real call-site gaps pre-commit: `committer.build` now stamps
`Off` (1 line; v1 JSON gains explicit off, tolerated by all readers) and the
test helper sets it. Full suite + `-race` green; gofumpt/vet/staticcheck
clean on proto+pipeline; `CGO_ENABLED=0` build ok; architecture §4.2b added.
**Next:** T5-03 pipeline CDC write path. Blockers: none.

**2026-09-03 — T5-01: chunker adapter landed**

`internal/chunker` wraps plakar `fastcdc-v1.0.0` (pooled `*[]byte` buffers,
eager size validation, owned-copy chunks, Split/SplitReader). 11 unit tests
green incl. `-race` (geometry, determinism, pooled==plain, copy isolation,
8-worker sharing, 64 MiB resync ≥90%, dup == 1.0). Full `make test` green;
`CGO_ENABLED=0` build ok; package clean under gofumpt/vet/staticcheck
(SA6002 pool-pointer fix applied). `NOTICE` updated with ISC attribution.
Repo-wide `make lint` still red on 6 pre-existing files — left untouched.
**Next:** T5-02 manifest v2 codec. Blockers: none.

**2026-09-03 — M5 scoped (per-space) + chunker eval + ADR-019 + T5-xx**

Eval harness (scratch `/tmp/.../cdc-eval`, not committed) compared
`PlakarKorp/go-cdc-chunkers` vs `kalbasit/fastcdc` at 1/4/16 MiB over
64–128 MiB corpora: plakar avg ≈ target everywhere with 93%+ 1-byte-edit
resync; kalbasit ~2–3× over target, 28–72% resync, norm sweep inert —
rejected, as was in-house FastCDC. Owner narrowed M5 to per-space dedup
(cross-space needs a store-layout restructure — deferred). Specs: roadmap M5
rewritten (plakar `fastcdc-v1.0.0` pinned, layout unchanged, single-space
exit demo); ADR-019 accepted (supersedes ADR-004); tasks banner → M5 with
T5-01…T5-08 + exit demo; Phase 2 paragraph updated.
**Next:** T5-01 chunker adapter. Blockers: none.

**2026-08-29 — Linux FUSE read-write + shared write registry**

Extracted ADR-017 path-keyed registry to `internal/vfs/writes`; NFS keeps thin
billy adapters; FUSE implements Create/Write/SetAttr/Unlink/MkDir/Rename/Flush/
Sync on the same stack. Daemon shares the pipeline write stack across transports;
defaults unchanged (darwin→nfs, linux→fuse). Verified: macOS `demo-cli.sh`; Linux
host mount→copy→unmount→remount with matching sha256. Specs: architecture §3/§5.2/§6,
ADR-017 follow-up, T1-D2 Linux leg, T3-04 note.

**2026-08-29 — M4: CLI product surface (Kong) + daemon supervision**
Landed ADR-018 (Kong CLI, localhost admin HTTP without Prometheus, per-space
registry). `ospacefs` is the sole user surface: config get/set/verify (0600 YAML
at `~/.config/open-spacefs/`), spaces list, mount/unmount/logs via `daemonctl`
(Setsid + `/readyz` wait), status/cache stats from `GET /v1/status`, cache clear
(requires unmounted). Daemon gains `-admin-addr` (`/readyz`, `/v1/status`, pprof).
Exit demo `deploy/dev/demo-cli.sh` PASS on `m2bench` (hash + live cache hits,
clean unmount). Prometheus deferred. Tuning notes in M4-tuning.md.
**Next:** Phase 2 items only on roadmap amendment; deferred T0-08 CI, T1-D2
Linux FUSE, T2-D2 10 GiB scrub unchanged.

**2026-08-28 — T3-05: M3 exit demo at 96 MiB (free-tier scale)**
`deploy/dev/demo-write.sh` is the exit script: Phase A streams a 96 MiB copy
and sha-verifies through a separate reader; Phase B kill -9 mid-write then
remounts and asserts recovery-sweep + consistent state; Phase C remounts an
empty space. Live runs exposed three real defects, all fixed: geometric
buffer grow lost bytes at the 128 KiB cap (NFS wsize 32 KiB × 4); RO Open
failed with EACCES until the first manifest PUT (overlay the live session);
Phase C died silently because `grep -v '^$'` exits 1 on empty listings under
`pipefail`. Soft NFS is opt-in (`ospacefsd -nfs-soft`); the script no longer
double-mounts over the daemon-owned mountpoint. Two consecutive
`PRE_MB=96` runs printed `PASS: M3 exit demo complete`; leftover mounts and
daemons were zero. M3 is closed at this scale (5 GB roadmap bar deferred like
M2's 10 GiB → T2-D2).
**Next:** M4 T4-01 CLI command framework (ADR-013). Blockers: none.
Deferred (unchanged): T0-08 CI, T1-D2 Linux FUSE, T2-D2 10 GiB scrub.

**2026-08-26 — T3-04: write semantics wired through the NFS transport**
Connected pipeline to the seams per ADR-017. Structure: path-keyed writer registry
(all mutable state; handles stateless), sweeper-driven commits (idle 3 s / dirty-age
5 s — no close/fsync exists upstream), created files visible instantly (go-nfs
Lstats inside CREATE; deferring = EIO for every shell), partial-overwrite backfill of
committed prefix gated by a truncate low-water mark, overlay reads resuming at
off+total, AppleDouble sunk, billy.Change with v1 semantics, POSIX rename/rename-
over-target/unlink with GC enqueue and uncommitted-session fallbacks. fscore:
Tree.Remove with empty-parent pruning + AddDir. Daemon wires staging→flusher→
committer→journal→GC→SpaceRefs; mode=read-write.
Testing found four real defects pre-commit: overlay fallback re-read committed data
from range start (byte at block boundary stale while n/err looked healthy — root
caused via a leg-trace harness, fixed to resume at off+total); backfill didn't extend
block length (seeded bytes invisible); Tree.Remove never pruned parents despite its
doc comment; open-for-write stamped the dirty window causing spurious commits that
raced SETATTR tests. Delegated the overlay loop-fixing to a subagent which converged
it autonomously. Live smoke vs real R2 on throwaway space t304smoke: echo → cat,
2 MiB dd SHA-MATCH through commit→read-back, append OK, mv into new subdir + old
path gone, truncate 2 MiB→100 B, rm all incl. dir pruning via kernel RMDIR, clean
SIGTERM. Remount recovery sweep reclaimed 5 orphans + cleared journal — T3-03/04
integration proven; smoke space left clean (free tier respected). Full suite green
incl. -race; lint green.
**Next:** T3-05 exit demo scripts (pre-upload access while reading head; kill -9
mid-write then remount → clean state) at free-tier-safe sizes. Blockers: none.

**2026-08-25 — T3-03: intent journal + recovery sweep + group-commit batching**
Landed crash-safety plumbing per ADR-016. Decision first (handoff flagged it): journal
lives in LOCAL SQLite, never the object store — it is daemon-private scratch; other
machines reconcile through manifests alone, and object-store journaling would tax every
upload batch plus churn free-tier storage. Migration v6 adds `journal` (space-aware,
per v3 identity lesson) with CRUD incl. one-txn batch insert. `GroupJournal` implements
the pipeline Journal interface exactly per the task text: entries acked from RAM
(POSIX contract — write() never promised journal durability), drained in a single
transaction every ~5 ms / 64 KiB, Flush() forces synchronous drain for the fsync seam;
lost unflushed entries on kill -9 only defer orphan detection. `pipeline.Recover`
runs on mount before space load: classify (stage_block newer than manifest_commit ⇒
interrupted write) → clear entries → wipe all staging spill files wholesale (no sessions
exist at mount, so every spill is debris) → bounded orphan scan (1000 deletes default).
Daemon warns-and-continues if the sweep fails. Live smoke against real R2 (m1demo):
sweep logged with stats and reclaimed 12 orphaned blocks of old-session debris — actual
free-tier storage back; reads verified through a fresh mount; clean SIGTERM.
Full suite green incl. -race; lint green. Notable near-bug caught pre-commit:
RunBatched-over-single-connection would have deadlocked (tx holds the only conn);
replaced with meta.JournalAppendBatch riding an explicit tx.
**Next:** T3-04 wires writes through the NFS backend seams (Create/OpenFile-write/
Truncate/Rename/Remove semantics, path-keyed session lookup, GroupJournal into Flusher
+ Committer, fsync→Flush(), billy.Change for chmod/chtimes, `._*` filtering), then
T3-05 exit demo scripts. Blockers: none.

**2026-08-25 — T3-02: manifest CAS commit + async GC of superseded blocks**
Built the commit layer on T3-01's seams per ADR-015. Committer.Commit freezes a
consistent session view (FrozenView: size + per-block gen/key), then composes each
logical block from three sources — still-current uploaded keys, staged bytes merged
with whatever range of the committed block they don't cover (this merge initially got
lost and was caught by the merge test), untouched base blocks reused verbatim — then
PUTs manifest version+1 with an optimistic read→compose→PUT→confirm CAS that rebases
onto a competing writer's version when drift is detected (bounded 3; honest limitation:
a race landing between our PUT and confirm-read is undetectable without conditional
PUTs — accepted under single-daemon-per-space, upgrade path = ETag If-Match). No-op
commits (composition == stored manifest) skip the PUT entirely. Sessions deliberately
stay live after commit (no close signal exists); committed blocks flip to uploaded so
idle re-commits are free. GC runs async behind two valves: grace window (new config
`cache.gc_grace_seconds`, default 300 s) protects in-flight readers of the old manifest,
and a RefChecker consult keeps content shared across files alive (nil checker retains
everything — leak beats loss; mount-time sweep backstops). Tests cover new-file, edit-
with-reuse+GC, prefix/suffix merge, shrink (straddle materialization + tail GC),
zero-extension, no-op, CAS rebase over a simulated competitor (conflictBackend hook),
RefChecker retention, freeze-vs-concurrent-write clamping, empty-file manifests.
Manifest-validating tests use the real 512 KiB minimum block size (proto.Validate).
Full suite green incl. -race; lint clean. Docs shipped same commit (ADR-015,
architecture §5.2/§5.3).
**Next:** T3-03 intent journal (SQLite `journal` table, migration v6) + recovery sweep
on mount + group-commit batching note in task text; then T3-04 wires everything through
the NFS backend (Create/OpenFile-write/Rename/Remove/Truncate semantics, billy.Change,
`._*` filtering). Blockers: none.

**2026-08-25 — M3 kickoff: go-nfs write probe + T3-01 (staging & flusher)**
Ran the write-op lifecycle spike first (mirror of the read-lifecycle pattern): a
fully-logged billy backend served over loopback NFS and exercised with echo/cp/dd/
truncate/mv/rm. Findings that shaped the design (specs/research/
2026-08-25-go-nfs-write-validation.md): go-nfs opens+closes a fresh O_RDWR file per
32 KiB WRITE RPC (Seek conveys offset; offset 0 skips Seek); CREATE is Create+Close;
COMMIT/fsync is a protocol no-op; SETATTR-size arrives as OpenFile(O_WRONLY|O_EXCL)+
Truncate+Close; chmod/chtimes need a billy.Change capability (plain cp hits fchmod EIO);
macOS generates constant `._*` AppleDouble create/remove churn. Consequence: all writable
state lives in path-keyed sessions, never handles; durability must be daemon-driven.
T3-01 landed `internal/pipeline` per ADR-014: Staging registry + RAM pool with spill to
`staging/spaces/{space}/{uuid}.staging`, dense zero-hole blocks, Session.WriteAt/ReadAt/
Truncate overlay semantics (ErrNotStaged fall-through), Flusher with bounded workers,
transient backoff retries, idempotent content-addressed PUTs, generation-guarded
convergence for rewrite-during-upload races, Journal seam stubbed for T3-03.
Verification: pipeline unit suite green under -race (split math, overlay, spill
round-trip, retry/permanent classification, bounded concurrency ≤ workers, overwrite
race convergence, tail-block exclusion); full repo suite + lint green. Two pre-existing
defects surfaced during verification and fixed as T3-D1 (evictor concurrent-sweep
over-eviction) and T3-D2 (test-side shared read buffer). Docs updated same commit
(architecture §5.2 notes, ADR-014, roadmap M3 → in progress).
**Next:** T3-02 manifest CAS commit + async GC (builds directly on UploadedKey /
CompleteBlocks seams), then T3-03 journal + recovery sweep. Blockers: none.

**2026-08-25 — M2 close-out + T2-D1 served-path perf fixes (fio-driven)**
Reconciled task state (T2-01..04 checked, stale T1 dupes struck, banners→M2),
installed fio, fixed bench.sh to target seeded `media/big.bin`, seeded 320 MiB
`m2bench`. First honest fio run exposed warm≈cold: profiling (pprof) found
four served-path defects — whole 4 MiB block read per 32 KiB RPC, per-hit
SQLite write txns (91% CPU), prefetch re-reading resident blocks, connection/
fcntl churn. Fixed as T2-D1 (ReadRange, gated TouchAllStale sweep, range probe,
single prepared conn). Warm fio now 25.5 MiB/s seq / 5481 IOPS rand-4K, dd
replay 81s→18s byte-exact; corrected the earlier ~430× claim in M2-baseline.md
(kernel page cache artifact). R2 free-tier cap (10 GB) makes the 10 GiB scrub
impossible without paid storage → deferred as T2-D2. TEMP diagnostics removed;
9 pkgs + vet + staticcheck green. Housekeeping noticed: stale mounts
`~/osfs-demo`, `~/drive` from older sessions still in mount table.
**Next:** M3 write path kickoff (T3-01) when owner is ready; optionally clean
stale mounts. Blockers: none.

**2026-08-24 — first mount attempt + ISSUE-001 investigation**
FUSE-T installed by user; mount attempts failed identically at the kernel boundary.
Systematic isolation: our code exonerated via jacobsa hellofs repro; non-root NFS mounts
proven permitted; SMB backend of go-nfsv4 reports false success. Concluded upstream
closed-source helper defect — documented everything in
`specs/issues/ISSUE-001-fuset-mount-failure.md` for handoff (T1-D1). Demo space `demo`
remains seeded in R2 for whichever transport lands. Blockers: macOS mount verification.

**2026-08-24 — M1 core implementation (T1-03…T1-07 code, T1-09 seed)**
Landed fscore (tree/reader/LoadSpace), vfs FUSE server (read-only M1), daemon `-mount`
mode, and the R2 seeder. Demo space "demo" (3 files incl 10MiB big.bin) is live in the
bucket; all unit tests + vet + staticcheck green. **Blocker:** first real mount needs
FUSE-T installed — cask downloaded but pkg requires sudo; user must run
`brew install --cask fuse-t` in a terminal that can prompt for the password.
**Next:** install FUSE-T → mount demo space → verify ls/cat/big-file hash → check off
T1-04..T1-07, write demo-read script (rest of T1-09).

**2026-08-24 — M1 kickoff (T1-01, T1-02)**
Manifest wire contract (`proto`) and SQLite metadata layer (`meta`) landed, tested,
linted. Deferred T0-08 CI by owner decision; roadmap banner moved to M1. Key decisions
made in-code: pragmas via DSN for per-connection busy_timeout; BUSY retry wrapper on
writes; manifest validation strict at Decode. **Next:** T1-03 fscore inode/tree layer
(research jacobsa/fuse op model first since vfs glue depends on its shapes), then
T1-04 mount lifecycle. Blockers: none.

**2026-08-24 — M0 implementation session (T0-03…T0-10 minus CI)**
Landed logging/config packages, daemon+CLI skeletons, Makefile, memory store backend,
and S3/R2 adapter with real-bucket integration tests. All green: `make build/test/lint`
pass; `make test-integration` PASSES against live R2; `check-storage` probes bucket OK;
SIGINT shutdown verified graceful. Fixed along the way: at-EOF zero-length range reads now
served locally (R2 rejects `start>end` ranges); test dotenv path resolves repo root.
Note for history: commit b369fa0 inadvertently included mid-edit cmd/ skeletons via a broad
`git add -A` — tree compiles from d716d02 onward. **Remaining in M0:** T0-08 (CI workflow).
**Next:** T0-08, then start M1 (manifest schema T1-01). Blockers: none.

**2026-08-24 — T0-01/T0-02 session + backend switch**
Committed specs (`584fc2b`), adopted Apache-2.0 with LICENSE/NOTICE + ADR-010 (`5813624`),
init go module + gitignore (`1b5f981`). Environment: Go 1.26.4 OK; Docker declined by user —
Colima installed then uninstalled on request; dev/test storage switched to real Cloudflare R2
(ADR-011 supersedes ADR-008; all docs updated). **Next:** awaiting R2 credentials in `.env`
(see `deploy/dev/env.example`, to be created with T0-07); then T0-03 → T0-10. Blockers: none.

**2026-08-24 — spec authoring session**
Authored all specs (spec/architecture/roadmap/tasks/decisions), README; confirmed module
path `github.com/tejaswankalluri/open-spacefs`; repo initialized at `~/Teja/projects/open-spacefs`.
Next: T0-01 (license) and T0-02 (go.mod), then the rest of M0. Blockers: none.
