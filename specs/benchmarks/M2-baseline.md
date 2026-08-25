# M2 Baseline — Sparse Block Cache

**Date:** 2026-08-25 · **Build:** 8257a37 + T2-D1 served-path fixes · macOS 15.7.7,
Intel i3-1000NG4 @ 1.10 GHz, AP NVMe, loopback NFS (rsize=32KiB, readahead=16),
R2 bucket `open-spacefs` (APAC). Warm set: space `m2bench`, `media/big.bin` =
320 MiB / 80×4 MiB blocks, fully resident in the sparse cache.

## fio through the mounted drive (kernel page cache invalidated per run)

Raw JSON under `2026-08-25-m2-fio*` (read-only profiles; `direct=0`).

| Profile | Pre-T2-D1 | Post-T2-D1 | Δ |
|---|---|---|---|
| seq 1M | 3.4 MiB/s · mean lat 293 ms | **25.5 MiB/s · mean lat 39 ms** | 7.5× |
| rand 1M | 3.2 MiB/s · mean lat 310 ms · p95 346 ms | **21.1 MiB/s · mean lat 47 ms · p95 110 ms** | 6.6× |
| rand 4K | 1646 IOPS · mean lat 0.60 ms | **5481 IOPS · mean lat 0.18 ms** | 3.3× |
| dd full-file replay (320 MiB) | 81–83 s | **18.1 s** (byte-exact sha256) | 4.5× |

All post-fix numbers are 100% cache hits (`Misses=0` in live stats): R2 is not
in the warm path at all. Roadmap M2 bar "cold seeks < ~150 ms after first
touch" is met by rand-1M p95 = 110 ms at this scale.

## Correction to the earlier v0 note

The morning's "replay ~430× faster" figure (50 random 64 KiB reads → 0.019 s)
was measured on a 10 MiB file that fit the macOS NFS client page cache; it did
not exercise the sparse-cache served path. True end-to-end replay speedup vs
R2-bound cold fill is ~4.5–7.5× depending on access pattern (table above).
Cold single-stream fill remains R2-bound at ~3.4 MiB/s (~1.1 s per unique
4 MiB block), unchanged and expected.

## What T2-D1 fixed (served-path defects found via profiling)

1. **Whole-block materialization per RPC** — macOS negotiates rsize=32 KiB;
   every READ RPC paid a fresh 4 MiB allocation+read from the sparse file.
   Fixed by exact-range serving (`Cache.ReadRange`).
2. **Per-hit LRU write transactions** — `TouchBlock` ran an UPDATE per cache
   hit; SQLite serializes writers, so hits queued behind write locks (91% of
   CPU samples). Replaced with a time-gated batched sweep (`TouchAllStale`,
   ≥30 s granularity).
3. **Prefetch re-read resident blocks** — sequential readahead probed upcoming
   blocks with full block reads; now one range-presence query skips them.
4. **SQLite connection churn** — pool re-created connections under bursty
   concurrency (fcntl POSIX-lock storm). Single serialized connection; hot
   query prepared once.

Known ceiling: ~1 SQLite query per hit remains (~0.5 ms each on this 1.1 GHz
core with pure-Go SQLite). An in-memory presence memo would lift warm
throughput further — deferred to the M4 tuning pass (T4-03).

## Scale-out note

Block math is size-invariant; the 10 GiB roadmap scrub exercises identical
code paths with more blocks. Deferred: a 10 GiB space cannot fit the R2 free
storage tier (10 GB) alongside existing data, so the exit-demo leg runs at
320 MiB scale instead; revisit if/when paid storage is available. Tracked as
T2-D2 in tasks.md.
