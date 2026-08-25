# M2 Baseline — Sparse Block Cache (v0 measurements)

**Date:** 2026-08-25 · **Build:** c51631f+reader-lifecycle fix · macOS 15.7.7, AP NVMe,
R2 bucket `open-spacefs` (APAC), demo space media/big.bin = 10 MiB / 3×4 MiB blocks.

## Live scrub/replay through the mounted drive

| Scenario | Latency | Notes |
|---|---|---|
| 50 random 64 KiB reads, cold (unique blocks fetched from R2) | 8.14 s | ~1.1 s per unique block; dominated by R2 RTT tonight |
| Same 50 offsets replayed | **0.019 s** (~430× faster) | served from local sparse cache |
| Full-file sequential sha256, cold | ~2–18 s (network-variant) | 3 block fills + hashing |
| Full-file sequential sha256, warm | instant (<0.1 s client-cached) | macOS NFS client page cache + local blocks |

## Known perf notes (pre-fio tuning)

- Per-unique-block cold cost ≈ R2 RTT + 4 MiB transfer; readahead window
  amortizes sequential passes; singleflight collapses concurrent misses.
- Interim: whole-block memoization lives on disk (sparse), not RAM.
- fio harness (`deploy/dev/bench.sh`, planned M4) will record seq/rnd p50/p99
  against mountpoint with controlled rsize; numbers above are functional baselines.

## Scale-out note

Block math is size-invariant; the 10 GiB roadmap scrub exercises identical code
paths with more blocks. Deferred to a network-friendly window (10 GiB one-time
upload); tracked in tasks.md T2-07 note.
