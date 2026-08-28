# M4 Tuning Notes

**Date:** 2026-08-29 · **Milestone:** M4 (CLI product surface)

## Config knobs confirmed wired through the daemon

| Knob | Config key | Applied in |
|---|---|---|
| Attribute TTL | `mount.attr_ttl_seconds` | `vfs.Options.AttrTTL` (FUSE); NFS uses client `actimeo` |
| Readahead window | `cache.readahead` | NFS export / `cache.Options.MaxReadahead` |
| Flusher concurrency | `cache.flush_concurrency` | `pipeline.NewFlusher` workers |
| Cache budget | `cache.budget_bytes` | `cache.Options.BudgetBytes` |
| Staging RAM pool | `cache.staging_pool_bytes` | `pipeline.NewStaging` |
| GC grace | `cache.gc_grace_seconds` | `pipeline.NewGC` |

Set via `ospacefs config set <key> <value>` (persisted 0600); `SPACEFS_*` env still overrides on load. The CLI rewrites the user config before spawning `ospacefsd` so the daemon sees the effective values.

## Benchmark procedure (vs M2 baseline)

Warm fio against a CLI-mounted space (same profiles as M2):

```bash
ospacefs config verify
ospacefs mount m2bench
MOUNT=~/OpenSpaceFS/m2bench bash deploy/dev/bench.sh
ospacefs status --json
ospacefs unmount m2bench
```

Compare to [M2-baseline.md](M2-baseline.md). M4 does not change the served path; expect warm numbers within noise of the post-T2-D1 table (seq ~25 MiB/s, rand-1M p95 ~110 ms, rand-4K ~5.5k IOPS) when hardware and warm-set match. Presence-memo (T2-D3) remains the next warm-IOPS lever and is still deferred.

## Observability (M4)

- `ospacefs status` / `GET /v1/status` — live `cache.Stats` (hits/misses/evictions/bytes/budget)
- `GET /debug/pprof/*` on the daemon admin port (from registry `admin_addr`)
- Prometheus `/metrics` intentionally deferred
