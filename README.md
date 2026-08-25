# Open-SpaceFS

**A cloud-native virtual filesystem for data-intensive workflows.**

Repo: [github.com/tejaswankalluri/open-spacefs](https://github.com/tejaswankalluri/open-spacefs)

Open-SpaceFS mounts S3-compatible object storage (Cloudflare R2, AWS S3, Wasabi, MinIO) as a
native local drive on **Linux and macOS**. Files appear instantly with zero download; applications
read only the byte ranges they need. Built in Go.

Inspired by the workflow needs of video editors (DaVinci Resolve, Premiere), 3D artists (Blender),
and AI agent pipelines — see [spacefs.com](https://spacefs.com/) for the original concept.

> Status: **pre-alpha / design phase** — specs are written, implementation is starting.
> Current milestone: see [specs/roadmap.md](specs/roadmap.md).

---

## How it works

```
┌─────────────────────────────────────────────────────────────┐
│      Local apps: Finder / shell / NLE / AI agents           │
└──────────────────────────────┬──────────────────────────────┘
                               │ POSIX file I/O
┌──────────────────────────────▼──────────────────────────────┐
│  ospacefsd (daemon)                                         │
│    vfs       FUSE via jacobsa/fuse                          │
│              Linux: /dev/fuse · macOS: loopback NFS server  │
│    cache     sparse block cache · LRU · readahead           │
│    meta      SQLite (WAL) tree + block index + journal      │
│    pipeline  pipelined writes → parallel chunk uploads      │
│    store     S3-compatible API adapter                      │
│    control   gRPC client stub (future sync/locks)           │
└──────────────┬──────────────────────────────┬───────────────┘
               │ Range GETs / block PUTs      │ gRPC (later)
┌──────────────▼──────────────┐   ┌───────────▼───────────────┐
│  Object store (R2/S3/MinIO) │   │ Control plane (phase 2)   │
└─────────────────────────────┘   └───────────────────────────┘
```

**Core behaviors**

- **Zero footprint mount** — full folder hierarchy appears immediately; nothing is downloaded up front.
- **Byte-range streaming** — app seeks are served by fetching only the required 4 MiB blocks.
- **Sparse block caching** — accessed blocks land in a local sparse file with LRU eviction.
- **Pipelined uploads** — writes stream to storage block-by-block before close, so collaborators can preview files mid-upload.

## Binaries

| Binary | Purpose |
|---|---|
| `ospacefsd` | The daemon: mounts drives, owns cache and network engine |
| `ospacefs` | CLI: `mount`, `unmount`, `status`, `cache clear`, config |

## Repository layout

```
open-spacefs/
├── cmd/ospacefsd/        daemon entrypoint
├── cmd/ospacefs/         CLI entrypoint
├── internal/
│   ├── vfs/              FUSE glue (platform quirks isolated here)
│   ├── fscore/           platform-agnostic inode/tree logic
│   ├── meta/             SQLite: file tree, block index, LRU, intent journal
│   ├── cache/            sparse cache, readahead, eviction
│   ├── store/            object-storage backends (s3, memory)
│   ├── pipeline/         write path, flusher, manifest versioning
│   └── control/          control-plane client stub (phase 2)
├── proto/                manifest schema + future control-plane API
├── deploy/
│   └── dev/              dev helpers (env template, seed/demo scripts)
└── specs/                project documentation & development protocol
```

## Development

Requirements: Go 1.23+, a Cloudflare R2 bucket for dev/test (ADR-011).
No kernel extensions or third-party installers needed on macOS — the daemon
serves loopback NFS itself and mounts it unprivileged (ADR-012). Optional
Linux FUSE transport uses fuse3.

```bash
cp deploy/dev/env.example .env   # add your R2 credentials (gitignored)
make check-storage               # verify R2 connectivity
make build                       # build ospacefsd and ospacefs
make test                        # unit tests (no creds needed)
make test-integration            # integration tests against real R2
make lint                        # vet + staticcheck
```

## Documentation

All development is spec-driven so that human or AI contributors can continue work from any session:

| Document | Purpose |
|---|---|
| [specs/spec.md](specs/spec.md) | **Read this first** — documentation map, conventions, session protocol |
| [specs/architecture.md](specs/architecture.md) | System design, data model, core flows |
| [specs/roadmap.md](specs/roadmap.md) | Milestones with acceptance criteria |
| [specs/tasks.md](specs/tasks.md) | Living task tracker |
| [specs/decisions.md](specs/decisions.md) | Architecture decision records |

## License

Apache-2.0 — see [LICENSE](LICENSE) and [NOTICE](NOTICE).
