# Open-SpaceFS

**A cloud-native virtual filesystem for data-intensive workflows.**

Open-SpaceFS mounts S3-compatible object storage (Cloudflare R2, AWS S3, Wasabi, MinIO) as a native local drive on **Linux and macOS**. Files appear instantly with zero download; applications read only the byte ranges they need. Built in Go.

Inspired by the workflow needs of video editors (DaVinci Resolve, Premiere), 3D artists (Blender), and AI pipelines — see [spacefs.com](https://spacefs.com/) for the original concept.

---

## Features

- **Zero footprint mount** — full folder hierarchy appears immediately; nothing is downloaded up front.
- **Byte-range streaming** — app seeks are served by fetching only the required 4 MiB blocks.
- **Sparse block caching** — accessed blocks land in a local sparse file with LRU eviction.
- **Pipelined uploads** — writes stream to storage block-by-block before close, so collaborators can preview files mid-upload.

## Installation

Currently, Open-SpaceFS is built from source. Ensure you have Go 1.23+ installed.

```bash
git clone https://github.com/tejaswankalluri/open-spacefs.git
cd open-spacefs
make build
```

This will produce the `ospacefs` CLI binary in the `bin/` directory. You can move this to your `$PATH` for easier access.

## Quick Start

1. **Configure Object Storage**: 
   Set up your S3 or R2 credentials. If using the default environment flow:
   ```bash
   cp deploy/dev/env.example .env   # Add your R2/S3 credentials here
   ```
2. **Verify Configuration**:
   ```bash
   ospacefs config verify
   ```
3. **Mount a Space**:
   ```bash
   ospacefs spaces list
   ospacefs mount my-space-name  # Mounts to ~/OpenSpaceFS/my-space-name
   ```
4. **Check Status & Unmount**:
   ```bash
   ospacefs status
   ospacefs unmount my-space-name
   ```

## CLI Usage

The `ospacefs` CLI manages storage configuration, spaces discovery, and drive mounting.

```text
Usage: ospacefs <command> [flags]

Open-SpaceFS control CLI — configure storage, discover spaces, mount drives.

Flags:
  -h, --help             Show context-sensitive help.
      --json             Machine-readable JSON output
      --config=STRING    Path to config.yaml (default: user config)

Commands:
  config path      Print the user config file path
  config get       Get a config value
  config set       Set a config value and persist
  config verify    Probe object-storage connectivity
  spaces list      List spaces in the configured bucket
  mount            Mount a space (supervises ospacefsd)
  unmount          Unmount and stop the daemon
  logs             Tail daemon logs
  status           Mounted spaces and cache stats
  cache stats      Show cache stats for mounted spaces
  cache clear      Clear on-disk cache (space must be unmounted)
  version          Print version
```

## When is a file in the bucket?

- **Linux**: when a program closes or syncs a file, it is uploaded, and the program gets an error if that fails. The same goes for renaming, and for truncating a file by its path.
- **macOS**: the drive reports data as saved while it is only in the memory of `ospacefsd`. It is uploaded when nothing was written to the file for 3 seconds.
- A program that changes a file through a memory map must call `msync`, or its changes may stay in the memory of the system for half a minute or more, where `ospacefs` cannot see them. They get out when it unmaps the file, too, and at `unmount`.
- On both, a file that a program has open is also uploaded when nothing was written to it for 3 seconds. So if a program pauses for longer in the middle of a copy, the half file is uploaded, and replaced when the copy goes on.
- A file that is written without a pause, and neither closed nor synced, is not uploaded until that ends, since it could be half. Only a file that is in the bucket already and is just appended to, like a log, is uploaded once a minute.

On Linux, each write goes to `ospacefsd` at once, so that it knows of all changes. Programs that write a file in very small pieces without a buffer are therefore slow: 100 bytes at a time make about 1 MB/s.

`ospacefs status` shows what is not uploaded yet, and how old it is.

`ospacefs unmount` waits as long as uploads make progress. If they don't, or if a program has a file open, it changes nothing and says why. `ospacefs unmount --force` does not wait: it lists the files that are not uploaded and keeps them in a folder on this computer, `unsaved` in the cache folder. The same happens to what is left when the system stops the daemon or the daemon was killed. Files with the ending `.incomplete` may have parts missing. If the path of a file cannot be used there, for example because it is too long with that ending, the file has an id as its name, and a text file next to it says the path. Nothing uploads or deletes these files by itself; `mount` and `status` say where they are.

## How it works

Open-SpaceFS consists of two main components:
- `ospacefs`: The user-facing CLI for managing mounts and configuration.
- `ospacefsd`: The background daemon spawned by the CLI. It handles the FUSE (Linux) or loopback NFS (macOS) filesystem logic, caching, and object-storage interactions.

## Configuration

Configuration is persistent and managed via the CLI, saving to `~/.config/open-spacefs/config.yaml` (mode 0600). Environment variables prefixed with `SPACEFS_*` can also be used to override settings (ideal for CI/CD or temporary overrides).

### 1. Using the CLI (Recommended)

Set your S3-compatible credentials (like Cloudflare R2, AWS S3, etc.) using the `config set` command:

```bash
ospacefs config set storage.endpoint https://<ACCOUNT_ID>.r2.cloudflarestorage.com
ospacefs config set storage.access_key_id your_access_key
ospacefs config set storage.secret_access_key your_secret_key
ospacefs config set storage.bucket open-spacefs
ospacefs config verify
```

This will automatically create and populate the `config.yaml` file.

### 2. Using Environment Variables

Alternatively, you can export these as environment variables:

```bash
export SPACEFS_ENDPOINT="https://<ACCOUNT_ID>.r2.cloudflarestorage.com"
export SPACEFS_ACCESS_KEY_ID="your_access_key"
export SPACEFS_SECRET_ACCESS_KEY="your_secret_key"
export SPACEFS_BUCKET="open-spacefs"
export SPACEFS_PREFIX=""
```

## Development & Architecture

If you're interested in contributing or learning more about the internal architecture:

- **[Architecture Spec](specs/architecture.md)**: System design, data model, and core flows.
- **[Development Specs](specs/spec.md)**: Documentation map, conventions, and session protocol.
- **[Roadmap](specs/roadmap.md)**: Current milestones and acceptance criteria.
- **[Decisions](specs/decisions.md)**: Architecture decision records.

---

**License**: Apache-2.0 — see [LICENSE](LICENSE) and [NOTICE](NOTICE).
