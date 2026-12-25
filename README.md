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
   A name that is not in the bucket yet becomes a new drive of the old format. On Linux, run `ospacefs create NAME` first to get the [new one](#drives-of-the-new-storage-format).
4. **Check Status & Unmount**:
   ```bash
   ospacefs status
   ospacefs unmount my-space-name
   ```

## Drives of the new storage format

`ospacefs create NAME` makes a drive of the new storage format (v3). Then `mount`, `status` and `unmount` work as with any other drive. It uploads many small files much faster, and you can go on saving files without a network.

```bash
ospacefs create trial
ospacefs mount trial      # at ~/OpenSpaceFS/trial
ospacefs sync trial       # waits until everything is uploaded
ospacefs unmount trial    # what is not uploaded yet stays on this computer until the next mount
```

**This format is new. Keep a copy of your files elsewhere.** What does not work yet:

- It needs Linux. Macs cannot open such a drive.
- Files that you delete still take up space in the bucket.
- Files of old drives cannot be moved automatically. Mount both drives and copy them.
- Hard links do not work: programs that make one get "Operation not permitted". `npm install` works all the same.
- It is tested on Linux with kernel 7.0. On older ones, `sync` may miss what a program has just written through a memory map.
- If a program still changes a file through a memory map while the drive is taken away, for example because the computer is switched off, what it writes at the very end is lost.
- Without a network you can save files, and open what is in the cache of this computer: what it has read, and what was saved on it, as long as there is room. Anything else cannot be opened until the network is back; a program that tries waits for up to a minute, then it gets an error.
- Programs that watch files, such as Vite or an editor, do not notice when another computer has changed one. The file itself is right.
- Never copy the folder `~/.local/state/open-spacefs` to another computer. Each computer makes its own when it mounts the drive.
- Never open programs with a database (mail programs, photo catalogues, accounting, password files, browser profiles, virtual machines) on two computers at once. Close the program, run `ospacefs sync NAME`, wait for "Everything is uploaded", and only then open it on the other computer.

If two computers change a file at the same time, both versions stay: one of them gets a name with "conflict" in it. `ospacefs status NAME` shows that, and everything else that needs you. With `--details` it also shows how many requests were sent since the mount, in the two groups that Cloudflare R2 has free limits for.

After a restart of the computer nothing mounts a drive by itself. `ospacefs status` says if changes still wait to be uploaded.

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
  create           Make a drive of the new format
  sync             Wait until everything is uploaded
  forget           Remove what this computer knows about a drive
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
