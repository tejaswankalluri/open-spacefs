# Open-SpaceFS

Open-SpaceFS shows a bucket of Cloudflare R2, AWS S3 or a similar service as a folder on your computer. Files are there at once, and only what a program reads is downloaded. What you save is uploaded in the background. A bucket can have several such folders, each with a name of its own. They are called spaces.

**This is an early version, for Linux. Use it only for files that you also have somewhere else.** What does not work yet is listed [below](#what-does-not-work-yet).

## Install

You need Linux on an amd64 or arm64 computer, and a bucket with an access key that may read and write objects. Then choose one way. Each gives you the program `ospacefs`.

**As a package** (from the version after v0.1.0 on). Take the file for your system from the [releases](https://github.com/tejaswankalluri/open-spacefs/releases). `open-spacefs` is only the command, `open-spacefs-desktop` is the app with a window and has the command too. Take one of them, not both. In the folder with the file:

| System | Command |
|---|---|
| Debian, Ubuntu, Mint | `sudo apt install ./open-spacefs*_amd64.deb` |
| Fedora | `sudo dnf install ./open-spacefs*_amd64.rpm` |
| AlmaLinux 10, Rocky 10 | the same; for the app first `sudo dnf install epel-release` |
| RHEL 10 | the same; for the app first [switch EPEL on](https://docs.fedoraproject.org/en-US/epel/getting-started/) |
| openSUSE | `sudo zypper install --allow-unsigned-rpm ./open-spacefs*_amd64.rpm` |
| Arch, Manjaro | `sudo pacman -U ./open-spacefs*_amd64.pkg.tar.zst` |
| Alpine (only the command) | `sudo apk add --allow-untrusted ./open-spacefs*_amd64.apk` |

On an arm64 computer the files end in `_arm64`. The packages are not signed. `sha256sum -c --ignore-missing checksums.txt` checks them against the checksums of the release. They do not update themselves: install the newer file in the same way. The app takes the place of the command by itself (on Arch, answer yes). For the other way round, remove `open-spacefs-desktop` first.

The other ways need the package `fuse3` of your system (`sudo apt install fuse3` on Debian and Ubuntu).

**With Go** (1.21 or newer; it downloads the newer version of itself that it needs, unless you have set `GOTOOLCHAIN=local`):

```bash
go install github.com/tejaswankalluri/open-spacefs/cmd/ospacefs@latest
```

It is in `~/go/bin` then. If the program is not found by its name, that folder is not in your PATH. For bash, run this and open a new terminal:

```bash
echo 'export PATH="$HOME/go/bin:$PATH"' >> ~/.bashrc
```

**As a download**, into `~/.local/bin`, without root:

```bash
curl -fsSL https://github.com/tejaswankalluri/open-spacefs/releases/latest/download/install.sh | sh
```

The script checks the download against its checksum. You can also take the archive from the [releases](https://github.com/tejaswankalluri/open-spacefs/releases) yourself, and put the program `ospacefs` where you like.

**From source**:

```bash
git clone https://github.com/tejaswankalluri/open-spacefs.git
cd open-spacefs
make build        # makes bin/ospacefs
```

## Start

```bash
ospacefs setup            # asks for the endpoint, the bucket and the access key, and checks them
ospacefs create photos    # makes a space with the name photos in the bucket
ospacefs mount photos     # it is at ~/OpenSpaceFS/photos now
```

Work with the folder as with any other. Then:

```bash
ospacefs status           # what is mounted, and what is not uploaded yet
ospacefs sync photos      # waits until everything is uploaded
ospacefs unmount photos   # what is not uploaded yet stays on this computer until the next mount
```

After a restart of the computer nothing mounts a space by itself. `ospacefs status` says if changes still wait to be uploaded.

To use the space on a second computer, install ospacefs there, run `ospacefs setup` with the same bucket, and mount it. Do not create it again.

## Update

Unmount your spaces first: `ospacefs unmount NAME`. Then install again in the same way as before, and mount them. `ospacefs version` says which version you have.

If you forget to unmount, nothing breaks: a mounted space goes on with the old version until you unmount it.

Before version 0.1.0 there was a second program, `ospacefsd`. It is not needed any more. You can delete it when all spaces are unmounted.

## Remove everything

1. Run `ospacefs status`. If changes wait to be uploaded, mount that space and run `ospacefs sync NAME`. If it names a folder with files that did not get into the bucket, copy them first.
2. Unmount all spaces: `ospacefs unmount NAME`.
3. Delete the program: `~/.local/bin/ospacefs` or `~/go/bin/ospacefs`, or remove the package, for example with `sudo apt purge open-spacefs` or `sudo dnf remove open-spacefs`. That of the app is `open-spacefs-desktop`.
4. Delete what it has kept on this computer: `~/.config/open-spacefs` (the settings, with the access key), `~/.local/state/open-spacefs`, `~/.cache/open-spacefs`, and the empty folder `~/OpenSpaceFS`.

Your files stay in the bucket. To delete them too, delete the folder `spaces/NAME` on the page of your storage service.

## What does not work yet

This storage format is new. **Keep a copy of your files elsewhere.**

- It needs Linux. Macs cannot open such a space.
- Files that you delete still take up room in the bucket, and so do the earlier versions of files that you change, also in the log of changes. `ospacefs cleanup NAME` shows how much that is. With `ospacefs cleanup NAME --on`, they leave the bucket about 16 days after you have deleted them, if the space is mounted every day, and later otherwise. It is off until you say so. Files that were uploaded together are stored together. As long as more than half of that is needed, all of it stays, however much it is. This is often so for small files, and for the old parts of a large file of which you changed only a part. Once at most half is needed, the rest goes too, if that is enough to be worth it: 1 MB, or in larger spaces a twentieth of the space, but not more than 70 MB. If the space takes more than 8 GB, this goes in small steps and can take months. Files in the trash of your file manager are still in the space.
- Files of spaces in the old format cannot be moved automatically. Mount both spaces and copy them.
- Hard links do not work: programs that make one get "Operation not permitted". `npm install` works all the same.
- It is tested on Linux with kernel 7.0. On older ones, `sync` may miss what a program has just written through a memory map.
- If a program still changes a file through a memory map while the space is taken away, for example because the computer is switched off, what it writes at the very end is lost.
- Without a network you can save files, and open what is in the cache of this computer: what it has read, and what was saved on it, as long as there is room for it. Anything else cannot be opened until the network is back; a program that tries waits for up to a minute, then it gets an error.
- Programs that watch files, such as Vite or an editor, do not notice when another computer has changed one. The file itself is right.
- Never copy the folder `~/.local/state/open-spacefs` to another computer. Each computer makes its own when it mounts the space.
- Never open programs with a database (mail programs, photo catalogues, accounting, password files, browser profiles, virtual machines) on two computers at once. Close the program, run `ospacefs sync NAME`, wait for "Everything is uploaded", and only then open it on the other computer.

If two computers change a file at the same time, both versions stay: the file keeps the one that was uploaded first, and the other one gets a name with "conflict" in it. So a file can have the text of the other computer a moment after you saw your own in it. If you then delete the file or save over it without opening it again, that text is gone, without a copy or a message. So before you delete or replace a file that is also used on another computer, open it again. `ospacefs status NAME` shows that, and everything else that needs you. With `--details` it also shows how many requests were sent since the mount, in the two groups that Cloudflare R2 has free limits for. If a change cannot be uploaded at all, `ospacefs changes list NAME` says why, and how to save a copy of the file or give the change up.

## Spaces of the old format, and Macs

Versions before 0.1.0 had another storage format. Such spaces still work: mount them as before. On Linux no new ones are made; `mount` of a name that is not in the bucket says so. On a Mac there is only the old format, which has to be built from source and is not tested at the moment: there `ospacefs mount NAME` makes a space if there is none.

## CLI Usage

The `ospacefs` CLI sets up the storage, lists the spaces and mounts them.

```text
Usage: ospacefs <command> [flags]

Open-SpaceFS control CLI — configure the storage, list spaces and mount them.

Flags:
  -h, --help             Show context-sensitive help.
      --json             Machine-readable JSON output
      --config=STRING    Path to config.yaml (default: user config)
      --version          Print version

Commands:
  setup            Ask for the bucket and its access key, and save them
  config path      Print the user config file path
  config get       Get a config value
  config set       Set a config value and persist
  config verify    Probe object-storage connectivity
  spaces list      List spaces in the configured bucket
  mount            Mount a space
  unmount          Unmount and stop the daemon
  logs             Tail daemon logs
  status           Mounted spaces and cache stats
  create           Make a space of the new format
  sync             Wait until everything is uploaded
  cleanup          Show what a space takes in the bucket, and delete what is left over if you want
  changes list     Show changes that cannot be uploaded, with the ID of each
  changes save     Save copies of the changed files into another folder
  changes discard  Give changes up for good. This cannot be undone
  forget           Remove what this computer knows about a space
  cache stats      Show cache stats for mounted spaces
  cache clear      Clear on-disk cache (space must be unmounted)
  version          Print version
```

## When is a file of an old space in the bucket?

This is about the old format. A space of the new one keeps what you save on this computer first, and uploads it in the background.

- **Linux**: when a program closes or syncs a file, it is uploaded, and the program gets an error if that fails. The same goes for renaming, and for truncating a file by its path.
- **macOS**: the space reports data as saved while it is only in the memory of `ospacefsd`. It is uploaded when nothing was written to the file for 3 seconds.
- A program that changes a file through a memory map must call `msync`, or its changes may stay in the memory of the system for half a minute or more, where `ospacefs` cannot see them. They get out when it unmaps the file, too, and at `unmount`.
- On both, a file that a program has open is also uploaded when nothing was written to it for 3 seconds. So if a program pauses for longer in the middle of a copy, the half file is uploaded, and replaced when the copy goes on.
- A file that is written without a pause, and neither closed nor synced, is not uploaded until that ends, since it could be half. Only a file that is in the bucket already and is just appended to, like a log, is uploaded once a minute.

On Linux, each write goes to `ospacefsd` at once, so that it knows of all changes. Programs that write a file in very small pieces without a buffer are therefore slow: 100 bytes at a time make about 1 MB/s.

`ospacefs status` shows what is not uploaded yet, and how old it is.

`ospacefs unmount` waits as long as uploads make progress. If they don't, or if a program has a file open, it changes nothing and says why. `ospacefs unmount --force` does not wait: it lists the files that are not uploaded and keeps them in a folder on this computer, `unsaved` in the cache folder. The same happens to what is left when the system stops the daemon or the daemon was killed. Files with the ending `.incomplete` may have parts missing. If the path of a file cannot be used there, for example because it is too long with that ending, the file has an id as its name, and a text file next to it says the path. Nothing uploads or deletes these files by itself; `mount` and `status` say where they are.

## How it works

Open-SpaceFS is one program, `ospacefs`. For each mounted space it starts itself once more in the background, under the name `ospacefsd`. That process handles the FUSE (Linux) or loopback NFS (macOS) filesystem logic, caching, and object-storage interactions.

## Configuration

### 1. In the file

`ospacefs setup` asks for the values, checks them and saves them in `~/.config/open-spacefs/config.yaml`, which only you can read. `ospacefs config set` changes a single one, for example `ospacefs config set storage.prefix work/`. Don't use that for the secret: it would stay in the history of your shell.

### 2. In variables

They count more than the file, and are never written into it. This is the way for scripts, where nobody can answer questions:

```bash
export SPACEFS_ENDPOINT="https://<ACCOUNT_ID>.r2.cloudflarestorage.com"
export SPACEFS_ACCESS_KEY_ID="your_access_key"
export SPACEFS_SECRET_ACCESS_KEY="your_secret_key"
export SPACEFS_BUCKET="open-spacefs"
export SPACEFS_PREFIX=""
```

They can be in a file with such lines, if you name it: `export SPACEFS_ENV_FILE=/path/to/file`. Only names with `SPACEFS_` are taken from it, and variables that are set count more. A file `.env` in the current folder is not read by itself any more, as versions before 0.1.0 did: it can belong to a project of somebody else, and your files would go to their bucket.

## Development & Architecture

If you're interested in contributing or learning more about the internal architecture:

- **[Architecture Spec](specs/architecture.md)**: System design, data model, and core flows.
- **[Development Specs](specs/spec.md)**: Documentation map, conventions, and session protocol.
- **[Roadmap](specs/roadmap.md)**: Current milestones and acceptance criteria.
- **[Decisions](specs/decisions.md)**: Architecture decision records.

---

**License**: Apache-2.0 — see [LICENSE](LICENSE) and [NOTICE](NOTICE).
