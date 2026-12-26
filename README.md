<div align="center">

<img src="desktop/internal/ui/page/icon.svg" width="120" alt="The logo of Open-SpaceFS: a planet with a ring">

# Open-SpaceFS

**Your bucket, as a folder.**

Cloudflare R2, AWS S3 and similar storage as a normal folder on your Linux computer.<br>
See all files at once. Save without waiting. Everything is in your own bucket.

[![Release](https://img.shields.io/github/v/release/tejaswankalluri/open-spacefs?color=0b6b5d)](https://github.com/tejaswankalluri/open-spacefs/releases)
[![License](https://img.shields.io/badge/license-Apache--2.0-0b6b5d)](LICENSE)
[![Go](https://img.shields.io/github/go-mod/go-version/tejaswankalluri/open-spacefs?color=0b6b5d)](go.mod)
![Platform](https://img.shields.io/badge/platform-Linux-0b6b5d)

[Quick start](#quick-start) · [Install](#install) · [The app](#the-app) · [Limits](#before-you-use-it) · [Docs](#docs)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/app-dark.png">
  <img src="docs/images/app-light.png" width="760" alt="The window of the app: a list of spaces with their sizes, and buttons to mount them and to open their folders">
</picture>

</div>

> [!WARNING]
> **This is an early version. Use it only for files that you also have somewhere else.** Read [what to know before you use it](#before-you-use-it).

## Why

- **A normal folder.** Your editor, your file manager and `npm install` work in it as anywhere else.
- **Nothing to wait for.** All files are listed at once, and only what a program reads is downloaded.
- **Saves without waiting for the upload.** What you save is kept on this computer first and uploaded in the background, also after a crash.
- **Works without a network.** You can go on saving, and open what this computer has read before.
- **More than one computer.** Mount the same space on each of them. If two change a file at the same time, both versions stay.
- **No service in between.** One program, your bucket, your key. No account and no server.

Measured once with a React project of 4,377 files on Cloudflare R2: `npm install` took 19.3 seconds in a space, and 17.6 seconds on the local disk.

## Quick start

```bash
curl -fsSL https://github.com/tejaswankalluri/open-spacefs/releases/latest/download/install.sh | sh

ospacefs setup            # asks for the endpoint, the bucket and the access key, and checks them
ospacefs create photos    # makes a space with the name photos in the bucket
ospacefs mount photos     # it is at ~/OpenSpaceFS/photos now
```

You need Linux on an amd64 or arm64 computer, the package `fuse3`, and a bucket with an access key that may read and write objects.

A **space** is one such folder. A bucket can have several, each with a name of its own. Work with the folder as with any other. Then:

```bash
ospacefs status           # what is mounted, and what is not uploaded yet
ospacefs sync photos      # waits until everything is uploaded
ospacefs unmount photos   # what is not uploaded yet stays on this computer until the next mount
```

After a restart of the computer nothing mounts a space by itself. On a second computer, run `ospacefs setup` with the same bucket and mount the space. Do not create it again.

## Install

| System | In the folder with the file from the [releases](https://github.com/tejaswankalluri/open-spacefs/releases) |
|---|---|
| Debian, Ubuntu, Mint | `sudo apt install ./open-spacefs*_amd64.deb` |
| Fedora, AlmaLinux 10, Rocky 10 | `sudo dnf install ./open-spacefs*_amd64.rpm` |
| openSUSE | `sudo zypper install --allow-unsigned-rpm ./open-spacefs*_amd64.rpm` |
| Arch, Manjaro | `sudo pacman -U ./open-spacefs*_amd64.pkg.tar.zst` |
| Alpine | `sudo apk add --allow-untrusted ./open-spacefs*_amd64.apk` |
| Any, with the script | `curl -fsSL https://github.com/tejaswankalluri/open-spacefs/releases/latest/download/install.sh \| sh` |
| Any, with Go | `go install github.com/tejaswankalluri/open-spacefs/cmd/ospacefs@latest` |

The packages come with the version after v0.1.0. There are two of each: `open-spacefs` is the command, and `open-spacefs-desktop` is the app and has the command too. Take one of them. On AlmaLinux and Rocky the app needs `sudo dnf install epel-release` first. [More on installing](docs/install.md): arm64, checksums, updates, and how to remove everything.

## The app

For those who do not use a terminal: set up the bucket, make spaces, mount them, and see their sizes and what is still uploading. It is light or dark like your desktop, and has a menu in the top bar. Spaces stay mounted without it. There is no app for Alpine. [More on the app](desktop/README.md)

## Before you use it

- **Keep a copy of your files elsewhere.** The storage format is new.
- **Never open programs with a database on two computers at once**: mail programs, photo catalogues, accounting, password files, browser profiles, virtual machines.
- **Open a file again before you delete or replace it**, if it is used on another computer too. After a conflict it can have the text of the other computer, and that would be gone, without a copy or a message.
- **Deleted files still take up room in the bucket**, until you switch the cleanup on: `ospacefs cleanup NAME --on`. Even then it takes at least 16 days.
- **Linux only.** There are no hard links, and programs do not notice when another computer changes a file.

[All limits](docs/limits.md)

## How it works

```mermaid
flowchart LR
    P[Your programs] <--> F[The folder<br>~/OpenSpaceFS/photos]
    F <--> O[ospacefs<br>in the background]
    O <--> C[(This computer<br>changes and cache)]
    O <-->|only what is needed| B[(Your bucket<br>R2 or S3)]
    B <--> X[Your other computers]
```

`ospacefs` is one program. For each mounted space it starts itself once more in the background. That process answers your programs through FUSE, keeps changes on this computer until they are in the bucket, and puts many small files together into few requests.

## Docs

| | |
|---|---|
| [Install, update, remove](docs/install.md) | All ways, and how to get rid of everything |
| [Commands](docs/commands.md) | All that `ospacefs` can do |
| [Configuration](docs/configuration.md) | The file, and variables for scripts |
| [Limits](docs/limits.md) | What does not work yet, and what happens in a conflict |
| [Old format, and Macs](docs/old-format.md) | Spaces from before version 0.1.0 |
| [Architecture](specs/architecture.md), [decisions](specs/decisions.md), [roadmap](specs/roadmap.md) | For those who want to know how and why |

## Contribute

[Issues](https://github.com/tejaswankalluri/open-spacefs/issues) and pull requests are welcome. `make build` builds the program, and `make test` runs the tests without a bucket. `make help` shows the rest. Begin with the [development specs](specs/spec.md).

## License

Apache-2.0, see [LICENSE](LICENSE) and [NOTICE](NOTICE).
