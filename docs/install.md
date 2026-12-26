# Install, update, remove

You need Linux on an amd64 or arm64 computer, and a bucket with an access key that may read and write objects. Each way gives you the program `ospacefs`.

## As a package

Version 0.2.0 is the first one with packages. Take the file for your system from the [releases](https://github.com/tejaswankalluri/open-spacefs/releases). `open-spacefs` is only the command, `open-spacefs-desktop` is the app with a window and has the command too. Take one of them, not both. In the folder with the file:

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

## As a download

Into `~/.local/bin`, without root:

```bash
curl -fsSL https://github.com/tejaswankalluri/open-spacefs/releases/latest/download/install.sh | sh
```

The script checks the download against its checksum. You can also take the archive from the [releases](https://github.com/tejaswankalluri/open-spacefs/releases) yourself, and put the program `ospacefs` where you like.

## With Go

You need Go 1.21 or newer. It downloads the newer version of itself that it needs, unless you have set `GOTOOLCHAIN=local`.

```bash
go install github.com/tejaswankalluri/open-spacefs/cmd/ospacefs@latest
```

It is in `~/go/bin` then. If the program is not found by its name, that folder is not in your PATH. For bash, run this and open a new terminal:

```bash
echo 'export PATH="$HOME/go/bin:$PATH"' >> ~/.bashrc
```

## From source

```bash
git clone https://github.com/tejaswankalluri/open-spacefs.git
cd open-spacefs
make build        # makes bin/ospacefs
```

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
