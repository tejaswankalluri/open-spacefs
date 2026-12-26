# The desktop app

A window and an icon in the top bar for people who do not use a terminal. The program `ospacefs` does all the work: the app runs it with `--json` and shows what it says. Spaces stay mounted without the app.

This is a Go module of its own, so that nothing of it gets into `ospacefs`. A test of the main project looks after that (`deploy/release/modules_test.go`).

## Install

There are packages for Debian 12, Ubuntu 22.04, Fedora, openSUSE, Arch and what is newer than these or made from them. The [main README](../README.md#install) has the command for each. For example on Ubuntu:

```bash
sudo apt install ./open-spacefs-desktop_VERSION_linux_amd64.deb
```

The package has the app and `ospacefs`, both in `/usr/bin`. It takes the place of the package `open-spacefs`, which has only the command. The app uses the `ospacefs` beside it, and another one only if that does not work. If you have another one in `~/.local/bin` or `~/go/bin`, your terminal goes on using that, with the same settings and spaces. Keep both up to date, or remove the other one.

To remove the app, unmount your spaces first. Then, on Ubuntu:

```bash
sudo apt purge open-spacefs-desktop
```

Your settings and what is in your bucket stay.

The `.deb` also brings an AppArmor profile. The window needs a sandbox, and Ubuntu lets only programs with a profile make one. That is why the app does not work as a single file there, and why there is no AppImage. There is no Flatpak either: a folder that is mounted inside its sandbox is not there for other programs.

## Build

Go is enough. The GTK libraries are loaded when the app starts (`libgtk-4-1`, `libwebkitgtk-6.0-4`).

```bash
make desktop       # bin/ospacefs-desktop
make packages      # all packages, in dist/VERSION/
make desktop-test  # needs FUSE and google-chrome, or skips what needs them
```

The tests use a fake `ospacefs`, the real one with a bucket on this computer, and the page in Chrome without a window. With `DESKTOP_PICTURES=FOLDER` they also write pictures of the page.
