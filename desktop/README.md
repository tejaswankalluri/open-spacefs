# The desktop app

A window and an icon in the top bar for people who do not use a terminal. The program `ospacefs` does all the work: the app runs it with `--json` and shows what it says. Spaces stay mounted without the app.

This is a Go module of its own, so that nothing of it gets into `ospacefs`. A test of the main project looks after that (`deploy/release/modules_test.go`).

## Install

On Ubuntu 24.04 and later:

```bash
sudo apt install ./open-spacefs-desktop_VERSION_amd64.deb
```

The package has the app and `ospacefs`, both in `/usr/bin`. The app uses the `ospacefs` beside it, and another one only if that does not work. If you have another one in `~/.local/bin` or `~/go/bin`, your terminal goes on using that, with the same settings and spaces. Keep both up to date, or remove the other one.

To remove the app, unmount your spaces first:

```bash
sudo apt purge open-spacefs-desktop
```

Your settings and what is in your bucket stay.

The package also brings an AppArmor profile. The window needs a sandbox, and Ubuntu lets only programs with a profile make one. That is why the app does not work as a single file there.

## Build

Go is enough. The GTK libraries are loaded when the app starts (`libgtk-4-1`, `libwebkitgtk-6.0-4`).

```bash
make desktop       # bin/ospacefs-desktop
make desktop-deb   # the package, in dist/
make desktop-test  # needs FUSE, google-chrome and dpkg-deb, or skips what needs them
```

The tests use a fake `ospacefs`, the real one with a bucket on this computer, and the page in Chrome without a window. With `DESKTOP_PICTURES=FOLDER` they also write pictures of the page.
