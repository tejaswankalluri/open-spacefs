#!/bin/sh
# Installs ospacefs for Linux into ~/.local/bin, or updates it there. It needs no root.
#
#   VERSION=v0.1.0   a certain version instead of the newest one
#   BIN_DIR=/a/path  another folder
set -eu

fail() {
	echo "install.sh: $*" >&2
	exit 1
}

fetch() { # address, file
	if command -v curl >/dev/null; then
		curl -fsSL -o "$2" "$1"
	elif command -v wget >/dev/null; then
		wget -q -O "$2" "$1"
	else
		fail "curl or wget is needed"
	fi || fail "cannot download $1"
}

main() {
	releases=${RELEASES:-https://github.com/tejaswankalluri/open-spacefs/releases}
	bin=${BIN_DIR:-$HOME/.local/bin}
	[ "$(uname -s)" = Linux ] || fail "there are only files for Linux. On a Mac, build it from source"
	case $(uname -m) in
	x86_64 | amd64) arch=amd64 ;;
	aarch64 | arm64) arch=arm64 ;;
	*) fail "there is no file for this computer ($(uname -m))" ;;
	esac
	command -v sha256sum >/dev/null || fail "sha256sum is needed, to check the download"

	tmp=$(mktemp -d)
	trap 'rm -rf "$tmp"' EXIT
	trap 'exit 1' HUP INT TERM

	if [ -n "${VERSION:-}" ]; then
		fetch "$releases/download/$VERSION/checksums.txt" "$tmp/checksums.txt"
	else
		fetch "$releases/latest/download/checksums.txt" "$tmp/checksums.txt"
	fi
	line=$(grep "_linux_$arch\.tar\.gz\$" "$tmp/checksums.txt") || fail "the release has no file for $arch"
	file=${line##* }
	version=${file#open-spacefs_}
	version=${version%_linux_*}
	echo "Downloading ospacefs $version for $arch ..."
	fetch "$releases/download/$version/$file" "$tmp/$file"
	(cd "$tmp" && echo "$line" | sha256sum -c - >/dev/null 2>&1) ||
		fail "the download is damaged: it does not fit its checksum. Nothing was installed"
	tar -xzf "$tmp/$file" -C "$tmp"

	# A program that runs stays as it is: it keeps the old file.
	mkdir -p "$bin"
	cp "$tmp/${file%.tar.gz}/ospacefs" "$bin/.ospacefs.new"
	chmod 755 "$bin/.ospacefs.new"
	mv -f "$bin/.ospacefs.new" "$bin/ospacefs"
	echo "Installed $("$bin/ospacefs" --version) in $bin"

	case ":$PATH:" in
	*":$bin:"*) ;;
	*)
		echo "This folder is not in your PATH, so the program is not found by its name yet."
		echo "For bash, run this and open a new terminal: echo 'export PATH=\"$bin:\$PATH\"' >> ~/.bashrc"
		;;
	esac
	command -v fusermount3 >/dev/null || echo "To mount spaces, also install the package fuse3."
	echo "Go on with: ospacefs setup"
}

main # at the end, so that half a download of this file does nothing
