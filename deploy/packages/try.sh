#!/bin/sh
# Installs the packages with the package manager of a system, in a container that is thrown
# away, and removes them again. It needs docker and the files of "make packages":
#
#   deploy/packages/try.sh dist/v1.2.3 fedora:latest
set -eu

if [ "$#" = 2 ]; then
	dir=$(cd "$1" && pwd)
	exec docker run --rm -v "$dir:/packages:ro" -v "$(cd "$(dirname "$0")" && pwd)/try.sh:/try.sh:ro" "$2" sh /try.sh
fi

fail() {
	echo "WRONG: $*" >&2
	exit 1
}
quiet() { "$@" >/tmp/log 2>&1 || { tail -n 30 /tmp/log; fail "$*"; }; }
before() { [ "$("$@")" = "$less" ] || fail "$* does not say $less"; }

. /etc/os-release
case $(uname -m) in
x86_64) arch=amd64 ;;
aarch64) arch=arm64 ;;
*) fail "no package for $(uname -m)" ;;
esac
app=true
# The versions are those of TestPackageVersion.
if command -v apt-get >/dev/null; then
	export DEBIAN_FRONTEND=noninteractive
	ext=deb
	quiet apt-get update
	quiet apt-get install -y apparmor
	install() { quiet apt-get install -y "$1"; }
	remove() { quiet apt-get purge -y "$1"; }
elif command -v zypper >/dev/null; then
	ext=rpm
	quiet zypper -n --gpg-auto-import-keys refresh
	quiet zypper -n install findutils
	install() { quiet zypper -n install --allow-unsigned-rpm "$1"; }
	remove() { quiet zypper -n remove "$1"; }
elif command -v dnf >/dev/null; then
	ext=rpm
	case $ID in almalinux | rocky | centos) quiet dnf -y install epel-release ;; esac
	install() { quiet dnf -y install "$1"; }
	remove() { quiet dnf -y remove "$1"; }
elif command -v pacman >/dev/null; then
	ext=pkg.tar.zst less=-1
	before vercmp 1.0.0rc1 1.0.0
	before vercmp 1.0.0rc1 1.0.0rc1+2+gabc
	before vercmp 1.0.0rc1+2+gabc 1.0.0rc2
	before vercmp 1.0.0 1.0.0+5+gabc
	before vercmp 1.0.0+5+gabc 1.0.1
	quiet pacman -Syu --noconfirm
	# 4 is the question whether the app may take the place of the command: yes to that too.
	install() { quiet pacman -U --noconfirm --ask 4 "$1"; }
	remove() { quiet pacman -R --noconfirm "$1"; }
elif command -v apk >/dev/null; then
	ext=apk app=false less='<'
	before apk version -t 1.0.0_rc1 1.0.0
	before apk version -t 1.0.0_rc1 1.0.0_rc1_p2
	before apk version -t 1.0.0_rc1_p2 1.0.0_rc2
	before apk version -t 1.0.0 1.0.0_p5
	before apk version -t 1.0.0_p5 1.0.1
	install() { quiet apk add --allow-untrusted "$1"; }
	remove() { quiet apk del "$1"; }
else
	fail "a package manager that is not known"
fi
if [ $ext = rpm ]; then
	less=-1
	before rpm --eval '%{lua:print(rpm.vercmp("1.0.0~rc1", "1.0.0"))}'
	before rpm --eval '%{lua:print(rpm.vercmp("1.0.0~rc1", "1.0.0~rc1+2+gabc"))}'
	before rpm --eval '%{lua:print(rpm.vercmp("1.0.0~rc1+2+gabc", "1.0.0~rc2"))}'
	before rpm --eval '%{lua:print(rpm.vercmp("1.0.0", "1.0.0+5+gabc"))}'
	before rpm --eval '%{lua:print(rpm.vercmp("1.0.0+5+gabc", "1.0.1"))}'
fi

file() {
	set -- /packages/"$1"_v*_linux_$arch.$ext
	[ "$#" = 1 ] && [ -f "$1" ] || fail "there is not one package $1"
	echo "$1"
}
# The version of the file, which the program has to say too.
version=$(file open-spacefs)
version=${version#*open-spacefs_}
version=${version%_linux_*}
works() {
	[ "$(ospacefs --version)" = "ospacefs $version" ] || fail "it is $(ospacefs --version)"
	command -v fusermount3 >/dev/null || fail "there is no fusermount3"
}

install "$(file open-spacefs)"
works
[ ! -e /usr/bin/ospacefs-desktop ] || fail "the app is there"
last=open-spacefs
if $app; then
	install "$(file open-spacefs-desktop)" # takes the place of the other one
	works
	[ -x /usr/bin/ospacefs-desktop ] || fail "the app is not there"
	[ -x /usr/bin/bwrap ] || fail "there is no bwrap"
	for lib in libgtk-4.so.1 libwebkitgtk-6.0.so.4; do
		ldconfig -p | grep -q "$lib" || fail "there is no $lib"
	done
	if [ $ext = deb ]; then # each AppArmor can read the profile, or passes over it
		apparmor_parser -Q -K /etc/apparmor.d/ospacefs-desktop >/tmp/log 2>&1 || fail "the profile: $(cat /tmp/log)"
		[ -e /etc/apparmor.d/abi/4.0 ] || [ -L /etc/apparmor.d/disable/ospacefs-desktop ] || fail "the profile is not off"
		[ ! -e /etc/apparmor.d/abi/4.0 ] || [ ! -L /etc/apparmor.d/disable/ospacefs-desktop ] || fail "the profile is off"
	fi
	last=open-spacefs-desktop
fi
remove $last
left=$(find /usr /etc -name '*ospacefs*' -o -name '*open-spacefs*' -o -name '*OpenSpaceFS*')
[ -z "$left" ] || fail "it leaves $left"
echo "OK: $PRETTY_NAME"
