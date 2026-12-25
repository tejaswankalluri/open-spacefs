#!/usr/bin/env bash
# demo-cli.sh — M4 exit demo: drive Open-SpaceFS using ONLY the ospacefs CLI.
#
# Prereqs: .env with R2 creds (or a populated ~/.config/open-spacefs/config.yaml);
# a seeded space (default m2bench). Does not invoke ospacefsd directly.
#
# Usage:
#   bash deploy/dev/demo-cli.sh
#   SPACE_NAME=m1demo bash deploy/dev/demo-cli.sh
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$REPO"

SPACE="${SPACE_NAME:-m2bench}"
MP="${HOME}/OpenSpaceFS/${SPACE}"
CLI="${REPO}/bin/ospacefs"
if [ -z "${SPACEFS_ENV_FILE:-}" ] && [ -f .env ]; then
  export SPACEFS_ENV_FILE="$REPO/.env"
fi

log() { printf '\n== %s ==\n' "$*"; }
die() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }

cleanup() {
  set +e
  "$CLI" unmount "$SPACE" >/dev/null 2>&1 || true
  if mount | grep -q "on $MP "; then
    diskutil unmount force "$MP" >/dev/null 2>&1 || umount -f "$MP" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

log "build"
make build >/dev/null

log "config verify"
"$CLI" config verify || die "config verify failed"

log "spaces list"
"$CLI" spaces list | tee /tmp/osfs-spaces.$$
grep -qx "$SPACE" /tmp/osfs-spaces.$$ || die "space $SPACE not listed (seed it first)"

log "unmount any prior mount"
"$CLI" unmount "$SPACE" >/dev/null 2>&1 || true

log "mount $SPACE"
"$CLI" mount "$SPACE"
mount | grep -q "on $MP " || die "mount table missing $MP"

log "read + hash a file under the mount"
TARGET=""
for cand in "$MP/media/big.bin" "$MP/media/hello.txt" "$MP/hello.txt"; do
  if [ -f "$cand" ]; then TARGET="$cand"; break; fi
done
[ -n "$TARGET" ] || die "no readable demo file under $MP"
# Hash first 1 MiB (or whole file if smaller) — proves live read path.
HEAD_SHA=$(dd if="$TARGET" bs=1m count=1 2>/dev/null | shasum -a 256 | awk '{print $1}')
[ -n "$HEAD_SHA" ] || die "hash failed"
echo "hashed $TARGET head → $HEAD_SHA"

log "status (expect live cache stats)"
"$CLI" --json status "$SPACE" | tee /tmp/osfs-status.$$
grep -q '"alive": true' /tmp/osfs-status.$$ || die "status not alive"
grep -q '"cache"' /tmp/osfs-status.$$ || die "status missing cache"

log "unmount"
"$CLI" unmount "$SPACE"
mount | grep -q "on $MP " && die "mount residue remains"
pgrep -x ospacefsd >/dev/null 2>&1 && die "ospacefsd process still running"

trap - EXIT
echo
echo "PASS: M4 exit demo complete (space '$SPACE', CLI-only path)"
