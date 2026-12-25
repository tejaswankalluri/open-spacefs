#!/usr/bin/env bash
# demo-read.sh — M1 exit demo (T1-09/T1-10).
#
# Seeds a throwaway space in the configured R2 bucket, mounts it read-only via
# ospacefsd (loopback NFS on macOS / FUSE on Linux), verifies tree + contents +
# byte-exact hashes + read-only enforcement, then unmounts cleanly.
#
# Usage:
#   deploy/dev/demo-read.sh              # seed 10MiB media, full check
#   BIG_MB=50 deploy/dev/demo-read.sh    # bigger media
#   SKIP_SEED=1 EXPECTED_BIG_SHA=... ... # reuse existing space (advanced)
#
# See specs/tasks.md T1-09 and ISSUE-001 §8 for acceptance context.
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$REPO"

SPACE="${SPACE_NAME:-m1demo}"
BIG_MB="${BIG_MB:-10}"
MP="${HOME}/.osfs-demo-check-$$"
LOG="$(mktemp -t osfsd-demo)"

log() { printf '\n== %s ==\n' "$*"; }
die() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }

DAEMON_PID=""
cleanup() {
  if [ -n "$DAEMON_PID" ]; then
    kill -TERM "$DAEMON_PID" 2>/dev/null || true
  fi
  # wait for unmount (daemon does it on shutdown), then force-fallback
  for _ in $(seq 1 30); do
    mount | grep -q "on $MP " || break
    sleep 1
  done
  if mount | grep -q "on $MP "; then
    diskutil unmount "$MP" >/dev/null 2>&1 || umount "$MP" >/dev/null 2>&1 || true
  fi
  [ -n "$DAEMON_PID" ] && kill -0 "$DAEMON_PID" 2>/dev/null && \
    kill -KILL "$DAEMON_PID" 2>/dev/null || true
  rm -rf "$MP"
}
trap cleanup EXIT

export SPACEFS_ENV_FILE="${SPACEFS_ENV_FILE:-$REPO/.env}"
[ -f "$SPACEFS_ENV_FILE" ] || die "$SPACEFS_ENV_FILE missing — cp deploy/dev/env.example .env and fill R2 creds"

log "build"
make build >/dev/null

EXPECTED_BIG_SHA=""
if [ "${SKIP_SEED:-0}" != "1" ]; then
  log "seed space '$SPACE' (${BIG_MB}MiB media)"
  SEED_OUT="$(go run ./deploy/dev/seed -space "$SPACE" -big-mb "$BIG_MB")"
  echo "$SEED_OUT"
  EXPECTED_BIG_SHA="$(printf '%s\n' "$SEED_OUT" | grep 'media/big.bin' | sed 's/.*sha256=//' | tr -d '[:space:]')"
  [ -n "$EXPECTED_BIG_SHA" ] || die "could not parse seeded sha256"
fi

mkdir -p "$MP"

log "start ospacefsd (transport auto-selected)"
nohup ./bin/ospacefsd -mount "$MP" -space "$SPACE" ${TRANSPORT:+-transport "$TRANSPORT"} \
  >>"$LOG" 2>&1 &
DAEMON_PID=$!

for _ in $(seq 1 60); do
  mount | grep -q "on $MP " && break
  sleep 1
done
mount | grep -q "on $MP " || { echo "--- daemon log ---"; cat "$LOG"; die "mount did not appear"; }
log "mounted at $MP"

log "verify tree"
[ -f "$MP/readme.txt" ] || die "readme.txt missing"
grep -q "Hello from Open-SpaceFS" "$MP/readme.txt" || die "readme content mismatch"
[ -f "$MP/docs/guide.md" ] || die "docs/guide.md missing"

log "verify ${BIG_MB}MiB content hash"
ACTUAL="$(shasum -a 256 "$MP/media/big.bin" | awk '{print $1}')"
if [ -n "$EXPECTED_BIG_SHA" ] && [ "$ACTUAL" != "$EXPECTED_BIG_SHA" ]; then
  die "sha mismatch: got $ACTUAL want $EXPECTED_BIG_SHA"
fi
printf 'sha256 ok: %s\n' "$ACTUAL"

log "verify read-only enforcement"
if touch "$MP/.ospacefs-ro-probe" 2>/dev/null; then
  die "write unexpectedly succeeded on read-only mount"
fi

log "shutdown (SIGTERM → clean unmount)"
kill -TERM "$DAEMON_PID"
for _ in $(seq 1 30); do
  kill -0 "$DAEMON_PID" 2>/dev/null || break
  sleep 1
done
kill -0 "$DAEMON_PID" 2>/dev/null && die "daemon did not exit after SIGTERM"

log "PASS: M1 exit demo complete (space '$SPACE', mount verified, unmounted cleanly)"
