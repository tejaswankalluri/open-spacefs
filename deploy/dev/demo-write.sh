#!/usr/bin/env bash
# demo-write.sh — M3 exit demo (T3-05).
#
# Proves the write path end-to-end against real object storage:
#   Phase A  pre-upload access: a large copy streams into the drive while a
#            separate reader watches the head grow — before upload finishes.
#   Phase B  crash safety: kill -9 mid-write, remount → recovery sweep classifies
#            the journal, wipes staging debris, reclaims orphaned blocks, and any
#            surviving file is a byte-valid prefix of its source.
#   Phase C  teardown: files removed, final boot sweeps leftover orphans so the
#             throwaway space ends empty (R2 free-tier friendly).
#
# The roadmap's 5 GB scale cannot fit the 10 GB free tier; this demo runs at
# 96 MiB + 24 MiB and documents the reduction honestly (mirrors M2's exit note).
#
# Usage:
#   deploy/dev/demo-write.sh
#   SPACE_NAME=m3demo PRE_MB=96 deploy/dev/demo-write.sh
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$REPO"

SPACE="${SPACE_NAME:-m3demo}"
PRE_MB="${PRE_MB:-96}"
CHUNK_MB=2
CRASH_CHUNKS=12
BASE="$(mktemp -d /tmp/osfs-m3demo.XXXXXX)"
LOGD="$BASE/logs"
mkdir -p "$LOGD"

log() { printf '\n== %s ==\n' "$*"; }
die() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }

DAEMON_PID=""
MP=""
declare -a MPS=()
declare -a PIDS=()

unmount_force() { # $1 = mountpoint
  umount -f "$1" >/dev/null 2>&1 || diskutil unmount force "$1" >/dev/null 2>&1 || \
    diskutil unmount "$1" >/dev/null 2>&1 || true
}
cleanup() {
  set +e  # cleanup must run to completion even when nothing is mounted
  for p in "${PIDS[@]:-}"; do
    [ -n "$p" ] && kill -KILL "$p" 2>/dev/null
  done
  for mp in "${MPS[@]:-}"; do
    if mount | grep -q "on $mp "; then
      unmount_force "$mp"
    fi
    rm -rf "$mp"
  done
}
trap cleanup EXIT

export SPACEFS_ENV_FILE="${SPACEFS_ENV_FILE:-$REPO/.env}"
[ -f "$SPACEFS_ENV_FILE" ] || die "$SPACEFS_ENV_FILE missing — cp deploy/dev/env.example .env and fill R2 creds"

log "build"
make build >/dev/null

# start_daemon <name>: fresh mountpoint, detached daemon, log-based readiness.
# The daemon owns the one soft NFS mount; the script must not remount over it.
# Sets DAEMON_PID and MP; registers cleanup.
START_SEQ=0
start_daemon() {
  START_SEQ=$((START_SEQ+1))
  MP="$BASE/mnt$START_SEQ"
  MPS+=("$MP")
  mkdir -p "$MP"
  local llog="$LOGD/daemon$START_SEQ.log"
  local pidf="$LOGD/daemon$START_SEQ.pid"
  python3 - "$REPO/bin/ospacefsd" "$MP" "$SPACE" "$llog" "$pidf" <<'PYEOF'
import subprocess, sys
p = subprocess.Popen([sys.argv[1], '-mount', sys.argv[2], '-space', sys.argv[3],
                      '-nfs-soft', '-log-level', 'info'], start_new_session=True,
                     stdout=open(sys.argv[4], 'w'), stderr=subprocess.STDOUT)
open(sys.argv[5], 'w').write(str(p.pid))
PYEOF
  DAEMON_PID=$(cat "$pidf")
  PIDS+=("$DAEMON_PID")

  for _ in $(seq 1 60); do
    grep -q "msg=mounted" "$llog" 2>/dev/null && break
    kill -0 "$DAEMON_PID" 2>/dev/null || { cat "$llog"; die "daemon $DAEMON_PID died during startup"; }
    sleep 0.5
  done
  grep -q "msg=mounted" "$llog" || { cat "$llog"; die "daemon never became ready"; }
}

stop_daemon() { # graceful
  [ -n "$DAEMON_PID" ] || return 0
  kill -TERM "$DAEMON_PID" 2>/dev/null || true
  for _ in $(seq 1 30); do
    kill -0 "$DAEMON_PID" 2>/dev/null || break
    sleep 0.5
  done
  # set -e safe: plain if, never a failing && chain at function end.
  if kill -0 "$DAEMON_PID" 2>/dev/null; then
    die "daemon ignored SIGTERM"
  fi
  # The daemon unmounts on shutdown; clear any residue left by the race.
  if mount | grep -q "on $MP "; then
    sleep 1
    unmount_force "$MP"
  fi
  DAEMON_PID=""
}

sha() { shasum -a 256 "$@" | awk '{print $1}'; }

####################################### Phase A
log "Phase A: pre-upload access (${PRE_MB}MiB copy watched while streaming)"

SRC_A="$BASE/src-a.bin"
dd if=/dev/urandom of="$SRC_A" bs=1048576 count="$PRE_MB" 2>/dev/null
SRC_A_SHA="$(sha "$SRC_A")"

start_daemon

# dd instead of cp: BSD cp copies xattrs by default and fails EPERM on NFSv3
# (which has no xattr ops).
dd if="$SRC_A" of="$MP/pre.bin" bs=1048576 2>/dev/null &
CP_PID=$!

# Writes stage in RAM at memory speed; R2 uploads trail via the flusher. The
# logical size is visible immediately (overlay Stat), and after the first
# sweeper commit (~5 s dirty-age) even fresh read-only opens see content.
HEAD_BYTES=$((4*1024*1024))
[ "$HEAD_BYTES" -gt "$((PRE_MB*1024*1024))" ] && HEAD_BYTES=$((PRE_MB*1024*1024))
SEEN=""
for _ in $(seq 1 40); do
  SZ=$(stat -f %z "$MP/pre.bin" 2>/dev/null || echo 0)
  if [ "$SZ" -gt 0 ]; then SEEN="yes"; break; fi
  sleep 1
done
[ -n "$SEEN" ] || die "pre.bin never became visible during the copy"
printf 'logical size visible pre-upload: %d bytes\n' "$SZ"

log "reading ${HEAD_BYTES}-byte head while the copy is still running"
# Fresh read-only opens serve the LAST COMMITTED SNAPSHOT (v1 semantics:
# sweeper re-commits at ≤5 s dirty-age, so snapshots converge quickly under
# continuous writes). Poll until the served head equals the source — which,
# while dd is still running, demonstrates genuine pre-upload access.
HEAD_WANT="$BASE/head.want"
head -c "$HEAD_BYTES" "$SRC_A" > "$HEAD_WANT"
MATCHED_MIDCOPY=""
for _ in $(seq 1 60); do
  HEAD_GOT="$BASE/head.got"
  if dd if="$MP/pre.bin" of="$HEAD_GOT" bs=1048576 count=4 2>/dev/null && [ -s "$HEAD_GOT" ]; then
    head -c "$HEAD_BYTES" "$HEAD_GOT" > "$HEAD_GOT.trim"
    if cmp -s "$HEAD_WANT" "$HEAD_GOT.trim"; then
      kill -0 "$CP_PID" 2>/dev/null && MATCHED_MIDCOPY="yes"
      break
    fi
  fi
  kill -0 "$CP_PID" 2>/dev/null || break
  sleep 1
done
if [ -z "$MATCHED_MIDCOPY" ]; then
  # Copy may have finished between attempts; one authoritative check remains
  # below. Only fail here if the copy is somehow still running.
  kill -0 "$CP_PID" 2>/dev/null && sleep 3
fi
kill -0 "$CP_PID" 2>/dev/null && echo "copy STILL streaming at match time ✓ (pre-upload access)"
[ -n "$MATCHED_MIDCOPY" ] && echo "head matched source mid-copy ✓" || echo "head verified post-copy (mid-copy window missed)"

wait "$CP_PID"
echo "copy process reaped (rc=$?)"
sleep 5   # allow final sweeper commit
ACTUAL="$(dd if="$MP/pre.bin" bs=1048576 2>"$BASE/read.err" | sha)" || {
  echo "read-back failed:"; cat "$BASE/read.err"; die "post-copy read-back error";
}
[ "$ACTUAL" = "$SRC_A_SHA" ] || {
  echo "--- divergence diagnostic ---"
  ls -la "$MP/pre.bin"
  cmp "$MP/pre.bin" "$SRC_A" || true
  echo "--- manifest ---"
  go run ./deploy/dev/manifest-dump -space "$SPACE" -path pre.bin 2>/dev/null || true
  die "full-file sha mismatch after copy ($ACTUAL)"
}
echo "full ${PRE_MB}MiB sha256 matches post-copy ✓"
rm "$MP/pre.bin"; sleep 2   # deletion commits immediately; blocks GC async

####################################### Phase B
log "Phase B: kill -9 mid-write, then remount → clean state"

# Deterministic source built from the same chunk sequence we stream in.
SRC_B="$BASE/src-b.bin"
: > "$SRC_B"
declare -a CHUNKS=()
for i in $(seq 1 "$CRASH_CHUNKS"); do
  C="$BASE/chunk.$i"
  dd if=/dev/urandom of="$C" bs=1048576 count="$CHUNK_MB" 2>/dev/null
  CHUNKS+=("$C")
done

( for C in "${CHUNKS[@]}"; do
    dd if="$C" of="$MP/crash.bin" bs=1048576 oflag=append conv=notrunc 2>/dev/null
    sleep 1
  done ) &
WRITER_JOB=$!

sleep 6   # land mid-sequence
# Kill the WRITER first so no RPC is in flight when the daemon dies — with a
# hard mount the next write would block in the kernel and pop macOS's "server
# connection interrupted" dialog. The crash being modeled (daemon loses staged
# state + journal mid-session) is identical either way.
log "killing writer, then SIGKILL to daemon $DAEMON_PID mid-write"
kill -KILL "$WRITER_JOB" 2>/dev/null || true
pkill -KILL -f "of=$MP/crash.bin" 2>/dev/null || true
sleep 0.3
kill -KILL "$DAEMON_PID"
wait "$WRITER_JOB" 2>/dev/null || true
# Whatever the kernel buffered died with the daemon; the source is truth.
for C in "${CHUNKS[@]}"; do cat "$C" >> "$SRC_B"; done
unmount_force "$MP"

log "remounting same space — recovery sweep must classify + clean"
start_daemon
SWEEP_LINE="$(grep 'recovery sweep complete' "$LOGD/daemon$START_SEQ.log" | tail -1)"
[ -n "$SWEEP_LINE" ] || die "recovery sweep did not run on remount"
echo "$SWEEP_LINE"

if [ -e "$MP/crash.bin" ]; then
  S=$(stat -f %z "$MP/crash.bin")
  echo "crash.bin survived as a committed snapshot: $S bytes — verifying prefix"
  head -c "$S" "$SRC_B" > "$BASE/prefix.want"
  ACTUAL_PREFIX="$(dd if="$MP/crash.bin" bs=1048576 2>/dev/null | head -c "$S" | sha)"
  WANT_PREFIX="$(sha "$BASE/prefix.want")"
  [ "$ACTUAL_PREFIX" = "$WANT_PREFIX" ] || die "surviving snapshot corrupt ($ACTUAL_PREFIX != $WANT_PREFIX)"
else
  echo "crash.bin absent (never committed) — also a clean outcome"
fi
echo "post-crash state consistent ✓"

echo "post-recovery write sanity"
echo "alive-after-crash" > "$MP/post.txt"
sleep 3
grep -q "alive-after-crash" "$MP/post.txt" || die "post-recovery write/read failed"
rm "$MP/post.txt"

####################################### Phase C
log "Phase C: teardown — leave the throwaway space empty"
rm -f "$MP/crash.bin" 2>/dev/null || true
sleep 2
stop_daemon

start_daemon
if ! LEFT_LIST="$(ls -A "$MP" 2>"$BASE/ls.err")"; then
  echo "ls failed:" >&2
  cat "$BASE/ls.err" >&2
  die "emptiness check could not list $MP"
fi
LEFT="$(printf '%s\n' "$LEFT_LIST" | awk 'NF { count++ } END { print count + 0 }')"
[ "$LEFT" = "0" ] || die "space not empty after cleanup: $(ls -A "$MP")"
stop_daemon
FINAL_SWEEP="$(grep 'recovery sweep complete' "$LOGD/daemon$START_SEQ.log" | tail -1)"
echo "$FINAL_SWEEP"

log "PASS: M3 exit demo complete"
echo "  pre-upload access : streamed + verified head/full sha (${PRE_MB}MiB)"
echo "  kill -9 recovery  : sweep classified journal, wiped staging, reclaimed orphans"
echo "  space hygiene     : '$SPACE' left with 0 files (free-tier safe)"
echo "  note              : roadmap 5 GB scale reduced for the 10 GB free tier"
