#!/usr/bin/env bash
# bench.sh — M2/M4 benchmark harness against a mounted Open-SpaceFS drive.
#
# Prereqs: brew install fio; an active mount (ospacefsd -mount <dir> -space <s>).
# Usage: MOUNT=~/osfs-demo deploy/dev/bench.sh [label]
#
# Profiles mirror specs/roadmap.md M2: seq-1M, rand-4K, rand-1M (read-only).
# Results land in specs/benchmarks/<date>-<label>/ as raw fio JSON.
set -euo pipefail

MOUNT="${MOUNT:?set MOUNT=/path/to/mounted-drive}"
LABEL="${1:-run}"
FILE="${FILE:-media/big.bin}"   # must exist in the mounted space (seeded by deploy/dev/seed)
DATE="$(date +%Y-%m-%d)"
OUT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)/specs/benchmarks/${DATE}-${LABEL}"
mkdir -p "$OUT"

command -v fio >/dev/null || die "fio not installed: brew install fio"
mount | grep -q "on $MOUNT " || die "$MOUNT is not a mountpoint"

die() { printf 'bench: %s\n' "$*" >&2; exit 1; }

run() { # name rw bs size
  local name="$1" rw="$2" bsz="$3" sz="$4"
  echo "== $name =="
  fio --name="$name" --filename="$MOUNT/$FILE" --rw="$rw" --bs="$bsz" \
      --size="$sz" --direct=0 --runtime=30 --time_based --group_reporting \
      --output-format=json --output="$OUT/$name.json" >/dev/null
}

# warm the file into cache first so we measure served-path, not cold-fill
dd if="$MOUNT/$FILE" of=/dev/null bs=4m count=8 2>/dev/null || true

run seq-1M read 1m 256m
run rand-4K randread 4k 64m
run rand-1M randread 1m 256m

echo "results written under $OUT"
