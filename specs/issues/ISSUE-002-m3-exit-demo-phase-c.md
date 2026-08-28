# ISSUE-002: M3 exit demo (`demo-write.sh`) Phase C dies silently — READDIR on fresh remount fails under soft mount

**Date:** 2026-08-26 · **Status:** CLOSED 2026-08-28 — T3-05 / M3 exit accepted at 96 MiB
**Severity:** was blocking M3 exit demo (T3-05)
**Repo:** ~/Teja/projects/open-spacefs · branch main · HEAD 849fdef + uncommitted T3-05 tree (commit left for owner)

> **Resolution update (2026-08-28):** M3 exit is accepted. After the Phase C
> shell fix (2026-08-26), two more live defects blocked default-scale runs:
> `Session.grow` dropped the 96–128 KiB NFS write (cmp char 98,305), and
> `openRO` mapped a missing first-commit manifest to NFS3ERR_ACCESS. Both are
> fixed. `SPACE_NAME=m3demo PRE_MB=96 bash deploy/dev/demo-write.sh` passed
> twice on 2026-08-28; space left empty. See §11.

> **Resolution update (2026-08-26):** The Phase C exit was not a stalled NFS
> `READDIR`. `ls -A` succeeded against daemon3, but the following `grep -v '^$'`
> returned status 1 for an empty directory. With `set -o pipefail`, that status
> silently terminated the command substitution and script. The count now uses
> `awk`, which emits `0` and exits successfully for an empty listing. The script
> also no longer mounts a second NFS export over the daemon-owned mountpoint;
> `ospacefsd -nfs-soft` applies the demo's bounded soft-retry policy to that one
> mount. A 24 MiB live run reached daemon3, listed the fresh remount, and shut it
> down cleanly. A second 24 MiB run failed in Phase A at byte 98,305 before it
> could reach Phase C, so the full M3 acceptance remains open.

---

## 1. TL;DR (historical report)

Before the resolution above, `SPACE_NAME=m3demo bash deploy/dev/demo-write.sh`
could pass **Phase A** (pre-upload access, full-file sha over a streamed copy)
and **Phase B** (kill -9 mid-write → remount → recovery sweep → consistent
state) at 24 MiB scale, then die silently inside **Phase C** at the emptiness
check:

```bash
LEFT="$(ls -A "$MP" | grep -v '^$' | wc -l | tr -d ' ')"
```

No error text was printed because `set -e` killed the script when the pipeline
returned nonzero. The initial READDIR-timeout hypothesis was disproved by the
later captured empty `ls.err` and daemon3 lifecycle logs; see §10.

Latest run: `/tmp/opencode/t305-repro3.log` (Phase A+B PASS, death at Phase C).
Daemon logs for that run: `/tmp/osfs-m3demo.OyYJhQ/logs/daemon{1,2,3}.log`
(daemon3 = final remount; its last lines show sweep 0/0/0 + `msg=mounted`, i.e.
server-side healthy when the client `ls` died).

## 2. Environment

- macOS 15.7.7 x86_64, Go 1.26.4, fio installed. R2 creds in repo `.env`.
- Mount style used by the script (soft on purpose — see §5 gotcha #1):
  `/sbin/mount -o port=P,mountport=P,vers=3,tcp,soft,timeo=50,retrans=2 -t nfs 127.0.0.1:/ <mp>`
- Space `m3demo` in bucket `open-spacefs` is currently **EMPTY and clean**
  (last sweep: journal 0, interrupted 0, ghosts 0, staging 0, orphans 0) — a
  pristine starting point.
- Working tree: DO NOT COMMIT yet. Contains T3-04 follow-ups + T3-05 script +
  agent fixes + heavy `TEMP` debug logging (grep `"ospacefs-nfs: TEMP"` — must
  all be removed before the final commit). Untracked diagnostic tools exist
  under `deploy/dev/{bfetch,dblk,mdump,r2ls,vblocks}` (agent-built R2/manifest
  inspection helpers — keep or delete, your call).

## 3. Demo structure (deploy/dev/demo-write.sh)

- **Phase A**: dd 24 MiB (PRE_MB env; default 96) into `$MP/pre.bin` while
  polling head reads → verifies logical size visible instantly, head matches
  source, full-file sha256 matches post-copy. **PASSES.**
- **Phase B**: append 12×2 MiB chunks (1 s apart) to `$MP/crash.bin`; kill the
  WRITER first, then `kill -9` the daemon; remount same space (new daemon);
  assert recovery-sweep line present; assert crash.bin absent-or-valid-prefix;
  write+read `post.txt` sanity. **PASSES.**
- **Phase C**: rm leftovers → stop_daemon → start_daemon →
  `ls -A` emptiness assertion → stop → PASS banner. **FAILS SILENTLY HERE.**

## 4. Evidence for the Phase C failure

From the latest run (`/tmp/osfs-m3demo.OyYJhQ`):

- `daemon2.log`: post.txt written + removed cleanly; `unmounting mnt2`;
  `ospacefsd stopped`. Server side flawless.
- `daemon3.log`: boot → sweep (all zeros) → `loading space metadata` →
  `cache ready` → `msg=mounted`. Then NOTHING — no ReadDir errors are logged
  because backend.ReadDir has no instrumentation.
- Script stdout ends at the Phase C header; `DEMO_EXIT=1`.

Static analysis of the failure point: with `set -euo pipefail`, the
command-substitution pipeline `ls -A | grep | wc` fails the whole statement when
`ls` errors ⇒ silent exit. So the immediate need is to capture `ls`'s actual
error (EIO vs EACCES vs timeout) — one `echo` + `2>&1` capture turns this from
mystery into data:

```bash
if ! LEFT_LIST="$(ls -A "$MP" 2>"$BASE/ls.err")"; then
  echo "ls failed:"; cat "$BASE/ls.err"
  die "emptiness check could not list $MP"
fi
```

### Hypotheses to test (ranked)

1. **Soft-mount first-RPC stall.** Something about the just-created mount makes
   the first READDIR exceed `timeo=50,retrans=2`. Candidate causes: macOS nfs
   client doing an initial ACCESS/FSINFO/FSSTAT probe burst against a loopback
   server whose CachingHandler serializes oddly; or our handler blocking in
   `meta.DB` (single connection!) behind sweep/journal flush work still running
   post-boot. Instrument `backend.ReadDir` + `backend.Stat` entry/exit with
   TEMP logs and correlate timestamps with the client-side failure moment.
2. **Port/handle staleness from rapid remount cycles.** The remount uses the
   port from the NEW pid only (script does this correctly) — verify with
   `lsof -a -p <pid> -i` that the mounted port really matches daemon3, and add
   a TEMP log printing each RPC's path to confirm requests arrive at daemon3
   at all. If NO requests arrive, the problem is client/kernel side (mount
   table residue — see §6 cleanup).
3. **go-nfs CachingHandler negative caching across remounts.** Same client,
   same export path string, repeated mounts: earlier ENOENT LOOKUPs (e.g. for
   removed files) may be memoized kernel-side as negative dentries with long
   TTL. `ls` on mnt3 sends READDIR (fresh) — should bypass dentry cache — but
   confirm which op actually hangs via `nfsstat`/`fs_usage` if needed.

## 5. How to reproduce

```bash
cd ~/Users/apple/Teja/projects/open-spacefs     # repo root (.env lives here)
git status --short                               # expect the uncommitted tree described above
make build
# space m3demo is currently empty/clean; the demo is self-contained:
SPACE_NAME=m3demo PRE_MB=24 bash deploy/dev/demo-write.sh
# → watch it pass Phases A+B, die at Phase C with no message after
#   "== Phase C: teardown ==" (inspect /tmp/opencode/*.log you redirect to)
```

Then instrument and rerun (see §4). Each full run ≈ 2–3 min at 24 MiB.

## 6. Cleanup before/after runs (IMPORTANT — bit us repeatedly)

- Stale NFS mounts against dead ports wedge directories and can pop the macOS
  "Server connection interrupted" dialog. Current state: **4 stale mounts**
  under `/tmp/osfs-m3demo.{DeiKNd,rJXIwz,vHQLmp,jFP9VS}/mnt*` (as of writing).
  Free them with `umount -f <path>` (repeat; `diskutil unmount force` works but
  can hang >2 min on some). Verify: `mount | grep osfs-m3demo | wc -l` → 0.
- Kill strays: `pkill -KILL ospacefsd`.
- ~16 leftover `/tmp/osfs-m3demo.*` BASE dirs can be deleted once their mounts
  are gone.
- NEVER write through a mount whose daemon you just SIGKILLed without a soft
  mount option — that's what created the dialogs.

## 7. Definition of done

1. `bash deploy/dev/demo-write.sh` (SPACE_NAME=m3demo, default 96 MiB) reaches
   `PASS: M3 exit demo complete`, exit=0, twice in a row.
2. All TEMP instrumentation removed (`grep -rn "ospacefs-nfs: TEMP" internal/`
   → 0 hits).
3. `go build ./... && go vet ./... && go test -count=1 -timeout 300s ./...` green;
   `go test -race -count=1 ./internal/vfs/nfs/ ./internal/pipeline/` green.
4. `mount | grep osfs-m3demo | wc -l` == 0 and no ospacefsd processes remain.
5. Update `specs/tasks.md` T3-05 entry + Session Log; roadmap M3 exit note
   (scaled-down size documented honestly); leave commit for the owner unless
   explicitly told otherwise.

## 8. Context: what was already fixed this session (do not regress)

- Ghost meta-row resurrection → `pipeline.Recover.reconcileRows`
  (+ TestRecoverRemovesGhostRows).
- Remove racing in-flight commit → `writeEntry.removed` flag +
  `rollbackPublished` (+ TestRemoveRacingCommitDoesNotResurrect).
- Create-over-existing retires old manifest + GC-enqueues unique blocks;
  O_TRUNC publishes emptied state synchronously
  (+ TestCreateOverExistingRetiresOldVersion, TestOpenTruncPublishesEmptiedStateImmediately).
- openRO transient-retry on manifest fetch (go-nfs maps open errors to EACCES).
- submitted-map race between sweeper and Sync-path commits (subMu).
- Demo script: soft mounts, writer-killed-before-daemon, non-aborting cleanup
  trap (this trap fix landed AFTER the last runs — verify it holds).
- Known-good reference: the identical stack passed Phases A+B repeatedly; the
  standalone T3-04 smoke battery (echo/dd/sha/mv/truncate/rm) passed fully at
  96 MiB on 2026-08-26 ~01:09.

## 9. Rules

- Conventional Commits with `Task: T3-05` in body (only if told to commit).
- gofumpt formatting; no TODO/FIXME without task ID; wrap errors with %w.
- Never edit applied SQLite migrations; never rename proto JSON fields.
- Free tier: keep throwaway data ≤ ~150 MiB and leave space m3demo EMPTY at the end.

## 10. Resolution record (2026-08-26)

### Root cause

The original Phase C expression was:

```bash
LEFT="$(ls -A "$MP" | grep -v '^$' | wc -l | tr -d ' ')"
```

On a healthy empty directory, `grep -v '^$'` produces no output and exits 1.
Because the script enables `pipefail`, the command substitution exits 1 and
`set -e` terminates the script. This explains all of the observed evidence:
daemon3 received no error, `ls.err` was empty when captured, and the script
ended immediately after the Phase C header.

### Changes made

- `deploy/dev/demo-write.sh`: removed the second `/sbin/mount` call from
  `start_daemon`. The daemon owns its NFS mount; mounting the same export over
  that mountpoint again made shutdown/remount ownership ambiguous.
- `deploy/dev/demo-write.sh`: starts the daemon with `-nfs-soft`, captures an
  actual `ls` failure into `$BASE/ls.err`, and counts a successful listing with
  `awk 'NF { count++ } END { print count + 0 }'`. Empty output therefore
  produces a successful count of `0`.
- `cmd/ospacefsd/main.go`: added `-nfs-soft`, disabled by default.
- `internal/vfs/nfs/mount_darwin.go`: applies
  `soft,timeo=50,retrans=2` only when `-nfs-soft` is requested, preserving the
  default mount policy for normal daemon use.
- Removed all temporary `ospacefs-nfs: TEMP` diagnostic logging introduced by
  the earlier investigation.

### Verification

- Static checks passed: `bash -n deploy/dev/demo-write.sh`, `go build ./...`,
  `go vet ./...`, `go test -count=1 -timeout 300s ./...`, and
  `go test -race -count=1 ./internal/vfs/nfs/ ./internal/pipeline/`.
- First live run: `SPACE_NAME=m3demo PRE_MB=24 bash deploy/dev/demo-write.sh`
  passed A and B. Daemon3 logged `mounted`, then `unmounting` and
  `ospacefsd stopped` immediately after the Phase C emptiness check, proving
  the fresh `ls -A` no longer exits silently.
- A second 24 MiB run failed in Phase A with a full-file mismatch at byte
  98,305. That failure occurs before Phase C and is a separate data-integrity
  defect; it prevents closing the overall M3 exit demo acceptance.

## 11. Remaining blockers closed (2026-08-28)

The 98,305 mismatch was `pipeline.Session.grow`: a geometric cap-reslice
returned `b.buf[:want]` without storing it, so the next realloc's `copy(nb,
b.buf)` used `len` (96 KiB) and dropped the 96–128 KiB NFS WRITE. Fast-path
grow now assigns `b.buf = b.buf[:want]` and realloc copies through `b.length`.

Default 96 MiB then failed Phase A with `Permission denied` at 4 MiB of
read-back: `dd if=pre.bin` is `billy.Open`, which fetched a manifest that
does not exist until the first commit. go-nfs maps that to EACCES. `openRO`
now returns `overlayROFile` over the live write session (same overlay Stat
already used for size).

Verification: `SPACE_NAME=m3demo PRE_MB=96 bash deploy/dev/demo-write.sh`
reached `PASS: M3 exit demo complete` twice; no leftover `osfs-m3demo`
mounts or `ospacefsd` processes. T3-05 and the M3 roadmap exit are closed
at this scale (5 GB still free-tier-infeasible).
