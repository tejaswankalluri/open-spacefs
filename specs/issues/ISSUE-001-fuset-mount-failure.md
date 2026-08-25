# ISSUE-001: macOS mounting broken — jacobsa/fuse ↔ FUSE-T 1.2.7 (go-nfsv4) incompatibility

**Status:** RESOLVED-WORKAROUND 2026-08-25 — macOS transport pivoted to pure-Go
loopback NFS (ADR-012); ISSUE-001 §8 acceptance passes end-to-end. Upstream
jacobsa↔fuse-t breakage remains real; kept as reference for any future retry.
Original report follows.
**Filed:** 2026-08-24 · **Component:** `internal/vfs` (macOS transport), upstream FUSE-T
**Severity:** High — blocks all real-mount verification on macOS
**Author context:** Open-SpaceFS project, see `README.md`, `specs/architecture.md`

---

## 1. TL;DR

`ospacefsd -mount <dir> -space demo` fails on macOS with:

```
ospacefsd: vfs: mount /Users/apple/osfs-demo: mount (background): fuse-t failed: EOF
```

The failure has been **isolated to the jacobsa/fuse ↔ FUSE-T interface** by reproducing it
with jacobsa's own untouched sample filesystem. Nothing in Open-SpaceFS code participates
in the failing handshake. The closed-source helper (`go-nfsv4`) negotiates the FUSE session,
starts its loopback server, prints the intended `mount` argv — then exits without performing
the kernel mount and without logging any error.

## 2. Environment

| Component | Value |
|---|---|
| macOS | 15.7.7 (BuildVersion 24G720), x86_64 |
| FUSE-T | 1.2.7 (`brew install --cask fuse-t`; pkg installed with sudo) |
| Helper binary | `/usr/local/bin/go-nfsv4 -> "/Library/Application Support/fuse-t/bin/go-nfsv4-1.2.7"` (**closed source**) |
| Go binding | `github.com/jacobsa/fuse v0.0.0-20260630194014-a124548f6da7` |
| Go | 1.26.4 darwin/amd64 |
| Repo | `/Users/apple/Teja/projects/open-spacefs` |

## 3. What works (verified same day)

1. **Everything below the kernel boundary**: R2 space loads, manifest decode, tree build,
   FUSE server constructs, jacobsa spawns `go-nfsv4` correctly with socketpair fds.
2. **Non-root NFS mounts are allowed on this Mac** — critical fact for the recommended fix:
   ```
   mount -o port=9,mountport=9,vers=4 -t nfs 127.0.0.1:/ ~/osfs-test
   → "mount_nfs: can't mount ... Connection refused"   (errno 61, NOT EPERM)
   ```
   i.e. `/sbin/mount` executes `mount_nfs` fine as a normal user.
3. `/etc/hosts` contains `127.0.0.1 fuse-t` (installer-added).
4. `FUSE_NFSSRV_PATH` env override in jacobsa IS honored (verified: bogus path → `FUSE-T not found`).

## 4. Reproduction (deterministic)

```bash
cd /Users/apple/Teja/projects/open-spacefs
make build
mkdir -p ~/osfs-demo
./bin/ospacefsd -mount ~/osfs-demo -space demo     # .env must exist (it does)
# ~4s later: "vfs: mount ... fuse-t failed: EOF"
```

Minimal upstream-only repro (no Open-SpaceFS code):

```
/tmp/opencode/fuset-min/main.go      # mounts jacobsa's own hellofs sample with default FuseImpl
/tmp/opencode/fuset-min/probe        # built binary
→ identical failure: "MOUNT ERR: mount (background): fuse-t failed: EOF"
```

## 5. Evidence

### 5.1 go-nfsv4's own log (`~/Library/Logs/fuse-t/fuse-t.log`)

```
starting...
comm socket: 3
montor socket: 4
fuse session negotiated profile=v3 client=libfuse3 proto=7.23 max_write=1048576 ...
Server version 1.2.7 running at 127.0.0.1:52100
Mounting: /Users/apple/osfs-demo
mount [-o port=52100,mountport=52100,vers=4,ro,rwsize=1048576 -t nfs fuse-t:/osfs-demo /Users/apple/osfs-demo]
Connection closed            ← last line; process then exits; mon socket read gets EOF
```

Note: the equivalent manual command **succeeds in spawning mount_nfs as non-root**
(see §3.2), so privilege is *not* the failure. No error line is ever emitted.

### 5.2 Second failure mode — SMB backend

Injecting `--backend smb` via the documented `FUSE_NFSSRV_PATH` wrapper trick:

```
wrapper: exec /usr/local/bin/go-nfsv4 --backend smb -c "$@"
```

Result: jacobsa receives a SUCCESS monitor reply (daemon logs `mounted space=demo ...`),
**but no kernel mount ever appears in `mount(8)`** and the target dir stays empty. A
stray `go-nfsv4 --backend smb` process lingers. So the monitor protocol reports success
for a mount that did not happen.

### 5.3 Observability dead-end

`go-nfsv4` ignores/drops diagnostics even under `-d -c` with stderr redirected through
the wrapper (`console.log` stays empty). Its only reliable output channel is the default
logfile, which ends at `Connection closed`. Closed-source ⇒ cannot instrument further.

### 5.4 Ruled out

- Our vfs/server code (hellofs sample reproduces identically)
- Missing privileges (§3.2 proves user-mounts permitted)
- `FUSE_NFSSRV_PATH` mishandling (verified honored)
- Stale-port interference (reproduces with fresh ports; "Failed to listen: 52100" warning
  is cosmetic fallout of a prior crashed attempt holding a port)
- Test-harness process reaping (final runs used Python `start_new_session=True`;
  NOTE for testers: plain `cmd &` backgrounding DOES get reaped by the opencode shell
  harness mid-run — always launch long-lived daemons detached via start_new_session)

## 6. Root-cause hypotheses (unproven)

1. Protocol drift between jacobsa's monitor-socket handshake (write `"mount"`,
   expect 4-byte reply) and what go-nfsv4 1.2.7 expects/replies — though session
   negotiation succeeds, suggesting partial compatibility.
2. go-nfsv4's spawned `mount` subprocess failing silently (stderr swallowed by the helper).
3. macOS 15.7.x NFS-client behavioral change that 1.2.7 (built ~Jun 2025) doesn't handle.

Upstream trackers likely relevant: `macos-fuse-t/fuse-t` issues; LUKSbox's
`docs/MACOS_FUSE_T.md` independently documents go-nfsv4 misbehavior (unmount aborts).

## 7. Fix directions (ordered by recommendation)

### A. Pivot macOS transport to pure-Go loopback NFS (RECOMMENDED — ADR-012 pending)

Implement `internal/vfs/nfs`: serve the existing `fscore.Tree` over NFSv3 using
`github.com/willscott/go-nfs` (+ its `billy.Filesystem` adapter), then have ospacefsd
mount itself via `/sbin/mount_nfs` (non-root — proven §3.2).

- Removes the closed-source dependency entirely; Linux keeps jacobsa/fuse unchanged
- Known risk: Apple NFSv3 client vs go-nfs quirks reported on macOS **26.x** (TigerFS
  issue #34) — this machine is 15.7, expected unaffected; verify early
- Daemon wiring: new flag `-transport nfs|fuse` (default nfs on darwin, fuse on linux)

### B. macFUSE fallback

`brew install --cask macfuse` + kext approval. jacobsa explicitly supports it
(`FuseImpl: FUSEImplMacFUSE`). Richest semantics, worst install UX.

### C. Upstream engagement

File `macos-fuse-t/fuse-t` issue with §5 evidence; simultaneously try their FSKit backend
(**macOS 26+ only** — N/A here) or pin an older fuse-t (e.g. 1.0.49 era) to bisect.

## 8. Acceptance criteria (any fix)

On this machine, from repo root:

```bash
./bin/ospacefsd -mount ~/osfs-demo -space demo &
sleep 5
mount | grep osfs-demo                       # live mount visible
ls -R ~/osfs-demo                            # readme.txt docs/guide.md media/big.bin
cat ~/osfs-demo/readme.txt                   # seeded content
shasum -a 256 ~/osfs-demo/media/big.bin      # == f701723bc14775f899aae3269c45aa2a2c586983762b996b359c31a23ba09bda
kill -TERM <ospacefsd pid>                   # clean unmount, exit 0
```

Demo data already seeded in R2 bucket `open-spacefs` (space `demo`; seeder:
`go run ./deploy/dev/seed`). Credentials live in `.env` at repo root (gitignored).

## 9. Related repo state

- Transport decision discussion → ADR-003 (original FUSE-T choice), pending ADR-012 (pivot)
- vfs abstraction keeps both transports possible: `internal/vfs/mount.go` (fuse),
  future `internal/vfs/nfs`
- Task tracker entry: `specs/tasks.md` § Discovered Tasks → T1-D1
