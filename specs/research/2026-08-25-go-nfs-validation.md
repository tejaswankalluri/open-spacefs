# Research: willscott/go-nfs validation for Open-SpaceFS macOS transport

**Date:** 2026-08-25 · **Result: VALIDATED ✅ — integration approved**
**Environment:** macOS 15.7.7 (x86_64), go-nfs v0.0.4, go-billy v5.9.1, Go 1.26.4

## Method

Three standalone probes (`/tmp/opencode/nfsprobe/`, scratch space — not committed)
mounted via the kernel client exactly as the product will:

```bash
mount -o port=$PORT,mountport=$PORT,vers=3,tcp -t nfs 127.0.0.1:/ <mountpoint>
```

| Probe | Backend | Purpose | Result |
|---|---|---|---|
| A | `billy/osfs` over real dir | Library + kernel client sanity | ✅ PASS |
| osview (upstream example, memphis backend) | custom billy impl by maintainer | "Do custom backends work on macOS?" | ✅ PASS |
| B | **hand-written read-only in-memory FS shaped like our future fscore adapter** | Validate every interface we must implement | ✅ PASS |

## Verification battery (all passing)

- Non-root mount (explicit `port=`/`mountport=`, no portmapper)
- `ls -laR` correct tree incl. implicit directories
- Content reads byte-perfect: full 10 MiB sha256 ✓, positioned `pread` @ 7 MiB ✓
- 4-way concurrent full-file reads, all hashes match
- stat: correct size/mode/uid via `nfsfile.FileInfo{UID,GID,Nlink,Fileid}` Sys() contract
- Read-only enforcement: `touch`/`>` → EACCES; nothing leaked through
- Unmount: `diskutil unmount` as user, clean

## Interface contract learned (feeds the real adapter)

`billy.Filesystem` = Basic+TempFile+Dir+Symlink(+Lstat)+Chroot ≈ 14 methods;
mutating ones return `errReadOnly`. `billy.File` requires ReaderAt (our
`FileReader.ReadAt` slots in directly), plus Writer/Seeker/Truncate/Lock stubs.
go-nfs calls `fs.ReadDir(path)` returning `[]os.FileInfo`; ownership comes from
`Sys()` → `nfsfile.FileInfo{Fileid: stable inode}`.

## Gotchas discovered (operational)

1. **Poisoned mountpoints**: a failed/half-completed mount wedges that directory —
   every subsequent mount there fails instantly with `invalid file system` regardless
   of server health (this masked probe-b's success and likely compounded the FUSE-T
   debugging in ISSUE-001). Always use fresh mountpoints in tests/scripts.
2. zsh does not expand `~` after `if=~` in dd args — earlier "empty read" scare was
   a nonexistent local path, not NFS corruption.
3. The opencode shell harness reaps plain backgrounded children mid-run; long-lived
   daemons in scripts must be launched detached (Python `start_new_session=True`).
4. go-nfs logs almost nothing by default (`LOG_LEVEL=trace` only affects error paths);
   method-level instrumentation is the effective debugging tool.

## Verdict

Proceed with integration per ADR-012: `internal/vfs/nfs` adapter over `fscore`,
daemon `-transport nfs` (default on darwin), Linux keeps jacobsa/fuse.
