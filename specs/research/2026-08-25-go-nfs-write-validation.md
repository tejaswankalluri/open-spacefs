# Research: go-nfs WRITE-op lifecycle for Open-SpaceFS write path (M3 spike)

**Date:** 2026-08-25 · **Result: VALIDATED ✅ — with design-forcing constraints**
**Environment:** macOS 15.7.7 (x86_64), go-nfs v0.0.4, go-billy v5.9.1, Go 1.26.4

## Method

Standalone probe (`/var/folders/.../T/opencode/nfswrite-probe/`, scratch — not committed):
a fully-logged billy.Filesystem over a real directory (every interface method appended a
timestamped line to a call log), served via `nfsgo.Serve` + NullAuthHandler +
CachingHandler and mounted exactly as production:

```bash
mount -o port=N,mountport=N,vers=3,tcp -t nfs 127.0.0.1:/ <fresh-mountpoint>
```

Battery: `echo >`, `>>`, `cp`, dd 8/32 MiB, mid-file overwrite (`dd seek= conv=notrunc`),
`truncate -s`, `mv`, `rm`, concurrent appends; cross-checked against go-nfs v0.0.4 source
(`nfs_onwrite.go`, `nfs_onsetattr.go`, `nfs_oncommit.go`, `file.go`).

## Findings (each confirmed by both log evidence and source)

1. **One billy.File per WRITE RPC — no persistent write handles.** Every kernel WRITE
   arrives as `OpenFile(path, O_RDWR)` → optional `Seek(offset)` → `Write(buf)` →
   **`Close()`**, with a NEW file pointer each RPC (dd at wsize=32 KiB produced one full
   cycle per 32 KiB). NFSv3 has no open/close concept, so the daemon can never see an
   application's close(). ⇒ Write-session state must be keyed by PATH in the backend
   (mirror of readerCache), NOT stored in billy.File structs. roFile.Close() no-op rule
   stays; write files are per-RPC ephemeral.
2. **Offset==0 skips Seek.** go-nfs only seeks when `req.Offset > 0`; appends emerge from
   open-at-0 + sequential Write. Overwrites carry explicit Seek(offset).
3. **CREATE = Create()+Close immediately** (zero-size), then data lands via separate
   WRITE RPCs to the same path. A fresh file's first bytes may arrive well after Create.
4. **COMMIT (fsync) is a protocol-level no-op in go-nfs v0.0.4** ("we always push writes
   to the backing store" — not true for our staged pipeline). The server never learns
   about fsync/close. ⇒ Manifest commits cannot be driven by fsync/close; they must be
   time/idle-driven (background flusher + idle-commit timer). Documented honestly as v1
   scope; upstream hook would be needed for real COMMIT semantics.
5. **SETATTR(size)** (truncate/ftruncate) = `OpenFile(O_WRONLY|O_EXCL)` + `Truncate(n)` +
   `Close`. Our OpenFile must tolerate this flag combination on existing files.
6. **chmod/chown/chtimes ride SETATTR via `billy.Change`** (handler-provided Chmod/Lchown/
   Chtimes). Without it: cp/tar/rsync fail with "fchmod failed: Input/output error"
   (reproduced: plain `cp` hit it). Data still lands correctly. Fix direction: implement
   Chmod/Chtimes on our backend (chown can stay unsupported → EACCES/NotSupp).
7. **AppleDouble churn:** every mutating op makes macOS create+close+remove `._<name>`
     companions repeatedly (xattr probes). These become manifest/object-store garbage if
   persisted naively. Backend should short-circuit `._*` paths (serve them transiently,
   never persist) — same class as `.DS_Store`. Finder xattrs themselves have no NFSv3
   representation (no xattr ops in v0.0.4).
8. **Writes arrive as O_RDWR** (go-nfs opens O_RDWR regardless of app's O_WRONLY).
9. **Correctness:** all files byte-perfect after battery incl. truncate-to-1MiB and
   mid-file overwrite; 32 MiB dd through loopback ≈ 48 MB/s (per-RPC cycle cost visible:
   ~390 µs per 32 KiB open/write/close round trip). Unmount + SIGTERM clean.

## Design consequences for M3 (feeds T3-01/T3-04)

- Staging/pipeline state is session-per-path owned by the backend registry (like
  readerCache); billy write files are thin per-RPC views.
- No close/fsync signal exists: durability comes from the flusher cadence + manifest
  commit policy (idle timer / block-fill driven). kill -9 recovery (T3-03) is mandatory,
  not optional, because "close" never reaches us.
- Truncate must handle arbitrary size sets on open files (manifest resize + tail GC).
- `._*` filtering belongs in the vfs backend layer (T3-04), not pipeline.
- cp/tar/rsync need billy.Change (Chmod/Chtimes) or they error after writing — track as
  T3 follow-up; document `cat src > dst` / dd as working alternatives until then.

## Verdict

Write path proceeds per architecture §5.2 with the path-keyed session model. go-nfs
v0.0.4 is usable for M3; COMMIT no-op and missing Change are accepted limitations with
workarounds documented here (upstream contribution candidate post-v1).
