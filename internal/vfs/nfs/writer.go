package nfs

// The write layer maps go-nfs's per-RPC handle model (one billy.File per
// WRITE, no close/fsync signal — see specs/research/
// 2026-08-25-go-nfs-write-validation.md) onto pipeline sessions: all mutable
// state lives in a path-keyed registry; rwFile handles are thin per-RPC views.
// Commits are driven by an idle/dirty-age sweeper because the transport never
// announces close or fsync (ADR-017).

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/uuid"

	billy "github.com/go-git/go-billy/v5"

	"github.com/tejaswankalluri/open-spacefs/internal/cache"
	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/meta"
	"github.com/tejaswankalluri/open-spacefs/internal/pipeline"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// Deps carries the write-path components the daemon constructs once per mount.
type Deps struct {
	DB         *meta.DB
	Staging    *pipeline.Staging
	Flusher    *pipeline.Flusher
	Committer  *pipeline.Committer
	Journal    pipeline.Journal // may be nil
	GC         *pipeline.GC     // may be nil
	BlockSize  int64
	CommitIdle time.Duration // idle delay before a dirty session commits; 0 = default
	SweepEvery time.Duration // registry sweep cadence; 0 = default (tests shrink it)
}

const (
	defaultCommitIdle = 3 * time.Second
	defaultSweepEvery = 500 * time.Millisecond
	maxDirtyAge       = 5 * time.Second // commit cadence under continuous writes
	maxRenameRetries  = 3
)

// errRemoved means the entry was unlinked while a commit involving it ran.
// Callers treat it as completed-with-rollback, not as a retryable failure.
var errRemoved = errors.New("ospacefs-nfs: entry removed during commit")

// appleDoublePrefix marks macOS metadata companions ("._x", ".DS_Store").
// They are accepted and discarded so Finder/xattr churn never reaches manifests
// or object storage (write-probe research finding #7).
func isMetaNoise(name string) bool {
	base := path.Base(name)
	return strings.HasPrefix(base, "._") || base == ".DS_Store"
}

// writer owns every writable path's session and commit lifecycle.
type writer struct {
	space string
	b     *backend
	d     Deps

	mu     sync.Mutex
	byPath map[string]*writeEntry

	stopOnce sync.Once
	stop     chan struct{}
	done     chan struct{}
}

type writeEntry struct {
	path string
	sess *pipeline.Session
	cr   *cache.CachedReader // committed-data fallback; nil for new files

	lastWrite  atomic.Int64 // unix nano of last mutation
	dirtySince atomic.Int64 // unix nano staging began; 0 = clean

	// subMu guards submitted: the sweeper marks flushed generations while a
	// concurrent Sync-path commit may reset the map, so a bare sync.Map
	// swap-by-assignment would race those per-entry accesses.
	subMu     sync.Mutex
	submitted map[int64]uint32 // block idx -> gen already handed to the flusher

	// removed is set by the unlink flows before anything is released or
	// deleted. In-flight commits check it after Commit returns and roll back
	// any manifest they published, so a sweeper tick racing an unlink can
	// never resurrect the file (locally or in object storage).
	removed atomic.Bool
}

func newWriter(space string, b *backend, d Deps) *writer {
	if d.CommitIdle <= 0 {
		d.CommitIdle = defaultCommitIdle
	}
	if d.SweepEvery <= 0 {
		d.SweepEvery = defaultSweepEvery
	}
	w := &writer{
		space:  space,
		b:      b,
		d:      d,
		byPath: map[string]*writeEntry{},
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
	}
	go w.sweepLoop()
	return w
}

func (w *writer) sweepLoop() {
	defer close(w.done)
	ticker := time.NewTicker(w.d.SweepEvery)
	defer ticker.Stop()
	for {
		select {
		case <-w.stop:
			return
		case <-ticker.C:
			w.sweep()
		}
	}
}

// sweep submits newly-complete blocks to the flusher and commits sessions by
// idle or dirty-age policy. Errors log and retry next tick — nothing here may
// wedge the mount.
func (w *writer) sweep() {
	ctx := context.Background()
	now := time.Now()
	for _, ent := range w.snapshotEntries() {
		if ent.removed.Load() {
			continue // unlinked: committing would resurrect the file
		}
		w.submitComplete(ent)

		dirty := ent.dirtySince.Load()
		if dirty == 0 {
			continue
		}
		idle := now.UnixNano() - ent.lastWrite.Load()
		if idle >= int64(w.d.CommitIdle) || now.UnixNano()-dirty >= int64(maxDirtyAge) {
			if _, err := w.commitEntry(ctx, ent); err != nil &&
				!errors.Is(err, errRemoved) {
				slog.Warn("ospacefs-nfs: idle commit failed; will retry",
					"path", ent.path, "err", err)
			}
		}
	}
}

func (w *writer) snapshotEntries() []*writeEntry {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]*writeEntry, 0, len(w.byPath))
	for _, e := range w.byPath {
		out = append(out, e)
	}
	return out
}

// submitComplete hands full dirty blocks to the flusher once per generation,
// so background PUTs overlap ongoing writes instead of waiting for commit.
func (w *writer) submitComplete(ent *writeEntry) {
	for _, idx := range ent.sess.CompleteBlocks() {
		cur := ent.sess.BlockGen(idx)
		ent.subMu.Lock()
		if prev, ok := ent.submitted[idx]; ok && prev == cur {
			ent.subMu.Unlock()
			continue
		}
		ent.submitted[idx] = cur
		ent.subMu.Unlock()
		if err := w.d.Flusher.Submit(ent.sess, idx); err != nil {
			slog.Warn("ospacefs-nfs: flush submit failed",
				"path", ent.path, "idx", idx, "err", err)
		}
	}
}

// getOrAdd returns the live entry for path, creating it over sess. New
// entries get a backfill hook so first-touch blocks inherit committed bytes.
func (w *writer) getOrAdd(p string, sess *pipeline.Session) *writeEntry {
	w.mu.Lock()
	defer w.mu.Unlock()
	if ent := w.byPath[p]; ent != nil {
		return ent
	}
	ent := &writeEntry{
		path:      p,
		sess:      sess,
		cr:        w.readerFor(p),
		submitted: map[int64]uint32{},
	}
	if ent.cr != nil {
		cr := ent.cr
		sess.SetBackfill(func(idx int64, dst []byte) error {
			// On failure the block stays unstaged and reads self-heal through
			// the committed reader; commit-time composition merges base data.
			_, err := cr.ReadAt(dst, idx*sess.BlockSize())
			if err != nil && !errors.Is(err, io.EOF) {
				slog.Warn("ospacefs-nfs: backfill read failed",
					"path", p, "idx", idx, "err", err)
				return err
			}
			return nil
		})
	}
	w.byPath[p] = ent
	return ent
}

// readerFor fetches the committed-data fallback reader for a writable open.
// Missing manifests (brand-new files) yield nil: their unstaged ranges are
// extension zeros that the session itself serves.
func (w *writer) readerFor(p string) *cache.CachedReader {
	node, err := w.b.tree.Resolve(p)
	if err != nil || node.File == nil {
		return nil
	}
	cr, cerr := w.b.readers.getOrAdd(p, func() (*cache.CachedReader, error) {
		// Manifest fetches ride the network: transient storage errors must
		// not surface as permanent EACCES on kernel opens (go-nfs maps any
		// non-ENOENT open error to NFS3ERR_ACCESS).
		var r *fscore.FileReader
		var rerr error
		for attempt := 0; attempt < 4; attempt++ {
			r, rerr = fscore.OpenReader(context.Background(), w.b.backend, node.File)
			if rerr == nil || !store.IsTransient(rerr) {
				break
			}
			time.Sleep(time.Duration(250*(attempt+1)) * time.Millisecond)
		}
		if rerr != nil {
			return nil, rerr
		}
		return cache.NewCachedReader(w.b.cacheH, r, node.File.Space, node.File.UUID,
			node.File.Version, cache.ReaderOpts{MaxReadahead: w.b.maxAhead})
	})
	if cerr != nil {
		slog.Warn("ospacefs-nfs: open reader", "path", p, "err", cerr)
		return nil
	}
	return cr
}

// --- billy.File for writable opens ---

// rwFile is a stateless per-RPC view: go-nfs opens, seeks, writes and closes
// it for every WRITE RPC. The session in the entry carries all real state.
type rwFile struct {
	reg  *writer
	ent  *writeEntry
	off  int64
	name string
}

func (f *rwFile) Name() string { return f.name }

func (f *rwFile) Write(p []byte) (int, error) {
	n, err := f.ent.sess.WriteAt(p, f.off)
	f.off += n
	f.reg.mutate(f.ent)
	return int(n), err
}

// overlayROFile is a read-only view of a live write session. go-nfs opens it
// for kernel READ RPCs (billy.Open), which must not fail just because the
// manifest has not been published yet.
type overlayROFile struct{ rwFile }

func (f *overlayROFile) Write([]byte) (int, error) { return 0, errReadOnly }
func (f *overlayROFile) Truncate(int64) error      { return errReadOnly }

// Read serves sequential reads at the cursor (go-nfs reads through read-only
// handles; this exists for interface completeness).
func (f *rwFile) Read(p []byte) (int, error) {
	n, err := f.ReadAt(p, f.off)
	f.off += int64(n)
	return n, err
}

// ReadAt overlays staged/uploaded bytes onto committed data: the session
// answers everything it owns (including zero extension holes); ErrNotStaged
// ranges fall through to the cached committed reader.
func (f *rwFile) ReadAt(p []byte, off int64) (int, error) {
	total := 0
	for total < len(p) {
		cur := off + int64(total)
		if cur >= f.ent.sess.Size() {
			break
		}
		n, err := f.ent.sess.ReadAt(p[total:], cur)
		total += n
		switch {
		case err == nil:
			// session filled to logical EOF or buffer end
		case errors.Is(err, pipeline.ErrNotStaged):
			if f.ent.cr == nil {
				break
			}
			// The session may have filled a staged prefix before stopping at
			// the unstaged range in this same call, so resume from where the
			// buffer actually stands — not from the call's start offset.
			m, rerr := f.ent.cr.ReadAt(p[total:], off+int64(total))
			total += m
			if rerr != nil && !errors.Is(rerr, io.EOF) {
				return total, rerr
			}
		default:
			return total, err
		}
		if n == 0 && total < len(p) {
			break // defensive: no progress
		}
	}
	if total < len(p) {
		return total, io.EOF
	}
	return total, nil
}

func (f *rwFile) Seek(offset int64, whence int) (int64, error) {
	size := f.ent.sess.Size()
	switch whence {
	case io.SeekEnd:
		offset += size
	case io.SeekCurrent:
		offset += f.off
	}
	if offset < 0 {
		return 0, syscall.EINVAL
	}
	f.off = offset
	return offset, nil
}

func (f *rwFile) Truncate(size int64) error {
	err := f.ent.sess.Truncate(size)
	f.reg.mutate(f.ent)
	return err
}

// Sync drains journal + uploads and commits immediately (fsync-class callers).
func (f *rwFile) Sync() error {
	return f.reg.flushNow(context.Background(), f.ent)
}

// Close is bookkeeping only — sessions outlive handles because the transport
// never announces application closes.
func (f *rwFile) Close() error  { return nil }
func (f *rwFile) Lock() error   { return nil }
func (f *rwFile) Unlock() error { return nil }

var _ billy.File = (*rwFile)(nil)

// sinkFile accepts and discards AppleDouble / xattr-companion traffic.
type sinkFile struct{ name string }

func (s *sinkFile) Name() string                      { return s.name }
func (s *sinkFile) Read([]byte) (int, error)          { return 0, io.EOF }
func (s *sinkFile) ReadAt([]byte, int64) (int, error) { return 0, io.EOF }
func (s *sinkFile) Write(p []byte) (int, error)       { return len(p), nil }
func (s *sinkFile) Seek(off int64, _ int) (int64, error) {
	return off, nil
}
func (s *sinkFile) Truncate(int64) error { return nil }
func (s *sinkFile) Sync() error          { return nil }
func (s *sinkFile) Close() error         { return nil }
func (s *sinkFile) Lock() error          { return nil }
func (s *sinkFile) Unlock() error        { return nil }

var _ billy.File = (*sinkFile)(nil)

// --- create / open-for-write ---

// relPath converts a cleaned absolute billy path to the manifest's relative
// form ("a/b.txt"); proto validation rejects leading slashes.
func relPath(clean string) string {
	return strings.TrimPrefix(clean, "/")
}

// create registers a brand-new empty file. It becomes visible in the tree
// immediately at zero size — go-nfs Lstats the path right after CREATE
// (nfs_oncreate → attrs.Apply) and would return EIO otherwise — then its
// manifest publishes at the first sweep or once data lands.
func (w *writer) create(p string) (billy.File, error) {
	if isMetaNoise(p) {
		return &sinkFile{name: p}, nil
	}
	clean := w.b.clean(p)
	if node, rerr := w.b.tree.Resolve(clean); rerr == nil && !node.IsDir && node.File != nil {
		w.retireVersion(node.File.UUID)
	}
	uuid := uuid.NewString()
	sess, err := w.d.Staging.Open(w.space, uuid, relPath(clean), w.d.BlockSize, 0)
	if err != nil {
		return nil, err
	}
	row := meta.FileRow{
		FileUUID: uuid, Space: w.space, Path: relPath(clean),
		Size: 0, Mtime: time.Now().Unix(), MVersion: 0,
	}
	if uerr := w.d.DB.UpsertFile(row); uerr != nil {
		slog.Warn("ospacefs-nfs: create meta row", "path", clean, "err", uerr)
	}
	if aerr := w.b.tree.AddFile(row); aerr != nil {
		slog.Warn("ospacefs-nfs: create tree node", "path", clean, "err", aerr)
	}
	ent := w.getOrAdd(clean, sess)
	w.touch(ent)
	slog.Info("ospacefs-nfs: created", "space", w.space, "path", clean)
	return &rwFile{reg: w, ent: ent, name: clean}, nil
}

// openWrite implements OpenFile with any write-ish flag. go-nfs opens O_RDWR
// for every WRITE RPC; O_TRUNC arrives directly and via SETATTR-size.
func (w *writer) openWrite(p string, flag int) (billy.File, error) {
	if isMetaNoise(p) {
		return &sinkFile{name: p}, nil
	}
	clean := w.b.clean(p)
	node, nerr := w.b.tree.Resolve(clean)
	switch {
	case nerr == nil && !node.IsDir && node.File != nil:
		sess, err := w.d.Staging.Open(w.space, node.File.UUID, relPath(clean),
			w.d.BlockSize, node.File.Size)
		if err != nil {
			return nil, err
		}
		if flag&os.O_TRUNC != 0 && node.File.Size > 0 {
			// Truncate is destructive: publish the emptied state
			// synchronously so no later open can serve pre-truncate bytes.
			if terr := sess.Truncate(0); terr != nil {
				return nil, terr
			}
			ent0 := w.getOrAdd(clean, sess)
			if _, cerr := w.commitEntry(context.Background(), ent0); cerr != nil {
				slog.Warn("ospacefs-nfs: truncate commit",
					"path", clean, "err", cerr)
			}
			w.touch(ent0)
			return &rwFile{reg: w, ent: ent0, name: clean}, nil
		}
		ent := w.getOrAdd(clean, sess)
		w.touch(ent)
		return &rwFile{reg: w, ent: ent, name: clean}, nil
	case os.IsNotExist(nerr):
		if flag&os.O_CREATE != 0 {
			return w.create(p)
		}
		return nil, fs.ErrNotExist
	case nerr == nil && node.IsDir:
		return nil, syscall.EISDIR
	default:
		return nil, fs.ErrNotExist
	}
}

// --- rename / remove / mkdir ---

// rename republishes old as new: tree + meta rows move immediately, an active
// session follows, the stored manifest follows via next commit (or immediately
// when clean), and a replaced target is deleted with its blocks queued for GC.
func (w *writer) rename(oldPath, newPath string) error {
	if isMetaNoise(oldPath) || isMetaNoise(newPath) {
		return nil // metadata companions are transient by design
	}
	oldClean, newClean := w.b.clean(oldPath), w.b.clean(newPath)
	if oldClean == "/" || newClean == "/" {
		return syscall.EINVAL
	}
	node, nodeErr := w.b.tree.Resolve(oldClean)
	ent := w.entryFor(oldClean)
	if nodeErr != nil && ent == nil {
		// Not in the tree and no active session: genuinely absent.
		return fs.ErrNotExist
	}
	if nodeErr == nil && node.IsDir {
		return syscall.EPERM // v1: dirs are implicit; renaming them is meaningless
	}
	if nodeErr != nil {
		// Uncommitted session file: registry is the source of truth. Move it
		// and let the eventual commit publish under the new path.
		w.mu.Lock()
		delete(w.byPath, oldClean)
		ent.path = newClean
		w.byPath[newClean] = ent
		w.mu.Unlock()
		ent.sess.SetPath(relPath(newClean))
		slog.Info("ospacefs-nfs: renamed (uncommitted)",
			"space", w.space, "from", oldClean, "to", newClean)
		return nil
	}

	// POSIX replace semantics: drop the target first — both a committed
	// tree entry and any uncommitted session living at the new path.
	if ent := w.entryFor(newClean); ent != nil {
		ent.removed.Store(true) // its in-flight commit must not republish below
		w.mu.Lock()
		delete(w.byPath, newClean)
		w.mu.Unlock()
		_ = ent.sess.Release()
	}
	if tNode, terr := w.b.tree.Resolve(newClean); terr == nil && !tNode.IsDir {
		if rerr := w.removeFile(newClean, tNode); rerr != nil {
			return rerr
		}
	}

	row, err := w.d.DB.GetFileByPath(w.space, strings.TrimPrefix(oldClean, "/"))
	if err != nil {
		return fs.ErrNotExist
	}
	newRow := row
	newRow.Path = strings.TrimPrefix(newClean, "/")
	if uerr := w.d.DB.UpsertFile(newRow); uerr != nil {
		return uerr
	}
	if aerr := w.b.tree.AddFile(newRow); aerr != nil {
		return aerr
	}
	if rerr := w.b.tree.Remove(oldClean); rerr != nil {
		slog.Warn("ospacefs-nfs: tree remove after rename",
			"path", oldClean, "err", rerr)
	}

	// An active write follows the rename.
	w.mu.Lock()
	if ent := w.byPath[oldClean]; ent != nil {
		delete(w.byPath, oldClean)
		ent.path = newClean
		w.byPath[newClean] = ent
		ent.sess.SetPath(relPath(newClean))
	}
	w.mu.Unlock()

	w.b.readers.Remove(oldClean)
	w.b.readers.Remove(newClean)

	// Clean sessions must not leave the stored manifest pointing at the old
	// path forever: rewrite it now. Dirty sessions defer to their commit.
	if ent := w.entryFor(newClean); ent == nil || ent.dirtySince.Load() == 0 {
		if err := w.rewriteManifestPath(row.FileUUID, newClean); err != nil {
			slog.Warn("ospacefs-nfs: manifest path rewrite deferred",
				"uuid", row.FileUUID, "err", err)
		}
	}
	slog.Info("ospacefs-nfs: renamed", "space", w.space,
		"from", oldClean, "to", newClean)
	return nil
}

// rewriteManifestPath bumps the stored manifest version purely to carry the
// new Path field (block content untouched). Bounded retries; conflicts defer
// to the sweeper like other races.
func (w *writer) rewriteManifestPath(uuidv, newPath string) error {
	ctx := context.Background()
	for attempt := 0; attempt < maxRenameRetries; attempt++ {
		rc, err := w.b.backend.Get(ctx, proto.ManifestKey(w.space, uuidv), 0, -1)
		if err != nil {
			if store.IsNotFound(err) {
				return nil // never committed; nothing stored to rewrite
			}
			return err
		}
		man, derr := proto.Decode(rc)
		rc.Close()
		if derr != nil {
			return derr
		}
		man.Path = strings.TrimPrefix(newPath, "/")
		man.Version++
		var buf bytes.Buffer
		if err := man.Encode(&buf); err != nil {
			return err
		}
		if err := w.b.backend.Put(ctx, proto.ManifestKey(w.space, uuidv),
			bytes.NewReader(buf.Bytes()), int64(buf.Len())); err != nil {
			return err
		}
		conf, err := w.b.backend.Get(ctx, proto.ManifestKey(w.space, uuidv), 0, -1)
		if err != nil {
			return err
		}
		got, derr := proto.Decode(conf)
		conf.Close()
		if derr != nil {
			return derr
		}
		if got.Version == man.Version {
			if w.d.Journal != nil {
				_ = w.d.Journal.ManifestCommitted(w.space, uuidv, man.Version)
			}
			if row, gerr := w.d.DB.GetFileByPath(w.space,
				strings.TrimPrefix(newPath, "/")); gerr == nil {
				row.MVersion = man.Version
				_ = w.d.DB.UpsertFile(row)
				_ = w.b.tree.AddFile(row)
			}
			return nil
		}
	}
	return fmt.Errorf("rename manifest rewrite conflicted %d times", maxRenameRetries)
}

// removeFile unlinks a file: release any active session, delete its manifest,
// meta row, and tree leaf, and queue orphaned block keys for GC.
func (w *writer) removeFile(clean string, node *fscore.Node) error {
	if node.File == nil {
		return fs.ErrNotExist
	}
	keys := w.manifestKeys(node.File.UUID) // best-effort, before deletion

	w.mu.Lock()
	ent := w.byPath[clean]
	if ent != nil {
		delete(w.byPath, clean)
	}
	w.mu.Unlock()
	if ent != nil {
		// Flag before releasing/deleting: any commit already past its
		// closed-check must observe this after Commit returns and roll back.
		ent.removed.Store(true)
		_ = ent.sess.Release()
	}

	if err := w.b.backend.Delete(context.Background(),
		proto.ManifestKey(w.space, node.File.UUID)); err != nil &&
		!store.IsNotFound(err) {
		return err
	}
	if err := w.d.DB.DeleteFile(w.space, strings.TrimPrefix(clean, "/")); err != nil {
		return err
	}
	if err := w.b.tree.Remove(clean); err != nil {
		slog.Warn("ospacefs-nfs: tree remove", "path", clean, "err", err)
	}
	if w.d.GC != nil && len(keys) > 0 {
		w.d.GC.EnqueueUnlink(w.space, keys)
	} else if node.File.Size > 0 && len(keys) == 0 {
		slog.Warn("ospacefs-nfs: remove could not load block keys for GC",
			"space", w.space, "path", clean, "uuid", node.File.UUID, "size", node.File.Size)
	}
	w.b.readers.Remove(clean)
	slog.Info("ospacefs-nfs: removed", "space", w.space, "path", clean)
	return nil
}

// removeUncommitted drops a session file that never reached storage: no
// manifest, meta row, or blocks exist yet.
func (w *writer) removeUncommitted(clean string, ent *writeEntry) error {
	w.mu.Lock()
	if cur := w.byPath[clean]; cur == ent {
		delete(w.byPath, clean)
	} else {
		ent = nil // raced away; nothing to release
	}
	w.mu.Unlock()
	if ent != nil {
		// Same discipline as removeFile: flag before the session dies.
		ent.removed.Store(true)
		_ = ent.sess.Release()
	}
	slog.Info("ospacefs-nfs: removed (uncommitted)", "space", w.space, "path", clean)
	return nil
}

// retireVersion deletes a superseded manifest object and queues the block
// keys it referenced for GC. Used when Create/Truncate destroy prior content:
// storage must stop serving the old bytes immediately. Callers own meta-row
// updates (Upsert overwrites in place; same-uuid flows keep the row).
func (w *writer) retireVersion(uuidv string) {
	keys := w.manifestKeys(uuidv)
	if err := w.b.backend.Delete(context.Background(),
		proto.ManifestKey(w.space, uuidv)); err != nil && !store.IsNotFound(err) {
		slog.Warn("ospacefs-nfs: retire manifest delete", "uuid", uuidv, "err", err)
	}
	if w.d.GC != nil && len(keys) > 0 {
		w.d.GC.EnqueueUnlink(w.space, keys)
	}
}

func (w *writer) manifestKeys(uuidv string) []string {
	rc, err := w.b.backend.Get(context.Background(),
		proto.ManifestKey(w.space, uuidv), 0, -1)
	if err != nil {
		return nil
	}
	defer rc.Close()
	man, err := proto.Decode(rc)
	if err != nil {
		return nil
	}
	out := make([]string, 0, len(man.Blocks))
	for _, b := range man.Blocks {
		out = append(out, b.Key)
	}
	return out
}

// removeDir removes an EMPTY directory node (implicit dirs included).
func (w *writer) removeDir(clean string) error {
	node, err := w.b.tree.Resolve(clean)
	if err != nil {
		return fs.ErrNotExist
	}
	if !node.IsDir {
		return syscall.ENOTDIR
	}
	if len(node.Children) > 0 {
		return syscall.ENOTEMPTY
	}
	if clean == "/" {
		return syscall.EINVAL
	}
	return w.b.tree.Remove(clean)
}

// mkdirAll materializes directory nodes in memory. v1 limitation: empty dirs
// do not survive remount (the tree builds from file manifests only).
func (w *writer) mkdirAll(clean string) error {
	if clean == "/" {
		return nil
	}
	return w.b.tree.AddDir(clean)
}

// --- lifecycle ---

// touch records activity only (opens must not look dirty to the sweeper).
func (w *writer) touch(ent *writeEntry) {
	ent.lastWrite.Store(time.Now().UnixNano())
}

// mutate records activity AND opens the dirty window for commit policy.
func (w *writer) mutate(ent *writeEntry) {
	now := time.Now().UnixNano()
	ent.lastWrite.Store(now)
	if ent.dirtySince.Load() == 0 {
		ent.dirtySince.Store(now)
	}
}

func (w *writer) entryFor(p string) *writeEntry {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.byPath[p]
}

// flushNow drains journal + uploads and commits immediately (Sync/fsync-class).
func (w *writer) flushNow(ctx context.Context, ent *writeEntry) error {
	if fl, ok := w.d.Journal.(interface{ Flush(context.Context) error }); ok {
		if err := fl.Flush(ctx); err != nil {
			return err
		}
	}
	if err := w.d.Flusher.WaitIdle(ctx); err != nil {
		return err
	}
	_, err := w.commitEntry(ctx, ent)
	return err
}

// commitEntry publishes the session's frozen state and refreshes local
// indexes so readers on this mount see the new version.
func (w *writer) commitEntry(ctx context.Context, ent *writeEntry) (*pipeline.CommitResult, error) {
	if ent.removed.Load() {
		// The entry was unlinked before this commit started (possibly via a
		// stale snapshot pointer); committing would resurrect the file.
		return nil, errRemoved
	}
	res, err := w.d.Committer.Commit(ctx, ent.sess)
	if err != nil {
		return nil, err
	}
	if ent.removed.Load() {
		// The unlink landed while Commit ran. Its manifest publish may have
		// raced past the removal's own delete, so undo the publication here —
		// checking only before Commit is not enough because the freeze happens
		// inside Commit and the flag can flip at any later point.
		w.rollbackPublished(res.Manifest)
		return nil, errRemoved
	}
	man := res.Manifest
	row := meta.FileRow{
		FileUUID: man.FileUUID,
		Space:    man.Space,
		Path:     man.Path,
		Size:     man.Size,
		Mtime:    man.MtimeUnix,
		MVersion: man.Version,
	}
	if uerr := w.d.DB.UpsertFile(row); uerr != nil {
		slog.Warn("ospacefs-nfs: meta update after commit",
			"path", ent.path, "err", uerr)
	}
	if aerr := w.b.tree.AddFile(row); aerr != nil {
		slog.Warn("ospacefs-nfs: tree refresh after commit",
			"path", ent.path, "err", aerr)
	}
	if w.d.Journal != nil {
		_ = w.d.Journal.ManifestCommitted(man.Space, man.FileUUID, man.Version)
	}
	// Cached readers hold the old version; force re-open on next read.
	w.b.readers.Remove(ent.path)
	ent.cr = w.readerFor(ent.path)
	if ent.dirtySince.Load() != 0 {
		ent.dirtySince.Store(0)
	}
	ent.subMu.Lock()
	ent.submitted = make(map[int64]uint32)
	ent.subMu.Unlock()
	return res, nil
}

// rollbackPublished undoes a commit that raced an unlink: the just-published
// manifest object is deleted and its blocks queued for GC. Best-effort — the
// mount-time orphan sweep reaps anything left behind. Local meta/tree/journal
// stay untouched so the removed file cannot come back.
func (w *writer) rollbackPublished(man *proto.Manifest) {
	if err := w.b.backend.Delete(context.Background(),
		proto.ManifestKey(man.Space, man.FileUUID)); err != nil &&
		!store.IsNotFound(err) {
		slog.Warn("ospacefs-nfs: rollback of manifest published for removed file",
			"space", man.Space, "uuid", man.FileUUID, "err", err)
	}
	if w.d.GC != nil && len(man.Blocks) > 0 {
		keys := make([]string, 0, len(man.Blocks))
		for _, blk := range man.Blocks {
			keys = append(keys, blk.Key)
		}
		w.d.GC.EnqueueUnlink(man.Space, keys)
	}
}

// shutdown stops the sweeper, commits every live session best-effort, and
// releases staging state. Called from Export's stop before the listener dies.
func (w *writer) shutdown(ctx context.Context) {
	w.stopOnce.Do(func() {
		close(w.stop)
		<-w.done

		w.mu.Lock()
		ents := make([]*writeEntry, 0, len(w.byPath))
		for _, e := range w.byPath {
			ents = append(ents, e)
		}
		w.mu.Unlock()

		for _, ent := range ents {
			if err := w.d.Flusher.WaitIdle(ctx); err != nil {
				slog.Warn("ospacefs-nfs: shutdown wait", "err", err)
			}
			if _, err := w.commitEntry(ctx, ent); err != nil {
				slog.Warn("ospacefs-nfs: shutdown commit",
					"path", ent.path, "err", err)
			}
			_ = ent.sess.Release()
		}
		w.mu.Lock()
		w.byPath = map[string]*writeEntry{}
		w.mu.Unlock()
	})
}
