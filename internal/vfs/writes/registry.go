package writes

// Shared write registry (ADR-017). Transports wrap Entry with their handle model.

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

	"github.com/tejaswankalluri/open-spacefs/internal/cache"
	"github.com/tejaswankalluri/open-spacefs/internal/chunker"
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
	// AppendAge is how long a file may be written without a pause before it is stored
	// anyway, if it was only appended to; 0 = default.
	AppendAge time.Duration
	// Chunking, when non-zero, opens sessions in CDC mode (v2 manifests via
	// CommitCDC; T5-04+). Zero value keeps v1 fixed-block sessions. The
	// committer must be EnableCDC'd with matching geometry; commitEntry
	// follows the session mode, so mixed fleets stay sound.
	Chunking chunker.Options
}

const (
	defaultCommitIdle = 3 * time.Second
	defaultSweepEvery = 500 * time.Millisecond
	defaultAppendAge  = 60 * time.Second
	maxRenameRetries  = 3
)

// ErrRemoved means the entry was unlinked while a commit involving it ran.
// Callers treat it as completed-with-rollback, not as a retryable failure.
var ErrRemoved = errors.New("ospacefs-writes: entry removed during commit")

// appleDoublePrefix marks macOS metadata companions ("._x", ".DS_Store").
// They are accepted and discarded so Finder/xattr churn never reaches manifests
// or object storage (write-probe research finding #7).
func IsMetaNoise(name string) bool {
	base := path.Base(name)
	return strings.HasPrefix(base, "._") || base == ".DS_Store"
}

// Registry owns every writable path's session and commit lifecycle.
type Registry struct {
	space string
	host  Host
	d     Deps

	mu     sync.Mutex
	byPath map[string]*Entry

	stop chan struct{} // closed when Stop begins
	done chan struct{}

	// InUse reports whether a program has the file open for writing. It is nil if the
	// transport cannot tell. Set it before the first write.
	InUse func(*Entry) bool
}

type Entry struct {
	path string
	sess *pipeline.Session
	cr   atomic.Pointer[cache.CachedReader] // committed-data fallback; nil for new files

	lastWrite  atomic.Int64 // unix nano of last mutation
	dirtySince atomic.Int64 // unix nano staging began; 0 = clean. Changed under subMu

	// committing is held by a commit. Two at a time would both write the next
	// version, and the older bytes could win.
	committing chan struct{}

	// subMu guards submitted: the sweeper marks flushed generations while a
	// concurrent Sync-path commit may reset the map, so a bare sync.Map
	// swap-by-assignment would race those per-entry accesses.
	subMu     sync.Mutex
	submitted map[int64]uint32 // block idx -> gen already handed to the flusher

	// appended is set while the stored version has bytes and everything since then
	// was added after them. So each state is a good older one, also in the middle of
	// writing. Guarded by subMu.
	appended bool

	// broken is set when a change was refused since the daemon ends, so the file may be
	// half written.
	broken atomic.Bool

	unsent atomic.Int64 // what Pending has seen last

	// removed is set by the unlink flows before anything is released or
	// deleted. In-flight commits check it after Commit returns and roll back
	// any manifest they published, so a sweeper tick racing an unlink can
	// never resurrect the file (locally or in object storage).
	removed atomic.Bool
}

// New starts a write registry (and its idle/dirty sweeper) for one space.
func New(space string, host Host, d Deps) *Registry {
	if d.CommitIdle <= 0 {
		d.CommitIdle = defaultCommitIdle
	}
	if d.SweepEvery <= 0 {
		d.SweepEvery = defaultSweepEvery
	}
	if d.AppendAge <= 0 {
		d.AppendAge = defaultAppendAge
	}
	w := &Registry{
		space:  space,
		host:   host,
		d:      d,
		byPath: map[string]*Entry{},
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
	}
	go w.sweepLoop()
	return w
}

func (w *Registry) sweepLoop() {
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

// sweep submits newly-complete blocks to the flusher and commits sessions that are
// idle. Before that the file may be half copied, and half a file must not take the
// place of the former version. A log that is written all day has to get there too, so
// what is only appended to waits for AppendAge at most. Errors log and retry next tick — nothing here may
// wedge the mount.
func (w *Registry) sweep() {
	ctx := context.Background()
	now := time.Now()
	for _, ent := range w.snapshotEntries() {
		if w.stopping() {
			return // the rest is up to Stop
		}
		if ent.removed.Load() {
			continue // unlinked: committing would resurrect the file
		}
		w.submitComplete(ent)

		since := ent.dirtySince.Load()
		if since == 0 {
			continue
		}
		idle := now.UnixNano() - ent.lastWrite.Load()
		if idle >= int64(w.d.CommitIdle) || now.UnixNano()-since >= int64(w.d.AppendAge) && ent.onlyAppended() {
			if _, err := w.commitEntry(ctx, ent); err != nil &&
				!errors.Is(err, ErrRemoved) {
				slog.Warn("ospacefs-writes: idle commit failed; will retry",
					"path", ent.path, "err", err)
			}
		}
	}
}

func (w *Registry) snapshotEntries() []*Entry {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]*Entry, 0, len(w.byPath))
	for _, e := range w.byPath {
		out = append(out, e)
	}
	return out
}

// submitComplete hands full dirty blocks to the flusher once per generation,
// so background PUTs overlap ongoing writes instead of waiting for commit.
func (w *Registry) submitComplete(ent *Entry) {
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
			slog.Warn("ospacefs-writes: flush submit failed",
				"path", ent.path, "idx", idx, "err", err)
		}
	}
}

// openSession opens a staging session in the registry's configured mode:
// CDC (OpenCDC) when Deps.Chunking is set, else v1 fixed blocks. OpenCDC
// validates the geometry, so a misconfigured daemon fails at first write,
// not at first commit.
func (w *Registry) openSession(uuid, relPath string, baseSize int64) (*pipeline.Session, error) {
	if w.d.Chunking != (chunker.Options{}) {
		return w.d.Staging.OpenCDC(w.space, uuid, relPath, w.d.Chunking, baseSize)
	}
	return w.d.Staging.Open(w.space, uuid, relPath, w.d.BlockSize, baseSize)
}

// getOrAdd returns the live entry for path, creating it over sess. New
// entries get a backfill hook so first-touch blocks inherit committed bytes.
func (w *Registry) getOrAdd(p string, sess *pipeline.Session) *Entry {
	w.mu.Lock()
	defer w.mu.Unlock()
	if ent := w.byPath[p]; ent != nil {
		return ent
	}
	ent := &Entry{
		path:       p,
		sess:       sess,
		submitted:  map[int64]uint32{},
		committing: make(chan struct{}, 1),
	}
	if node, err := w.host.Tree().Resolve(p); err == nil && node.File != nil {
		ent.appended = node.File.Version > 0 && node.File.Size > 0
	}
	sess.SetBackfill(func(idx int64, dst []byte) error {
		cr := w.committed(ent)
		if cr == nil {
			return errNoBase
		}
		_, err := cr.ReadAt(dst, idx*sess.BlockSize())
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		return nil
	})
	w.byPath[p] = ent
	return ent
}

// errNoBase means that the stored version of a file cannot be read now.
var errNoBase = errors.New("ospacefs-writes: the stored version cannot be read")

// committed returns the reader of the stored version. If the network was away when
// it was needed first, this tries again.
func (w *Registry) committed(ent *Entry) *cache.CachedReader {
	if ent.cr.Load() == nil {
		if cr := w.readerFor(RelClean(ent.sess.Path())); cr != nil {
			ent.cr.CompareAndSwap(nil, cr)
		}
	}
	return ent.cr.Load()
}

// readerFor fetches the committed-data fallback reader for a writable open.
// Missing manifests (brand-new files) yield nil: their unstaged ranges are
// extension zeros that the session itself serves.
func (w *Registry) readerFor(p string) *cache.CachedReader {
	return w.host.CommittedReader(p)
}

// Path returns the cleaned absolute path for this entry.
func (e *Entry) Path() string { return e.path }

// Session exposes the live pipeline session (transport adapters write through it).
func (e *Entry) Session() *pipeline.Session { return e.sess }

// Size is the logical size including staged overlay.
func (e *Entry) Size() int64 { return e.sess.Size() }

// WriteAt stages bytes and marks the entry dirty.
func (w *Registry) WriteAt(ent *Entry, p []byte, off int64) (int64, error) {
	if w.stopping() {
		return 0, w.refuse(ent) // it must not count as a change, or Stop would never be done
	}
	if ent.onlyAppended() && !w.appends(ent, p, off) {
		ent.setAppended(false)
	}
	n, err := ent.sess.WriteAt(p, off)
	w.mutate(ent)
	// Asked again: either Stop sees the change, or the program gets an error.
	if w.stopping() {
		return 0, w.refuse(ent)
	}
	return n, err
}

func (e *Entry) onlyAppended() bool {
	e.subMu.Lock()
	defer e.subMu.Unlock()
	return e.appended
}

func (e *Entry) setAppended(v bool) {
	e.subMu.Lock()
	defer e.subMu.Unlock()
	e.appended = v
}

// appends reports whether a write leaves all bytes of the file as they are. NFS clients
// write whole pages, so the last bytes of the file often come once more.
func (w *Registry) appends(ent *Entry, p []byte, off int64) bool {
	again := ent.sess.Size() - off
	if again <= 0 {
		return again == 0
	}
	if again > int64(len(p)) {
		return false
	}
	old := make([]byte, again)
	n, err := w.ReadAt(ent, old, off)
	return err == nil && int64(n) == again && bytes.Equal(old, p[:n])
}

// Truncate resizes the session and marks dirty.
func (w *Registry) Truncate(ent *Entry, size int64) error {
	if w.stopping() {
		return w.refuse(ent)
	}
	ent.setAppended(false)
	err := ent.sess.Truncate(size)
	w.mutate(ent)
	if w.stopping() {
		return w.refuse(ent)
	}
	return err
}

// TruncateNow resizes the file at p and uploads that. If the upload fails, the file is
// as before, unless it has other changes that wait for one. This is for callers whose
// program closes nothing afterwards, so that it is the only chance to tell it.
func (w *Registry) TruncateNow(ctx context.Context, p string, size int64) (*Entry, error) {
	ent, err := w.OpenWrite(p, os.O_RDWR)
	if err != nil || ent == nil {
		return nil, err
	}
	clean := ent.dirtySince.Load() == 0
	if err := w.Truncate(ent, size); err != nil {
		return ent, err
	}
	err = w.Flush(ctx, ent)
	if err == nil || !clean {
		return ent, err
	}
	ent.committing <- struct{}{}
	defer func() { <-ent.committing }()
	ent.subMu.Lock()
	defer ent.subMu.Unlock()
	if ent.dirtySince.Load() == 0 { // the sweeper has done it since
		return ent, nil
	}
	if node, nerr := w.host.Tree().Resolve(w.host.Clean(p)); nerr == nil && node.File != nil {
		ent.sess.Reset(node.File.Size)
		ent.sess.MarkStored(ent.sess.Seq())
		ent.dirtySince.Store(0)
	}
	return ent, err
}

// ReadAt overlays staged/uploaded bytes onto committed data.
func (w *Registry) ReadAt(ent *Entry, p []byte, off int64) (int, error) {
	total := 0
	for total < len(p) {
		cur := off + int64(total)
		if cur >= ent.sess.Size() {
			break
		}
		n, err := ent.sess.ReadAt(p[total:], cur)
		total += n
		switch {
		case err == nil:
		case errors.Is(err, pipeline.ErrNotStaged):
			cr := w.committed(ent)
			if cr == nil { // the end of the file would look like the truth
				return total, errNoBase
			}
			m, rerr := cr.ReadAt(p[total:], off+int64(total))
			total += m
			if rerr != nil && !errors.Is(rerr, io.EOF) {
				return total, rerr
			}
		default:
			return total, err
		}
		if n == 0 && total < len(p) {
			break
		}
	}
	if total < len(p) {
		return total, io.EOF
	}
	return total, nil
}

// MetaNoise is true when Create/OpenWrite should sink the path (AppleDouble).
func (w *Registry) MetaNoise(p string) bool { return IsMetaNoise(p) }

// --- create / open-for-write ---

// relPath converts a cleaned absolute billy path to the manifest's relative
// form ("a/b.txt"); proto validation rejects leading slashes.
func RelPath(clean string) string {
	return strings.TrimPrefix(clean, "/")
}

// RelClean is the inverse of RelPath.
func RelClean(rel string) string { return "/" + rel }

// create registers a brand-new empty file. It becomes visible in the tree
// immediately at zero size — go-nfs Lstats the path right after CREATE
// (nfs_oncreate → attrs.Apply) and would return EIO otherwise — then its
// manifest publishes at the first sweep or once data lands.
func (w *Registry) Create(p string) (*Entry, error) {
	if IsMetaNoise(p) {
		return nil, nil // caller sinks meta noise
	}
	clean := w.host.Clean(p)
	if w.stopping() {
		return nil, w.refuse(nil)
	}
	if node, rerr := w.host.Tree().Resolve(clean); rerr == nil && !node.IsDir && node.File != nil {
		w.retireVersion(node.File.UUID)
	}
	uuid := uuid.NewString()
	sess, err := w.openSession(uuid, RelPath(clean), 0)
	if err != nil {
		return nil, err
	}
	row := meta.FileRow{
		FileUUID: uuid, Space: w.space, Path: RelPath(clean),
		Size: 0, Mtime: time.Now().Unix(), MVersion: 0,
	}
	if uerr := w.d.DB.UpsertFile(row); uerr != nil {
		slog.Warn("ospacefs-writes: create meta row", "path", clean, "err", uerr)
	}
	if aerr := w.host.Tree().AddFile(row); aerr != nil {
		slog.Warn("ospacefs-writes: create tree node", "path", clean, "err", aerr)
	}
	ent := w.getOrAdd(clean, sess)
	w.mutate(ent) // an empty file is also one
	if w.stopping() {
		return nil, w.refuse(ent)
	}
	slog.Info("ospacefs-writes: created", "space", w.space, "path", clean)
	return ent, nil
}

// openWrite implements OpenFile with any write-ish flag. go-nfs opens O_RDWR
// for every WRITE RPC; O_TRUNC arrives directly and via SETATTR-size.
func (w *Registry) OpenWrite(p string, flag int) (*Entry, error) {
	if IsMetaNoise(p) {
		return nil, nil
	}
	clean := w.host.Clean(p)
	if w.stopping() {
		return nil, w.refuse(w.EntryFor(clean))
	}
	node, nerr := w.host.Tree().Resolve(clean)
	switch {
	case nerr == nil && !node.IsDir && node.File != nil:
		sess, err := w.openSession(node.File.UUID, RelPath(clean), node.File.Size)
		if err != nil {
			return nil, err
		}
		if flag&os.O_TRUNC != 0 && node.File.Size > 0 {
			// Truncate is destructive: publish the emptied state
			// synchronously so no later open can serve pre-truncate bytes.
			ent0 := w.getOrAdd(clean, sess)
			if terr := w.Truncate(ent0, 0); terr != nil { // tried again if the commit fails
				return nil, terr
			}
			if _, cerr := w.commitEntry(context.Background(), ent0); cerr != nil {
				slog.Warn("ospacefs-writes: truncate commit",
					"path", clean, "err", cerr)
			}
			w.Touch(ent0)
			return ent0, nil
		}
		ent := w.getOrAdd(clean, sess)
		w.Touch(ent)
		return ent, nil
	case os.IsNotExist(nerr):
		if flag&os.O_CREATE != 0 {
			return w.Create(p)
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
func (w *Registry) Rename(oldPath, newPath string) error {
	if IsMetaNoise(oldPath) || IsMetaNoise(newPath) {
		return nil // metadata companions are transient by design
	}
	if w.stopping() {
		return w.refuse(nil)
	}
	oldClean, newClean := w.host.Clean(oldPath), w.host.Clean(newPath)
	if oldClean == "/" || newClean == "/" {
		return syscall.EINVAL
	}
	node, nodeErr := w.host.Tree().Resolve(oldClean)
	ent := w.EntryFor(oldClean)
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
		ent.sess.SetPath(RelPath(newClean))
		slog.Info("ospacefs-writes: renamed (uncommitted)",
			"space", w.space, "from", oldClean, "to", newClean)
		return nil
	}

	row, err := w.d.DB.GetFileByPath(w.space, strings.TrimPrefix(oldClean, "/"))
	if err != nil {
		return fs.ErrNotExist
	}
	newRow := row

	// Without unsaved changes the bucket comes first: if that fails, the program is
	// told and nothing has changed, here or there. Otherwise the new name goes there
	// with the changes.
	stored := false
	if ent != nil {
		ent.committing <- struct{}{}
	}
	if ent == nil || ent.dirtySince.Load() == 0 {
		var version int64
		version, err = w.rewriteManifestPath(row.FileUUID, newClean)
		if version > 0 {
			newRow.MVersion = version
		}
		stored = true
	}
	if ent != nil {
		<-ent.committing
	}
	if err != nil {
		return fmt.Errorf("rename %s: %w", oldClean, err)
	}

	// POSIX replace semantics: drop the target — both a committed
	// tree entry and any uncommitted session living at the new path.
	if ent := w.EntryFor(newClean); ent != nil {
		ent.removed.Store(true) // its in-flight commit must not republish below
		w.mu.Lock()
		delete(w.byPath, newClean)
		w.mu.Unlock()
		_ = ent.sess.Release()
	}
	if tNode, terr := w.host.Tree().Resolve(newClean); terr == nil && !tNode.IsDir {
		if rerr := w.removeFile(newClean, tNode, stored); rerr != nil {
			return rerr
		}
	}
	if ent != nil && !stored {
		// Before the old name goes, or a commit that ends now would bring it back.
		ent.sess.SetPath(RelPath(newClean))
		w.mutate(ent)
	}
	newRow.Path = strings.TrimPrefix(newClean, "/")
	if uerr := w.d.DB.UpsertFile(newRow); uerr != nil {
		return uerr
	}
	if aerr := w.host.Tree().AddFile(newRow); aerr != nil {
		return aerr
	}
	if rerr := w.host.Tree().Remove(oldClean); rerr != nil {
		slog.Warn("ospacefs-writes: tree remove after rename",
			"path", oldClean, "err", rerr)
	}

	// An active write follows the rename.
	w.mu.Lock()
	if ent := w.byPath[oldClean]; ent != nil {
		delete(w.byPath, oldClean)
		ent.path = newClean
		w.byPath[newClean] = ent
		if stored {
			ent.sess.SetPath(RelPath(newClean))
		}
	}
	w.mu.Unlock()

	w.host.InvalidateReaders(oldClean)
	w.host.InvalidateReaders(newClean)

	slog.Info("ospacefs-writes: renamed", "space", w.space,
		"from", oldClean, "to", newClean)
	return nil
}

// rewriteManifestPath bumps the stored manifest version purely to carry the
// new Path field (block content untouched), and returns that version, or 0 for a
// file that was never committed. Bounded retries.
func (w *Registry) rewriteManifestPath(uuidv, newPath string) (int64, error) {
	ctx := context.Background()
	for attempt := 0; attempt < maxRenameRetries; attempt++ {
		rc, err := w.host.Store().Get(ctx, proto.ManifestKey(w.space, uuidv), 0, -1)
		if err != nil {
			if store.IsNotFound(err) {
				return 0, nil // never committed; nothing stored to rewrite
			}
			return 0, err
		}
		man, derr := proto.Decode(rc)
		rc.Close()
		if derr != nil {
			return 0, derr
		}
		man.Path = strings.TrimPrefix(newPath, "/")
		man.Version++
		var buf bytes.Buffer
		if err := man.Encode(&buf); err != nil {
			return 0, err
		}
		if err := w.host.Store().Put(ctx, proto.ManifestKey(w.space, uuidv),
			bytes.NewReader(buf.Bytes()), int64(buf.Len())); err != nil {
			return 0, err
		}
		conf, err := w.host.Store().Get(ctx, proto.ManifestKey(w.space, uuidv), 0, -1)
		if err != nil {
			return 0, err
		}
		got, derr := proto.Decode(conf)
		conf.Close()
		if derr != nil {
			return 0, derr
		}
		if got.Version == man.Version {
			if w.d.Journal != nil {
				_ = w.d.Journal.ManifestCommitted(w.space, uuidv, man.Version)
			}
			return man.Version, nil
		}
	}
	return 0, fmt.Errorf("rename manifest rewrite conflicted %d times", maxRenameRetries)
}

// removeFile unlinks a file: release any active session, delete its manifest,
// meta row, and tree leaf, and queue orphaned block keys for GC.
func (w *Registry) RemoveFile(clean string, node *fscore.Node) error {
	return w.removeFile(clean, node, false)
}

// removeFile does it here even if the bucket fails when another file has replaced it
// there: of two with one name the newer counts.
func (w *Registry) removeFile(clean string, node *fscore.Node, replaced bool) error {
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

	if err := w.host.Store().Delete(context.Background(),
		proto.ManifestKey(w.space, node.File.UUID)); err != nil &&
		!store.IsNotFound(err) {
		if !replaced {
			return err
		}
		slog.Warn("ospacefs-writes: a replaced file stays in the bucket",
			"path", clean, "uuid", node.File.UUID, "err", err)
	}
	if err := w.d.DB.DeleteFile(w.space, strings.TrimPrefix(clean, "/")); err != nil {
		return err
	}
	if err := w.host.Tree().Remove(clean); err != nil {
		slog.Warn("ospacefs-writes: tree remove", "path", clean, "err", err)
	}
	if w.d.GC != nil && len(keys) > 0 {
		w.d.GC.EnqueueUnlink(w.space, keys)
	} else if node.File.Size > 0 && len(keys) == 0 {
		slog.Warn("ospacefs-writes: remove could not load block keys for GC",
			"space", w.space, "path", clean, "uuid", node.File.UUID, "size", node.File.Size)
	}
	w.host.InvalidateReaders(clean)
	slog.Info("ospacefs-writes: removed", "space", w.space, "path", clean)
	return nil
}

// removeUncommitted drops a session file that never reached storage: no
// manifest, meta row, or blocks exist yet.
func (w *Registry) RemoveUncommitted(clean string, ent *Entry) error {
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
	slog.Info("ospacefs-writes: removed (uncommitted)", "space", w.space, "path", clean)
	return nil
}

// retireVersion deletes a superseded manifest object and queues the block
// keys it referenced for GC. Used when Create/Truncate destroy prior content:
// storage must stop serving the old bytes immediately. Callers own meta-row
// updates (Upsert overwrites in place; same-uuid flows keep the row).
func (w *Registry) retireVersion(uuidv string) {
	keys := w.manifestKeys(uuidv)
	if err := w.host.Store().Delete(context.Background(),
		proto.ManifestKey(w.space, uuidv)); err != nil && !store.IsNotFound(err) {
		slog.Warn("ospacefs-writes: retire manifest delete", "uuid", uuidv, "err", err)
	}
	if w.d.GC != nil && len(keys) > 0 {
		w.d.GC.EnqueueUnlink(w.space, keys)
	}
}

func (w *Registry) manifestKeys(uuidv string) []string {
	rc, err := w.host.Store().Get(context.Background(),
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
func (w *Registry) RemoveDir(clean string) error {
	node, err := w.host.Tree().Resolve(clean)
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
	return w.host.Tree().Remove(clean)
}

// mkdirAll materializes directory nodes in memory. v1 limitation: empty dirs
// do not survive remount (the tree builds from file manifests only).
func (w *Registry) MkdirAll(clean string) error {
	if clean == "/" {
		return nil
	}
	return w.host.Tree().AddDir(clean)
}

// --- lifecycle ---

// SetMtime sets the time of the last change here. In the bucket it is changed only with
// the next upload of the file.
func (w *Registry) SetMtime(clean string, t time.Time) error {
	row, err := w.d.DB.GetFileByPath(w.space, RelPath(clean))
	if err != nil {
		return fs.ErrNotExist
	}
	if ent := w.EntryFor(clean); ent != nil {
		ent.sess.SetMtime(t)
	}
	row.Mtime = t.Unix()
	if err := w.d.DB.UpsertFile(row); err != nil {
		return err
	}
	return w.host.Tree().AddFile(row)
}

// touch records activity only (opens must not look dirty to the sweeper).
func (w *Registry) Touch(ent *Entry) {
	ent.lastWrite.Store(time.Now().UnixNano())
}

// mutate records activity AND opens the dirty window for commit policy.
func (w *Registry) mutate(ent *Entry) {
	now := time.Now().UnixNano()
	ent.lastWrite.Store(now)
	ent.subMu.Lock()
	defer ent.subMu.Unlock()
	if ent.dirtySince.Load() == 0 {
		ent.dirtySince.Store(now)
	}
}

func (w *Registry) EntryFor(p string) *Entry {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.byPath[p]
}

// flushNow drains journal + uploads and commits immediately (Sync/fsync-class).
func (w *Registry) Flush(ctx context.Context, ent *Entry) error {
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
func (w *Registry) commitEntry(ctx context.Context, ent *Entry) (*pipeline.CommitResult, error) {
	res, err := w.commit(ctx, ent)
	if ctx.Err() == nil && !errors.Is(err, ErrRemoved) {
		w.d.Flusher.Report(err)
	}
	return res, err
}

func (w *Registry) commit(ctx context.Context, ent *Entry) (*pipeline.CommitResult, error) {
	select {
	case ent.committing <- struct{}{}:
		defer func() { <-ent.committing }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	started := time.Now().UnixNano()
	ent.subMu.Lock()
	appended := ent.appended
	ent.appended = true // until a write that comes from now on says otherwise
	ent.subMu.Unlock()
	published := false
	defer func() {
		if !published && !appended {
			ent.setAppended(false)
		}
	}()
	seq := ent.sess.Seq()
	if ent.removed.Load() {
		// The entry was unlinked before this commit started (possibly via a
		// stale snapshot pointer); committing would resurrect the file.
		return nil, ErrRemoved
	}
	if ent.broken.Load() && w.half(ent) {
		return nil, w.refuse(ent)
	}
	var res *pipeline.CommitResult
	var err error
	if ent.sess.IsCDC() {
		res, err = w.d.Committer.CommitCDC(ctx, ent.sess)
	} else {
		res, err = w.d.Committer.Commit(ctx, ent.sess)
	}
	if err != nil {
		return nil, err
	}
	if ent.removed.Load() {
		// The unlink landed while Commit ran. Its manifest publish may have
		// raced past the removal's own delete, so undo the publication here —
		// checking only before Commit is not enough because the freeze happens
		// inside Commit and the flag can flip at any later point.
		w.rollbackPublished(res.Manifest)
		return nil, ErrRemoved
	}
	man := res.Manifest
	row := meta.FileRow{
		FileUUID: man.FileUUID,
		Space:    man.Space,
		Path:     ent.sess.Path(), // it may have been renamed since
		Size:     man.Size,
		Mtime:    man.MtimeUnix,
		MVersion: man.Version,
	}
	if uerr := w.d.DB.UpsertFile(row); uerr != nil {
		slog.Warn("ospacefs-writes: meta update after commit",
			"path", ent.path, "err", uerr)
	}
	if aerr := w.host.Tree().AddFile(row); aerr != nil {
		slog.Warn("ospacefs-writes: tree refresh after commit",
			"path", ent.path, "err", aerr)
	}
	if w.d.Journal != nil {
		_ = w.d.Journal.ManifestCommitted(man.Space, man.FileUUID, man.Version)
	}
	// Cached readers hold the old version; force re-open on next read.
	w.host.InvalidateReaders(ent.path)
	ent.cr.Store(w.readerFor(ent.path))
	ent.subMu.Lock()
	if ent.sess.Seq() == seq { // what came in the meantime needs another commit
		ent.dirtySince.Store(0)
		ent.sess.MarkStored(seq)
	} else {
		ent.dirtySince.Store(started)
	}
	ent.appended = ent.appended && man.Size > 0
	published = true
	ent.submitted = make(map[int64]uint32)
	ent.subMu.Unlock()
	return res, nil
}

// rollbackPublished undoes a commit that raced an unlink: the just-published
// manifest object is deleted and its blocks queued for GC. Best-effort — the
// mount-time orphan sweep reaps anything left behind. Local meta/tree/journal
// stay untouched so the removed file cannot come back.
func (w *Registry) rollbackPublished(man *proto.Manifest) {
	if err := w.host.Store().Delete(context.Background(),
		proto.ManifestKey(man.Space, man.FileUUID)); err != nil &&
		!store.IsNotFound(err) {
		slog.Warn("ospacefs-writes: rollback of manifest published for removed file",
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

// Space returns the space name this registry serves.
func (w *Registry) Space() string { return w.space }

// DB returns the metadata DB from Deps (chtimes / transport helpers).
func (w *Registry) DB() *meta.DB { return w.d.DB }
