package writes

// Shared write registry (ADR-017). Transports wrap Entry with their handle model.
//
// Changes belong to a file, not to a path: entries and readers are found by the file's id,
// and only the tree says which file has a path. So bytes of one file cannot get into
// another one, whatever is renamed meanwhile.
//
// Whatever replaces, renames or removes a file goes in this order, so that a failure or
// the end of the daemon at any point loses nothing:
//
//  1. Take Entry.committing, see hold. Then no upload of the file runs, and none can
//     bring back later what is removed now. Who removes the file breaks an upload off.
//  2. Change the bucket: upload the new first, then delete the old.
//  3. Only if that has worked, change what the drive shows: tree, rows and sessions. A
//     file whose removal has failed is still there, with the changes that wait for upload.
//
// The exception is emptying a file for new content, as with O_TRUNC. Programs do that when
// they do not need the old content.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path"
	"slices"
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
	maxRetryWait      = 15 * time.Second // less than unmount waits for progress
	replacedEvery     = time.Minute
	maxRenameRetries  = 3
)

// ErrRemoved means that the file was removed, so there is nothing to commit. It is not a
// failure.
var ErrRemoved = errors.New("ospacefs-writes: the file was removed")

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

	// placing is held while a file gets, changes or loses its place in the tree, together
	// with its row and its entry. Never during a request to the bucket.
	placing sync.Mutex

	mu      sync.Mutex
	entries map[string]*Entry // by the id of the file
	// replaced has the ids of files whose place another one has taken, by path, as long as
	// the bucket still has them. At a mount the newer one counts, but if that is removed,
	// they would come back.
	replaced      map[string][]string
	replacedTried time.Time // by the sweeper

	pendingMu sync.Mutex
	files     int   // what Pending has returned last
	bytes     int64 // the same

	renaming sync.Mutex // held by Rename, which holds two entries

	stop chan struct{} // closed when Stop begins
	done chan struct{}

	// InUse reports whether a program has the file open for writing. It is nil if the
	// transport cannot tell. Set it before the first write.
	InUse func(*Entry) bool
}

type Entry struct {
	sess *pipeline.Session
	cr   atomic.Pointer[cache.CachedReader] // committed-data fallback; nil for new files

	version atomic.Int64 // the stored one, 0 if there is none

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

	failures int       // of the sweeper with this file, one after the other
	retryAt  time.Time // when it tries again. Only the sweeper uses these two

	// removals counts who waits to remove the file, and breakOff ends the upload of its
	// blocks that runs. Both are guarded by subMu.
	removals int
	breakOff context.CancelFunc

	// removed is set when the file is gone from the bucket, by who holds committing. No
	// commit may begin after that, or it would bring the file back.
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
		space:    space,
		host:     host,
		d:        d,
		entries:  map[string]*Entry{},
		replaced: map[string][]string{},
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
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
	if now.Sub(w.replacedTried) >= replacedEvery {
		w.replacedTried = now
		w.mu.Lock()
		paths := slices.Collect(maps.Keys(w.replaced))
		w.mu.Unlock()
		for _, p := range paths {
			_ = w.deleteReplaced(p) // removing or renaming the file does it, too
		}
	}
	for _, ent := range w.snapshotEntries() {
		if w.stopping() {
			return // the rest is up to Stop
		}
		if ent.removed.Load() {
			continue // unlinked: committing would resurrect the file
		}
		w.submitComplete(ent)

		since := ent.dirtySince.Load()
		if since == 0 || now.Before(ent.retryAt) {
			continue
		}
		idle := now.UnixNano() - ent.lastWrite.Load()
		if idle >= int64(w.d.CommitIdle) || now.UnixNano()-since >= int64(w.d.AppendAge) && ent.onlyAppended() {
			_, err := w.commitEntry(ctx, ent)
			if err == nil || errors.Is(err, ErrRemoved) {
				ent.failures = 0
				continue
			}
			// Each try costs requests, so wait longer each time.
			wait := min(w.d.SweepEvery<<min(ent.failures, 10), maxRetryWait)
			ent.failures++
			ent.retryAt = time.Now().Add(wait)
			slog.Warn("ospacefs-writes: idle commit failed; will retry",
				"path", ent.Path(), "in", wait, "err", err)
		}
	}
}

func (w *Registry) snapshotEntries() []*Entry {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]*Entry, 0, len(w.entries))
	for _, e := range w.entries {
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
				"path", ent.Path(), "idx", idx, "err", err)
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

// entry returns the entry of a file, and makes one if there is none. placing must be held,
// and the node must be in the tree: a file that is gone must not get one.
func (w *Registry) entry(node *fscore.Node) (*Entry, error) {
	if ent := w.EntryOf(node.File.UUID); ent != nil {
		return ent, nil
	}
	sess, err := w.openSession(node.File.UUID, RelPath(node.AbsPath()), node.File.Size)
	if err != nil {
		return nil, err
	}
	ent := &Entry{
		sess:       sess,
		submitted:  map[int64]uint32{},
		committing: make(chan struct{}, 1),
		appended:   node.File.Version > 0 && node.File.Size > 0,
	}
	ent.version.Store(node.File.Version)
	// First-touch blocks inherit committed bytes.
	sess.SetBackfill(func(idx int64, dst []byte) error {
		return w.readStored(ent, dst, idx*sess.BlockSize())
	})
	w.mu.Lock()
	defer w.mu.Unlock()
	w.entries[node.File.UUID] = ent
	return ent, nil
}

// open returns the entry of the file at a path.
func (w *Registry) open(clean string) (*Entry, error) {
	w.placing.Lock()
	defer w.placing.Unlock()
	node, err := w.host.Tree().Resolve(clean)
	switch {
	case err != nil:
		return nil, fs.ErrNotExist
	case node.IsDir:
		return nil, syscall.EISDIR
	case node.File == nil:
		return nil, fs.ErrNotExist
	}
	return w.entry(node)
}

// errNoBase means that the stored version of a file cannot be read now.
var errNoBase = errors.New("ospacefs-writes: the stored version cannot be read")

// committed returns the reader of the stored version, or nil if there is none. If the
// network was away when it was needed first, this tries again.
func (w *Registry) committed(ent *Entry) *cache.CachedReader {
	if ent.cr.Load() == nil {
		if cr := w.reader(ent); cr != nil {
			ent.cr.CompareAndSwap(nil, cr)
		}
	}
	return ent.cr.Load()
}

func (w *Registry) reader(ent *Entry) *cache.CachedReader {
	return w.host.CommittedReader(&fscore.FileEntry{
		UUID: ent.sess.UUID(), Space: w.space, Version: ent.version.Load(),
	})
}

// Path returns the cleaned absolute path for this entry.
func (e *Entry) Path() string { return RelClean(e.sess.Path()) }

// Session exposes the live pipeline session (transport adapters write through it).
func (e *Entry) Session() *pipeline.Session { return e.sess }

// Size is the logical size including staged overlay.
func (e *Entry) Size() int64 { return e.sess.Size() }

// WriteAt stages bytes and marks the entry dirty.
func (w *Registry) WriteAt(ent *Entry, p []byte, off int64) (int64, error) {
	if w.stopping() {
		return 0, w.refuse(ent) // it must not count as a change, or Stop would never be done
	}
	appends := ent.onlyAppended() && w.appends(ent, p, off)
	if !appends {
		ent.setAppended(false)
	}
	n, err := ent.sess.WriteAt(p, off)
	if !appends {
		ent.setAppended(false) // a commit in between has set it again
	}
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
	ent.setAppended(false) // as in WriteAt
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
	clean, seq := ent.dirtySince.Load() == 0, ent.sess.Seq()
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
	// Another program may have written since. Its close or fsync answers for that.
	if node, nerr := w.host.Tree().Resolve(ent.Path()); nerr == nil && node.File != nil && ent.sess.Reset(node.File.Size, seq+1) {
		ent.sess.MarkStored(ent.sess.Seq())
		ent.dirtySince.Store(0)
	}
	return ent, err
}

// ReadAt overlays staged/uploaded bytes onto committed data. It reads less than asked for
// only at the end of the file: the kernel takes a short read for the end, and the next
// append would go there.
func (w *Registry) ReadAt(ent *Entry, p []byte, off int64) (int, error) {
	total, bs := 0, ent.sess.BlockSize()
	for total < len(p) {
		cur := off + int64(total)
		n, err := ent.sess.ReadAt(p[total:], cur)
		total += n
		if !errors.Is(err, pipeline.ErrNotStaged) {
			return total, err
		}
		// Only up to the end of the block, since the next one may have changes.
		cur += int64(n)
		span := min(int64(len(p)-total), bs-cur%bs, ent.sess.Size()-cur)
		if span <= 0 {
			continue // the file has become shorter just now
		}
		if err := w.readStored(ent, p[total:total+int(span)], cur); err != nil {
			return total, err
		}
		total += int(span)
	}
	return total, nil
}

// readStored fills p from the stored version, and with zeros behind its end.
func (w *Registry) readStored(ent *Entry, p []byte, off int64) error {
	cr := w.committed(ent)
	if cr == nil {
		return errNoBase
	}
	n, err := cr.ReadAt(p, off)
	switch {
	case errors.Is(err, io.EOF):
		clear(p[n:])
		return nil
	case err == nil && n < len(p):
		return io.ErrUnexpectedEOF
	}
	return err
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
	ent, err := w.create(clean)
	if errors.Is(err, fs.ErrExist) {
		return w.OpenWrite(p, os.O_RDWR|os.O_TRUNC)
	}
	if err != nil {
		return nil, err
	}
	w.mutate(ent) // an empty file is also one
	if w.stopping() {
		return nil, w.refuse(ent)
	}
	slog.Info("ospacefs-writes: created", "space", w.space, "path", clean)
	return ent, nil
}

func (w *Registry) create(clean string) (*Entry, error) {
	w.placing.Lock()
	defer w.placing.Unlock()
	if node, err := w.host.Tree().Resolve(clean); err == nil && !node.IsDir {
		return nil, fs.ErrExist
	}
	row := meta.FileRow{
		FileUUID: uuid.NewString(), Space: w.space, Path: RelPath(clean),
		Size: 0, Mtime: time.Now().Unix(), MVersion: 0,
	}
	if uerr := w.d.DB.UpsertFile(row); uerr != nil {
		slog.Warn("ospacefs-writes: create meta row", "path", clean, "err", uerr)
	}
	err := w.host.Tree().AddFile(row)
	if err != nil {
		_ = w.d.DB.DeleteFile(w.space, row.Path)
		return nil, err
	}
	node, err := w.host.Tree().Resolve(clean)
	if err != nil {
		return nil, err
	}
	return w.entry(node)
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
	ent, err := w.open(clean)
	if errors.Is(err, fs.ErrNotExist) && flag&os.O_CREATE != 0 {
		return w.Create(p)
	}
	if err != nil {
		return nil, err
	}
	if flag&os.O_TRUNC != 0 && ent.Size() > 0 {
		// Truncate is destructive: publish the emptied state
		// synchronously so no later open can serve pre-truncate bytes.
		if terr := w.Truncate(ent, 0); terr != nil { // tried again if the commit fails
			return nil, terr
		}
		if _, cerr := w.commitEntry(context.Background(), ent); cerr != nil {
			slog.Warn("ospacefs-writes: truncate commit",
				"path", clean, "err", cerr)
		}
	}
	w.Touch(ent)
	return ent, nil
}

// OpenNode returns the entry for changes of a file that a program has open, wherever the
// file is now.
func (w *Registry) OpenNode(n *fscore.Node) (*Entry, error) {
	if w.stopping() {
		return nil, w.refuse(w.EntryOf(n.File.UUID))
	}
	w.placing.Lock()
	defer w.placing.Unlock()
	now, err := w.host.Tree().Get(n.Inode)
	if err != nil {
		return nil, fs.ErrNotExist
	}
	ent, err := w.entry(now)
	if err == nil {
		w.Touch(ent)
	}
	return ent, err
}

// --- rename / remove / mkdir ---

// hold returns the entry and the node of the file at a path, and keeps commits of it away
// until release is called. With remove, an upload that runs is broken off. Who has begun it
// does so again if the file is not removed after all.
func (w *Registry) hold(clean string, remove bool) (ent *Entry, node *fscore.Node, release func(), err error) {
	for {
		if ent, err = w.open(clean); err != nil {
			return nil, nil, nil, err
		}
		if remove {
			ent.wantRemoval(1)
		}
		ent.committing <- struct{}{}
		release = func() {
			if remove {
				ent.wantRemoval(-1)
			}
			<-ent.committing
		}
		if node, err = w.host.Tree().Resolve(clean); err == nil && !node.IsDir && node.File.UUID == ent.sess.UUID() {
			return ent, node, release, nil
		}
		release() // removed or renamed meanwhile
	}
}

func (e *Entry) wantRemoval(n int) {
	e.subMu.Lock()
	defer e.subMu.Unlock()
	e.removals += n
	if n > 0 && e.breakOff != nil {
		e.breakOff()
	}
}

// errBrokenOff means that an upload has made way for the removal of the file.
var errBrokenOff = errors.New("ospacefs-writes: the file is being removed")

// Rename gives a file another name, and replaces a file that has it already. If the
// bucket has one of the two files, this is done there first, together with the changes
// that wait for upload. If that fails, nothing has changed, here or there. A file that is
// only here gets its new name with the first upload.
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
	w.renaming.Lock()
	defer w.renaming.Unlock()
	if node, err := w.host.Tree().Resolve(oldClean); err != nil {
		return fs.ErrNotExist
	} else if node.IsDir {
		return syscall.EPERM // v1: dirs are implicit; renaming them is meaningless
	}
	target, terr := w.host.Tree().Resolve(newClean)
	if terr == nil && target.IsDir {
		return syscall.EISDIR
	}
	if oldClean == newClean {
		return nil
	}
	if err := w.deleteReplaced(oldClean); err != nil {
		return fmt.Errorf("rename %s: %w", oldClean, err)
	}
	for {
		if err := w.rename(oldClean, newClean); !errors.Is(err, errBrokenOff) {
			return err
		}
	}
}

func (w *Registry) rename(oldClean, newClean string) error {
	ent, node, release, err := w.hold(oldClean, false)
	if err != nil {
		return err
	}
	defer release()

	_, terr := w.host.Tree().Resolve(newClean)
	move := func(version int64) error { return w.renamed(ent, node, newClean, version) }
	switch dirty := ent.dirtySince.Load() != 0; {
	case !dirty:
		version, err := w.rewriteManifestPath(node.File.UUID, newClean)
		if err != nil {
			return fmt.Errorf("rename %s: %w", oldClean, err)
		}
		ent.sess.SetPath(RelPath(newClean))
		if err := move(max(version, node.File.Version)); err != nil {
			ent.sess.SetPath(RelPath(oldClean))
			w.mutate(ent) // the bucket gets the old name again
			return err
		}
	case node.File.Version == 0 && terr != nil:
		ent.sess.SetPath(RelPath(newClean))
		w.mutate(ent)
		if err := move(0); err != nil {
			ent.sess.SetPath(RelPath(oldClean))
			return err
		}
	default:
		ent.sess.SetPath(RelPath(newClean))
		_, err := w.commitHeld(context.Background(), ent, func() error { return move(node.File.Version) })
		if !errors.Is(err, errBrokenOff) {
			w.d.Flusher.Report(err)
		}
		if err != nil {
			ent.sess.SetPath(RelPath(oldClean))
			return fmt.Errorf("rename %s: %w", oldClean, err)
		}
	}
	slog.Info("ospacefs-writes: renamed", "space", w.space,
		"from", oldClean, "to", newClean)
	return nil
}

// renamed does here what the bucket has already. ent is held and has the new path.
func (w *Registry) renamed(ent *Entry, node *fscore.Node, newClean string, version int64) error {
	for {
		if err := w.removeFile(newClean, true); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		w.placing.Lock()
		if _, err := w.host.Tree().Resolve(newClean); err != nil {
			break
		}
		w.placing.Unlock() // there is a new one already
	}
	defer w.placing.Unlock()
	row := meta.FileRow{
		FileUUID: node.File.UUID, Space: w.space, Path: RelPath(newClean),
		Size: node.File.Size, Mtime: node.File.Mtime.Unix(), MVersion: version,
	}
	if err := w.d.DB.UpsertFile(row); err != nil {
		return err
	}
	if err := w.host.Tree().Move(node.AbsPath(), row); err != nil {
		return err
	}
	ent.version.Store(version)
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

// RemoveFile deletes a file: the manifest first, then the meta row, the tree leaf and the
// session, and it queues the blocks for GC.
func (w *Registry) RemoveFile(clean string) error {
	if err := w.deleteReplaced(clean); err != nil {
		return err
	}
	return w.removeFile(clean, false)
}

// removeFile removes it here even if the bucket fails when another file has replaced it
// there: of two with one name the newer counts.
func (w *Registry) removeFile(clean string, replaced bool) error {
	ent, node, release, err := w.hold(clean, true)
	if err != nil {
		return err
	}
	defer release()
	keys := w.manifestKeys(node.File.UUID) // best-effort, before deletion
	err = w.deleteManifest(node.File.UUID)
	if err != nil && !replaced {
		return err
	}
	if err != nil {
		slog.Warn("ospacefs-writes: a replaced file is still in the bucket; trying again",
			"path", clean, "uuid", node.File.UUID, "err", err)
		w.mu.Lock()
		w.replaced[clean] = append(w.replaced[clean], node.File.UUID)
		w.mu.Unlock()
	}

	w.placing.Lock()
	ent.removed.Store(true)
	if derr := w.d.DB.DeleteFile(w.space, RelPath(clean)); derr != nil {
		slog.Warn("ospacefs-writes: remove meta row", "path", clean, "err", derr)
	}
	if terr := w.host.Tree().Remove(clean); terr != nil {
		slog.Warn("ospacefs-writes: tree remove", "path", clean, "err", terr)
	}
	w.mu.Lock()
	delete(w.entries, node.File.UUID)
	w.mu.Unlock()
	w.placing.Unlock()
	_ = ent.sess.Release()
	switch {
	case err != nil: // its blocks are still needed
	case w.d.GC != nil && len(keys) > 0:
		w.d.GC.EnqueueUnlink(w.space, keys)
	case node.File.Size > 0 && len(keys) == 0:
		slog.Warn("ospacefs-writes: remove could not load block keys for GC",
			"space", w.space, "path", clean, "uuid", node.File.UUID, "size", node.File.Size)
	}
	w.host.InvalidateReaders(node.File.UUID)
	slog.Info("ospacefs-writes: removed", "space", w.space, "path", clean)
	return nil
}

func (w *Registry) deleteManifest(uuid string) error {
	err := w.host.Store().Delete(context.Background(), proto.ManifestKey(w.space, uuid))
	if store.IsNotFound(err) {
		return nil
	}
	return err
}

// deleteReplaced deletes what the bucket still has under a path besides the file there.
func (w *Registry) deleteReplaced(clean string) error {
	w.mu.Lock()
	uuids := w.replaced[clean]
	w.mu.Unlock()
	for _, uuid := range uuids {
		if err := w.deleteManifest(uuid); err != nil {
			return err
		}
		w.mu.Lock()
		left := slices.DeleteFunc(slices.Clone(w.replaced[clean]), func(u string) bool { return u == uuid })
		if w.replaced[clean] = left; len(left) == 0 {
			delete(w.replaced, clean)
		}
		w.mu.Unlock()
	}
	return nil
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
	uuid, err := w.setMtime(clean, t)
	if err != nil {
		return err
	}
	if ent := w.EntryOf(uuid); ent != nil {
		ent.sess.SetMtime(t) // may wait for a write that reads from the bucket
	}
	return nil
}

func (w *Registry) setMtime(clean string, t time.Time) (uuid string, err error) {
	w.placing.Lock()
	defer w.placing.Unlock()
	node, err := w.host.Tree().Resolve(clean)
	if err != nil || node.IsDir {
		return "", fs.ErrNotExist
	}
	row, err := w.d.DB.GetFileByPath(w.space, RelPath(clean))
	if err != nil || row.FileUUID != node.File.UUID {
		return "", fs.ErrNotExist
	}
	row.Mtime = t.Unix()
	if err := w.d.DB.UpsertFile(row); err != nil {
		return "", err
	}
	return row.FileUUID, w.host.Tree().AddFile(row)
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

// EntryFor returns the entry of the file at a path, or nil if it has none.
func (w *Registry) EntryFor(p string) *Entry {
	node, err := w.host.Tree().Resolve(p)
	if err != nil || node.File == nil {
		return nil
	}
	return w.EntryOf(node.File.UUID)
}

// EntryOf returns the entry of a file, or nil if it has none.
func (w *Registry) EntryOf(uuid string) *Entry {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.entries[uuid]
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
	for {
		select {
		case ent.committing <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		res, err := w.commitHeld(ctx, ent, nil)
		<-ent.committing
		if !errors.Is(err, errBrokenOff) {
			return res, err
		}
	}
}

// commitHeld is commit for who holds committing. stored is called when the bucket has the
// new version, before anything here is changed. If it fails, this fails.
func (w *Registry) commitHeld(ctx context.Context, ent *Entry, stored func() error) (*pipeline.CommitResult, error) {
	started := time.Now().UnixNano()
	blocks, cancel := context.WithCancel(ctx)
	defer cancel()
	ent.subMu.Lock()
	if ent.removals > 0 && !ent.removed.Load() {
		ent.subMu.Unlock()
		return nil, errBrokenOff
	}
	ent.breakOff = cancel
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
		return nil, ErrRemoved
	}
	if ent.broken.Load() && w.half(ent) {
		return nil, w.refuse(ent)
	}
	var res *pipeline.CommitResult
	var err error
	if ent.sess.IsCDC() {
		res, err = w.d.Committer.CommitCDCWhile(ctx, blocks, ent.sess)
	} else {
		res, err = w.d.Committer.CommitWhile(ctx, blocks, ent.sess)
	}
	if err != nil && blocks.Err() != nil && ctx.Err() == nil {
		return nil, errBrokenOff
	}
	if err != nil {
		return nil, err
	}
	if stored != nil {
		if err := stored(); err != nil {
			return nil, err
		}
	}
	man := res.Manifest
	row := meta.FileRow{
		FileUUID: man.FileUUID,
		Space:    man.Space,
		Path:     ent.sess.Path(),
		Size:     man.Size,
		Mtime:    man.MtimeUnix,
		MVersion: man.Version,
	}
	w.placing.Lock()
	if uerr := w.d.DB.UpsertFile(row); uerr != nil {
		slog.Warn("ospacefs-writes: meta update after commit",
			"path", ent.Path(), "err", uerr)
	}
	if aerr := w.host.Tree().AddFile(row); aerr != nil {
		slog.Warn("ospacefs-writes: tree refresh after commit",
			"path", ent.Path(), "err", aerr)
	}
	w.placing.Unlock()
	if w.d.Journal != nil {
		_ = w.d.Journal.ManifestCommitted(man.Space, man.FileUUID, man.Version)
	}
	// Cached readers hold the old version; force re-open on next read.
	ent.version.Store(man.Version)
	w.host.InvalidateReaders(man.FileUUID)
	ent.cr.Store(w.reader(ent))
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

// Space returns the space name this registry serves.
func (w *Registry) Space() string { return w.space }

// DB returns the metadata DB from Deps (chtimes / transport helpers).
func (w *Registry) DB() *meta.DB { return w.d.DB }
