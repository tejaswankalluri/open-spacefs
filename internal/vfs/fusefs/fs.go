package fusefs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"math"
	"math/rand/v2"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jacobsa/fuse"
	"github.com/jacobsa/fuse/fuseops"

	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

const (
	// DefaultTTL is less than what the Drive takes for being used.
	DefaultTTL = 45 * time.Second
	// opTimeout bounds what is not bounded by the Drive, such as loading a folder.
	opTimeout = 2 * time.Minute
	// interruptGrace is how long a request may go on after an interrupt.
	interruptGrace = time.Second
)

// Options are the settings of an FS. The zero value is a good default.
type Options struct {
	// FSName is what mount shows as the device. "ospacefs".
	FSName string
	// TTL is how long the kernel may keep names and attributes. Negative means not at
	// all. DefaultTTL.
	TTL    time.Duration
	Logger *slog.Logger
	// Tune can change what is given to the kernel, for measurements.
	Tune func(*fuse.MountConfig)

	// late is called between an answer and sending it, for tests.
	late func(op any)
}

// FS serves one Drive. Make it first, as the Drive needs FS.Changed for its
// Config.OnChange, then call Mount.
type FS struct {
	o        Options
	d        *drive.Drive
	uid, gid uint32
	inval    *notifier
	reqs     sync.WaitGroup
	probe    atomic.Pointer[string] // name of a file in the top folder, for refusePoll

	mu      sync.Mutex
	next    fuseops.HandleID
	handles map[fuseops.HandleID]any // *drive.Handle or *dirHandle
	// writers has the ID of the file for each handle that can write, for WriteBack.
	writers map[fuseops.HandleID]fuseops.InodeID
	// lost is for Lost.
	lost map[uint64]error
	// sent has the names for which a CreateFileOp was sent back, and when.
	sent map[sentName]time.Time
	// cached is the Drive.Seq that the kernel's copy of the content of a file has.
	cached map[uint64]uint64
}

// New returns an FS that is not mounted yet.
func New(o Options) *FS {
	if o.FSName == "" {
		o.FSName = "ospacefs"
	}
	if o.TTL == 0 {
		o.TTL = DefaultTTL
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	fs := &FS{
		o: o, uid: uint32(os.Getuid()), gid: uint32(os.Getgid()),
		handles: map[fuseops.HandleID]any{}, writers: map[fuseops.HandleID]fuseops.InodeID{}, lost: map[uint64]error{}, cached: map[uint64]uint64{}, sent: map[sentName]time.Time{},
	}
	fs.inval = newNotifier(fs)
	return fs
}

// Changed is for drive.Config.OnChange. It never waits.
func (fs *FS) Changed(c []drive.Change) { fs.inval.add(c) }

// Mounted is a mount point that is being served.
type Mounted struct{ m *fuse.MountedFileSystem }

// Mount serves d at the folder dir. An FS can be mounted once.
func (fs *FS) Mount(dir string, d *drive.Drive) (*Mounted, error) {
	fs.d = d
	c := &fuse.MountConfig{
		FSName: fs.o.FSName, Subtype: "ospacefs", VolumeName: fs.o.FSName,
		// With write back caching a program would not learn that the write log is full,
		// and the kernel would not take new sizes and times from us.
		DisableWritebackCaching: true,
		EnableSymlinkCaching:    true,
		EnableParallelDirOps:    true,
		EnableAsyncReads:        true,
		EnableReaddirplus:       true,
		EnableAutoReaddirplus:   true,
		ErrorLogger:             log.New(logWriter{fs.o.Logger}, "", 0),
	}
	if !checksLateListings() {
		c.EnableReaddirplus, c.EnableAutoReaddirplus = false, false
	}
	if fs.o.Tune != nil {
		fs.o.Tune(c)
	}
	probe := fmt.Sprintf(".ospacefs-probe-%016x", rand.Uint64())
	fs.probe.Store(&probe)
	m, err := fuse.Mount(dir, fuse.NewServerWithNotifier(fs.inval.kernel, fs), c)
	if err != nil {
		return nil, err
	}
	refuseXattr(dir)
	if err := refusePoll(dir, probe); err != nil {
		fs.o.Logger.Warn("fuse: this process must not open files of the mount itself", "err", err)
	}
	fs.probe.Store(nil)
	return &Mounted{m}, nil
}

// Wait waits until the file system is unmounted, by whomever.
func (m *Mounted) Wait(ctx context.Context) error { return m.m.Join(ctx) }

// Unmount ends the mount. It fails with an error while files are open there.
func (m *Mounted) Unmount() error { return fuse.Unmount(m.m.Dir()) }

type logWriter struct{ l *slog.Logger }

func (w logWriter) Write(p []byte) (int, error) {
	w.l.Debug("fuse", "msg", string(p))
	return len(p), nil
}

// ServeOps implements fuse.Server.
func (fs *FS) ServeOps(c *fuse.Connection) {
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		fs.inval.run(stop)
	}()
	for fails := 0; ; {
		ctx, op, err := c.ReadOp()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			// A request the library cannot parse gets no answer. The next one is fine,
			// unless the device itself is broken.
			fs.o.Logger.Error("fuse: read request", "err", err)
			var broken *os.PathError
			if errors.As(err, &broken) {
				if fails++; fails > 100 {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			continue
		}
		fails = 0
		switch op := op.(type) {
		case *fuseops.ForgetInodeOp:
			fs.forget(uint64(op.Inode), op.N)
			fs.reply(c, ctx, nil)
		case *fuseops.BatchForgetOp:
			for _, e := range op.Entries {
				fs.forget(uint64(e.Inode), e.N)
			}
			fs.reply(c, ctx, nil)
		default:
			fs.reqs.Go(func() { fs.reply(c, ctx, fs.serve(ctx, op)) })
		}
	}
	fs.reqs.Wait()
	close(stop)
	<-done
	// The kernel sends no release for what was open when it was cut off.
	fs.mu.Lock()
	left := fs.handles
	fs.handles = map[fuseops.HandleID]any{}
	fs.mu.Unlock()
	for _, h := range left {
		fs.closeHandle(h)
	}
}

func (fs *FS) reply(c *fuse.Connection, ctx context.Context, err error) {
	if err := c.Reply(ctx, err); err != nil {
		fs.o.Logger.Debug("fuse: reply", "err", err)
	}
}

// probeID is the ID of the file for refusePoll.
const probeID = math.MaxUint64 - 1

func (fs *FS) probeAttr() fuseops.InodeAttributes {
	return fuseops.InodeAttributes{Nlink: 1, Mode: 0o400, Uid: fs.uid, Gid: fs.gid}
}

func (fs *FS) forget(id, n uint64) {
	if id == probeID {
		return
	}
	fs.mu.Lock()
	delete(fs.cached, id) // the kernel has nothing any more; if not, it costs a read
	fs.mu.Unlock()
	fs.d.Forget(id, n)
}

// serve answers one request. The result is nil or exactly a syscall.Errno.
func (fs *FS) serve(octx context.Context, op any) (err error) {
	ctx, cancel := patient(octx)
	defer cancel()
	defer func() {
		if r := recover(); r != nil { // one request is lost, not all open files
			fs.o.Logger.Error("fuse: panic", "op", opName(op), "panic", r)
			err = syscall.EIO
		}
	}()
	err = fs.handle(ctx, op)
	if fs.o.late != nil {
		fs.o.late(op)
	}
	if err == nil {
		return nil
	}
	no := errno(octx, err)
	if _, ok := err.(syscall.Errno); !ok && no == syscall.EIO {
		fs.o.Logger.Warn("fuse: request failed", "op", opName(op), "err", err)
	}
	return no
}

// errno returns what a program sees. ctx is that of the request.
func errno(ctx context.Context, err error) syscall.Errno {
	no, ok := err.(syscall.Errno)
	if !ok {
		no = drive.Errno(err)
	}
	if no == syscall.EINTR && ctx.Err() == nil { // nobody has interrupted it
		no = syscall.EIO
	}
	return no
}

// patient returns a context that ends some time after an interrupt.
func patient(ctx context.Context) (context.Context, context.CancelFunc) {
	out, cancel := context.WithTimeout(context.WithoutCancel(ctx), opTimeout)
	stop := context.AfterFunc(ctx, func() {
		t := time.AfterFunc(interruptGrace, cancel)
		context.AfterFunc(out, func() { t.Stop() })
	})
	return out, func() { stop(); cancel() }
}

func (fs *FS) handle(ctx context.Context, op any) error {
	d := fs.d
	switch op := op.(type) {
	case *fuseops.StatFSOp:
		// Object storage has no size. Half of a TiB is always free.
		op.BlockSize, op.IoSize = 4096, 1<<20
		op.Blocks = 1 << 28
		op.BlocksFree, op.BlocksAvailable = op.Blocks/2, op.Blocks/2
		op.Inodes, op.InodesFree = 1<<32, 1<<31
		return nil

	case *fuseops.LookUpInodeOp:
		if p := fs.probe.Load(); p != nil && op.Name == *p && op.Parent == fuseops.RootInodeID {
			op.Entry.Child, op.Entry.Attributes = probeID, fs.probeAttr()
			return nil
		}
		v := d.Version()
		a, err := d.Lookup(ctx, uint64(op.Parent), op.Name)
		if err != nil && drive.Errno(err) == syscall.ENOENT {
			if t := fs.expires(v, true); !t.IsZero() {
				op.Entry.EntryExpiration = t // Child 0: the name does not exist
				return nil
			}
			return syscall.ENOENT
		}
		if err == nil {
			fs.entry(&op.Entry, &a, v)
		}
		return err

	case *fuseops.GetInodeAttributesOp:
		if op.Inode == probeID {
			op.Attributes = fs.probeAttr()
			return nil
		}
		v := d.Version()
		a, err := d.Stat(ctx, uint64(op.Inode))
		if err == nil {
			op.Attributes, op.AttributesExpiration = fs.attrs(&a), fs.expires(v, a.Cache)
		}
		return err

	case *fuseops.SetInodeAttributesOp:
		if op.Uid != nil && *op.Uid != fs.uid || op.Gid != nil && *op.Gid != fs.gid {
			return syscall.EPERM
		}
		var s drive.SetAttr
		if op.Mode != nil {
			m := fromMode(*op.Mode)
			s.Mode = &m
		}
		if op.Mtime != nil {
			t := op.Mtime.UnixNano()
			s.Mtime = &t
		}
		if op.Size != nil {
			if *op.Size > math.MaxInt64 {
				return syscall.EFBIG
			}
			n := int64(*op.Size)
			s.Size = &n
			if op.Handle != nil { // the drive knows what was read through it
				if h, err := fs.file(*op.Handle); err == nil {
					if err := h.Truncate(ctx, n); err != nil {
						return err
					}
					s.Size = nil
				}
			}
		}
		v := d.Version()
		a, err := d.SetAttr(ctx, uint64(op.Inode), s)
		if err == nil {
			op.Attributes, op.AttributesExpiration = fs.attrs(&a), fs.expires(v, a.Cache)
		}
		return err

	case *fuseops.MkDirOp:
		v := d.Version()
		a, err := d.Mkdir(ctx, uint64(op.Parent), op.Name, fromMode(op.Mode))
		if err == nil {
			fs.entry(&op.Entry, &a, v)
		}
		return err

	case *fuseops.CreateSymlinkOp:
		v := d.Version()
		a, err := d.Symlink(ctx, uint64(op.Parent), op.Name, op.Target)
		if err == nil {
			fs.entry(&op.Entry, &a, v)
		}
		return err

	case *fuseops.MkNodeOp:
		if op.Mode&os.ModeType != 0 {
			return syscall.EPERM
		}
		v := d.Version()
		a, h, err := d.Create(ctx, uint64(op.Parent), op.Name, fromMode(op.Mode), drive.Flags{Excl: true})
		if err != nil {
			return err
		}
		fs.entry(&op.Entry, &a, v)
		return h.Close()

	case *fuseops.CreateFileOp:
		v := d.Version()
		fl := uint32(op.OpenFlags)
		flags := drive.Flags{
			WriteOnly: fl&syscall.O_ACCMODE == syscall.O_WRONLY, Append: fl&syscall.O_APPEND != 0, Excl: true, Trunc: fl&syscall.O_TRUNC != 0,
		}
		a, h, err := d.Create(ctx, uint64(op.Parent), op.Name, fromMode(op.Mode), flags)
		isNew := err == nil
		if drive.Errno(err) == syscall.EEXIST && fl&syscall.O_EXCL == 0 {
			// The kernel did not know that it is there. It takes the attributes in this
			// answer for new in any case, even if a program has written to the file since.
			// After ESTALE it looks the name up and opens it, which is safe. It does so once.
			if fs.sendBack(op) {
				return syscall.ESTALE
			}
			flags.Excl = false
			a, h, err = d.Create(ctx, uint64(op.Parent), op.Name, fromMode(op.Mode), flags)
		}
		if err != nil {
			return err
		}
		fs.entry(&op.Entry, &a, v)
		if !isNew {
			op.Entry.AttributesExpiration = time.Time{}
		}
		fs.keep(a.ID) // the kernel begins anew here
		op.Handle = fs.addHandle(h)
		fs.writes(op.Handle, fuseops.InodeID(a.ID), fl)
		return nil

	case *fuseops.CreateLinkOp:
		return syscall.EPERM

	case *fuseops.RenameOp:
		return d.Rename(ctx, uint64(op.OldParent), op.OldName, uint64(op.NewParent), op.NewName)
	case *fuseops.RmDirOp:
		return d.Remove(ctx, uint64(op.Parent), op.Name, true)
	case *fuseops.UnlinkOp:
		return d.Remove(ctx, uint64(op.Parent), op.Name, false)

	case *fuseops.OpenDirOp:
		// The kernel must not keep the listing. It makes one copy out of what all who
		// read the folder get, by position, and asks one handle for what comes after a
		// position that another one was given.
		op.Handle = fs.addHandle(&dirHandle{id: uint64(op.Inode), list: fs.d.List(uint64(op.Inode))})
		return nil
	case *fuseops.ReadDirOp:
		return fs.readDir(ctx, op, false)
	case *fuseops.ReadDirPlusOp:
		return fs.readDir(ctx, &op.ReadDirOp, true)
	case *fuseops.ReleaseDirHandleOp:
		return fs.release(op.Handle)

	case *fuseops.OpenFileOp:
		if op.Inode == probeID {
			return nil
		}
		fl := uint32(op.OpenFlags)
		op.KeepPageCache = fs.keep(uint64(op.Inode))
		h, err := d.OpenFile(ctx, uint64(op.Inode), drive.Flags{
			Write: fl&syscall.O_ACCMODE != syscall.O_RDONLY, WriteOnly: fl&syscall.O_ACCMODE == syscall.O_WRONLY, Append: fl&syscall.O_APPEND != 0,
		})
		if err == nil {
			op.Handle = fs.addHandle(h)
			fs.writes(op.Handle, op.Inode, fl)
		}
		return err

	case *fuseops.ReadFileOp:
		h, err := fs.file(op.Handle)
		if err != nil {
			return err
		}
		op.BytesRead, err = h.ReadAt(ctx, op.Dst, op.Offset)
		if errors.Is(err, io.EOF) {
			err = nil
		}
		return err

	case *fuseops.WriteFileOp:
		h, err := fs.file(op.Handle)
		if err == nil {
			if op.OpContext.Pid == 0 || !writesHavePid {
				if _, err = h.WriteBack(ctx, op.Data, op.Offset); err != nil {
					fs.lose(uint64(op.Inode), err)
				}
			} else {
				_, err = h.WriteAt(ctx, op.Data, op.Offset)
			}
		}
		return err

	case *fuseops.SyncFileOp:
		if h, err := fs.file(op.Handle); err == nil {
			return h.Sync(ctx)
		}
		return d.Sync(ctx) // a folder
	case *fuseops.SyncFSOp:
		return d.Sync(ctx)
	case *fuseops.FlushFileOp:
		if h, err := fs.file(op.Handle); err == nil {
			return h.Err() // else what was written is in the write log
		}
		return nil
	case *fuseops.ReleaseFileHandleOp:
		return fs.release(op.Handle)

	case *fuseops.ReadSymlinkOp:
		t, err := d.Readlink(ctx, uint64(op.Inode))
		op.Target = t
		return err
	}
	return syscall.ENOSYS
}

type sentName struct {
	parent fuseops.InodeID
	name   string
}

// sendBack reports whether op may be answered with ESTALE, which is not so if that was
// done a moment ago and has not helped.
func (fs *FS) sendBack(op *fuseops.CreateFileOp) bool {
	n, now := sentName{op.Parent, op.Name}, time.Now()
	fs.mu.Lock()
	defer fs.mu.Unlock()
	for k, t := range fs.sent {
		if now.Sub(t) > time.Second {
			delete(fs.sent, k)
		}
	}
	if _, ok := fs.sent[n]; ok {
		delete(fs.sent, n)
		return false
	}
	fs.sent[n] = now
	return true
}

// expires says until when the kernel may keep an answer that was asked for at
// version v.
func (fs *FS) expires(v uint64, ok bool) time.Time {
	if !ok || fs.o.TTL < 0 || fs.d.Version() != v {
		return time.Time{}
	}
	return time.Now().Add(fs.o.TTL)
}

// keep reports whether the kernel may keep what it has cached of the content of a
// file. It is called when that is opened: if not, the kernel drops it and
// begins anew.
func (fs *FS) keep(id uint64) bool {
	seq := fs.d.Seq(id) // before anything is read
	fs.mu.Lock()
	defer fs.mu.Unlock()
	was, ok := fs.cached[id]
	fs.cached[id] = seq
	return ok && was == seq
}

func (fs *FS) entry(e *fuseops.ChildInodeEntry, a *drive.Attr, v uint64) {
	e.Child, e.Attributes = fuseops.InodeID(a.ID), fs.attrs(a)
	e.EntryExpiration = fs.expires(v, a.Cache)
	e.AttributesExpiration = e.EntryExpiration
}

func (fs *FS) attrs(a *drive.Attr) fuseops.InodeAttributes {
	t := time.Unix(0, a.Mtime)
	return fuseops.InodeAttributes{
		Size: uint64(a.Size), Nlink: 1, Mode: toMode(a.Type, a.Mode),
		Atime: t, Mtime: t, Ctime: t, Crtime: t, Uid: fs.uid, Gid: fs.gid,
	}
}

func toMode(t metalog.FileType, m uint32) os.FileMode {
	out := os.FileMode(m & 0o777)
	switch t {
	case metalog.TypeDir:
		out |= os.ModeDir
	case metalog.TypeSymlink:
		out |= os.ModeSymlink
	}
	for _, b := range modeBits {
		if m&b.log != 0 {
			out |= b.os
		}
	}
	return out
}

func fromMode(m os.FileMode) uint32 {
	out := uint32(m.Perm())
	for _, b := range modeBits {
		if m&b.os != 0 {
			out |= b.log
		}
	}
	return out
}

var modeBits = []struct {
	log uint32
	os  os.FileMode
}{{0o4000, os.ModeSetuid}, {0o2000, os.ModeSetgid}, {0o1000, os.ModeSticky}}

func (fs *FS) addHandle(h any) fuseops.HandleID {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.next++
	fs.handles[fs.next] = h
	return fs.next
}

func (fs *FS) file(id fuseops.HandleID) (*drive.Handle, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if h, ok := fs.handles[id].(*drive.Handle); ok {
		return h, nil
	}
	return nil, syscall.EBADF
}

func (fs *FS) release(id fuseops.HandleID) error {
	fs.mu.Lock()
	h := fs.handles[id]
	delete(fs.handles, id)
	delete(fs.writers, id)
	fs.mu.Unlock()
	fs.closeHandle(h)
	return nil
}

func (fs *FS) closeHandle(h any) {
	switch h := h.(type) {
	case *drive.Handle:
		_ = h.Close()
	case *dirHandle:
		h.list.Close()
	}
}
