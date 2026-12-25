// Package daemon runs a mounted drive of the new format: it is what ospacefsd does for
// one. It puts together the folder on this computer (localstate), the drive, the mount
// and the socket on which ospacefs asks for things (control).
//
// # Start
//
//  1. The folder of the drive is locked. Another daemon, or a command that works on the
//     folder, keeps this one from going on.
//  2. The mark "unsent" is written, before there can be any change.
//  3. The drive is opened. Before it sends anything it asks admit.
//  4. It is mounted, and the socket is opened. Then ospacefs is told.
//
// # End
//
// There are three ways: the call "stop", a signal, and an unmount by somebody else. In
// each the mount goes first, so that nothing new comes, then the uploads get some time,
// and the drive is closed. What is left stays in the write log for the next mount. That
// is no failure. The mark goes only if the drive says that all is uploaded.
package daemon

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/chunkcache"
	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/vfs/fusefs"
)

// Options say what to mount where.
type Options struct {
	Config     *config.Config
	Space      string
	MountPoint string
	AdminAddr  string // "" for none
	Version    string
	State      string    // the folder for the state of ospacefs
	Backend    *store.S3 // closed at the end
	Start      *Start
	Log        *slog.Logger
	// Signals has those that ask the daemon to end. A second one says that there is no
	// time to upload what is left.
	Signals <-chan os.Signal
}

const (
	// signalWait is how long the upload may take after a signal, as the computer may be
	// about to be switched off.
	signalWait = 20 * time.Second
	// maxWait bounds what a command can ask for.
	maxWait = 24 * time.Hour
)

type daemon struct {
	Options
	about messages.About
	where localstate.Address
	held  *localstate.Held
	drive *drive.Drive
	mount *fusefs.Mounted
	gone  chan struct{} // closed when the mount has ended

	term, now chan struct{} // closed at the first and at the second signal
	stops     chan stopCall
	ended     chan struct{} // closed when final is set
	final     control.Status
	closing   atomic.Bool // the drive does not count any more

	mu       sync.Mutex
	uploads  control.Progress // while it ends
	notices  map[string]messages.Message
	events   []control.Event
	eventing chan struct{} // to write them
}

type stopCall struct {
	wait time.Duration
	// refused gets the reason if the drive stays mounted.
	refused chan *messages.Error
}

// Run mounts the drive and returns when it is unmounted and closed. An error means that it
// was not mounted, and Options.Start knows it already.
func Run(o Options) error {
	defer o.Backend.Close()
	d := &daemon{
		Options: o, where: address(o),
		term: make(chan struct{}), now: make(chan struct{}), gone: make(chan struct{}),
		stops: make(chan stopCall), ended: make(chan struct{}),
		notices: map[string]messages.Message{}, eventing: make(chan struct{}, 1),
	}
	used := localstate.Used(localstate.Dir(o.State, d.where))
	d.about = messages.About{Drive: o.Space, NeverUsed: used == maybe.No}
	// First of all, so that nobody takes this for a drive of the old format.
	o.Start.phase(control.PhaseOpen)
	defer o.Start.beat()()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		for _, c := range []chan struct{}{d.term, d.now} {
			<-o.Signals
			close(c)
			cancel()
		}
	}()
	if err := d.run(ctx); err != nil {
		m := messages.Explain(err, d.about)
		o.Log.Error("not mounted", "err", err)
		o.Start.Fail(m)
		return &messages.Error{Message: m}
	}
	return nil
}

func address(o Options) localstate.Address {
	s := o.Config.Storage
	return localstate.Address{Endpoint: s.Endpoint, Bucket: s.Bucket, Prefix: s.Prefix, Space: o.Space}
}

func (d *daemon) run(ctx context.Context) (err error) {
	if d.held, err = localstate.Open(d.State, d.where); err != nil {
		return err
	}
	defer d.held.Close()
	before, err := d.held.MarkUnsent()
	if err != nil {
		return err
	}
	// The number in it is about an earlier end, and too small as soon as something changes.
	var last control.Status
	lastErr := localstate.Read(d.held.Dir, localstate.StatusFile, &last)
	if err := d.held.Remove(localstate.StatusFile); err != nil {
		return err
	}
	_ = localstate.Read(d.held.Dir, localstate.EventsFile, &d.events)

	if err := d.open(ctx); err != nil {
		// Nobody could save anything, so all is as it was before.
		if lastErr == nil {
			_ = localstate.Write(d.held.Dir, localstate.StatusFile, last)
		}
		if !before {
			_ = d.held.AllSent()
		}
		return err
	}
	eventsDone := make(chan struct{})
	go func() { defer close(eventsDone); d.writeEvents() }()
	defer func() { <-eventsDone }()

	served, err := d.serve(ctx)
	if err != nil {
		d.detach()
		d.finish(signalWait)
		return err
	}
	defer served()
	d.wait()
	return nil
}

// open opens the drive.
func (d *daemon) open(ctx context.Context) error {
	free, err := freeSpace(d.held.Dir)
	if err != nil {
		return err
	}
	if free < 5<<30 {
		d.Start.warn(messages.LittleSpace(free))
	}
	host, _ := os.Hostname()
	kernel := fusefs.New(fusefs.Options{Logger: d.Log})
	d.drive, err = drive.Open(ctx, drive.Config{
		Backend: d.Backend, Space: d.Space, Host: host, Logger: d.Log,
		Dir:      d.held.Dir,
		CacheDir: filepath.Join(d.Config.Cache.Dir, "v3", d.where.Name()),
		Cache:    chunkcache.Options{DiskBytes: cacheSize(d.Config.Cache.BudgetBytes, free)},
		Admit:    d.admit, Offline: d.offline,
		OnChange: kernel.Changed, OnEvent: d.event,
		FlushLimit: maxWait, // each call has its own limit
		Ingest:     func(c *ingest.Config) { c.MaxBytes = c.WAL.Stats().UsedBytes + max(free/4, 64<<20) },
	})
	if err != nil {
		return err
	}
	d.Start.phase(control.PhaseMount)
	if err := os.MkdirAll(d.MountPoint, 0o755); err == nil {
		d.mount, err = kernel.Mount(d.MountPoint, d.drive)
	}
	if err != nil {
		cctx, cancel := context.WithTimeout(context.Background(), signalWait)
		defer cancel()
		if cerr := d.drive.Close(cctx); cerr != nil {
			d.Log.Warn("close", "err", cerr)
		}
		return fmt.Errorf("mount at %s: %w", d.MountPoint, err)
	}
	go func() {
		_ = d.mount.Wait(context.Background())
		close(d.gone)
	}()
	return nil
}

func cacheSize(budget, free int64) int64 {
	return max(chunkcache.MinDiskBytes, min(budget, 5<<30, free/4))
}

func freeSpace(dir string) (int64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return 0, &os.PathError{Op: "statfs", Path: dir, Err: err}
	}
	return int64(st.Bavail) * int64(st.Bsize), nil
}

// wait returns when the drive is unmounted and closed.
func (d *daemon) wait() {
	for {
		select {
		case <-d.gone:
			d.Log.Info("unmounted by somebody else")
			d.finish(signalWait)
			return
		case <-d.term:
			d.Log.Info("told to end by a signal")
			d.detach()
			d.finish(signalWait)
			return
		case c := <-d.stops:
			if no := d.unmount(); no != nil {
				c.refused <- no
				continue
			}
			d.finish(c.wait)
			return
		}
	}
}

// unmount fails if a program uses the drive.
func (d *daemon) unmount() *messages.Error {
	// A program of the desktop may be looking at it for a moment.
	for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		err := d.mount.Unmount()
		select {
		case <-d.gone: // also if somebody else was faster
			return nil
		default:
		}
		if err == nil {
			select {
			case <-d.gone:
			case <-time.After(10 * time.Second):
				d.Log.Warn("unmounted, but the kernel still sends requests")
			}
			return nil
		}
		if time.Now().After(deadline) {
			d.Log.Info("cannot be unmounted", "err", err)
			no := messages.FilesOpen(d.Space, programsAt(d.MountPoint))
			no.Detail = err.Error()
			return no
		}
	}
}

// detach unmounts also if programs use the drive. They get errors from then on.
func (d *daemon) detach() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := d.drive.Sync(ctx); err != nil {
		d.Log.Error("save everything on the disk", "err", err)
	}
	if err := d.mount.Unmount(); err != nil {
		d.Log.Warn("still in use, it is unmounted all the same", "err", err, "programs", programsAt(d.MountPoint))
		if out, err := exec.CommandContext(ctx, "fusermount3", "-u", "-z", d.MountPoint).CombinedOutput(); err != nil {
			d.Log.Error("unmount", "err", err, "output", string(out))
		}
	}
	select {
	case <-d.gone:
	case <-time.After(time.Second):
	}
}

// finish uploads what is left, for at most limit, closes the drive and notes what is not
// uploaded.
func (d *daemon) finish(limit time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), min(limit, maxWait))
	defer cancel()
	go func() { // a signal shortens it
		select {
		case <-d.term:
			t := time.NewTimer(signalWait)
			defer t.Stop()
			select {
			case <-t.C:
			case <-d.now:
			case <-ctx.Done():
			}
			cancel()
		case <-ctx.Done():
		}
	}()
	stop := d.watchUploads()
	err := d.drive.Flush(ctx)
	stop()
	st := d.status()
	d.closing.Store(true)
	cerr := d.drive.Close(ctx)
	switch {
	case cerr == nil:
		st.Pending = maybe.Exactly(0)
	case st.Pending.None(): // there is something that the count did not have
		st.Pending = maybe.Int{}
	}
	if cerr != nil {
		d.Log.Warn("not everything is uploaded", "err", cerr, "flush", err)
	}
	st.At = time.Now()
	if err := localstate.Write(d.held.Dir, localstate.StatusFile, st); err != nil {
		d.Log.Error("note what is not uploaded", "err", err)
	}
	if cerr == nil {
		if err := d.held.AllSent(); err != nil {
			d.Log.Error("note that everything is uploaded", "err", err)
		}
	}
	d.final = st
	close(d.ended)
	d.Log.Info("ended", "everything uploaded", cerr == nil)
}

// watchUploads keeps d.uploads up to date until stop is called.
func (d *daemon) watchUploads() (stop func()) {
	done := make(chan struct{})
	var total int64
	look := func() {
		n, known := d.status().Pending.Known()
		if !known {
			return
		}
		total = max(total, n)
		d.mu.Lock()
		d.uploads = control.Progress{Phase: control.PhaseUpload, Done: total - n, Total: total}
		d.mu.Unlock()
	}
	look()
	var wg sync.WaitGroup
	wg.Go(func() {
		t := time.NewTicker(time.Second)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				look()
			case <-done:
				return
			}
		}
	})
	return func() { close(done); wg.Wait() }
}

// serve opens the ways to talk to the daemon, and tells ospacefs. The returned function
// ends them, after all answers.
func (d *daemon) serve(ctx context.Context) (stop func(), err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l, err := listen(localstate.Socket(d.State, d.where))
	if err != nil {
		return nil, fmt.Errorf("open the socket: %w", err)
	}
	path := l.Addr().String()
	web, err := d.serveWeb(path)
	if err != nil {
		l.Close()
		return nil, err
	}
	// So that a command finds it even if the ospacefs that has started this was killed.
	if err := daemonctl.Announce(d.Space, path); err != nil {
		d.Log.Warn("enter the socket into the registry", "err", err)
	}
	conns := d.accept(l)
	d.Start.send(control.StartEvent{Ready: &control.Ready{MountPoint: d.MountPoint, Socket: path, AdminAddr: d.AdminAddr}})
	d.Log.Info("mounted", "space", d.Space, "at", d.MountPoint, "format", daemonctl.FormatNew, "version", d.Version)
	return func() {
		l.Close() // it also removes the file
		answered := make(chan struct{})
		go func() { conns.Wait(); close(answered) }()
		select {
		case <-answered:
		case <-time.After(3 * time.Second):
		}
		web()
	}, nil
}
