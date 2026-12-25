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
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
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

// Tune can change the settings of the drive. Only tests set it.
var Tune func(*drive.Config)

type daemon struct {
	Options
	about messages.About
	where localstate.Address
	held  *localstate.Held
	drive *drive.Drive
	mount *fusefs.Mounted
	gone  chan struct{} // closed when the mount has ended, and the kernel has handed over all
	id    string        // of the mount, see daemonctl.MountID
	abort *os.File      // see daemonctl.OpenAbort; nil if it is not known
	// writeBack is fusefs.FS.WriteBack.
	writeBack func(ctx context.Context) error
	// lost is fusefs.FS.Lost.
	lost func() map[uint64]error

	unclean bool // it is not known that all changes are uploaded

	term, now chan struct{} // closed at the first and at the second signal
	stops     chan stopCall
	ended     chan struct{} // closed when final is set
	final     control.Status

	mu       sync.Mutex
	uploads  control.Progress // while it ends
	notices  map[string]messages.Message
	events   []control.Event
	fresh    []freshEvent // the paths are not known yet
	unsaved  notSaved
	eventing chan struct{}     // to write them
	copies   map[string]string // by the ID of the change, see control.Change.Copy

	clean cleaner

	naming sync.Mutex // so that they stay in order, see named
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
		clean: cleaner{kick: make(chan struct{}, 1)},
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
	var clean localstate.Cleanup
	if err := localstate.Read(d.held.Dir, localstate.CleanupFile, &clean); err != nil && !errors.Is(err, os.ErrNotExist) {
		d.Log.Warn("whether to clean up the bucket cannot be read, so it is off", "err", err)
	} else {
		d.clean.on = clean.On
	}

	if err := d.open(ctx); err != nil {
		// Nobody could save anything, so all is as it was before.
		if lastErr == nil {
			_ = localstate.Write(d.held.Dir, localstate.StatusFile, last)
		}
		if !before && !d.unclean {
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
	go d.cleanUp(ctx)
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
	d.writeBack, d.lost = kernel.WriteBack, kernel.Lost
	cfg := drive.Config{
		Backend: d.Backend, Space: d.Space, Host: host, Logger: d.Log,
		Dir:      d.held.Dir,
		CacheDir: filepath.Join(d.Config.Cache.Dir, "v3", d.where.Name()),
		Cache:    chunkcache.Options{DiskBytes: cacheSize(d.Config.Cache.BudgetBytes, free)},
		Admit:    d.admit, Offline: d.offline,
		OnChange: kernel.Changed, OnEvent: d.event,
		FlushLimit: maxWait, // each call has its own limit
		Ingest:     func(c *ingest.Config) { c.MaxBytes = c.WAL.Stats().UsedBytes + max(free/4, 64<<20) },
	}
	if Tune != nil {
		Tune(&cfg)
	}
	d.drive, err = drive.Open(ctx, cfg)
	if err != nil {
		return err
	}
	d.Start.phase(control.PhaseMount)
	if err = os.MkdirAll(d.MountPoint, 0o755); err == nil {
		d.mount, err = kernel.Mount(d.MountPoint, d.drive)
	}
	if err != nil {
		cctx, cancel := context.WithTimeout(context.Background(), signalWait)
		defer cancel()
		if cerr := d.drive.Close(cctx); cerr != nil {
			d.Log.Warn("close", "err", cerr)
			d.unclean = true // there are changes of earlier, although the mark was not there
		}
		return fmt.Errorf("mount at %s: %w", d.MountPoint, err)
	}
	go func() {
		_ = d.mount.Wait(context.Background())
		close(d.gone)
	}()
	if d.id, err = daemonctl.MountID(d.MountPoint); err != nil || d.id == "" {
		d.Log.Error("cannot tell which mount is the own one, so it can only be unmounted from outside", "err", err)
	} else if d.abort, err = daemonctl.OpenAbort(d.id); err != nil {
		d.abort = nil
		d.Log.Warn("cannot end the connection to the kernel if it hangs", "err", err)
	}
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
			d.finish(control.DefaultWait) // nothing is in a hurry, and a signal shortens it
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
		err := d.ifOurs(d.mount.Unmount)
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

// ifOurs calls unmount, which has only the name of the folder, if the own mount is what
// can be seen there.
func (d *daemon) ifOurs(unmount func() error) error {
	id, err := daemonctl.MountID(d.MountPoint)
	if err != nil {
		return err
	}
	select {
	case <-d.gone: // another one can have the same numbers now
		return nil
	default:
	}
	if id == "" || id != d.id {
		return fmt.Errorf("something else is mounted at %s now", d.MountPoint)
	}
	return unmount()
}

// detach unmounts also if programs use the drive. They get errors as soon as the daemon has
// ended. Each step has its own limit, so a slow one does not keep the next from being done.
func (d *daemon) detach() {
	err := d.ifOurs(d.mount.Unmount)
	select {
	case <-d.gone: // perhaps before, and something else is mounted there
		return
	case <-time.After(100 * time.Millisecond):
	}
	if err == nil {
		return // finish waits for the kernel
	}
	d.Log.Warn("still in use, it is unmounted all the same", "err", err, "programs", programsAt(d.MountPoint))
	if err := d.ifOurs(func() error { return unmountLazily(d.MountPoint) }); err != nil {
		d.Log.Error("unmount", "err", err)
	}
	ctx, cancel := d.hurry(5 * time.Second)
	defer cancel()
	if err := d.drive.Sync(ctx); err != nil {
		d.Log.Error("save everything on the disk", "err", err)
	}
}

// hurry returns a context that ends after limit, or at the second signal.
func (d *daemon) hurry(limit time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	go func() {
		select {
		case <-d.now:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// unmountLazily is done also after a second signal, or a dead mount would be left.
func unmountLazily(dir string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	program := "fusermount3"
	if _, err := exec.LookPath(program); err != nil {
		program = "fusermount" // of FUSE 2
	}
	if out, err := exec.CommandContext(ctx, program, "-u", "-z", dir).CombinedOutput(); err != nil {
		return fmt.Errorf("%s: %w: %s", program, err, bytes.TrimSpace(out))
	}
	return nil
}

// handOver makes sure that the drive has all that programs have written until now, also
// through a memory map, see fusefs.FS.WriteBack.
func (d *daemon) handOver(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	select {
	case <-d.gone: // the kernel has nothing any more
		return nil
	default:
	}
	done := make(chan error, 1)
	go func() { done <- d.writeBack(ctx) }()
	select {
	case err := <-done:
		return err
	case <-d.gone: // nobody answers writeBack
		return nil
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
	d.clean.halt(true) // it has another day
	stop := d.watchUploads()
	all := true // whether the drive has all changes
	get := func(limit time.Duration) {
		ctx, cancel := d.hurry(limit)
		defer cancel()
		err := d.handOver(ctx)
		if err != nil {
			d.Log.Error("get what programs have written through a memory map", "err", err)
		}
		all = err == nil // the last one gets everything
	}
	get(10 * time.Second)
	err := d.drive.Flush(ctx)
	get(10 * time.Second) // programs that still use the drive could go on until now
	stop()
	st := d.status()
	st.Changes = d.lastChanges()
	cerr := d.drive.Close(ctx)
	if all { // what a program has written since the last time is lost, and nobody may say otherwise
		get(5 * time.Second)
	}
	if n, _ := d.notSaved(d.told()); len(n) > 0 {
		d.Log.Error("not everything that programs have written could be saved", "files", n)
		all = false
	}
	switch {
	case !all:
		st.Pending = maybe.Int{}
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
	if cerr == nil && all {
		if err := d.held.AllSent(); err != nil {
			d.Log.Error("note that everything is uploaded", "err", err)
		}
	}
	d.disconnect()
	d.final = st
	close(d.ended)
	d.Log.Info("ended", "everything uploaded", cerr == nil && all)
}

// disconnect ends the connection to the kernel if programs still use the drive. The end of
// this process does that too, but not while the kernel waits for one of its answers.
func (d *daemon) disconnect() {
	if d.abort == nil {
		return
	}
	defer d.abort.Close()
	select {
	case <-d.gone:
	default:
		if _, err := d.abort.WriteString("1"); err != nil {
			d.Log.Warn("end the connection to the kernel", "err", err)
		}
	}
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
	path := localstate.Socket(d.State, d.where)
	s, err := d.openSocket(path)
	if err != nil {
		return nil, fmt.Errorf("open the socket: %w", err)
	}
	web, err := d.serveWeb(path)
	if err != nil {
		s.close()
		return nil, err
	}
	end := make(chan struct{})
	go s.watch(end)
	// So that a command finds it even if the ospacefs that has started this was killed.
	if err := daemonctl.Announce(d.Space, path, d.id); err != nil {
		d.Log.Warn("enter the socket into the registry", "err", err)
	}
	d.Start.send(control.StartEvent{Ready: &control.Ready{MountPoint: d.MountPoint, Socket: path, AdminAddr: d.AdminAddr}})
	d.Log.Info("mounted", "space", d.Space, "at", d.MountPoint, "format", daemonctl.FormatNew, "version", d.Version)
	return func() {
		close(end)
		s.close()
		web()
	}, nil
}
