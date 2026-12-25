package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

// socket is where ospacefs reaches the daemon. If its file goes away, it is made again:
// systemd removes the folder for the runtime files of a user after the last logout, while
// the daemon can go on.
type socket struct {
	d     *daemon
	path  string
	conns sync.WaitGroup // accept, and what is being answered

	mu     sync.Mutex
	l      *net.UnixListener // nil if there is none now
	closed bool
}

// socketCheck is how often the socket looks for its file.
const socketCheck = 5 * time.Second

func (d *daemon) openSocket(path string) (*socket, error) {
	s := &socket{d: d, path: path}
	return s, s.open()
}

func (s *socket) open() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	if s.l != nil { // its file is gone, so nobody finds it
		s.l.SetUnlinkOnClose(false)
		s.l.Close()
		s.l = nil
	}
	l, err := listen(s.path)
	if err != nil {
		return err
	}
	s.l = l
	s.conns.Go(func() { s.accept(l) })
	return nil
}

// watch returns when stop is closed.
func (s *socket) watch(stop <-chan struct{}) {
	t := time.NewTicker(socketCheck)
	defer t.Stop()
	for failed := false; ; {
		select {
		case <-stop:
			return
		case <-t.C:
		}
		if _, err := os.Lstat(s.path); !errors.Is(err, os.ErrNotExist) {
			continue
		}
		err := s.open()
		if err == nil {
			s.d.Log.Warn("the socket was gone, and was made again", "path", s.path)
		} else if !failed { // until the user logs in again, perhaps
			s.d.Log.Warn("the socket is gone, and cannot be made again yet", "err", err)
		}
		failed = err != nil
	}
}

// close removes the socket, and waits for the last answers, but not for long.
func (s *socket) close() {
	s.mu.Lock()
	s.closed = true
	if s.l != nil {
		s.l.Close() // it also removes the file
	}
	s.mu.Unlock()
	answered := make(chan struct{})
	go func() { s.conns.Wait(); close(answered) }()
	select {
	case <-answered:
	case <-time.After(3 * time.Second):
	}
}

// listen opens the socket. Only this user can reach it: by the mode of its folder, and
// accept asks the kernel as well. The folder of the drive is locked, and no other one has
// a socket of this name. So whatever is there is left from a daemon that has ended.
func listen(path string) (*net.UnixListener, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	st, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if sys, ok := st.Sys().(*syscall.Stat_t); !st.IsDir() || !ok || int(sys.Uid) != os.Getuid() {
		return nil, fmt.Errorf("%s is not a folder of this user", dir)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return nil, err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o600); err != nil {
		l.Close()
		return nil, err
	}
	return l, nil
}

// accept answers requests until l is closed.
func (s *socket) accept(l net.Listener) {
	for {
		c, err := l.Accept()
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil { // too many open files, perhaps
			s.d.Log.Warn("socket", "err", err)
			time.Sleep(time.Second)
			continue
		}
		s.conns.Go(func() {
			defer c.Close()
			if uid, err := peer(c); err != nil || uid != os.Getuid() {
				s.d.Log.Warn("a request of another user was refused", "uid", uid, "err", err)
				return
			}
			s.d.answer(c)
		})
	}
}

func (d *daemon) answer(c net.Conn) {
	_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
	req, err := control.ReadRequest(c)
	r := &replies{conn: c}
	if err != nil {
		if errors.Is(err, control.ErrRequest) {
			_ = r.fail(messages.OtherVersion(d.Space))
		}
		return
	}
	_ = c.SetReadDeadline(time.Time{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { // ospacefs says nothing more, so this ends when it goes away
		_, _ = io.Copy(io.Discard, c)
		cancel()
	}()
	switch req.Call {
	case control.CallStatus:
		r.end(d.status())
	case control.CallSync:
		d.sync(ctx, r, req.Wait)
	case control.CallCheckpoint:
		d.checkpoint(ctx, r)
	case control.CallCleanupOn, control.CallCleanupOff, control.CallCleanupNow, control.CallCleanupTake, control.CallCleanupSeen, control.CallClearAlarm:
		d.cleaning(ctx, r, req)
	case control.CallChanges, control.CallSave, control.CallDiscard:
		d.kept(ctx, r, req)
	case control.CallStop:
		d.stop(r, req.Wait)
	default:
		_ = r.fail(messages.NotYet(req.Call))
	}
}

// replies writes to a connection. If that breaks, the call goes on or not, as it likes.
type replies struct {
	conn net.Conn
	last time.Time
	said control.Progress
}

func (r *replies) send(re control.Reply) error {
	r.last = time.Now()
	_ = r.conn.SetWriteDeadline(r.last.Add(10 * time.Second))
	return json.NewEncoder(r.conn).Encode(re)
}

func (r *replies) fail(e *messages.Error) error {
	return r.send(control.Reply{Error: &e.Message, End: true})
}

func (r *replies) end(st control.Status) {
	data, err := json.Marshal(st)
	if err != nil { // Details can have anything
		st.Details = nil
		data, _ = json.Marshal(st)
	}
	r.result(data)
}

func (r *replies) result(data json.RawMessage) {
	_ = r.send(control.Reply{Result: data, End: true})
}

// progress says something if there is news, or if it is time for a sign of life.
func (r *replies) progress(p control.Progress) {
	switch {
	case p != r.said:
		r.said = p
		_ = r.send(control.Reply{Progress: &p})
	case time.Since(r.last) >= control.Heartbeat:
		_ = r.send(control.Reply{})
	}
}

// sync uploads what was saved so far.
func (d *daemon) sync(ctx context.Context, r *replies, wait time.Duration) {
	ctx, cancel := context.WithTimeout(ctx, min(wait, maxWait))
	defer cancel()
	told := d.told()
	done := make(chan error, 1)
	go func() {
		if err := d.handOver(ctx); err != nil {
			done <- err
			return
		}
		done <- d.drive.Flush(ctx)
	}()
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	var total int64
	for {
		select {
		case err := <-done:
			if n, last := d.notSaved(told); len(n) > 0 {
				if r.fail(messages.SomeNotSaved(d.Space, n)) == nil {
					d.tell(last)
				}
				return
			}
			st := d.status()
			if err == nil {
				// Somebody may have saved more since. What this is about is uploaded.
				st.Pending = maybe.Exactly(0)
			} else {
				d.Log.Info("sync", "err", err)
				if st.Pending.None() {
					st.Pending = maybe.Int{}
				}
			}
			r.end(st)
			return
		case <-t.C:
			if n, known := d.status().Pending.Known(); known {
				total = max(total, n)
				r.progress(control.Progress{Phase: control.PhaseUpload, Done: total - n, Total: total})
			} else {
				r.progress(r.said)
			}
		}
	}
}

// checkpointEvery is how old the last checkpoint must be before a command gets another one.
// Each costs a few writes, and what it replaces takes up space.
const checkpointEvery = time.Minute

// checkpoint makes one for a command that is about to look at the bucket.
func (d *daemon) checkpoint(ctx context.Context, r *replies) {
	type outcome struct {
		wait time.Duration
		err  error
	}
	done := make(chan outcome, 1)
	go func() {
		wait, err := d.drive.Checkpoint(ctx, checkpointEvery)
		done <- outcome{wait, err}
	}()
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case o := <-done:
			if o.err != nil {
				d.Log.Info("a checkpoint for a command", "err", o.err)
				_ = r.fail(&messages.Error{Message: d.noCheckpoint(o.err)})
				return
			}
			data, _ := json.Marshal(control.Checkpoint{Wait: o.wait})
			r.result(data)
			return
		case <-t.C:
			r.progress(r.said)
		}
	}
}

// noCheckpoint says why there is none. Status has the same words for it.
func (d *daemon) noCheckpoint(err error) messages.Message {
	if errors.Is(err, drive.ErrRepairing) {
		return messages.Unusable(d.Space, err)
	}
	if no := d.drive.Status(context.Background()).NoCheckpoints; no != nil && errors.Is(err, no) {
		err = fmt.Errorf("%w: %w", messages.ErrNoCheckpoints, no)
	}
	return messages.Explain(err, messages.About{Drive: d.Space})
}

// stop unmounts and ends the daemon. It goes on if the connection breaks.
func (d *daemon) stop(r *replies, wait time.Duration) {
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	c := stopCall{wait, make(chan *messages.Error, 1)}
	stops := d.stops // nil once it was taken
	for {
		select {
		case stops <- c:
			stops = nil
		case no := <-c.refused:
			_ = r.fail(no)
			return
		case <-d.ended: // whoever has asked for it
			r.end(d.final)
			return
		case <-t.C:
			d.mu.Lock()
			p := d.uploads
			d.mu.Unlock()
			r.progress(p)
		}
	}
}

// serveWeb answers on the address that daemons of the old format have. It can be reached
// by every program of this computer, so nothing can be changed there. It names the format:
// an ospacefs that finds only this must not take it for an old drive.
func (d *daemon) serveWeb(socket string) (stop func(), err error) {
	if d.AdminAddr == "" {
		return func() {}, nil
	}
	host, _, err := net.SplitHostPort(d.AdminAddr)
	if err != nil {
		return nil, err
	}
	if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
		return nil, fmt.Errorf("the address %s can be reached from other computers", d.AdminAddr)
	}
	l, err := net.Listen("tcp", d.AdminAddr)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	say := func(path string, v func() any) {
		mux.HandleFunc("GET "+path, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(v())
		})
	}
	say("/readyz", func() any {
		return map[string]any{"ready": true, "format": daemonctl.FormatNew, "space": d.Space, "socket": socket}
	})
	say("/v1/status", func() any {
		return map[string]any{
			"version": d.Version, "format": daemonctl.FormatNew, "space": d.Space, "mountpoint": d.MountPoint,
			"pid": os.Getpid(), "ready": true, "mode": "read-write", "transport": "fuse", "socket": socket,
		}
	})
	mux.HandleFunc("GET /debug/pprof/", pprof.Index)
	mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	s := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = s.Serve(l) }()
	return func() { _ = s.Close() }, nil
}
