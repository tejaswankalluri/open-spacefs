package daemon

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/store/s3test"
)

// newDaemon returns one with a drive but without a mount.
func newDaemon(t *testing.T) *daemon {
	t.Helper()
	b, err := store.OpenS3(s3test.New(t, "").Storage(""))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	if _, err := metalog.CreateRoot(t.Context(), b, "photos"); err != nil {
		t.Fatal(err)
	}
	d := &daemon{
		Options: Options{Space: "photos", Backend: b, Log: slog.New(slog.DiscardHandler)},
		gone:    make(chan struct{}), term: make(chan struct{}), now: make(chan struct{}), ended: make(chan struct{}),
		notices: map[string]messages.Message{}, eventing: make(chan struct{}, 1),
		lost:      func() map[uint64]error { return nil },
		writeBack: func(context.Context) error { return nil },
	}
	if d.held, err = localstate.Open(t.TempDir(), localstate.Address{Space: "photos"}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.held.Close() })
	if _, err := d.held.MarkUnsent(); err != nil {
		t.Fatal(err)
	}
	if d.drive, err = drive.Open(t.Context(), drive.Config{Backend: b, Space: "photos", Dir: d.held.Dir, CacheDir: t.TempDir()}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.drive.Close(context.Background()) })
	return d
}

// If the kernel does not hand over in time what programs have written, nobody may say that
// all is uploaded, although the drive has sent all that it knows of.
func TestFinishWithoutHandOver(t *testing.T) {
	for _, slow := range []bool{false, true} {
		d := newDaemon(t)
		d.writeBack = func(context.Context) error {
			if slow {
				return context.DeadlineExceeded
			}
			return nil
		}
		var err error
		abort := filepath.Join(t.TempDir(), "abort")
		if d.abort, err = os.Create(abort); err != nil {
			t.Fatal(err)
		}
		if !slow { // the mount has ended
			close(d.gone)
		}
		d.finish(control.DefaultWait)
		// The connection to the kernel is ended if it is still there.
		if data, err := os.ReadFile(abort); err != nil || (len(data) > 0) != slow {
			t.Errorf("slow %v: abort %q %v", slow, data, err)
		}
		var st control.Status
		if err := localstate.Read(d.held.Dir, localstate.StatusFile, &st); err != nil {
			t.Fatal(err)
		}
		_, err = os.Stat(filepath.Join(d.held.Dir, localstate.UnsentFile))
		if marked := err == nil; marked != slow || st.Pending.None() == slow || d.final.Pending != st.Pending {
			t.Errorf("slow %v: marked %v, pending %v", slow, marked, st.Pending)
		}
	}
}

// Whoever syncs is told of all files that could not be saved, also if two do it at the same
// time, and if one that was told did not live to say so. Later ones are not told again.
func TestSyncsAtOnce(t *testing.T) {
	d := newDaemon(t)
	waiting, gate := make(chan struct{}), make(chan struct{})
	d.writeBack = func(context.Context) error {
		waiting <- struct{}{}
		<-gate
		return nil
	}
	var lost atomic.Bool
	d.lost = func() map[uint64]error { // each only once, as fusefs does
		if lost.Swap(false) {
			return map[uint64]error{7: syscall.ENOSPC}
		}
		return nil
	}
	begin := func(gone bool) (answer func() string) {
		here, there := net.Pipe()
		if gone {
			here.Close()
		}
		go func() {
			d.sync(context.Background(), &replies{conn: there}, time.Minute)
			there.Close()
		}()
		<-waiting
		return func() string {
			var r control.Reply
			for in := json.NewDecoder(here); !r.End; {
				if err := in.Decode(&r); err != nil {
					return err.Error()
				}
			}
			_, _ = here.Read(make([]byte, 1)) // until sync has returned: it notes what was told last
			if r.Error != nil {
				return r.Error.Code
			}
			return "uploaded"
		}
	}
	const told = "some-not-saved"
	for range 20 {
		first, second := begin(false), begin(false)
		lost.Store(true)
		gate <- struct{}{} // one is ready before the other goes on
		one := make(chan string, 2)
		go func() { one <- first() }()
		go func() { one <- second() }()
		a := <-one
		gate <- struct{}{}
		if b := <-one; a != told || b != told {
			t.Fatalf("two at once: %s, %s", a, b)
		}
		later := begin(false)
		gate <- struct{}{}
		if got := later(); got != "uploaded" {
			t.Fatalf("later: %s", got)
		}
	}
	dead := begin(true)
	lost.Store(true)
	gate <- struct{}{}
	_ = dead()
	eventually := time.Now().Add(5 * time.Second)
	for lost.Load() && time.Now().Before(eventually) { // it has taken them
		time.Sleep(time.Millisecond)
	}
	next := begin(false)
	gate <- struct{}{}
	if got := next(); got != told {
		t.Fatalf("after one that was killed: %s", got)
	}
}

// A command that looks at the bucket gets a checkpoint if there is something new, but not
// one after the other.
func TestCheckpointForCommand(t *testing.T) {
	d := newDaemon(t)
	ask := func() (c control.Checkpoint) {
		t.Helper()
		here, there := net.Pipe()
		go func() { d.checkpoint(context.Background(), &replies{conn: there}); there.Close() }()
		var r control.Reply
		if err := json.NewDecoder(here).Decode(&r); err != nil || r.Error != nil || !r.End {
			t.Fatalf("%+v, %v", r, err)
		}
		if err := json.Unmarshal(r.Result, &c); err != nil {
			t.Fatal(err)
		}
		return c
	}
	at := func() uint64 { return d.drive.Status(t.Context()).Checkpoint.Checkpoint }
	change := func(name string) {
		t.Helper()
		if _, err := d.drive.Mkdir(t.Context(), drive.RootID, name, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := d.drive.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if c := ask(); c.Wait != 0 || at() != 0 {
		t.Errorf("an empty drive: %+v, checkpoint %d", c, at())
	}
	change("a")
	if c := ask(); c.Wait != 0 || at() == 0 {
		t.Errorf("something new: %+v, checkpoint %d", c, at())
	}
	first := at()
	if c := ask(); c.Wait != 0 || at() != first {
		t.Errorf("nothing new: %+v, checkpoint %d", c, at())
	}
	change("b")
	if c := ask(); c.Wait <= 0 || c.Wait > checkpointEvery || at() != first {
		t.Errorf("too soon: %+v, checkpoint %d", c, at())
	}
}
