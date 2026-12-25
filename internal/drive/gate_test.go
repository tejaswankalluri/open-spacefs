package drive

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// counted counts what is written, also in vain.
type counted struct {
	store.Backend
	puts atomic.Int32
}

func (c *counted) Put(ctx context.Context, k string, r io.Reader, n int64) error {
	c.puts.Add(1)
	return c.Backend.Put(ctx, k, r, n)
}

func (c *counted) PutIfAbsent(ctx context.Context, k string, b []byte) (string, error) {
	c.puts.Add(1)
	return c.Backend.PutIfAbsent(ctx, k, b)
}

// TestNothingBeforeConnect starts without a network and with a large file pending,
// while somebody makes another drive with the same name. When the network is back,
// nothing may be sent before the log was looked at, not even packs.
func TestNothingBeforeConnect(t *testing.T) {
	for _, what := range []string{"wait", "close"} {
		t.Run(what, func(t *testing.T) {
			t.Parallel()
			b := newStore()
			n := &counted{Backend: b}
			f := &flaky{Backend: n}
			c := testConfig(f, t.TempDir())
			m := boot(t, c)
			ok(t, m.put("old", "old"))
			m.flush()
			f.down.Store(true)
			ok(t, m.put("large", noise(3<<20)))
			m.halt(50 * time.Millisecond)

			restore(t, b, nil)
			o := boot(t, testConfig(b, t.TempDir()))
			for i := range 5 {
				ok(t, o.put(fmt.Sprint("other", i), "other"))
				o.flush()
			}
			o.halt(time.Second)

			c.Poll, c.PollIdle = time.Hour, time.Hour // so it does not look by itself
			m = boot(t, c)
			eq(t, "connected", m.Status(bg).Connected, false)
			n.puts.Store(0)
			if what == "wait" {
				f.down.Store(false)
				time.Sleep(3 * time.Second)
				eq(t, "PUTs before the log was looked at", n.puts.Load(), 0)
				if err := m.ask(); !errors.Is(err, ErrOtherDrive) && Classify(err) != Stop {
					t.Errorf("ask: %v", err)
				}
			}
			f.down.Store(false)
			ctx, cancel := context.WithTimeout(bg, 3*time.Second)
			defer cancel()
			if err := m.Close(ctx); !errors.Is(err, ErrNotUploaded) {
				t.Errorf("close: %v", err)
			}
			eq(t, "PUTs into another drive", n.puts.Load(), 0)
		})
	}
}

// TestCloseInRepair closes a drive while its local state is opened again. It cannot
// know then what is pending, and must not say that all is uploaded.
func TestCloseInRepair(t *testing.T) {
	f := &flaky{Backend: newStore()}
	c := testConfig(f, t.TempDir())
	m := boot(t, c)
	f.down.Store(true)
	ok(t, m.put("pending", "pending"))
	e, err := m.acquire(bg)
	ok(t, err)
	m.repair(e, errors.New("a test"))
	time.AfterFunc(300*time.Millisecond, func() { m.release(e) }) // it takes that long
	ctx, cancel := context.WithTimeout(bg, 100*time.Millisecond)
	defer cancel()
	if err := m.Close(ctx); !errors.Is(err, ErrNotUploaded) || !strings.Contains(err.Error(), "not known") {
		t.Errorf("close with a change pending: %v", err)
	}
	f.down.Store(false)
	m = boot(t, c)
	m.flush()
	eq(t, "after the next start", m.mustGet("pending"), "pending")
}

// TestCloseWhileWaiting closes a drive whose packs wait for the network. That must
// not take longer than Close was given.
func TestCloseWhileWaiting(t *testing.T) {
	t.Parallel()
	f := &flaky{Backend: newStore()}
	c := testConfig(f, t.TempDir())
	boot(t, c).halt(time.Second)
	f.down.Store(true)
	m := boot(t, c)
	large := noise(20 << 20)
	ok(t, m.put("large", large))
	time.Sleep(300 * time.Millisecond) // the packs are ready
	ctx, cancel := context.WithTimeout(bg, 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := m.Close(ctx); !errors.Is(err, ErrNotUploaded) {
		t.Errorf("close: %v", err)
	}
	if took := time.Since(start); took > 3*time.Second {
		t.Errorf("close took %v", took)
	}
	f.down.Store(false)
	m = boot(t, c)
	m.flush()
	eq(t, "after the next start", m.mustGet("large") == large, true)
}
