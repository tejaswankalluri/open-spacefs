//go:build linux

package fusefs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/drive"
)

// After WriteBack the Drive has all that was written through a map: also many pages, those
// that the kernel sends already, and a file of which the map has ended.
func TestWriteBack(t *testing.T) {
	const size = 24 << 20
	still, ended := newMapper(t), newMapper(t)
	m := start(t, newStore(), t.TempDir(), tune{})
	for _, f := range []string{"still", "ended"} {
		m.write(f, string(make([]byte, size)))
	}
	content := func(name string) []byte {
		a, err := m.d.Lookup(t.Context(), drive.RootID, name)
		ok(t, err)
		h, err := m.d.OpenFile(t.Context(), a.ID, drive.Flags{})
		ok(t, err)
		defer h.Close()
		out := make([]byte, size)
		n, err := h.ReadAt(t.Context(), out, 0)
		if n != size {
			t.Fatalf("%s: %d bytes, %v", name, n, err)
		}
		return out
	}
	still.open(m.path("still"), size)
	ended.open(m.path("ended"), size)
	for round := range few(20, 4) {
		c := byte(50 + round)
		still.write(0, size, c)
		if round%2 == 1 { // at once with what the kernel does by itself
			still.write(0, size/3, c)
		}
		ok(t, m.fs.WriteBack(t.Context()))
		expect := make([]byte, size)
		pattern(expect, c)
		if round%2 == 1 {
			pattern(expect[:size/3], c)
		}
		if !bytes.Equal(content("still"), expect) {
			t.Fatalf("round %d: something is missing", round)
		}
	}
	ended.write(0, size, 9)
	ended.close()
	ok(t, m.fs.WriteBack(t.Context()))
	expect := make([]byte, size)
	pattern(expect, 9)
	if !bytes.Equal(content("ended"), expect) {
		t.Error("something is missing after the map has ended")
	}
	still.close()
	m.fs.mu.Lock()
	defer m.fs.mu.Unlock()
	if len(m.fs.writers) > len(m.fs.handles) {
		t.Errorf("%d writers, %d handles", len(m.fs.writers), len(m.fs.handles))
	}
}

// It does not wait for longer than it may, and says so.
func TestWriteBackInTime(t *testing.T) {
	p := newMapper(t)
	gate := make(chan struct{})
	var slow atomic.Bool
	m := start(t, newStore(), t.TempDir(), tune{fs: func(o *Options) {
		o.late = func(op any) {
			if slow.Load() && fmt.Sprintf("%T", op) == "*fuseops.WriteFileOp" {
				<-gate
			}
		}
	}})
	m.write("f", "0123456789")
	p.open(m.path("f"), 10)
	slow.Store(true)
	p.write(0, 10, 7)
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	begin := time.Now()
	if err := m.fs.WriteBack(ctx); !errors.Is(err, context.DeadlineExceeded) || time.Since(begin) > 5*time.Second {
		t.Errorf("%v after %v", err, time.Since(begin))
	}
	if err := m.fs.WriteBack(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("again: %v", err)
	}
	close(gate)
	ok(t, m.fs.WriteBack(t.Context()))
	p.close()
}
