package daemon

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/collector"
	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store/s3test"
)

// watch notes each request that changes the bucket. hold is called with its number.
type watch struct {
	mu   sync.Mutex
	list []string
	hold func(n int)
}

func (w *watch) before(_ http.ResponseWriter, r *http.Request, key string) bool {
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		return false
	}
	i := strings.Index(key, "/v3/")
	w.mu.Lock()
	what := key[i+4:]
	if j := strings.Index(what, "/"); j > 0 {
		what = what[:j]
	}
	w.list = append(w.list, r.Method+" "+what)
	n, hold := len(w.list), w.hold
	w.mu.Unlock()
	if hold != nil {
		hold(n)
	}
	return false
}

func (w *watch) take() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.list...)
}

// ready is a drive with something for each step: packs to delete, to give up, to retire, to bar.
func ready(t *testing.T) *aged {
	a := newAged(t)
	if err := a.switchCleanup(true); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		a.save(fmt.Sprint("f", i), 2_000_000+i)
	}
	a.pass(2 * day)
	for range 2 {
		a.bucket.Put(pack.Key("photos", pack.ID(metalog.NewID())), make([]byte, 5000))
	}
	rm := func(n string) {
		if err := a.drive.Remove(t.Context(), drive.RootID, n, false); err != nil {
			t.Fatal(err)
		}
		a.flush()
	}
	rm("f0")
	a.pass(13 * day)
	rm("f1")
	return a
}

// TestNothingAfterOff switches the cleanup off in the middle of each request that changes
// the bucket. After that it deletes nothing and writes nothing into the log. A checkpoint
// that was being made may still come: that is no part of the cleanup.
func TestNothingAfterOff(t *testing.T) {
	for k := 1; ; k++ {
		a := ready(t)
		w := &watch{}
		begun, on := make(chan struct{}), make(chan struct{})
		w.hold = func(n int) {
			if n == k {
				close(begun)
				select {
				case <-on:
				case <-time.After(2 * time.Second):
				}
			}
		}
		a.bucket.Set(func(b *s3test.Server) { b.Before = w.before })
		done := make(chan struct{})
		go func() { // several sweeps, as cleanUp makes them
			defer close(done)
			for range 60 {
				if on, _ := a.clean.isOn(); !on {
					return
				}
				a.ahead.Add(int64(time.Hour))
				if _, due, err := a.drive.CollectorStatus(); err == nil && due {
					_, _ = a.collect(t.Context(), collector.Order{Act: true})
				}
			}
		}()
		select {
		case <-begun:
		case <-done:
			if k < 10 {
				t.Errorf("only %d requests: this tests nothing", k-1)
			}
			return
		}
		held := w.take()[k-1]
		start := time.Now()
		if err := a.switchCleanup(false); err != nil {
			t.Fatal(err)
		}
		if took := time.Since(start); took > time.Second {
			t.Errorf("held %s: --off took %v", held, took)
		}
		at := len(w.take())
		close(on)
		<-done
		time.Sleep(150 * time.Millisecond)
		a.pass(20 * day) // also the sweep that was to come an hour later
		after := w.take()[at:]
		for _, x := range after {
			if x != "PUT ROOT" {
				t.Errorf("held %s, then %v", held, after)
				break
			}
		}
		_ = a.drive.Close(t.Context())
	}
}
