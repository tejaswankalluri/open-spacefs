package ingest

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

var large = flag.Bool("large", false, "run the file of 1 GiB in full size")

// load saves files of the given size and returns how long it took until all were
// in the log.
func load(t testing.TB, m *machine, files, size int) time.Duration {
	start := time.Now()
	for i := range files {
		f := m.create(root, fmt.Sprintf("f%05d", i))
		for off := 0; off < size; off += maxPiece {
			m.write(f, int64(off), noise(uint64(i*10000+off/maxPiece), min(maxPiece, size-off)))
		}
		check(t, f.Close())
	}
	m.flush()
	return time.Since(start)
}

// TestRequests counts what the goals of the owner are about: far fewer requests
// than files, and no waste for large ones.
func TestRequests(t *testing.T) {
	big := 64 << 20 / slow
	if *large {
		big = 1 << 30
	}
	for _, c := range []struct {
		files, size    int
		packs, commits int64
	}{
		{1000, 5 << 10, 2, 3},
		{10_000 / slow, 1 << 10, 3, 4},
		{1, big, int64(big/(pack.TargetSize-MaxChunk/4) + 2), 2},
	} {
		t.Run(fmt.Sprintf("%dx%d", c.files, c.size), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newStore(t)
				b.latency = 450 * time.Millisecond
				m := newMachine(t, b, nil)
				if c.size > 1<<30-1 {
					m.mem.set(func() { m.mem.maxBytes = 2 << 30 })
				}
				defer m.stop()
				b.packs.Store(0)
				b.commits.Store(0)
				b.reads.Store(0)
				d := load(t, m, c.files, c.size)
				packs, commits, reads := b.packs.Load(), b.commits.Load(), b.reads.Load()
				t.Logf("%d packs, %d commits, %d reads, %.2f times the payload, %v", packs, commits, reads,
					float64(b.packBytes.Load()+b.logBytes.Load())/float64(c.files*c.size), d)
				if packs > c.packs || commits > c.commits || reads > 1 {
					t.Errorf("want at most %d packs and %d commits", c.packs, c.commits)
				}
				m.noEvents()
			})
		})
	}
}

// TestTrickle saves a small file every 100 ms for ten minutes. The interval
// bounds the requests.
func TestTrickle(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		b := newStore(t)
		b.latency = 20 * time.Millisecond
		m := newMachine(t, b, nil)
		defer m.stop()
		for i := range 6000 / slow {
			m.save(root, fmt.Sprint(i), []byte("something"))
			time.Sleep(100 * time.Millisecond)
		}
		m.flush()
		t.Logf("%d packs, %d commits in %d s", b.packs.Load(), b.commits.Load(), 600/slow)
		if b.packs.Load() > 0 || b.commits.Load() > 610 {
			t.Error("too many requests")
		}
	})
}

func TestThroughput(t *testing.T) {
	heavy(t)
	for _, latency := range []time.Duration{20 * time.Millisecond, 450 * time.Millisecond} {
		for _, rate := range []float64{50 << 20, 0} {
			for _, c := range []struct{ files, size int }{{5000 / slow, 5 << 10}, {1, 48 << 20 / slow}} {
				t.Run(fmt.Sprintf("%v/%.0f/%dx%d", latency, rate, c.files, c.size), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						b := newStore(t)
						b.latency, b.rate = latency, rate
						m := newMachine(t, b, nil)
						defer m.stop()
						d := load(t, m, c.files, c.size)
						total := float64(c.files * c.size)
						t.Logf("%v, %.0f files/s, %.1f MiB/s, at most %d uploads at once", d, float64(c.files)/d.Seconds(), total/d.Seconds()/(1<<20), b.mostInFlight.Load())
						limit := 10*latency + 2*time.Second
						if rate > 0 {
							limit += time.Duration(total / rate * float64(time.Second))
						}
						if d > limit {
							t.Errorf("took %v, want at most %v", d, limit)
						}
					})
				})
			}
		}
	}
}

// TestOutage is a day without a network: saving goes on until the WAL is full,
// then fails with a clear error, and everything arrives in the end.
func TestOutage(t *testing.T) {
	heavy(t)
	synctest.Test(t, func(t *testing.T) {
		b := newStore(t)
		m := newMachine(t, b, nil)
		defer m.stop()
		m.mem.set(func() { m.mem.maxBytes = 80 << 20 })
		m.save(root, "before", []byte("x"))
		m.flush()
		b.down.Store(true)
		saved := 0
		var full error
		for i := range 200 {
			f, err := m.in.Create(bg, root, fmt.Sprint(i), 0o644, 1)
			if err == nil {
				_, err = f.WriteAt(bg, noise(uint64(i), 1<<20), 0, 2)
				check(t, f.Close())
			}
			if err != nil {
				full = err
				break
			}
			saved++
			time.Sleep(time.Minute)
		}
		wantErr(t, full, ErrFull)
		if !errors.Is(full, errDown) {
			t.Errorf("%v does not say why", full)
		}
		if saved < 40 {
			t.Errorf("only %d files were saved", saved)
		}
		ctx, cancel := context.WithCancel(bg)
		time.AfterFunc(time.Second, cancel)
		_, err := m.open(root, "before").WriteAt(ctx, make([]byte, 1<<20), 0, 1)
		wantErr(t, err, context.Canceled)
		if st := m.in.Stats(); st.LastErr == nil || st.Pending == 0 {
			t.Errorf("%+v", st)
		}
		// What was saved can be read and deleted, which makes room without a network.
		if !bytes.Equal(m.readFile(m.open(root, "7")), noise(7, 1<<20)) {
			t.Error("wrong bytes")
		}
		time.Sleep(20 * time.Hour)
		want := m.seen()
		b.down.Store(false)
		m.flush()
		if s := diff(logTree(t, b), want); s != "" {
			t.Fatal(s)
		}
		m.noEvents()
	})
}

// TestOutageRestart restarts in the outage, once the network is back for a
// moment.
func TestOutageRestart(t *testing.T) {
	heavy(t)
	synctest.Test(t, func(t *testing.T) {
		b := newStore(t)
		m := newMachine(t, b, nil)
		defer m.stop()
		for round := range 3 {
			b.down.Store(true)
			for i := range 20 {
				m.save(root, fmt.Sprintf("%d-%d", round, i), noise(uint64(i), 30_000*i))
			}
			time.Sleep(3 * time.Hour)
			b.down.Store(false)
			if round%2 == 0 {
				m.restart()
			}
		}
		want := m.seen()
		start := time.Now()
		m.flush()
		if d := time.Since(start); d > 3*time.Minute {
			t.Errorf("took %v to go on", d)
		}
		if s := diff(logTree(t, b), want); s != "" {
			t.Fatal(s)
		}
		m.noEvents()
	})
}

// TestDeleteOffline fills the WAL again and again with files that are deleted.
// They must not need the network to go.
func TestDeleteOffline(t *testing.T) {
	heavy(t)
	synctest.Test(t, func(t *testing.T) {
		b := newStore(t)
		m := newMachine(t, b, nil)
		defer m.stop()
		m.mem.set(func() { m.mem.maxBytes = 80 << 20 })
		b.down.Store(true)
		for i := range 300 / slow {
			f := m.create(root, "tmp")
			m.write(f, 0, noise(uint64(i), 1<<20))
			check(t, m.in.Remove(bg, root, "tmp", false))
			_, err := f.WriteAt(bg, []byte("x"), 0, 1)
			wantErr(t, err, ErrRemoved)
			_, _, _, err = f.ReadAt(make([]byte, 1), 0)
			wantErr(t, err, ErrRemoved)
			check(t, f.Close())
		}
		b.down.Store(false)
		m.flush()
		if s := logTree(t, b); len(s) > 0 {
			t.Errorf("left over: %v", s)
		}
	})
}

// TestPressure has a WAL that is much smaller than what is written to one file
// that stays open.
func TestPressure(t *testing.T) {
	heavy(t)
	synctest.Test(t, func(t *testing.T) {
		b := newStore(t)
		b.latency, b.rate = 50*time.Millisecond, 100<<20
		m := newMachine(t, b, func(c *Config) { c.FlushBytes = 1 << 40; c.MaxAge = time.Hour })
		defer m.stop()
		m.mem.set(func() { m.mem.maxBytes = 72 << 20 / min(slow, 2) })
		f := m.create(root, "f")
		const size = 120 / slow
		for i := range size {
			m.write(f, int64(i)<<20, noise(uint64(i), 1<<20))
		}
		check(t, f.Close())
		m.flush()
		_, files := logFiles(t, b)
		for i := range size {
			if !bytes.Equal(files["f"][i<<20:][:1<<20], noise(uint64(i), 1<<20)) {
				t.Fatal("wrong bytes")
			}
		}
		if sent := b.packBytes.Load(); sent > size<<20*5/4 {
			t.Errorf("sent %d MiB for %d", sent>>20, size)
		}
	})
}

// TestDiskSyncFails: the WAL refuses everything after a failed sync, and that
// must be plain to see. Pending changes wait for the next Open.
func TestDiskSyncFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newStore(t)
		m := newMachine(t, b, nil)
		defer m.stop()
		f := m.create(root, "f")
		m.write(f, 0, []byte("data"))
		m.mem.set(func() { m.mem.syncErr = wal.ErrSyncFailed })
		wantErr(t, f.Sync(bg), wal.ErrSyncFailed)
		_, err := f.WriteAt(bg, []byte("more"), 0, 1)
		wantErr(t, err, wal.ErrSyncFailed)
		check(t, f.Close())
		time.Sleep(time.Minute)
		wantErr(t, m.in.Stats().WALErr, wal.ErrSyncFailed)
		if b.commits.Load() > 0 {
			t.Fatal("committed although the intent is not on disk")
		}
		m.crash()
		m.mem.syncErr = nil
		check(t, m.start(&gate{}))
		m.flush()
		if s := diff(logTree(t, b), m.seen()); s != "" || len(m.seen()) != 1 {
			t.Fatal(s)
		}
	})
}

// TestStop has a State that needs repair. The upload stops, saving goes on, and
// Resume or a restart continues.
func TestStop(t *testing.T) {
	t.Parallel()
	broken := errors.New("test: state is damaged")
	for name, c := range map[string]struct {
		set   func(*testState)
		err   error
		reset func(*testState)
	}{
		"view":  {func(s *testState) { s.fail = broken }, broken, func(s *testState) { s.fail = nil }},
		"apply": {func(s *testState) { s.refuse = metalog.ErrForked }, metalog.ErrForked, func(s *testState) { s.refuse = nil }},
		"needs checkpoint": {
			func(s *testState) { s.refuse = metalog.ErrNeedCheckpoint }, metalog.ErrNeedCheckpoint,
			func(s *testState) { s.refuse = nil },
		},
	} {
		for _, restart := range []bool{false, true} {
			t.Run(fmt.Sprint(name, restart), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					b := newStore(t)
					m := newMachine(t, b, func(c *Config) {
						c.Fatal = func(err error) bool { return errors.Is(err, broken) }
					})
					defer m.stop()
					m.save(root, "first", noise(1, 100_000))
					m.st.set(func() { c.set(m.st) })
					time.Sleep(time.Minute)
					err := m.in.Flush(bg)
					wantErr(t, err, ErrStopped)
					wantErr(t, err, c.err)
					wantErr(t, m.in.Stats().Stopped, c.err)
					n := b.commits.Load()
					time.Sleep(time.Hour)
					if b.commits.Load() > n+1 {
						t.Error("goes on although it has stopped")
					}
					m.st.set(func() { c.reset(m.st) })
					m.save(root, "second", []byte("x"))
					if restart {
						m.restart()
					} else {
						m.in.Resume()
						time.Sleep(time.Minute)
					}
					m.flush()
					if s := diff(logTree(t, b), m.seen()); s != "" || len(m.seen()) != 2 {
						t.Fatal(s)
					}
					m.noEvents()
				})
			})
		}
	}
}

// TestClose ends the process at different moments of an upload. Close must not
// wait for the network, and nothing may be lost.
func TestClose(t *testing.T) {
	heavy(t)
	for _, after := range []time.Duration{0, 60 * time.Millisecond, time.Second, 3 * time.Second, 8 * time.Second} {
		t.Run(after.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newStore(t)
				b.latency = 2 * time.Second
				m := newMachine(t, b, nil)
				defer m.stop()
				for i := range 5 {
					m.save(root, fmt.Sprint(i), noise(uint64(i), 1<<(4*i+6)))
				}
				want := m.seen()
				time.Sleep(after)
				start := time.Now()
				check(t, m.in.Close())
				if d := time.Since(start); d > 0 {
					t.Errorf("Close took %v", d)
				}
				_, err := m.in.Mkdir(bg, root, "d", 0o755, 1)
				wantErr(t, err, ErrClosed)
				wantErr(t, m.in.Close(), ErrClosed)
				wantErr(t, m.in.Flush(bg), ErrClosed)
				m.in = nil
				m.stop()
				check(t, m.start(&gate{}))
				m.flush()
				if s := diff(logTree(t, b), want); s != "" {
					t.Fatal(s)
				}
				m.noEvents()
			})
		})
	}
}

// slowReader is a store that goes on reading a body after its Put has returned,
// as HTTP clients may.
type slowReader struct {
	store.Backend
	left chan io.Reader
}

func (s *slowReader) Put(ctx context.Context, _ string, r io.Reader, _ int64) error {
	select {
	case s.left <- r:
	default:
	}
	return errDown
}

func TestBodyIsDetached(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &slowReader{left: make(chan io.Reader, 1)}
		m := newMachine(t, newStore(t), func(c *Config) { s.Backend, c.Backend = c.Backend, s })
		defer m.stop()
		m.save(root, "f", noise(1, 1<<20))
		time.Sleep(10 * time.Second)
		if n, err := (<-s.left).Read(make([]byte, 100)); n > 0 || err == nil {
			t.Fatalf("read %d bytes of a buffer that may be in use again", n)
		}
	})
}

// TestBounds watches memory and goroutines while much more is uploaded than fits
// into the builders.
func TestBounds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newStore(t)
		b.latency, b.rate = 200*time.Millisecond, 30<<20
		m := newMachine(t, b, nil)
		defer m.stop()
		m.mem.set(func() { m.mem.maxBytes = 96 << 20 })
		before := runtime.NumGoroutine()
		var most uint64
		goroutines := 0
		for i := range 40 / slow {
			f := m.create(root, fmt.Sprint(i))
			for j := range 8 {
				m.write(f, int64(j)<<20, noise(uint64(i*8+j), 1<<20))
			}
			check(t, f.Close())
			if i%5 == 0 {
				runtime.GC()
				var s runtime.MemStats
				runtime.ReadMemStats(&s)
				held := uint64(m.mem.Stats().UsedBytes + b.packBytes.Load()) // by the test
				most = max(most, s.HeapAlloc-min(held, s.HeapAlloc))
				goroutines = max(goroutines, runtime.NumGoroutine()-before)
			}
		}
		m.flush()
		t.Logf("at most %d MiB besides WAL and store, %d more goroutines, %d uploads at once", most>>20, goroutines, b.mostInFlight.Load())
		if b.mostInFlight.Load() > 5 || goroutines > 20 {
			t.Error("too much at once")
		}
		if most > 250<<20 {
			t.Errorf("%d MiB of memory", most>>20)
		}
	})
}
