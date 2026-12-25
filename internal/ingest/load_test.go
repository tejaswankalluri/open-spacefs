package ingest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// TestSaveChain saves one file a thousand times, as an editor does (new file,
// rename), while a commit waits for the network. The time must not grow with
// anything but the number of saves.
func TestSaveChain(t *testing.T) {
	for _, known := range []bool{false, true} { // whether the file is in the log
		t.Run(fmt.Sprint("known ", known), func(t *testing.T) {
			n := 1000 / slow
			b := newStore(t)
			m := newMachine(t, b, func(c *Config) { c.Interval, c.Linger = 50*time.Millisecond, time.Millisecond })
			defer m.stop()
			if known {
				m.save(root, "doc", []byte("version 0"))
				m.flush()
			}
			b.down.Store(true)
			m.save(root, "other", []byte("x"))
			for !m.in.isOpen() {
				time.Sleep(time.Millisecond)
			}
			start := time.Now()
			within(t, 10*time.Second, "saving", func() {
				for i := range n {
					m.save(root, "doc.tmp", []byte(fmt.Sprint("version ", i)))
					check(t, m.in.Rename(bg, root, "doc.tmp", root, "doc"))
				}
			})
			if p := m.in.Stats().Pending; !known && p > 10 {
				t.Errorf("%d changes are pending, but only the last save counts", p)
			}
			b.down.Store(false)
			m.in.Resume()
			within(t, 10*time.Second, "Flush", m.flush)
			t.Logf("%d saves: %v", n, time.Since(start))
			if _, files := logFiles(t, b); len(files) != 2 || string(files["doc"]) != fmt.Sprint("version ", n-1) {
				t.Errorf("%d files, doc %q", len(files), files["doc"])
			}
			m.noEvents()
		})
	}
}

// TestCredit counts the requests of a slow trickle, which object storage charges
// for.
func TestCredit(t *testing.T) {
	requests := func(b *netStore) int64 { return b.commits.Load() + b.packs.Load() }
	trickle := func(size, least, most int64) func(t *testing.T) {
		return func(t *testing.T) {
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				b.latency = 450 * time.Millisecond
				start := requests(b)
				for i := range 600 {
					m.save(root, fmt.Sprint(i), noise(uint64(i), int(size)))
					time.Sleep(time.Second)
				}
				n := requests(b) - start
				t.Logf("%d commits, %d packs in 10 minutes", b.commits.Load(), b.packs.Load())
				if n < least || n > most {
					t.Errorf("%d requests, want %d to %d", n, least, most)
				}
				m.flush()
			})
		}
	}
	t.Run("trickle", trickle(10, 75, 82))
	t.Run("trickle with packs", trickle(100<<10, 75, 84))
	t.Run("single save", func(t *testing.T) {
		bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
			b.latency = 100 * time.Millisecond // without, the log makes many segments of a commit
			for i := range 60 {                // more than the credit
				m.save(root, fmt.Sprint(i), []byte("x"))
				time.Sleep(time.Second)
			}
			m.flush()
			for i := range 10 {
				time.Sleep(time.Minute)
				before := b.commits.Load()
				m.save(root, fmt.Sprint("late ", i), []byte("x"))
				time.Sleep(200 * time.Millisecond)
				if b.commits.Load() != before+1 {
					t.Error("a save after a quiet time waits")
				}
			}
		})
	})
	t.Run("flush", func(t *testing.T) {
		bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
			for i := range 100 {
				start := time.Now()
				m.save(root, fmt.Sprint(i), noise(uint64(i), 100<<10))
				time.Sleep(10 * time.Millisecond)
				m.flush()
				if d := time.Since(start); d > 100*time.Millisecond {
					t.Fatalf("flush %d takes %v", i, d)
				}
			}
		})
	})
	for _, early := range []bool{false, true} { // before the outcome is known
		t.Run(fmt.Sprint("crash loop, early ", early), func(t *testing.T) {
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				b.latency = 100 * time.Millisecond
				// The log may take the first transaction of a commit before the others are
				// there; how often depends on the speed of this machine. The others need a
				// request of their own then, and if the process ends before that, the next one
				// makes it, without credit. So there are three counts: commits, the requests of
				// a next process, and those that have no such reason.
				var mu sync.Mutex
				var last metalog.TxnID
				var again bool
				size := map[[16]byte]int{} // transactions of the commit; a stream has one
				commits, resent, wrong := map[[16]byte]bool{}, 0, 0
				m.onSubmit = func(r *metalog.Request) {
					mu.Lock()
					defer mu.Unlock()
					last, again = r.ID, r.Resubmit
					if !r.Resubmit {
						size[r.ID.Stream]++
						if early {
							time.AfterFunc(50*time.Millisecond, m.gate.kill)
						}
					}
				}
				b.onPut = func(string) {
					mu.Lock()
					defer mu.Unlock()
					switch {
					case !again:
						commits[last.Stream] = true
					case size[last.Stream] > 1:
						resent++
					default:
						wrong++
					}
				}
				start := time.Now()
				for i := range 200 {
					m.save(root, fmt.Sprint(i), []byte("x"))
					time.Sleep(3 * time.Second)
					m.restart()
				}
				mu.Lock()
				defer mu.Unlock()
				most := 20 + int(time.Since(start)/(10*time.Second))
				t.Logf("%d commits in %v, %d requests, %d of them for the rest of a commit after a restart",
					len(commits), time.Since(start), b.commits.Load(), resent)
				if len(commits) > most || resent > len(commits) || wrong > 0 {
					t.Errorf("%d commits, want at most %d; %d requests after a restart for a commit that was complete",
						len(commits), most, wrong)
				}
			})
		})
	}
	t.Run("clock", func(t *testing.T) {
		now := time.Unix(1e9, 0)
		c := credit{size: 20, every: 10 * time.Second}
		c.restore(now.Add(1000*time.Hour).UnixNano(), now)
		if d := c.wait(now); d > 20*time.Second {
			t.Errorf("a clock that was wrong costs %v", d)
		}

		// It is set back while the process runs.
		for range 30 {
			c.take(now.Add(time.Hour))
		}
		if d := c.wait(now); d != 20*time.Second {
			t.Errorf("wait %v", d)
		}
		c.take(now)
		if d := c.wait(now); d != 20*time.Second {
			t.Errorf("wait %v", d)
		}
	})
	t.Run("segments", func(t *testing.T) {
		// Commits as soon as there is credit, each with a pack and in several
		// segments. In the long run all of that is paid for.
		now := time.Unix(1e9, 0)
		start := now
		c := credit{size: 20, every: 10 * time.Second}
		used := 0
		for i := range 1000 {
			now = now.Add(c.wait(now))
			c.take(now)
			c.take(now)
			c.takeMore(i%7, now)
			used += 2 + i%7
		}
		now = now.Add(c.wait(now))
		if most := 20 + int(now.Sub(start)/c.every); used > most {
			t.Errorf("%d requests, want at most %d", used, most)
		}
		// What does not wait for credit owes no more than before.
		now = now.Add(time.Hour)
		c.takeMore(3, now)
		for range 100 {
			c.take(now)
		}
		if d := c.wait(now); d != 20*time.Second {
			t.Errorf("wait %v", d)
		}
	})
}

// TestCreditStuck: something never gets to the log. Everything else must not use
// more requests than usual because of that.
func TestCreditStuck(t *testing.T) {
	// trickle saves a small file every second, for 10 minutes.
	trickle := func(t *testing.T, b *netStore, m *machine) {
		t.Helper()
		before := b.commits.Load() + b.packs.Load()
		for i := range 600 {
			m.save(root, fmt.Sprint(i), []byte("x"))
			time.Sleep(time.Second)
		}
		// The log can write a commit as several segments, more of them on a busy machine.
		// What that takes beyond the credit is paid back later.
		debt := int64(m.in.credit.wait(time.Now()) / m.in.credit.every)
		if n := b.commits.Load() + b.packs.Load() - before; n < 50 || n-debt > 82 {
			t.Errorf("%d requests in 10 minutes, and %d are not paid back yet", n, debt)
		}
		for _, e := range m.takeEvents() {
			if e.Kind != Parked && e.Kind != Delayed {
				t.Errorf("%+v", e)
			}
		}
	}
	block := func(m *machine, size int) {
		m.save(root, "bad", noise(1, 300<<10))
		m.flush()
		m.reader.fail.Store(true)
		f := m.open(root, "bad")
		m.write(f, 100, []byte("x")) // needs the old content
		m.write(f, 400<<10, noise(2, size))
		check(m.t, f.Close())
	}
	t.Run("flush", func(t *testing.T) {
		bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
			block(m, 1)
			done := make(chan error, 1)
			go func() { done <- m.in.Flush(bg) }()
			trickle(t, b, m)
			m.reader.fail.Store(false)
			check(t, <-done)
		})
	})
	t.Run("nearly full", func(t *testing.T) {
		bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
			m.mem.set(func() { m.mem.maxPayload, m.mem.maxBytes = 1<<20, 16<<20 })
			m.restart()
			block(m, 11<<20)
			if st := m.in.Stats().WAL; st.LiveBytes < 14<<20/4*3 {
				t.Fatalf("%+v", st)
			}
			time.Sleep(10 * time.Minute) // until it is reported
			trickle(t, b, m)
			m.reader.fail.Store(false)
			m.flush()
		})
	})
	t.Run("set aside", func(t *testing.T) {
		bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
			m.mem.set(func() { m.mem.maxPayload, m.mem.maxBytes = 1<<20, 16<<20 })
			m.restart()
			b.down.Store(true)
			m.save(root, "bad", noise(1, 11<<20))
			m.crash()
			b.down.Store(false)
			spoil(t, m, func(r *memRec) bool { return r.Type == recCreate })
			check(t, m.start(&gate{}))
			trickle(t, b, m)
		})
	})
}

// TestFlushLatency: a pack that is not full must not wait for the interval if
// someone waits for it.
func TestFlushLatency(t *testing.T) {
	for _, size := range []int{5 << 10, 100 << 10, 1 << 20} {
		for _, later := range []time.Duration{0, 60 * time.Millisecond, 300 * time.Millisecond} {
			bubble(t, func(c *Config) { c.Interval = 10 * time.Second }, func(t *testing.T, b *netStore, m *machine) {
				b.latency = 450 * time.Millisecond
				for i := range 4 {
					m.save(root, fmt.Sprint(i), noise(uint64(i), size))
					time.Sleep(later)
					start := time.Now()
					m.flush()
					if d := time.Since(start); d > 1500*time.Millisecond { // a pack, and a segment or two
						t.Errorf("%d bytes, %v later, flush %d: %v", size, later, i, d)
					}
				}
			})
		}
	}
}

// TestMemory measures what pending changes cost. The package doc has the figures. The
// limits are higher, as the result differs by a third from one process to the next.
func TestMemory(t *testing.T) {
	if slow > 1 {
		t.Skip("the race detector needs memory too")
	}
	heap := func() int64 {
		runtime.GC()
		var s runtime.MemStats
		runtime.ReadMemStats(&s)
		return int64(s.HeapAlloc)
	}
	measure := func(n int, most int64, save func(m *machine)) {
		b := newStore(t)
		m := newMachine(t, b, nil)
		defer func() { m.stop() }()
		b.down.Store(true)
		save(m)
		var all []int64 // it varies, as other goroutines are at work
		for range 5 {
			m.crash()
			before := heap()
			check(t, m.start(&gate{}))
			all = append(all, (heap()-before)/int64(n))
		}
		slices.Sort(all)
		each := all[len(all)/2]
		t.Logf("%d bytes for each of %d", all, n)
		if each > most {
			t.Errorf("want less than %d", most)
		}
		b.down.Store(false)
		m.flush()
	}
	files, writes := 10_000/scale(), 40_000/scale()
	measure(files, 2500, func(m *machine) {
		for i := range files {
			m.save(root, fmt.Sprint(i), []byte("tiny"))
		}
	})
	measure(writes, 150, func(m *machine) {
		f := m.create(root, "f")
		for i := range writes {
			m.write(f, int64(i)*6, []byte("tiny"))
		}
	})
}

// TestFullVariants fills a WAL to the last byte in several ways, and then the
// store is back.
func TestFullVariants(t *testing.T) {
	type world struct {
		m     *machine
		files []*File
	}
	fill := map[string]func(w *world, i int) error{
		"attributes of one folder": func(w *world, i int) error {
			mode := uint32(i % 0o777)
			return w.m.in.SetAttr(bg, w.m.lookup(root, "dir").Ino, &mode, nil)
		},
		"tiny writes to one open file": func(w *world, i int) error {
			_, err := w.files[0].WriteAt(bg, []byte("0123456789"), int64(i)*20, 1)
			return err
		},
		"truncates of open files": func(w *world, i int) error {
			return w.files[i%len(w.files)].Truncate(bg, int64(i*7%5000), 1)
		},
		"editor saves": func(w *world, i int) error {
			f, err := w.m.in.Create(bg, root, "tmp", 0o644, 1)
			if errors.Is(err, ErrExist) {
				return w.m.in.Remove(bg, root, "tmp", false)
			} else if err != nil {
				return err
			}
			defer f.Close()
			if _, err = f.WriteAt(bg, noise(uint64(i), 3000), 0, 1); err != nil {
				return err
			}
			return w.m.in.Rename(bg, root, "tmp", root, "open0")
		},
		"big content in open files": func(w *world, i int) error {
			_, err := w.files[i%len(w.files)].WriteAt(bg, noise(uint64(i), 30_000), int64(i%7)*20_000, 1)
			return err
		},
		"mkdir rmdir": func(w *world, i int) error {
			dir := w.m.lookup(root, "dir").Ino
			if _, err := w.m.in.Mkdir(bg, dir, "x", 0o755, 1); err != nil {
				return err
			}
			return w.m.in.Remove(bg, dir, "x", true)
		},
	}
	for name, fn := range fill {
		for _, restart := range []bool{false, true} {
			t.Run(fmt.Sprint(name, ", restart ", restart), func(t *testing.T) {
				heavy(t)
				b := newStore(t)
				o := wal.Options{SegmentSize: 128 << 10, MaxBytes: 1 << 20}
				m := diskMachine(t, b, t.TempDir(), o, &gate{}, func(c *Config) { c.FullWait = time.Second })
				defer m.stop()
				w := &world{m: m}
				m.mkdir(root, "dir")
				for i := range 6 {
					f := m.create(root, fmt.Sprint("open", i))
					m.write(f, 0, noise(uint64(i), 20_000))
					w.files = append(w.files, f)
				}
				m.flush()
				b.down.Store(true)
				n := 0
				for ; n < 20_000; n++ {
					if err := fn(w, n); err != nil {
						wantErr(t, err, ErrFull)
						break
					}
				}
				used, want := m.wal.Stats(), m.seen()
				if restart {
					m.crash()
					b.down.Store(false)
					check(t, m.start(&gate{}))
				}
				b.down.Store(false)
				m.in.Resume()
				ctx, cancel := context.WithTimeout(bg, 25*time.Second)
				defer cancel()
				if err := m.in.Flush(ctx); err != nil {
					t.Fatalf("%d changes, WAL %+v: %v, now %+v", n, used, err, m.in.Stats())
				}
				t.Logf("%d changes, %d records, %d of %d bytes", n, used.LiveRecords, used.UsedBytes, used.MaxBytes)
				if s := diff(logTree(t, b), want); s != "" {
					t.Error(s)
				}
			})
		}
	}
}

// TestCloseAnytime has several goroutines that save while the process is closed at
// any moment, on a real disk. All that was acknowledged must arrive.
func TestCloseAnytime(t *testing.T) {
	heavy(t)
	b := newStore(t)
	b.latency = 3 * time.Millisecond
	m := diskMachine(t, b, t.TempDir(), wal.Options{SegmentSize: 1 << 20, MaxBytes: 16 << 20}, &gate{}, func(c *Config) {
		c.Interval, c.Linger, c.MaxAge = 10*time.Millisecond, time.Millisecond, 20*time.Millisecond
		c.InlineBytes, c.CreditEvery = 5000, -1
	})
	defer m.stop()
	want := map[string][]byte{}
	var mu sync.Mutex
	for round := range 10 {
		var wg sync.WaitGroup
		for k := range 4 {
			wg.Go(func() {
				r := rand.New(rand.NewPCG(uint64(round), uint64(k)))
				for {
					name := fmt.Sprintf("%d-%d", k, r.IntN(8))
					data := noise(r.Uint64(), 1+r.IntN(1+r.IntN(700_000)))
					f, err := m.in.Create(bg, root, "tmp"+name, 0o644, 1)
					if errors.Is(err, ErrExist) {
						if err = m.in.Remove(bg, root, "tmp"+name, false); err == nil {
							continue
						}
					}
					if err == nil {
						_, err = f.WriteAt(bg, data, 0, 1)
						_ = f.Close()
					}
					if err == nil {
						if err = m.in.Rename(bg, root, "tmp"+name, root, name); err == nil {
							mu.Lock()
							want[name] = data
							mu.Unlock()
						}
					}
					if err != nil {
						if !errors.Is(err, ErrClosed) {
							t.Error(err)
						}
						return
					}
				}
			})
		}
		time.Sleep(time.Duration(rand.IntN(60)) * time.Millisecond)
		start := time.Now()
		check(t, m.in.Close())
		if d := time.Since(start); d > 5*time.Second {
			t.Errorf("Close takes %v", d)
		}
		wg.Wait()
		m.in = nil
		m.stop()
		check(t, m.start(&gate{}))
	}
	m.flush()
	_, files := logFiles(t, b)
	for name, data := range want {
		if !bytes.Equal(files[name], data) {
			t.Errorf("%s: %d bytes, want %d", name, len(files[name]), len(data))
		}
	}
	m.noEvents()
}

// TestReadWhileCommitting has readers of files that are written and committed all
// the time, and changed by others. Each must see a whole write.
func TestReadWhileCommitting(t *testing.T) {
	heavy(t)
	b := newStore(t)
	b.latency = 2 * time.Millisecond
	m := newMachine(t, b, func(c *Config) {
		c.Interval, c.Linger, c.MaxAge = 3*time.Millisecond, time.Millisecond, 5*time.Millisecond
		c.InlineBytes, c.CreditEvery = 3000, -1
	})
	defer m.stop()
	var stop atomic.Bool
	var wg sync.WaitGroup
	o := newOther(t, b)
	for k, size := range []int{1000, 40_000, 400_000} {
		f := m.create(root, fmt.Sprint("f", k))
		m.write(f, 0, bytes.Repeat([]byte{1}, size))
		wg.Go(func() {
			for i := 2; !stop.Load(); i++ {
				if _, err := f.WriteAt(bg, bytes.Repeat([]byte{byte(i)}, size), 0, 1); err != nil {
					t.Error(err)
					return
				}
			}
		})
		for range 2 {
			wg.Go(func() {
				for !stop.Load() {
					if p := m.readFile(f); len(p) != size || !bytes.Equal(p, bytes.Repeat(p[:1], size)) {
						t.Error("torn read")
						return
					}
				}
			})
		}
	}
	for i := range 8 {
		time.Sleep(150 * time.Millisecond)
		// Conflicts move the content to a copy meanwhile.
		check(t, o.log.CatchUp(bg))
		var ino uint64
		name := fmt.Sprint("f", i%3)
		_ = o.st.View(bg, func(v metalog.View) (err error) { ino, err = v.Child(root, name); return err })
		if ino != 0 {
			o.edit(o.at(name), "theirs")
		}
	}
	stop.Store(true)
	wg.Wait()
}

// TestBoundaries has edits on and next to the ends of the old chunks. The content
// has to be right, and cut as if all of it was cut at once.
func TestBoundaries(t *testing.T) {
	heavy(t)
	synctest.Test(t, func(t *testing.T) {
		for seed := range uint64(4 / scale()) {
			r := rand.New(rand.NewPCG(seed, 99))
			m := newMachine(t, newStore(t), nil)
			m.mem.set(func() { m.mem.maxPayload = 64 << 20 })
			old := metalog.Content{}
			l := &lay{m: m}
			l.write(t, 0, noise(seed, 3<<20+r.IntN(9<<20)))
			if seed%2 == 0 { // runs of zeros, and repeated blocks
				l.write(t, r.Int64N(l.size), make([]byte, 6<<20))
				l.write(t, r.Int64N(l.size), bytes.Repeat(noise(5, 4096), 700))
			}
			for range 5 {
				before := bytes.Clone(l.want)
				p, err := m.in.prepare(bg, 1, &old, &l.layer)
				check(t, err)
				if p.isRaw {
					if !bytes.Equal(p.raw, before) {
						t.Fatal("small: wrong bytes")
					}
					break
				}
				m.in.data.flush()
				for o := range p.packs {
					<-o.stored
				}
				if !bytes.Equal(content(t, m.reader, &p.content), before) {
					t.Fatalf("seed %d: wrong bytes", seed)
				}
				cuts, err := mustChunker().Split(before)
				check(t, err)
				var got, want []int64
				for _, c := range p.content.Chunks {
					got = append(got, c.Len)
				}
				for _, c := range cuts {
					want = append(want, int64(len(c.Data)))
				}
				if !slices.Equal(got, want) && len(before) <= resyncLimit {
					t.Fatalf("seed %d: %v, want %v", seed, got, want)
				}
				commitPacks(t, m, p)
				old = p.content
				bounds := []int64{0}
				for _, c := range old.Chunks {
					bounds = append(bounds, bounds[len(bounds)-1]+c.Len)
				}
				size := int64(len(before))
				l = &lay{m: m, want: before, layer: layer{cut: size, size: size}}
				for range 1 + r.IntN(5) {
					at := max(0, bounds[r.IntN(len(bounds))]+int64(r.IntN(3)-1))
					switch r.IntN(6) {
					case 0:
						l.truncate(at)
					case 1:
						l.truncate(l.size + int64(r.IntN(9<<20)))
					case 2:
						l.write(t, l.size+int64(r.IntN(3))*int64(r.IntN(5<<20)), noise(r.Uint64(), 1+r.IntN(3)))
					case 3: // up to exactly a boundary
						if n := int64(1 + r.IntN(100)); at > n {
							l.write(t, at-n, noise(r.Uint64(), int(n)))
						}
					case 4: // the same bytes again
						if at < l.size {
							n := min(l.size-at, 1+r.Int64N(1<<20))
							l.write(t, at, bytes.Clone(l.want[at:at+n]))
						}
					default:
						l.write(t, at, noise(r.Uint64(), 1+r.IntN(3)))
					}
				}
				if l.size == 0 {
					break
				}
			}
			m.stop()
		}
	})
}

// TestJustAbove makes the limits of the WAL smaller, but not below what it holds.
// What Open accepts must get to the log.
func TestJustAbove(t *testing.T) {
	refused, sent := 0, 0
	try := func(t *testing.T, files, size int, limit func(w *memWAL, live wal.Stats)) {
		t.Helper()
		bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
			m.mem.set(func() { m.mem.maxPayload, m.mem.maxBytes = 1<<20, 64<<20 })
			m.restart()
			b.down.Store(true)
			for i := range files {
				m.save(root, fmt.Sprint(i), noise(uint64(i), size))
			}
			want := m.seen()
			m.crash()
			live := m.mem.Stats()
			m.mem.set(func() { limit(m.mem, live) })
			b.down.Store(false)
			if err := m.start(&gate{}); err != nil {
				wantErr(t, err, ErrSmallWAL)
				refused++
				return
			}
			sent++
			if m.mem.maxBytes-live.LiveBytes < m.mem.maxPayload {
				t.Error("there is no room for the largest intent")
			}
			time.Sleep(time.Hour)
			if st := m.in.Stats(); st.Pending > 0 {
				t.Errorf("after an hour: %+v", st)
			} else if s := diff(logTree(t, b), want); s != "" {
				t.Error(s)
			}
		})
	}
	for _, size := range []int{30_000, 1 << 19} {
		for _, percent := range []int64{100, 101, 110, 150} {
			t.Run(fmt.Sprintf("files of %d, %d percent", size, percent), func(t *testing.T) {
				try(t, 6<<20/size, size, func(w *memWAL, live wal.Stats) { w.maxBytes = live.LiveBytes * percent / 100 })
			})
		}
	}
	for _, more := range []int{0, 1, 3, 7, 8, 9, 12, 50} {
		t.Run(fmt.Sprint(more, " more records"), func(t *testing.T) {
			try(t, 100, 1, func(w *memWAL, live wal.Stats) { w.maxRecords = live.LiveRecords + more })
		})
	}
	for _, percent := range []int64{101, 105, 110, 140} {
		t.Run(fmt.Sprintf("on disk, %d percent", percent), func(t *testing.T) {
			b := newStore(t)
			dir, opts := t.TempDir(), wal.Options{SegmentSize: 1 << 20, MaxBytes: 64 << 20}
			m := diskMachine(t, b, dir, opts, &gate{})
			b.down.Store(true)
			for i := range 20 {
				m.save(root, fmt.Sprint(i), noise(uint64(i), 1<<19))
			}
			want, live := m.seen(), m.wal.Stats().LiveBytes
			m.crash()
			check(t, m.wal.(*wal.Log).Close())
			opts.MaxBytes = live * percent / 100
			w, err := wal.Open(dir, opts)
			check(t, err)
			defer w.Close()
			m.wal = w
			b.down.Store(false)
			if err := m.start(&gate{}); err != nil {
				wantErr(t, err, ErrSmallWAL)
				return
			}
			defer m.stop()
			ctx, cancel := context.WithTimeout(bg, 20*time.Second)
			defer cancel()
			if err := m.in.Flush(ctx); err != nil {
				t.Errorf("%v: %+v", err, m.in.Stats())
			} else if s := diff(logTree(t, b), want); s != "" {
				t.Error(s)
			}
		})
	}
	if refused < 4 || sent < 4 {
		t.Errorf("%d refused, %d sent", refused, sent)
	}
}

// TestRoomForOutcome: an intent is stored only if there is room for its outcome
// too. Or else the WAL could be full of things that nothing can finish.
func TestRoomForOutcome(t *testing.T) {
	stored, waits := 0, 0
	try := func(limit func(w *memWAL, st wal.Stats), free func(st wal.Stats, files int) bool) {
		bubble(t, func(c *Config) { c.Linger = time.Second }, func(t *testing.T, b *netStore, m *machine) {
			b.down.Store(true)
			for i := range 5 {
				m.save(root, fmt.Sprint(i), []byte("x"))
			}
			st := m.mem.Stats()
			m.mem.set(func() { limit(m.mem, st) })
			time.Sleep(10 * time.Second)
			if !m.in.isOpen() {
				waits++
				return
			}
			stored++
			sent := map[*node]bool{} // each may get a new base
			m.in.mu.Lock()
			for _, x := range m.in.open {
				for _, s := range x.steps {
					sent[s.node] = true
				}
			}
			m.in.mu.Unlock()
			if st := m.mem.Stats(); !free(st, len(sent)) {
				t.Errorf("an intent is stored, and there is no room for the outcome: %+v", st)
			}
		})
	}
	for more := range 24 {
		try(func(w *memWAL, st wal.Stats) { w.maxRecords = st.LiveRecords + more },
			func(st wal.Stats, files int) bool { return st.LiveRecords+files+1 <= st.MaxRecords })
		try(func(w *memWAL, st wal.Stats) { w.maxBytes = st.UsedBytes + int64(more)*400 },
			func(st wal.Stats, files int) bool { return st.UsedBytes+int64(files)*250+100 <= st.MaxBytes })
	}
	if stored < 10 || waits < 10 {
		t.Errorf("%d stored, %d not", stored, waits)
	}
}
