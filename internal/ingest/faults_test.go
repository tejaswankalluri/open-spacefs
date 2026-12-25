package ingest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// within fails if fn is still running after d of real time.
func within(t *testing.T, d time.Duration, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); fn() }()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("%s takes more than %v", what, d)
	}
}

// contents returns what all files in the log have.
func contents(t testing.TB, b *netStore) []string {
	t.Helper()
	_, files := logFiles(t, b)
	var out []string
	for _, data := range files {
		out = append(out, string(data))
	}
	return out
}

// TestCycle has two machines that move two folders into each other. Ours is
// pending when the other one arrives, so the parents that a user sees here go in a
// circle. No walk along them may go on for ever.
func TestCycle(t *testing.T) {
	setup := func(t *testing.T) (*machine, *other) {
		b := newStore(t)
		m := newMachine(t, b, func(c *Config) { c.Interval = time.Second })
		t.Cleanup(m.stop)
		return m, newOther(t, b)
	}
	finish := func(t *testing.T, m *machine, o *other, into uint64) {
		check(t, m.log.CatchUp(bg)) // the read path does this
		within(t, 10*time.Second, "Rename", func() { check(t, m.in.Rename(bg, root, "x", into, "x")) })
		within(t, 10*time.Second, "Flush", m.flush)
		if tr := logTree(t, m.b); len(tr) != 3 {
			t.Errorf("%v", tr)
		}
	}
	t.Run("rename", func(t *testing.T) {
		m, o := setup(t)
		a, c := m.mkdir(root, "a"), m.mkdir(root, "b")
		m.mkdir(root, "x")
		m.flush()
		na, nb := o.at("a"), o.at("b")
		check(t, m.in.Rename(bg, root, "a", c, "a"))
		o.do(&metalog.Rename{Ino: nb.Ino, SeenInLog: true, Parent: na.Ino, Name: "b", ParentName: "a"})
		finish(t, m, o, a)
	})
	t.Run("attributes", func(t *testing.T) {
		m, o := setup(t)
		c := m.mkdir(root, "b")
		a := m.mkdir(c, "a")
		m.mkdir(root, "x")
		m.flush()
		nb, na := o.at("b"), o.at("b", "a")
		mode := uint32(0o700)
		check(t, m.in.SetAttr(bg, a, &mode, nil))
		o.do(&metalog.Rename{Ino: na.Ino, SeenInLog: true, Parent: root, Name: "a"})
		o.do(&metalog.Rename{Ino: nb.Ino, SeenInLog: true, Parent: na.Ino, Name: "b", ParentName: "a"})
		finish(t, m, o, c)
	})
}

// TestReplayAfterRefusal: a removal is refused while the file is open, and the
// program writes on. A crash before the done record must leave a WAL that opens.
func TestReplayAfterRefusal(t *testing.T) {
	for _, how := range []string{"remove", "replace"} {
		t.Run(how, func(t *testing.T) {
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				m.save(root, "log", []byte("old"))
				m.save(root, "new", []byte("new"))
				m.save(root, "precious", []byte("x"))
				m.flush()
				m.stop()
				var open atomic.Pointer[File]
				wrote := errors.New("no event")
				m.tune = func(c *Config) {
					c.OnEvent = func(e Event) { // between the outcome and its done record
						if f := open.Load(); f != nil {
							_, wrote = f.WriteAt(bg, []byte("more"), 4, 9)
							m.gate.kill()
						}
					}
				}
				check(t, m.start(&gate{}))
				f := m.open(root, "log")
				m.write(f, 0, []byte("held"))
				open.Store(f)
				o := newOther(t, b)
				defer o.log.Close(bg)
				if how == "remove" {
					o.edit(o.at("log"), "theirs")
					check(t, m.in.Remove(bg, root, "log", false))
				} else {
					n := o.at("new")
					o.do(&metalog.Remove{Ino: n.Ino, Seen: n.Ver})
					check(t, m.in.Rename(bg, root, "new", root, "log"))
				}
				time.Sleep(10 * time.Second)
				m.crash()
				check(t, wrote)
				m.tune = nil
				check(t, m.start(&gate{}))
				m.flush()
				all := contents(t, b)
				if !slices.Contains(all, "x") || !slices.Contains(all, "heldmore") {
					t.Errorf("%q", all)
				}
			})
		})
	}
}

// TestHeldTail: the user writes to a file and then replaces or removes it, and the
// replacement is refused. The write was acknowledged and synced, so it must still
// be there.
func TestHeldTail(t *testing.T) {
	for _, crash := range []bool{false, true} {
		t.Run(fmt.Sprint("replace, crash ", crash), func(t *testing.T) {
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				o := newOther(t, b)
				defer o.log.Close(bg)
				m.save(root, "doc", []byte("v1"))
				m.flush()
				time.Sleep(5 * time.Second)
				b.latency = time.Second
				tmp := m.save(root, "tmp", []byte("v3"))
				for !m.in.isOpen() { // the new file is on its way
					time.Sleep(time.Millisecond)
				}
				f := m.open(root, "doc")
				m.write(f, 0, []byte("v2"))
				check(t, f.Close())
				check(t, m.in.Sync(bg))
				check(t, m.in.Rename(bg, root, "tmp", root, "doc"))
				if crash {
					m.restart()
				}
				for {
					time.Sleep(10 * time.Millisecond)
					check(t, o.log.CatchUp(bg))
					var n *metalog.Inode
					check(t, o.st.View(bg, func(v metalog.View) error { n, _ = v.Inode(tmp); return nil }))
					if n != nil { // another machine tidies up temp files
						o.do(&metalog.Remove{Ino: n.Ino, Seen: n.Ver})
						break
					}
				}
				m.flush()
				if _, files := logFiles(t, b); string(files["doc"]) != "v2" {
					t.Errorf("%q", files)
				}
			})
		})
	}
	t.Run("remove", func(t *testing.T) {
		bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
			o := newOther(t, b)
			defer o.log.Close(bg)
			m.save(root, "doc", []byte("v1"))
			m.flush()
			f := m.open(root, "doc")
			m.write(f, 0, []byte("v2"))
			check(t, f.Close())
			check(t, m.in.Remove(bg, root, "doc", false))
			o.edit(o.at("doc"), "theirs")
			m.flush()
			if all := contents(t, b); !slices.Contains(all, "theirs") || !slices.Contains(all, "v2") {
				t.Errorf("%q", all)
			}
			if e := m.takeEvents(); len(e) != 2 || e[0].Kind != Refused || e[1].Kind != Conflict {
				t.Errorf("%+v", e)
			}
		})
	})
	t.Run("landed", func(t *testing.T) { // then it is dropped, without an upload
		bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
			m.save(root, "doc", []byte("v1"))
			m.flush()
			f := m.open(root, "doc")
			m.write(f, 0, []byte("v2"))
			check(t, f.Close())
			check(t, m.in.Remove(bg, root, "doc", false))
			m.flush()
			if all := contents(t, b); len(all) != 0 || len(m.mem.Live()) > 2 {
				t.Errorf("%q, %d records", all, len(m.mem.Live()))
			}
			for _, s := range segments(t, b) {
				for _, x := range s.Txns {
					for _, r := range x.Records {
						if _, ok := r.(*metalog.WriteRecord); ok {
							t.Error("the write was sent")
						}
					}
				}
			}
			m.noEvents()
		})
	})
}

// TestLargeOutcome: the bases that an outcome has to store are larger together
// than a record may be. Also with a crash between them and the done record.
func TestLargeOutcome(t *testing.T) {
	for _, crash := range []bool{false, true} {
		t.Run(fmt.Sprint("crash ", crash), func(t *testing.T) {
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				m.mem.set(func() { m.mem.maxPayload = 1 << 20 })
				var fs []*File
				for i := range 40 {
					f := m.create(root, fmt.Sprint(i))
					m.write(f, 0, noise(uint64(i), 60<<10))
					fs = append(fs, f)
					if i%8 == 7 {
						m.flush() // so that all travel inline
					}
				}
				m.flush()
				time.Sleep(5 * time.Second)
				b.latency = time.Second
				for _, f := range fs {
					mode := uint32(0o600)
					check(t, m.in.SetAttr(bg, f.Ino(), &mode, nil))
				}
				var to atomic.Uint64
				m.in.mu.Lock()
				m.in.flushTo = m.in.live[len(m.in.live)-1]
				to.Store(m.in.flushTo)
				m.in.mu.Unlock()
				m.in.kick()
				for !m.in.isOpen() {
					time.Sleep(time.Millisecond)
				}
				for i, f := range fs {
					m.write(f, 0, []byte(fmt.Sprint("new ", i)))
				}
				bases, bytes := 0, 0
				old := m.mem.onAppend
				m.mem.set(func() {
					m.mem.onAppend = func(h wal.Header, seq uint64, p []byte) {
						old(h, seq, p)
						if h.Type == recNext {
							if bases, bytes = bases+1, bytes+len(p); crash && bases == 20 {
								m.gate.kill()
							}
						}
					}
				})
				time.Sleep(3 * time.Second)
				m.mem.set(func() { m.mem.onAppend = old })
				if bytes <= 1<<20 {
					t.Fatalf("%d bases with %d bytes prove nothing", bases, bytes)
				}
				if crash {
					m.restart()
					m.in.mu.Lock()
					for _, n := range m.in.nodes { // as nothing says yet that the newer ones count
						if n.intro > m.in.lastDone && m.mem.recs[n.intro].Type == recNext {
							t.Error("a base without a done record is used")
						}
					}
					m.in.mu.Unlock()
				}
				want := m.seen()
				m.flush()
				if s := diff(logTree(t, b), want); s != "" {
					t.Error(s)
				}
				m.noEvents()
			})
		})
	}
}

// TestSmallerCap: what is pending is more than the configuration allows now. It
// must drain, and only new changes wait.
func TestSmallerCap(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		m.mem.set(func() { m.mem.maxPayload = 1 << 20; m.mem.maxBytes = 64 << 20 })
		m.restart()
		b.down.Store(true)
		for i := range 30 {
			m.save(root, fmt.Sprint(i), noise(uint64(i), 1<<19))
		}
		want := m.seen()
		m.crash()

		m.mem.set(func() { m.mem.maxBytes = 8 << 20 })
		wantErr(t, m.start(&gate{}), ErrSmallWAL)
		m.stop()

		m.mem.set(func() { m.mem.maxBytes = 64 << 20 })
		m.tune = func(c *Config) { c.MaxBytes, c.FullWait = 8<<20, -1 }
		check(t, m.start(&gate{}))
		_, err := m.in.Create(bg, root, "one more", 0o644, 1)
		wantErr(t, err, ErrFull)
		b.down.Store(false)
		time.Sleep(time.Minute) // without Flush
		if st := m.in.Stats(); st.Pending > 0 {
			t.Errorf("%+v", st)
		}
		if s := diff(logTree(t, b), want); s != "" {
			t.Error(s)
		}
		m.save(root, "one more", []byte("x"))
		m.flush()
	})
}

// TestTooMany: the number of pending changes is bounded too.
func TestTooMany(t *testing.T) {
	bubble(t, func(c *Config) { c.MaxPending, c.FullWait = 50, -1 }, func(t *testing.T, b *netStore, m *machine) {
		b.down.Store(true)
		n := 0
		for ; ; n++ {
			if _, err := m.in.Mkdir(bg, root, fmt.Sprint(n), 0o755, 1); err != nil {
				wantErr(t, err, ErrFull)
				break
			}
		}
		if n != 50 {
			t.Errorf("%d changes, want 50", n)
		}
		b.down.Store(false)
		m.flush()
		m.mkdir(root, "more")
	})
}

// TestFewRecords fills a WAL that allows few records. There must be some left for
// the upload, in every phase of it.
func TestFewRecords(t *testing.T) {
	for _, most := range []int{24, 40, 64, 200} {
		bubble(t, func(c *Config) { c.FullWait = -1 }, func(t *testing.T, b *netStore, m *machine) {
			f := m.create(root, "open")
			m.write(f, 0, []byte("x"))
			m.flush()
			m.mem.set(func() { m.mem.maxRecords = most })
			b.down.Store(true)
			for i := range 2 * most {
				var err error
				if i%3 == 0 {
					_, err = f.WriteAt(bg, []byte("y"), int64(i), 1)
				} else {
					_, err = m.in.Mkdir(bg, root, fmt.Sprint(i), 0o755, 1)
				}
				if err != nil {
					wantErr(t, err, ErrFull)
				}
				if i%7 == 0 {
					time.Sleep(time.Second)
				}
			}
			if n := len(m.mem.Live()); n >= most {
				t.Errorf("%d of %d records are used, none is left for the upload", n, most)
			}
			want := m.seen()
			b.down.Store(false)
			m.flush()
			if s := diff(logTree(t, b), want); s != "" {
				t.Error(s)
			}
		})
	}
}

// fullDisk refuses appends of one record type with ENOSPC while on is set.
type fullDisk struct {
	WAL
	typ  uint16
	skip atomic.Int64 // so many first
	on   atomic.Bool
	hits atomic.Int64
}

func (w *fullDisk) Append(ctx context.Context, h wal.Header, p ...[]byte) (wal.Location, error) {
	if w.on.Load() && h.Type == w.typ && w.skip.Add(-1) < 0 {
		w.hits.Add(1)
		return wal.Location{}, fmt.Errorf("wal: append: %w", syscall.ENOSPC)
	}
	return w.WAL.Append(ctx, h, p...)
}

// TestDiskFullOnce: the disk is full for ten seconds just when the upload stores
// something. Once there is room it goes on by itself.
func TestDiskFullOnce(t *testing.T) {
	for _, typ := range []uint16{recStream, recIntent, recNext, recDone} {
		for skip := range int64(3) {
			t.Run(fmt.Sprint("type ", typ, " skip ", skip), func(t *testing.T) {
				d := &fullDisk{typ: typ}
				d.skip.Store(skip)
				bubble(t, func(c *Config) { d.WAL = c.WAL; c.WAL = d; c.InlineBytes = 1 }, func(t *testing.T, b *netStore, m *machine) {
					b.latency = 100 * time.Millisecond
					d.on.Store(true)
					var fs []*File
					for i := range 3 {
						f := m.create(root, fmt.Sprint(i))
						m.write(f, 0, noise(uint64(i), 1000))
						mode := uint32(0o600)
						check(t, m.in.SetAttr(bg, f.Ino(), &mode, nil))
						fs = append(fs, f)
					}
					m.in.mu.Lock()
					m.in.flushTo = m.in.live[len(m.in.live)-1]
					m.in.mu.Unlock()
					for i := range 100 {
						time.Sleep(50 * time.Millisecond)
						if i%10 == 0 {
							for _, f := range fs {
								m.write(f, 1000, []byte(fmt.Sprint(i)))
							}
						}
					}
					time.Sleep(5 * time.Second)
					d.on.Store(false)
					time.Sleep(5 * time.Minute)
					if st := m.in.Stats(); st.Pending > 0 || st.Stopped != nil {
						t.Errorf("minutes after there was room again: %+v", st)
					}
					for _, f := range fs {
						check(t, f.Close())
					}
					m.flush()
					if live := m.mem.Live(); len(live) > 2 {
						t.Errorf("records are left: %+v", live)
					}
					if d.hits.Load() == 0 && skip == 0 {
						t.Error("the disk was never full")
					}
					if s := diff(logTree(t, b), m.seen()); s != "" {
						t.Error(s)
					}
				})
			})
		}
	}
}

// TestPoisonedBase: the committed content of some edited files cannot be read.
// The others go on, the user is told, and it is tried again.
func TestPoisonedBase(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		for i := range 6 {
			m.save(root, fmt.Sprint(i), noise(uint64(i), 1<<20))
		}
		m.flush()
		m.reader.fail.Store(true)
		for i := range 6 {
			f := m.open(root, fmt.Sprint(i))
			m.write(f, 5, []byte("edit"))
			check(t, f.Close())
		}
		time.Sleep(time.Minute)
		m.noEvents()
		m.save(root, "good", noise(9, 1<<20))
		time.Sleep(time.Hour)
		o := newOther(t, b)
		defer o.log.Close(bg)
		if n := o.at("good"); n.Content.Size != 1<<20 {
			t.Error("the good file is not there")
		}
		e := m.takeEvents()
		if len(e) != 6 || e[0].Kind != Delayed || !errors.Is(e[0].Err, errDown) {
			t.Errorf("%+v", e)
		}
		m.reader.fail.Store(false)
		time.Sleep(2 * time.Minute)
		if st := m.in.Stats(); st.Pending > 0 {
			t.Errorf("%+v", st)
		}
		if s := diff(logTree(t, b), m.seen()); s != "" {
			t.Error(s)
		}
	})
}

// wrongReader returns other bytes than a chunk has.
type wrongReader struct {
	Reader
	on atomic.Bool
}

func (r *wrongReader) ReadChunk(ctx context.Context, c metalog.Chunk) ([]byte, error) {
	b, err := r.Reader.ReadChunk(ctx, c)
	if err == nil && r.on.Load() {
		b = slices.Clone(b)
		b[len(b)/2] ^= 1
	}
	return b, err
}

// TestWrongChunk: a damaged chunk of the committed content must not get into the
// new one, where its hash would be right.
func TestWrongChunk(t *testing.T) {
	r := &wrongReader{}
	bubble(t, func(c *Config) { r.Reader = c.Reader; c.Reader = r }, func(t *testing.T, b *netStore, m *machine) {
		m.save(root, "f", noise(1, 1<<20))
		m.flush()
		before := contents(t, b)
		r.on.Store(true)
		f := m.open(root, "f")
		m.write(f, 5, []byte("edit"))
		check(t, f.Close())
		time.Sleep(time.Hour)
		if !slices.Equal(contents(t, b), before) {
			t.Fatal("something was uploaded")
		}
		r.on.Store(false)
		m.restart() // in case it was parked
		want := m.seen()
		m.flush()
		if s := diff(logTree(t, b), want); s != "" {
			t.Error(s)
		}
	})
}

// TestUnreadable damages each record of a WAL in turn, as a newer build with
// another format would leave it. Open must not fail, everything that has nothing
// to do with that record is uploaded, the user is told, and nothing wrong is
// uploaded. The record stays, so a build that can read it goes on.
func TestUnreadable(t *testing.T) {
	for i, more := 0, true; more; i++ {
		more = false
		ok := t.Run(fmt.Sprint("record ", i), func(t *testing.T) {
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				m.save(root, "one", []byte("1"))
				m.save(root, "two", []byte("2"))
				m.mkdir(root, "dir")
				m.flush()
				time.Sleep(5 * time.Second)
				b.latency = time.Second
				f := m.open(root, "one")
				m.write(f, 1, []byte("+first"))
				check(t, f.Close())
				for !m.in.isOpen() {
					time.Sleep(time.Millisecond)
				}
				f = m.open(root, "one") // a base for this one
				m.write(f, 7, []byte("+second"))
				check(t, f.Close())
				for m.in.isOpen() {
					time.Sleep(time.Millisecond)
				}
				synctest.Wait() // until the outcome is stored
				b.down.Store(true)
				m.save(root, "sent", []byte("sent"))
				for !m.in.isOpen() {
					time.Sleep(time.Millisecond)
				}
				g := m.create(m.lookup(root, "dir").Ino, "new")
				m.write(g, 0, []byte("newest"))
				mode, mtime := uint32(0o600), int64(5)
				check(t, m.in.SetAttr(bg, g.Ino(), &mode, &mtime))
				check(t, g.Truncate(bg, 3, 1))
				check(t, g.Close())
				check(t, m.in.Rename(bg, root, "one", root, "won"))
				check(t, m.in.Remove(bg, root, "two", false))
				sub := m.mkdir(root, "sub")
				m.save(sub, "inside", []byte("inside"))
				m.save(root, "good", []byte("good"))
				want := m.seen()
				m.crash()

				recs := m.mem.Live()
				if i >= len(recs) {
					return
				}
				more = true
				bad := recs[i]
				id, _ := parseDataHeader(bad.Header)
				sent := false // then the data is in the intent
				for _, r := range recs {
					if r.Type == recIntent && bad.Type == recData {
						i, err := decodeIntent(m.mem.recs[r.Seq].data)
						check(t, err)
						sent = sent || slices.Contains(i.covers, bad.Seq)
					}
				}
				t.Logf("type %d, inode %d", bad.Type, id)
				m.mem.recs[bad.Seq].data[0]++
				b.down.Store(false)
				b.latency = 0
				check(t, m.start(&gate{}))
				time.Sleep(time.Minute)
				ev := m.takeEvents()
				if len(ev) == 0 && !sent || slices.ContainsFunc(ev, func(e Event) bool {
					return e.Kind != Parked && e.Kind != Conflict || e.Kind == Parked && !errors.Is(e.Err, errRecord)
				}) {
					t.Errorf("%+v", ev)
				}
				lasting := map[string]bool{"1": true, "1+first": true, "1+first+second": true, "2": true, "sent": true, "newest": true, "new": true, "": true, "inside": true, "good": true}
				found := map[string]int{}
				for _, c := range contents(t, b) {
					if found[c]++; !lasting[c] {
						t.Errorf("a file has %q", c)
					}
				}
				if good, _ := parseDataHeader(recs[len(recs)-1].Header); found["good"] != 1 && bad.Type != recDone && id != good {
					t.Error("a file that has nothing to do with it is not uploaded")
				}

				// Once more, and then with a build that knows the record.
				m.restart()
				time.Sleep(time.Minute)
				m.takeEvents()
				m.crash()
				if r := m.mem.recs[bad.Seq]; r != nil {
					r.data[0]--
				} else if !sent && bad.Type != recIntent && bad.Type != recDone && bad.Type != recStream {
					t.Error("the record is gone")
				}
				check(t, m.start(&gate{}))
				m.flush()
				synctest.Wait()
				refused := slices.ContainsFunc(m.takeEvents(), func(e Event) bool { return e.Kind == Refused })
				switch {
				case refused || bad.Type == recIntent || bad.Type == recDone: // there may be second copies
					have := contents(t, b)
					for _, c := range []string{"1+first+second", "sent", "new", "inside", "good"} {
						if !slices.Contains(have, c) {
							t.Errorf("%q is missing in %q", c, have)
						}
					}
				default:
					if s := diff(logTree(t, b), want); s != "" {
						t.Error(s)
					}
				}
				if n := m.in.Stats().Parked; n != 0 {
					t.Errorf("%d are parked", n)
				}
			})
		})
		if !ok {
			return
		}
	}
}

// TestOldStreams: the streams of earlier processes are settled, and their records
// go.
func TestOldStreams(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		for i := range 5 {
			m.save(root, fmt.Sprint(i), []byte("x"))
			m.flush()
			m.restart()
		}
		for i := range 3 { // an end is only known once a later commit has told it
			m.save(root, fmt.Sprint("more ", i), []byte("x"))
			m.flush()
		}
		if live := m.mem.Live(); len(live) > 2 {
			t.Errorf("%+v", live)
		}
		check(t, m.st.View(bg, func(v metalog.View) error {
			for id := range m.mem.intents {
				if n, err := v.Floor(id.Stream); err != nil || n < lastN && id.Stream != m.in.stream {
					t.Errorf("stream %s has floor %d, %v", id.Stream, n, err)
				}
			}
			return nil
		}))
	})
}

// TestLostDone: a power loss brings back released records, and the done record
// that says so cannot be read. None of them may be uploaded once more.
func TestLostDone(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		m.save(root, "f", []byte("x"))
		m.mkdir(root, "d")
		m.flush()
		check(t, m.in.Remove(bg, root, "f", false))
		check(t, m.in.Remove(bg, root, "d", true))
		m.flush()
		m.crash()
		for seq, r := range m.mem.zombies {
			m.mem.recs[seq] = r
		}
		for _, r := range m.mem.recs {
			if r.Type == recDone {
				r.data[0]++
			}
		}
		check(t, m.start(&gate{}))
		m.save(root, "new", []byte("y"))
		time.Sleep(time.Minute)
		if tr := logTree(t, b); len(tr) != 1 {
			t.Errorf("%v", tr)
		}
		if len(m.takeEvents()) == 0 {
			t.Error("nobody was told")
		}
	})
}

// TestRemoveUnknown: a removal is refused, but the log has forgotten the outcome
// when it is submitted again. The change before it must not get lost.
func TestRemoveUnknown(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		m.save(root, "doc", []byte("v1"))
		m.flush()
		m.stop()
		m.tune = func(c *Config) { c.OnEvent = func(Event) { m.gate.kill() } }
		check(t, m.start(&gate{}))
		f := m.open(root, "doc")
		m.write(f, 0, []byte("v2"))
		check(t, f.Close())
		check(t, m.in.Remove(bg, root, "doc", false))
		o := newOther(t, b)
		defer o.log.Close(bg)
		o.edit(o.at("doc"), "theirs")
		in := m.in
		for !m.gate.isDead() {
			time.Sleep(time.Second)
		}
		m.crash()
		stream := in.stream
		o.log.Settled(stream, lastN)
		o.do(&metalog.Create{Inode: metalog.Inode{Ino: metalog.NewIno(), Parent: root, Name: "d", Type: metalog.TypeDir}})
		m.tune = nil
		check(t, m.start(&gate{}))
		m.flush()
		if all := contents(t, b); !slices.Contains(all, "theirs") || !slices.Contains(all, "v2") {
			t.Errorf("%q", all)
		}
	})
}

// TestRefusedInFlight: a content is on its way, and the user goes on with the name
// of its file. Then the content is refused for its pack and sent again. What came
// after it has to wait for that, whatever was dropped in between.
func TestRefusedInFlight(t *testing.T) {
	mode := uint32(0o700)
	for name, next := range map[string]func(t *testing.T, m *machine){
		"replaced": func(t *testing.T, m *machine) {
			check(t, m.in.Rename(bg, root, "other", root, "a"))
		},
		"replaced after a new one": func(t *testing.T, m *machine) {
			check(t, m.in.Remove(bg, root, "a", false))
			m.save(root, "a", []byte("in between"))
			check(t, m.in.Rename(bg, root, "other", root, "a"))
		},
		"dropped": func(t *testing.T, m *machine) {
			check(t, m.in.Remove(bg, root, "a", false))
			d := m.mkdir(root, "a")
			check(t, m.in.Rename(bg, root, "a", root, "b"))
			m.save(root, "a", []byte("new"))
			check(t, m.in.SetAttr(bg, d, &mode, nil))
			check(t, m.in.Remove(bg, root, "b", true))
		},
	} {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(c *Config) { c.InlineBytes = 1 }, func(t *testing.T, b *netStore, m *machine) {
				m.save(root, "a", noise(1, 1<<20)) // takes longer to make again than a commit
				m.save(root, "other", []byte("other"))
				m.flush()
				time.Sleep(5 * time.Second)
				o := newOther(t, b)
				defer o.log.Close(bg)
				b.latency = time.Second
				barred := false
				b.onPut = func(key string) {
					if !strings.Contains(key, "/packs/") || barred {
						return
					}
					barred = true
					id, err := pack.ParseID(key[len(key)-32:])
					check(t, err)
					o.do(&metalog.AddPack{Pack: id, Size: 100, Kind: pack.KindData}, &metalog.SetPackState{Pack: id, State: metalog.PackRetiring},
						&metalog.SetPackState{Pack: id, State: metalog.PackDeleted})
				}
				f := m.open(root, "a")
				m.write(f, 0, []byte("NEW"))
				check(t, f.Close())
				for !m.in.isOpen() {
					time.Sleep(time.Millisecond)
				}
				next(t, m)
				want := m.seen()
				m.flush()
				if s := diff(logTree(t, b), want); s != "" || !barred {
					t.Errorf("%v: %s", barred, s)
				}
				m.noEvents()
			})
		})
	}
}

// TestMergedRename: a new file that was renamed before it was sent is created
// under its last name. Its old name stays free for this user until it is there.
func TestMergedRename(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		o := newOther(t, b)
		defer o.log.Close(bg)
		sub := m.mkdir(root, "sub")
		m.flush()                  // or it can go into a commit of its own before the file
		f := m.create(root, "tmp") // is not sent while it is open
		m.write(f, 0, []byte("x"))
		check(t, m.in.Rename(bg, root, "tmp", sub, "doc"))
		theirs := metalog.Inode{Ino: metalog.NewIno(), Parent: root, Name: "tmp", Type: metalog.TypeFile, Mode: 0o644, Ver: metalog.NewVersion()}
		o.do(&metalog.Create{Inode: theirs})
		check(t, m.log.CatchUp(bg))
		if s, err := m.in.Lookup(bg, root, "tmp"); !errors.Is(err, ErrNotExist) {
			t.Errorf("tmp is %+v, %v", s, err)
		}
		check(t, f.Close())
		before := b.commits.Load()
		m.flush()
		if n := b.commits.Load() - before; n != 1 {
			t.Errorf("%d commits, want 1", n)
		}
		if m.lookup(root, "tmp").Ino != theirs.Ino {
			t.Error("the file of the other machine is hidden")
		}
		if s := diff(m.seen(), logTree(t, b)); s != "" {
			t.Error(s)
		}
		m.noEvents()
	})
}

// TestSolo: something in a transaction of several operations is refused that is
// not the content. The operations are sent again one by one.
func TestSolo(t *testing.T) {
	bubble(t, func(c *Config) { c.InlineBytes = 1 }, func(t *testing.T, b *netStore, m *machine) {
		n := 0
		m.onSubmit = func(r *metalog.Request) {
			if len(r.Ops) > 1 {
				n++
				r.Ops = append(slices.Clone(r.Ops), nil)
			}
		}
		m.save(root, "f", []byte("old"))
		m.flush()
		f := m.open(root, "f")
		m.write(f, 0, []byte("new"))
		check(t, f.Close())
		check(t, m.in.Rename(bg, root, "f", root, "g"))
		want := m.seen()
		m.flush()
		if s := diff(logTree(t, b), want); s != "" || n != 2 { // the new file with its content, and the change
			t.Errorf("%d refused: %s", n, s)
		}
		m.noEvents()
	})
}

// TestDecideAgain: someone edits the file between our content and our rename,
// which were sent together. The rename is refused, but it is clear what is meant.
func TestDecideAgain(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		m.save(root, "f", []byte("old"))
		m.flush()
		o := newOther(t, b)
		defer o.log.Close(bg)
		n := 0
		m.onSubmit = func(r *metalog.Request) {
			if x, ok := r.Ops[0].(*metalog.Rename); ok && !x.SeenInLog {
				n++
				time.Sleep(5 * time.Second) // the content lands
				o.edit(o.at("f"), "theirs")
			}
		}
		f := m.open(root, "f")
		m.write(f, 0, []byte("new"))
		check(t, f.Close())
		check(t, m.in.Rename(bg, root, "f", root, "g"))
		m.flush()
		if _, files := logFiles(t, b); n != 1 || len(files) != 1 || string(files["g"]) != "theirs" {
			t.Errorf("%d, %q", n, files)
		}
		m.noEvents()
	})
}

// slowIndex lets time pass while content is made.
type slowIndex struct {
	Index
	d time.Duration
}

func (i slowIndex) FindChunks(ctx context.Context, h []pack.Hash) (map[pack.Hash]pack.Ref, error) {
	time.Sleep(i.d)
	return i.Index.FindChunks(ctx, h)
}

// TestWriteDuringBuild: what is written while the content is made is not part of
// it, and follows.
func TestWriteDuringBuild(t *testing.T) {
	bubble(t, func(c *Config) { c.Index = slowIndex{c.Index, time.Second} }, func(t *testing.T, b *netStore, m *machine) {
		m.save(root, "f", noise(1, 3<<20))
		time.Sleep(500 * time.Millisecond)
		for i := range 20 {
			f := m.open(root, "f")
			m.write(f, int64(i)*150_000, []byte("edit"))
			check(t, f.Close())
			time.Sleep(300 * time.Millisecond)
		}
		want := m.seen()
		m.flush()
		if s := diff(logTree(t, b), want); s != "" {
			t.Error(s)
		}
		m.noEvents()
	})
}

// TestRetiredBase: the packs of a file, or those of its chunk list, are about to
// be deleted. An edit must not take over anything from them.
func TestRetiredBase(t *testing.T) {
	for _, kind := range []pack.Kind{pack.KindData, pack.KindMeta} {
		t.Run(kind.String(), func(t *testing.T) {
			t.Parallel()
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				size := int64(3 << 20)
				if kind == pack.KindMeta {
					size = (metalog.MaxChunks + 5000) * MaxChunk
				}
				f := m.create(root, "f")
				m.write(f, 0, noise(1, 3<<20))
				check(t, f.Truncate(bg, size, 1))
				check(t, f.Close())
				m.flush()
				o := newOther(t, b)
				defer o.log.Close(bg)
				check(t, o.log.CatchUp(bg))
				var was metalog.Content
				check(t, o.st.View(bg, func(v metalog.View) error {
					c, err := v.Content(f.Ino())
					if err == nil {
						was = *c
					}
					return err
				}))
				gone := map[pack.ID]bool{}
				if kind == pack.KindData {
					for _, c := range was.Chunks {
						ref, _ := c.Ref()
						gone[ref.Pack] = true
					}
				}
				for _, p := range was.Pages {
					gone[p.Ref.Pack] = true
				}
				for id := range gone {
					o.do(&metalog.SetPackState{Pack: id, State: metalog.PackRetiring})
				}
				check(t, m.log.CatchUp(bg))
				if len(gone) == 0 {
					t.Fatal("no packs")
				}
				sent := 0
				m.onSubmit = func(r *metalog.Request) {
					for _, op := range r.Ops {
						if w, ok := op.(*metalog.Write); ok {
							sent++
							for _, c := range w.Content.Chunks {
								if ref, _ := c.Ref(); gone[ref.Pack] {
									t.Error("a chunk in a retired pack is used")
								}
							}
							for _, p := range w.Content.Pages {
								if gone[p.Ref.Pack] {
									t.Error("a page in a retired pack is used")
								}
							}
						}
					}
				}
				b.slowPack = func(size int64) time.Duration { return time.Duration(size) * 10 * time.Microsecond } // the chunk list is larger
				f = m.open(root, "f")
				m.write(f, size-10, []byte("edit"))
				check(t, f.Close())
				m.flush()
				if sent != 1 {
					t.Errorf("sent %d times", sent)
				}
				m.noEvents()
			})
		})
	}
}

// TestDeadPack: two contents share a pack, and the first is refused for it. The
// second must not be sent with it as well.
func TestDeadPack(t *testing.T) {
	bubble(t, func(c *Config) { c.InlineBytes = 1 }, func(t *testing.T, b *netStore, m *machine) {
		m.save(root, "f", []byte("old"))
		m.flush()
		time.Sleep(5 * time.Second)
		o := newOther(t, b)
		defer o.log.Close(bg)
		var barred pack.ID
		b.onPut = func(key string) {
			if !strings.Contains(key, "/packs/") || !barred.IsZero() {
				return
			}
			var err error
			barred, err = pack.ParseID(key[len(key)-32:])
			check(t, err)
			o.do(&metalog.AddPack{Pack: barred, Size: 100, Kind: pack.KindData}, &metalog.SetPackState{Pack: barred, State: metalog.PackRetiring},
				&metalog.SetPackState{Pack: barred, State: metalog.PackDeleted})
		}
		sent := 0
		m.onSubmit = func(r *metalog.Request) {
			for _, op := range r.Ops {
				if w, ok := op.(*metalog.Write); ok {
					for _, c := range w.Content.Chunks {
						if ref, _ := c.Ref(); ref.Pack == barred {
							sent++
						}
					}
				}
			}
		}
		f := m.open(root, "f")
		m.write(f, 0, []byte("new"))
		check(t, f.Close())
		check(t, m.in.Rename(bg, root, "f", root, "g"))
		m.save(root, "f", []byte("next")) // waits for the outcome of the first
		want := m.seen()
		m.flush()
		if s := diff(logTree(t, b), want); s != "" {
			t.Error(s)
		}
		if sent != 1 {
			t.Errorf("content in the dead pack was sent %d times", sent)
		}
		m.noEvents()
	})
}

// TestSpent checks each of the places that keep an inode number from being used
// twice, as the others hide it if one of them is missing.
func TestSpent(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		b.down.Store(true)
		ino := m.mkdir(root, "a")
		node := func() *node {
			m.in.mu.Lock()
			defer m.in.mu.Unlock()
			return m.in.nodes[m.in.logIno(ino)]
		}
		if node().spent {
			t.Error("spent before it was sent")
		}
		for !m.in.isOpen() {
			time.Sleep(time.Millisecond)
		}
		if !node().spent { // set by intend
			t.Error("not spent although it was sent")
		}
		m.crash()
		check(t, m.start(&gate{}))
		if !node().spent { // set by replay
			t.Error("not spent after a restart")
		}
		// The outcome is that nobody knows. The done record of that has to have a new
		// number already.
		m.in.mu.Lock()
		s := m.in.nodes[ino].steps[0]
		x := &txn{ops: m.in.open[0].ops, steps: []*step{s}, err: metalog.ErrTxnSettled, shows: []bool{false}, effects: make([]metalog.Effect, 1)}
		m.in.outcome(x)
		if to := m.in.logIno(ino); to == ino || s.node.base.logIno != to || s.node.spent {
			t.Errorf("moved to %d, spent %v", to, s.node.spent)
		}
		m.in.mu.Unlock()
		m.gate.kill()
	})
	// Replay gives up on a transaction because it cannot read it.
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		b.down.Store(true)
		f := m.create(root, "a")
		check(t, f.Truncate(bg, 5, 1))
		check(t, f.Close())
		for !m.in.isOpen() {
			time.Sleep(time.Millisecond)
		}
		m.crash()
		for _, r := range m.mem.Live() {
			if r.Type == recIntent {
				m.mem.recs[r.Seq].data[0]++
			}
		}
		check(t, m.start(&gate{}))
		m.in.mu.Lock()
		defer m.in.mu.Unlock()
		if len(m.in.open) != 0 || m.in.nodes[f.n.base.id] != nil || m.in.steps[0].node.base.logIno == f.n.base.id {
			t.Error("the number may be used again")
		}
		m.gate.kill()
	})
}
