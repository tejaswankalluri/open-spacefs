package ingest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// take lets another machine create a folder under each of the numbers.
func (o *other) take(inos ...uint64) {
	o.t.Helper()
	for _, ino := range inos {
		o.do(&metalog.Create{Inode: metalog.Inode{Ino: ino, Parent: root, Name: fmt.Sprint("theirs ", ino), Type: metalog.TypeDir, Mode: 0o755}})
	}
}

// TestFolderNumber: a new folder gets another number, as the one it has is taken. That
// cannot be stored for a moment, and the user goes on inside the folder. Then the
// process ends. The next one must show what the user saw: in the records the folder
// must have one number until the new one is stored.
func TestFolderNumber(t *testing.T) {
	for _, act := range []string{"remove", "remove, make anew", "move away", "move away, make anew", "editor", "move away, move another there"} {
		for _, stored := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, stored %v", act, stored), func(t *testing.T) {
				bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
					o := newOther(t, b)
					defer o.log.Close(bg)
					x := m.save(root, "x", nil)
					m.flush()
					b.down.Store(true)
					d := m.mkdir(root, "d")
					m.save(d, "a", []byte("one"))
					m.save(d, "b", []byte("other"))
					m.crash()
					m.forgetIntents()
					check(t, m.start(&gate{}))
					// The number is not really taken, or it would lead to two folders here.
					m.onSubmit = func(r *metalog.Request) {
						if c, ok := r.Ops[0].(*metalog.Create); ok && c.Inode.Ino == d {
							c := *c
							c.Inode.Ino = x
							r.Ops = []metalog.Op{&c}
						}
					}
					b.down.Store(false)
					first := d
					m.mem.noDone.Store(!stored)
					time.Sleep(time.Minute)
					synctest.Wait()
					if told := m.told(); len(told) > 0 != stored {
						t.Fatalf("stored %v, told %v", stored, told)
					}
					d = m.lookup(root, "d").Ino
					if d != m.now(first) {
						t.Errorf("d is %d, not %d", d, m.now(first))
					}
					switch act {
					case "remove":
						check(t, m.in.Remove(bg, d, "a", false))
					case "remove, make anew":
						check(t, m.in.Remove(bg, d, "a", false))
						m.save(d, "a", []byte("two"))
					case "move away":
						check(t, m.in.Rename(bg, d, "a", root, "c"))
					case "move away, make anew":
						check(t, m.in.Rename(bg, d, "a", root, "c"))
						m.save(d, "a", []byte("two"))
					case "editor":
						m.save(d, "tmp", []byte("two"))
						check(t, m.in.Rename(bg, d, "tmp", d, "a"))
					default:
						check(t, m.in.Rename(bg, d, "a", root, "c"))
						check(t, m.in.Rename(bg, d, "b", d, "a"))
					}
					check(t, m.in.Sync(bg))
					want := m.seen()
					m.crash()
					m.mem.noDone.Store(false)
					check(t, m.start(&gate{}))
					if s := diff(m.seen(), want); s != "" {
						t.Errorf("after the restart: %s", s)
					}
					m.flush()
					if s := diff(logTree(t, b), want); s != "" {
						t.Errorf("in the log: %s", s)
					}
					for _, e := range m.takeEvents() {
						if e.Kind != Conflict || e.Op != "create" || e.Name != "d" {
							t.Errorf("%+v", e)
						}
					}
				})
			})
		}
	}
}

// TestTheirFolder: the number of a new folder is taken by another folder. Once the
// caller was told, the number means theirs, in the records too, also after a restart.
func TestTheirFolder(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		o := newOther(t, b)
		defer o.log.Close(bg)
		b.down.Store(true)
		d := m.mkdir(root, "d")
		m.save(d, "in ours", nil)
		m.crash()
		m.forgetIntents()
		b.down.Store(false)
		o.take(d)
		b.down.Store(true)
		check(t, m.start(&gate{}))
		theirs := fmt.Sprint("theirs ", d)
		if s := m.lookup(root, theirs); s.Ino != d || s.LogIno != d || s.Pending { // Open sees that it is taken
			t.Errorf("%+v", s)
		}
		m.seen()
		b.down.Store(false)
		m.flush()
		if m.now(d) == d {
			t.Fatal("the number was not taken")
		}
		b.down.Store(true)
		m.save(d, "in theirs", nil)
		m.save(m.now(d), "in ours too", nil)
		want := m.seen()
		for range 2 {
			m.restart()
			if s := diff(m.seen(), want); s != "" {
				t.Error(s)
			}
		}
		b.down.Store(false)
		m.flush()
		for _, name := range []string{"d/in ours", "d/in ours too", theirs + "/in theirs"} {
			if have := slices.Collect(maps.Keys(logTree(t, b))); !slices.Contains(have, name) || want[name] == "" {
				t.Errorf("%q is not there: %q", name, have)
			}
		}
		if m.restart(); len(m.in.inside) != 0 {
			t.Errorf("nothing is pending, but %v is kept", m.in.inside)
		}
	})
}

// TestToldAgain: the new number is in the write log, but the process hears of an error
// before it can tell the caller. So Open does.
func TestToldAgain(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		o := newOther(t, b)
		defer o.log.Close(bg)
		b.latency = time.Second
		d := m.mkdir(root, "d")
		f := m.save(root, "f", []byte("text"))
		o.take(d, f)
		for !m.in.isOpen() {
			time.Sleep(time.Millisecond)
		}
		b.down.Store(true)
		m.mem.noDone.Store(true)
		b.down.Store(false)
		time.Sleep(30 * time.Second)
		m.in.mu.Lock()
		x, y := m.in.logIno(d), m.in.logIno(f)
		m.in.mu.Unlock()
		if x == d || y == f || len(m.told()) > 0 {
			t.Fatal(x, y, m.told())
		}
		// As if the sync after the record had failed.
		m.mem.noDone.Store(false)
		m.in.mu.Lock()
		rec := doneRec{wal: m.mem.ID(), credit: m.in.credit.state(), sent: m.in.sent, live: slices.Clone(m.in.live)}
		for _, n := range m.in.inside {
			rec.moved = append(rec.moved, n)
		}
		for _, txn := range m.in.open {
			rec.live = slices.DeleteFunc(rec.live, func(seq uint64) bool { return seq == txn.seq })
		}
		finished := slices.Clone(m.in.finished)
		rec.live = slices.DeleteFunc(rec.live, func(seq uint64) bool { return slices.Contains(finished, seq) })
		m.gate.kill()
		_, err := m.mem.Append(bg, wal.Header{Type: recDone}, rec.encode())
		check(t, err)
		check(t, m.mem.Sync(bg))
		m.in.mu.Unlock()
		b.down.Store(true)
		m.restart()
		if m.now(d) != x || m.now(f) != y {
			t.Errorf("told %v, want %d for %d and %d for %d", m.told(), x, d, y, f)
		}
		if s := m.lookup(root, "f"); s.Ino != y || s.LogIno != y {
			t.Errorf("%+v", s)
		}
	})
}

// partly is a State that knows only what it was asked to load.
type partly struct {
	metalog.State
	loaded map[uint64]bool
	bad    map[uint64]bool // on a damaged page
	fail   error
	loads  int

	all bool // does not have what is there either
}

type partlyView struct {
	metalog.View
	s *partly
}

func (s *partly) View(ctx context.Context, fn func(metalog.View) error) error {
	return s.State.View(ctx, func(v metalog.View) error { return fn(partlyView{v, s}) })
}

func (v partlyView) Inode(ino uint64) (*metalog.Inode, error) {
	n, err := v.View.Inode(ino)
	if (n == nil || v.s.all) && err == nil && !v.s.loaded[ino] {
		return nil, &metalog.NotLoadedError{Ino: ino}
	}
	return n, err
}

var errPage = errors.New("test: damaged page")

func (s *partly) Load(_ context.Context, need []*metalog.NotLoadedError) error {
	if s.loads++; s.fail != nil {
		return s.fail
	}
	for _, n := range need {
		if s.bad[n.Ino] {
			return errPage
		}
	}
	for _, n := range need {
		s.loaded[n.Ino] = true
	}
	return nil
}

// TestDamagedNumber: after a restart the number of a new file has to be looked up, and
// the checkpoint is damaged there. The file gets another one. If it is only the network,
// the upload waits.
func TestDamagedNumber(t *testing.T) {
	var part *partly
	tune := func(c *Config) {
		if part != nil {
			part.State = c.State
			c.State, c.Damaged = part, func(err error) bool { return errors.Is(err, errPage) }
		}
	}
	bubble(t, tune, func(t *testing.T, b *netStore, m *machine) {
		b.down.Store(true)
		m.save(root, "first", nil)
		time.Sleep(time.Minute) // is in a commit
		d := m.mkdir(root, "d")
		var inos []uint64
		for i := range 100 {
			inos = append(inos, m.save(d, fmt.Sprint(i), []byte("text")))
		}
		want := m.seen()
		m.crash()
		part = &partly{loaded: map[uint64]bool{}, bad: map[uint64]bool{d: true, inos[7]: true, inos[50]: true}, fail: errDown}
		check(t, m.start(&gate{}))
		b.down.Store(false)
		time.Sleep(time.Minute)
		if st := m.in.Stats(); st.Pending < 100 || !errors.Is(st.LastErr, errDown) || len(m.told()) > 0 {
			t.Errorf("%+v, told %v", st, m.told())
		}
		part.fail = nil
		m.flush()
		if s := diff(logTree(t, b), want); s != "" {
			t.Error(s)
		}
		if len(m.told()) != 3 || m.now(d) == d || m.now(inos[7]) == inos[7] || m.now(inos[50]) == inos[50] {
			t.Errorf("told %v", m.told())
		}
		if part.loads > 40 {
			t.Errorf("%d loads", part.loads)
		}
		m.noEvents()
	})
}

// TestLookUpWaits: what became of a commit from before the restart is in a part of the
// State that is not loaded. While there is no network, it is not known. Taking it for
// lost would make a second copy.
func TestLookUpWaits(t *testing.T) {
	var part *partly
	tune := func(c *Config) {
		if part != nil {
			part.State = c.State
			c.State, c.Damaged = part, func(err error) bool { return errors.Is(err, errPage) }
		}
	}
	bubble(t, tune, func(t *testing.T, b *netStore, m *machine) {
		b.lostAfter = 100
		m.save(root, "f", []byte("text"))
		time.Sleep(200 * time.Millisecond)
		m.crash()
		b.lostAfter = 0
		part = &partly{loaded: map[uint64]bool{}, fail: errDown, all: true}
		check(t, m.start(&gate{}))
		time.Sleep(time.Minute)
		if st := m.in.Stats(); st.Pending == 0 || !errors.Is(st.LastErr, errDown) {
			t.Errorf("%+v", st)
		}
		part.fail = nil
		m.flush()
		if have := contents(t, b); !slices.Equal(have, []string{"text"}) || part.loads < 2 {
			t.Errorf("the log has %q after %d loads", have, part.loads)
		}
	})
}

// TestSpentTwice: the commit with a new file cannot be read, and neither can the one
// with its second number. Each time the number may have landed.
func TestSpentTwice(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		b.down.Store(true)
		ino := m.save(root, "f", []byte("text"))
		had := map[uint64]bool{}
		for i := range 4 {
			for !m.in.isOpen() {
				time.Sleep(time.Millisecond)
			}
			if now := m.lookup(root, "f").LogIno; had[now] || m.now(ino) != now || i == 0 && now != ino {
				t.Errorf("round %d has number %d, told %v", i, now, m.told())
			} else {
				had[now] = true
			}
			m.crash()
			spoil(t, m, ofType(recIntent))
			check(t, m.start(&gate{}))
		}
		b.down.Store(false)
		m.flush()
		if have := contents(t, b); !slices.Equal(have, []string{"text"}) {
			t.Errorf("the log has %q", have)
		}
	})
}

// TestStatOfContent checks what Stat says about a content that is not in the log yet.
func TestStatOfContent(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		var f *File
		want := func(when string, written, pending, inLog bool) {
			t.Helper()
			s := m.lookup(root, "f")
			if s != f.Stat() || s.Written != written || s.Pending != pending || s.Ver != 0 != inLog || s.LogIno != s.Ino {
				t.Errorf("%s: %+v, of the file %+v", when, s, f.Stat())
			}
		}
		f = m.create(root, "f")
		want("new", false, true, false)
		m.write(f, 0, []byte("one"))
		want("written", true, true, false)
		m.flush()
		want("landed", false, false, true)
		ver := f.Stat().Ver
		mode := uint32(0o600)
		b.down.Store(true)
		check(t, m.in.SetAttr(bg, f.Ino(), &mode, nil))
		want("chmod", false, true, true)
		check(t, f.Truncate(bg, 1, 1))
		want("truncated", true, true, true)
		if f.Stat().Ver != ver {
			t.Error("the base has changed")
		}
		b.down.Store(false)
		m.flush()
		want("landed again", false, false, true)
		if f.Stat().Ver == ver {
			t.Error("the base is the old one")
		}
		check(t, f.Close())
	})
}

// TestLiveCopy: the folder is copied while the process runs, by a backup program say,
// and the copy is started elsewhere. It ends the stream of the original, taking it for
// that of its own past. Both must get on, and nothing may be lost or land twice.
func TestLiveCopy(t *testing.T) {
	for _, pending := range []bool{false, true} {
		for _, lost := range []bool{false, true} { // the answer to a commit of the original
			t.Run(fmt.Sprintf("pending %v, answer lost %v", pending, lost), func(t *testing.T) {
				bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
					m.save(root, "old", []byte("old"))
					m.flush()
					want := []string{"old", "x", "x2"}
					if pending {
						b.down.Store(true)
						m.save(root, "file", []byte("FILE"))
						time.Sleep(time.Minute)
						want = append(want, "FILE")
					}
					check(t, m.in.Sync(bg))
					x := copyOf(t, b, m)
					defer func() { x.stop() }()
					b.down.Store(false)
					if lost { // it lands, but the original hears of it only when its stream has ended
						b.lostAfter = 100
						m.save(root, "unknown", []byte("unknown"))
						want = append(want, "unknown")
						time.Sleep(200 * time.Millisecond)
						b.lostAfter = 0
					}
					check(t, x.start(&gate{}))
					x.save(root, "of the copy", []byte("x"))
					x.flush()
					x.save(root, "of the copy 2", []byte("x2"))
					x.flush()
					for i := range 5 {
						text := fmt.Sprint("text ", i)
						m.save(root, fmt.Sprint("new", i), []byte(text))
						want = append(want, text)
						check(t, m.in.Rename(bg, root, fmt.Sprint("new", i), root, fmt.Sprint("moved", i)))
						time.Sleep(time.Minute)
					}
					n := b.commits.Load()
					time.Sleep(time.Hour)
					if st := m.in.Stats(); st.Pending != 0 || b.commits.Load() != n {
						t.Errorf("%+v; %d requests, an hour later %d", st, n, b.commits.Load())
					}
					have := contents(t, b)
					slices.Sort(have)
					slices.Sort(want)
					if !slices.Equal(have, want) {
						t.Errorf("the log has %q, want %q", have, want)
					}
					n = 0
					for _, r := range m.mem.Live() {
						if r.Type == recStream {
							n++
						}
					}
					if n > 1 {
						t.Errorf("%d streams are kept", n)
					}
					for name := range logTree(t, b) {
						if strings.Contains(name, "conflict") {
							t.Errorf("the log has %q", name)
						}
					}
				})
			})
		}
	}
}

// TestManyCopies: copies of copies, all of them in use. Each can end the streams of all
// that it was copied from, once.
func TestManyCopies(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		all := []*machine{m}
		defer func() {
			for _, m := range all[1:] {
				m.stop()
			}
		}()
		files := 0
		save := func() {
			for _, m := range all {
				m.save(root, fmt.Sprint("file ", files), []byte(fmt.Sprint(files)))
				files++
				time.Sleep(2 * time.Second) // two at once are two attempts
			}
		}
		for i := range 4 {
			for range 3 {
				save()
				time.Sleep(20 * time.Second)
			}
			from := all[i/2]
			check(t, from.in.Sync(bg))
			x := copyOf(t, b, from)
			x.host = fmt.Sprint("copy ", i)
			check(t, x.start(&gate{}))
			all = append(all, x)
		}
		before, n := b.commits.Load(), files
		for range 10 {
			save()
			time.Sleep(20 * time.Second)
		}
		for _, m := range all {
			m.flush()
		}
		cost := b.commits.Load() - before
		t.Logf("%d commits for %d files of %d machines", cost, files-n, len(all))
		if cost > int64(files-n)*2 {
			t.Error("too many")
		}
		before = b.commits.Load()
		time.Sleep(time.Hour)
		if d := b.commits.Load() - before; d > 0 {
			t.Errorf("%d commits in an hour without a change", d)
		}
		if have := contents(t, b); len(have) != files {
			t.Errorf("%d files in the log, want %d", len(have), files)
		}
	})
}

// TestRepeated: a change that is sent again and again without landing shows in LastErr,
// whatever the reason.
func TestRepeated(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		a := m.save(root, "a", []byte("a"))
		m.flush()
		refuse := true
		m.onSubmit = func(r *metalog.Request) {
			if refuse {
				c := *r.Ops[0].(*metalog.Create)
				c.Inode.Ino = a
				r.Ops = []metalog.Op{&c}
			}
		}
		m.save(root, "b", []byte("b"))
		time.Sleep(10 * time.Minute)
		if err := m.in.Stats().LastErr; err == nil {
			t.Error("nobody can see that it does not get on")
		} else {
			t.Log(err)
		}
		refuse = false
		m.flush()
		synctest.Wait() // the committer clears it a moment after Flush returns
		if err := m.in.Stats().LastErr; err != nil {
			t.Error(err)
		}
	})
}

func (m *machine) lastSeq() uint64 {
	m.mem.mu.Lock()
	defer m.mem.mu.Unlock()
	return m.mem.last
}

// numberCalls are all calls with a number: that of the folder d, in which there are the
// file "f" with the number f, and "g".
func numberCalls(in *Ingest, d, f uint64) map[string]func(ctx context.Context) error {
	mode := uint32(0o600)
	return map[string]func(ctx context.Context) error{
		"stat":   func(ctx context.Context) error { _, err := in.Stat(ctx, f); return err },
		"lookup": func(ctx context.Context) error { _, err := in.Lookup(ctx, d, "f"); return err },
		"open": func(ctx context.Context) error {
			f, err := in.Open(ctx, f)
			if err == nil {
				err = f.Close()
			}
			return err
		},
		"open base": func(ctx context.Context) error {
			f, err := in.OpenBase(ctx, f, 0, metalog.Content{})
			if err == nil {
				err = f.Close()
			}
			return err
		},
		"create": func(ctx context.Context) error {
			f, err := in.Create(ctx, d, "new", 0o644, 1)
			if err == nil {
				err = f.Close()
			}
			return err
		},
		"mkdir":     func(ctx context.Context) error { _, err := in.Mkdir(ctx, d, "new", 0o755, 1); return err },
		"symlink":   func(ctx context.Context) error { _, err := in.Symlink(ctx, d, "new", "to", 1); return err },
		"remove":    func(ctx context.Context) error { return in.Remove(ctx, d, "f", false) },
		"rename":    func(ctx context.Context) error { return in.Rename(ctx, d, "f", root, "moved") },
		"rename to": func(ctx context.Context) error { return in.Rename(ctx, root, "x", d, "moved") },
		"setattr":   func(ctx context.Context) error { return in.SetAttr(ctx, f, &mode, nil) },
	}
}

// TestNumbers: the caller looks up a number, then the number becomes that of somebody
// else's folder, and then the call comes. It must do nothing at all.
func TestNumbers(t *testing.T) {
	for what := range numberCalls(nil, 0, 0) {
		t.Run(what, func(t *testing.T) {
			var in atomic.Pointer[Ingest]
			var within []uint64 // the counter while the caller is told
			tune := func(c *Config) {
				c.AnyNumbers = false
				tell := c.OnNumber
				c.OnNumber = func(old, now uint64) {
					tell(old, now)
					if in := in.Load(); in != nil {
						within = append(within, in.Numbers())
					}
				}
			}
			bubble(t, tune, func(t *testing.T, b *netStore, m *machine) {
				o := newOther(t, b)
				defer o.log.Close(bg)
				b.latency = time.Second
				in.Store(m.in)
				before := m.in.Numbers()
				ctx := WithNumbers(bg, before)
				d, err := m.in.Mkdir(ctx, root, "d", 0o755, 1)
				check(t, err)
				put := func(dir uint64, name string) uint64 {
					f, err := m.in.Create(ctx, dir, name, 0o644, 1)
					check(t, err)
					check(t, f.Close())
					return f.Ino()
				}
				f := put(d, "f")
				put(root, "x")
				call := func(ctx context.Context, d, f uint64) error { return numberCalls(m.in, d, f)[what](ctx) }
				same := func(ctx context.Context, want error) {
					t.Helper()
					synctest.Wait()
					last := m.lastSeq()
					wantErr(t, call(ctx, d, f), want)
					if n := m.lastSeq(); n != last {
						t.Errorf("the refused call has written record %d", n)
					}
				}
				same(bg, ErrNoNumbers)
				same(WithNumbers(bg, before+1), ErrNumbers)

				o.take(d)
				check(t, m.in.Flush(bg))
				if now := m.now(d); now == d || m.in.Numbers() == before {
					t.Fatalf("d is %d, was %d; the counter is %d, was %d", now, d, m.in.Numbers(), before)
				}
				if len(within) == 0 || slices.Contains(within, m.in.Numbers()) {
					t.Errorf("the counter was %d while the caller was told, and is %d", within, m.in.Numbers())
				}
				time.Sleep(time.Minute)
				same(ctx, ErrNumbers)
				ctx = WithNumbers(bg, m.in.Numbers())
				check(t, call(ctx, m.now(d), m.now(f)))
			})
		})
	}
}

// TestNumbersWait: a call waits for room, and meanwhile the number it has goes to
// somebody else. A call that gets room before the caller hears of that may be carried out,
// as the number still leads to our folder. It must never reach theirs.
func TestNumbersWait(t *testing.T) {
	bubble(t, func(c *Config) { c.MaxPending = 20 }, func(t *testing.T, b *netStore, m *machine) {
		o := newOther(t, b)
		defer o.log.Close(bg)
		b.latency = time.Second
		d := m.mkdir(root, "d")
		o.take(d) // m does not know it yet
		b.down.Store(true)
		for i := range 19 {
			m.mkdir(root, fmt.Sprint(i))
		}
		if st := m.in.Stats(); st.Pending != 20 {
			t.Fatalf("%+v", st)
		}
		n := m.in.Numbers()
		renamed, done := make(chan error, 1), make(chan error, 1)
		go func() { renamed <- m.in.Rename(WithNumbers(bg, n), root, "d", root, "e") }()
		go func() {
			_, err := m.in.Mkdir(WithNumbers(bg, n), d, "in d", 0o755, 1)
			done <- err
		}()
		synctest.Wait()
		b.down.Store(false)
		name, entries := "d", 21
		if err := <-renamed; err == nil {
			name = "e"
		} else {
			wantErr(t, err, ErrNumbers)
		}
		err := <-done
		made := err == nil
		if made {
			entries++
		} else {
			wantErr(t, err, ErrNumbers)
		}
		m.flush()
		if have := logTree(t, b); have[name] == "" || (have[name+"/in d"] != "") != made || len(have) != entries {
			t.Errorf("renamed %v, made %v: %v", name == "e", made, have)
		}
	})
}

// TestNumbersCopy: a content becomes a conflict copy, so its number leads to the file
// of the other again.
func TestNumbersCopy(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		o := newOther(t, b)
		defer o.log.Close(bg)
		f := m.save(root, "f", []byte("old"))
		m.flush()
		n := m.in.Numbers()
		m.save(root, "g", nil)
		m.flush()
		if m.in.Numbers() != n {
			t.Error("the counter goes up for nothing")
		}
		b.down.Store(true)
		file := m.open(root, "f")
		m.write(file, 0, []byte("mine"))
		check(t, file.Close())
		b.down.Store(false)
		o.edit(o.at("f"), "theirs")
		m.flush()
		if e := m.takeEvents(); len(e) != 1 || e[0].Ino != f || e[0].NewIno == f {
			t.Errorf("%+v", e)
		}
		if m.in.Numbers() == n {
			t.Error("the counter does not say that the number leads to another content")
		}
	})
}
