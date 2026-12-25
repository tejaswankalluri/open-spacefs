package ingest

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// packOf returns the pack that is stored under key, if it is one.
func packOf(t testing.TB, key string) (id pack.ID, ok bool) {
	t.Helper()
	if !strings.Contains(key, "/packs/") {
		return id, false
	}
	id, err := pack.ParseID(key[len(key)-32:])
	check(t, err)
	return id, true
}

// bar does what the collector does with a pack that nobody has announced for long.
func (o *other) bar(id pack.ID, size int64) {
	o.t.Helper()
	o.do(&metalog.AddPack{Pack: id, Size: size, Kind: pack.KindData}, &metalog.SetPackState{Pack: id, State: metalog.PackRetiring},
		&metalog.SetPackState{Pack: id, State: metalog.PackDeleted}, &metalog.SetPackState{Pack: id, State: metalog.PackBarred})
}

func (o *other) pack(id pack.ID) (p *metalog.PackInfo) {
	o.t.Helper()
	check(o.t, o.log.CatchUp(bg))
	check(o.t, o.st.View(bg, func(v metalog.View) (err error) { p, err = v.Pack(id); return err }))
	return p
}

// TestOnlyTheRest: during the upload of a large file, one of the packs that it uses is
// given up. Only what is in that pack is uploaded again.
func TestOnlyTheRest(t *testing.T) {
	const packs = 4 // of the file; the last one is not full
	for _, which := range []string{"first", "last", "first two", "known before"} {
		for _, heard := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, heard of it %v", which, heard), func(t *testing.T) {
				bubble(t, func(c *Config) { c.Uploads = 1 }, func(t *testing.T, b *netStore, m *machine) {
					o := newOther(t, b)
					defer o.log.Close(bg)
					before := noise(2, 3<<20)
					var mu sync.Mutex // two uploads run at once; not held while anything waits
					var lost []pack.ID
					n := 0
					at := map[string]int{"first": 2, "last": packs, "first two": 3, "known before": 2}[which]
					var ids []pack.ID
					began := false // with the large file
					b.onPut = func(key string) {
						id, ok := packOf(t, key)
						if !ok {
							return
						}
						mu.Lock()
						if !began {
							lost = []pack.ID{id}
							mu.Unlock()
							return
						}
						ids = append(ids, id)
						n++
						now := n == at
						if now {
							switch which {
							case "first":
								lost = ids[:1:1]
							case "last":
								lost = []pack.ID{id}
							case "first two":
								lost = ids[:2:2]
							}
						}
						gone := lost
						mu.Unlock()
						if !now {
							return
						}
						for _, id := range gone {
							if which == "known before" {
								o.do(&metalog.SetPackState{Pack: id, State: metalog.PackRetiring})
							} else {
								o.bar(id, 100)
							}
						}
						if heard {
							check(t, m.log.CatchUp(bg))
						}
					}
					if which == "known before" {
						m.save(root, "before", before)
						m.flush()
					}
					was := b.packPuts.Load()
					mu.Lock()
					began = true
					mu.Unlock()
					var writes atomic.Int64
					m.onSubmit = func(r *metalog.Request) {
						for _, op := range r.Ops {
							if _, ok := op.(*metalog.Write); ok {
								writes.Add(1)
							}
						}
					}
					m.save(root, "big", append(append([]byte{}, before...), noise(1, 53<<20)...))
					want := m.seen()
					m.flush()
					if s := diff(logTree(t, b), want); s != "" {
						t.Fatal(s)
					}
					again := int64(1)
					if which == "first two" {
						again = 2
					}
					if n := b.packPuts.Load() - was; n != packs+again {
						t.Errorf("%d packs were uploaded, want %d", n, packs+again)
					}
					if n, want := writes.Load(), map[bool]int64{false: 2, true: 1}[heard]; n != want {
						t.Errorf("the content was sent %d times, want %d", n, want)
					}
					mu.Lock()
					defer mu.Unlock()
					// None is in the log without a use.
					for _, id := range ids {
						bad := slices.Contains(lost, id)
						if p := o.pack(id); p == nil || (p.State == metalog.PackLive) == bad {
							t.Errorf("pack %s: %+v", id, p)
						}
					}
					if len(m.in.data.chunks) != 0 {
						t.Errorf("%d chunks are still kept", len(m.in.data.chunks))
					}
					m.noEvents()
				})
			})
		}
	}
}

// TestSlowUpload: what is not announced within 14 days is given up. A file that takes
// longer cannot land. The user is told once, and it lands when the line is faster.
func TestSlowUpload(t *testing.T) {
	const day = time.Minute // a pack may take 10 minutes
	for perPack, lands := range map[time.Duration]bool{4 * day: true, 8 * day: false} {
		t.Run(fmt.Sprintf("%d days for a pack", perPack/day), func(t *testing.T) {
			bubble(t, func(c *Config) { c.Uploads = 1 }, func(t *testing.T, b *netStore, m *machine) {
				o := newOther(t, b)
				defer o.log.Close(bg)
				var slow atomic.Int64
				slow.Store(int64(perPack))
				b.slowPack = func(int64) time.Duration { return time.Duration(slow.Load()) }
				stored, unused := map[pack.ID]time.Time{}, map[pack.ID]int{}
				// The object is as good as deleted, or this test needs much memory. It is not
				// gone, as checkedLog wants all that is announced to be there.
				empty := func(key string) { check(t, b.Backend.Put(bg, key, strings.NewReader(""), 0)) }
				collect := func() {
					check(t, o.log.CatchUp(bg))
					objs, err := b.Backend.ListAfter(bg, "spaces/"+space+"/v3/packs/", "", 1000)
					check(t, err)
					for _, x := range objs {
						id, _ := packOf(t, x.Key)
						if stored[id].IsZero() {
							stored[id] = time.Now()
						}
						switch p := o.pack(id); {
						case p == nil && time.Since(stored[id]) >= 14*day:
							o.bar(id, x.Size)
							empty(x.Key)
						case p != nil && p.State == metalog.PackLive && m.in.Stats().Pending > 0:
							// It has no use yet. The second look at such a pack retires it.
							if unused[id]++; unused[id] == 2 {
								o.do(&metalog.SetPackState{Pack: id, State: metalog.PackRetiring}, &metalog.SetPackState{Pack: id, State: metalog.PackDeleted})
								empty(x.Key)
							}
						}
					}
				}
				m.save(root, "other", noise(3, 100))
				m.save(root, "big", noise(1, 70<<20))
				var events []Event
				for range 130 {
					time.Sleep(day)
					collect()
					events = append(events, m.takeEvents()...)
					if m.in.Stats().Pending == 0 {
						break
					}
				}
				if lands {
					if n := b.packPuts.Load(); n != 5 || len(events) > 0 || m.in.Stats().Pending != 0 {
						t.Errorf("%d packs, %+v, events %+v", n, m.in.Stats(), events)
					}
					return
				}
				if len(events) != 1 || events[0].Kind != Delayed || events[0].Name != "big" || events[0].Op != "write" || !errors.Is(events[0].Err, ErrPacksLost) {
					t.Errorf("events %+v", events)
				}
				if st := m.in.Stats(); st.Pending == 0 || st.Parked != 0 || !errors.Is(st.LastErr, ErrPacksLost) {
					t.Errorf("%+v", st)
				}
				slow.Store(0)
				want := m.seen()
				m.flush()
				if s := diff(logTree(t, b), want); s != "" {
					t.Fatal(s)
				}
				m.noEvents()
			})
		})
	}
}

// TestKeptIsReleased: a content is refused, and then its file is replaced or deleted, or
// its data turns out to be damaged. Nothing keeps its packs.
func TestKeptIsReleased(t *testing.T) {
	for _, how := range []string{"deleted", "replaced", "damaged", "crash"} {
		t.Run(how, func(t *testing.T) {
			bubble(t, func(c *Config) { c.Uploads = 1 }, func(t *testing.T, b *netStore, m *machine) {
				o := newOther(t, b)
				defer o.log.Close(bg)
				m.save(root, "big", []byte("old"))
				m.flush()
				var packs, slow atomic.Int64
				b.slowPack = func(int64) time.Duration { return time.Duration(slow.Load()) }
				b.onPut = func(key string) {
					id, ok := packOf(t, key)
					if !ok {
						return
					}
					switch packs.Add(1) {
					case 1:
						o.bar(id, 100)
						check(t, m.log.CatchUp(bg))
					case 3: // the first one again
						slow.Store(int64(time.Hour))
						b.down.Store(true)
					}
				}
				f := m.open(root, "big")
				m.write(f, 0, noise(1, 20<<20))
				check(t, f.Close())
				for range 1000 {
					if time.Sleep(time.Second); packs.Load() == 3 {
						break
					}
				}
				time.Sleep(time.Second)
				if n := packs.Load(); n != 3 {
					t.Fatalf("%d packs", n)
				}
				slow.Store(0)
				switch how {
				case "deleted":
					check(t, m.in.Remove(bg, root, "big", false))
				case "replaced":
					m.save(root, "new", []byte("new"))
					check(t, m.in.Rename(bg, root, "new", root, "big"))
				case "damaged":
					m.in.mu.Lock()
					for _, s := range m.in.steps {
						if s.w != nil {
							m.in.rebuild(s)
							m.in.parkLocked(s, errDamaged)
						}
					}
					m.in.mu.Unlock()
				case "crash":
					m.restart()
				}
				b.down.Store(false)
				time.Sleep(3 * time.Minute)
				if how == "damaged" {
					if len(m.in.data.chunks) != 0 {
						t.Errorf("%d chunks are still kept", len(m.in.data.chunks))
					}
					m.restart()
				}
				want := m.seen()
				m.flush()
				if s := diff(logTree(t, b), want); s != "" {
					t.Fatal(s)
				}
				if len(m.in.data.chunks) != 0 {
					t.Errorf("%d chunks are still kept", len(m.in.data.chunks))
				}
				m.noEvents()
			})
		})
	}
}

// TestDeletedButThere: the log has the packs of the old content as deleted, but they are
// still there for some days. As long as the store cannot be reached, nobody knows that. So
// the change is not parked.
func TestDeletedButThere(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		m.save(root, "f", noise(1, 1<<20))
		m.flush()
		_, was := m.content(m.lookup(root, "f").Ino)
		o := newOther(t, b)
		defer o.log.Close(bg)
		done := map[pack.ID]bool{}
		for _, c := range was.Chunks {
			if ref, _ := c.Ref(); !done[ref.Pack] {
				done[ref.Pack] = true
				o.do(&metalog.SetPackState{Pack: ref.Pack, State: metalog.PackRetiring})
				o.do(&metalog.SetPackState{Pack: ref.Pack, State: metalog.PackDeleted})
			}
		}
		check(t, m.log.CatchUp(bg))
		m.reader.fail.Store(true)
		f := m.open(root, "f")
		m.write(f, 5, []byte("a part"))
		check(t, f.Close())
		time.Sleep(time.Minute)
		if st := m.in.Stats(); st.Parked != 0 || st.Pending != 1 {
			t.Errorf("%+v", st)
		}
		m.reader.fail.Store(false)
		want := m.seen()
		m.flush()
		if s := diff(logTree(t, b), want); s != "" {
			t.Fatal(s)
		}
		m.noEvents()
	})
}

// over saves a file that exists as a whole.
func (m *machine) over(name, text string) {
	m.t.Helper()
	f := m.open(root, name)
	check(m.t, f.Truncate(bg, 0, 5))
	m.write(f, 0, []byte(text))
	check(m.t, f.Close())
}

// TestStaysOpen: a file is written once while nothing else goes on, and stays open. It is
// uploaded all the same, also if there is a parked change.
func TestStaysOpen(t *testing.T) {
	for _, parked := range []bool{false, true} {
		t.Run(fmt.Sprint("parked=", parked), func(t *testing.T) {
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				m.save(root, "f", []byte("old"))
				m.save(root, "bad", []byte("old"))
				m.flush()
				if parked {
					b.down.Store(true)
					m.over("bad", "one")
					spoil(t, m, isData("one"))
					b.down.Store(false)
				}
				time.Sleep(10 * time.Minute) // nothing goes on any more
				if n := m.in.Stats().Parked; n != map[bool]int{true: 1}[parked] {
					t.Fatalf("%d are parked", n)
				}
				f := m.open(root, "f")
				m.write(f, 0, []byte("new"))
				time.Sleep(time.Minute)
				_, files := logFiles(t, b)
				n := 0
				for _, text := range files {
					if string(text) == "new" {
						n++
					}
				}
				if n != 1 {
					t.Error("it is not in the log after a minute")
				}
				check(t, f.Close())
			})
		})
	}
}

// TestLaterSaveDamaged: neither a change nor the later save of all of the file can be read.
// Each is tried once, not one for the other in a circle.
func TestLaterSaveDamaged(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		m.save(root, "f", []byte("old"))
		m.flush()
		b.down.Store(true)
		mode := uint32(0o600)
		for _, text := range []string{"one", "two"} {
			m.over("f", text)
			check(t, m.in.SetAttr(bg, m.lookup(root, "f").Ino, &mode, nil)) // so that they are two changes
		}
		spoil(t, m, isData("one"))
		spoil(t, m, isData("two"))
		b.down.Store(false)
		time.Sleep(10 * time.Minute)
		if st := m.in.Stats(); st.Parked == 0 || st.Pending == 0 {
			t.Errorf("%+v", st)
		}
		n := 0
		for _, e := range m.takeEvents() {
			if e.Kind == Parked {
				n++
			}
		}
		if n == 0 || n > 2 {
			t.Errorf("%d events", n)
		}
		_, files := logFiles(t, b)
		for name, text := range files {
			if string(text) != "old" {
				t.Errorf("%s is %q in the log", name, text)
			}
		}
		m.over("f", "three")
		m.flush()
		_, files = logFiles(t, b)
		for name, text := range files {
			if string(text) != "three" {
				t.Errorf("%s is %q in the log", name, text)
			}
		}
	})
}

// TestLaterSaveHalf: a save takes the place of a parked change only once it is complete.
func TestLaterSaveHalf(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		m.save(root, "f", []byte("old"))
		m.flush()
		b.down.Store(true)
		m.over("f", "one")
		spoil(t, m, isData("one"))
		b.down.Store(false)
		time.Sleep(time.Minute)
		if st := m.in.Stats(); st.Parked != 1 {
			t.Fatalf("%+v", st)
		}
		var sent atomic.Int32
		m.onSubmit = func(r *metalog.Request) { sent.Add(1) }
		f := m.open(root, "f")
		check(t, f.Truncate(bg, 0, 5))
		m.write(f, 0, []byte("first half, "))
		time.Sleep(2 * time.Second)
		if n := sent.Load(); n > 0 {
			t.Errorf("%d commits with half of the save", n)
		}
		m.write(f, 12, []byte("second half"))
		check(t, f.Close())
		m.flush()
		_, files := logFiles(t, b)
		for name, text := range files {
			if string(text) != "first half, second half" {
				t.Errorf("%s is %q in the log", name, text)
			}
		}
	})
}

// TestLaterSave: a change is parked, as old content that it needs is gone. A later save
// that has all of the file takes its place. One that has not waits with it.
func TestLaterSave(t *testing.T) {
	whole := noise(7, 2<<20)
	saves := []struct {
		name  string
		lands bool
		do    func(t *testing.T, m *machine)
	}{
		{"truncated first", true, func(t *testing.T, m *machine) {
			f := m.open(root, "f")
			check(t, f.Truncate(bg, 0, 5))
			m.write(f, 0, whole)
			check(t, f.Close())
		}},
		{"small", true, func(t *testing.T, m *machine) {
			f := m.open(root, "f")
			check(t, f.Truncate(bg, 0, 5))
			m.write(f, 0, []byte("small"))
			check(t, f.Close())
		}},
		{"emptied", true, func(t *testing.T, m *machine) {
			f := m.open(root, "f")
			check(t, f.Truncate(bg, 0, 5))
			check(t, f.Close())
		}},
		{"written over", true, func(t *testing.T, m *machine) {
			f := m.open(root, "f")
			m.write(f, 0, noise(8, 1<<20))
			m.write(f, 1<<20, noise(9, 2<<20))
			check(t, f.Close())
		}},
		{"after attributes and a new name", true, func(t *testing.T, m *machine) {
			mode, mtime := uint32(0o600), int64(99)
			check(t, m.in.SetAttr(bg, m.lookup(root, "f").Ino, &mode, &mtime))
			check(t, m.in.Rename(bg, root, "f", root, "g"))
			f := m.open(root, "g")
			check(t, f.Truncate(bg, 0, 5))
			m.write(f, 0, whole)
			check(t, f.Close())
			check(t, m.in.SetAttr(bg, m.lookup(root, "g").Ino, nil, &mtime))
		}},
		{"after attributes and another part", true, func(t *testing.T, m *machine) {
			mode := uint32(0o600)
			f := m.open(root, "f")
			check(t, m.in.SetAttr(bg, f.Ino(), &mode, nil))
			m.write(f, 2000, []byte("two"))
			check(t, m.in.SetAttr(bg, f.Ino(), nil, new(int64)))
			check(t, f.Truncate(bg, 0, 5))
			m.write(f, 0, whole)
			check(t, f.Close())
		}},
		{"after another part, same size", true, func(t *testing.T, m *machine) {
			mode := uint32(0o600)
			f := m.open(root, "f")
			check(t, m.in.SetAttr(bg, f.Ino(), &mode, nil))
			m.write(f, 2000, []byte("two"))
			check(t, m.in.SetAttr(bg, f.Ino(), nil, new(int64)))
			m.write(f, 0, noise(8, 3<<20))
			check(t, f.Close())
		}},
		{"after another part", true, func(t *testing.T, m *machine) {
			mode := uint32(0o600)
			f := m.open(root, "f")
			m.write(f, 1000, []byte("one"))
			check(t, m.in.SetAttr(bg, f.Ino(), &mode, nil))
			m.write(f, 2000, []byte("two"))
			check(t, m.in.SetAttr(bg, f.Ino(), nil, new(int64)))
			check(t, f.Truncate(bg, 0, 5))
			m.write(f, 0, whole)
			check(t, f.Close())
		}},
		{"by a rename over it", true, func(t *testing.T, m *machine) {
			m.save(root, "f.tmp", whole)
			check(t, m.in.Rename(bg, root, "f.tmp", root, "f"))
		}},
		{"a part", false, func(t *testing.T, m *machine) {
			f := m.open(root, "f")
			m.write(f, 1000, []byte("one"))
			check(t, f.Close())
		}},
		{"all but a byte", false, func(t *testing.T, m *machine) {
			f := m.open(root, "f")
			m.write(f, 1, noise(8, 3<<20-1))
			check(t, f.Close())
		}},
	}
	for _, s := range saves {
		for _, when := range []string{"later", "at once", "offline, then a crash", "crash in the commit"} {
			t.Run(s.name+", "+when, func(t *testing.T) {
				bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
					var packs []pack.ID
					b.onPut = func(key string) {
						if id, ok := packOf(t, key); ok {
							packs = append(packs, id)
						}
					}
					m.save(root, "f", noise(1, 3<<20))
					m.flush()
					b.onPut = nil
					o := newOther(t, b)
					defer o.log.Close(bg)
					for _, id := range packs {
						o.do(&metalog.SetPackState{Pack: id, State: metalog.PackRetiring})
						o.do(&metalog.SetPackState{Pack: id, State: metalog.PackDeleted})
						check(t, b.Backend.Delete(bg, pack.Key(space, id)))
					}
					check(t, m.log.CatchUp(bg))
					f := m.open(root, "f")
					m.write(f, 5, []byte("a part"))
					check(t, f.Close())
					want := 0
					if when != "at once" {
						time.Sleep(10 * time.Second)
						want = 1
					}
					if n := m.in.Stats().Parked; n != want {
						t.Fatalf("%d are parked, want %d", n, want)
					}
					if when == "offline, then a crash" {
						b.down.Store(true)
					}
					var died atomic.Bool
					var mu sync.Mutex
					var sent []metalog.Content
					m.onSubmit = func(r *metalog.Request) {
						for _, op := range r.Ops {
							if w, ok := op.(*metalog.Write); ok {
								mu.Lock()
								sent = append(sent, w.Content)
								mu.Unlock()
							}
						}
						if when == "crash in the commit" && !died.Swap(true) {
							m.gate.kill()
						}
					}
					s.do(t, m)
					time.Sleep(5 * time.Second)
					if when == "offline, then a crash" {
						if n := m.in.Stats().Parked; (n == 0) != s.lands && s.name != "by a rename over it" {
							t.Errorf("%d are parked", n)
						}
						m.restart()
						b.down.Store(false)
					}
					if died.Load() {
						m.restart()
					}
					time.Sleep(90 * time.Second)
					e := m.takeEvents()
					waiting := 0
					e = slices.DeleteFunc(e, func(e Event) bool {
						if e.Kind != Waiting {
							return false
						}
						waiting++
						if e.Name != "f" || e.Op != "write" || !errors.Is(e.Err, ErrWaits) || !errors.Is(e.Err, errDamaged) {
							t.Errorf("%+v", e)
						}
						return true
					})
					// After a restart both are one, and so they are if the first was not begun.
					if want := map[bool]int{true: 1}[!s.lands && when != "offline, then a crash"]; waiting != want && (when != "at once" || waiting > want) {
						t.Errorf("%d events about changes that wait, want %d", waiting, want)
					}
					for _, e := range e {
						if e.Kind != Parked || e.Name != "f" || !errors.Is(e.Err, errDamaged) {
							t.Errorf("%+v", e)
						}
					}
					if s.lands && len(e) != want || len(e) == 0 && !s.lands {
						t.Errorf("%d events, want %d: %+v", len(e), want, e)
					}
					if !s.lands {
						if st := m.in.Stats(); st.Parked == 0 || st.Pending < st.Parked {
							t.Errorf("%+v", st)
						}
						if err := m.in.Flush(bg); err == nil {
							t.Error("Flush says that all is uploaded")
						}
						return
					}
					tree := m.seen()
					m.flush()
					if when != "offline, then a crash" { // then the next process tries each as it was
						mu.Lock()
						defer mu.Unlock()
						for _, c := range sent {
							if !reflect.DeepEqual(c.Chunks, sent[len(sent)-1].Chunks) {
								t.Error("a mix of old and new content was sent")
							}
						}
					}
					if d := diff(logTree(t, b), tree); d != "" {
						t.Fatal(d)
					}
					if st := m.in.Stats(); st.Pending != 0 || st.Parked != 0 {
						t.Errorf("%+v", st)
					}
					m.noEvents()
					m.restart() // nothing comes back
					m.flush()
					if d := diff(logTree(t, b), tree); d != "" {
						t.Fatal(d)
					}
					m.noEvents()
				})
			})
		}
	}
}
