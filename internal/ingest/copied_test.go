package ingest

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// copyOf returns a machine with a copy of the WAL of m, which has nothing else but
// the checkpoint. m must not run, or have synced.
func copyOf(t *testing.T, b *netStore, m *machine) *machine {
	w := newMemWAL()
	m.mem.mu.Lock()
	w.id, w.last, w.synced, w.used = m.mem.id, m.mem.last, m.mem.synced, m.mem.used
	w.intents = maps.Clone(m.mem.intents)
	for seq, r := range m.mem.recs {
		w.recs[seq] = &memRec{r.Record, slices.Clone(r.data)}
	}
	m.mem.mu.Unlock()
	b.copied = true // it can bring back what m has created and somebody has removed
	return &machine{t: t, b: b, wal: w, mem: w, st: newState(), host: "copy", tune: m.tune, mounted: t.TempDir()}
}

func once(all []string, s string) bool {
	i := slices.Index(all, s)
	return i >= 0 && !slices.Contains(all[i+1:], s)
}

// TestCopiedFolder: the folder with the WAL is copied, or restored from a backup,
// while something new waits in it. Both upload it. The log must stay readable for
// all, nobody's text may be lost, and what is there twice has a conflict name.
func TestCopiedFolder(t *testing.T) {
	for _, sent := range []bool{false, true} { // the creations had an intent
		for _, then := range []string{"nothing", "moved", "removed", "both run"} {
			t.Run(fmt.Sprintf("%s, sent %v", then, sent), func(t *testing.T) {
				bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
					m.save(root, "old", []byte("old"))
					m.mkdir(root, "far")
					if sent { // or else what is in it waits for the folder
						m.mkdir(root, "dir")
					}
					m.flush()
					over := func(text string) {
						f := m.open(root, "old")
						check(t, f.Truncate(bg, 0, 1))
						m.write(f, 0, []byte(text))
						check(t, f.Close())
					}
					b.down.Store(true)
					if !sent {
						over("newer")
						for !m.in.isOpen() { // so that the next commit waits
							time.Sleep(time.Millisecond)
						}
					}
					m.save(root, "file", []byte("FILE"))
					if !sent {
						m.mkdir(root, "dir")
					}
					m.save(m.lookup(root, "dir").Ino, "in", []byte("IN"))
					mode := uint32(0o700)
					check(t, m.in.SetAttr(bg, m.lookup(root, "file").Ino, &mode, nil))
					time.Sleep(time.Minute)
					check(t, m.in.Sync(bg))
					m.crash()
					x := copyOf(t, b, m)
					defer func() { x.stop() }()
					b.down.Store(false)
					check(t, m.start(&gate{}))
					if then == "both run" {
						check(t, x.start(&gate{}))
						x.save(root, "of the copy", []byte("x"))
						m.save(m.lookup(root, "dir").Ino, "more", []byte("more"))
					}
					m.flush()
					far := m.lookup(root, "far").Ino
					switch then {
					case "moved":
						check(t, m.in.Rename(bg, root, "file", far, "file"))
						check(t, m.in.Rename(bg, root, "dir", far, "dir"))
					case "removed":
						check(t, m.in.Remove(bg, root, "file", false))
						check(t, m.in.Remove(bg, m.lookup(root, "dir").Ino, "in", false))
						check(t, m.in.Remove(bg, root, "dir", true))
					}
					for i := range 5 { // so that the log says that the old stream is over
						over(fmt.Sprint(i))
						m.flush()
					}
					_, _, err := checkpoint.Write(bg, checkpoint.Store{Backend: b.Backend, Space: space}, checkpoint.WriteOptions{})
					check(t, err)
					m.save(root, "after", nil)
					m.flush()
					if then != "both run" {
						check(t, x.start(&gate{}))
					}
					x.flush()
					check(t, m.log.CatchUp(bg))
					tree := logTree(t, b) // fails if a number is there twice
					if s := diff(m.seen(), tree); s != "" {
						t.Error(s)
					}
					names := slices.Sorted(maps.Keys(tree))
					events := x.takeEvents()
					conflict := func(s string) bool { return strings.Contains(s, "(conflict") }
					copies := len(slices.DeleteFunc(slices.Clone(names), func(s string) bool { return !conflict(s) }))
					have := contents(t, b)
					switch {
					case !slices.Contains(have, "FILE") || !slices.Contains(have, "IN"):
						if then != "removed" || !sent {
							t.Errorf("the log has %q", have)
						}
					case sent && then != "removed" && (copies > 0 || !once(have, "FILE") || !once(have, "IN")):
						// All was in the same commits, which land once.
						t.Errorf("there are copies: %q", names)
					case !sent && then == "nothing" && copies != 2+1: // that of old, too
						t.Errorf("%d copies: %q", copies, names)
					}
					for _, name := range names {
						_, last, _ := strings.Cut(name, "/")
						if last == "" {
							last = name
						}
						if then == "removed" && sent && strings.HasPrefix(last, "dir (") {
							continue // the event is about the file that has come back in it
						}
						if conflict(last) && !slices.ContainsFunc(slices.Concat(events, m.takeEvents()), func(e Event) bool { return e.Name == last }) {
							t.Errorf("nobody was told of %q", name)
						}
					}
				})
			})
		}
	}
}

// TestTakenThenMore: the number of a new file is taken, and in the same commit the
// file replaces another one and gets a mode. All that must follow the file, and
// nothing of it may happen to the one that has the number.
func TestTakenThenMore(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprint("after a restart ", restart), func(t *testing.T) {
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				m.save(root, "doc", []byte("v1"))
				m.flush()
				o := newOther(t, b)
				defer o.log.Close(bg)
				b.down.Store(restart)
				ino := m.save(root, "tmp", []byte("v2"))
				empty := m.save(root, "empty", nil)
				more := m.save(root, "more", []byte("more"))
				mode := uint32(0o640)
				if restart {
					check(t, m.in.SetAttr(bg, empty, &mode, nil))
					check(t, m.in.SetAttr(bg, more, &mode, nil))
					m.crash()
					m.forgetIntents()
					check(t, m.start(&gate{}))
					b.down.Store(false)
				}
				o.do(&metalog.Create{Inode: metalog.Inode{Ino: ino, Parent: root, Name: "x", Type: metalog.TypeFile, Mode: 0o600, Ver: 5}})
				check(t, m.in.Rename(bg, root, "tmp", root, "doc"))
				check(t, m.in.SetAttr(bg, ino, &mode, nil))
				want := m.seen()
				m.flush()
				want["x"] = describe(metalog.TypeFile, 0o600, nil, "")
				if s := diff(logTree(t, b), want); s != "" {
					t.Error(s)
				}
				for _, e := range m.takeEvents() {
					if e.Kind != Conflict || e.Op != "create" {
						t.Errorf("%+v", e)
					}
				}
			})
		})
	}
}

// TestNumbersAfterRestart: what was never sent keeps its number over a restart, as the
// kernel and open files can have it.
func TestNumbersAfterRestart(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		b.down.Store(true)
		dir := m.mkdir(root, "dir")
		sub := m.mkdir(dir, "sub")
		for i := range 20 {
			m.save(sub, fmt.Sprint("new", i), []byte("new"))
		}
		_, err := m.in.Symlink(bg, sub, "link", "to", 1)
		check(t, err)
		m.crash()
		m.forgetIntents()
		old := map[uint64]bool{}
		for _, r := range m.mem.Live() {
			if id, _ := parseIDs(r.Header); r.Type == recCreate {
				old[id] = true
			}
		}
		check(t, m.start(&gate{}))
		m.save(dir, "more", []byte("more"))
		check(t, m.in.Rename(bg, dir, "sub", root, "moved"))
		want := m.seen()
		m.restart()
		if s := diff(m.seen(), want); s != "" {
			t.Error(s)
		}
		b.down.Store(false)
		m.flush()
		if s := diff(logTree(t, b), want); s != "" || len(old) != 23 {
			t.Errorf("%d: %s", len(old), s)
		}
		for _, s := range segments(t, b) {
			for _, x := range s.Txns {
				for _, r := range x.Records {
					if c, ok := r.(*metalog.CreateRecord); ok {
						delete(old, c.Inode.Ino)
					}
				}
			}
		}
		if len(old) > 0 || len(m.told()) > 0 {
			t.Errorf("%d have another number; told %v", len(old), m.told())
		}
		m.noEvents()
	})
}

// TestSharedNew: the write log is copied while a new file waits in it, and the copy is used first: it
// uploads the file and ends the stream of the original. Meanwhile the user of the
// original has written the file, or put something into the new folder.
func TestSharedNew(t *testing.T) {
	for _, early := range []bool{true, false} {
		for _, how := range []string{"write", "write, mode, name", "write, mode, name, the copy too", "folder", "folder, theirs renamed", "folder, renamed", "folder, removed"} {
			t.Run(fmt.Sprintf("early %v, %s", early, how), func(t *testing.T) {
				bubble(t, func(c *Config) {
					c.MaxAge = time.Second
				}, func(t *testing.T, b *netStore, m *machine) {
					m.save(root, "first", []byte("first"))
					m.flush()
					b.latency = 10 * time.Millisecond
					folder := how[:3] == "fol"
					var f *File
					var d uint64
					if folder {
						b.down.Store(true)
						m.save(root, "busy", []byte("busy")) // its commit is on its way for long
						time.Sleep(5 * time.Second)
						d = m.mkdir(root, "dir") // not in that one
					} else {
						f = m.create(root, "doc")
						m.write(f, 0, []byte("shared"))
					}
					check(t, m.in.Sync(bg))
					x := copyOf(t, b, m)
					defer func() { x.stop() }()
					edit := func() {
						if folder {
							m.save(d, "in it", []byte("MINE"))
							switch how {
							case "folder, renamed":
								check(t, m.in.Rename(bg, root, "dir", root, "other"))
							case "folder, removed":
								check(t, m.in.Remove(bg, d, "in it", false))
								check(t, m.in.Remove(bg, root, "dir", true))
							}
							return
						}
						m.write(f, 0, []byte("MINE!!"))
						check(t, f.Close())
						if how != "write" {
							mode := uint32(0o600)
							check(t, m.in.SetAttr(bg, f.Ino(), &mode, nil))
							check(t, m.in.Rename(bg, root, "doc", root, "moved"))
						}
					}
					if early {
						b.down.Store(true)
						edit()
						time.Sleep(10 * time.Minute) // its commit is formed, and it tries rarely
					}
					b.down.Store(false)
					check(t, x.start(&gate{}))
					if how == "write, mode, name, the copy too" {
						mode := uint32(0o600)
						check(t, x.in.SetAttr(bg, x.lookup(root, "doc").Ino, &mode, nil))
						check(t, x.in.Rename(bg, root, "doc", root, "moved"))
					}
					x.flush()
					if how == "folder, theirs renamed" {
						check(t, x.in.Rename(bg, root, "dir", root, "dir of the copy"))
						x.flush()
					}
					x.save(root, "last", []byte("last")) // tells the log that the stream has ended
					x.flush()
					if !early {
						edit()
					}
					m.flush()
					for _, e := range m.takeEvents() {
						t.Logf("event %v %v %q %v", e.Kind, e.Op, e.Name, e.Err)
					}
					have := contents(t, b)
					slices.Sort(have)
					t.Logf("%q %v", have, slices.Sorted(maps.Keys(logTree(t, b))))
					if how != "folder, removed" && !slices.ContainsFunc(have, func(s string) bool { return s[:min(4, len(s))] == "MINE" }) {
						t.Errorf("MINE is lost")
					}
					if mine := "moved (conflict me 2000-01-01)"; how == "write, mode, name, the copy too" {
						if s := logTree(t, b)[mine]; s != describe(metalog.TypeFile, 0o600, []byte("MINE!!"), "") {
							t.Errorf("%s is %s", mine, s)
						}
					}
					if s := diff(m.seen(), logTree(t, b)); s != "" {
						t.Errorf("seen %s", s)
					}
				})
			})
		}
	}
}

// TestShownAtLast: the copy ends the stream of the original before it has uploaded the new file or folder
// that both have. So the original creates it under another number. Then that of the copy
// lands under the number of both, and the user of the original has to see it.
func TestShownAtLast(t *testing.T) {
	for _, folder := range []bool{false, true} {
		t.Run(fmt.Sprint("folder ", folder), func(t *testing.T) {
			bubble(t, func(c *Config) { c.MaxAge = time.Second }, func(t *testing.T, b *netStore, m *machine) {
				m.save(root, "first", []byte("first"))
				m.flush()
				b.down.Store(true)
				if folder {
					m.mkdir(root, "new")
				} else {
					m.save(root, "new", []byte("shared"))
				}
				check(t, m.in.Sync(bg))
				x := copyOf(t, b, m)
				defer func() { x.stop() }()
				check(t, x.start(&gate{}))
				check(t, x.in.Rename(bg, root, "new", root, "of the copy")) // both are used
				time.Sleep(10 * time.Minute)
				// The stream of the original ends, without anything of the copy.
				o := newOther(t, b)
				defer o.log.Close(bg)
				b.down.Store(false)
				o.log.Settled(m.in.stream, lastN)
				o.do(&metalog.Create{Inode: metalog.Inode{Ino: metalog.NewIno(), Parent: root, Name: "other", Type: metalog.TypeDir, Mode: 0o755}})
				m.flush()
				x.flush()
				time.Sleep(time.Hour)
				check(t, m.log.CatchUp(bg))
				if _, err := m.in.Lookup(bg, root, "of the copy"); err != nil {
					t.Errorf("an hour after it has landed: %v", err)
				}
				m.crash()
				check(t, m.start(&gate{}))
				if _, err := m.in.Lookup(bg, root, "of the copy"); err != nil {
					t.Errorf("after a restart: %v", err)
				}
			})
		})
	}
}
