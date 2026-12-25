package ingest

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// TestAfterVoid: a commit could not be read, so what it may have covered is sent again.
// The user goes on before that, and the process dies between the next commit and its
// done record. The one after it has to make the same of the records as the one that
// wrote them: that commit is sound and lands once.
func TestAfterVoid(t *testing.T) {
	for _, first := range []string{"new", "changed"} { // what the lost commit was about
		for _, then := range []string{"editor", "remove", "remove, make anew", "write", "rename", "move another there"} {
			for _, landed := range []bool{false, true} { // the lost commit
				if landed && first == "new" && then == "remove, make anew" {
					continue // there are two files, and only one is removed
				}
				for _, adopt := range []bool{false, true} { // it was lost by a salvage
					t.Run(fmt.Sprintf("%s, %s, landed %v, salvage %v", first, then, landed, adopt), func(t *testing.T) {
						bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
							m.save(root, "keep", nil)
							if first == "changed" {
								m.save(root, "doc", []byte("zero"))
							}
							m.flush()
							if !landed {
								b.down.Store(true)
							}
							m.mem.noDone.Store(true)
							if first == "changed" {
								put(m, "doc", "one")
							} else {
								m.save(root, "doc", []byte("one"))
							}
							m.save(root, "other", []byte("other"))
							time.Sleep(time.Minute)
							m.crash()
							m.mem.noDone.Store(false)
							b.down.Store(true)
							undo := func() {}
							if adopt {
								m.salvage(func(r uint16) bool { return r == recIntent })
							} else {
								undo = spoil(t, m, ofType(recIntent))
							}
							check(t, m.start(&gate{}))
							time.Sleep(10 * time.Millisecond) // the user hears of the lost commit
							m.takeEvents()
							undo()
							switch then {
							case "editor":
								m.save(root, "tmp", []byte("two"))
								check(t, m.in.Rename(bg, root, "tmp", root, "doc"))
							case "remove":
								check(t, m.in.Remove(bg, root, "doc", false))
							case "remove, make anew":
								check(t, m.in.Remove(bg, root, "doc", false))
								m.save(root, "doc", []byte("two"))
							case "write":
								put(m, "doc", "two")
							case "rename":
								check(t, m.in.Rename(bg, root, "doc", root, "doc2"))
							default:
								check(t, m.in.Rename(bg, root, "keep", root, "doc"))
							}
							check(t, m.in.Sync(bg))
							m.mem.noDone.Store(true)
							b.down.Store(false)
							time.Sleep(time.Minute) // one commit, whose outcome is not stored
							m.crash()
							m.mem.noDone.Store(false)
							check(t, m.start(&gate{}))
							m.flush()
							for _, e := range m.takeEvents() {
								if e.Kind == Parked {
									t.Errorf("%+v", e)
								}
							}
							have := contents(t, b)
							slices.Sort(have)
							for _, text := range []string{"one", "two", "other"} {
								// A second copy of what the lost commit had is all that may be there.
								most := 1
								if landed && text != "two" {
									most = 2
								}
								if n := len(have) - len(slices.DeleteFunc(slices.Clone(have), func(s string) bool { return s == text })); n > most {
									t.Errorf("%q is there %d times: %q", text, n, have)
								}
							}
							tree := logTree(t, b)
							if !landed {
								gone := then == "remove" || then == "rename"
								if _, ok := tree["doc"]; ok == gone || len(tree) > 4 {
									t.Errorf("the log has %v", tree)
								}
								if then != "rename" && slices.Contains(have, "one") {
									t.Errorf("what was replaced or removed is back: %v", tree)
								}
							}
						})
					})
				}
			}
		}
	}
}

// TestIntoLostFolder: the creation of a folder cannot be read, but the folder is in the
// log. What the user puts into it then has nothing to do with that record, so it is
// uploaded, by the next process too, and does not make it doubt sound commits.
func TestIntoLostFolder(t *testing.T) {
	for _, how := range []string{"new file", "moved there", "editor"} {
		for _, sent := range []bool{false, true} { // a commit without an outcome when it ends
			t.Run(fmt.Sprintf("%s, sent %v", how, sent), func(t *testing.T) {
				bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
					m.save(root, "x", []byte("text"))
					m.flush()
					m.mem.noDone.Store(true)
					m.mkdir(root, "dir")
					time.Sleep(time.Minute) // it lands, but that is not stored
					m.crash()
					m.mem.noDone.Store(false)
					spoil(t, m, ofType(recCreate))
					b.down.Store(true)
					check(t, m.start(&gate{}))
					time.Sleep(10 * time.Millisecond)
					m.takeEvents()
					dir := m.lookup(root, "dir").Ino
					switch how {
					case "new file":
						m.save(dir, "f", []byte("text"))
						check(t, m.in.Remove(bg, root, "x", false))
					case "moved there":
						check(t, m.in.Rename(bg, root, "x", dir, "f"))
					default:
						m.save(root, "tmp", []byte("text"))
						check(t, m.in.Rename(bg, root, "tmp", dir, "f"))
						check(t, m.in.Remove(bg, root, "x", false))
					}
					want := m.seen()
					if sent {
						m.mem.noDone.Store(true)
						b.down.Store(false)
						time.Sleep(time.Minute)
					}
					m.crash()
					m.mem.noDone.Store(false)
					b.down.Store(false)
					check(t, m.start(&gate{}))
					time.Sleep(time.Minute)
					for _, e := range m.takeEvents() {
						if e.Kind != Parked || e.Op != "unreadable" || e.Name == "f" {
							t.Errorf("%+v", e)
						}
					}
					if s := diff(logTree(t, b), want); s != "" {
						t.Errorf("in the log: %s", s)
					}
				})
			})
		}
	}
}

// twoFolders makes "dir" here, while another machine makes one too, and calls do while
// the user sees both. When it returns, m can send what do did. Until then nothing can be
// stored, so ours cannot land while m reads the log, or during do: from then on it would
// be one folder, and the same calls would mean something else.
func twoFolders(t *testing.T, b *netStore, m *machine, o *other, do func(ours, theirs uint64)) {
	t.Helper()
	b.noWrites.Store(true)
	ours, theirs := m.mkdir(root, "dir"), metalog.NewIno()
	time.Sleep(10 * time.Second)
	o.do(&metalog.Create{Inode: metalog.Inode{Ino: theirs, Parent: root, Name: "dir", Type: metalog.TypeDir, Mode: 0o755}})
	o.do(&metalog.Create{Inode: metalog.Inode{Ino: metalog.NewIno(), Parent: theirs, Name: "a", Type: metalog.TypeFile, Mode: 0o644, Ver: 7}})
	check(t, m.log.CatchUp(bg))
	do(ours, theirs)
	if n, _ := m.in.Stat(bg, ours); n.LogIno != ours {
		t.Fatal("the folder has landed too early")
	}
	b.noWrites.Store(false)
}

// checkTexts compares the files in the log with their texts.
func checkTexts(t *testing.T, b *netStore, want map[string]string) {
	t.Helper()
	all := tree{"dir": describe(metalog.TypeDir, 0o755, nil, "")}
	for name, text := range want {
		all[name] = describe(metalog.TypeFile, 0o644, []byte(text), "")
	}
	if s := diff(logTree(t, b), all); s != "" {
		t.Errorf("in the log: %s", s)
	}
}

// TestFoldAsSent: a new file is renamed before anything of it is sent, so it is created
// under its last name. By the time of a restart it is known that its folder is the same
// as that of another file, which has had the first name since. That must not make the
// commit look like one of something else.
func TestFoldAsSent(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		o := newOther(t, b)
		defer o.log.Close(bg)
		m.save(root, "x", []byte("text"))
		m.flush()
		told := make(chan struct{})
		m.onNumber = sync.OnceFunc(func() { close(told) })
		twoFolders(t, b, m, o, func(ours, theirs uint64) {
			m.save(ours, "tmp", []byte("first"))
			check(t, m.in.Rename(bg, ours, "tmp", ours, "c"))
			m.save(theirs, "tmp", []byte("second"))
			check(t, m.in.Rename(bg, theirs, "tmp", theirs, "c"))
			check(t, m.in.Rename(bg, ours, "c", ours, "b"))
			check(t, m.in.Remove(bg, root, "x", false))
		})
		<-told
		synctest.Wait() // the outcome of the folder is stored, but not those of the files
		m.mem.noDone.Store(true)
		time.Sleep(time.Minute)
		m.crash()
		m.mem.noDone.Store(false)
		check(t, m.start(&gate{}))
		m.flush()
		for _, e := range m.takeEvents() {
			if e.Kind != Conflict || e.Name != "dir" {
				t.Errorf("%+v", e)
			}
		}
		checkTexts(t, b, map[string]string{"dir/a": "", "dir/c": "second", "dir/b": "first"})
	})
}

// TestMergedHeld: a rename replaces a new file, which is held back until that has
// landed. When it turns out that the folder is the same as another one, in which the
// name was used too, the rename must not begin to wait for what it holds.
func TestMergedHeld(t *testing.T) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		o := newOther(t, b)
		defer o.log.Close(bg)
		m.save(root, "x", []byte("text"))
		m.flush()
		twoFolders(t, b, m, o, func(ours, theirs uint64) {
			check(t, m.in.Remove(bg, theirs, "a", false))
			m.save(ours, "a", []byte("replaced"))
			check(t, m.in.Rename(bg, root, "x", ours, "a"))
		})
		m.flush()
		checkTexts(t, b, map[string]string{"dir/a": "text"})
	})
}

// TestHeldInTheWay: what comes after a held step cannot be what the step waits for that
// holds it. If two files have the same name for a while, as one of them could not be
// read, the names can lead to that.
func TestHeldInTheWay(t *testing.T) {
	all := make([]*step, 6)
	for i := range all {
		all[i] = &step{seqs: []uint64{uint64(i)}}
	}
	first, held, b, c, removal, later := all[0], all[1], all[2], all[3], all[4], all[5]
	held.after(first)
	b.after(held)
	c.after(b)
	held.held, removal.holds = removal, []*step{held}
	removal.after(c)
	later.after(held) // can wait, as nothing waits for it
	held.after(later) // and it stays the later one
	for i, want := range [][]*step{nil, {first}, {first}, {b}, {c}, {held}} {
		if !slices.Equal(all[i].deps, want) {
			t.Errorf("step %d waits for %d others, not for %d", i, len(all[i].deps), len(want))
			for _, d := range all[i].deps {
				t.Log(d.seqs)
			}
		}
	}
}

// TestTwoModes: a commit with the content and the mode of a file is refused, as another
// machine has retired the pack. Meanwhile the user has changed the mode once more. The
// next commit has both changes, and the next process must see that they are two.
func TestTwoModes(t *testing.T) {
	for _, act := range []string{"mode", "mode, mode", "rename, mode", "mode, rename, mode, mode"} {
		t.Run(act, func(t *testing.T) {
			bubble(t, func(c *Config) { c.InlineBytes = 1; c.MaxAge = time.Second }, func(t *testing.T, b *netStore, m *machine) {
				o := newOther(t, b)
				defer o.log.Close(bg)
				m.save(root, "f", []byte("old"))
				m.flush()
				retired := false
				b.onPut = func(key string) {
					i := strings.Index(key, "/packs/")
					if retired || i < 0 {
						return
					}
					retired = true
					id, err := pack.ParseID(key[len(key)-32:])
					check(t, err)
					o.do(&metalog.AddPack{Pack: id, Size: 100, Kind: pack.KindData}, &metalog.SetPackState{Pack: id, State: metalog.PackRetiring},
						&metalog.SetPackState{Pack: id, State: metalog.PackDeleted})
				}
				name, mode := "f", uint32(0o600)
				chmod := func() {
					now := mode
					mode++ // the committer goes on from here after SetAttr
					check(t, m.in.SetAttr(bg, m.lookup(root, name).Ino, &now, nil))
				}
				acted, modes := false, 0
				m.onSubmit = func(r *metalog.Request) {
					for _, op := range r.Ops {
						if _, ok := op.(*metalog.SetAttr); ok {
							modes++
						}
					}
					if modes == 0 {
						return
					}
					if !acted {
						acted = true
						for _, a := range strings.Split(act, ", ") {
							if a == "mode" {
								chmod()
							} else {
								check(t, m.in.Rename(bg, root, "f", root, "g"))
								name = "g"
							}
						}
						m.save(root, "unrelated", []byte("unrelated"))
						return
					}
					m.mem.noDone.Store(true)
				}
				f := m.open(root, "f")
				m.write(f, 0, []byte("NEW"))
				check(t, f.Close())
				chmod()
				time.Sleep(time.Minute)
				synctest.Wait()
				if !retired || modes < 3 {
					t.Fatalf("retired %v, %d changes of mode were sent", retired, modes)
				}
				m.crash()
				m.mem.noDone.Store(false)
				check(t, m.start(&gate{}))
				m.flush()
				m.noEvents()
				want := tree{name: describe(metalog.TypeFile, mode-1, []byte("NEW"), ""), "unrelated": describe(metalog.TypeFile, 0o644, []byte("unrelated"), "")}
				if s := diff(logTree(t, b), want); s != "" {
					t.Error(s)
				}
			})
		})
	}
}

// TestLastMode: a commit has two changes of the mode, and the process ends before it
// hears that it has landed. The log shows only the later one. That must not look as if
// the first one had not landed, or it would be sent again and win.
func TestLastMode(t *testing.T) {
	for _, ended := range []bool{false, true} { // the stream, so that nobody can say whether it landed
		t.Run(fmt.Sprint("stream ended ", ended), func(t *testing.T) {
			bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
				o := newOther(t, b)
				defer o.log.Close(bg)
				m.save(root, "f", []byte("text"))
				m.flush()
				b.down.Store(true)
				ino := m.lookup(root, "f").Ino
				first, last, mtime := uint32(0o600), uint32(0o640), int64(77)
				check(t, m.in.SetAttr(bg, ino, &first, &mtime))
				check(t, m.in.Rename(bg, root, "f", root, "g"))
				check(t, m.in.SetAttr(bg, ino, &last, nil))
				m.mem.noDone.Store(true)
				b.down.Store(false)
				time.Sleep(time.Minute)
				if o.at("g").Mode != last {
					t.Fatal("has not landed")
				}
				m.crash()
				if ended {
					for id := range m.mem.intents {
						o.log.Settled(id.Stream, lastN)
					}
					o.do(&metalog.Create{Inode: metalog.Inode{Ino: metalog.NewIno(), Parent: root, Name: "other", Type: metalog.TypeDir}})
				}
				m.mem.noDone.Store(false)
				check(t, m.start(&gate{}))
				m.flush()
				if n := o.at("g"); n.Mode != last || n.Mtime != mtime {
					t.Errorf("mode %o, time %d, want %o and %d", n.Mode, n.Mtime, last, mtime)
				}
				m.noEvents()
			})
		})
	}
}
