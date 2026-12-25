package ingest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// TestLanded checks what the caller is told of the outcome of a change, also if only a
// later Ingest finds it.
func TestLanded(t *testing.T) {
	type want struct {
		op     string
		result Result
		moved  bool   // Now is another number
		name   string // where it is
		gone   bool
	}
	const copied = "f (conflict me 2000-01-01)"
	for _, c := range []struct {
		name string
		do   func(m *machine, o *other, ino uint64) // while the network is down
		more func(o *other)                         // while the machine does not know the outcome
		want []want
	}{
		{"itself", func(m *machine, o *other, ino uint64) { put(m, "f", "mine") }, nil, []want{{"write", Landed, false, "f", false}}},
		{"copy", func(m *machine, o *other, ino uint64) { o.edit(o.at("f"), "theirs"); put(m, "f", "mine") }, nil, []want{{"write", Diverted, true, copied, false}}},
		{"new", func(m *machine, o *other, ino uint64) { m.save(root, "n", []byte("mine")) }, nil, []want{{"create", Landed, false, "n", false}, {"write", Landed, false, "n", false}}},
		{"name taken", func(m *machine, o *other, ino uint64) {
			o.do(&metalog.Create{Inode: metalog.Inode{Ino: metalog.NewIno(), Parent: root, Name: "n", Type: metalog.TypeFile, Mode: 1, Ver: 5, Content: metalog.NewContent(metalog.InlineChunk([]byte("theirs")))}})
			m.save(root, "n", []byte("mine"))
		}, nil, []want{{"create", Diverted, false, "n (conflict me 2000-01-01)", false}, {"write", Diverted, false, "n (conflict me 2000-01-01)", false}}},
		{"folder", func(m *machine, o *other, ino uint64) {
			o.do(&metalog.Create{Inode: metalog.Inode{Ino: metalog.NewIno(), Parent: root, Name: "d", Type: metalog.TypeDir, Mode: 0o755}})
			m.mkdir(root, "d")
		}, nil, []want{{"create", Diverted, true, "d", false}}},
		{"removal refused", func(m *machine, o *other, ino uint64) {
			o.edit(o.at("f"), "theirs")
			check(m.t, m.in.Remove(bg, root, "f", false))
		}, nil, []want{{"remove", RefusedChange, false, "f", false}}},
		{"changed again", func(m *machine, o *other, ino uint64) { put(m, "f", "mine") }, func(o *other) { o.edit(o.at("f"), "theirs") }, []want{{"write", Landed, true, "f", true}}},
	} {
		for _, how := range []string{"at once", "answer lost, then restart"} {
			if c.more != nil && how == "at once" {
				continue
			}
			t.Run(c.name+", "+how, func(t *testing.T) {
				var mu sync.Mutex
				var have []Landing
				tune := func(cfg *Config) {
					told := cfg.OnLanded
					cfg.OnLanded = func(l Landing) {
						told(l)
						mu.Lock()
						defer mu.Unlock()
						have = append(have, l)
					}
				}
				bubble(t, tune, func(t *testing.T, b *netStore, m *machine) {
					o := newOther(t, b)
					defer o.log.Close(bg)
					ino := m.save(root, "f", []byte("old"))
					m.flush()
					b.down.Store(true)
					have = nil
					c.do(m, o, ino)
					if how != "at once" {
						b.lostAfter = 100
					}
					b.down.Store(false)
					if how != "at once" {
						time.Sleep(3 * time.Second)
						if len(have) > 0 {
							t.Fatalf("told %+v before there was an answer", have)
						}
						m.crash()
						b.lostAfter = 0
						if c.more != nil {
							c.more(o)
						}
						check(t, m.start(&gate{}))
					}
					m.flush()
					if len(have) != len(c.want) {
						t.Fatalf("told %+v", have)
					}
					for i, w := range c.want {
						l := have[i]
						if l.Op != w.op || l.Result != w.result || !w.gone && (l.Now != l.Ino) != w.moved || w.gone != (l.Now == 0) || l.Name != w.name || l.Parent != root {
							t.Errorf("told %+v, want %+v", l, w)
						}
						if (l.Err != nil) != (w.result == RefusedChange) {
							t.Errorf("told %+v", l)
						}
						if w.gone || w.result == RefusedChange {
							continue
						}
						s, err := m.in.Stat(bg, l.Now)
						check(t, err)
						// Ino is the old number of a merged folder until OnNumber was called.
						if s.LogIno != l.Now || s.Name != l.Name || s.Type == metalog.TypeFile && (s.Ver != l.Ver || l.Content.Size != 4) {
							t.Errorf("told %+v, but it is %+v", l, s)
						}
					}
				})
			})
		}
	}
}

func put(m *machine, name, text string) {
	m.t.Helper()
	f := m.open(root, name)
	check(m.t, f.Truncate(bg, 0, 2))
	m.write(f, 0, []byte(text))
	check(m.t, f.Close())
}

// TestLandedAgain: the process ends between the call and the record of the outcome, or
// ingest alone is opened again. The next one tells the same once more.
func TestLandedAgain(t *testing.T) {
	var told []Landing
	bubble(t, func(cfg *Config) {
		cfg.OnLanded = func(l Landing) { told = append(told, l) }
	}, func(t *testing.T, b *netStore, m *machine) {
		m.save(root, "f", []byte("old"))
		m.flush()
		told = nil
		tune := m.tune
		m.tune = func(cfg *Config) { tune(cfg); cfg.OnEvent = func(Event) { m.gate.kill() } }
		m.restart()
		o := newOther(t, b)
		defer o.log.Close(bg)
		b.down.Store(true)
		put(m, "f", "mine")
		o.edit(o.at("f"), "theirs")
		b.down.Store(false)
		time.Sleep(time.Minute)
		if !m.gate.isDead() || len(told) != 1 {
			t.Fatalf("dead %v, told %+v", m.gate.isDead(), told)
		}
		m.tune = tune
		m.restart()
		m.flush()
		if len(told) != 2 || told[0].Now != told[1].Now || told[0].Ver != told[1].Ver || told[0].Ino != told[1].Ino || told[1].Result != Diverted {
			t.Errorf("told %+v", told)
		}
	})
}

// TestLandedLock is a drive with a lock of its own, which OnLanded takes. Nobody may see
// an outcome before OnLanded has returned, and nothing may hang. It takes real time, as
// who waits for a lock stops the clock of a bubble.
func TestLandedLock(t *testing.T) {
	b := newStore(t)
	var drive sync.Mutex
	told := map[uint64]uint64{} // the version that the log got last from here, by number
	inside := make(chan struct{})
	m := newMachine(t, b, func(cfg *Config) {
		cfg.Interval, cfg.Linger, cfg.CreditEvery = time.Millisecond, time.Millisecond, -1
		cfg.OnLanded = func(l Landing) {
			select {
			case inside <- struct{}{}: // whoever looks now must have to wait
				time.Sleep(5 * time.Millisecond)
			default:
			}
			drive.Lock()
			defer drive.Unlock()
			if l.Ver != 0 {
				told[l.Now] = l.Ver
			}
		}
	})
	defer func() { m.stop() }()
	ino := m.save(root, "f", []byte("0"))
	f := m.open(root, "f")
	m.flush()

	ctx, cancel := context.WithCancel(bg)
	var wg sync.WaitGroup
	looks := map[string]func() (Stat, error){
		"Stat":   func() (Stat, error) { return m.in.Stat(bg, ino) },
		"Lookup": func() (Stat, error) { return m.in.Lookup(bg, root, "f") },
		"File":   func() (Stat, error) { return f.Stat(), nil },
		"Open": func() (Stat, error) {
			f, err := m.in.Open(bg, ino)
			if err != nil {
				return Stat{}, err
			}
			defer f.Close()
			return f.Stat(), nil
		},
	}
	for name, look := range looks {
		wg.Go(func() {
			for ctx.Err() == nil {
				select {
				case <-inside:
				case <-time.After(time.Millisecond):
				}
				s, err := look()
				drive.Lock()
				ver := told[ino]
				drive.Unlock()
				if err != nil {
					t.Errorf("%s: %v", name, err)
				} else if s2, _ := look(); s2.Ver == s.Ver && s.Ver != ver {
					// It was the same before and after the look at told.
					t.Errorf("%s shows version %d, told was %d", name, s.Ver, ver)
				}
			}
		})
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range 60 {
			m.write(f, 0, []byte(fmt.Sprint(i)))
			if i%2 == 0 {
				m.flush()
			}
		}
		m.flush()
		cancel()
		wg.Wait()
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("it hangs")
	}
	check(t, f.Close())
}

// TestLandedLate: a rename that was set aside is given up at Open, and that is told too.
func TestLandedLate(t *testing.T) {
	var told []Landing
	bubble(t, func(cfg *Config) {
		cfg.OnLanded = func(l Landing) { told = append(told, l) }
	}, func(t *testing.T, b *netStore, m *machine) {
		m.save(root, "f", []byte("old"))
		m.flush()
		b.down.Store(true)
		check(t, m.in.Rename(bg, root, "f", root, "g"))
		check(t, m.in.Sync(bg))
		m.crash()
		undo := spoil(t, m, ofType(recRename))
		check(t, m.start(&gate{}))
		m.crash()
		undo()
		told = nil
		check(t, m.start(&gate{}))
		if !slices.ContainsFunc(told, func(l Landing) bool {
			return l.Result == RefusedChange && l.Op == "rename" && l.Name == "f" && errors.Is(l.Err, errLate)
		}) {
			t.Errorf("told %+v", told)
		}
		b.down.Store(false)
		m.flush()
	})
}
