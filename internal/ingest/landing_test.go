package ingest

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

const newCopy = "x (conflict me 2000-01-01)"

// landingCopy brings m to the moment in which its change of x has become a conflict copy
// in the State, and nobody has told m.in yet. It returns the file, which is open, and a
// function that lets things go on.
func landingCopy(t *testing.T, b *netStore, m *machine, o *other) (f *File, goOn func()) {
	m.save(root, "x", []byte("................"))
	m.save(root, "z", []byte("z"))
	m.flush()
	f = m.open(root, "x")
	b.down.Store(true)
	m.write(f, 0, []byte("AAAA"))
	b.down.Store(false)
	o.edit(o.at("x"), "THEIRS")
	var once atomic.Bool
	c := make(chan struct{})
	m.st.set(func() {
		m.st.applied = func() {
			if s, err := m.in.Lookup(bg, root, newCopy); err == nil && once.CompareAndSwap(false, true) {
				if s.Pending {
					t.Errorf("%+v", s)
				}
				<-c
			}
		}
	})
	in := m.in
	go func() { _ = in.Flush(t.Context()) }()
	for !once.Load() {
		time.Sleep(time.Millisecond)
		synctest.Wait()
	}
	return f, func() { close(c); synctest.Wait() }
}

// TestLandingCopy: another program changes a conflict copy that a change from here has
// just become, before the outcome is known here. Without the wait there are two nodes for
// one number after that, and the program that has the file open can go on in the wrong one.
func TestLandingCopy(t *testing.T) {
	mode := uint32(0o600)
	change := map[string]func(ctx context.Context, m *machine, ino uint64) error{
		"write": func(ctx context.Context, m *machine, ino uint64) error {
			f, err := m.in.Open(ctx, ino)
			if err == nil {
				m.write(f, 12, []byte("BBBB"))
				err = f.Close()
			}
			return err
		},
		"write what was read": func(ctx context.Context, m *machine, ino uint64) error {
			ver, c := m.content(ino)
			f, err := m.in.OpenBase(ctx, ino, ver, c)
			if err == nil {
				m.write(f, 12, []byte("BBBB"))
				err = f.Close()
			}
			return err
		},
		"chmod": func(ctx context.Context, m *machine, ino uint64) error { return m.in.SetAttr(ctx, ino, &mode, nil) },
		"rename": func(ctx context.Context, m *machine, _ uint64) error {
			return m.in.Rename(ctx, root, newCopy, root, "y")
		},
		"replace": func(ctx context.Context, m *machine, _ uint64) error {
			return m.in.Rename(ctx, root, "z", root, newCopy)
		},
		"remove": func(ctx context.Context, m *machine, _ uint64) error { return m.in.Remove(ctx, root, newCopy, false) },
	}
	for what, fn := range change {
		for _, more := range []bool{false, true} { // the first program writes in the gap as well
			for _, closed := range []bool{false, true} { // and closes the file in it
				t.Run(fmt.Sprintf("%s, more %v, closed %v", what, more, closed), func(t *testing.T) {
					bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
						o := newOther(t, b)
						defer o.log.Close(bg)
						f, goOn := landingCopy(t, b, m, o)
						s := m.lookup(root, newCopy) // does not wait
						if string(m.content2(s.Ino)) != "AAAA............" || s.Ino == f.Ino() {
							t.Errorf("%+v", s)
						}

						last := m.mem.last
						var landing *LandingError
						err := m.call(func(ctx context.Context) error { return fn(ctx, m, s.Ino) })
						if !errors.As(err, &landing) || m.mem.last != last {
							t.Fatalf("%v, %d new records", err, m.mem.last-last)
						}
						// Everything else goes on.
						m.save(root, "other", []byte("other"))
						z := m.open(root, "z")
						m.write(z, 1, []byte("z"))
						check(t, z.Close())
						if more {
							m.write(f, 4, []byte("aaaa"))
						}
						if closed {
							check(t, f.Close())
						}
						ctx, cancel := context.WithTimeout(bg, time.Minute)
						defer cancel()
						if err := landing.Wait(ctx); !errors.Is(err, context.DeadlineExceeded) {
							t.Errorf("%v", err)
						}
						waited := false
						go func() { check(t, landing.Wait(bg)); waited = true }()
						synctest.Wait()
						if waited {
							t.Error("the wait ends too early")
						}
						goOn()
						if !waited {
							t.Error("the wait does not end")
						}
						if err := landing.Wait(ctx); err != nil { // also with a context that is over
							t.Error(err)
						}
						check(t, m.call(func(ctx context.Context) error { return fn(ctx, m, s.Ino) }))
						if !closed && what != "remove" && what != "replace" {
							if f.Ino() != s.Ino {
								t.Errorf("the open file has the number %d, the copy %d", f.Ino(), s.Ino)
							}
							m.write(f, 8, []byte("zzzz"))
						}
						if !closed {
							check(t, f.Close())
						}
						m.flush()
						if s := diff(m.seen(), logTree(t, b)); s != "" {
							t.Error(s)
						}
						want := []byte("AAAA............")
						if more {
							copy(want[4:], "aaaa")
						}
						if !closed {
							copy(want[8:], "zzzz")
						}
						name := newCopy
						switch what {
						case "rename":
							name = "y"
						case "write", "write what was read":
							copy(want[12:], "BBBB")
						}
						_, files := logFiles(t, b)
						n := 4
						switch what {
						case "replace":
							want, n = []byte("zz"), 3
						case "remove":
							want, n = nil, 3
						}
						if string(files["x"]) != "THEIRS" || string(files[name]) != string(want) || len(files) != n {
							t.Errorf("%q, want %q in %s", files, want, name)
						}
					})
				})
			}
		}
	}
}

// content2 returns the committed content of a file.
func (m *machine) content2(ino uint64) []byte {
	_, c := m.content(ino)
	return content(m.t, &chunkReader{b: m.b.Backend, st: m.st}, &c)
}

// TestLandingEnds: whoever waits for the outcome is released by Close. And after a
// restart without a network, nobody has to wait unless the file is open again, or still:
// the drive opens an Ingest again under programs that go on (Config.InUse).
func TestLandingEnds(t *testing.T) {
	for _, used := range []bool{false, true} {
		t.Run(fmt.Sprintf("in use %v", used), func(t *testing.T) { landingEnds(t, used) })
	}
}

func landingEnds(t *testing.T, used bool) {
	bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
		o := newOther(t, b)
		defer o.log.Close(bg)
		_, goOn := landingCopy(t, b, m, o)
		ino := m.lookup(root, newCopy).Ino
		_, err := m.in.Open(bg, ino)
		var landing *LandingError
		if !errors.As(err, &landing) {
			t.Fatal(err)
		}
		ended := make(chan error, 1)
		go func() { ended <- landing.Wait(bg) }()
		b.down.Store(true)
		m.gate.kill()
		go m.in.Close()
		if err := <-ended; !errors.Is(err, ErrClosed) {
			t.Error(err)
		}
		m.st.set(func() { m.st.applied = nil })
		goOn()
		if used {
			old := m.lookup(root, "x").Ino
			m.tune = func(c *Config) { c.InUse = func(ino uint64) bool { return ino == old } }
		}
		// Often the log finds the outcome at once, without the network.
		hold := make(chan struct{})
		m.onSubmit = func(*metalog.Request) { <-hold }
		m.restart()
		f, err := m.in.Open(bg, ino)
		if used {
			if !errors.As(err, &landing) {
				t.Errorf("still in use, %v", err)
			}
		} else {
			check(t, err)
			check(t, f.Close())
		}
		x := m.open(root, "x")
		if x.Ino() == ino || string(m.readFile(x)) != "AAAA............" {
			t.Fatalf("%q", m.readFile(x))
		}
		if _, err := m.in.Open(bg, ino); !errors.As(err, &landing) {
			t.Errorf("open again, %v", err)
		}
		b.down.Store(false)
		close(hold)
		check(t, landing.Wait(bg))
		f, err = m.in.Open(bg, ino)
		check(t, err)
		if x.Ino() != ino || f.n != x.n {
			t.Error("two nodes for one file")
		}
		check(t, f.Close())
		check(t, x.Close())
		m.flush()
	})
}

// TestLandingAlone: with nobody else there is never such an answer, however often a file
// is changed while its content is on the way.
func TestLandingAlone(t *testing.T) {
	bubble(t, func(c *Config) { c.CreditEvery = -1 }, func(t *testing.T, b *netStore, m *machine) {
		m.save(root, "x", []byte("0"))
		m.flush()
		asked := 0
		m.st.set(func() {
			m.st.applied = func() {
				asked++
				mode := uint32(0o600 + asked%2)
				check(t, m.call(func(ctx context.Context) error {
					s, err := m.in.Lookup(ctx, root, "x")
					if err != nil {
						return err
					}
					f, err := m.in.Open(ctx, s.Ino)
					if err != nil {
						return err
					}
					m.write(f, int64(asked), []byte("+"))
					return errors.Join(f.Close(), m.in.SetAttr(ctx, s.Ino, &mode, nil))
				}))
				time.Sleep(time.Duration(asked) * time.Millisecond)
			}
		})
		for i := range 50 {
			f := m.open(root, "x")
			m.write(f, 0, []byte(fmt.Sprint(i%10)))
			check(t, f.Close())
			time.Sleep(time.Second)
		}
		m.st.set(func() { m.st.applied = nil })
		m.flush()
		m.noEvents()
		if asked < 40 {
			t.Errorf("only %d commits", asked)
		}
	})
}
