package drive

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"runtime/pprof"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// watchdog ends the test program with the stacks of all goroutines if the test is not
// done in time. It is for locks that wait for each other.
func watchdog(t *testing.T, limit time.Duration) {
	w := time.AfterFunc(limit, func() {
		_ = pprof.Lookup("goroutine").WriteTo(os.Stderr, 2)
		panic(t.Name() + " hangs")
	})
	t.Cleanup(func() { w.Stop() })
}

// TestManyNew has several programs make new things as fast as they can, while others
// look at them. All of it lands meanwhile, which takes the locks of ingest and of the
// Drive in turn. If a call takes them the other way round, it hangs.
func TestManyNew(t *testing.T) {
	t.Parallel()
	watchdog(t, time.Minute)
	b := newStore()
	m := boot(t, testConfig(b, t.TempDir()))
	end := time.Now().Add(time.Duration(few(20, 2)) * time.Second)
	wants := make([]map[string]string, 6)
	var wg sync.WaitGroup
	for w := range wants {
		want := map[string]string{}
		wants[w] = want
		wg.Go(func() {
			for i := 0; time.Now().Before(end); i++ {
				dir := fmt.Sprintf("%d-%d", w, i)
				ok(t, m.mkdir(dir))
				ok(t, m.put(dir+"/f", "x"))
				ok(t, m.rename(dir+"/f", dir+"/g"))
				ok(t, m.put(dir+"/f", dir))
				ok(t, m.remove(dir+"/g", false))
				want[dir+"/"], want[dir+"/f"] = "755", "644 "+dir
				h, err := m.open(dir+"/f", Flags{Write: true})
				ok(t, err)
				_, err = h.WriteAt(bg, []byte("+"), int64(len(dir)))
				ok(t, err)
				want[dir+"/f"] += "+"
				_, err = m.Stat(bg, h.ID())
				ok(t, err)
				ok(t, h.Close())
				a, err := m.Resolve(bg, dir)
				ok(t, err)
				_, err = m.ReadDir(bg, a.ID, "", 10, true, func(e *Entry) bool { return false })
				ok(t, err)
				m.Forget(a.ID, 1)
			}
		})
	}
	wg.Wait()
	m.flush()
	all := map[string]string{}
	for _, w := range wants {
		maps.Copy(all, w)
	}
	for _, x := range []*machine{m, bootOther(t, testConfig(b, t.TempDir()))} {
		if d := diffTrees(x.tree(), all); d != "" {
			t.Errorf("%.2000s", d)
		}
	}
	t.Logf("%d files and folders", len(all))
}

// TestAlone has programs work while the local state is opened again and again, or made
// anew from a checkpoint, the network comes and goes, and the drive is closed with little
// time. There is one machine. So nothing may be lost, an open file shows what was
// written last, and there is no conflict copy. Nothing may hang either: ingest calls the
// drive under its lock (onLanded), all the time here.
func TestAlone(t *testing.T) {
	t.Parallel()
	watchdog(t, 3*time.Minute)
	seed := rand.Uint64()
	t.Log("seed", seed)
	b := newStore()
	f := &flaky{Backend: b}
	c := often(testConfig(f, t.TempDir()))
	c.RepairWait = time.Second
	const unknown = "?" // after an error it may or may not have been done
	type program struct {
		want map[string]string
		open string // by h
		h    *Handle
	}
	ps := make([]*program, 5)
	for i := range ps {
		ps[i] = &program{want: map[string]string{}}
	}
	for round := range few(12, 3) {
		f.down.Store(false)
		m := boot(t, c)
		stop := make(chan struct{})
		work := func(i int) {
			p, r := ps[i], rand.New(rand.NewPCG(seed, uint64(round*10+i)))
			p.h, p.open = nil, ""
			closed := false // then all that follows would fail, and nothing be known
			result := func(name string, err error, s string) {
				if err != nil {
					s, closed = unknown, errors.Is(err, ErrClosed)
				}
				p.want[name] = s
			}
			for n := 0; !closed; n++ {
				select {
				case <-stop:
					return
				default:
				}
				name, s := fmt.Sprintf("p%d-%d", i, r.IntN(8)), fmt.Sprintf("%d.%d.%d", round, i, n)
				old, there := p.want[name]
				known := p.h != nil && p.want[p.open] != unknown
				switch r.IntN(10) {
				case 0:
					if there && name != p.open {
						if err := m.remove(name, false); err == nil || isGone(err) && old == unknown {
							delete(p.want, name)
						} else if isGone(err) {
							t.Errorf("remove: %s is gone: %v", name, err)
						} else {
							result(name, err, "")
						}
					}
				case 1:
					if p.h != nil {
						_ = p.h.Close()
						p.h, p.open = nil, ""
					}
					if there && old != unknown {
						h, err := m.open(name, Flags{Write: true})
						if err == nil {
							p.h, p.open = h, name
						} else if isGone(err) || errors.Is(err, ErrStale) {
							t.Errorf("open: %s is gone: %v", name, err)
						}
					}
				case 2, 3:
					if known {
						if s, err := readAll(p.h); err == nil && s != p.want[p.open] {
							t.Errorf("open %s shows %q, want %q", p.open, s, p.want[p.open])
						}
					}
				case 4:
					if known {
						if a, err := m.Stat(bg, p.h.ID()); err == nil && int(a.Size) != len(p.want[p.open]) {
							t.Errorf("open %s has %d bytes, want %q", p.open, a.Size, p.want[p.open])
						}
					}
				case 5, 6:
					if known {
						_, err := p.h.WriteAt(bg, []byte(s), 0)
						result(p.open, err, string(overwrite([]byte(p.want[p.open]), []byte(s), 0)))
					}
				case 7:
					if known {
						mode := uint32(0o600 + r.IntN(8)*8)
						_, _ = m.SetAttr(bg, p.h.ID(), SetAttr{Mode: &mode})
					}
				case 8:
					if known { // by a handle that cannot read
						h, err := m.open(p.open, Flags{Write: true, WriteOnly: true})
						if err == nil {
							_, err = h.WriteAt(bg, []byte(s), 0)
							_ = h.Close()
						}
						result(p.open, err, string(overwrite([]byte(p.want[p.open]), []byte(s), 0)))
					}
				default:
					if r.IntN(2) == 0 { // ingest tells of landings while it is asked for numbers
						name = fmt.Sprintf("p%d-new-%d-%d", i, round, n)
					}
					result(name, m.put(name, s), s)
				}
			}
		}
		disturb := func() {
			r := rand.New(rand.NewPCG(seed, uint64(round)))
			for {
				select {
				case <-stop:
					return
				case <-time.After(time.Duration(r.IntN(120)) * time.Millisecond):
				}
				switch r.IntN(4) {
				case 0:
					f.down.Store(!f.down.Load())
				case 1, 2:
					if e := m.current(); e != nil {
						why := metalog.ErrClosed
						if r.IntN(4) == 0 && !f.down.Load() {
							why = metalog.ErrDiverged
						}
						m.repair(e, why)
						m.release(e)
					}
				}
			}
		}
		var wg sync.WaitGroup
		wg.Go(disturb)
		for i := range ps {
			wg.Go(func() { work(i) })
		}
		time.Sleep(time.Second)
		ctx, cancel := context.WithTimeout(bg, 200*time.Millisecond)
		err := m.Close(ctx)
		cancel()
		if err != nil && !errors.Is(err, ErrNotUploaded) {
			t.Errorf("close: %v", err)
		}
		close(stop)
		wg.Wait()
	}
	f.down.Store(false)
	m := boot(t, c)
	m.flush()
	again := c
	again.Dir = t.TempDir()
	all, unsure := 0, 0
	for _, x := range []*machine{m, bootOther(t, again)} {
		tree := x.tree()
		for _, p := range ps {
			for name, s := range p.want {
				_, got, _ := strings.Cut(tree[name], " ")
				if all++; s == unknown {
					unsure++
				} else if got != s {
					t.Errorf("%s: %q, want %q", name, tree[name], s)
				}
				delete(tree, name)
			}
		}
		if len(tree) > 0 {
			t.Errorf("too much: %q", tree)
		}
	}
	t.Logf("%d files, %d not known", all/2, unsure/2)
	if full && unsure > all/2 {
		t.Error("too little is known to say anything")
	}
}

// bootOther is boot for a machine that only reads, so that alone holds.
func bootOther(t *testing.T, c Config) *machine {
	t.Helper()
	m := boot(t, c)
	booted.mu.Lock()
	defer booted.mu.Unlock()
	booted.by[t] = booted.by[t][:len(booted.by[t])-1]
	return m
}
