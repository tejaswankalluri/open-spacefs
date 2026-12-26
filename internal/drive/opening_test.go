package drive

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/collector"
	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// The upload begins inside of Open. These tests let it need something of the drive before
// Open has ended.

// asks tells when the upload reads a chunk.
type asks struct {
	ingest.Reader
	c chan struct{}
}

func (a asks) ReadChunk(ctx context.Context, c metalog.Chunk) ([]byte, error) {
	select {
	case a.c <- struct{}{}:
	default:
	}
	return a.Reader.ReadChunk(ctx, c)
}

// moved returns the config of a machine that is off and has a change of a part of f, which is
// not uploaded. The rest of f has moved to another pack meanwhile, and the old one is
// deleted. In the config the end of openEngine waits until the upload has asked for it.
func moved(t *testing.T) (c Config, want string) {
	b := newStore()
	f := &flaky{Backend: b}
	m := boot(t, noCache(testConfig(f, t.TempDir())))
	m.others = true
	want = noise(3 << 20)
	ok(t, m.put("f", want))
	m.flush()
	h, err := m.open("f", Flags{Write: true})
	ok(t, err)
	f.down.Store(true)
	_, err = h.WriteAt(bg, []byte("changed"), 1<<20)
	ok(t, err)
	want = want[:1<<20] + "changed" + want[1<<20+7:]
	ok(t, h.Close())
	m.halt(50 * time.Millisecond)
	cl := newCleaner(t, b)
	old := cl.packs(metalog.PackLive)
	_, relocate := cl.move(old...)
	relocate()
	cl.drop(old...)
	f.down.Store(false)

	c = m.cfg
	asked, usual := make(chan struct{}, 1), c.Ingest
	c.Ingest = func(i *ingest.Config) {
		usual(i)
		i.Reader = asks{i.Reader, asked}
	}
	var once sync.Once
	c.Collector = func(*collector.Options) {
		once.Do(func() {
			select {
			case <-asked:
				time.Sleep(100 * time.Millisecond)
			case <-time.After(5 * time.Second):
				t.Error("the upload needs nothing: this tests nothing")
			}
		})
	}
	return c, want
}

// TestUploadDuringOpen: it goes on as soon as there is an engine, and does not wait as for
// a repair.
func TestUploadDuringOpen(t *testing.T) {
	t.Parallel()
	c, want := moved(t)
	m := boot(t, c)
	m.others = true
	start := time.Now()
	m.flush()
	if took := time.Since(start); took > c.RepairWait/2 {
		t.Errorf("the upload took %v", took)
	}
	eq(t, "f", m.mustGet("f") == want, true)
	eq(t, "events", len(m.events), 0)
}

// TestOpenFailsDuringUpload: Open ends with an error while the upload waits for the engine,
// or while a repair has begun. It must not hang, and the next one uploads the change.
func TestOpenFailsDuringUpload(t *testing.T) {
	t.Parallel()
	errNo := errors.New("test: no")
	for _, how := range []string{"refused", "refused offline", "refused in a repair", "no engine"} {
		t.Run(how, func(t *testing.T) {
			t.Parallel()
			good, want := moved(t)
			c, usual := good, good.Ingest
			var g gate
			reader := make(chan error, 1)
			c.Ingest = func(i *ingest.Config) {
				g = i.Backend.(gate)
				usual(i)
				if how == "no engine" { // ingest does not open without a store
					r := i.Reader
					go func() {
						_, err := r.ReadChunk(bg, metalog.PackedChunk(pack.Ref{Pack: pack.NewID(), Off: 100, Len: 10, Hash: pack.Sum([]byte("x"))}))
						reader <- err
					}()
					time.Sleep(100 * time.Millisecond)
					i.Backend = nil
				}
			}
			switch how {
			case "refused":
				c.Admit = func(context.Context, metalog.State) error { return errNo }
			case "refused offline", "refused in a repair":
				c.Admit = func(context.Context, metalog.State) error { return errDown }
				c.Offline = func(metalog.ID) error {
					if how == "refused in a repair" {
						g.d.repair(g.e, errNo)
						time.Sleep(50 * time.Millisecond)
					}
					return errNo
				}
			}
			start := time.Now()
			d, err := Open(bg, c)
			if err == nil {
				d.Close(bg)
				t.Fatal("it opens")
			}
			if took := time.Since(start); took > c.RepairWait/2 {
				t.Errorf("it took %v: %v", took, err)
			}
			if how == "no engine" {
				select {
				case err := <-reader:
					if err == nil {
						t.Error("a chunk that is nowhere was read")
					}
				case <-time.After(time.Second):
					t.Error("the reader still waits")
				}
			}
			m := boot(t, good)
			m.others = true
			m.flush()
			eq(t, "f", m.mustGet("f") == want, true)
		})
	}
}

// TestRepairDuringOpen: Open may have to be done with the engine before a repair closes it.
func TestRepairDuringOpen(t *testing.T) {
	t.Parallel()
	c, want := moved(t)
	var g gate
	usual, first := c.Ingest, true
	c.Ingest = func(i *ingest.Config) {
		if first {
			g, first = i.Backend.(gate), false
		}
		usual(i)
	}
	c.Admit = func(context.Context, metalog.State) error {
		if first { // before the first engine is ready
			return errDown
		}
		return nil
	}
	c.Offline = func(metalog.ID) error {
		g.d.repair(g.e, errors.New("test: broken"))
		time.Sleep(50 * time.Millisecond)
		return nil
	}
	m := boot(t, c)
	m.others = true
	m.flush()
	eq(t, "f", m.mustGet("f") == want, true)
	e := g.d.current()
	defer g.d.release(e)
	if e == g.e {
		t.Error("there was no repair: this tests nothing")
	}
}
