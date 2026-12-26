package drive

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// late is a store whose clock can run ahead, so that a Log looks at ROOT again.
type late struct {
	*flaky
	by atomic.Int64
}

func (l *late) shift(ctx context.Context) (context.Context, func()) {
	at := new(store.ServerTime)
	return store.WithServerTime(ctx, at), func() {
		if t := at.Time(); !t.IsZero() {
			store.ReportServerTime(ctx, t.Add(time.Duration(l.by.Load())))
		}
	}
}

func (l *late) GetWithInfo(ctx context.Context, k string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	c, report := l.shift(ctx)
	defer report()
	return l.flaky.GetWithInfo(c, k, off, n)
}

func (l *late) Stat(ctx context.Context, k string) (store.ObjectInfo, error) {
	c, report := l.shift(ctx)
	defer report()
	return l.flaky.Stat(c, k)
}

func (l *late) PutIfAbsent(ctx context.Context, k string, b []byte) (string, error) {
	c, report := l.shift(ctx)
	defer report()
	return l.flaky.PutIfAbsent(c, k, b)
}

// objects returns all objects of a store, and restore puts them back.
func objects(t testing.TB, b store.Backend) map[string][]byte {
	t.Helper()
	list, err := b.List(bg, "")
	ok(t, err)
	out := map[string][]byte{}
	for _, o := range list {
		out[o.Key] = object(t, b, o.Key)
	}
	return out
}

func restore(t testing.TB, b store.Backend, objs map[string][]byte) {
	t.Helper()
	list, err := b.List(bg, "")
	ok(t, err)
	for _, o := range list {
		ok(t, b.Delete(bg, o.Key))
	}
	for k, v := range objs {
		_, err := b.PutIfAbsent(bg, k, v)
		ok(t, err)
	}
}

// raise returns ROOT as a later build may write it: of format 2, with a body that no
// build of today knows.
func raise(t testing.TB, root []byte) []byte {
	t.Helper()
	var f struct {
		Magic  string          `json:"magic"`
		Format int             `json:"format"`
		Sum    string          `json:"sha256"`
		Body   json.RawMessage `json:"body"`
	}
	ok(t, json.Unmarshal(root, &f))
	f.Format, f.Body = 2, json.RawMessage(`{"freeze":{"run":"x"}}`)
	sum := sha256.Sum256(fmt.Appendf(nil, "%d\n%s", f.Format, f.Body))
	f.Sum = hex.EncodeToString(sum[:])
	out, err := json.Marshal(&f)
	ok(t, err)
	if _, err := metalog.DecodeRoot(out); !errors.Is(err, metalog.ErrUnsupported) {
		t.Fatalf("ROOT of a later build: %v", err)
	}
	return out
}

// TestNotOurs changes ROOT under a drive that has changes to upload: a newer build
// raises its format, or the space is deleted and made again. That happens while it is
// mounted, just before a rebuild, or before it starts. In the end all is as before,
// and then everything has to land, once.
func TestNotOurs(t *testing.T) {
	for _, what := range []string{"newer", "other"} {
		for _, when := range []string{"mounted", "rebuild", "damaged", "start", "start without database"} {
			t.Run(what+"/"+when, func(t *testing.T) {
				t.Parallel()
				testNotOurs(t, what == "newer", when)
			})
		}
	}
}

// TestFlushAfterStop: the upload has stopped because of ROOT, which is right again, and
// nobody has asked for changes since. Flush and Close must not end with the old error.
func TestFlushAfterStop(t *testing.T) {
	for _, closes := range []bool{false, true} {
		t.Run(fmt.Sprintf("close %v", closes), func(t *testing.T) {
			t.Parallel()
			b := newStore()
			f := &late{flaky: &flaky{Backend: b}}
			c := testConfig(f, t.TempDir())
			c.Poll, c.PollIdle = time.Hour, time.Hour
			m := boot(t, c)
			ok(t, m.put("a", "a"))
			m.flush()
			key := metalog.RootKey("s")
			set := func(root []byte) {
				ok(t, b.Delete(bg, key))
				_, err := b.PutIfAbsent(bg, key, root)
				ok(t, err)
			}
			good := objects(t, b)[key]
			set(raise(t, good))
			f.by.Store(int64(2 * time.Hour)) // so that the next commit reads ROOT again
			ok(t, m.put("b", "b"))
			if err := m.Flush(bg); !errors.Is(err, ingest.ErrStopped) {
				t.Fatalf("with a wrong ROOT: %v", err)
			}
			set(good)
			if closes {
				ok(t, m.Close(bg))
			} else {
				ok(t, m.Flush(bg))
			}
			o := boot(t, testConfig(b, t.TempDir()))
			if d := diffTrees(o.tree(), map[string]string{"a": "644 a", "b": "644 b"}); d != "" {
				t.Error(d)
			}
		})
	}
}

func testNotOurs(t *testing.T, newer bool, when string) {
	b := newStore()
	f := &late{flaky: &flaky{Backend: b}}
	c := testConfig(f, t.TempDir())
	m := boot(t, c)
	ok(t, m.put("old", "old"))
	ok(t, m.mkdir("d"))
	m.flush()
	f.down.Store(true)
	ok(t, m.put("d/pending", "pending"))
	ok(t, m.rename("old", "renamed"))
	want := map[string]string{"d/": "755", "d/pending": "644 pending", "renamed": "644 old"}
	starts := strings.HasPrefix(when, "start")
	if starts {
		m.halt(50 * time.Millisecond)
	}
	if when == "start without database" {
		ok(t, os.RemoveAll(filepath.Join(c.Dir, "ns")))
	}

	before := objects(t, b)
	key := metalog.RootKey("s")
	others := map[string]string{}
	if newer {
		raised := raise(t, before[key])
		ok(t, b.Delete(bg, key))
		_, err := b.PutIfAbsent(bg, key, raised)
		ok(t, err)
	} else {
		restore(t, b, nil)
		o := boot(t, testConfig(b, t.TempDir()))
		for i := range 12 { // longer than the old log
			ok(t, o.put(fmt.Sprint("other", i), "other"))
			o.flush()
			others[fmt.Sprint("other", i)] = "644 other"
		}
		o.halt(time.Second)
	}
	during := objects(t, b)
	f.by.Store(int64(2 * time.Hour))

	text := "This space was changed by a newer version of ospacefs. Update it on this computer."
	if !newer {
		text = "This is a different space with the same name."
	}
	usable := true // files can be read
	switch when {
	case "mounted":
		f.down.Store(false)
	case "rebuild":
		// As if the log did not fit, with the store back at the same moment.
		e, err := m.acquire(bg)
		ok(t, err)
		f.down.Store(false)
		m.repair(e, metalog.ErrDiverged)
		m.release(e)
	case "damaged":
		ok(t, m.engine().ns.Condemn(errors.New("test")))
		f.down.Store(false)
		usable = false
	default:
		f.down.Store(false)
		c.StartWait = 10 * time.Second
		d, err := Open(bg, c)
		if newer && when == "start" {
			ok(t, err)
			if err := d.Close(bg); !errors.Is(err, ErrNotUploaded) {
				t.Fatalf("close: %v", err)
			}
			m = boot(t, c)
			break
		}
		var se *StartError
		if !errors.As(err, &se) || !strings.HasPrefix(se.Text, text) {
			t.Fatalf("start: %v", err)
		}
		if when == "start" && !strings.Contains(se.Text, "3 changes") && !strings.Contains(se.Text, "2 changes") {
			t.Errorf("it does not say how many: %s", se.Text)
		}
		t.Log(se.Text)
		m = nil
	}
	if m != nil {
		eventually(t, "the reason in Status", func() error {
			s := m.Status(bg)
			if !strings.HasPrefix(s.Problem, text) {
				return fmt.Errorf("%q, %v, %v", s.Problem, s.ReadOnly, s.Repairing)
			}
			if newer != (s.Newer != nil) || newer != (s.ReadOnly == nil) {
				return fmt.Errorf("newer %v, read only %v", s.Newer, s.ReadOnly)
			}
			return nil
		})
		t.Log(m.Status(bg).Problem)
		if usable {
			eventually(t, "an engine", func() error { _, err := m.get("d/pending"); return err })
			if d := diffTrees(m.tree(), want); d != "" {
				t.Fatal(d)
			}
			err := m.put("d/more", "more")
			if newer {
				ok(t, err) // saved here, and has to land in the end
				want["d/more"] = "644 more"
			} else {
				eq(t, "saving into another drive", Errno(err), syscall.EROFS)
			}
		} else {
			_, _ = m.get("d/pending") // may have begun to wait for the repair
			start := time.Now()
			_, err := m.get("d/pending")
			if err == nil {
				t.Fatal("reads without a database")
			}
			if d := time.Since(start); d > 2*time.Second {
				t.Errorf("a call takes %v", d)
			}
		}
		time.Sleep(300 * time.Millisecond) // it goes on trying
		start := time.Now()
		if err := m.Flush(bg); err == nil || time.Since(start) > 2*time.Second && usable {
			t.Errorf("flush: %v after %v", err, time.Since(start))
		}
	}
	// Nothing went where it does not belong. A segment that was on its way may get
	// into the log that a newer build has frozen, which allows for that. While it is
	// mounted, packs may go up until the log is read again. Not so after a start.
	for k, v := range objects(t, b) {
		if old, ok := during[k]; ok && !bytes.Equal(old, v) {
			t.Errorf("%s has changed", k)
		} else if !ok && !(newer && strings.HasPrefix(k, metalog.LogPrefix("s"))) && (starts || !strings.Contains(k, "/packs/")) {
			t.Errorf("new object %s", k)
		}
	}
	if !newer {
		o := boot(t, testConfig(b, t.TempDir()))
		if d := diffTrees(o.tree(), others); d != "" {
			t.Fatalf("the other drive: %s", d)
		}
		o.halt(time.Second)
	}

	// As it was, but with what has been uploaded meanwhile.
	if newer {
		ok(t, b.Delete(bg, key))
		_, err := b.PutIfAbsent(bg, key, before[key])
		ok(t, err)
	} else {
		restore(t, b, before)
	}
	if m == nil {
		m = boot(t, c)
	}
	eventually(t, "all right again", func() error {
		if s := m.Status(bg); s.Problem != "" || !s.Connected || s.Repairing != nil {
			return fmt.Errorf("%q, %v", s.Problem, s.Repairing)
		}
		return nil
	})
	m.flush()
	o := boot(t, testConfig(b, t.TempDir()))
	for _, x := range []*machine{m, o} {
		if d := diffTrees(x.tree(), want); d != "" {
			t.Fatal(d)
		}
	}
	eq(t, "events", len(m.events), 0)
	m.atRest()
}
