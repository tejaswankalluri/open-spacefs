package metalog_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"maps"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/importer"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// counting calls hook before each request that changes something.
type counting struct {
	store.Backend
	n    int
	hook func(n int)
}

func (c *counting) at() {
	c.n++
	if c.hook != nil {
		c.hook(c.n)
	}
}

func (c *counting) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	c.at()
	return c.Backend.Put(ctx, key, r, size)
}

func (c *counting) PutIfAbsent(ctx context.Context, key string, body []byte) (string, error) {
	c.at()
	return c.Backend.PutIfAbsent(ctx, key, body)
}

func (c *counting) PutIfMatch(ctx context.Context, key string, body []byte, etag string) (string, error) {
	c.at()
	return c.Backend.PutIfMatch(ctx, key, body, etag)
}

func (c *counting) Delete(ctx context.Context, key string) error {
	c.at()
	return c.Backend.Delete(ctx, key)
}

// TestNewerRootImporter: a later build raises the format of ROOT while a drive is
// imported, or while somebody goes back to the old one. Nothing is deleted, the
// newer ROOT stays, and nobody is told that it worked. The importer repeats failed
// requests after a while, so the test has a clock of its own.
func TestNewerRootImporter(t *testing.T) { synctest.Test(t, newerRootImporter) }

func newerRootImporter(t *testing.T) {
	const space = "sp"
	ctx := t.Context()
	fatal := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	put := func(b store.Backend, key string, data []byte) {
		t.Helper()
		fatal(b.Put(ctx, key, bytes.NewReader(data), int64(len(data))))
	}
	objects := func(b store.Backend) map[string]string {
		t.Helper()
		objs, err := b.List(ctx, "")
		fatal(err)
		out := map[string]string{}
		for _, o := range objs {
			out[o.Key] = o.ETag
		}
		return out
	}
	const body = `{"freeze":{}}`
	stone := fmt.Sprintf(`{"magic":"open-spacefs root","format":2,"sha256":"%x","body":%s}`, sha256.Sum256([]byte("2\n"+body)), body)

	// An old drive, locked for the move.
	drive := func() *store.Memory {
		b := store.NewMemory()
		for i := range 3 {
			data := []byte{byte(i)}
			m := &proto.Manifest{
				Version: 1, FileUUID: fmt.Sprint("id", i), Space: space, Path: fmt.Sprintf("d/f%d", i), Size: 1, BlockSize: 1 << 20, MtimeUnix: 100,
				Blocks: []proto.Block{{Key: pack.Sum(data).String(), Len: 1}},
			}
			var buf bytes.Buffer
			fatal(m.Encode(&buf))
			put(b, proto.BlockKey(space, m.Blocks[0].Key), data)
			put(b, proto.ManifestKey(space, m.FileUUID), buf.Bytes())
		}
		put(b, importer.FenceKey(space), []byte(importer.FenceBody))
		return b
	}
	options := func(b store.Backend) importer.Options { return importer.Options{Space: space, Backend: b, Host: "h"} }

	for name, run := range map[string]func(store.Backend) (finished bool, err error){
		"import": func(b store.Backend) (bool, error) {
			rep, err := importer.Import(ctx, options(b))
			return err == nil && rep.Finished, err
		},
		"go back": func(b store.Backend) (bool, error) {
			_, err := importer.GoBack(ctx, options(b), importer.GoBackOptions{})
			return false, err
		},
	} {
		func() {
			start := func() *store.Memory {
				b := drive()
				if name == "go back" {
					_, err := importer.Import(ctx, options(b))
					fatal(err)
				}
				return b
			}
			c := &counting{Backend: start()}
			_, err := run(c)
			fatal(err)
			total, met := c.n, 0
			for n := 1; n <= total+1; n++ {
				b := start()
				var was map[string]string
				var off atomic.Int64 // the store asks for the time in several goroutines
				b.SetClock(func() time.Time { return time.Now().Add(time.Duration(off.Load())) })
				raise := func() bool {
					rc, err := b.Get(ctx, metalog.RootKey(space), 0, 0)
					if store.IsNotFound(err) {
						return false // nobody can raise what is not there
					}
					fatal(err)
					now, err := io.ReadAll(rc)
					fatal(err)
					if strings.Contains(string(now), fmt.Sprint(`"format":`, metalog.RootFormatRemoved)) {
						return false // a repair does not touch a drive that is being removed
					}
					put(b, metalog.RootKey(space), []byte(stone))
					was = objects(b)
					off.Add(int64(metalog.RootMaxAge))
					return true
				}
				c := &counting{Backend: b, hook: func(i int) {
					if i == n && was == nil {
						raise()
					}
				}}
				finished, err := run(c)
				if n > total {
					if !raise() {
						continue
					}
					finished, err = run(b)
				}
				if was == nil {
					continue
				}
				met++
				if err == nil || !errors.Is(err, metalog.ErrUnsupported) && !errors.Is(err, metalog.ErrOutcomeUnknown) {
					t.Errorf(name+", write %d of %d: finished %v, %v", n, total, finished, err)
				}
				off.Add(int64(metalog.RootMaxAge))
				for range 2 {
					left := objects(b)
					for key, tag := range was {
						if left[key] != tag {
							t.Errorf(name+", write %d: %s was changed or deleted", n, key)
						}
					}
					// Again, and later: nothing at all.
					off.Add(int64(72 * time.Hour))
					if _, err := importer.Import(ctx, options(b)); !errors.Is(err, metalog.ErrUnsupported) {
						t.Errorf(name+", write %d: import: %v", n, err)
					}
					if rep, err := importer.GoBack(ctx, options(b), importer.GoBackOptions{}); !errors.Is(err, metalog.ErrUnsupported) || rep.Reopened || rep.Deleted > 0 {
						t.Errorf(name+", write %d: go back: %+v, %v", n, rep, err)
					}
					if !maps.Equal(left, objects(b)) {
						t.Errorf(name+", write %d: something was changed", n)
					}
				}
			}
			t.Logf("%s: %d of %d writes met a newer ROOT", name, met, total)
			if met == 0 {
				t.Error("this test shows nothing")
			}
		}()
	}
}
