package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// forEachBackend runs fn against every adapter, S3 with and without a prefix.
func forEachBackend(t *testing.T, fn func(t *testing.T, b Backend)) {
	t.Run("memory", func(t *testing.T) { fn(t, NewMemory()) })
	t.Run("s3", func(t *testing.T) { fn(t, newFakeS3(t).open("")) })
	t.Run("s3-prefix", func(t *testing.T) {
		f := newFakeS3(t)
		// Neighbours of the prefix must never be visible.
		for _, k := range []string{"roo", "root", "root-2/a", "root0/a", "rootz"} {
			f.store(k, []byte("neighbour"))
		}
		fn(t, f.open("root"))
	})
}

func put(t *testing.T, b Backend, key, body string) {
	t.Helper()
	if err := b.Put(t.Context(), key, strings.NewReader(body), int64(len(body))); err != nil {
		t.Fatal(err)
	}
}

func keysOf(objs []ObjectInfo) []string {
	out := []string{}
	for _, o := range objs {
		out = append(out, o.Key)
	}
	return out
}

func TestConformanceGet(t *testing.T) {
	forEachBackend(t, func(t *testing.T, b Backend) {
		put(t, b, "d/ten", "0123456789")
		put(t, b, "d/empty", "")
		for _, c := range []struct {
			key         string
			off, length int64
			want        string
			err         error
		}{
			{"d/ten", 0, -1, "0123456789", nil},
			{"d/ten", 0, 0, "0123456789", nil},
			{"d/ten", 0, 1, "0", nil},
			{"d/ten", 0, 10, "0123456789", nil},
			{"d/ten", 0, 99, "0123456789", nil},
			{"d/ten", 1, 1, "1", nil},
			{"d/ten", 4, 0, "456789", nil},
			{"d/ten", 7, 99, "789", nil},
			{"d/ten", 3, math.MaxInt64, "3456789", nil},
			{"d/ten", 9, 1, "9", nil},
			{"d/ten", 10, 0, "", nil},
			{"d/ten", 10, 5, "", nil},
			{"d/ten", 11, 0, "", ErrOutOfRange},
			{"d/ten", 11, 5, "", ErrOutOfRange},
			{"d/empty", 0, 0, "", nil},
			{"d/empty", 0, 5, "", nil},
			{"d/empty", 1, 0, "", ErrOutOfRange},
			{"d/none", 0, 0, "", ErrNotFound},
			{"d/none", 5, 5, "", ErrNotFound},
		} {
			name := fmt.Sprintf("%s(%d,%d)", c.key, c.off, c.length)
			rc, info, err := b.GetWithInfo(t.Context(), c.key, c.off, c.length)
			if c.err != nil {
				if !errors.Is(err, c.err) {
					t.Errorf("%s: err = %v, want %v", name, err, c.err)
				}
				if _, err := b.Get(t.Context(), c.key, c.off, c.length); !errors.Is(err, c.err) {
					t.Errorf("%s: Get err = %v, want %v", name, err, c.err)
				}
				continue
			}
			if err != nil {
				t.Errorf("%s: %v", name, err)
				continue
			}
			got, err := io.ReadAll(rc)
			rc.Close()
			if err != nil || string(got) != c.want {
				t.Errorf("%s = %q, %v; want %q", name, got, err, c.want)
			}
			st, err := b.Stat(t.Context(), c.key)
			if err != nil {
				t.Fatal(err)
			}
			if info.Key != c.key || info.Size != st.Size || info.ETag != st.ETag || info.ETag == "" ||
				!info.ModTime.Equal(st.ModTime) || info.ModTime.IsZero() {
				t.Errorf("%s: info = %+v, stat = %+v", name, info, st)
			}
			if got := mustGet(t, b, c.key, c.off, c.length); got != c.want {
				t.Errorf("%s: Get = %q, want %q", name, got, c.want)
			}
		}
		if _, err := b.Get(t.Context(), "d/ten", -1, 1); err == nil {
			t.Error("negative offset accepted")
		}
	})
}

func TestConformanceConditionalPut(t *testing.T) {
	forEachBackend(t, func(t *testing.T, b Backend) {
		ctx := t.Context()
		e1, err := b.PutIfAbsent(ctx, "log/1", []byte("aaa"))
		if err != nil || e1 == "" {
			t.Fatalf("create = %q, %v", e1, err)
		}
		if st, err := b.Stat(ctx, "log/1"); err != nil || st.ETag != e1 {
			t.Fatalf("stat = %+v, %v; want etag %s", st, err, e1)
		}
		if _, err := b.PutIfAbsent(ctx, "log/1", []byte("bbb")); !IsPreconditionFailed(err) || IsTransient(err) {
			t.Fatalf("create existing: %v", err)
		}
		// Same length on purpose: the ETag must depend on the content.
		e2, err := b.PutIfMatch(ctx, "log/1", []byte("ccc"), e1)
		if err != nil || e2 == e1 {
			t.Fatalf("cas = %q, %v", e2, err)
		}
		if _, err := b.PutIfMatch(ctx, "log/1", []byte("ddd"), e1); !IsPreconditionFailed(err) {
			t.Fatalf("stale cas: %v", err)
		}
		if got := mustGet(t, b, "log/1", 0, 0); got != "ccc" {
			t.Fatalf("body = %q", got)
		}
		if _, err := b.PutIfMatch(ctx, "log/none", []byte("x"), e1); !IsPreconditionFailed(err) || IsNotFound(err) {
			t.Fatalf("cas on missing key: %v", err)
		}
		if _, err := b.Stat(ctx, "log/none"); !IsNotFound(err) {
			t.Fatalf("failed cas created the key: %v", err)
		}
		for _, bad := range []string{"", "*", `"` + e2 + `"`} {
			if _, err := b.PutIfMatch(ctx, "log/1", []byte("x"), bad); err == nil || IsPreconditionFailed(err) {
				t.Errorf("etag %q: err = %v, want an argument error", bad, err)
			}
		}

		if _, err := b.PutIfAbsent(ctx, "log/empty", nil); err != nil {
			t.Fatalf("create empty: %v", err)
		}
		if err := b.Delete(ctx, "log/1"); err != nil {
			t.Fatal(err)
		}
		if _, err := b.PutIfAbsent(ctx, "log/1", []byte("again")); err != nil {
			t.Fatalf("create after delete: %v", err)
		}

		// ETags from every source are interchangeable.
		put(t, b, "log/2", "v1")
		_, info, err := b.GetWithInfo(ctx, "log/2", 1, 1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := b.PutIfMatch(ctx, "log/2", []byte("v2"), info.ETag); err != nil {
			t.Fatalf("cas with GetWithInfo etag: %v", err)
		}
		objs, err := b.List(ctx, "log/2")
		if err != nil || len(objs) != 1 {
			t.Fatalf("list = %v, %v", objs, err)
		}
		if _, err := b.PutIfMatch(ctx, "log/2", []byte("v3"), objs[0].ETag); err != nil {
			t.Fatalf("cas with List etag: %v", err)
		}
	})
}

func TestConformanceBadKeysAreDefiniteErrors(t *testing.T) {
	forEachBackend(t, func(t *testing.T, b Backend) {
		for _, key := range []string{"", "/", strings.Repeat("k", 1025), "bad\xff"} {
			_, e1 := b.PutIfAbsent(t.Context(), key, []byte("x"))
			_, e2 := b.PutIfMatch(t.Context(), key, []byte("x"), "abc")
			for _, err := range []error{e1, e2} {
				if err == nil || errors.Is(err, ErrAmbiguousWrite) || IsPreconditionFailed(err) || IsTransient(err) {
					t.Errorf("key %.10q: err = %v, want a permanent error", key, err)
				}
			}
		}
	})
}

func TestConformanceCancelledContext(t *testing.T) {
	forEachBackend(t, func(t *testing.T, b Backend) {
		put(t, b, "k", "v")
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, getErr := b.Get(ctx, "k", 0, 0)
		_, listErr := b.ListAfter(ctx, "", "", 1)
		_, putErr := b.PutIfAbsent(ctx, "new", []byte("x"))
		for name, err := range map[string]error{"get": getErr, "list": listErr, "put": putErr} {
			if !errors.Is(err, context.Canceled) || errors.Is(err, ErrAmbiguousWrite) {
				t.Errorf("%s: err = %v, want context.Canceled", name, err)
			}
		}
	})
}

func TestConformanceCheckConditionalWrites(t *testing.T) {
	forEachBackend(t, func(t *testing.T, b Backend) {
		for _, prefix := range []string{"", "v3/check", "v3/check/"} {
			if err := CheckConditionalWrites(t.Context(), b, prefix); err != nil {
				t.Errorf("prefix %q: %v", prefix, err)
			}
		}
		if objs, err := b.List(t.Context(), ""); err != nil || len(objs) != 0 {
			t.Errorf("left behind: %q, %v", keysOf(objs), err)
		}
	})
}

func TestConformanceCreateRace(t *testing.T) {
	forEachBackend(t, func(t *testing.T, b Backend) {
		const writers = 32
		var wg sync.WaitGroup
		var wins atomic.Int64
		var winner atomic.Value
		start := make(chan struct{})
		for i := range writers {
			wg.Go(func() {
				<-start
				body := fmt.Sprintf("writer-%d", i)
				switch _, err := b.PutIfAbsent(t.Context(), "seg", []byte(body)); {
				case err == nil:
					wins.Add(1)
					winner.Store(body)
				case !IsPreconditionFailed(err):
					t.Errorf("writer %d: %v", i, err)
				}
			})
		}
		close(start)
		wg.Wait()
		if wins.Load() != 1 {
			t.Fatalf("%d winners, want 1", wins.Load())
		}
		if got := mustGet(t, b, "seg", 0, 0); got != winner.Load() {
			t.Fatalf("stored %q, winner %q", got, winner.Load())
		}
	})
}

func TestConformanceCASCounter(t *testing.T) {
	forEachBackend(t, func(t *testing.T, b Backend) {
		const workers, each = 8, 10
		put(t, b, "ROOT", "0")
		var wg sync.WaitGroup
		for range workers {
			wg.Go(func() {
				for done := 0; done < each; {
					rc, info, err := b.GetWithInfo(t.Context(), "ROOT", 0, 0)
					if err != nil {
						t.Error(err)
						return
					}
					data, err := io.ReadAll(rc)
					rc.Close()
					n, perr := strconv.Atoi(string(data))
					if err != nil || perr != nil {
						t.Error(err, perr)
						return
					}
					_, err = b.PutIfMatch(t.Context(), "ROOT", []byte(strconv.Itoa(n+1)), info.ETag)
					if err == nil {
						done++
					} else if !IsPreconditionFailed(err) {
						t.Error(err)
						return
					}
				}
			})
		}
		wg.Wait()
		if got := mustGet(t, b, "ROOT", 0, 0); got != strconv.Itoa(workers*each) {
			t.Fatalf("counter = %s, want %d", got, workers*each)
		}
	})
}

func TestConformanceListAfter(t *testing.T) {
	forEachBackend(t, func(t *testing.T, b Backend) {
		ctx := t.Context()
		all := []string{"log/", "log/01", "log/02", "log/02/x", "log/03 +%&é", "log/04"}
		for _, k := range append([]string{"loa", "log", "loh"}, all...) {
			put(t, b, k, k)
		}
		for _, c := range []struct {
			prefix, after string
			limit         int
			want          []string
		}{
			{"log/", "", 0, all},
			{"log/", "", 2, all[:2]},
			{"log/", "log/01", 2, all[2:4]},
			{"log/", "log/01", len(all), all[2:]},
			{"log/", "log/015", 1, all[2:3]}, // after need not exist
			{"log/", "log/04", 3, nil},
			{"log/", "a", 1, all[:1]}, // before the prefix
			{"log/", "zz", 0, nil},    // past the prefix
			{"", "log/04", 0, []string{"loh"}},
			{"", "", 1, []string{"loa"}},
			{"none/", "", 5, nil},
		} {
			got, err := b.ListAfter(ctx, c.prefix, c.after, c.limit)
			if err != nil || !slices.Equal(keysOf(got), c.want) {
				t.Errorf("ListAfter(%q,%q,%d) = %q, %v; want %q", c.prefix, c.after, c.limit, keysOf(got), err, c.want)
			}
		}
		full, err := b.List(ctx, "")
		if err != nil || len(full) != len(all)+3 {
			t.Fatalf("List(\"\") = %q, %v", keysOf(full), err)
		}
		var paged []string
		for after := ""; ; {
			page, err := b.ListAfter(ctx, "", after, 2)
			if err != nil {
				t.Fatal(err)
			}
			paged = append(paged, keysOf(page)...)
			if len(page) < 2 {
				break
			}
			after = page[1].Key
		}
		if !slices.Equal(paged, keysOf(full)) {
			t.Fatalf("paged = %q, full = %q", paged, keysOf(full))
		}
		st, err := b.Stat(ctx, "log/01")
		if err != nil {
			t.Fatal(err)
		}
		got, err := b.ListAfter(ctx, "log/01", "", 1)
		if err != nil || len(got) != 1 || got[0].Size != st.Size || got[0].ETag != st.ETag ||
			got[0].ModTime.Sub(st.ModTime).Abs() > time.Second {
			t.Fatalf("list info = %+v, %v; stat %+v", got, err, st)
		}
	})
}

func TestMemoryConditionalPutCopiesBodyAndHonoursClose(t *testing.T) {
	m := NewMemory()
	body := []byte("abc")
	if _, err := m.PutIfAbsent(t.Context(), "k", body); err != nil {
		t.Fatal(err)
	}
	copy(body, bytes.Repeat([]byte("x"), 3))
	if got := mustGet(t, m, "k", 0, 0); got != "abc" {
		t.Fatalf("stored body aliased the caller's: %q", got)
	}
	m.Close()
	if _, err := m.PutIfAbsent(t.Context(), "k2", body); err == nil {
		t.Fatal("put after close succeeded")
	}
}
