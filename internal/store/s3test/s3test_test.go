package s3test_test

import (
	"bytes"
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/store/s3test"
)

const childEnv = "S3TEST_ENDPOINT"

// TestMain is also a client in a process of its own, which stores one object.
func TestMain(m *testing.M) {
	url := os.Getenv(childEnv)
	if url == "" {
		os.Exit(m.Run())
	}
	b, err := store.OpenS3(config.Storage{
		Endpoint: url, Bucket: s3test.Bucket, Region: "us-east-1", AccessKeyID: s3test.AccessKey, SecretAccessKey: "x",
	})
	if err == nil {
		_, err = b.PutIfAbsent(context.Background(), "k", []byte("from the child"))
	}
	if err != nil {
		os.Exit(1)
	}
	os.Exit(0)
}

// both runs test with the bucket in memory and in a folder. newServer makes a new one.
func both(t *testing.T, test func(t *testing.T, newServer func(*testing.T) *s3test.Server)) {
	t.Run("memory", func(t *testing.T) {
		test(t, func(t *testing.T) *s3test.Server { return s3test.New(t, "") })
	})
	t.Run("folder", func(t *testing.T) {
		test(t, func(t *testing.T) *s3test.Server { return s3test.New(t, t.TempDir()) })
	})
}

func open(t *testing.T, s *s3test.Server) *store.S3 {
	t.Helper()
	b, err := store.OpenS3(s.Storage("p"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	return b
}

func read(b *store.S3, key string, off, n int64) (string, error) {
	rc, err := b.Get(context.Background(), key, off, n)
	if err != nil {
		return "", err
	}
	defer rc.Close()
	data, err := io.ReadAll(rc)
	return string(data), err
}

func TestKilledClient(t *testing.T) { both(t, testKilledClient) }

func testKilledClient(t *testing.T, newServer func(*testing.T) *s3test.Server) {
	for _, c := range []struct {
		name   string
		after  bool
		stored bool
	}{{"before the PUT", false, false}, {"after the PUT, before the answer", true, true}} {
		t.Run(c.name, func(t *testing.T) {
			s := newServer(t)
			child := exec.Command(os.Args[0])
			child.Env = append(os.Environ(), childEnv+"="+s.HTTP.URL)
			started := make(chan struct{})
			kill := func(_ http.ResponseWriter, r *http.Request, _ string) bool {
				if r.Method != http.MethodPut {
					return false
				}
				<-started
				_ = child.Process.Kill()
				_ = child.Wait()
				return true
			}
			if c.after {
				s.After = kill
			} else {
				s.Before = kill
			}
			if err := child.Start(); err != nil {
				t.Fatal(err)
			}
			close(started)
			for deadline := time.Now().Add(20 * time.Second); s.Counts()["PUT"] == 0; time.Sleep(10 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("the child sends nothing")
				}
			}
			s.HTTP.Close() // waits for the hook
			if how := child.ProcessState.String(); how != "signal: killed" {
				t.Errorf("the child ended with %s", how)
			}
			if _, data, ok := s.Get("k"); ok != c.stored || ok && string(data) != "from the child" {
				t.Errorf("stored: %v, %q", ok, data)
			}
			if n := s.Counts()["PUT"]; n != 1 {
				t.Errorf("%d PUTs", n)
			}
		})
	}
}

func TestBucketInFolder(t *testing.T) {
	dir := t.TempDir()
	first := s3test.New(t, dir)
	b := open(t, first)
	big := bytes.Repeat([]byte("0123456789"), 300_000)
	for key, data := range map[string][]byte{"a/ü %2F?": []byte("x"), "empty": nil, "big": big, "gone": []byte("y")} {
		if err := b.Put(t.Context(), key, bytes.NewReader(data), int64(len(data))); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Delete(t.Context(), "gone"); err != nil {
		t.Fatal(err)
	}
	was, err := b.Stat(t.Context(), "big")
	if err != nil {
		t.Fatal(err)
	}
	first.HTTP.Close()
	if err := os.WriteFile(dir+"/half.new", []byte("{"), 0o600); err != nil { // killed while it wrote
		t.Fatal(err)
	}

	s := s3test.New(t, dir)
	b = open(t, s)
	if got, want := s.Keys(""), []string{"p/a/ü %2F?", "p/big", "p/empty"}; !slices.Equal(got, want) {
		t.Errorf("keys %q, want %q", got, want)
	}
	if now, err := b.Stat(t.Context(), "big"); err != nil || now != was {
		t.Errorf("big: %+v, %v; was %+v", now, err, was)
	}
	if got, err := read(b, "big", 2_999_995, 5); err != nil || got != "56789" {
		t.Errorf("range: %q, %v", got, err)
	}
	if got, err := read(b, "empty", 0, 0); err != nil || got != "" {
		t.Errorf("empty: %q, %v", got, err)
	}
	// Conditions still know the version.
	if _, err := b.PutIfMatch(t.Context(), "big", []byte("new"), strings.Repeat("0", 32)); !store.IsPreconditionFailed(err) {
		t.Errorf("wrong version: %v", err)
	}
	if _, err := b.PutIfMatch(t.Context(), "big", []byte("new"), was.ETag); err != nil {
		t.Errorf("right version: %v", err)
	}
	if got, err := read(b, "big", 0, 0); err != nil || got != "new" {
		t.Errorf("after the change: %q, %v", got, err)
	}
}

func TestFaults(t *testing.T) { both(t, testFaults) }

func testFaults(t *testing.T, newServer func(*testing.T) *s3test.Server) {
	put := func(s *s3test.Server) error {
		_, err := open(t, s).PutIfAbsent(t.Context(), "k", []byte("x"))
		return err
	}
	stored := func(s *s3test.Server) bool { return len(s.Keys("p/k")) == 1 }

	t.Run("lost answer", func(t *testing.T) {
		s := newServer(t)
		s.Lose = 1
		if err := put(s); !errors.Is(err, store.ErrAmbiguousWrite) || !stored(s) {
			t.Errorf("%v, stored %v", err, stored(s))
		}
	})
	t.Run("refused", func(t *testing.T) {
		s := newServer(t)
		s.Fail = 1
		if err := put(s); err == nil || stored(s) {
			t.Errorf("%v, stored %v", err, stored(s))
		}
	})
	t.Run("down and up", func(t *testing.T) {
		s := newServer(t)
		s.SetDown(true)
		if err := put(s); err == nil || stored(s) {
			t.Errorf("down: %v, stored %v", err, stored(s))
		}
		s.SetDown(false)
		if err := put(s); err != nil || !stored(s) {
			t.Errorf("up: %v, stored %v", err, stored(s))
		}
	})
	t.Run("wrong access key", func(t *testing.T) {
		s := newServer(t)
		cfg := s.Storage("p")
		cfg.AccessKeyID = "other"
		b, err := store.OpenS3(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()
		if _, err := b.Stat(t.Context(), "k"); err == nil || store.IsNotFound(err) {
			t.Errorf("%v", err)
		}
	})
	t.Run("latency and clock", func(t *testing.T) {
		s := newServer(t)
		s.Latency = 60 * time.Millisecond
		s.Now = func() time.Time { return time.Now().Add(-time.Hour) }
		var at store.ServerTime
		start := time.Now()
		_, _ = open(t, s).Stat(store.WithServerTime(t.Context(), &at), "k")
		if d := time.Since(start); d < s.Latency {
			t.Errorf("took %v", d)
		}
		if off := time.Since(at.Time()); off < 59*time.Minute || off > 61*time.Minute {
			t.Errorf("the server is %v behind", off)
		}
	})
}

func TestCounts(t *testing.T) { both(t, testCounts) }

func testCounts(t *testing.T, newServer func(*testing.T) *s3test.Server) {
	s := newServer(t)
	b := open(t, s)
	_ = b.Put(t.Context(), "k", strings.NewReader("x"), 1)
	_, _ = b.List(t.Context(), "")
	_, _ = read(b, "k", 0, 0)
	_, _ = b.Stat(t.Context(), "k")
	_ = b.Delete(t.Context(), "k")
	if c := s.Counts(); len(c) != 5 || c["PUT"] != 1 || c["LIST"] != 1 || c["GET"] != 1 || c["HEAD"] != 1 || c["DELETE"] != 1 {
		t.Errorf("%v", c)
	}
}

// What has arrived takes effect, also if the client has given up meanwhile.
func TestLateRequests(t *testing.T) { both(t, testLateRequests) }

func testLateRequests(t *testing.T, newServer func(*testing.T) *s3test.Server) {
	for name, send := range map[string]func(context.Context, *store.S3) error{
		"put": func(ctx context.Context, b *store.S3) error {
			_, err := b.PutIfAbsent(ctx, "new", bytes.Repeat([]byte("x"), 1<<20))
			return err
		},
		"delete": func(ctx context.Context, b *store.S3) error { return b.Delete(ctx, "old") },
	} {
		t.Run(name, func(t *testing.T) {
			s := newServer(t)
			s.Put("p/old", []byte("x"))
			s.Latency = 500 * time.Millisecond
			ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
			defer cancel()
			if err := send(ctx, open(t, s)); err == nil {
				t.Fatal("the client did not give up")
			}
			want := map[string][]string{"put": {"p/new", "p/old"}, "delete": nil}[name]
			if slices.Equal(s.Keys(""), want) {
				t.Fatal("too early")
			}
			for end := time.Now().Add(10 * time.Second); !slices.Equal(s.Keys(""), want); time.Sleep(10 * time.Millisecond) {
				if time.Now().After(end) {
					t.Fatalf("%v, want %v", s.Keys(""), want)
				}
			}
		})
	}
}

// The time of an answer is that at which it is sent, by the clock of the server.
func TestDateOfAnswer(t *testing.T) { both(t, testDateOfAnswer) }

func testDateOfAnswer(t *testing.T, newServer func(*testing.T) *s3test.Server) {
	s := newServer(t)
	now := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	s.Now = func() time.Time { return now }
	s.Put("p/k", []byte("old"))
	s.Before = func(_ http.ResponseWriter, r *http.Request, _ string) bool {
		if r.Method == http.MethodHead { // while the request is on its way
			s.Set(func(*s3test.Server) { now = now.Add(time.Minute) })
			s.Put("p/k", []byte("new"))
		}
		return false
	}
	var at store.ServerTime
	info, err := open(t, s).Stat(store.WithServerTime(t.Context(), &at), "k")
	if err != nil {
		t.Fatal(err)
	}
	if !at.Time().Equal(info.ModTime) || !info.ModTime.Equal(time.Date(2030, 1, 2, 3, 5, 5, 0, time.UTC)) {
		t.Errorf("answered at %v, object of %v", at.Time().UTC(), info.ModTime.UTC())
	}
}

// Both kinds of bucket give the same answers to the same requests.
func TestSameAnswers(t *testing.T) {
	now := time.Date(2030, 1, 2, 3, 4, 5, 678, time.UTC)
	var servers []*s3test.Server
	for _, dir := range []string{"", t.TempDir()} {
		s := s3test.New(t, dir)
		s.PageSize = 3
		s.Now = func() time.Time { return now }
		servers = append(servers, s)
	}
	send := func(s *s3test.Server, method, target, body string, header http.Header) string {
		r, err := http.NewRequest(method, s.HTTP.URL+"/"+s3test.Bucket+"/"+target, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		r.Header = header.Clone()
		r.Header.Set("Authorization", "Credential="+s3test.AccessKey+"/")
		a, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer a.Body.Close()
		data, err := io.ReadAll(a.Body)
		return fmt.Sprintf("%d %v %d %q %v", a.StatusCode, a.Header, a.ContentLength, data, err)
	}
	const seed = 5
	rnd := rand.New(rand.NewPCG(seed, 0))
	keys := []string{"a", "a/b", "a/%C3%BC%20x", "b", "c/1", "c/2", "c/3", "c/4"}
	seen := map[string]int{}
	for i := range 4000 {
		if i%7 == 0 {
			now = now.Add(time.Duration(rnd.IntN(3e9)))
		}
		if i%400 == 0 {
			strict, ignore, noLength := rnd.IntN(2) == 0, rnd.IntN(4) == 0, rnd.IntN(3) == 0
			for _, s := range servers {
				s.Set(func(s *s3test.Server) { s.StrictRange, s.IgnoreRange, s.NoLength = strict, ignore, noLength })
			}
		}
		key := keys[rnd.IntN(len(keys))]
		body := strings.Repeat(fmt.Sprint(rnd.IntN(4)), rnd.IntN(3)*3000)
		h := http.Header{}
		method, target := http.MethodPut, key
		switch rnd.IntN(8) {
		case 0:
		case 1:
			h.Set("If-None-Match", "*")
		case 2:
			etag := fmt.Sprintf("%x", md5.Sum([]byte(body)))
			if o, _, ok := servers[0].Get(strings.NewReplacer("%C3%BC", "ü", "%20", " ").Replace(key)); ok && rnd.IntN(3) > 0 {
				etag = strings.Trim(o.ETag, `"`)
			}
			h.Set("If-Match", `"`+etag+`"`)
		case 3:
			method, body = http.MethodDelete, ""
		case 4:
			method, body = http.MethodHead, ""
		case 5, 6:
			method, body = http.MethodGet, ""
			if rnd.IntN(3) > 0 {
				first := rnd.IntN(7000)
				h.Set("Range", fmt.Sprintf("bytes=%d-%d", first, first+rnd.IntN(4000)))
			}
		case 7:
			method, body = http.MethodGet, ""
			target = "?list-type=2&encoding-type=url&prefix=" + []string{"", "a", "c/", "none"}[rnd.IntN(4)]
			if rnd.IntN(2) == 0 {
				target += "&continuation-token=tok:" + key
			}
		}
		one, two := send(servers[0], method, target, body, h), send(servers[1], method, target, body, h)
		if one != two {
			t.Fatalf("request %d, %s %s %v:\n%s\n%s", i, method, target, h, one, two)
		}
		seen[method+" "+one[:3]]++
	}
	for _, want := range []string{"PUT 200", "PUT 412", "PUT 404", "GET 200", "GET 206", "GET 416", "GET 404", "HEAD 200", "HEAD 404", "DELETE 204"} {
		if seen[want] == 0 {
			t.Errorf("never %s", want)
		}
	}
	t.Log(seen)
}

// A read gets one version, whole, while others replace and delete the object, and only
// one of those who write at once under a condition succeeds.
func TestAtOnce(t *testing.T) { both(t, atOnce) }

func atOnce(t *testing.T, newServer func(*testing.T) *s3test.Server) {
	s := newServer(t)
	b := open(t, s)
	const size = 200_000
	version := func(c byte) []byte { return bytes.Repeat([]byte{c}, size) }
	s.Put("p/k", version('a'))
	var writers, readers sync.WaitGroup
	done := make(chan struct{})
	writers.Go(func() {
		for i := range 300 {
			if i%5 == 4 {
				s.Delete("p/k")
			}
			s.Put("p/k", version(byte('a'+i%26)))
		}
	})
	for range 4 {
		readers.Go(func() {
			for n := 0; ; n++ {
				select {
				case <-done:
					return
				default:
				}
				got, err := read(b, "k", 0, 0)
				if store.IsNotFound(err) {
					continue
				}
				if err != nil || len(got) != size || strings.Count(got, got[:1]) != size {
					t.Errorf("%d bytes, %v", len(got), err)
					return
				}
			}
		})
	}
	writers.Wait()
	close(done)
	readers.Wait()

	for round := range 20 {
		o, _, _ := s.Get("p/k")
		var won atomic.Int64
		for i := range 8 {
			writers.Go(func() {
				_, err := b.PutIfMatch(t.Context(), "k", fmt.Appendf(nil, "%d %d", round, i), strings.Trim(o.ETag, `"`))
				if err == nil {
					won.Add(1)
				} else if !store.IsPreconditionFailed(err) {
					t.Error(err)
				}
			})
		}
		writers.Wait()
		if won.Load() != 1 {
			t.Fatalf("%d of 8 have replaced one version", won.Load())
		}
	}
}

// An object that Get has returned can be put back, also if it was replaced meanwhile.
func TestPutBack(t *testing.T) { both(t, putBack) }

func putBack(t *testing.T, newServer func(*testing.T) *s3test.Server) {
	s := newServer(t)
	s.Put("k", []byte("old"))
	o, _, _ := s.Get("k")
	s.Put("k", []byte("newer"))
	s.Delete("k")
	s.PutObject("k", o)
	if now, data, ok := s.Get("k"); !ok || string(data) != "old" || now.ETag != o.ETag || !now.Modified.Equal(o.Modified) {
		t.Errorf("%v %q %+v", ok, data, now)
	}
}
