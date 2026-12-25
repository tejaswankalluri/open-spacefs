package s3test_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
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

func TestKilledClient(t *testing.T) {
	for _, c := range []struct {
		name   string
		after  bool
		stored bool
	}{{"before the PUT", false, false}, {"after the PUT, before the answer", true, true}} {
		t.Run(c.name, func(t *testing.T) {
			s := s3test.New(t, "")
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

func TestFaults(t *testing.T) {
	put := func(s *s3test.Server) error {
		_, err := open(t, s).PutIfAbsent(t.Context(), "k", []byte("x"))
		return err
	}
	stored := func(s *s3test.Server) bool { return len(s.Keys("p/k")) == 1 }

	t.Run("lost answer", func(t *testing.T) {
		s := s3test.New(t, "")
		s.Lose = 1
		if err := put(s); !errors.Is(err, store.ErrAmbiguousWrite) || !stored(s) {
			t.Errorf("%v, stored %v", err, stored(s))
		}
	})
	t.Run("refused", func(t *testing.T) {
		s := s3test.New(t, "")
		s.Fail = 1
		if err := put(s); err == nil || stored(s) {
			t.Errorf("%v, stored %v", err, stored(s))
		}
	})
	t.Run("down and up", func(t *testing.T) {
		s := s3test.New(t, "")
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
		s := s3test.New(t, "")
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
		s := s3test.New(t, "")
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

func TestCounts(t *testing.T) {
	s := s3test.New(t, "")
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
func TestLateRequests(t *testing.T) {
	for name, send := range map[string]func(context.Context, *store.S3) error{
		"put": func(ctx context.Context, b *store.S3) error {
			_, err := b.PutIfAbsent(ctx, "new", bytes.Repeat([]byte("x"), 1<<20))
			return err
		},
		"delete": func(ctx context.Context, b *store.S3) error { return b.Delete(ctx, "old") },
	} {
		t.Run(name, func(t *testing.T) {
			s := s3test.New(t, "")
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
func TestDateOfAnswer(t *testing.T) {
	s := s3test.New(t, "")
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
