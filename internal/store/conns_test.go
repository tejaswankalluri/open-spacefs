package store

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
)

// tlsS3 is a fakeS3 behind TLS that would also speak HTTP/2, like R2, and counts
// connections. It answers the requests of a burst only when all have arrived.
type tlsS3 struct {
	*fakeS3
	opened, closed atomic.Int64
	http2          atomic.Int64 // requests that came over HTTP/2
}

const (
	burstGets = 32
	burstPuts = 16
	burstSize = burstGets + burstPuts
)

func newTLSS3(t *testing.T) *tlsS3 {
	t.Helper()
	f := &tlsS3{fakeS3: &fakeS3{t: t, objects: map[string]fakeObject{}, pageSize: 1000}}
	f.srv = httptest.NewUnstartedServer(f)
	f.srv.EnableHTTP2 = true
	f.srv.Config.ConnState = func(_ net.Conn, st http.ConnState) {
		switch st {
		case http.StateNew:
			f.opened.Add(1)
		case http.StateClosed:
			f.closed.Add(1)
		}
	}
	f.srv.StartTLS()
	t.Cleanup(f.srv.Close)

	var mu sync.Mutex
	arrived, all := 0, make(chan struct{})
	f.hook = func(_ http.ResponseWriter, r *http.Request, _ string) bool {
		if r.ProtoMajor != 1 {
			f.http2.Add(1)
		}
		mu.Lock()
		wait := all
		if arrived++; arrived == burstSize {
			close(all)
			arrived, all = 0, make(chan struct{})
		}
		mu.Unlock()
		select {
		case <-wait:
		case <-time.After(10 * time.Second):
			t.Error("the requests of a burst do not run at once")
		}
		return false
	}
	f.store("obj", bytes.Repeat([]byte("x"), 64<<10))
	return f
}

func (f *tlsS3) open(tune func(*http.Transport)) *S3 {
	f.t.Helper()
	b, err := openS3(config.Storage{
		Endpoint: f.srv.URL, Bucket: fakeBucket, Region: "us-east-1",
		AccessKeyID: "test", SecretAccessKey: "test-secret",
	}, func(tr *http.Transport) {
		tr.TLSClientConfig.RootCAs = f.srv.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
		if tune != nil {
			tune(tr)
		}
	})
	if err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(func() { b.Close() })
	return b
}

// burst runs reads and uploads at the same time and waits for them.
func (f *tlsS3) burst(b *S3) {
	f.t.Helper()
	var wg sync.WaitGroup
	for i := range burstSize {
		wg.Go(func() {
			if i >= burstGets {
				if err := b.Put(f.t.Context(), fmt.Sprintf("put-%d", i), bytes.NewReader([]byte("data")), 4); err != nil {
					f.t.Errorf("put: %v", err)
				}
				return
			}
			body, err := b.Get(f.t.Context(), "obj", int64(i), 32<<10)
			if err != nil {
				f.t.Errorf("get: %v", err)
				return
			}
			defer body.Close()
			// Like the read path: exactly the bytes wanted, not up to EOF.
			if _, err := io.ReadFull(body, make([]byte, 32<<10)); err != nil {
				f.t.Errorf("get: %v", err)
			}
		})
	}
	wg.Wait()
}

// wantClosed waits for the server to see all connections closed.
func (f *tlsS3) wantClosed() {
	f.t.Helper()
	for end := time.Now().Add(10 * time.Second); f.closed.Load() < f.opened.Load(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			f.t.Fatalf("%d of %d connections closed", f.closed.Load(), f.opened.Load())
		}
	}
}

// TestConnectionsAreReused checks that reads and uploads keep their connections
// from one burst to the next, and that minio-go's own limit would not do.
func TestConnectionsAreReused(t *testing.T) {
	const bursts = 5
	run := func(tune func(*http.Transport)) int64 {
		f := newTLSS3(t)
		b := f.open(tune)
		for range bursts {
			f.burst(b)
		}
		if n := f.http2.Load(); n != 0 {
			t.Errorf("%d requests over HTTP/2: they share connections, so maxIdleConns needs a new look", n)
		}
		return f.opened.Load()
	}
	before := run(func(tr *http.Transport) { tr.MaxIdleConnsPerHost = 16 })
	after := run(nil)
	t.Logf("%d bursts of %d requests: %d connections with minio-go's limit, %d with ours", bursts, burstSize, before, after)
	if before < 2*burstSize {
		t.Errorf("only %d connections with a limit of 16: the test shows nothing", before)
	}
	if after < burstSize || after > burstSize+burstSize/8 {
		t.Errorf("%d connections, want about %d", after, burstSize)
	}
}

func TestIdleConnectionsAreClosed(t *testing.T) {
	t.Run("after the idle timeout", func(t *testing.T) {
		f := newTLSS3(t)
		f.burst(f.open(func(tr *http.Transport) { tr.IdleConnTimeout = 50 * time.Millisecond }))
		f.wantClosed()
	})
	t.Run("on Close", func(t *testing.T) {
		f := newTLSS3(t)
		b := f.open(nil)
		f.burst(b)
		if n := f.closed.Load(); n != 0 {
			t.Errorf("%d connections closed before Close", n)
		}
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
		f.wantClosed()
	})
}

// TestTransportSettings checks that only the idle limits differ from minio-go's.
func TestTransportSettings(t *testing.T) {
	want, err := minio.DefaultTransport(true)
	if err != nil {
		t.Fatal(err)
	}
	newTLSS3(t).open(func(got *http.Transport) {
		if got.MaxIdleConnsPerHost != maxIdleConns || got.MaxIdleConns < maxIdleConns {
			t.Errorf("idle limits: %d per host, %d in total", got.MaxIdleConnsPerHost, got.MaxIdleConns)
		}
		if got.IdleConnTimeout != want.IdleConnTimeout || got.IdleConnTimeout == 0 ||
			got.ResponseHeaderTimeout != want.ResponseHeaderTimeout ||
			got.TLSHandshakeTimeout != want.TLSHandshakeTimeout ||
			got.ExpectContinueTimeout != want.ExpectContinueTimeout ||
			got.MaxConnsPerHost != want.MaxConnsPerHost ||
			got.TLSClientConfig.MinVersion != want.TLSClientConfig.MinVersion ||
			got.Proxy == nil {
			t.Error("a timeout, the connection limit, TLS or the proxy differs from minio-go's")
		}
	})
}
