package store

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store/s3test"
)

// fakeS3 is a test server and how clients connect to it.
type fakeS3 struct {
	*s3test.Server
	t           *testing.T
	connectCost time.Duration // how long clients take to connect
}

func newFakeS3(t *testing.T) *fakeS3 {
	t.Helper()
	s := s3test.New(t, "")
	s.Trace = true
	return &fakeS3{Server: s, t: t}
}

func (f *fakeS3) open(prefix string) *S3 {
	f.t.Helper()
	b, err := openS3(f.Storage(prefix), func(tr *http.Transport) {
		dial := tr.DialContext
		tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			time.Sleep(f.connectCost)
			return dial(ctx, network, addr)
		}
	})
	if err != nil {
		f.t.Fatal(err)
	}
	return b
}

// afterPut makes a hook for after a PUT was stored.
func afterPut(fn func(w http.ResponseWriter, key string) bool) s3test.Hook {
	return func(w http.ResponseWriter, r *http.Request, key string) bool {
		return r.Method == http.MethodPut && fn(w, key)
	}
}
