package store

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"time"
)

// Traffic is what a client has sent since it was opened, with all repetitions. The first
// two groups are those that R2 counts and charges for.
type Traffic struct {
	Writes int64 // class A: PUT, POST and listings
	Reads  int64 // class B: GET and HEAD
	Free   int64 // DELETE
	// Answered is when the server has answered last, whatever it said. Failed is when a
	// request last got no answer.
	Answered, Failed time.Time
}

type traffic struct {
	writes, reads, free atomic.Int64
	answered, failed    atomic.Int64 // Unix nanoseconds
}

// Traffic returns the counters.
func (s *S3) Traffic() Traffic {
	at := func(n *atomic.Int64) time.Time {
		if v := n.Load(); v != 0 {
			return time.Unix(0, v)
		}
		return time.Time{}
	}
	t := s.traffic
	return Traffic{t.writes.Load(), t.reads.Load(), t.free.Load(), at(&t.answered), at(&t.failed)}
}

// countingTransport is below minio-go, so it sees each repetition.
type countingTransport struct {
	next http.RoundTripper
	t    *traffic
}

func (c countingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	q := req.URL.Query()
	switch {
	case req.Method == http.MethodDelete:
		c.t.free.Add(1)
	case req.Method == http.MethodHead, req.Method == http.MethodGet && !q.Has("list-type") && !q.Has("location"):
		c.t.reads.Add(1)
	default:
		c.t.writes.Add(1)
	}
	resp, err := c.next.RoundTrip(req)
	switch {
	case err == nil:
		c.t.answered.Store(time.Now().UnixNano())
	case !errors.Is(err, context.Canceled):
		c.t.failed.Store(time.Now().UnixNano())
	}
	return resp, err
}
