package store

import (
	"context"
	"net/http"
	"sync/atomic"
	"time"
)

// ServerTime receives what the server's clock said when it answered a request.
// Local clocks can be wrong, or stand still while a machine sleeps.
//
//	var at store.ServerTime
//	etag, err := b.PutIfAbsent(store.WithServerTime(ctx, &at), key, body)
//	at.Time()
//
// It costs no extra request, and works for every method of Backend and also for
// errors that are an answer, such as ErrNotFound and ErrPreconditionFailed. It
// comes with the context because wrappers of a Backend pass that on anyway. Use
// one for each call: it holds the time of the last request that was made.
type ServerTime struct{ at atomic.Pointer[time.Time] }

// Time returns the server's time in full seconds, or the zero time if there was
// no answer or the answer did not say. Nobody has checked whether it makes sense.
func (t *ServerTime) Time() time.Time {
	if at := t.at.Load(); at != nil {
		return *at
	}
	return time.Time{}
}

type serverTimeKey struct{}

// WithServerTime returns a context that makes a Backend report its server's time
// to t.
func WithServerTime(ctx context.Context, t *ServerTime) context.Context {
	return context.WithValue(ctx, serverTimeKey{}, t)
}

// ReportServerTime is for implementations of Backend. It passes the server's time
// to whoever asked for it with WithServerTime, if anybody did.
func ReportServerTime(ctx context.Context, at time.Time) {
	if t, ok := ctx.Value(serverTimeKey{}).(*ServerTime); ok {
		exact := at.UTC().Truncate(time.Second) // as exact as HTTP is
		t.at.Store(&exact)
	}
}

// datedTransport reports the Date of each response. minio-go drops the headers of
// a PUT and of errors, but passes the context on to the request.
type datedTransport struct{ next http.RoundTripper }

func (d datedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	// A repeated request must not leave the time of an earlier answer.
	ReportServerTime(req.Context(), time.Time{})
	resp, err := d.next.RoundTrip(req)
	if err != nil {
		return resp, err
	}
	if at, err := http.ParseTime(resp.Header.Get("Date")); err == nil {
		ReportServerTime(req.Context(), at)
	}
	return resp, nil
}
