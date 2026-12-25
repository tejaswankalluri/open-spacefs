// Package s3test is an S3 server for tests, on 127.0.0.1. The real client can talk
// to it, also from other processes, and it can fail in all the ways that matter.
//
// It covers only what package store uses. It checks the access key but no
// signatures.
package s3test

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
)

const (
	Bucket    = "bkt"
	AccessKey = "test"
)

// A Hook may answer a request itself; then it returns true. The key is the full one,
// with the prefix, and "" for a listing. Hooks run at the same time as each other.
type Hook func(w http.ResponseWriter, r *http.Request, key string) bool

// Server is the server and its bucket. Set the exported fields before the first
// request or with Set.
type Server struct {
	HTTP *httptest.Server

	// Before runs before a request has any effect. After runs when a request has had
	// its effect, before the answer: if it kills the client or answers with an
	// error, the client does not know that its PUT has arrived.
	Before, After Hook

	// Latency is between the arrival of a request and its effect. It has its effect also
	// if the client has gone by then.
	Latency time.Duration
	// These are shares between 0 and 1 of all requests, chosen at random: Fail are
	// refused with 503. Lose take effect, and then the connection breaks.
	Fail, Lose float64
	// Now is the clock of the server, for the time of objects and the Date header. It
	// must not call the server.
	Now func() time.Time

	PageSize    int  // a listing never has more keys
	StrictRange bool // refuse ranges that run past the end instead of cutting them
	IgnoreRange bool // always answer 200 with the whole object
	NoLength    bool // send objects without Content-Length
	// IgnoreHeaders are headers of a PUT that this server does not know, such as
	// If-Match, and says nothing about.
	IgnoreHeaders []string
	// CheckThenWrite is the time between looking at the conditions of a PUT and
	// storing it. A real server has none.
	CheckThenWrite time.Duration
	// Trace keeps the names of all requests for Take.
	Trace bool

	t      testing.TB
	down   atomic.Bool
	closed chan struct{} // when the test ends

	mu       sync.Mutex // for all below, and Set
	objects  bucket
	requests []string
	counts   map[string]int
}

// New starts a server, which ends with the test. The bucket is in the folder dir and
// continues what is there, or in memory if dir is "".
func New(t testing.TB, dir string) *Server {
	t.Helper()
	s := NewUnstarted(t, dir)
	s.HTTP.Start()
	return s
}

// NewUnstarted is New for those who want to change or start HTTP themselves.
func NewUnstarted(t testing.TB, dir string) *Server {
	t.Helper()
	b, err := openBucket(dir)
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{t: t, objects: b, counts: map[string]int{}, PageSize: 1000, Now: time.Now, closed: make(chan struct{})}
	s.HTTP = httptest.NewUnstartedServer(s)
	t.Cleanup(func() {
		close(s.closed)
		s.HTTP.CloseClientConnections()
		s.HTTP.Close()
	})
	return s
}

// Storage is the configuration of a client.
func (s *Server) Storage(prefix string) config.Storage {
	return config.Storage{
		Endpoint: s.HTTP.URL, Bucket: Bucket, Region: "us-east-1", Prefix: prefix,
		AccessKeyID: AccessKey, SecretAccessKey: "test-secret",
	}
}

// Set changes fields while there may be requests.
func (s *Server) Set(change func(*Server)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	change(s)
}

// SetDown breaks all connections, now and until it is called with false. Requests
// that have taken effect by then are not undone.
func (s *Server) SetDown(down bool) {
	s.down.Store(down)
	if down {
		s.HTTP.CloseClientConnections()
	}
}

// Take returns the requests since the last call, such as "PUT p/key" and
// "GET ?list". Trace must be set.
func (s *Server) Take() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.requests
	s.requests = nil
	return out
}

// Counts returns how many requests there were, by method. A listing counts as LIST.
func (s *Server) Counts() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]int, len(s.counts))
	for k, n := range s.counts {
		out[k] = n
	}
	return out
}

// Error answers with an error of S3.
func Error(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	fmt.Fprintf(w, "<Error><Code>%s</Code><Message>fake %s</Message></Error>", code, code)
}

// Drop closes the connection without an answer.
func Drop(w http.ResponseWriter) { panic(http.ErrAbortHandler) }

// settings is what may change between two requests.
type settings struct {
	before, after       Hook
	latency, checkWrite time.Duration
	fail, lose          float64
	page                int
	strict, ignore      bool
	noLength            bool
	ignoreHeaders       []string
}

func (s *Server) begin(method, what string) settings {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Trace {
		s.requests = append(s.requests, method+" "+what)
	}
	if what == "?list" {
		method = "LIST"
	}
	s.counts[method]++
	return settings{
		s.Before, s.After, s.Latency, s.CheckThenWrite, s.Fail, s.Lose, s.PageSize,
		s.StrictRange, s.IgnoreRange, s.NoLength, s.IgnoreHeaders,
	}
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.down.Load() {
		Drop(w)
	}
	name, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	q := r.URL.Query()
	what := key
	if key == "" && q.Get("list-type") == "2" {
		what = "?list"
	}
	c := s.begin(r.Method, what)
	w = &dated{ResponseWriter: w, s: s}
	// All of the request has arrived before the time that it takes. If the client dies
	// in the middle, whoever reads the body gets that error.
	data, err := io.ReadAll(r.Body)
	r.Body = io.NopCloser(io.MultiReader(bytes.NewReader(data), failed{err}))
	if c.latency > 0 {
		select {
		case <-time.After(c.latency):
		case <-s.closed:
			Drop(w)
		}
	}
	if c.before != nil && c.before(w, r, key) {
		return
	}
	if rand.Float64() < c.fail {
		Error(w, http.StatusServiceUnavailable, "SlowDown")
		return
	}

	var answer func(http.ResponseWriter)
	switch {
	case !strings.Contains(r.Header.Get("Authorization"), "Credential="+AccessKey+"/"):
		answer = refuse(http.StatusForbidden, "InvalidAccessKeyId")
	case name != Bucket:
		answer = refuse(http.StatusNotFound, "NoSuchBucket")
	case key == "" && len(q) == 0 && r.Method == http.MethodHead: // is there such a bucket?
		answer = func(http.ResponseWriter) {}
	case key == "" && q.Has("location") && r.Method == http.MethodGet: // of a client without a region
		answer = func(w http.ResponseWriter) { fmt.Fprint(w, "<LocationConstraint></LocationConstraint>") }
	case what == "?list" && r.Method == http.MethodGet:
		answer = s.list(q, c)
	case key != "" && len(q) == 0 && r.Method == http.MethodPut:
		answer = s.put(r, key, c)
	case key != "" && len(q) == 0 && (r.Method == http.MethodGet || r.Method == http.MethodHead):
		answer = s.get(r, key, c)
	case key != "" && len(q) == 0 && r.Method == http.MethodDelete:
		s.Delete(key)
		answer = func(w http.ResponseWriter) { w.WriteHeader(http.StatusNoContent) }
	default:
		s.t.Errorf("s3test: unexpected request %s %s", r.Method, r.URL)
		answer = refuse(http.StatusNotImplemented, "NotImplemented")
	}
	if c.after != nil && c.after(w, r, key) {
		return
	}
	if s.down.Load() || rand.Float64() < c.lose {
		Drop(w)
	}
	answer(w)
}

// dated sets the Date header at the moment of the answer. The Go server would use the
// clock of the computer, and not that of the test.
type dated struct {
	http.ResponseWriter
	s    *Server
	done bool
}

func (d *dated) WriteHeader(status int) {
	if _, set := d.Header()["Date"]; !set && !d.done { // a hook may have set or removed it
		d.s.mu.Lock()
		now := d.s.Now()
		d.s.mu.Unlock()
		d.Header().Set("Date", now.UTC().Format(http.TimeFormat))
	}
	d.done = true
	d.ResponseWriter.WriteHeader(status)
}

func (d *dated) Write(data []byte) (int, error) {
	if !d.done {
		d.WriteHeader(http.StatusOK)
	}
	return d.ResponseWriter.Write(data)
}

func (d *dated) Flush() {
	if !d.done {
		d.WriteHeader(http.StatusOK)
	}
	d.ResponseWriter.(http.Flusher).Flush()
}

// failed is the end of a body, which may be an error.
type failed struct{ err error }

func (f failed) Read([]byte) (int, error) {
	if f.err != nil {
		return 0, f.err
	}
	return 0, io.EOF
}

func refuse(status int, code string) func(http.ResponseWriter) {
	return func(w http.ResponseWriter) { Error(w, status, code) }
}

func (s *Server) put(r *http.Request, key string, c settings) func(http.ResponseWriter) {
	// A client that dies in the middle of a PUT leaves nothing.
	data, err := body(r)
	if err != nil {
		return refuse(http.StatusBadRequest, "IncompleteBody")
	}
	for _, h := range c.ignoreHeaders {
		r.Header.Del(h)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, exists := s.objects.get(key)
	if r.Header.Get("If-None-Match") == "*" && exists {
		return refuse(http.StatusPreconditionFailed, "PreconditionFailed")
	}
	if m := r.Header.Get("If-Match"); m != "" {
		if !exists { // as AWS does
			return refuse(http.StatusNotFound, "NoSuchKey")
		}
		if m != cur.ETag {
			return refuse(http.StatusPreconditionFailed, "PreconditionFailed")
		}
	}
	if c.checkWrite > 0 {
		s.mu.Unlock()
		time.Sleep(c.checkWrite)
		s.mu.Lock()
	}
	o := newObject(data, s.Now())
	if err := s.objects.put(key, o); err != nil {
		s.t.Errorf("s3test: %v", err)
		return refuse(http.StatusInternalServerError, "InternalError")
	}
	return func(w http.ResponseWriter) {
		w.Header().Set("ETag", o.ETag)
		w.WriteHeader(http.StatusOK)
	}
}

func (s *Server) get(r *http.Request, key string, c settings) func(http.ResponseWriter) {
	s.mu.Lock()
	o, ok := s.objects.get(key)
	var stored content
	var err error
	if ok && r.Method == http.MethodGet {
		stored, err = o.open()
	}
	s.mu.Unlock()
	if !ok {
		return refuse(http.StatusNotFound, "NoSuchKey")
	}
	if err != nil {
		s.t.Errorf("s3test: get %s: %v", key, err)
		return refuse(http.StatusInternalServerError, "InternalError")
	}
	size := o.Size
	first, last, status := int64(0), size-1, http.StatusOK
	if rng := r.Header.Get("Range"); rng != "" && !c.ignore {
		lo, hi, _ := strings.Cut(strings.TrimPrefix(rng, "bytes="), "-")
		first, _ = strconv.ParseInt(lo, 10, 64)
		if hi != "" {
			last, _ = strconv.ParseInt(hi, 10, 64)
		}
		if first >= size || c.strict && last >= size {
			stored.close()
			return refuse(http.StatusRequestedRangeNotSatisfiable, "InvalidRange")
		}
		last = min(last, size-1)
		status = http.StatusPartialContent
	}
	var data []byte
	if r.Method == http.MethodGet {
		if data, err = stored.read(first, last-first+1); err != nil {
			s.t.Errorf("s3test: get %s: %v", key, err)
			return refuse(http.StatusInternalServerError, "InternalError")
		}
	}
	return func(w http.ResponseWriter) {
		h := w.Header()
		if status == http.StatusPartialContent {
			h.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", first, last, size))
		}
		h.Set("ETag", o.ETag)
		h.Set("Last-Modified", o.Modified.UTC().Format(http.TimeFormat))
		if !c.noLength || r.Method == http.MethodHead {
			h.Set("Content-Length", strconv.FormatInt(last-first+1, 10))
		}
		w.WriteHeader(status)
		if c.noLength && r.Method == http.MethodGet {
			w.(http.Flusher).Flush()
		}
		_, _ = w.Write(data)
	}
}

func (s *Server) list(q url.Values, c settings) func(http.ResponseWriter) {
	type content struct {
		Key, LastModified, ETag string
		Size                    int64
	}
	res := struct {
		XMLName               xml.Name `xml:"ListBucketResult"`
		EncodingType          string
		IsTruncated           bool
		NextContinuationToken string `xml:",omitempty"`
		Contents              []content
	}{EncodingType: q.Get("encoding-type")}

	after := q.Get("start-after")
	if tok := q.Get("continuation-token"); tok != "" {
		after = strings.TrimPrefix(tok, "tok:")
	}
	page := c.page
	if n, err := strconv.Atoi(q.Get("max-keys")); err == nil {
		page = min(page, n)
	}
	s.mu.Lock()
	keys := s.objects.keys(q.Get("prefix"), after)
	if len(keys) > page {
		keys = keys[:page]
		res.IsTruncated = true
		res.NextContinuationToken = "tok:" + keys[page-1]
	}
	for _, k := range keys {
		o, _ := s.objects.get(k)
		if res.EncodingType == "url" {
			k = url.QueryEscape(k)
		}
		res.Contents = append(res.Contents, content{k, o.Modified.UTC().Format(time.RFC3339Nano), o.ETag, o.Size})
	}
	s.mu.Unlock()
	return func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "application/xml")
		_ = xml.NewEncoder(w).Encode(res)
	}
}

// body undoes the framing that minio-go uses over plain HTTP.
func body(r *http.Request) ([]byte, error) {
	if !strings.HasPrefix(r.Header.Get("X-Amz-Content-Sha256"), "STREAMING-") {
		return io.ReadAll(r.Body)
	}
	want, err := strconv.Atoi(r.Header.Get("X-Amz-Decoded-Content-Length"))
	if err != nil {
		return nil, err
	}
	return unchunk(r.Body, want)
}
