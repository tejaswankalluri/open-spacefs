package store

import (
	"bufio"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
)

const fakeBucket = "bkt"

type fakeObject struct {
	data  []byte
	etag  string
	mtime time.Time
}

// fakeS3 is an in-process S3 endpoint covering what the adapter uses. Requests
// it does not know (multipart, bucket location, ...) fail the test.
type fakeS3 struct {
	t   *testing.T
	srv *httptest.Server

	mu       sync.Mutex
	objects  map[string]fakeObject // full keys, configured prefix included
	requests []string              // "METHOD key-or-query-kind"

	// hook, if set, may take over a request; it returns true if it answered.
	// It runs without mu held.
	hook func(w http.ResponseWriter, r *http.Request, key string) bool
	// afterPut, if set, runs once a PUT is stored; true means it answered.
	afterPut func(w http.ResponseWriter, key string) bool
	pageSize int // server-side cap on keys per listing page
	// strictRange rejects ranges that run past EOF instead of clamping.
	strictRange bool
	ignoreRange bool // always answer 200 with the full body
	noLength    bool // send GET bodies chunked, without Content-Length
	// Headers this server silently ignores on PUT, e.g. "If-Match".
	ignoreConditions []string
	// checkThenWrite makes the server evaluate conditions and store the object
	// in two separate steps, this far apart.
	checkThenWrite time.Duration
	connectCost    time.Duration // how long clients take to connect
}

func newFakeS3(t *testing.T) *fakeS3 {
	t.Helper()
	f := &fakeS3{t: t, objects: map[string]fakeObject{}, pageSize: 1000}
	f.srv = httptest.NewServer(f)
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeS3) open(prefix string) *S3 {
	f.t.Helper()
	b, err := openS3(config.Storage{
		Endpoint: f.srv.URL, Bucket: fakeBucket, Region: "us-east-1", Prefix: prefix,
		AccessKeyID: "test", SecretAccessKey: "test-secret",
	}, func(tr *http.Transport) {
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

// take returns the requests seen since the last call.
func (f *fakeS3) take() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := f.requests
	f.requests = nil
	return out
}

func (f *fakeS3) store(key string, data []byte) fakeObject {
	sum := md5.Sum(data)
	o := fakeObject{data: data, etag: `"` + hex.EncodeToString(sum[:]) + `"`, mtime: time.Now()}
	f.objects[key] = o
	return o
}

func fakeError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	fmt.Fprintf(w, "<Error><Code>%s</Code><Message>fake %s</Message></Error>", code, code)
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/")
	bucket, key, _ := strings.Cut(path, "/")
	q := r.URL.Query()
	what := key
	if key == "" && q.Get("list-type") == "2" {
		what = "?list"
	}
	f.mu.Lock()
	f.requests = append(f.requests, r.Method+" "+what)
	hook := f.hook
	f.mu.Unlock()

	if hook != nil && hook(w, r, key) {
		return
	}
	switch {
	case bucket != fakeBucket:
		fakeError(w, http.StatusNotFound, "NoSuchBucket")
	case what == "?list" && r.Method == http.MethodGet:
		f.list(w, q)
	case key != "" && len(q) == 0 && r.Method == http.MethodPut:
		f.put(w, r, key)
	case key != "" && len(q) == 0 && (r.Method == http.MethodGet || r.Method == http.MethodHead):
		f.get(w, r, key)
	case key != "" && len(q) == 0 && r.Method == http.MethodDelete:
		f.mu.Lock()
		delete(f.objects, key)
		f.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	default:
		f.t.Errorf("fake s3: unexpected request %s %s", r.Method, r.URL)
		fakeError(w, http.StatusNotImplemented, "NotImplemented")
	}
}

func (f *fakeS3) put(w http.ResponseWriter, r *http.Request, key string) {
	data, err := readS3Body(r)
	if err != nil {
		fakeError(w, http.StatusBadRequest, "IncompleteBody")
		return
	}
	for _, h := range f.ignoreConditions {
		r.Header.Del(h)
	}
	f.mu.Lock()
	cur, exists := f.objects[key]
	if r.Header.Get("If-None-Match") == "*" && exists {
		f.mu.Unlock()
		fakeError(w, http.StatusPreconditionFailed, "PreconditionFailed")
		return
	}
	if m := r.Header.Get("If-Match"); m != "" {
		if !exists { // AWS behaviour
			f.mu.Unlock()
			fakeError(w, http.StatusNotFound, "NoSuchKey")
			return
		}
		if m != cur.etag {
			f.mu.Unlock()
			fakeError(w, http.StatusPreconditionFailed, "PreconditionFailed")
			return
		}
	}
	if f.checkThenWrite > 0 {
		f.mu.Unlock()
		time.Sleep(f.checkThenWrite)
		f.mu.Lock()
	}
	o := f.store(key, data)
	after := f.afterPut
	f.mu.Unlock()
	if after != nil && after(w, key) {
		return
	}
	w.Header().Set("ETag", o.etag)
	w.WriteHeader(http.StatusOK)
}

// readS3Body undoes the aws-chunked framing minio-go uses over plain http.
func readS3Body(r *http.Request) ([]byte, error) {
	if !strings.HasPrefix(r.Header.Get("X-Amz-Content-Sha256"), "STREAMING-") {
		return io.ReadAll(r.Body)
	}
	want, err := strconv.Atoi(r.Header.Get("X-Amz-Decoded-Content-Length"))
	if err != nil {
		return nil, err
	}
	br := bufio.NewReader(r.Body)
	out := make([]byte, 0, want)
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return nil, err
		}
		size, _, _ := strings.Cut(strings.TrimSpace(line), ";")
		n, err := strconv.ParseInt(size, 16, 64)
		if err != nil {
			return nil, err
		}
		chunk := make([]byte, n+2) // data CRLF
		if _, err := io.ReadFull(br, chunk); err != nil {
			return nil, err
		}
		if n == 0 {
			break
		}
		out = append(out, chunk[:n]...)
	}
	if len(out) != want {
		return nil, io.ErrUnexpectedEOF
	}
	return out, nil
}

func (f *fakeS3) get(w http.ResponseWriter, r *http.Request, key string) {
	f.mu.Lock()
	o, ok := f.objects[key]
	f.mu.Unlock()
	if !ok {
		fakeError(w, http.StatusNotFound, "NoSuchKey")
		return
	}
	size := int64(len(o.data))
	first, last, status := int64(0), size-1, http.StatusOK
	if rng := r.Header.Get("Range"); rng != "" && !f.ignoreRange {
		lo, hi, _ := strings.Cut(strings.TrimPrefix(rng, "bytes="), "-")
		first, _ = strconv.ParseInt(lo, 10, 64)
		if hi != "" {
			last, _ = strconv.ParseInt(hi, 10, 64)
		}
		if first >= size || (f.strictRange && last >= size) {
			fakeError(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange")
			return
		}
		last = min(last, size-1)
		status = http.StatusPartialContent
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", first, last, size))
	}
	w.Header().Set("ETag", o.etag)
	w.Header().Set("Last-Modified", o.mtime.UTC().Format(http.TimeFormat))
	if !f.noLength || r.Method == http.MethodHead {
		w.Header().Set("Content-Length", strconv.FormatInt(last-first+1, 10))
	}
	w.WriteHeader(status)
	if f.noLength && r.Method == http.MethodGet {
		w.(http.Flusher).Flush()
	}
	if r.Method == http.MethodGet {
		_, _ = w.Write(o.data[first : last+1])
	}
}

func (f *fakeS3) list(w http.ResponseWriter, q url.Values) {
	type content struct {
		Key, LastModified, ETag string
		Size                    int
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
	f.mu.Lock()
	defer f.mu.Unlock()
	page := f.pageSize
	if n, err := strconv.Atoi(q.Get("max-keys")); err == nil {
		page = min(page, n)
	}
	var keys []string
	for k := range f.objects {
		if strings.HasPrefix(k, q.Get("prefix")) && k > after {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	if len(keys) > page {
		keys = keys[:page]
		res.IsTruncated = true
		res.NextContinuationToken = "tok:" + keys[page-1]
	}
	for _, k := range keys {
		o := f.objects[k]
		if res.EncodingType == "url" {
			k = url.QueryEscape(k)
		}
		res.Contents = append(res.Contents, content{k, o.mtime.UTC().Format(time.RFC3339Nano), o.etag, len(o.data)})
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(res)
}

// objectCount returns how many objects the server holds.
func (f *fakeS3) objectCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.objects)
}

// dropConn closes the client's connection without an answer.
func dropConn(w http.ResponseWriter) {
	conn, _, err := w.(http.Hijacker).Hijack()
	if err == nil {
		conn.Close()
	}
}
