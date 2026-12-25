package store

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/minio/minio-go/v7/pkg/s3utils"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
)

// maxAttempts is how often minio-go sends an unconditional request that fails
// with a throttle, a 5xx or a network error, with backoff up to 1 s between
// attempts. This is the retry layer for Put, Get, Stat, List and Delete:
// callers should not wrap them in loops of their own, which would multiply it.
const maxAttempts = 10

// maxIdleConns is how many unused connections are kept for the next requests.
// minio-go's transport speaks HTTP/1.1 only, so every request in flight needs a
// connection of its own, and one that finds no room here when it is done costs
// the next request a TCP and a TLS handshake. minio-go keeps 16; the read path
// alone runs 32 GETs at once, reading the log another 32, and flush_concurrency
// allows up to 64 uploads. The limit opens no connections by itself, and those
// kept are closed after a minute without use.
const maxIdleConns = 32 + 32 + 64

// S3 is a Backend over any S3-compatible API (R2, AWS, Wasabi, MinIO).
type S3 struct {
	client    *minio.Client
	transport *http.Transport // of both clients
	// once shares client's connections but sends every request a single time.
	// minio-go otherwise retries, repeating a PUT whose response was lost or
	// was a 5xx. The repeat of a conditional PUT that did
	// commit gets a 412, which would look like losing to another writer.
	once   *minio.Client
	bucket string
	prefix string

	traffic *traffic
}

// OpenS3 builds an S3 Backend from storage config. Credentials may be empty
// only if the endpoint supports anonymous access (uncommon; not used here).
func OpenS3(cfg config.Storage) (*S3, error) { return openS3(cfg, nil) }

// openS3 lets tests adjust the transport through tune, which may be nil.
func openS3(cfg config.Storage, tune func(*http.Transport)) (*S3, error) {
	if cfg.Endpoint == "" || cfg.Bucket == "" {
		return nil, fmt.Errorf("store: endpoint and bucket are required")
	}
	u, err := url.Parse(cfg.Endpoint)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("store: invalid endpoint %q", cfg.Endpoint)
	}
	secure := u.Scheme != "http"

	transport, err := minio.DefaultTransport(secure)
	if err != nil {
		return nil, fmt.Errorf("store: s3 transport: %w", err)
	}
	// All connections go to one host, so the limit in total must not be lower.
	transport.MaxIdleConnsPerHost = maxIdleConns
	transport.MaxIdleConns = max(transport.MaxIdleConns, maxIdleConns)
	if tune != nil {
		tune(transport)
	}
	sent := new(traffic)
	opts := minio.Options{
		Creds:     credentials.NewStaticV4(cfg.AccessKeyID, cfg.SecretAccessKey, ""),
		Secure:    secure,
		Region:    cfg.Region,
		Transport: datedTransport{countingTransport{transport, sent}},
	}
	opts.MaxRetries = maxAttempts
	client, err := minio.New(u.Host, &opts)
	if err != nil {
		return nil, fmt.Errorf("store: s3 client: %w", err)
	}
	onceOpts := opts
	onceOpts.MaxRetries = 1
	once, err := minio.New(u.Host, &onceOpts)
	if err != nil {
		return nil, fmt.Errorf("store: s3 client: %w", err)
	}
	return &S3{client: client, transport: transport, once: once, bucket: cfg.Bucket, prefix: cfg.Prefix, traffic: sent}, nil
}

// Key joins the configured prefix with key. Empty path elements are dropped.
func (s *S3) Key(key string) string {
	if s.prefix == "" {
		return strings.TrimPrefix(key, "/")
	}
	return s.prefix + "/" + strings.TrimPrefix(key, "/")
}

func (s *S3) Probe(ctx context.Context) error {
	ok, err := s.client.BucketExists(ctx, s.bucket)
	if err != nil {
		return fmt.Errorf("store: probe %s: %w", s.bucket, err)
	}
	if !ok {
		return fmt.Errorf("store: bucket %s does not exist", s.bucket)
	}
	return nil
}

func (s *S3) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	_, err := s.client.PutObject(ctx, s.bucket, s.Key(key), r, size,
		minio.PutObjectOptions{})
	if err != nil {
		return fmt.Errorf("store: put %s: %w", key, err)
	}
	return nil
}

func (s *S3) PutIfAbsent(ctx context.Context, key string, body []byte) (string, error) {
	opts := minio.PutObjectOptions{}
	opts.SetMatchETagExcept("*")
	return s.putIf(ctx, key, body, opts, false)
}

func (s *S3) PutIfMatch(ctx context.Context, key string, body []byte, etag string) (string, error) {
	if err := checkMatchETag(key, etag); err != nil {
		return "", err
	}
	opts := minio.PutObjectOptions{}
	opts.SetMatchETag(etag)
	return s.putIf(ctx, key, body, opts, true)
}

func (s *S3) putIf(ctx context.Context, key string, body []byte, opts minio.PutObjectOptions, match bool) (string, error) {
	if err := ctx.Err(); err != nil { // nothing sent yet, so not ambiguous
		return "", fmt.Errorf("store: put %s: %w", key, err)
	}
	// Checked here because minio-go reports these without an HTTP status, just
	// like a lost response. Repeating such a call can never succeed.
	if err := s.checkTarget(key); err != nil {
		return "", err
	}
	opts.DisableMultipart = true
	info, err := s.once.PutObject(ctx, s.bucket, s.Key(key), bytes.NewReader(body), int64(len(body)), opts)
	if err != nil {
		return "", mapConditionalErr(err, "put "+key, match)
	}
	if info.ETag == "" { // probably stored, but the caller needs the ETag
		return "", fmt.Errorf("%w: put %s: response has no etag", ErrAmbiguousWrite, key)
	}
	return info.ETag, nil
}

func (s *S3) checkTarget(key string) error {
	if err := checkKey(key, s.Key(key)); err != nil {
		return err
	}
	if err := s3utils.CheckValidBucketName(s.bucket); err != nil {
		return fmt.Errorf("store: put %s: %w", key, err)
	}
	return nil
}

func (s *S3) Get(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	rc, _, err := s.GetWithInfo(ctx, key, off, length)
	return rc, err
}

// GetWithInfo issues a single GET. Only when the server answers 416 (offset at
// or past EOF, or an empty object) does it ask for the size to tell those apart.
func (s *S3) GetWithInfo(ctx context.Context, key string, off, length int64) (io.ReadCloser, ObjectInfo, error) {
	if off < 0 {
		return nil, ObjectInfo{}, fmt.Errorf("store: %s negative offset %d", key, off)
	}
	want := length
	for range 3 { // more than one round only if the object changes meanwhile
		rc, info, err := s.getRange(ctx, key, off, want)
		switch {
		case err == nil:
			if want == length || info.Size <= off+want {
				return rc, info, nil
			}
			// want was cut to the size we saw, but the object has grown since.
			rc.Close()
			want = min(length, info.Size-off)
			continue
		case !errors.Is(err, ErrOutOfRange):
			return nil, ObjectInfo{}, err
		}

		info, err = s.Stat(ctx, key)
		if err != nil {
			return nil, ObjectInfo{}, err
		}
		start, end, err := clampRange(key, off, length, info.Size)
		if err != nil {
			return nil, ObjectInfo{}, err
		}
		if start == end {
			return io.NopCloser(bytes.NewReader(nil)), info, nil
		}
		// The range is valid after all: the object just changed, or the server
		// refuses ranges running past EOF. Ask for what exists. A read to the
		// end stays open-ended.
		if length > 0 {
			want = end - start
		}
	}
	return nil, ObjectInfo{}, fmt.Errorf("store: get %s: no stable answer for offset %d: object keeps changing or server rejects valid ranges", key, off)
}

// getRange performs one GET; length <= 0 means to the end of the object.
func (s *S3) getRange(ctx context.Context, key string, off, length int64) (io.ReadCloser, ObjectInfo, error) {
	what := "get " + key
	opts := minio.GetObjectOptions{}
	last := int64(math.MaxInt64) // last byte wanted
	if length > 0 && length <= math.MaxInt64-off {
		last = off + length - 1
	}
	ranged := off > 0 || last != math.MaxInt64
	switch {
	case !ranged: // whole object, no Range header
	case last == math.MaxInt64:
		opts.Set("Range", fmt.Sprintf("bytes=%d-", off))
	default:
		opts.Set("Range", fmt.Sprintf("bytes=%d-%d", off, last))
	}

	// Core.GetObject sends the request now, so errors surface here. The
	// *minio.Object from Client.GetObject is lazy and needs an extra Stat.
	core := minio.Core{Client: s.client}
	body, st, hdr, err := core.GetObject(ctx, s.bucket, s.Key(key), opts)
	if err != nil {
		return nil, ObjectInfo{}, mapErr(err, what)
	}
	contentRange := hdr.Get("Content-Range")
	partial := ranged && contentRange != "" // a server may ignore Range and answer 200
	size := st.Size
	var first, end int64
	if partial {
		first, end, size, err = parseContentRange(contentRange)
	}
	if err == nil && size < 0 { // chunked response, or "bytes a-b/*"
		if size, err = s.sizeOf(ctx, key, st.ETag); err != nil {
			body.Close()
			return nil, ObjectInfo{}, err
		}
	}
	info := ObjectInfo{Key: key, Size: size, ETag: st.ETag, ModTime: st.LastModified}
	switch {
	case !ranged:
		return body, info, nil
	case !partial:
		body, err := sliceBody(body, key, off, length, size)
		if err != nil {
			return nil, ObjectInfo{}, err
		}
		return body, info, nil
	case err != nil || first != off || end != min(last, size-1) || (st.Size >= 0 && st.Size != end-first+1):
		body.Close()
		return nil, ObjectInfo{}, fmt.Errorf("store: %s: asked for bytes %d-%d, got Content-Range %q, Content-Length %d",
			what, off, last, contentRange, st.Size)
	}
	return body, info, nil
}

// sizeOf learns the size of the version etag by a HEAD, for a GET whose
// response did not tell. Without a matching ETag the size could be another
// version's.
func (s *S3) sizeOf(ctx context.Context, key, etag string) (int64, error) {
	st, err := s.Stat(ctx, key)
	if err != nil {
		return 0, err
	}
	if etag == "" || st.ETag != etag {
		return 0, fmt.Errorf("store: get %s: size unknown: no ETag, or object changed during the read", key)
	}
	return st.Size, nil
}

// sliceBody cuts the requested window out of a whole-object body.
func sliceBody(body io.ReadCloser, key string, off, length, size int64) (io.ReadCloser, error) {
	start, end, err := clampRange(key, off, length, size)
	if err != nil {
		body.Close()
		return nil, err
	}
	if _, err := io.CopyN(io.Discard, body, start); err != nil {
		body.Close()
		return nil, fmt.Errorf("store: get %s: skip to offset %d: %w", key, start, err)
	}
	return struct {
		io.Reader
		io.Closer
	}{io.LimitReader(body, end-start), body}, nil
}

// parseContentRange parses "bytes first-last/size". size is -1 for "*".
func parseContentRange(v string) (first, last, size int64, err error) {
	rng, total, ok := strings.Cut(strings.TrimPrefix(v, "bytes "), "/")
	lo, hi, ok2 := strings.Cut(rng, "-")
	if !ok || !ok2 {
		return 0, 0, 0, fmt.Errorf("store: bad Content-Range %q", v)
	}
	if first, err = strconv.ParseInt(lo, 10, 64); err != nil {
		return 0, 0, 0, err
	}
	if last, err = strconv.ParseInt(hi, 10, 64); err != nil {
		return 0, 0, 0, err
	}
	if total == "*" {
		return first, last, -1, nil
	}
	size, err = strconv.ParseInt(total, 10, 64)
	if err == nil && size < 0 {
		err = fmt.Errorf("store: bad Content-Range %q", v)
	}
	return first, last, size, err
}

func (s *S3) Stat(ctx context.Context, key string) (ObjectInfo, error) {
	st, err := s.client.StatObject(ctx, s.bucket, s.Key(key), minio.StatObjectOptions{})
	if err != nil {
		return ObjectInfo{}, mapErr(err, "stat "+key)
	}
	if st.Size < 0 {
		return ObjectInfo{}, fmt.Errorf("store: stat %s: server sent no Content-Length", key)
	}
	return ObjectInfo{
		Key:     key,
		Size:    st.Size,
		ETag:    st.ETag,
		ModTime: st.LastModified,
	}, nil
}

func (s *S3) Delete(ctx context.Context, key string) error {
	err := s.client.RemoveObject(ctx, s.bucket, s.Key(key), minio.RemoveObjectOptions{})
	if err != nil && !IsNotFound(mapErr(err, "delete "+key)) {
		return fmt.Errorf("store: delete %s: %w", key, err)
	}
	return nil
}

func (s *S3) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	return s.ListAfter(ctx, prefix, "", 0)
}

// maxListPage is the most keys S3 returns per ListObjectsV2 request.
const maxListPage = 1000

func (s *S3) ListAfter(ctx context.Context, prefix, after string, limit int) ([]ObjectInfo, error) {
	what := "list " + prefix
	opts := minio.ListObjectsOptions{Prefix: s.Key(prefix), Recursive: true}
	if after != "" {
		opts.StartAfter = s.Key(after)
	}
	if limit > 0 {
		opts.MaxKeys = min(limit, maxListPage)
	}
	root := s.Key("")
	paged := after != "" || limit > 0
	prev := opts.StartAfter
	var out []ObjectInfo
	for obj := range s.client.ListObjectsIter(ctx, s.bucket, opts) {
		if obj.Err != nil {
			return nil, mapErr(obj.Err, what)
		}
		// Callers page by the last key, so a server that ignores start-after
		// or the ordering would make them skip or repeat objects.
		if paged && prev != "" && obj.Key <= prev {
			return nil, fmt.Errorf("store: %s: server returned %q after %q", what, obj.Key, prev)
		}
		prev = obj.Key
		key := strings.TrimPrefix(obj.Key, root)
		if key == "" { // placeholder object for the configured prefix itself
			continue
		}
		out = append(out, ObjectInfo{Key: key, Size: obj.Size, ETag: obj.ETag, ModTime: obj.LastModified})
		if limit > 0 && len(out) == limit {
			return out, nil
		}
	}
	// minio-go ends the iteration silently when ctx is cancelled between pages.
	if err := ctx.Err(); err != nil {
		return nil, mapErr(err, what)
	}
	return out, nil
}

// Close closes the connections that are not in use. Those of requests still
// running are closed when the requests end.
func (s *S3) Close() error {
	s.transport.CloseIdleConnections()
	return nil
}

func mapErr(err error, what string) error {
	if err == nil {
		return nil
	}
	var resp minio.ErrorResponse
	if errors.As(err, &resp) {
		if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
			return fmt.Errorf("%w: %s", ErrOutOfRange, what)
		}
		switch resp.Code {
		case "NoSuchKey", "NoSuchObject":
			return fmt.Errorf("%w: %s", ErrNotFound, what)
		case "InvalidRange":
			return fmt.Errorf("%w: %s", ErrOutOfRange, what)
		}
		return fmt.Errorf("store: %s: %s (%s): %w", what, resp.Code, resp.Message, err)
	}
	return fmt.Errorf("store: %s: %w", what, err)
}

// mapConditionalErr classifies a failed conditional PUT that was sent at most
// once. Only an answer that proves nothing was stored is unambiguous.
func mapConditionalErr(err error, what string, match bool) error {
	var resp minio.ErrorResponse
	if !errors.As(err, &resp) { // no HTTP response: network error, timeout, cancel
		return fmt.Errorf("%w: %s: %w", ErrAmbiguousWrite, what, err)
	}
	switch code := resp.StatusCode; {
	case code == http.StatusPreconditionFailed:
		return fmt.Errorf("%w: %s", ErrPreconditionFailed, what)
	case code == http.StatusConflict:
		switch resp.Code {
		// "Conflict" is minio-go's stand-in for a 409 without a body.
		case "ConditionalRequestConflict", "OperationAborted", "Conflict":
			return fmt.Errorf("%w: %s: %w", ErrConditionalConflict, what, err)
		}
		return mapErr(err, what) // e.g. R2's ObjectLockedByBucketPolicy
	case match && resp.Code == "NoSuchKey": // AWS: If-Match on a missing key is 404
		return fmt.Errorf("%w: %s: object does not exist", ErrPreconditionFailed, what)
	case code >= 300 && code < 500 && code != http.StatusRequestTimeout && code != 499:
		return mapErr(err, what)
	}
	return fmt.Errorf("%w: %s: %w", ErrAmbiguousWrite, what, err)
}

// isTransientS3 reports whether err is a retryable S3 error response, or a
// request that got no response at all (reset, refused, DNS, timeout).
func isTransientS3(err error) bool {
	var resp minio.ErrorResponse
	if !errors.As(err, &resp) {
		var ue *url.Error
		var cert *tls.CertificateVerificationError
		return errors.As(err, &ue) && !errors.Is(err, context.Canceled) && !errors.As(err, &cert)
	}
	switch resp.Code {
	case "InternalError", "SlowDown", "RequestTimeout", "ServiceUnavailable",
		"RequestThrottled", "Throttling", "ThrottlingException", "TooManyRequests":
		return true
	}
	switch resp.StatusCode {
	case http.StatusRequestTimeout, http.StatusTooManyRequests, 499,
		http.StatusInternalServerError, http.StatusBadGateway,
		http.StatusServiceUnavailable, http.StatusGatewayTimeout, 520:
		return true
	}
	return false
}
