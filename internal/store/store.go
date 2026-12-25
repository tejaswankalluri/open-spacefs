// Package store defines the object-storage abstraction used by the cache,
// pipeline, and metadata layers. Implementations must be safe for concurrent use.
package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/minio/minio-go/v7/pkg/s3utils"
)

var (
	// ErrNotFound is returned when the requested key does not exist.
	ErrNotFound = errors.New("store: object not found")
	// ErrOutOfRange is returned when a requested byte range starts past EOF.
	ErrOutOfRange = errors.New("store: range out of bounds")
	// ErrPreconditionFailed is returned by PutIfAbsent when the key exists and
	// by PutIfMatch when the object is missing or has another ETag. The object
	// in the way can still be the caller's own; see Backend.
	ErrPreconditionFailed = errors.New("store: precondition failed")
	// ErrConditionalConflict is returned when the server gave up on a
	// conditional PUT because of a concurrent operation on the key (S3's 409
	// ConditionalRequestConflict). Nothing was written and the race is not
	// decided: repeat the same call. IsTransient reports true.
	ErrConditionalConflict = errors.New("store: conditional request conflict")
	// ErrAmbiguousWrite is returned when a conditional PUT may or may not have
	// been stored, e.g. the response was lost. See Backend for how to resolve
	// it. IsTransient reports false, so generic retry loops do not repeat the
	// call and mistake their own first attempt for a lost race.
	ErrAmbiguousWrite = errors.New("store: conditional write outcome unknown")
)

// ObjectInfo describes a stored object. ETag is opaque and unquoted. It is
// usually a hash of the content, so writing identical bytes yields the same ETag.
type ObjectInfo struct {
	Key     string
	Size    int64
	ETag    string
	ModTime time.Time
}

// Backend is the minimal object-storage surface SpaceFS needs.
//
// Get semantics: length <= 0 means "to end of object". An offset equal to the
// object size returns an empty reader; an offset beyond size returns ErrOutOfRange.
//
// Conditional PUTs (PutIfAbsent, PutIfMatch) are only as good as the server: it
// must honour If-None-Match and If-Match atomically. One that ignores them
// answers 200 and overwrites, silently losing commits. Run
// CheckConditionalWrites before relying on them.
//
// The adapter sends each conditional PUT at most once. The outcome is one of:
//
//   - nil: stored, and the returned ETag is the new object's.
//   - ErrPreconditionFailed: the condition did not hold. Usually another writer
//     won, but the object in the way may be the caller's own: from an earlier
//     ambiguous call, or from this one if a proxy or the service itself repeated
//     the request. Always compare writer id and nonce before treating it as a
//     lost race.
//   - ErrConditionalConflict: this call stored nothing; repeat it.
//   - ErrAmbiguousWrite: unknown (lost response, timeout, cancelled context,
//     5xx). The write may even land after this call returns.
//   - any other error: rejected, this call stored nothing.
//
// To resolve ErrAmbiguousWrite, read the key back and compare a nonce that is
// unique to the attempt. If the nonce matches, the write succeeded. If another
// writer's object is there, read it as a lost race (for PutIfMatch the write
// may also have landed and since been replaced; the nonce must be traceable in
// the successor if that matters). If the key is unchanged, that is NOT proof of
// failure: repeat the same call with the same condition and body, and read back
// again on ErrPreconditionFailed. Do not move the payload to another key while
// the outcome is open.
//
// PutIfMatch compares content-derived ETags, so every version of a CAS object
// must contain something unique or an A-B-A change goes unnoticed.
//
// A caller that needs the server's clock asks for it with WithServerTime. Wrappers
// must therefore pass on the context they get, or one made from it.
type Backend interface {
	// Probe verifies connectivity and bucket existence cheaply.
	Probe(ctx context.Context) error
	// Put stores r under key. size < 0 means the size is unknown up front.
	//
	// Put is for immutable or content-addressed keys, where repeating it is
	// harmless. For a key that changes, do not repeat a Put whose response was
	// lost: the repeat, or the first attempt arriving late, can overwrite newer
	// data. The S3 adapter itself repeats failed Puts, so not looping is no
	// protection. Use PutIfMatch for mutable keys.
	Put(ctx context.Context, key string, r io.Reader, size int64) error
	Get(ctx context.Context, key string, off, length int64) (io.ReadCloser, error)
	// GetWithInfo is Get plus the metadata of the exact version being read.
	// ObjectInfo.Size is the size of the whole object, not of the range.
	GetWithInfo(ctx context.Context, key string, off, length int64) (io.ReadCloser, ObjectInfo, error)
	Stat(ctx context.Context, key string) (ObjectInfo, error)
	// PutIfAbsent stores body only if key does not exist and returns the new
	// ETag. body must not be modified after the call, even once it returned.
	PutIfAbsent(ctx context.Context, key string, body []byte) (etag string, err error)
	// PutIfMatch replaces key only if its current ETag is etag and returns the
	// new ETag. A missing key is ErrPreconditionFailed. body must not be
	// modified after the call, even once it returned.
	PutIfMatch(ctx context.Context, key string, body []byte, etag string) (newETag string, err error)
	// Delete is idempotent: deleting a missing key succeeds.
	Delete(ctx context.Context, key string) error
	// List returns objects whose keys begin with prefix, ordered by key.
	List(ctx context.Context, prefix string) ([]ObjectInfo, error)
	// ListAfter returns up to limit objects whose keys begin with prefix and
	// sort strictly after the key after, ordered by key. after need not exist;
	// "" starts at the beginning. limit <= 0 means no limit. Pass the last
	// returned key as after to get the next page; fewer than limit results
	// means the end.
	ListAfter(ctx context.Context, prefix, after string, limit int) ([]ObjectInfo, error)
	Close() error
}

// IsNotFound reports whether err (or its chain) represents a missing object.
func IsNotFound(err error) bool { return errors.Is(err, ErrNotFound) }

// IsPreconditionFailed reports whether err (or its chain) is a failed
// conditional PUT.
func IsPreconditionFailed(err error) bool { return errors.Is(err, ErrPreconditionFailed) }

// IsTransient reports whether err looks retryable (throttling, timeouts,
// server-side transient failures) by simply repeating the call. It is false for
// ErrAmbiguousWrite, which must be resolved by reading back first.
func IsTransient(err error) bool {
	if errors.Is(err, ErrAmbiguousWrite) || errors.Is(err, ErrPreconditionFailed) {
		return false
	}
	if errors.Is(err, ErrConditionalConflict) || isTransientS3(err) {
		return true
	}
	var resp interface{ Code() string }
	if errors.As(err, &resp) {
		switch resp.Code() {
		case "InternalError", "SlowDown", "RequestTimeout",
			"ServiceUnavailable", "RequestThrottled":
			return true
		}
	}
	var ne interface{ Timeout() bool }
	if errors.As(err, &ne) {
		return ne.Timeout()
	}
	return errors.Is(err, context.DeadlineExceeded)
}

// clampRange validates and normalizes a Get request against size.
// Returns the effective [off, off+len) window with len >= 0.
func clampRange(key string, off, length, size int64) (int64, int64, error) {
	if off < 0 {
		return 0, 0, fmt.Errorf("store: %s negative offset %d", key, off)
	}
	if off > size {
		return 0, 0, fmt.Errorf("%w: %s offset %d > size %d", ErrOutOfRange, key, off, size)
	}
	if length <= 0 || length > size-off { // compared this way to avoid overflow
		length = size - off
	}
	return off, off + length, nil
}

// checkKey rejects keys no server would accept. full is key as sent.
func checkKey(key, full string) error {
	if strings.Trim(key, "/ ") == "" {
		return fmt.Errorf("store: empty key %q", key)
	}
	if err := s3utils.CheckValidObjectName(full); err != nil {
		return fmt.Errorf("store: invalid key %q: %w", key, err)
	}
	return nil
}

// checkMatchETag rejects ETags that could never match or would match anything.
func checkMatchETag(key, etag string) error {
	if etag == "" || etag == "*" || strings.ContainsAny(etag, "\"\r\n") {
		return fmt.Errorf("store: put %s: invalid etag %q", key, etag)
	}
	return nil
}
