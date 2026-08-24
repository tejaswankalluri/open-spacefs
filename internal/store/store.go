// Package store defines the object-storage abstraction used by the cache,
// pipeline, and metadata layers. Implementations must be safe for concurrent use.
package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"
)

var (
	// ErrNotFound is returned when the requested key does not exist.
	ErrNotFound = errors.New("store: object not found")
	// ErrOutOfRange is returned when a requested byte range starts past EOF.
	ErrOutOfRange = errors.New("store: range out of bounds")
)

// ObjectInfo describes a stored object.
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
type Backend interface {
	// Probe verifies connectivity and bucket existence cheaply.
	Probe(ctx context.Context) error
	// Put stores r under key. size < 0 means the size is unknown up front.
	Put(ctx context.Context, key string, r io.Reader, size int64) error
	Get(ctx context.Context, key string, off, length int64) (io.ReadCloser, error)
	Stat(ctx context.Context, key string) (ObjectInfo, error)
	// Delete is idempotent: deleting a missing key succeeds.
	Delete(ctx context.Context, key string) error
	// List returns objects whose keys begin with prefix, ordered by key.
	List(ctx context.Context, prefix string) ([]ObjectInfo, error)
	Close() error
}

// IsNotFound reports whether err (or its chain) represents a missing object.
func IsNotFound(err error) bool { return errors.Is(err, ErrNotFound) }

// IsTransient reports whether err looks retryable (throttling, timeouts,
// server-side transient failures).
func IsTransient(err error) bool {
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
	if length <= 0 {
		length = size - off
	}
	end := off + length
	if end > size {
		end = size
	}
	return off, end, nil
}
