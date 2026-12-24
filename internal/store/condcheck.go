package store

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
)

// ErrConditionalWritesUnsupported means the server does not enforce
// If-None-Match or If-Match on PUT, so it cannot hold a metadata log.
var ErrConditionalWritesUnsupported = errors.New("store: server does not enforce conditional writes")

// CheckConditionalWrites tests on a scratch object under keyPrefix that b
// enforces conditional PUTs, and deletes the object again. It returns
// ErrConditionalWritesUnsupported if b does not; any other error means the
// check could not be completed and says nothing about b.
func CheckConditionalWrites(ctx context.Context, b Backend, keyPrefix string) error {
	nonce := rand.Text()
	key := "condcheck-" + nonce
	if p := strings.TrimSuffix(keyPrefix, "/"); p != "" {
		key = p + "/" + key
	}
	defer func() {
		// Also after failure or cancellation: a write may have landed.
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if err := b.Delete(cctx, key); err != nil {
			slog.Warn("store: conditional write check left an object behind", "key", key, "err", err)
		}
	}()

	create := func(body string) (string, error) {
		return retryThrottled(ctx, func() (string, error) { return b.PutIfAbsent(ctx, key, []byte(body+nonce)) })
	}
	swap := func(body, etag string) (string, error) {
		return retryThrottled(ctx, func() (string, error) { return b.PutIfMatch(ctx, key, []byte(body+nonce), etag) })
	}

	etag, err := create("1-")
	if err != nil {
		return fmt.Errorf("store: conditional write check: create: %w", err)
	}
	if _, err := create("2-"); !IsPreconditionFailed(err) {
		return checkVerdict("If-None-Match on an existing key", err)
	}
	if _, err := swap("3-", etag); IsPreconditionFailed(err) {
		return fmt.Errorf("%w: If-Match with the current ETag was rejected", ErrConditionalWritesUnsupported)
	} else if err != nil {
		return fmt.Errorf("store: conditional write check: swap: %w", err)
	}
	if _, err := swap("4-", etag); !IsPreconditionFailed(err) {
		return checkVerdict("If-Match with a stale ETag", err)
	}
	return nil
}

func checkVerdict(what string, err error) error {
	if err == nil {
		return fmt.Errorf("%w: %s was accepted", ErrConditionalWritesUnsupported, what)
	}
	return fmt.Errorf("store: conditional write check: %s: %w", what, err)
}

// retryThrottled repeats put while it reports a transient refusal. The check
// writes one key several times in a row, which R2 limits to about 1/s.
func retryThrottled(ctx context.Context, put func() (string, error)) (string, error) {
	for delay := 250 * time.Millisecond; ; delay *= 2 {
		etag, err := put()
		if !IsTransient(err) || delay > 2*time.Second {
			return etag, err
		}
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
}
