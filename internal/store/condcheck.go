package store

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"
)

// ErrConditionalWritesUnsupported means the server does not enforce
// If-None-Match or If-Match on PUT, so it cannot hold a metadata log.
var ErrConditionalWritesUnsupported = errors.New("store: server does not enforce conditional writes")

// checkRacers is how many creates of one key the check runs at once.
const checkRacers = 8

// CheckConditionalWrites tests on scratch objects under keyPrefix that b
// enforces conditional PUTs, and deletes them again. It sends about 20 small
// requests.
//
// ErrConditionalWritesUnsupported means b was seen breaking the rules. Any
// other error (network, throttling, permissions, cancellation) means "not
// known", not "unsupported": the check could not be completed.
//
// A nil result is not a proof. The check includes a short race that can expose
// a server which tests the condition and writes in two separate steps, but
// such a server may also get through by luck.
func CheckConditionalWrites(ctx context.Context, b Backend, keyPrefix string) error {
	c := condCheck{b: b, nonce: rand.Text()}
	c.key = "condcheck-" + c.nonce
	if p := strings.TrimSuffix(keyPrefix, "/"); p != "" {
		c.key = p + "/" + c.key
	}
	raceKey := c.key + "-race"
	defer c.cleanUp(ctx, c.key, raceKey)

	if err := c.sequence(ctx); err != nil {
		return err
	}
	return c.race(ctx, raceKey)
}

type condCheck struct {
	b          Backend
	key, nonce string
}

func (c *condCheck) cleanUp(ctx context.Context, keys ...string) {
	// Also after failure or cancellation: a write may have landed.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	for _, key := range keys {
		if err := c.b.Delete(ctx, key); err != nil {
			slog.Warn("store: conditional write check left an object behind", "key", key, "err", err)
		}
	}
}

// body returns a payload unique to this run and step.
func (c *condCheck) body(step string) string { return step + "-" + c.nonce }

// holds reports whether key contains exactly body, and its ETag.
func (c *condCheck) holds(ctx context.Context, key, body string) (bool, string, error) {
	rc, info, err := c.b.GetWithInfo(ctx, key, 0, 0)
	if IsNotFound(err) {
		return false, "", nil
	}
	if err != nil {
		return false, "", fmt.Errorf("store: conditional write check: read back: %w", err)
	}
	defer rc.Close()
	got, err := io.ReadAll(rc)
	if err != nil {
		return false, "", fmt.Errorf("store: conditional write check: read back: %w", err)
	}
	return string(got) == body, info.ETag, nil
}

// mustStore runs a put whose condition holds. A 412 is a violation only if the
// body is not there: a proxy or the service may have repeated a request that
// was already stored.
func (c *condCheck) mustStore(ctx context.Context, what, body string, put func([]byte) (string, error)) (string, error) {
	etag, err := retryThrottled(ctx, func() (string, error) { return put([]byte(body)) })
	if err == nil {
		return etag, nil
	}
	if !IsPreconditionFailed(err) {
		return "", fmt.Errorf("store: conditional write check: %s: %w", what, err)
	}
	stored, etag, err := c.holds(ctx, c.key, body)
	if err != nil {
		return "", err
	}
	if !stored {
		return "", fmt.Errorf("%w: %s was rejected", ErrConditionalWritesUnsupported, what)
	}
	return etag, nil
}

// mustReject runs a put whose condition does not hold; the object must still
// contain current afterwards.
func (c *condCheck) mustReject(ctx context.Context, what, body, current string, put func([]byte) (string, error)) error {
	_, err := retryThrottled(ctx, func() (string, error) { return put([]byte(body)) })
	if err == nil {
		return fmt.Errorf("%w: %s was accepted", ErrConditionalWritesUnsupported, what)
	}
	if !IsPreconditionFailed(err) {
		return fmt.Errorf("store: conditional write check: %s: %w", what, err)
	}
	unchanged, _, err := c.holds(ctx, c.key, current)
	if err != nil {
		return err
	}
	if !unchanged {
		return fmt.Errorf("%w: %s was answered 412 but changed the object", ErrConditionalWritesUnsupported, what)
	}
	return nil
}

func (c *condCheck) sequence(ctx context.Context) error {
	create := func(body []byte) (string, error) { return c.b.PutIfAbsent(ctx, c.key, body) }
	first, second := c.body("1"), c.body("3")

	etag, err := c.mustStore(ctx, "If-None-Match on a new key", first, create)
	if err != nil {
		return err
	}
	swap := func(body []byte) (string, error) { return c.b.PutIfMatch(ctx, c.key, body, etag) }

	if err := c.mustReject(ctx, "If-None-Match on an existing key", c.body("2"), first, create); err != nil {
		return err
	}
	if _, err := c.mustStore(ctx, "If-Match with the current ETag", second, swap); err != nil {
		return err
	}
	return c.mustReject(ctx, "If-Match with a stale ETag", c.body("4"), second, swap)
}

// race creates one fresh key from several goroutines at once. At most one may
// succeed, and its body must be the one stored. Racers that are throttled or
// fail otherwise are not repeated; they just do not count.
func (c *condCheck) race(ctx context.Context, key string) error {
	var wg sync.WaitGroup
	var mu sync.Mutex
	var winners []string
	start := make(chan struct{})
	for i := range checkRacers {
		body := c.body(fmt.Sprintf("race%d", i))
		wg.Go(func() {
			<-start
			if _, err := c.b.PutIfAbsent(ctx, key, []byte(body)); err == nil {
				mu.Lock()
				winners = append(winners, body)
				mu.Unlock()
			}
		})
	}
	close(start)
	wg.Wait()

	if err := ctx.Err(); err != nil {
		return fmt.Errorf("store: conditional write check: race: %w", err)
	}
	switch len(winners) {
	case 0: // nothing learned beyond the sequence, which passed
		return nil
	case 1:
		kept, _, err := c.holds(ctx, key, winners[0])
		if err == nil && !kept {
			err = fmt.Errorf("%w: a racing If-None-Match overwrote the winner", ErrConditionalWritesUnsupported)
		}
		return err
	}
	return fmt.Errorf("%w: %d of %d racing creates of one key succeeded",
		ErrConditionalWritesUnsupported, len(winners), checkRacers)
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
