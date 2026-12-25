package scaletest

import (
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"

	"github.com/minio/minio-go/v7"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

var (
	// ErrInjected is in the chain of every injected error.
	ErrInjected = errors.New("scaletest: injected fault")
	// ErrInjectedTimeout is an ErrInjected that store.IsTransient reports as
	// retryable, like a request whose response never arrived.
	ErrInjectedTimeout error = timeoutError{}
)

type timeoutError struct{}

func (timeoutError) Error() string { return "scaletest: injected timeout" }
func (timeoutError) Timeout() bool { return true }
func (timeoutError) Unwrap() error { return ErrInjected }

// When says on which side of the operation's effect a fault strikes.
type When int

const (
	// Before fails the request without passing it to the backend.
	Before When = iota
	// After lets the request take effect and then reports failure anyway: the
	// ambiguous result of a lost response.
	After
	// BodyError serves AfterBytes bytes of a GET body, then fails the read.
	BodyError
	// BodyTruncate serves AfterBytes bytes of a GET body, then reports a clean
	// io.EOF although more follows: a short read nothing announces.
	BodyTruncate
)

// Fault fails matching requests. Set the fields, then pass it to Inject; do
// not change them afterwards.
//
// On a conditional PUT the error is classified as the S3 adapter would. An
// After fault is store.ErrAmbiguousWrite, wrapping Err. So is a Before fault
// whose Err proves nothing to the caller: a 5xx, and everything that is not an
// answer of the server, such as a timeout, a cancellation or a reset. A Before
// fault with a 4xx answer such as 429, or without an Err, is a plain rejection. An After
// fault does not strike a conditional PUT that the adapter refused to send, for
// example for an invalid ETag, but that call does use up a turn of Nth.
type Fault struct {
	Op    Op
	Match func(key string) bool // nil matches every key; List passes its prefix
	Nth   int64                 // fail only the Nth match, from 1; 0 fails all
	When  When
	Err   error // nil means ErrInjected; unused by BodyTruncate

	AfterBytes int64 // for BodyError and BodyTruncate

	seen  int64 // matches so far, guarded by Instrumented.mu
	fired atomic.Int64
}

// Fired reports how many requests the fault has struck. Tests should check it:
// a fault that never fires proves nothing.
func (f *Fault) Fired() int64 { return f.fired.Load() }

func (f *Fault) fire(c *call) error {
	f.fired.Add(1)
	err := f.Err
	if err == nil {
		err = ErrInjected
	}
	if c.cond && (f.When == After || !provesRejection(err)) {
		if isRefusal(err) { // as a cause it would contradict the ambiguity
			err = errors.New(err.Error())
		}
		return fmt.Errorf("%w: %s %s: %w", store.ErrAmbiguousWrite, c.op, c.key, injected(err))
	}
	err = injected(err)
	return fmt.Errorf("%s %s: %w", c.op, c.key, err)
}

// injected puts ErrInjected into the chain of err.
func injected(err error) error {
	if errors.Is(err, ErrInjected) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrInjected, err)
}

// isRefusal reports the two answers by which a server declines a conditional PUT.
func isRefusal(err error) bool {
	return errors.Is(err, store.ErrPreconditionFailed) || errors.Is(err, store.ErrConditionalConflict)
}

// provesRejection mirrors how store.S3 classifies a failed conditional PUT:
// whether err tells the caller that nothing was stored. Only an answer of the
// server does. ErrInjected itself stands for one.
func provesRejection(err error) bool {
	var resp minio.ErrorResponse
	switch {
	case isRefusal(err):
		return true
	case errors.As(err, &resp):
		c := resp.StatusCode
		return c >= 300 && c < 500 && c != http.StatusRequestTimeout && c != 499
	}
	return err == ErrInjected
}

// wasSent reports whether a conditional PUT that ended with err left the
// adapter. Everything the server or the network says has one of these forms;
// any other error is the adapter refusing the arguments.
func wasSent(err error) bool {
	var resp minio.ErrorResponse
	return err == nil || isRefusal(err) || errors.Is(err, store.ErrAmbiguousWrite) || errors.As(err, &resp)
}

// Inject arms f and returns it. Nth counts matching requests from this moment,
// in the order they reach the backend, that is after any latency. Faults are
// tried in the order they were injected; one that claims a request hides
// it from the later ones.
func (b *Instrumented) Inject(f *Fault) *Fault {
	if !f.Op.valid() || f.When < Before || f.When > BodyTruncate ||
		(f.When >= BodyError && f.Op != OpGet) {
		panic(fmt.Sprintf("scaletest: impossible fault: op %s, when %d", f.Op, f.When))
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.faults = append(b.faults, f)
	return f
}

// ClearFaults disarms every fault.
func (b *Instrumented) ClearFaults() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.faults = nil
}

func (b *Instrumented) matchFault(op Op, key string) *Fault {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, f := range b.faults {
		if f.Op != op || (f.Match != nil && !f.Match(key)) {
			continue
		}
		f.seen++
		if f.Nth == 0 || f.seen == f.Nth {
			return f
		}
	}
	return nil
}
