package scaletest

import (
	"errors"
	"fmt"
	"sync/atomic"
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
)

// Fault fails matching requests. Set the fields, then pass it to Inject; do
// not change them afterwards.
type Fault struct {
	Op    Op
	Match func(key string) bool // nil matches every key; List passes its prefix
	Nth   int64                 // fail only the Nth match, from 1; 0 fails all
	When  When
	Err   error // nil means ErrInjected

	seen  int64 // matches so far, guarded by Instrumented.mu
	fired atomic.Int64
}

// Fired reports how many requests the fault has failed. Tests should check it:
// a fault that never fires proves nothing.
func (f *Fault) Fired() int64 { return f.fired.Load() }

func (f *Fault) fire(op Op, key string) error {
	f.fired.Add(1)
	err := f.Err
	if err == nil {
		err = ErrInjected
	}
	if !errors.Is(err, ErrInjected) {
		err = errors.Join(ErrInjected, err)
	}
	return fmt.Errorf("%s %s: %w", op, key, err)
}

// Inject arms f and returns it. Nth counts matches from this moment. Faults
// are tried in the order they were injected; one that claims a request hides
// it from the later ones.
func (b *Instrumented) Inject(f *Fault) *Fault {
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
