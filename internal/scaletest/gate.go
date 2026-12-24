package scaletest

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"
)

// Gate measures upload (or any request) concurrency independently of CPU
// speed. It holds matching requests until Want of them are waiting at once,
// keeps them for Linger so that surplus ones have time to show up, and then
// lets everything through. If Want is not reached within Timeout of the first
// arrival it gives up and opens. Peak covers the whole run, not only the hold.
type Gate struct {
	Op      Op
	Match   func(key string) bool // nil matches every key
	Want    int
	Timeout time.Duration
	Linger  time.Duration

	mu        sync.Mutex
	open      chan struct{}
	isOpen    bool
	started   bool
	reached   bool
	cur, peak int
}

// SetGate installs g for requests that begin from now on; nil removes it. Use
// a Gate once.
func (b *Instrumented) SetGate(g *Gate) *Gate {
	if g != nil {
		if !g.Op.valid() || g.Want < 1 || g.Timeout <= 0 {
			panic("scaletest: gate needs a valid Op, Want and Timeout")
		}
		g.open = make(chan struct{})
	}
	b.gate.Store(g)
	return g
}

// Peak is the most matching requests that were in flight at once.
func (g *Gate) Peak() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.peak
}

// Check returns nil if exactly Want matching requests were in flight at the
// busiest moment. Call it after the workload has finished.
func (g *Gate) Check() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.peak != g.Want {
		return fmt.Errorf("peak concurrent %ss = %d, want %d", g.Op, g.peak, g.Want)
	}
	return nil
}

func (g *Gate) matches(op Op, key string) bool {
	return op == g.Op && (g.Match == nil || g.Match(key))
}

func (g *Gate) enter(ctx context.Context) {
	g.mu.Lock()
	g.cur++
	g.peak = max(g.peak, g.cur)
	if !g.started {
		g.started = true
		time.AfterFunc(g.Timeout, func() { g.release(false) })
	}
	if g.cur >= g.Want && !g.reached {
		g.reached = true
		time.AfterFunc(g.Linger, func() { g.release(true) })
	}
	g.mu.Unlock()
	select {
	case <-g.open:
	case <-ctx.Done():
	}
}

// release opens the gate. The timeout does not cut a linger short.
func (g *Gate) release(lingered bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.isOpen || (g.reached && !lingered) {
		return
	}
	g.isOpen = true
	close(g.open)
}

func (g *Gate) leave() {
	g.mu.Lock()
	g.cur--
	g.mu.Unlock()
}

// IsPack matches the keys of v3 data and metadata packs (ADR-020).
func IsPack(key string) bool { return strings.Contains(key, "/packs/") }
