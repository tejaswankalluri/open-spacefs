package scaletest

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// Gate measures upload (or any request) concurrency independently of CPU
// speed. It holds matching requests until Want of them are waiting at once,
// keeps them until none has arrived for Linger, so that surplus ones have time
// to show up, and then lets everything through. If Want is not reached within Timeout of the first
// arrival it gives up and opens. Surplus requests that keep arriving hold it for
// at most maxLingers times Linger. Peak covers the whole run, not only the hold.
type Gate struct {
	Op Op
	// Match selects requests by key and, for PUTs, by the first bytes of the
	// body (at most 16; nil otherwise). A nil Match selects every request.
	Match   func(key string, head []byte) bool
	Want    int
	Timeout time.Duration
	Linger  time.Duration

	mu        sync.Mutex
	open      chan struct{}
	isOpen    bool
	started   bool
	linger    *time.Timer // set once Want is reached
	lingerEnd time.Time
	lingerCap time.Time // that lingerEnd never gets past
	cur, peak int
}

// maxLingers bounds how long a Gate stays closed after Want was reached.
const maxLingers = 10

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

func (g *Gate) matches(c *call) bool {
	return c.op == g.Op && (g.Match == nil || g.Match(c.key, c.head))
}

func (g *Gate) enter(ctx context.Context) {
	g.mu.Lock()
	g.cur++
	g.peak = max(g.peak, g.cur)
	if !g.started {
		g.started = true
		time.AfterFunc(g.Timeout, g.giveUp)
	}
	if g.linger != nil || g.cur >= g.Want {
		now := time.Now()
		if g.linger == nil {
			g.lingerCap = now.Add(maxLingers * g.Linger)
		}
		if g.lingerEnd = now.Add(g.Linger); g.lingerEnd.After(g.lingerCap) {
			g.lingerEnd = g.lingerCap
		}
		if g.linger == nil {
			g.linger = time.AfterFunc(g.Linger, g.endLinger)
		} else if !g.isOpen {
			g.linger.Reset(g.lingerEnd.Sub(now))
		}
	}
	g.mu.Unlock()
	select {
	case <-g.open:
	case <-ctx.Done():
	}
}

// giveUp opens the gate at the timeout, unless Want was reached: then only the
// end of the linger does.
func (g *Gate) giveUp() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.linger == nil {
		g.release()
	}
}

func (g *Gate) endLinger() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !time.Now().Before(g.lingerEnd) { // else an arrival has just reset the timer
		g.release()
	}
}

func (g *Gate) release() {
	if !g.isOpen {
		g.isOpen = true
		close(g.open)
	}
}

func (g *Gate) leave() {
	g.mu.Lock()
	g.cur--
	g.mu.Unlock()
}

// IsDataPack is a Gate.Match for uploads of v3 data packs. Metadata packs share
// their key prefix and differ only in the pack header (see package pack).
func IsDataPack(key string, head []byte) bool {
	return strings.Contains(key, "/packs/") && isPack(head, pack.KindData)
}

func isPack(head []byte, kind pack.Kind) bool {
	return len(head) > 10 && string(head[:8]) == "OSFSPACK" && pack.Kind(head[10]) == kind
}
