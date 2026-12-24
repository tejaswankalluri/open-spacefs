// Package scaletest is the measuring stick for storage work (ADR-020): a
// store.Backend wrapper that counts requests and bytes, adds latency and
// injects faults, plus request budgets and deterministic data generators.
// It is imported by tests only.
package scaletest

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// Op identifies one kind of Backend request.
type Op int

const (
	OpPut Op = iota
	OpGet
	OpStat // HEAD on the wire
	OpList
	OpDelete
	OpProbe
	numOps
)

func (o Op) String() string {
	switch o {
	case OpPut:
		return "PUT"
	case OpGet:
		return "GET"
	case OpStat:
		return "HEAD"
	case OpList:
		return "LIST"
	case OpDelete:
		return "DELETE"
	case OpProbe:
		return "PROBE"
	}
	return fmt.Sprintf("Op(%d)", int(o))
}

// listPageKeys is the S3 limit on keys per LIST response.
const listPageKeys = 1000

// Instrumented wraps a store.Backend. It is safe for concurrent use.
//
// What is counted: one call to a Backend method is one request, whether it
// succeeds, fails, or is failed by an injected fault. Calls an adapter makes
// internally are invisible here (store.S3.Get, for one, also sends a HEAD).
//
// NEW BACKEND METHODS NEED EXPLICIT COUNTING. The interface is embedded so
// that adding a method to store.Backend does not break this package, but an
// embedded method goes straight to the inner backend: no count, no latency,
// no faults. Wrap each new method here the way Put and Get are wrapped, then
// add it to the list in TestBackendMethodsAreInstrumented.
type Instrumented struct {
	store.Backend

	ops       [numOps]opCounters
	listPages atomic.Int64
	bytesUp   atomic.Int64
	bytesDown atomic.Int64
	all       gauge

	mu     sync.Mutex // guards faults and their match counters
	faults []*Fault
}

type opCounters struct {
	count, errs atomic.Int64
	latency     atomic.Int64 // nanoseconds
	flight      gauge
}

// gauge tracks a current level and its high-water mark.
type gauge struct{ cur, peak atomic.Int64 }

func (g *gauge) inc() {
	n := g.cur.Add(1)
	for {
		p := g.peak.Load()
		if n <= p || g.peak.CompareAndSwap(p, n) {
			return
		}
	}
}

func (g *gauge) dec() { g.cur.Add(-1) }

// Wrap instruments inner. Close on the wrapper closes inner.
func Wrap(inner store.Backend) *Instrumented { return &Instrumented{Backend: inner} }

// SetLatency delays every later request of kind op by d before it reaches the
// backend. The delay ends early with ctx.Err() if the context is cancelled.
func (b *Instrumented) SetLatency(op Op, d time.Duration) { b.ops[op].latency.Store(int64(d)) }

// SetAllLatency applies SetLatency to every kind of request.
func (b *Instrumented) SetAllLatency(d time.Duration) {
	for op := range numOps {
		b.SetLatency(op, d)
	}
}

// call is one request in progress.
type call struct {
	b     *Instrumented
	op    Op
	key   string
	fault *Fault // After fault to report once the operation has run
}

// begin opens a request: count it, wait out the latency, apply Before faults.
// On a nil error the caller runs the operation and must then call end (Get
// closes the call with its body). On an error the request is already closed.
func (b *Instrumented) begin(ctx context.Context, op Op, key string) (*call, error) {
	oc := &b.ops[op]
	oc.count.Add(1)
	oc.flight.inc()
	b.all.inc()
	c := &call{b: b, op: op, key: key, fault: b.matchFault(op, key)}
	if d := time.Duration(oc.latency.Load()); d > 0 {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
			return nil, c.close(ctx.Err())
		}
	}
	if c.fault != nil && c.fault.When == Before {
		return nil, c.close(c.fault.fire(op, key))
	}
	return c, nil
}

// end closes the request with the operation's result. An After fault replaces
// that result: the caller cannot learn what really happened.
func (c *call) end(err error) error {
	if c.fault != nil {
		err = c.fault.fire(c.op, c.key)
	}
	return c.close(err)
}

func (c *call) close(err error) error {
	if err != nil {
		c.b.ops[c.op].errs.Add(1)
	}
	c.b.ops[c.op].flight.dec()
	c.b.all.dec()
	return err
}

func (b *Instrumented) Probe(ctx context.Context) error {
	c, err := b.begin(ctx, OpProbe, "")
	if err != nil {
		return err
	}
	return c.end(b.Backend.Probe(ctx))
}

// Put counts the bytes the backend reads from r. The backend sees r only as a
// plain io.Reader, so an adapter that seeks to retry an upload cannot do so.
func (b *Instrumented) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	c, err := b.begin(ctx, OpPut, key)
	if err != nil {
		return err
	}
	return c.end(b.Backend.Put(ctx, key, &countingReader{r: r, n: &b.bytesUp}, size))
}

// Get counts body bytes as the caller reads them. The request stays in flight
// until the body is closed, so an unclosed body shows up in InFlight.
func (b *Instrumented) Get(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	c, err := b.begin(ctx, OpGet, key)
	if err != nil {
		return nil, err
	}
	rc, err := b.Backend.Get(ctx, key, off, length)
	if err != nil || c.fault != nil {
		if rc != nil {
			rc.Close()
		}
		return nil, c.end(err)
	}
	return &body{countingReader: countingReader{r: rc, n: &b.bytesDown}, rc: rc, c: c}, nil
}

func (b *Instrumented) Stat(ctx context.Context, key string) (store.ObjectInfo, error) {
	c, err := b.begin(ctx, OpStat, key)
	if err != nil {
		return store.ObjectInfo{}, err
	}
	info, err := b.Backend.Stat(ctx, key)
	if err = c.end(err); err != nil {
		return store.ObjectInfo{}, err
	}
	return info, nil
}

func (b *Instrumented) Delete(ctx context.Context, key string) error {
	c, err := b.begin(ctx, OpDelete, key)
	if err != nil {
		return err
	}
	return c.end(b.Backend.Delete(ctx, key))
}

// List is one call but, on S3, one request per 1000 keys; Snapshot.ListPages
// records the latter. Latency applies once per call.
func (b *Instrumented) List(ctx context.Context, prefix string) ([]store.ObjectInfo, error) {
	c, err := b.begin(ctx, OpList, prefix)
	if err != nil {
		b.listPages.Add(1)
		return nil, err
	}
	objs, err := b.Backend.List(ctx, prefix)
	b.listPages.Add(max(1, (int64(len(objs))+listPageKeys-1)/listPageKeys))
	if err = c.end(err); err != nil {
		return nil, err
	}
	return objs, nil
}

type countingReader struct {
	r io.Reader
	n *atomic.Int64
}

func (r *countingReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	r.n.Add(int64(n))
	return n, err
}

type body struct {
	countingReader
	rc   io.Closer
	c    *call
	once sync.Once
}

func (r *body) Close() error {
	err := r.rc.Close()
	r.once.Do(func() { _ = r.c.close(nil) })
	return err
}

// OpStats is the activity of one kind of request.
type OpStats struct {
	Count    int64 // calls, including failed ones
	Errors   int64 // calls that returned an error (a missing key counts)
	InFlight int64 // calls open at the time of the snapshot
	Peak     int64 // most calls open at once since the last Reset
}

// Snapshot is a copy of the counters. Counters are read one by one: take it
// while no requests are running if the numbers must agree with each other.
type Snapshot struct {
	Ops       [numOps]OpStats // indexed by Op
	ListPages int64           // requests the LIST calls cost on S3
	BytesUp   int64
	BytesDown int64
	InFlight  int64 // all kinds together
	Peak      int64 // all kinds together, since the last Reset
}

func (b *Instrumented) Snapshot() Snapshot {
	s := Snapshot{
		ListPages: b.listPages.Load(),
		BytesUp:   b.bytesUp.Load(),
		BytesDown: b.bytesDown.Load(),
		InFlight:  b.all.cur.Load(),
		Peak:      b.all.peak.Load(),
	}
	for op := range s.Ops {
		c := &b.ops[op]
		s.Ops[op] = OpStats{
			Count: c.count.Load(), Errors: c.errs.Load(),
			InFlight: c.flight.cur.Load(), Peak: c.flight.peak.Load(),
		}
	}
	return s
}

// Reset zeroes the counters and restarts peaks from the current level. It
// keeps latency and faults. Call it while no requests are running.
func (b *Instrumented) Reset() {
	for op := range b.ops {
		c := &b.ops[op]
		c.count.Store(0)
		c.errs.Store(0)
		c.flight.peak.Store(c.flight.cur.Load())
	}
	b.listPages.Store(0)
	b.bytesUp.Store(0)
	b.bytesDown.Store(0)
	b.all.peak.Store(b.all.cur.Load())
}

// Diff returns the activity between before and s. Levels and peaks cannot be
// subtracted: they are those of s. Use Reset to measure a peak per phase.
func (s Snapshot) Diff(before Snapshot) Snapshot {
	for op := range s.Ops {
		s.Ops[op].Count -= before.Ops[op].Count
		s.Ops[op].Errors -= before.Ops[op].Errors
	}
	s.ListPages -= before.ListPages
	s.BytesUp -= before.BytesUp
	s.BytesDown -= before.BytesDown
	return s
}

// Requests is the total request count, with LIST charged per page.
func (s Snapshot) Requests() int64 {
	n := s.ListPages
	for op, o := range s.Ops {
		if Op(op) != OpList {
			n += o.Count
		}
	}
	return n
}

func (s Snapshot) String() string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "%d requests:", s.Requests())
	for op, o := range s.Ops {
		if o.Count > 0 {
			fmt.Fprintf(&sb, " %d %s", o.Count, Op(op))
			if Op(op) == OpList {
				fmt.Fprintf(&sb, " (%d pages)", s.ListPages)
			}
		}
	}
	fmt.Fprintf(&sb, "; %d B up, %d B down, peak %d", s.BytesUp, s.BytesDown, s.Peak)
	return sb.String()
}
