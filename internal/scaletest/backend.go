// Package scaletest is the measuring stick for storage work (ADR-020): a
// store.Backend wrapper that counts requests and bytes, adds latency and
// injects faults, plus request budgets and deterministic data generators.
// It is imported by tests only.
package scaletest

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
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

func (o Op) valid() bool { return o >= 0 && o < numOps }

// listPageKeys is the S3 limit on keys per LIST response.
const listPageKeys = 1000

// Instrumented wraps a store.Backend. It is safe for concurrent use.
//
// What is counted: one call to a Backend method is one request, whether it
// succeeds, fails, or is failed by an injected fault. Conditional PUTs are
// PUTs, GetWithInfo is a GET, ListAfter is a LIST. Retries and extra requests
// an adapter makes internally are invisible here.
//
// The inner backend is a named field, not embedded, so that a new method on
// store.Backend breaks the build here instead of bypassing the counters.
type Instrumented struct {
	inner store.Backend

	ops       [numOps]opCounters
	listPages atomic.Int64
	bytesUp   atomic.Int64
	bytesDown atomic.Int64
	all       gauge

	condStored, condRefused, condOther atomic.Int64

	gate atomic.Pointer[Gate]

	mu     sync.Mutex // guards faults and their match counters
	faults []*Fault
}

var _ store.Backend = (*Instrumented)(nil)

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
func Wrap(inner store.Backend) *Instrumented { return &Instrumented{inner: inner} }

// SetLatency delays every later request of kind op by d before it reaches the
// backend. The delay ends early if the context is cancelled.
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
	cond  bool   // conditional PUT
	head  []byte // first bytes of a PUT body, for the gate
	gate  *Gate  // gate the call passed, if any
	fault *Fault // After or body fault still to strike
}

// begin opens a request: count it, pass the gate, wait out the latency, apply
// a Before fault. On a nil error the caller runs the operation and must then
// call end (Get closes the call with its body). On an error the request is
// already closed and never reached the backend. Only requests that get as far
// as the backend are shown to faults, so a cancelled one cannot use up an Nth.
func (b *Instrumented) begin(ctx context.Context, c call) (*call, error) {
	c.b = b
	oc := &b.ops[c.op]
	oc.count.Add(1)
	oc.flight.inc()
	b.all.inc()
	if err := ctx.Err(); err != nil {
		return nil, c.close(err)
	}
	if g := b.gate.Load(); g != nil && g.matches(&c) {
		c.gate = g
		g.enter(ctx)
	}
	if d := time.Duration(oc.latency.Load()); d > 0 {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
		}
	}
	if err := ctx.Err(); err != nil {
		if c.cond { // cancelled on the wire, as far as the caller can tell
			err = fmt.Errorf("%w: put %s: %w", store.ErrAmbiguousWrite, c.key, err)
		}
		return nil, c.close(err)
	}
	c.fault = b.matchFault(c.op, c.key)
	if c.fault != nil && c.fault.When == Before {
		return nil, c.close(c.fault.fire(&c))
	}
	return &c, nil
}

// end closes the request with the operation's result. An After fault replaces
// that result, whatever it was: the caller cannot learn what really happened.
// A conditional PUT that was never sent keeps its own error.
func (c *call) end(err error) error {
	if c.fault != nil && c.fault.When == After && (!c.cond || wasSent(err)) {
		err = c.fault.fire(c)
	}
	return c.close(err)
}

func (c *call) close(err error) error {
	if err != nil {
		c.failed()
	}
	if c.cond {
		switch {
		case err == nil:
			c.b.condStored.Add(1)
		case store.IsPreconditionFailed(err):
			c.b.condRefused.Add(1)
		default:
			c.b.condOther.Add(1)
		}
	}
	if c.gate != nil {
		c.gate.leave()
	}
	c.b.ops[c.op].flight.dec()
	c.b.all.dec()
	return err
}

func (c *call) failed() { c.b.ops[c.op].errs.Add(1) }

func (b *Instrumented) Probe(ctx context.Context) error {
	c, err := b.begin(ctx, call{op: OpProbe})
	if err != nil {
		return err
	}
	return c.end(b.inner.Probe(ctx))
}

// Put counts the bytes the backend reads from r. The backend sees r only as a
// plain io.Reader, so an adapter that seeks to retry an upload cannot do so.
func (b *Instrumented) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	r, head := b.peek(r)
	c, err := b.begin(ctx, call{op: OpPut, key: key, head: head})
	if err != nil {
		return err
	}
	return c.end(b.inner.Put(ctx, key, &countingReader{r: r, n: &b.bytesUp}, size))
}

// headSize is how much of a PUT body Gate.Match sees.
const headSize = 16

// peek returns the start of a body and an equivalent reader. It leaves r alone
// unless a gate wants to look.
func (b *Instrumented) peek(r io.Reader) (io.Reader, []byte) {
	if b.gate.Load() == nil {
		return r, nil
	}
	br := bufio.NewReaderSize(r, headSize)
	head, err := br.Peek(headSize)
	head = bytes.Clone(head)
	if err != nil { // which br has forgotten now; head is all there was before it
		return io.MultiReader(bytes.NewReader(head), failingReader{err}), head
	}
	return br, head
}

type failingReader struct{ err error }

func (r failingReader) Read([]byte) (int, error) { return 0, r.err }

// IsMetaPack is a Fault.Match for metadata packs. Their keys look like those of
// data packs, so it looks at the header of the stored object, which is no request.
func (b *Instrumented) IsMetaPack(key string) bool {
	if !strings.Contains(key, "/packs/") {
		return false
	}
	rc, err := b.inner.Get(context.Background(), key, 0, headSize)
	if err != nil {
		return false
	}
	defer rc.Close()
	head := make([]byte, headSize)
	_, err = io.ReadFull(rc, head)
	return err == nil && isPack(head, pack.KindMeta)
}

// PutIfAbsent counts as a PUT and in Snapshot.Conditional.
func (b *Instrumented) PutIfAbsent(ctx context.Context, key string, body []byte) (string, error) {
	return b.putIf(ctx, key, body, func() (string, error) { return b.inner.PutIfAbsent(ctx, key, body) })
}

// PutIfMatch counts as a PUT and in Snapshot.Conditional.
func (b *Instrumented) PutIfMatch(ctx context.Context, key string, body []byte, etag string) (string, error) {
	return b.putIf(ctx, key, body, func() (string, error) { return b.inner.PutIfMatch(ctx, key, body, etag) })
}

// putIf counts the whole body as sent even if the condition fails, as it is on
// the wire.
func (b *Instrumented) putIf(ctx context.Context, key string, body []byte, do func() (string, error)) (string, error) {
	c, err := b.begin(ctx, call{op: OpPut, key: key, cond: true, head: body[:min(len(body), headSize)]})
	if err != nil {
		return "", err
	}
	b.bytesUp.Add(int64(len(body)))
	etag, err := do()
	if err = c.end(err); err != nil {
		return "", err
	}
	return etag, nil
}

// Get counts body bytes as the caller reads them. The request stays in flight
// until the body is closed, so an unclosed body shows up in InFlight.
func (b *Instrumented) Get(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	rc, _, err := b.get(ctx, key, func() (io.ReadCloser, store.ObjectInfo, error) {
		rc, err := b.inner.Get(ctx, key, off, length)
		return rc, store.ObjectInfo{}, err
	})
	return rc, err
}

// GetWithInfo counts like Get.
func (b *Instrumented) GetWithInfo(ctx context.Context, key string, off, length int64) (io.ReadCloser, store.ObjectInfo, error) {
	return b.get(ctx, key, func() (io.ReadCloser, store.ObjectInfo, error) {
		return b.inner.GetWithInfo(ctx, key, off, length)
	})
}

func (b *Instrumented) get(ctx context.Context, key string,
	do func() (io.ReadCloser, store.ObjectInfo, error),
) (io.ReadCloser, store.ObjectInfo, error) {
	c, err := b.begin(ctx, call{op: OpGet, key: key})
	if err != nil {
		return nil, store.ObjectInfo{}, err
	}
	rc, info, err := do()
	if err != nil || (c.fault != nil && c.fault.When == After) {
		if err == nil {
			rc.Close()
		}
		return nil, store.ObjectInfo{}, c.end(err)
	}
	return &body{rc: rc, c: c}, info, nil
}

func (b *Instrumented) Stat(ctx context.Context, key string) (store.ObjectInfo, error) {
	c, err := b.begin(ctx, call{op: OpStat, key: key})
	if err != nil {
		return store.ObjectInfo{}, err
	}
	info, err := b.inner.Stat(ctx, key)
	if err = c.end(err); err != nil {
		return store.ObjectInfo{}, err
	}
	return info, nil
}

func (b *Instrumented) Delete(ctx context.Context, key string) error {
	c, err := b.begin(ctx, call{op: OpDelete, key: key})
	if err != nil {
		return err
	}
	return c.end(b.inner.Delete(ctx, key))
}

// List is charged one request per 1000 keys returned, as on S3. Latency and
// faults apply once per call.
func (b *Instrumented) List(ctx context.Context, prefix string) ([]store.ObjectInfo, error) {
	return b.list(ctx, prefix, func() ([]store.ObjectInfo, error) { return b.inner.List(ctx, prefix) })
}

// ListAfter counts like List.
func (b *Instrumented) ListAfter(ctx context.Context, prefix, after string, limit int) ([]store.ObjectInfo, error) {
	return b.list(ctx, prefix, func() ([]store.ObjectInfo, error) {
		return b.inner.ListAfter(ctx, prefix, after, limit)
	})
}

func (b *Instrumented) list(ctx context.Context, prefix string, do func() ([]store.ObjectInfo, error)) ([]store.ObjectInfo, error) {
	c, err := b.begin(ctx, call{op: OpList, key: prefix})
	if err != nil {
		b.listPages.Add(1)
		return nil, err
	}
	objs, err := do()
	b.listPages.Add(ListPages(len(objs)))
	if err = c.end(err); err != nil {
		return nil, err
	}
	return objs, nil
}

// ListPages is the number of requests it takes S3 to list keys keys.
func ListPages(keys int) int64 {
	return int64(max(1, (keys+listPageKeys-1)/listPageKeys))
}

// Close closes the inner backend. It is not a request.
func (b *Instrumented) Close() error { return b.inner.Close() }

type countingReader struct {
	r io.Reader
	n *atomic.Int64
}

func (r *countingReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	r.n.Add(int64(n))
	return n, err
}

// body is a GET response. Like any reader it serves one goroutine at a time.
type body struct {
	rc     io.ReadCloser
	c      *call
	read   int64
	failed bool  // a read error was counted
	struck error // what every read returns once the fault has struck
	once   sync.Once
}

func (r *body) Read(p []byte) (int, error) {
	n, err := r.readInner(p)
	r.read += int64(n)
	r.c.b.bytesDown.Add(int64(n))
	if err != nil && err != io.EOF && !r.failed {
		r.failed = true // one request, one error, however often it is read
		r.c.failed()
	}
	return n, err
}

func (r *body) readInner(p []byte) (int, error) {
	f := r.c.fault
	if f == nil || len(p) == 0 {
		return r.rc.Read(p)
	}
	if r.struck != nil {
		return 0, r.struck
	}
	left := f.AfterBytes - r.read
	if left > 0 {
		return r.rc.Read(p[:min(int64(len(p)), left)])
	}
	if f.When == BodyError {
		r.struck = f.fire(r.c)
		return 0, r.struck
	}
	// BodyTruncate strikes only if there is something left to withhold.
	if n, err := r.rc.Read(p[:1]); n == 0 {
		return 0, err
	}
	_ = f.fire(r.c)
	r.struck = io.EOF
	return 0, r.struck
}

func (r *body) Close() error {
	err := r.rc.Close()
	r.once.Do(func() { _ = r.c.close(nil) })
	return err
}

// OpStats is the activity of one kind of request.
type OpStats struct {
	Count    int64 // calls, including failed ones
	Errors   int64 // calls that failed, a missing key and a broken body included
	InFlight int64 // calls open at the time of the snapshot
	Peak     int64 // most calls open at once since the last Reset
}

// ConditionalStats splits conditional PUTs by what the caller was told.
type ConditionalStats struct {
	Stored  int64 // success
	Refused int64 // store.ErrPreconditionFailed
	Other   int64 // any other error, ambiguous writes included
}

// Snapshot is a copy of the counters. Counters are read one by one: take it
// while no requests are running if the numbers must agree with each other.
type Snapshot struct {
	Ops       [numOps]OpStats // indexed by Op
	ListPages int64           // requests the LIST calls cost on S3
	// Conditional breaks down the conditional PUTs, which Ops[OpPut] includes.
	Conditional ConditionalStats
	BytesUp     int64
	BytesDown   int64
	InFlight    int64 // all kinds together
	Peak        int64 // all kinds together, since the last Reset
}

func (b *Instrumented) Snapshot() Snapshot {
	s := Snapshot{
		ListPages: b.listPages.Load(),
		BytesUp:   b.bytesUp.Load(),
		BytesDown: b.bytesDown.Load(),
		InFlight:  b.all.cur.Load(),
		Peak:      b.all.peak.Load(),
		Conditional: ConditionalStats{
			Stored: b.condStored.Load(), Refused: b.condRefused.Load(), Other: b.condOther.Load(),
		},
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
// keeps latency, faults and the gate. Call it while no requests are running.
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
	b.condStored.Store(0)
	b.condRefused.Store(0)
	b.condOther.Store(0)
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
	s.Conditional.Stored -= before.Conditional.Stored
	s.Conditional.Refused -= before.Conditional.Refused
	s.Conditional.Other -= before.Conditional.Other
	return s
}

// Of is the number of requests of one kind, with LIST charged per page.
func (s Snapshot) Of(op Op) int64 {
	if op == OpList {
		return s.ListPages
	}
	return s.Ops[op].Count
}

// Requests is the total request count, with LIST charged per page.
func (s Snapshot) Requests() int64 {
	var n int64
	for op := range numOps {
		n += s.Of(op)
	}
	return n
}

func (s Snapshot) String() string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "%d requests:", s.Requests())
	for op := range numOps {
		if n := s.Of(op); n > 0 {
			fmt.Fprintf(&sb, " %d %s", n, op)
		}
	}
	fmt.Fprintf(&sb, "; %d B up, %d B down, peak %d", s.BytesUp, s.BytesDown, s.Peak)
	return sb.String()
}
