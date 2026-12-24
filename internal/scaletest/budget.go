package scaletest

import (
	"fmt"
	"maps"
	"slices"
)

// Budget is a set of inclusive upper limits on a Snapshot. Zero fields and
// absent Ops entries are not checked; an Ops entry of 0 forbids that request.
// LIST is charged per page of 1000 keys everywhere, not per call.
type Budget struct {
	Requests  int64
	Ops       map[Op]int64
	BytesUp   int64
	BytesDown int64

	// AllowIdle accepts a snapshot without any requests: "at most N, possibly
	// zero". By default that is an error, because a workload that never reached
	// the backend stays within every limit.
	AllowIdle bool
}

// Check returns one message per problem: an exceeded limit, and anything that
// makes the comparison meaningless, namely a budget without limits, an unknown
// Op, requests still in flight, or no requests at all unless AllowIdle is set.
func (bu Budget) Check(s Snapshot) []string {
	out := sanity(s, bu.Ops)
	limit := func(name string, got, most int64) {
		if got > most {
			out = append(out, fmt.Sprintf("%s = %d, budget %d", name, got, most))
		}
	}
	if bu.Requests == 0 && len(bu.Ops) == 0 && bu.BytesUp == 0 && bu.BytesDown == 0 {
		out = append(out, "budget sets no limits")
	}
	if s.Requests() == 0 && !bu.AllowIdle {
		out = append(out, "no requests were made: the workload did not reach this backend")
	}
	if bu.Requests != 0 {
		limit("requests", s.Requests(), bu.Requests)
	}
	for op := range numOps {
		if most, ok := bu.Ops[op]; ok {
			limit(op.String(), s.Of(op), most)
		}
	}
	if bu.BytesUp != 0 {
		limit("bytes up", s.BytesUp, bu.BytesUp)
	}
	if bu.BytesDown != 0 {
		limit("bytes down", s.BytesDown, bu.BytesDown)
	}
	return out
}

// sanity reports what makes any comparison of s with ops unsound.
func sanity(s Snapshot, ops map[Op]int64) []string {
	var out []string
	for _, op := range slices.Sorted(maps.Keys(ops)) {
		if !op.valid() {
			out = append(out, fmt.Sprintf("unknown operation %s", op))
		}
	}
	if s.InFlight != 0 {
		out = append(out, fmt.Sprintf("%d requests still in flight (unclosed body?)", s.InFlight))
	}
	return out
}

// TB is the part of testing.TB the assertions use.
type TB interface {
	Helper()
	Errorf(format string, args ...any)
}

// AssertBudget fails the test for every problem Budget.Check finds.
func AssertBudget(t TB, what string, s Snapshot, bu Budget) {
	t.Helper()
	for _, msg := range bu.Check(s) {
		t.Errorf("%s: %s (%s)", what, msg, s)
	}
}

// AssertOps fails the test unless the request counts equal want exactly, with
// LIST counted in pages. Kinds missing from want must not have been requested.
func AssertOps(t TB, what string, s Snapshot, want map[Op]int64) {
	t.Helper()
	for _, msg := range sanity(s, want) {
		t.Errorf("%s: %s (%s)", what, msg, s)
	}
	for op := range numOps {
		if got := s.Of(op); got != want[op] {
			t.Errorf("%s: %s = %d, want %d (%s)", what, op, got, want[op], s)
		}
	}
}
