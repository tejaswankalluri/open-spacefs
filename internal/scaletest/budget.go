package scaletest

import "fmt"

// Budget is a set of inclusive upper limits on a Snapshot. Zero fields and
// absent Ops entries are not checked; an Ops entry of 0 forbids that request.
type Budget struct {
	Requests  int64 // Snapshot.Requests: LIST is charged per page
	Ops       map[Op]int64
	BytesUp   int64
	BytesDown int64
}

// Check returns one message per exceeded limit. A budget without any limit is
// itself reported, because it would pass everything.
func (bu Budget) Check(s Snapshot) []string {
	var out []string
	checked := false
	limit := func(name string, got, most int64) {
		checked = true
		if got > most {
			out = append(out, fmt.Sprintf("%s = %d, budget %d", name, got, most))
		}
	}
	if bu.Requests != 0 {
		limit("requests", s.Requests(), bu.Requests)
	}
	for op := range numOps {
		if most, ok := bu.Ops[op]; ok {
			limit(op.String(), s.Ops[op].Count, most)
		}
	}
	if bu.BytesUp != 0 {
		limit("bytes up", s.BytesUp, bu.BytesUp)
	}
	if bu.BytesDown != 0 {
		limit("bytes down", s.BytesDown, bu.BytesDown)
	}
	if !checked {
		out = append(out, "budget sets no limits")
	}
	return out
}

// TB is the part of testing.TB the assertions use.
type TB interface {
	Helper()
	Errorf(format string, args ...any)
}

// AssertBudget fails the test for every limit of bu that s exceeds.
func AssertBudget(t TB, what string, s Snapshot, bu Budget) {
	t.Helper()
	for _, msg := range bu.Check(s) {
		t.Errorf("%s over budget: %s (%s)", what, msg, s)
	}
}

// AssertOps fails the test unless the call counts equal want exactly. Kinds
// missing from want must not have been called.
func AssertOps(t TB, what string, s Snapshot, want map[Op]int64) {
	t.Helper()
	for op := range numOps {
		if got := s.Ops[op].Count; got != want[op] {
			t.Errorf("%s: %s = %d, want %d (%s)", what, op, got, want[op], s)
		}
	}
}
