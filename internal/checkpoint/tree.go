package checkpoint

import (
	"context"
	"fmt"
	"slices"
	"sort"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

// These are no part of the format. Tests change them.
var (
	// leafTarget is the size a leaf gets when it is written. A smaller one costs
	// less for each change and more in map pages.
	leafTarget = 32 << 10
	// A merge that touches stored leaves of at most this size, or of directFactor times the
	// size of the changes, goes straight into the base run.
	directBytes  int64 = 256 << 10
	directFactor int64 = 8
	// The second run may grow to the larger of this size and one part of the base.
	minChanges int64 = 1 << 20
	// window is how many leaves are in memory at once when a whole run is read.
	window = 256
)

const changesPart = 16

// table is one of the sorted maps, with all that its map pages say.
type table struct {
	id   tableID
	runs [2][]*leaf
	rows uint64 // without what the second run hides
	sum  sum
}

// find returns the index of the only leaf of run that can hold key, or -1.
func find(run []*leaf, key string) int {
	return sort.Search(len(run), func(i int) bool { return run[i].first > key }) - 1
}

// overlap returns the leaves of run that can hold keys from lo to before hi.
func overlap(run []*leaf, lo, hi string) []*leaf {
	i, j := max(find(run, lo), 0), len(run)
	if hi != "" {
		j = sort.Search(len(run), func(i int) bool { return run[i].first >= hi })
	}
	if i >= j {
		return nil
	}
	return run[i:j]
}

// decode returns the rows of a leaf of run r, which has to be what the map says.
func (t *table) decode(r int, l *leaf, data []byte) ([]row, error) {
	rows, err := decodeLeaf(data, t.id, r)
	if err != nil {
		return nil, err
	}
	if len(rows) != l.rows || rows[0].key != l.first {
		return nil, corrupt("leaf of table %d has %d rows from %x, not %d from %x", t.id, len(rows), rows[0].key, l.rows, l.first)
	}
	if i := find(t.runs[r], l.first) + 1; i < len(t.runs[r]) && rows[len(rows)-1].key >= t.runs[r][i].first {
		return nil, corrupt("leaf of table %d reaches into the next one", t.id)
	}
	return rows, nil
}

// load returns the pages of leaves, in their order.
func (c *client) load(ctx context.Context, leaves []*leaf) ([][]byte, error) {
	out := make([][]byte, len(leaves))
	var refs []pack.Ref
	var at []int
	for i, l := range leaves {
		if l.data != nil {
			out[i] = l.data
		} else {
			refs, at = append(refs, l.ref), append(at, i)
		}
	}
	pages, err := c.fetch(ctx, refs)
	if err != nil {
		return nil, err
	}
	for i, p := range pages {
		out[at[i]] = p
	}
	return out, nil
}

// cut returns the rows with keys from lo to before hi. hi "" is the end.
func cut(rows []row, lo, hi string) []row {
	i := sort.Search(len(rows), func(i int) bool { return rows[i].key >= lo })
	j := len(rows)
	if hi != "" {
		j = sort.Search(len(rows), func(i int) bool { return rows[i].key >= hi })
	}
	return rows[i:max(i, j)]
}

// overlay puts changes over rows. Both are sorted. A change without a value
// removes the row; with keep it stays as such.
func overlay(rows, changes []row, keep bool) []row {
	if len(changes) == 0 {
		return rows
	}
	out := make([]row, 0, len(rows)+len(changes))
	for len(rows) > 0 || len(changes) > 0 {
		if len(changes) == 0 || len(rows) > 0 && rows[0].key < changes[0].key {
			out, rows = append(out, rows[0]), rows[1:]
			continue
		}
		if len(rows) > 0 && rows[0].key == changes[0].key {
			rows = rows[1:]
		}
		if keep || len(changes[0].val) > 0 {
			out = append(out, changes[0])
		}
		changes = changes[1:]
	}
	return out
}

// scan returns the rows from lo to before hi.
func (c *client) scan(ctx context.Context, t *table, lo, hi string) ([]row, error) {
	base, changes := overlap(t.runs[runBase], lo, hi), overlap(t.runs[runChanges], lo, hi)
	pages, err := c.load(ctx, append(slices.Clone(base), changes...))
	if err != nil {
		return nil, err
	}
	var runs [2][]row
	for i, p := range pages {
		r, l := runBase, i
		if i >= len(base) {
			r, l = runChanges, i-len(base)
		}
		rows, err := t.decode(r, [][]*leaf{base, changes}[r][l], p)
		if err != nil {
			return nil, err
		}
		runs[r] = append(runs[r], cut(rows, lo, hi)...)
	}
	return overlay(runs[runBase], runs[runChanges], false), nil
}

// each calls fn for all rows from lo to before hi, in order, in several parts.
// The parts that follow are read ahead.
func (c *client) each(ctx context.Context, t *table, lo, hi string, leaves int, fn func([]row) error) error {
	type part struct {
		rows []row
		err  error
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// All ranges are fixed before anything runs.
	base := overlap(t.runs[runBase], lo, hi)
	bounds := []string{lo}
	for i := leaves; i < len(base); i += leaves {
		bounds = append(bounds, base[i].first)
	}
	bounds = append(bounds, hi)
	parts := make(chan chan part, 3)
	go func() {
		defer close(parts)
		for i := range len(bounds) - 1 {
			out := make(chan part, 1)
			select {
			case parts <- out:
			case <-ctx.Done():
				return
			}
			go func() {
				rows, err := c.scan(ctx, t, bounds[i], bounds[i+1])
				out <- part{rows, err}
			}()
		}
	}()
	done := 0
	for out := range parts {
		p := <-out
		if p.err != nil {
			return p.err
		}
		if err := fn(p.rows); err != nil {
			return err
		}
		done++
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if done != len(bounds)-1 { // a part that is left out would look like a smaller folder
		return fmt.Errorf("checkpoint: read %d of %d parts", done, len(bounds)-1)
	}
	return nil
}

// lookup finds rows by their keys. Keys that do not exist are not in the result.
func (c *client) lookup(ctx context.Context, t *table, keys []string) (map[string][]byte, error) {
	type place struct {
		run  int
		leaf *leaf
	}
	want := map[*leaf][]string{}
	var at []place
	var leaves []*leaf
	for r, run := range t.runs {
		for _, k := range keys {
			i := find(run, k)
			if i < 0 {
				continue
			}
			l := run[i]
			if want[l] == nil {
				at, leaves = append(at, place{r, l}), append(leaves, l)
			}
			want[l] = append(want[l], k)
		}
	}
	pages, err := c.load(ctx, leaves)
	if err != nil {
		return nil, err
	}
	found := map[string][]byte{}
	for i, p := range pages { // the second run comes last
		rows, err := t.decode(at[i].run, at[i].leaf, p)
		if err != nil {
			return nil, err
		}
		for _, k := range want[at[i].leaf] {
			if v, ok := search(rows, k); ok {
				found[k] = v
			}
		}
	}
	for k, v := range found {
		if len(v) == 0 {
			delete(found, k)
		}
	}
	return found, nil
}

// first returns the row of the first of the keys, which are sorted, that exists. If
// there is none its key is "". It keeps no more than about window leaves in memory.
func (c *client) first(ctx context.Context, t *table, keys []string) (row, error) {
	for len(keys) > 0 {
		n, leaves := 0, 0
		at := [2]int{-1, -1}
		for ; n < len(keys) && leaves < window; n++ {
			for r, run := range t.runs {
				if i := find(run, keys[n]); i > at[r] {
					at[r] = i
					leaves++
				}
			}
		}
		rows, err := c.lookup(ctx, t, keys[:n])
		if err != nil {
			return row{}, err
		}
		for _, k := range keys[:n] {
			if rows[k] != nil {
				return row{k, rows[k]}, nil
			}
		}
		keys = keys[n:]
	}
	return row{}, nil
}

func search(rows []row, key string) ([]byte, bool) {
	i := sort.Search(len(rows), func(i int) bool { return rows[i].key >= key })
	if i < len(rows) && rows[i].key == key {
		return rows[i].val, true
	}
	return nil, false
}

// split encodes rows in leaves of about the target size.
func (t *table) split(r int, rows []row) []*leaf {
	total := 0
	for _, x := range rows {
		total += rowSize(x)
	}
	size := total / ((total + leafTarget - 1) / leafTarget)
	var out []*leaf
	for len(rows) > 0 {
		n, sum := 0, 0
		for n < len(rows) && (n == 0 || sum+rowSize(rows[n])/2 <= size) {
			sum += rowSize(rows[n])
			n++
		}
		out = append(out, &leaf{first: rows[0].key, rows: n, data: encodeLeaf(t.id, r, rows[:n])})
		rows = rows[n:]
	}
	return out
}

func bytesOf(leaves []*leaf) (n int64) {
	for _, l := range leaves {
		n += l.size()
	}
	return n
}

// touched returns the leaves of run that changes go into.
func touched(run []*leaf, changes []row) []*leaf {
	var out []*leaf
	last := -1
	for _, c := range changes {
		if i := find(run, c.key); i > last {
			out, last = append(out, run[i]), i
		}
	}
	return out
}

// apply brings the changes, which are sorted, into the table. The caller has
// brought rows and sum up to date.
func (c *client) apply(ctx context.Context, t *table, changes []row) error {
	if len(changes) > 0 {
		if err := c.place(ctx, t, changes); err != nil {
			return err
		}
	}
	if t.hides() {
		if err := c.settle(ctx, t); err != nil {
			return err
		}
	}
	// While there is a second run nobody can tell.
	if n := countRows(t.runs[runBase]); len(t.runs[runChanges]) == 0 && n != t.rows {
		return fmt.Errorf("%w: table %d has %d rows, not %d", ErrMismatch, t.id, n, t.rows)
	}
	return nil
}

func countRows(leaves []*leaf) (n uint64) {
	for _, l := range leaves {
		n += uint64(l.rows)
	}
	return n
}

// place chooses the run for the changes.
func (c *client) place(ctx context.Context, t *table, changes []row) error {
	var size int64
	for _, r := range changes {
		size += int64(rowSize(r))
	}
	base, second := bytesOf(t.runs[runBase]), bytesOf(t.runs[runChanges])
	// A leaf that this writer made and has not stored yet costs nothing to change. That
	// goes for the payload of small files, which foldInline moves into packs: without this
	// it would be stored once more, below markers that say it is gone.
	var hit int64
	for _, l := range touched(t.runs[runBase], changes) {
		if l.data == nil {
			hit += l.size()
		}
	}
	var err error
	switch {
	case hit <= max(directBytes, directFactor*size):
		// The base gets the newest rows, so the second run must not hide them.
		if err = c.merge(ctx, t, runBase, changes); err == nil {
			err = c.forget(ctx, t, changes)
		}
		return err
	case second+size <= max(minChanges, base/changesPart):
		return c.merge(ctx, t, runChanges, changes)
	}
	if err := c.merge(ctx, t, runChanges, changes); err != nil {
		return err
	}
	return c.settle(ctx, t)
}

// hides reports whether the second run hides so much of the first that it pays to merge
// them. In table 2 a marker of a few bytes may hide the content of a small file, so the
// size of the second run says nothing there. All rows of the base that are too many are
// hidden, and they are taken to be of average length.
func (t *table) hides() bool {
	n := countRows(t.runs[runBase])
	if t.id != tContents || n <= t.rows {
		return false
	}
	base := bytesOf(t.runs[runBase])
	return float64(base)*float64(n-t.rows)/float64(n) > float64(max(minChanges, base/changesPart))
}

// settle merges the second run into the base.
func (c *client) settle(ctx context.Context, t *table) error {
	for run := t.runs[runChanges]; len(run) > 0; {
		n := min(len(run), window)
		pages, err := c.load(ctx, run[:n])
		if err != nil {
			return err
		}
		var rows []row
		for i, p := range pages {
			x, err := t.decode(runChanges, run[i], p)
			if err != nil {
				return err
			}
			rows = append(rows, x...)
		}
		if err := c.merge(ctx, t, runBase, rows); err != nil {
			return err
		}
		run = run[n:]
	}
	t.runs[runChanges] = nil
	return nil
}

// forget removes the keys of changes from the second run.
func (c *client) forget(ctx context.Context, t *table, changes []row) error {
	run := t.runs[runChanges]
	if len(run) == 0 {
		return nil
	}
	hit := touched(run, changes)
	pages, err := c.load(ctx, hit)
	if err != nil {
		return err
	}
	fresh := map[*leaf][]*leaf{}
	for i, p := range pages {
		rows, err := t.decode(runChanges, hit[i], p)
		if err != nil {
			return err
		}
		keep := slices.DeleteFunc(slices.Clone(rows), func(r row) bool { _, ok := search(changes, r.key); return ok })
		switch {
		case len(keep) == len(rows):
		case len(keep) == 0:
			fresh[hit[i]] = nil
		default:
			fresh[hit[i]] = t.split(runChanges, keep)
		}
	}
	t.replace(runChanges, fresh)
	return nil
}

// replace puts other leaves in the place of some.
func (t *table) replace(r int, fresh map[*leaf][]*leaf) {
	if len(fresh) == 0 {
		return
	}
	var out []*leaf
	for _, l := range t.runs[r] {
		if by, ok := fresh[l]; ok {
			out = append(out, by...)
		} else {
			out = append(out, l)
		}
	}
	t.runs[r] = out
}

// merge puts changes into one run. In the second one, removed rows stay as such.
// Leaves that get small are joined with a neighbour.
func (c *client) merge(ctx context.Context, t *table, r int, changes []row) error {
	run := t.runs[r]
	if len(run) == 0 {
		if rows := overlay(nil, changes, r == runChanges); len(rows) > 0 {
			t.runs[r] = t.split(r, rows)
		}
		return nil
	}
	var out []*leaf
	done := 0 // leaves of run that are in out, or gone
	for len(changes) > 0 {
		// A group is a range of leaves next to each other that all change.
		from := max(find(run, changes[0].key), 0)
		to, n := from, 0
		for n < len(changes) && to-from < window {
			i := max(find(run, changes[n].key), 0)
			if i > to {
				break
			}
			to = max(to, i+1)
			for n < len(changes) && (to == len(run) || changes[n].key < run[to].first) {
				n++
			}
		}
		group := run[from:to]
		pages, err := c.load(ctx, group)
		if err != nil {
			return err
		}
		var rows []row
		for i, p := range pages {
			x, err := t.decode(r, group[i], p)
			if err != nil {
				return err
			}
			rows = append(rows, x...)
		}
		rows = overlay(rows, changes[:n], r == runChanges)
		out = append(out, run[done:from]...)
		if len(rows) > 0 {
			out = append(out, t.split(r, rows)...)
		}
		done, changes = to, changes[n:]
	}
	t.runs[r] = append(out, run[done:]...)
	return c.join(ctx, t, r)
}

// join puts leaves that were written now and are small together with the next one,
// or the last one with the one before.
func (c *client) join(ctx context.Context, t *table, r int) error {
	run := t.runs[r]
	small := func(l *leaf) bool { return l.data != nil && len(l.data) < leafTarget/4 }
	in := func(i int) bool { // leaf i goes together with leaf i+1
		return i >= 0 && i+1 < len(run) && (small(run[i]) || i+2 == len(run) && small(run[i+1]))
	}
	var need []*leaf
	for i, l := range run {
		if in(i) || in(i-1) {
			need = append(need, l)
		}
	}
	if len(need) == 0 {
		return nil
	}
	pages, err := c.load(ctx, need)
	if err != nil {
		return err
	}
	data := map[*leaf][]byte{}
	for i, l := range need {
		data[l] = pages[i]
	}
	var out []*leaf
	for i := 0; i < len(run); i++ {
		if !in(i) {
			out = append(out, run[i])
			continue
		}
		var rows []row
		for ; ; i++ {
			x, err := t.decode(r, run[i], data[run[i]])
			if err != nil {
				return err
			}
			rows = append(rows, x...)
			if !in(i) {
				break
			}
		}
		out = append(out, t.split(r, rows)...)
	}
	t.runs[r] = out
	return nil
}
