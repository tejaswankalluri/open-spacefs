package checkpoint

import (
	"encoding/binary"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// tableKey is a key as the table of contents has them.
func tableKey(parent, ino uint64, part uint16) string {
	b := binary.BigEndian.AppendUint64(nil, parent)
	b = binary.BigEndian.AppendUint64(b, ino)
	return string(binary.BigEndian.AppendUint16(b, part))
}

// storeLeaves does with the leaves of one table what writer.store does.
func storeLeaves(t *testing.T, c *client, tb *table) {
	b := must[*pack.Builder](t)(pack.NewBuilder(pack.KindMeta))
	send := func() {
		if b.Count() > 0 {
			body := must[[]byte](t)(b.Seal())
			check(t, c.put(ctx, b.ID(), body))
			b = must[*pack.Builder](t)(pack.NewBuilder(pack.KindMeta))
		}
	}
	for _, run := range tb.runs {
		for _, l := range run {
			if l.data != nil {
				if !b.Fits(len(l.data)) {
					send()
				}
				l.ref = must[pack.Ref](t)(b.Add(l.data))
				l.data = nil
			}
		}
	}
	send()
}

// A tableSnap is a table that a reader still holds, and what it was then.
type tableSnap struct {
	t     *table
	desc  []string
	model map[string][]byte
}

// cloneTable is a table of its own with the same leaves, as newFold makes one.
func cloneTable(tb *table) *table {
	n := *tb
	for r := range n.runs {
		n.runs[r] = slices.Clone(n.runs[r])
	}
	return &n
}

func describeTable(tb *table) (out []string) {
	for r, run := range tb.runs {
		for _, l := range run {
			out = append(out, fmt.Sprintf("%d %p %x %d %+v %t", r, l, l.first, l.rows, l.ref, l.data == nil))
		}
	}
	return out
}

func sameTable(t *testing.T, c *client, tb *table, model map[string][]byte, what string) {
	t.Helper()
	rows, err := c.scan(ctx, tb, "", "")
	check(t, err)
	var s sum
	if len(rows) != len(model) || uint64(len(rows)) != tb.rows {
		t.Fatalf("%s: %d rows, the table says %d, model %d", what, len(rows), tb.rows, len(model))
	}
	for i, r := range rows {
		if i > 0 && rows[i-1].key >= r.key || string(model[r.key]) != string(r.val) {
			t.Fatalf("%s: row %x is wrong", what, r.key)
		}
		s.add(hashRow(tb.id, r))
	}
	if s != tb.sum {
		t.Fatalf("%s: sum", what)
	}
}

// TestRandomTables makes random changes to one table, with apply and store in any order, and compares
// it with a map after each. Tables that somebody still holds must not change: neither their leaves
// nor their rows. And a table never goes on hiding much that is gone.
func TestRandomTables(t *testing.T) {
	tiny(t)
	settled, direct, second := 0, 0, 0
	for seed := range uint64(*worlds * size(60, 10)) {
		r := rand.New(rand.NewPCG(seed, 7))
		id := []tableID{tContents, tContents, tContents, tEntries}[r.IntN(4)]
		c := newClient(store.NewMemory(), testSpace, int64(1+r.IntN(2)*100000))
		tb, model := &table{id: id}, map[string][]byte{}
		var old []tableSnap
		big := []int{30, 300, 3000}[r.IntN(3)]
		for range 40 {
			ch := changeSet{}
			keys := slices.Sorted(maps.Keys(model))
			n := []int{0, 1, 5, 40, 200}[r.IntN(5)]
			del := r.IntN(4)
			for range n {
				if len(keys) > 0 && r.IntN(4) < del {
					ch[keys[r.IntN(len(keys))]] = nil
				} else {
					v := make([]byte, 1+r.IntN(1+[]int{20, big}[r.IntN(2)]))
					for i := range v {
						v[i] = byte(r.Uint32())
					}
					k := tableKey(uint64(r.IntN(8)), r.Uint64N(500), uint16(r.IntN(2)))
					if len(keys) > 0 && r.IntN(3) == 0 {
						k = keys[r.IntN(len(keys))]
					}
					ch[k] = v
				}
			}
			for k, v := range ch {
				if o, ok := model[k]; ok {
					tb.rows--
					tb.sum.sub(hashRow(id, row{k, o}))
				}
				delete(model, k)
				if v != nil {
					model[k] = v
					tb.rows++
					tb.sum.add(hashRow(id, row{k, v}))
				}
			}
			had := len(tb.runs[runChanges])
			check(t, c.apply(ctx, tb, ch.sorted()))
			if now := len(tb.runs[runChanges]); had > 0 && now == 0 {
				settled++
			} else if now > 0 {
				second++
			} else {
				direct++
			}
			if tb.hides() {
				t.Fatalf("seed %d: still hides", seed)
			}
			sameTable(t, c, tb, model, fmt.Sprintf("seed %d", seed))
			for i := 1; i < len(tb.runs[runBase]); i++ {
				if tb.runs[runBase][i-1].first >= tb.runs[runBase][i].first {
					t.Fatal("order")
				}
			}
			if r.IntN(3) == 0 {
				storeLeaves(t, c, tb)
				s := tableSnap{cloneTable(tb), describeTable(tb), maps.Clone(model)}
				old = append(old, s)
				tb = cloneTable(tb)
			}
		}
		for i, s := range old {
			if !slices.Equal(describeTable(s.t), s.desc) {
				t.Fatalf("seed %d: snapshot %d has changed", seed, i)
			}
			sameTable(t, c, s.t, s.model, fmt.Sprintf("seed %d, snapshot %d", seed, i))
		}
	}
	t.Logf("second run emptied %d times, in use %d, only the base %d", settled, second, direct)
}
