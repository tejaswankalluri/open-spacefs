package metalog_test

import (
	"errors"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
)

// TestStatesAgree applies the same segments to the reference state and to the
// database. States that disagree make machines diverge.
func TestStatesAgree(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	for seed := range uint64(max(1, *metalog.StateRounds/10)) {
		seed += 1 << 32 // others than TestLayers has
		d, err := nsdb.Open(filepath.Join(dir, strconv.FormatUint(seed, 10)))
		if err != nil {
			t.Fatal(err)
		}
		mem, logID := metalog.NewMemState(), metalog.NewID()
		b := metalog.NewBlender(t, seed, logID)
		if err := errors.Join(d.Init(ctx, logID), mem.Init(ctx, logID)); err != nil {
			t.Fatal(err)
		}
		describe := func(st metalog.State) (s string) {
			if err := st.View(ctx, func(v metalog.View) error { s = metalog.Describe(t, v); return nil }); err != nil {
				t.Fatal(err)
			}
			return s
		}
		for i := range 8 {
			last := i == 7
			s, _ := b.Next(last)
			memErr, dbErr := mem.Apply(ctx, s), d.Apply(ctx, s)
			if (memErr != nil) != last || (dbErr != nil) != last {
				t.Fatalf("seed %d, segment %d, bad %v: MemState says %v, nsdb says %v", seed, s.Seq, last, memErr, dbErr)
			}
			if last {
				break // the database is given up now
			}
			if m, db := describe(mem), describe(d); m != db || t.Failed() {
				t.Fatalf("seed %d, segment %d: MemState has\n%s\nnsdb has\n%s", seed, s.Seq, m, db)
			}
			if err := d.Check(ctx); err != nil {
				t.Fatalf("seed %d, segment %d: %v", seed, s.Seq, err)
			}
		}
		d.Close()
	}
}
