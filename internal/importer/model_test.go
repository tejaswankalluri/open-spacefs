package importer

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// Random histories: old clients change the drive, imports crash at random
// places with writes that arrive much later, two run at once, and in the end one
// is left alone. The new drive is then what the old client shows.
func TestRandomHistories(t *testing.T) {
	t.Parallel()
	rounds := some(150, 8)
	names := []string{"a", "b", "c", "A"}
	for seed := range uint64(rounds) {
		rng := newRand(1000 + seed)
		mem := store.NewMemory()
		var under []*write           // writes of dead machines that may still arrive
		paths := map[string]string{} // by ID
		next := 0
		ids := func() []string {
			var out []string
			for id := range paths {
				out = append(out, id)
			}
			slices.Sort(out)
			return out
		}
		// free returns a path that is neither a file nor a folder, nor in a file.
		free := func() string {
			for {
				p := names[rng.IntN(4)]
				for range rng.IntN(3) {
					p += "/" + names[rng.IntN(4)]
				}
				ok := true
				for _, q := range paths {
					ok = ok && p != q && !within(p, q) && !within(q, p)
				}
				if ok {
					return p
				}
				if rng.IntN(20) == 0 {
					return fmt.Sprintf("n%d", rng.Uint64())
				}
			}
		}
		change := func() {
			all := ids()
			k := rng.IntN(4)
			if len(all) < 2 {
				k = 0
			}
			data := []byte{byte(rng.IntN(5))}
			switch k {
			case 0:
				next++
				id := fmt.Sprintf("id%d", next)
				paths[id] = free()
				putFile(t, mem, id, paths[id], data, rng.Int64N(1000))
			case 1:
				id := all[rng.IntN(len(all))]
				putFile(t, mem, id, paths[id], data, rng.Int64N(1000))
			case 2:
				id := all[rng.IntN(len(all))]
				check(t, mem.Delete(context.Background(), proto.ManifestKey(space, id)))
				delete(paths, id)
			case 3:
				id := all[rng.IntN(len(all))]
				delete(paths, id)
				paths[id] = free()
				edit(t, mem, id, func(m map[string]any) { m["path"] = paths[id] })
			}
		}
		for range 1 + rng.IntN(12) {
			change()
		}
		finished := false
		attempt := func(depth int) {
			var run func(depth int) error
			run = func(depth int) error {
				d := &dying{Backend: mem, nth: 1 + rng.IntN(9), fate: fate(rng.IntN(3))}
				o := serial(t, d)
				o.txnOps = 2 + rng.IntN(6)
				e := events{fn: func(int, string) {
					switch rng.IntN(12) {
					case 0:
						if !finished {
							change()
						}
					case 1:
						if len(under) > 0 {
							_, _ = under[0].to(mem)
							under = under[1:]
						}
					case 2:
						if depth > 0 {
							if run(depth-1) == nil {
								finished = true
							}
						}
					}
				}}
				e.hook(&o)
				_, err := Import(context.Background(), o)
				if d.late != nil {
					under = append(under, d.late)
				}
				return err
			}
			err := run(depth)
			switch {
			case err == nil:
				finished = true
			case errors.Is(err, errDead), errors.Is(err, ErrSuperseded), errors.Is(err, ErrFinished), errors.Is(err, ErrChanging):
			default:
				t.Fatalf("seed %d: %v", seed, err)
			}
		}
		for range rng.IntN(5) {
			attempt(1)
		}
		if ready(t, mem) != nil { // else the last changes of the old client may be missing
			_, err := Import(context.Background(), serial(t, mem))
			check(t, err)
			files, folders := oldDriveOf(t, mem)
			replicaOf(t, mem).want(files, folders)
		}
		done := replicaOf(t, mem).Digest()
		for _, w := range under {
			_, _ = w.to(mem)
		}
		if r := replicaOf(t, mem); r.Digest() != done || r.status() != Finished {
			t.Errorf("seed %d: a late write changed the finished drive", seed)
		}
		if t.Failed() {
			t.Fatalf("seed %d", seed)
		}
	}
}

// within reports whether path p is below q.
func within(p, q string) bool { return len(p) > len(q) && p[:len(q)] == q && p[len(q)] == '/' }
