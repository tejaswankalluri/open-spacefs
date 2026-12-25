package ingest

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

// TestSaveRandom: a random history of a few files, a crash anywhere, and one record
// that cannot be read. What Save calls complete must be what a restart without the damage shows.
func TestSaveRandom(t *testing.T) {
	full, part, next := 0, 0, 0
	for seed := range 400 / scale() {
		bubble(t, nil, func(t *testing.T, b *netStore, m *machine) {
			r := rand.New(rand.NewPCG(uint64(seed), 99))
			names := []string{"a", "b"}
			for _, name := range names {
				if r.IntN(3) > 0 {
					m.save(root, name, noise(r.Uint64(), 1+r.IntN(9000)))
				}
			}
			m.flush()
			b.down.Store(r.IntN(2) == 0)
			if r.IntN(2) == 0 {
				m.gate.mu.Lock()
				m.gate.n, m.gate.killAt = 0, 1+r.IntN(60)
				m.gate.mu.Unlock()
			}
			func() {
				defer func() { _ = recover() }() // killed on the way
				for range 3 + r.IntN(12) {
					name := names[r.IntN(2)]
					s, err := m.in.Lookup(bg, root, name)
					if err != nil {
						f, err := m.in.Create(bg, root, name, 0o644, 1)
						if err != nil {
							return
						}
						_, _ = f.WriteAt(bg, noise(r.Uint64(), 1+r.IntN(5000)), 0, 5)
						_ = f.Close()
						continue
					}
					f, err := m.in.Open(bg, s.Ino)
					if err != nil {
						return
					}
					for range 1 + r.IntN(3) {
						switch r.IntN(5) {
						case 0, 1:
							_, _ = f.WriteAt(bg, noise(r.Uint64(), 1+r.IntN(2000)), r.Int64N(9000), 5)
						case 2:
							_ = f.Truncate(bg, r.Int64N(9000), 5)
						case 3:
							mode := uint32(0o600 + r.IntN(8))
							_ = m.in.SetAttr(bg, s.Ino, &mode, nil)
						case 4:
							if r.IntN(3) == 0 {
								_ = f.Truncate(bg, 0, 5)
								_, _ = f.WriteAt(bg, noise(r.Uint64(), 1+r.IntN(5000)), 0, 5)
							}
						}
					}
					_ = f.Close()
					switch r.IntN(6) {
					case 0:
						b.down.Store(r.IntN(2) == 0)
					case 1, 2:
						time.Sleep(time.Duration(r.IntN(40000)) * time.Millisecond)
					}
				}
			}()
			if r.IntN(3) == 0 {
				b.down.Store(false)
				time.Sleep(time.Duration(r.IntN(3000)) * time.Millisecond)
			}
			m.crash()
			b.down.Store(true)
			recs, last := map[uint64]*memRec{}, m.mem.last
			for seq, x := range m.mem.recs {
				c := *x
				c.data = slices.Clone(x.data)
				recs[seq] = &c
			}
			live := m.mem.Live()
			check(t, m.start(&gate{}))
			want := map[string][]byte{}
			for _, name := range names {
				if s, err := m.in.Lookup(bg, root, name); err == nil {
					f, err := m.in.Open(bg, s.Ino)
					check(t, err)
					want[name] = m.readFile(f)
					check(t, f.Close())
				}
			}
			m.crash()
			m.mem.recs, m.mem.last, m.mem.synced = recs, last, last
			var can []uint64
			types := []uint16{}
			for _, x := range live {
				types = append(types, x.Type)
				if x.Type != recStream && x.Type != recDone && x.Type != recIntent && len(recs[x.Seq].data) > 0 {
					can = append(can, x.Seq)
				}
			}
			if len(can) == 0 {
				return
			}
			hit := can[r.IntN(len(can))]
			recs[hit].data[0]++
			if slices.Contains(types, recNext) {
				next++
			}
			check(t, m.start(&gate{}))
			for _, k := range m.in.Kept() {
				var s sink
				got, err := m.in.Save(bg, k.ID, &s)
				if errors.Is(err, ErrInvalid) {
					continue
				}
				check(t, err)
				if len(got.Missing)+len(got.Notes) > 0 {
					part++
					continue
				}
				full++
				have := append(s.b, make([]byte, max(0, int(got.Size)-len(s.b)))...)
				if w, ok := want[k.Name]; !ok || !bytes.Equal(have, w) {
					t.Errorf("seed %d, types %v, record %d of type %d damaged: %q is %d bytes, want %d", seed, types, hit, recs[hit].Type, k.Name, len(have), len(w))
				}
			}
		})
	}
	if full == 0 || part == 0 || next == 0 {
		t.Errorf("%d complete, %d with something missing, %d histories with a next record", full, part, next)
	}
}
