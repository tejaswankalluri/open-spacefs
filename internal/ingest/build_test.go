package ingest

import (
	"bytes"
	"math/rand/v2"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// lay is a layer with the bytes it stands for.
type lay struct {
	layer
	want []byte
	m    *machine
}

func (l *lay) write(t testing.TB, off int64, p []byte) {
	loc, err := l.m.mem.Append(bg, dataHeader(recData, 1, 0, off), []byte{recVersion}, p)
	check(t, err)
	l.layer.write(extent{off, int64(len(p)), loc, 1})
	if n := off + int64(len(p)); n > int64(len(l.want)) {
		l.want = append(l.want, make([]byte, n-int64(len(l.want)))...)
	}
	copy(l.want[off:], p)
}

func (l *lay) truncate(size int64) {
	l.layer.truncate(size)
	if size <= int64(len(l.want)) {
		l.want = l.want[:size:size]
	} else {
		l.want = append(l.want, make([]byte, size-int64(len(l.want)))...)
	}
}

// TestBuildRandom changes a file at random and builds its content on top of the
// old one. The bytes must be right, and unless a boundary was forced, the chunks
// the same as those of the whole file cut at once.
func TestBuildRandom(t *testing.T) {
	heavy(t)
	synctest.Test(t, func(t *testing.T) {
		for seed := range uint64(5/scale() + 1) {
			r := rand.New(rand.NewPCG(seed, 4))
			b := newStore(t)
			m := newMachine(t, b, nil)
			old := metalog.Content{}
			l := &lay{m: m}
			for round := range 4 {
				for range 1 + r.IntN(4) {
					switch size := l.size; r.IntN(5) {
					case 0:
						l.truncate(r.Int64N(size*3/2 + 1))
					case 1:
						l.write(t, size+r.Int64N(5<<20), noise(r.Uint64(), 1+r.IntN(100)))
					case 2:
						l.write(t, r.Int64N(size+1), make([]byte, 1+r.IntN(2<<20)))
					default:
						l.write(t, r.Int64N(size+1), noise(r.Uint64(), 1+r.IntN(4<<20)))
					}
				}
				p, err := m.in.prepare(bg, 1, &old, &l.layer)
				check(t, err)
				if p.isRaw {
					if !bytes.Equal(p.raw, l.want) {
						t.Fatal("small file has the wrong bytes")
					}
					old = metalog.Content{}
					l = &lay{m: m}
					continue
				}
				m.in.data.flush()
				for o := range p.packs {
					<-o.stored
				}
				if !bytes.Equal(content(t, m.reader, &p.content), l.want) {
					t.Fatalf("seed %d round %d: wrong bytes", seed, round)
				}
				cuts, err := mustChunker().Split(l.want)
				check(t, err)
				if len(l.want) <= resyncLimit { // otherwise a boundary may have been forced
					var got, want []int64
					for _, c := range p.content.Chunks {
						got = append(got, c.Len)
					}
					for _, c := range cuts {
						want = append(want, int64(len(c.Data)))
					}
					if !slices.Equal(got, want) {
						t.Fatalf("seed %d round %d: chunks of %v, want %v", seed, round, got, want)
					}
				}
				commitPacks(t, m, p)
				old = p.content
				l = &lay{m: m, want: l.want, layer: layer{cut: int64(len(l.want)), size: int64(len(l.want))}}
			}
			m.stop()
		}
	})
}

// A cut depends on the byte after it, and the end of the file is no cut. So a
// change that begins right at a boundary may move that.
func TestChangeAtBoundary(t *testing.T) {
	heavy(t)
	synctest.Test(t, func(t *testing.T) {
		m := newMachine(t, newStore(t), nil)
		defer m.stop()
		data := noise(3, 5<<20)
		l := &lay{m: m}
		l.write(t, 0, data)
		first, err := m.in.prepare(bg, 1, &metalog.Content{}, &l.layer)
		check(t, err)
		m.in.data.flush()
		for o := range first.packs {
			<-o.stored
		}
		old := first.content
		commitPacks(t, m, first)
		off := int64(0)
		for _, c := range old.Chunks {
			off += c.Len
			l := &lay{m: m, want: bytes.Clone(data), layer: layer{cut: int64(len(data)), size: int64(len(data))}}
			l.write(t, off, noise(uint64(off), 300<<10))
			p, err := m.in.prepare(bg, 1, &old, &l.layer)
			check(t, err)
			cuts, err := mustChunker().Split(l.want)
			check(t, err)
			var got, want []int64
			for _, c := range p.content.Chunks {
				got = append(got, c.Len)
			}
			for _, c := range cuts {
				want = append(want, int64(len(c.Data)))
			}
			if !slices.Equal(got, want) {
				t.Errorf("change at %d: chunks of %v, want %v", off, got, want)
			}
			m.in.data.flush()
			m.in.mu.Lock()
			m.in.releasePrep(p)
			m.in.mu.Unlock()
		}
	})
}

// commitPacks puts the packs of p into the log, as the next build reuses only
// chunks from packs it finds there.
func commitPacks(t testing.TB, m *machine, p *prep) {
	t.Helper()
	var ops []metalog.Op
	for _, o := range m.in.data.announce(p.packs) {
		ops = append(ops, o.op(m.in.data.kind))
	}
	if len(ops) > 0 {
		_, err := m.log.Commit(bg, metalog.Request{ID: metalog.TxnID{Stream: metalog.NewID(), N: 1}, Ops: ops})
		check(t, err)
	}
	m.in.mu.Lock()
	m.in.releasePrep(p)
	m.in.mu.Unlock()
}

// change writes to a committed file and returns the bytes read and uploaded for it.
func change(t testing.TB, m *machine, name string, fn func(f *File)) (read, sent int64) {
	t.Helper()
	m.flush()
	read, sent = m.reader.bytes.Load(), m.b.packBytes.Load()
	f := m.open(root, name)
	fn(f)
	check(t, f.Close())
	want := m.readFile(m.open(root, name))
	m.flush()
	if !bytes.Equal(m.readFile(m.open(root, name)), want) {
		t.Fatalf("%s has the wrong bytes in the log", name)
	}
	return m.reader.bytes.Load() - read, m.b.packBytes.Load() - sent
}

// TestGrow has the three ways to grow a file that once went wrong. What was never
// written reads as zeros and costs next to nothing.
func TestGrow(t *testing.T) {
	heavy(t)
	synctest.Test(t, func(t *testing.T) {
		b := newStore(t)
		m := newMachine(t, b, nil)
		defer m.stop()
		data := noise(1, 5<<20)
		m.save(root, "f", data)
		m.flush()
		hole := int64(40 << 20 / scale())
		var ends []int64
		check(t, m.st.View(bg, func(v metalog.View) error {
			c, err := v.Content(m.lookup(root, "f").Ino)
			off := int64(0)
			for _, c := range c.Chunks {
				off += c.Len
				ends = append(ends, off)
			}
			return err
		}))
		within := func(what string, got, most int64) {
			t.Helper()
			t.Logf("%s: %d KiB", what, got>>10)
			if got > most {
				t.Errorf("%s: %d bytes, want at most %d", what, got, most)
			}
		}

		// Cut at a chunk end, then append there.
		end := ends[len(ends)/2]
		read, sent := change(t, m, "f", func(f *File) { check(t, f.Truncate(bg, end, 1)) })
		within("truncate at a chunk end, read", read, 0)
		within("truncate at a chunk end, sent", sent, 0)
		read, sent = change(t, m, "f", func(f *File) { m.write(f, end, []byte("appended")) })
		within("append at a chunk end, read", read, MaxChunk)
		within("append at a chunk end, sent", sent, MaxChunk+1<<10)

		size := end + 8
		read, sent = change(t, m, "f", func(f *File) { check(t, f.Truncate(bg, hole, 1)) })
		within("grow by truncate, read", read, MaxChunk)
		within("grow by truncate, sent", sent, 3*MaxChunk)
		read, sent = change(t, m, "f", func(f *File) { check(t, f.Truncate(bg, size, 1)) })
		within("cut again, read", read, MaxChunk)
		within("cut again, sent", sent, MaxChunk+1<<10)
		read, sent = change(t, m, "f", func(f *File) { m.write(f, hole+1<<20, []byte("far out")) })
		within("sparse write, read", read, MaxChunk)
		within("sparse write, sent", sent, 3*MaxChunk)
		m.noEvents()
	})
}

// TestEditMiddle changes little of a large file.
func TestEditMiddle(t *testing.T) {
	heavy(t)
	synctest.Test(t, func(t *testing.T) {
		b := newStore(t)
		m := newMachine(t, b, nil)
		defer m.stop()
		size := 32 << 20 / scale()
		for _, c := range []struct {
			name string
			data []byte
		}{
			{"random", noise(1, size)},
			{"zeros", make([]byte, size)},
			{"repeating", bytes.Repeat(noise(2, 1000), size/1000)}, // boundaries may never meet again
		} {
			f := m.create(root, c.name)
			m.write(f, 0, c.data)
			check(t, f.Close())
			for _, e := range []struct {
				what string
				off  int64
				p    []byte
			}{
				{"overwrite 10 bytes", int64(size/2 + 12345), noise(3, 10)},
				{"overwrite the start", 0, noise(4, 4096)},
				{"append", int64(len(c.data)), noise(5, 10)},
			} {
				read, sent := change(t, m, c.name, func(f *File) { m.write(f, e.off, e.p) })
				t.Logf("%s, %s: %d KiB read, %d KiB sent of %d MiB", c.name, e.what, read>>10, sent>>10, size>>20)
				if most := int64(resyncLimit + 3*MaxChunk); read > most || sent > most {
					t.Errorf("%s, %s: too much", c.name, e.what)
				}
			}
		}
		m.noEvents()
	})
}

// In the rest of this file every chunk has the largest size, and the boundaries
// after the change never meet the old ones.
func TestNeverMeets(t *testing.T) {
	if slow > 1 {
		t.Skip("only counts bytes")
	}
	heavy(t)
	synctest.Test(t, func(t *testing.T) {
		m := newMachine(t, newStore(t), nil)
		defer m.stop()
		f := m.create(root, "f")
		one := bytes.Repeat([]byte{'x'}, 1<<20)
		for i := range 48 {
			m.write(f, int64(i)<<20, one)
		}
		check(t, f.Close())
		read, sent := change(t, m, "f", func(f *File) { m.write(f, 5<<20+12345, noise(1, 1<<20)) })
		t.Logf("%d KiB read, %d KiB sent", read>>10, sent>>10)
		if read > resyncLimit+3*MaxChunk || sent > resyncLimit+3*MaxChunk {
			t.Error("too much")
		}
	})
}

// TestPages has a file with more chunks than one record can list. A change in it
// must store only the parts of the list that differ.
func TestPages(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		b := newStore(t)
		m := newMachine(t, b, nil)
		defer m.stop()
		const size = (metalog.MaxChunks + 5000) * MaxChunk
		f := m.create(root, "huge")
		check(t, f.Truncate(bg, size, 1))
		check(t, f.Close())
		m.flush()
		get := func() (c metalog.Content) {
			check(t, m.st.View(bg, func(v metalog.View) error {
				p, err := v.Content(m.lookup(root, "huge").Ino)
				c = *p
				return err
			}))
			if len(c.Pages) < 2 || c.Size != size {
				t.Fatalf("%d pages, size %d", len(c.Pages), c.Size)
			}
			return c
		}
		before := get()
		m.restart()
		read, sent := m.reader.bytes.Load(), b.packBytes.Load()
		f = m.open(root, "huge")
		m.write(f, size-100, []byte("near the end"))
		check(t, f.Close())
		m.flush()
		after := get()
		if after.Pages[0].Ref != before.Pages[0].Ref || after.Pages[len(after.Pages)-1].Ref == before.Pages[len(before.Pages)-1].Ref {
			t.Error("the wrong pages were replaced")
		}
		// The log names only the pages, so the State has the new chunk from us.
		synctest.Wait() // that comes right after the commit
		m.st.mu.Lock()
		known := len(m.st.chunks)
		m.st.mu.Unlock()
		if known < 2 {
			t.Errorf("the index has %d chunks, not the new one", known)
		}
		read, sent = m.reader.bytes.Load()-read, b.packBytes.Load()-sent
		t.Logf("%d KiB read, %d KiB sent for a file of %d GiB", read>>10, sent>>10, int64(size)>>30)
		if read > 16<<20 || sent > 16<<20 {
			t.Error("too much")
		}
		f = m.open(root, "huge")
		p := make([]byte, 200)
		n, below, gaps, err := f.ReadAt(p, size-200)
		if n != 200 || err != nil || len(gaps) != 1 || below.Size != size {
			t.Errorf("%d, %v, %v", n, gaps, err)
		}
		m.noEvents()
	})
}
