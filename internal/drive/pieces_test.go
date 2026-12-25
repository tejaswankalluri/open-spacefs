package drive

import (
	"fmt"
	"io"
	"math/rand/v2"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
)

// TestPieces saves the same content once at a time and in pieces, each uploaded
// before the next one is written, as with a copy that is slower than the upload. In
// the end the chunks have to be the same. All that may go up twice is the end of the
// file as it was each time.
func TestPieces(t *testing.T) {
	t.Parallel()
	const size = 40 << 20
	b := newStore()
	m := boot(t, testConfig(b, t.TempDir()))
	r := scaletest.Random(3, size)
	p, err := io.ReadAll(r)
	ok(t, err)
	hashes := func(name string) (out []pack.Hash) {
		e, err := m.acquire(bg)
		ok(t, err)
		defer m.release(e)
		x, err := e.ns.Lookup(bg, 1, name)
		ok(t, err)
		i, err := e.ns.Inode(bg, x.Ino)
		ok(t, err)
		eq(t, "pages", len(i.Content.Pages), 0)
		for _, c := range i.Content.Chunks {
			out = append(out, c.Hash)
		}
		return out
	}
	ok(t, m.put("whole", string(p)))
	m.flush()
	want := hashes("whole")
	for _, cuts := range []int{0, 1, 5} {
		name := fmt.Sprint("pieces", cuts)
		before := b.Snapshot()
		_, h, err := m.Create(bg, RootID, name, 0o644, Flags{Write: true})
		ok(t, err)
		at := []int{}
		for off := 0; off < size; {
			n := size - off
			if len(at) < cuts {
				n = 1 + rand.IntN(n)
			}
			_, err := h.WriteAt(bg, p[off:off+n], int64(off))
			ok(t, err)
			off += n
			at = append(at, off)
			m.flush()
		}
		ok(t, h.Close())
		m.flush()
		up := b.Snapshot().Diff(before).BytesUp
		t.Logf("%d cuts, at %v: %.2f MiB of %d MiB went up again", cuts, at, float64(up)/(1<<20), size>>20)
		eq(t, "the chunks", fmt.Sprint(hashes(name)), fmt.Sprint(want))
		// Ingest does not wait for the end of a large write, so on a busy machine it may
		// upload an end more often than there are pieces here.
		if up > size/2 {
			t.Errorf("%d bytes went up", up)
		}
	}
}
