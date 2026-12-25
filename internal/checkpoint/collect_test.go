package checkpoint

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// TestWalk: it calls fn for every inode with all of its content, and the lists are
// those of the state.
func TestWalk(t *testing.T) {
	tiny(t)
	w := memWorld(t, 21)
	for range 3 { // so that there are dropped packs
		w.run(40)
		_, _, err := Write(ctx, Store{w.b, testSpace}, WriteOptions{Commit: wrapCommit(w.actors[0].relocateOps)})
		check(t, err)
	}
	r := openReader(t, w.b)
	ref := replayTo(t, w.b, r.at.Seq)
	n := 0
	lists := must[*Lists](t)(r.Walk(ctx, func(x *metalog.Inode) error {
		n++
		return ref.View(ctx, func(v metalog.View) error {
			want, err := v.Inode(x.Ino)
			if err != nil || want == nil {
				return fmt.Errorf("inode %d: %v, %v", x.Ino, want, err)
			}
			a, b := metalog.Digest{}, metalog.Digest{}
			var c, wc *metalog.Content
			if x.Type == metalog.TypeFile {
				c = &x.Content
				if wc, err = v.Content(x.Ino); err != nil {
					return err
				}
			}
			if err := errors.Join(a.Inode(x, c), b.Inode(want, wc)); err != nil {
				return err
			}
			if a != b {
				return fmt.Errorf("inode %d is %+v, not %+v", x.Ino, x, want)
			}
			return nil
		})
	}))
	if uint64(n) != r.Files() || n == 0 {
		t.Errorf("%d of %d inodes", n, r.Files())
	}
	check(t, ref.View(ctx, func(v metalog.View) error {
		for id, p := range lists.Packs {
			if got, err := v.Pack(id); err != nil || got == nil || *got != p {
				return fmt.Errorf("pack %s: %+v, %v, not %+v", id, got, err, p)
			}
		}
		return nil
	}))
	own := packsOf(r)
	live := map[pack.ID]int64{}
	eachRef(r.top, r.tables, func(p pack.Ref) { live[p.Pack] += p.StoredLen })
	for i, x := range lists.Own {
		id := x.ID
		if n := must[store.ObjectInfo](t)(w.b.Stat(ctx, pack.Key(testSpace, id))).Size; x.Size != n || x.Live > n || i > 0 && x.Live != live[id] || i == 0 && x.Live != n {
			t.Errorf("%+v, but the object has %d bytes and %d are in use", x, n, live[id])
		}
		if !slices.Contains(own, pack.Key(testSpace, id)) || slices.ContainsFunc(lists.Own[:i], func(y OwnPack) bool { return y.ID == id }) {
			t.Errorf("own pack %s", id)
		}
	}
	if len(lists.Own) != len(own) || len(lists.Dropped) != len(r.top.dropped) || len(lists.Dropped) == 0 || len(lists.Packs) == 0 {
		t.Errorf("%d of %d own packs, %d of %d dropped ones, %d in the log", len(lists.Own), len(own), len(lists.Dropped), len(r.top.dropped), len(lists.Packs))
	}

	stop := errors.New("stop")
	if _, err := r.Walk(ctx, func(*metalog.Inode) error { return stop }); !errors.Is(err, stop) {
		t.Errorf("Walk: %v", err)
	}
}

// liar leaves keys out of listings, or says that they do not exist.
type liar struct {
	store.Backend
	list, stat func(key string) bool
}

func (l *liar) ListAfter(ctx context.Context, prefix, after string, limit int) ([]store.ObjectInfo, error) {
	objs, err := l.Backend.ListAfter(ctx, prefix, after, limit)
	if l.list != nil {
		objs = slices.DeleteFunc(objs, func(o store.ObjectInfo) bool { return l.list(o.Key) })
	}
	return objs, err
}

func (l *liar) Stat(ctx context.Context, key string) (store.ObjectInfo, error) {
	if l.stat != nil && l.stat(key) {
		return store.ObjectInfo{}, store.ErrNotFound
	}
	return l.Backend.Stat(ctx, key)
}

func TestFollow(t *testing.T) {
	w := newWorld(t, 22, metalog.NewMemState())
	w.run(60)
	start := metalog.Position{LogID: loadRoot(t, w.b).LogID, Nonce: loadRoot(t, w.b).LogID}
	follow := func(b store.Backend, from metalog.Position) (int, metalog.Position, error) {
		n := 0
		pos, err := Store{b, testSpace}.Follow(ctx, from, func(s *metalog.Segment) error {
			n++
			if s.Seq != from.Seq+uint64(n) {
				t.Errorf("segment %d is number %d", s.Seq, n)
			}
			return nil
		})
		return n, pos, err
	}
	n, end, err := follow(w.b, start)
	check(t, err)
	if n < 30 || end.Seq != uint64(n) || end.Nonce != readSegment(t, w.b, end.Seq).Nonce || end.LogID != start.LogID {
		t.Fatalf("%d segments up to %+v", n, end)
	}
	if n, pos, err := follow(w.b, end); n != 0 || pos != end || err != nil {
		t.Errorf("at the end: %d, %+v, %v", n, pos, err)
	}
	key := func(seq uint64) string { return metalog.SegmentKey(testSpace, seq) }
	// A listing that lacks something does not matter.
	for _, from := range []uint64{1, 7, end.Seq - 3, end.Seq} {
		b := &liar{Backend: w.b, list: func(k string) bool { return strings.HasPrefix(k, metalog.LogPrefix(testSpace)) && k >= key(from) }}
		if n, pos, err := follow(b, start); n != int(end.Seq) || pos != end || err != nil {
			t.Errorf("without %d and later in the listing: %d, %+v, %v", from, n, pos, err)
		}
	}
	b := &liar{Backend: w.b, list: func(k string) bool { return k == key(7) || k == key(9) }}
	if n, pos, err := follow(b, start); n != int(end.Seq) || pos != end || err != nil {
		t.Errorf("without 7 and 9 in the listing: %d, %+v, %v", n, pos, err)
	}
	// Another history.
	bad := end
	bad.Seq, bad.Nonce = 3, metalog.NewID()
	if _, _, err := follow(w.b, bad); !errors.Is(err, ErrBadLog) || !errors.Is(err, metalog.ErrForked) {
		t.Errorf("after another segment 3: %v", err)
	}
	// Damage and loss.
	seg := must[[]byte](t)(readSegment(t, w.b, 5).Encode())
	seg[90] ^= 1
	check(t, w.b.Put(ctx, key(5), strings.NewReader(string(seg)), int64(len(seg))))
	if _, _, err := follow(w.b, start); !errors.Is(err, ErrBadLog) || !errors.Is(err, metalog.ErrCorrupt) {
		t.Errorf("damaged: %v", err)
	}
	check(t, w.b.Delete(ctx, key(5)))
	if _, _, err := follow(w.b, start); !errors.Is(err, ErrBadLog) || !errors.Is(err, metalog.ErrGap) {
		t.Errorf("lost: %v", err)
	}
}
