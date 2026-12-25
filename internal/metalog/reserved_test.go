package metalog

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

func removedRoot(t *testing.T) []byte {
	t.Helper()
	body := json.RawMessage(`{"going_back":"x"}`)
	return must[[]byte](t)(json.Marshal(rootFile{rootMagic, RootFormatRemoved, rootSum(RootFormatRemoved, body), body}))
}

func stopper(t testing.TB, seq uint64, prev ID) []byte {
	t.Helper()
	s := &Segment{Header: Header{Seq: seq, Created: 1, Writer: NewID(), Nonce: NewID(), Prev: prev}}
	b := must[[]byte](t)(s.Encode())
	binary.LittleEndian.PutUint16(b[8:], SegmentVersionStopper)
	return reseal(b)
}

// TestReservedFormats: these numbers are in use in buckets, so they never change,
// and no build may read what has them.
func TestReservedFormats(t *testing.T) {
	if RootFormatRemoved != 1073741824 || SegmentVersionStopper != 65535 {
		t.Error("a reserved number was changed")
	}
	_, err := DecodeRoot(removedRoot(t))
	wantErr(t, err, ErrUnsupported)
	b := stopper(t, 7, NewID())
	_, err = DecodeSegment(b, 7)
	wantErr(t, err, ErrUnsupported)
	if h, err := DecodeHeader(b); err != nil || h.Seq != 7 {
		t.Errorf("the header must stay readable: %+v, %v", h, err)
	}
}

// TestRemovedRoot: nobody opens, creates or updates a drive that is being removed.
func TestRemovedRoot(t *testing.T) {
	ctx := t.Context()
	b := newSpace(t)
	m := newMachine(t, b, "A")
	old := must[*StoredRoot](t)(LoadRoot(ctx, b, testSpace))
	stone := removedRoot(t)
	must[string](t)(b.PutIfMatch(ctx, RootKey(testSpace), stone, old.ETag))

	_, err := LoadRoot(ctx, b, testSpace)
	wantErr(t, err, ErrUnsupported)
	_, err = CreateRoot(ctx, b, testSpace)
	wantErr(t, err, ErrUnsupported)
	_, err = UpdateRoot(ctx, b, testSpace, old, func(*Root) error { return nil })
	wantErr(t, err, ErrUnsupported)
	_, err = Open(ctx, Config{Backend: b, Space: testSpace, State: NewMemState()})
	wantErr(t, err, ErrUnsupported)

	// An open Log notices when it reads ROOT again.
	m.l.rootAt = stamp{}
	_, err = m.l.HasNew(ctx)
	wantErr(t, err, ErrUnsupported)
	wantErr(t, m.l.CatchUp(ctx), ErrUnsupported)
	_, err = m.try(newFile(RootIno, "f", "x"))
	wantErr(t, err, ErrUnsupported)
	if now, _, err := readObject(ctx, b, RootKey(testSpace), maxRootSize); err != nil || string(now) != string(stone) {
		t.Errorf("ROOT was changed: %s, %v", now, err)
	}
}

// TestStopper: a Log that still trusts its old ROOT gets as far as the stopper and
// no further, however far behind it is.
func TestStopper(t *testing.T) {
	for name, behind := range map[string]int{"up to date": 0, "one behind": 1, "five behind": 5} {
		for _, listed := range []bool{false, true} {
			for _, first := range []string{"CatchUp", "Commit"} {
				t.Run(fmt.Sprintf("%s, listed %v, %s", name, listed, first), func(t *testing.T) {
					ctx := t.Context()
					b := newSpace(t)
					w := newMachine(t, b, "A")
					w.do(newFile(RootIno, "a", "x"))
					m := newMachine(t, b, "B")
					m.sync()
					for range behind {
						w.do(newFile(RootIno, "b", "x"))
					}
					end := w.pos()
					must[string](t)(b.PutIfAbsent(ctx, SegmentKey(testSpace, end.Seq+1), stopper(t, end.Seq+1, end.Nonce)))
					if !listed {
						m.l.listed = stamp{}
					}
					for i := range 3 {
						if (i == 0) == (first == "CatchUp") {
							wantErr(t, m.l.CatchUp(ctx), ErrUnsupported)
						}
						_, err := m.l.Commit(ctx, Request{ID: TxnID{NewID(), 1}, Ops: []Op{newFile(RootIno, "mine", "x")}})
						wantErr(t, err, ErrUnsupported)
						if errors.Is(err, ErrOutcomeUnknown) {
							t.Errorf("the place was taken, so the outcome is known: %v", err)
						}
					}
					if m.pos() != end {
						t.Errorf("at %+v, the log ends at %+v", m.pos(), end)
					}
					if objs := must[[]store.ObjectInfo](t)(b.List(context.Background(), LogPrefix(testSpace))); len(objs) != int(end.Seq)+1 {
						t.Errorf("%d segments, want %d", len(objs), end.Seq+1)
					}
				})
			}
		}
	}
}

// TestCommitDuringRemoval: the segments are deleted from the start, and a Log that
// is behind finds its number free again.
func TestCommitDuringRemoval(t *testing.T) {
	ctx := t.Context()
	b := newSpace(t)
	w, m := newMachine(t, b, "A"), newMachine(t, b, "B")
	w.do(newFile(RootIno, "a", "x"))
	m.sync()
	w.do(newFile(RootIno, "b", "x"))
	must[string](t)(b.PutIfAbsent(ctx, SegmentKey(testSpace, 3), stopper(t, 3, w.pos().Nonce)))
	must[string](t)(b.PutIfMatch(ctx, RootKey(testSpace), removedRoot(t), m.l.root.ETag))
	lose(t, b, 1, 2)
	_, err := m.try(newFile(RootIno, "mine", "x"))
	wantErr(t, err, ErrUnsupported)
	wantErr(t, err, ErrOutcomeUnknown)
}
