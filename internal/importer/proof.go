package importer

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// This file finds out what is in a new drive, for GoBack and CopyOut. It reads the
// objects themselves, since a drive without ROOT, with a stopper or with a broken log
// cannot be opened.

// object is one that no import can account for.
type object struct{ key, etag, what string }

// found is what is below v3/ besides ROOT.
type found struct {
	objects int
	state   *state             // after all segments that continue the log from its start
	log     []*metalog.Segment // these segments
	unread  int                // how many others there are
	next    uint64             // the first number without a segment
	stopper *object            // at next, nil if there is none
	foreign []object           // written by something else than an import
	loose   []object           // segments that do not continue the log, whoever wrote them

	// When segments were made, in milliseconds by the clocks of their writers.
	firstImport int64   // the earliest of an import that is left, 0 if there is none
	others      []int64 // those among loose that no import wrote
}

// used reports whether people have worked with this drive, although the log does not
// show it any more because segments are lost or damaged. Work begins after the
// import. A stray segment, though, was made while its writer still trusted the ROOT
// of an earlier drive: for at most metalog.RootMaxAge after the tombstone, or an hour
// with an older build. This import began at least removalWait after it. S3 refuses
// requests from clocks that are further off than MaxClockError. So with twice that
// as a margin, wrong clocks cannot make work look like a stray, and the rest is
// enough for real strays. Two strays at once are too unlikely to be believed.
func (s *found) used() bool {
	const margin = 2 * metalog.MaxClockError
	return len(s.others) > 1 || len(s.others) == 1 && s.firstImport != 0 &&
		s.others[0] >= s.firstImport-margin.Milliseconds()
}

// last is what the header of segment next has to name as the one before.
func (s *found) last(root storedRoot) metalog.ID {
	if len(s.log) == 0 && !root.logID.IsZero() {
		return root.logID
	}
	return s.state.pos.Nonce
}

func listV3(ctx context.Context, o *Options, b *counted) (objs []store.ObjectInfo, err error) {
	err = o.old(b).pages(ctx, metalog.Prefix(o.Space), func(page []store.ObjectInfo) { objs = append(objs, page...) })
	return objs, err
}

func scan(ctx context.Context, o *Options, b *counted) (*found, error) {
	o.Progress(Progress{Phase: "check"})
	objs, err := listV3(ctx, o, b)
	if err != nil {
		return nil, err
	}
	s := &found{state: newState(), next: startSeq}
	foreign := func(obj store.ObjectInfo, what string) {
		s.foreign = append(s.foreign, object{obj.Key, obj.ETag, what})
	}
	logID := metalog.NewID()
	announced := map[pack.ID]bool{}
	var packs []store.ObjectInfo
	for _, obj := range objs { // the segments come in their order
		name, isSegment := strings.CutPrefix(obj.Key, metalog.LogPrefix(o.Space))
		switch {
		case obj.Key == metalog.RootKey(o.Space):
			continue
		case strings.HasPrefix(obj.Key, pack.KeyPrefix(o.Space)):
			packs = append(packs, obj)
		}
		s.objects++
		if !isSegment {
			if !strings.HasPrefix(obj.Key, pack.KeyPrefix(o.Space)) {
				foreign(obj, "unknown object "+obj.Key)
			}
			continue
		}
		seq, err := strconv.ParseUint(name, 16, 64)
		if err != nil || metalog.SegmentKey(o.Space, seq) != obj.Key {
			foreign(obj, "unknown object "+obj.Key)
			continue
		}
		var data []byte
		if err := o.old(b).retry(ctx, func(ctx context.Context) (err error) {
			data, _, err = readAll(ctx, b, obj.Key)
			return err
		}); err != nil {
			return nil, err
		}
		if isStopper(data) {
			if seq == s.next { // next stays, so whatever follows is loose
				s.stopper = &object{key: obj.Key, etag: obj.ETag}
			}
			continue
		}
		s.unread++
		seg, err := metalog.DecodeSegment(data, seq)
		if err != nil {
			foreign(obj, fmt.Sprintf("log segment %d, which cannot be read: %v", seq, err))
			if seq == s.next {
				s.next++
			}
			continue
		}
		byImport := true
		for _, t := range seg.Txns {
			byImport = byImport && isImport(t.ID.Stream)
			for _, rec := range t.Records {
				if p, ok := rec.(*metalog.PackAddRecord); ok {
					announced[p.Pack] = true
				}
			}
		}
		if byImport && (s.firstImport == 0 || seg.Created < s.firstImport) {
			s.firstImport = seg.Created
		}
		if seq == startSeq {
			logID = seg.Prev
			if err := s.state.Init(ctx, logID); err != nil {
				return nil, fmt.Errorf("importer: %w", err)
			}
		}
		what := fmt.Sprintf("log segment %d of %s", seq, stamp(time.UnixMilli(seg.Created)))
		if pos := s.state.pos; seq == pos.Seq+1 && seg.Prev == pos.Nonce {
			if err := s.state.Apply(ctx, seg); err != nil {
				return nil, fmt.Errorf("importer: %w", err)
			}
			s.log = append(s.log, seg)
			s.unread--
			if !byImport {
				foreign(obj, "changes in "+what)
			}
		} else {
			who := "an import"
			if !byImport {
				who = "something else"
				s.others = append(s.others, seg.Created)
			}
			s.loose = append(s.loose, object{obj.Key, obj.ETag, what + " by " + who + ", which does not continue the log"})
		}
		if seq == s.next {
			s.next++
		}
	}
	if len(s.log) == 0 {
		s.state = newState()
		if err := s.state.Init(ctx, logID); err != nil {
			return nil, fmt.Errorf("importer: %w", err)
		}
	}
	// Data that a computer has uploaded, but not yet written to the log.
	for _, obj := range packs {
		id, err := pack.ParseID(strings.TrimPrefix(obj.Key, pack.KeyPrefix(o.Space)))
		if err == nil && announced[id] {
			continue
		}
		if err == nil {
			var index *pack.Index
			index, err = pack.Open(ctx, objectReader{b, obj.Key}, id, obj.Size, 0)
			if err == nil && index.Kind() == pack.KindMeta {
				continue // a block list of an import that was interrupted
			}
			if err != nil && !errors.Is(err, pack.ErrCorrupt) && !errors.Is(err, pack.ErrUnsupported) {
				return nil, fmt.Errorf("importer: %w", err) // it could not be read, which proves nothing
			}
		}
		foreign(obj, "uploaded data in "+obj.Key)
	}
	return s, nil
}

// onlyHere returns the files whose content in the new drive the old one does not
// have at the same path, by their inodes. It also counts the manifests.
func (s *found) onlyHere(ctx context.Context, o *Options, b *counted) (files map[uint64]string, manifests int, err error) {
	old := o.old(b)
	list, err := old.list(ctx)
	if err != nil {
		return nil, 0, err
	}
	t, _, err := look(ctx, old, list, &Report{})
	if err != nil {
		return nil, 0, err
	}
	c, err := s.state.compare(t, true)
	if err != nil {
		return nil, 0, err
	}
	files = map[uint64]string{}
	for _, ino := range c.leftovers {
		files[ino] = s.state.path(ino)
	}
	for _, ch := range c.changes {
		if ch.act == actWrite {
			files[ch.ino] = s.state.path(ch.ino)
		}
	}
	return files, len(list.objs), nil
}

// judge returns nil if the new drive may be removed, and fills in the report.
func (r *goBack) judge(ctx context.Context, root storedRoot, s *found) error {
	files, manifests, err := s.onlyHere(ctx, &r.o, r.b)
	if err != nil {
		return err
	}
	var ids []string
	r.rep.Lost, r.rep.LostID = nil, ""
	for _, obj := range slices.Concat(s.foreign, s.loose) {
		r.rep.Lost = append(r.rep.Lost, obj.what)
		ids = append(ids, obj.key+" "+obj.etag)
	}
	for ino, path := range files {
		r.rep.Lost = append(r.rep.Lost, "file "+strconv.Quote(path))
		ids = append(ids, fmt.Sprintf("%q %d", path, s.state.nodes[ino].ver))
	}
	slices.Sort(r.rep.Lost)
	slices.Sort(ids)

	st := s.state
	// The import was the first to write, and nobody but imports can have mounted the
	// drive, as it was never finished.
	unfinished := st.started && !st.finished
	// Without ROOT and a first segment nobody can open a drive. This is most likely
	// what arrived after one was removed. It can also be what is left of one that was
	// used, if the start of its log was truncated and ROOT is lost: see used, and all
	// that is there is named.
	remains := root.etag == "" && s.next == startSeq && manifests > 0
	switch {
	case s.used():
		return fmt.Errorf("%w: its log has lost a segment, and later changes are there", ErrInUse)
	case root.used:
		return fmt.Errorf("%w: its ROOT was changed", ErrInUse)
	case len(s.foreign) > 0 && !unfinished && !remains:
		return fmt.Errorf("%w: %s", ErrInUse, s.foreign[0].what)
	case manifests == 0 && len(files)+len(s.loose) > 0:
		return ErrOldEmpty
	case manifests == 0 && !st.started && root.etag != "":
		return fmt.Errorf("%w: it did not come from an import", ErrInUse)
	case len(ids) == 0:
		return nil
	}
	sum := sha256.Sum256([]byte(strings.Join(ids, "\n")))
	if r.rep.LostID = hex.EncodeToString(sum[:8]); r.g.Discard == r.rep.LostID {
		return nil
	}
	if len(s.foreign)+len(s.loose) > 0 {
		return fmt.Errorf("%w: %s", ErrForeign, slices.Concat(s.foreign, s.loose)[0].what)
	}
	return fmt.Errorf("%w: %s", ErrOnlyCopy, r.rep.Lost[0])
}

// newStopper returns an object for the place of segment seq that is a valid segment
// of a format no client knows. Nobody can read or write the log beyond it. prev is
// the nonce of the segment before.
func newStopper(seq uint64, prev metalog.ID) ([]byte, error) {
	seg := metalog.Segment{Header: metalog.Header{
		Seq: seq, Created: time.Now().UnixMilli(), Writer: metalog.NewID(), Nonce: metalog.NewID(), Prev: prev,
	}}
	data, err := seg.Encode()
	if err != nil {
		return nil, fmt.Errorf("importer: %w", err)
	}
	binary.LittleEndian.PutUint16(data[8:], metalog.SegmentVersionStopper)
	end := len(data) - sha256.Size
	sum := sha256.Sum256(data[:end])
	copy(data[end:], sum[:])
	return data, nil
}

func isStopper(data []byte) bool {
	_, err := metalog.DecodeHeader(data)
	return err == nil && binary.LittleEndian.Uint16(data[8:]) == metalog.SegmentVersionStopper
}

// maxV3Object is more than any segment or ROOT has.
const maxV3Object = 64 << 20

func readAll(ctx context.Context, b store.Backend, key string) ([]byte, store.ObjectInfo, error) {
	rc, info, err := b.GetWithInfo(ctx, key, 0, 0)
	if err != nil {
		return nil, info, fmt.Errorf("importer: %w", err)
	}
	defer rc.Close()
	if info.Size > maxV3Object {
		return nil, info, fmt.Errorf("importer: %s has %d bytes", key, info.Size)
	}
	data := make([]byte, info.Size)
	if _, err := io.ReadFull(rc, data); err != nil {
		return nil, info, fmt.Errorf("importer: read %s: %w", key, err)
	}
	return data, info, nil
}

type objectReader struct {
	b   store.Backend
	key string
}

func (o objectReader) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	rc, err := o.b.Get(ctx, o.key, off, int64(len(p)))
	if err != nil {
		return 0, err
	}
	defer rc.Close()
	return io.ReadFull(rc, p) // to pack a bare io.EOF would mean that the object is damaged
}
