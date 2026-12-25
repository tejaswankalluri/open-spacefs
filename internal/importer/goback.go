package importer

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// GoBackOptions configures GoBack.
type GoBackOptions struct {
	// CheckOnly changes nothing and only says whether going back is possible.
	CheckOnly bool
	// Discard gives up what the report with this LostID says would be lost, if it is
	// still exactly that. It has no effect on a drive that something else than an
	// import used after the import was finished or before it began.
	Discard string
}

// GoBackReport is the result of GoBack.
type GoBackReport struct {
	Space string
	// Done says that the new drive and the fence are gone.
	Done    bool
	Deleted int // objects of the new drive
	// Lost describes what would be lost: what no import wrote, and files that are not
	// in the old drive any more. LostID stands for exactly that; it is set only if it
	// may be given up, see GoBackOptions.Discard.
	Lost    []string
	LostID  string
	Used    Requests
	Elapsed time.Duration
}

// GoBack removes the new drive of a space and then the fence, so that the old
// client can be used again, or a new import can start. It touches nothing else of
// the old drive.
//
// It refuses with ErrInUse if anything but an import ever wrote to the new drive,
// and with ErrOldEmpty if the new drive has the only list of all files. It refuses
// with ErrForeign if somebody wrote while an import was unfinished, and with
// ErrOnlyCopy if the old drive has lost files that an import had brought over
// before; such files can be saved with CopyOut and given up with Discard.
//
// The bucket cannot show everything: a computer that has mounted the new drive may
// have changes that it has not sent yet. The new drive must be unmounted on every
// computer, and no import may run. GoBack is for the time before the first mount.
//
// It can be interrupted at any moment, and must then be called again: until it is
// done nobody can use either drive, and Import returns ErrGoingBack. See "Going
// back" in the package comment.
func GoBack(ctx context.Context, o Options, g GoBackOptions) (*GoBackReport, error) {
	start := time.Now()
	b, err := o.prepare()
	if err != nil {
		return nil, err
	}
	r := &goBack{o: o, g: g, b: b, old: o.old(b), rep: &GoBackReport{Space: o.Space}}
	r.id = pack.NewID().String()
	err = r.run(ctx)
	r.rep.Used, r.rep.Elapsed = b.used(), time.Since(start)
	return r.rep, err
}

// IsGoingBack reports whether GoBack has begun and is not done. Opening the log
// fails with metalog.ErrUnsupported then.
func IsGoingBack(ctx context.Context, b store.Backend, space string) (bool, error) {
	root, err := readRoot(ctx, b, space)
	if err != nil || root.stone != "" {
		return err == nil, err
	}
	// The stopper is the last segment.
	last, after := "", ""
	for {
		objs, err := b.ListAfter(ctx, metalog.LogPrefix(space), after, listPage)
		if err != nil {
			return false, fmt.Errorf("importer: %w", err)
		}
		if len(objs) > 0 {
			after = objs[len(objs)-1].Key
			last = after
		}
		if len(objs) < listPage {
			break
		}
	}
	if last == "" {
		return false, nil
	}
	data, err := readAll(ctx, b, last)
	if store.IsNotFound(err) {
		return false, nil
	}
	return err == nil && isStopper(data), err
}

const (
	// deleteGrace is how long GoBack waits, if it took over from another call, for
	// the last requests of that one.
	deleteGrace = 45 * time.Second
	// A DELETE is only sent if ROOT was seen this short a time ago, and given up
	// after deleteTimeout. Both together are less than deleteGrace.
	rootFresh     = 5 * time.Second
	deleteTimeout = 30 * time.Second

	maxV3Object = 64 << 20 // more than any segment or ROOT
)

type goBack struct {
	o   Options
	g   GoBackOptions
	b   *counted
	old *oldDrive
	rep *GoBackReport
	id  string // of this call, in the tombstone

	seen struct { // when ROOT was last seen to be our tombstone
		ok   bool
		wall time.Time
		mono time.Duration
	}
}

func (r *goBack) run(ctx context.Context) error {
	for n := range 20 {
		if n > 0 {
			if err := sleep(ctx, min(r.o.retryDelay<<min(n, 5), 10*time.Second)); err != nil {
				return err
			}
		}
		root, err := r.root(ctx)
		if err != nil {
			return err
		}
		if root.stone != "" { // the decision has been made
			if r.g.CheckOnly {
				return nil
			}
			if root.stone != r.id {
				if ok, err := r.bury(ctx, root); err != nil {
					return err
				} else if !ok {
					continue
				}
				// The other call may still have requests under way.
				if err := sleep(ctx, r.o.grace); err != nil {
					return err
				}
			}
			return r.remove(ctx)
		}
		s, err := r.scan(ctx)
		if store.IsNotFound(err) {
			continue // another call is deleting
		}
		if err != nil {
			return err
		}
		if root.etag == "" && s.objects == 0 { // nothing left, or never anything there
			if r.g.CheckOnly {
				return nil
			}
			return r.unfence(ctx)
		}
		if err := r.allowed(ctx, root, s); err != nil {
			// Another call may be going back, and this one saw half of it.
			if now, rerr := r.root(ctx); errors.Is(err, ErrGoingBack) || rerr == nil && now.etag != root.etag {
				continue
			}
			if s.stopper != "" && root.etag != "" && !errors.Is(err, ErrForeign) && !r.g.CheckOnly {
				err = errors.Join(err, r.release(ctx, root, s))
			}
			return err
		}
		if r.g.CheckOnly {
			return nil
		}
		// Everything before segment s.next was read and is no obstacle. If the
		// stopper gets this place, nothing can come after it either.
		if root.etag != "" && s.stopper == "" {
			r.o.step("stopping")
			if ok, err := r.stop(ctx, s); err != nil {
				return err
			} else if !ok {
				continue // somebody wrote meanwhile
			}
			r.o.step("stopped")
		}
		if ok, err := r.bury(ctx, root); err != nil {
			return err
		} else if ok {
			r.o.step("buried")
			return r.remove(ctx)
		}
	}
	return errors.New("importer: go back: the new drive keeps changing, stop ospacefs on every computer")
}

// root reads ROOT, several times if need be.
func (r *goBack) root(ctx context.Context) (root storedRoot, err error) {
	err = r.old.retry(ctx, func(ctx context.Context) (err error) {
		root, err = readRoot(ctx, r.b, r.o.Space)
		return err
	})
	return root, err
}

// release gives a drive back to its users if the way back was begun and then turned
// out to be closed. The change of ROOT comes first: another call that has not seen
// the obstacle can then no longer replace it by a tombstone.
func (r *goBack) release(ctx context.Context, root storedRoot, s *found) error {
	if !root.used {
		cur, err := metalog.LoadRoot(ctx, r.b, r.o.Space)
		if err != nil {
			return fmt.Errorf("importer: %w", err)
		}
		if _, err := metalog.UpdateRoot(ctx, r.b, r.o.Space, cur, func(*metalog.Root) error { return nil }); err != nil {
			return fmt.Errorf("importer: %w", err)
		}
		r.o.step("released")
	}
	return r.delete(ctx, s.stopper)
}

// storedRoot is what is known about ROOT.
type storedRoot struct {
	etag  string // "" if there is none
	stone string // the call that wrote the tombstone, "" if it is a real ROOT
	used  bool   // changed since it was made, which no import does
}

// tombstone has the outer form of ROOT, with a format that no client knows. So
// nobody can open the drive or make a new ROOT.
type tombstone struct {
	Magic  string          `json:"magic"`
	Format int             `json:"format"`
	Sum    string          `json:"sha256"`
	Body   json.RawMessage `json:"body"`
}

const (
	stoneMagic  = "open-spacefs root"
	stoneFormat = 1 << 30
)

type stoneBody struct {
	GoingBack string `json:"going_back"`
}

func encodeStone(id string) []byte {
	body, _ := json.Marshal(stoneBody{id}) // cannot fail
	sum := sha256.Sum256(append(fmt.Appendf(nil, "%d\n", stoneFormat), body...))
	out, _ := json.Marshal(tombstone{stoneMagic, stoneFormat, hex.EncodeToString(sum[:]), body})
	return out
}

func decodeStone(data []byte) string {
	var t tombstone
	var body stoneBody
	if json.Unmarshal(data, &t) != nil || t.Magic != stoneMagic || t.Format != stoneFormat || json.Unmarshal(t.Body, &body) != nil {
		return ""
	}
	return body.GoingBack
}

func readRoot(ctx context.Context, b store.Backend, space string) (storedRoot, error) {
	rc, info, err := b.GetWithInfo(ctx, metalog.RootKey(space), 0, 0)
	if store.IsNotFound(err) {
		return storedRoot{}, nil
	}
	if err != nil {
		return storedRoot{}, fmt.Errorf("importer: %w", err)
	}
	defer rc.Close()
	if info.Size > maxV3Object {
		return storedRoot{}, fmt.Errorf("importer: %s has %d bytes", info.Key, info.Size)
	}
	data := make([]byte, info.Size)
	if _, err := io.ReadFull(rc, data); err != nil {
		return storedRoot{}, fmt.Errorf("importer: read ROOT: %w", err)
	}
	if id := decodeStone(data); id != "" {
		return storedRoot{etag: info.ETag, stone: id}, nil
	}
	root, err := metalog.DecodeRoot(data)
	if err != nil {
		return storedRoot{}, fmt.Errorf("importer: %w", err)
	}
	return storedRoot{etag: info.ETag, used: root.Rev != 1 || root.Checkpoint != nil || root.GC != nil || root.LogFloor != 1}, nil
}

func readAll(ctx context.Context, b store.Backend, key string) ([]byte, error) {
	rc, info, err := b.GetWithInfo(ctx, key, 0, 0)
	if err != nil {
		return nil, fmt.Errorf("importer: %w", err)
	}
	defer rc.Close()
	if info.Size > maxV3Object {
		return nil, fmt.Errorf("importer: %s has %d bytes", key, info.Size)
	}
	data := make([]byte, info.Size)
	if _, err := io.ReadFull(rc, data); err != nil {
		return nil, fmt.Errorf("importer: read %s: %w", key, err)
	}
	return data, nil
}

// found is what is below v3/ besides ROOT.
type found struct {
	objects  int
	next     uint64 // the first segment that does not exist
	stopper  string // key of the stopper, if it is at next
	started  bool   // an import wrote first
	finished bool
	files    bool     // an import brought files
	foreign  []string // what no import wrote, for people
	ids      []string // the same, exactly
}

// objects lists everything below v3/.
func (r *goBack) objects(ctx context.Context) (objs []store.ObjectInfo, err error) {
	err = r.old.pages(ctx, metalog.Prefix(r.o.Space), func(page []store.ObjectInfo) { objs = append(objs, page...) })
	return objs, err
}

// scan looks at every object of the new drive. It does not depend on a readable log:
// the segments of an import show by themselves whose they are.
func (r *goBack) scan(ctx context.Context) (*found, error) {
	r.o.Progress(Progress{Phase: "check"})
	s := &found{next: 1}
	objs, err := r.objects(ctx)
	if err != nil {
		return nil, err
	}
	other := func(o store.ObjectInfo, what string) {
		s.foreign = append(s.foreign, what)
		s.ids = append(s.ids, o.Key+" "+o.ETag)
	}
	segments, stoppers := map[uint64]bool{}, map[uint64]string{}
	packs := map[pack.ID]store.ObjectInfo{}
	known := map[pack.ID]bool{}
	for _, o := range objs {
		if o.Key == metalog.RootKey(r.o.Space) {
			continue
		}
		s.objects++
		if name, ok := strings.CutPrefix(o.Key, pack.KeyPrefix(r.o.Space)); ok {
			if id, err := pack.ParseID(name); err == nil {
				packs[id] = o
				continue
			}
		}
		name, ok := strings.CutPrefix(o.Key, metalog.LogPrefix(r.o.Space))
		seq, err := strconv.ParseUint(name, 16, 64)
		if !ok || err != nil || metalog.SegmentKey(r.o.Space, seq) != o.Key {
			other(o, "unknown object "+o.Key)
			continue
		}
		var data []byte
		err = r.old.retry(ctx, func(ctx context.Context) (err error) {
			data, err = readAll(ctx, r.b, o.Key)
			return err
		})
		if err != nil {
			return nil, err
		}
		if isStopper(data) {
			stoppers[seq] = o.Key
			continue
		}
		segments[seq] = true
		seg, err := metalog.DecodeSegment(data, seq)
		if err != nil {
			other(o, fmt.Sprintf("log segment %d, which cannot be read: %v", seq, err))
			continue
		}
		strange := false
		for i := range seg.Txns {
			t := &seg.Txns[i]
			if seq == startSeq && i == 0 && t.ID == startTxn {
				s.started = true
			}
			s.finished = s.finished || t.ID == finishTxn
			if !isImport(t.ID.Stream) && !strange {
				strange = true
				other(o, fmt.Sprintf("changes in log segment %d of %s", seq, time.UnixMilli(seg.Created).UTC().Format(time.RFC3339)))
			}
			for _, rec := range t.Records {
				switch rec := rec.(type) {
				case *metalog.CreateRecord:
					s.files = s.files || rec.Inode.Type == metalog.TypeFile
				case *metalog.PackAddRecord:
					known[rec.Pack] = true
				}
			}
		}
	}
	for segments[s.next] {
		s.next++
	}
	s.stopper = stoppers[s.next]
	// Data that a computer has uploaded, but not yet written to the log.
	for id, o := range packs {
		if known[id] {
			continue
		}
		index, err := pack.Open(ctx, objectReader{r.b, o.Key}, id, o.Size, 0)
		if err == nil && index.Kind() == pack.KindMeta {
			continue // a block list of an import that was interrupted
		}
		if err != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		other(o, "uploaded data in "+o.Key)
	}
	slices.Sort(s.foreign)
	slices.Sort(s.ids)
	return s, nil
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
	n, err := io.ReadFull(rc, p)
	if errors.Is(err, io.ErrUnexpectedEOF) {
		err = io.EOF
	}
	return n, err
}

// allowed decides whether the new drive may be removed.
func (r *goBack) allowed(ctx context.Context, root storedRoot, s *found) error {
	r.rep.Lost, r.rep.LostID = s.foreign, ""
	if root.used {
		return fmt.Errorf("%w: its ROOT was changed", ErrInUse)
	}
	if len(s.foreign) > 0 {
		if !s.started || s.finished {
			return fmt.Errorf("%w: %s", ErrInUse, s.foreign[0])
		}
	}
	list, err := r.old.list(ctx)
	switch {
	case err != nil:
		return err
	case len(list.objs) == 0 && s.files:
		return ErrOldEmpty
	case len(list.objs) == 0 && !s.started && root.etag != "":
		return fmt.Errorf("%w: it did not come from an import", ErrInUse)
	}
	// After the stopper the files cannot be read any more. They were looked at
	// before it was set.
	reason, ids := error(nil), s.ids
	if s.files && root.etag != "" && s.stopper == "" {
		st, unreadable := readState(ctx, &r.o, r.b)
		if unreadable != nil {
			if !errors.Is(unreadable, metalog.ErrGap) && !errors.Is(unreadable, metalog.ErrForked) && !errors.Is(unreadable, metalog.ErrCorrupt) {
				return unreadable
			}
			// A late write of another import has broken the log. Nobody can use this
			// drive any more, nor tell which files are in it.
			st = nil
		}
		kept, damaged, err := onlyHere(ctx, &r.o, r.b, st)
		if err != nil {
			return err
		}
		if unreadable != nil && damaged {
			r.rep.Lost = append(r.rep.Lost, "files that cannot be listed, if the old drive has lost any: "+unreadable.Error())
			ids = append(ids, "unreadable")
			reason = fmt.Errorf("%w, perhaps, but that one is broken: %w", ErrOnlyCopy, unreadable)
		}
		for _, f := range kept {
			r.rep.Lost = append(r.rep.Lost, "file "+strconv.Quote(f.path))
			ids = append(ids, fmt.Sprintf("%q %d", f.path, f.content.Size))
			reason = fmt.Errorf("%w: %q", ErrOnlyCopy, f.path)
		}
	}
	if len(s.foreign) > 0 {
		reason = fmt.Errorf("%w: %s", ErrForeign, s.foreign[0])
	}
	if reason == nil {
		return nil
	}
	slices.Sort(ids)
	sum := sha256.Sum256([]byte(strings.Join(ids, "\n")))
	if r.rep.LostID = hex.EncodeToString(sum[:8]); r.g.Discard == r.rep.LostID {
		return nil
	}
	return reason
}

// stopperWriter is the Writer in the header of a stopper.
var stopperWriter = metalog.ID([]byte("ospacefs-go-back"))

const stopperVersion = 0xffff

// newStopper returns an object for the place of segment seq that is a valid segment
// of a format no client knows. Nobody can read or write the log beyond it.
func newStopper(seq uint64) ([]byte, error) {
	seg := metalog.Segment{Header: metalog.Header{
		Seq: seq, Created: time.Now().UnixMilli(), Writer: stopperWriter, Nonce: metalog.NewID(), Prev: metalog.NewID(),
	}}
	data, err := seg.Encode()
	if err != nil {
		return nil, fmt.Errorf("importer: %w", err)
	}
	binary.LittleEndian.PutUint16(data[8:], stopperVersion)
	end := len(data) - sha256.Size
	sum := sha256.Sum256(data[:end])
	copy(data[end:], sum[:])
	return data, nil
}

func isStopper(data []byte) bool {
	h, err := metalog.DecodeHeader(data)
	return err == nil && h.Writer == stopperWriter && binary.LittleEndian.Uint16(data[8:]) == stopperVersion
}

// decided interprets the outcome of a conditional PUT. If it is not known, the
// caller looks at the object again.
func decided(ctx context.Context, err error) (won bool, _ error) {
	switch {
	case err == nil:
		return true, nil
	case ctx.Err() != nil:
		return false, ctx.Err()
	case store.IsPreconditionFailed(err), errors.Is(err, store.ErrAmbiguousWrite), store.IsTransient(err):
		return false, nil
	}
	return false, fmt.Errorf("importer: go back: %w", err)
}

func (r *goBack) stop(ctx context.Context, s *found) (bool, error) {
	data, err := newStopper(s.next)
	if err != nil {
		return false, err
	}
	_, err = r.b.PutIfAbsent(ctx, metalog.SegmentKey(r.o.Space, s.next), data)
	return decided(ctx, err)
}

// bury replaces ROOT by our tombstone. From then on there is no way but forward.
func (r *goBack) bury(ctx context.Context, root storedRoot) (bool, error) {
	var err error
	if key, data := metalog.RootKey(r.o.Space), encodeStone(r.id); root.etag == "" {
		_, err = r.b.PutIfAbsent(ctx, key, data)
	} else {
		_, err = r.b.PutIfMatch(ctx, key, data, root.etag)
	}
	return decided(ctx, err)
}

// ours returns an error if ROOT is not our tombstone, as another call took over.
func (r *goBack) ours(ctx context.Context, fresh time.Duration) error {
	if s := r.seen; s.ok && r.o.now().Sub(s.wall).Abs() < fresh && r.o.mono()-s.mono < fresh {
		return nil
	}
	wall, mono := r.o.now(), r.o.mono()
	var root storedRoot
	err := r.old.retry(ctx, func(ctx context.Context) (err error) {
		wall, mono = r.o.now(), r.o.mono()
		root, err = readRoot(ctx, r.b, r.o.Space)
		return err
	})
	if err != nil {
		return err
	}
	if root.stone != r.id {
		return fmt.Errorf("%w: another call is going back", ErrSuperseded)
	}
	r.seen.ok, r.seen.wall, r.seen.mono = true, wall, mono
	return nil
}

func (r *goBack) delete(ctx context.Context, key string) error {
	dctx, cancel := context.WithTimeout(ctx, deleteTimeout)
	defer cancel()
	if err := r.b.Delete(dctx, key); err != nil {
		return fmt.Errorf("importer: go back: %w", err)
	}
	return nil
}

// remove deletes the new drive. The segments go in their order and the stopper last
// of them, so that a client that opened the drive before finds a gap, and never a
// shorter log. ROOT goes when nothing else is left, and the fence at the very end.
func (r *goBack) remove(ctx context.Context) error {
	root := metalog.RootKey(r.o.Space)
	for {
		objs, err := r.objects(ctx)
		if err != nil {
			return err
		}
		objs = slices.DeleteFunc(objs, func(o store.ObjectInfo) bool { return o.Key == root })
		if len(objs) == 0 {
			break
		}
		isLog := func(o store.ObjectInfo) bool { return strings.HasPrefix(o.Key, metalog.LogPrefix(r.o.Space)) }
		for i := 0; i < len(objs); {
			if err := r.ours(ctx, rootFresh); err != nil {
				return err
			}
			// Others than segments in groups. The key order is that of the segments.
			n := 1
			for !isLog(objs[i]) && i+n < len(objs) && n < 16 && !isLog(objs[i+n]) {
				n++
			}
			g, gctx := errgroup.WithContext(ctx)
			for _, o := range objs[i : i+n] {
				g.Go(func() error { return r.delete(gctx, o.Key) })
			}
			if err := g.Wait(); err != nil {
				return err
			}
			i += n
			r.rep.Deleted += n
			r.o.Progress(Progress{"delete", i, len(objs)})
			r.o.step("deleted")
		}
	}
	if err := r.ours(ctx, 0); err != nil {
		return err
	}
	if err := r.delete(ctx, root); err != nil {
		return err
	}
	r.rep.Deleted++
	r.o.step("root deleted")
	return r.unfence(ctx)
}

// unfence lets old clients in again, if there really is no new drive.
func (r *goBack) unfence(ctx context.Context) error {
	objs, err := r.objects(ctx)
	if err != nil {
		return err
	}
	if len(objs) > 0 {
		return fmt.Errorf("%w: something writes to the new drive again, stop it and go back once more", ErrSuperseded)
	}
	if err := r.delete(ctx, FenceKey(r.o.Space)); err != nil {
		return err
	}
	r.rep.Done = true
	return nil
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
