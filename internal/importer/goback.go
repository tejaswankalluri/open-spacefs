package importer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// GoBackOptions configures GoBack.
type GoBackOptions struct {
	// CheckOnly changes nothing and only says whether going back is possible.
	CheckOnly bool
	// Discard gives up what the report with this LostID says would be lost, if it is
	// still exactly that. It does not help against ErrInUse and ErrOldEmpty.
	Discard string
}

// GoBackReport is the result of GoBack.
type GoBackReport struct {
	Space string
	// Reopened says that the old version of ospacefs can be used now.
	Reopened bool
	// CleanUp, if set, is when GoBack has to be called again to delete what is left
	// of the new drive. Only then can there be another import.
	CleanUp time.Time
	// Done says that nothing of the new drive is left.
	Done    bool
	Deleted int // objects of the new drive
	// Lost names all that would be lost: objects that no import wrote, and files whose
	// content the old drive does not have. LostID stands for exactly that; it is set
	// only if it may be given up, see GoBackOptions.Discard.
	Lost    []string
	LostID  string
	Used    Requests
	Elapsed time.Duration
}

const (
	// removalWait is how long the tombstone must have been there before anything is
	// deleted. It has to be twice as long as any build in use trusts a ROOT, some for
	// an hour, so it does not depend on metalog.RootMaxAge, which may become less.
	// The rest keeps a stray segment of before well apart from the next import, see
	// found.used.
	removalWait = 2 * time.Hour
	// A DELETE must have ended deleteTimeout after a look at ROOT. A call that takes
	// over from another waits deleteGrace, so that none of that one can come later.
	deleteTimeout = 30 * time.Second
	deleteGrace   = 45 * time.Second
)

// GoBack returns a space to its old drive. The first call closes the new drive for
// everybody and removes the fence: the old client can be used at once. A later call,
// not before GoBackReport.CleanUp, deletes what is left of the new drive, and then a
// new import can start. GoBack touches nothing else of the old drive.
//
// If nothing is left of a new drive, GoBack removes a fence that is there. So after
// the later call was interrupted at its very end, repeating it can remove a fence
// that was written for the next import. That import then refuses with ErrNotLocked.
//
// It refuses with ErrInUse if anything but an import ever wrote to the new drive,
// and with ErrOldEmpty if only that still has a list of files. It refuses with
// ErrForeign if somebody wrote while an import was unfinished, or wrote something
// that is not part of the log, and with ErrOnlyCopy if the old drive lacks files of
// the new one. These can be saved with CopyOut and given up with Discard.
//
// The bucket cannot show everything: a computer that has mounted the new drive may
// have changes that it has not sent yet. So GoBack is only for the time before the
// first mount, and nothing may use either drive while it runs.
//
// It can be interrupted at any moment, and must then be called again. See "Going
// back" in the package comment.
func GoBack(ctx context.Context, o Options, g GoBackOptions) (*GoBackReport, error) {
	start := time.Now()
	b, err := o.prepare()
	if err != nil {
		return nil, err
	}
	r := &goBack{o: o, g: g, b: b, id: pack.NewID().String(), rep: &GoBackReport{Space: o.Space}}
	err = r.run(ctx)
	r.rep.Used, r.rep.Elapsed = b.used(), time.Since(start)
	return r.rep, err
}

type goBack struct {
	o   Options
	g   GoBackOptions
	b   *counted
	id  string // of this call
	rep *GoBackReport
}

// run takes one step after the other. Each begins with what is in the bucket and
// ends with one conditional PUT, so a crash or another call never leaves anything
// between two steps. If a PUT was lost or came second, the loop looks again.
func (r *goBack) run(ctx context.Context) error {
	var logID metalog.ID // of the drive that this call is about
	begun := false       // there was a tombstone
	for n := range 20 {
		if n > 5 {
			if err := sleep(ctx, 4*r.o.retryDelay); err != nil {
				return err
			}
		}
		root, err := r.root(ctx)
		if err != nil {
			return err
		}
		if n == 0 {
			logID = root.logID
		}
		if root.state != "" {
			begun = true
		} else if begun || root.logID != logID {
			// Another call has removed that drive. What is there now, also a fence, is
			// of a second move.
			objs, err := listV3(ctx, &r.o, r.b)
			if err == nil && len(objs) > 0 {
				err = ErrSuperseded
			}
			r.rep.Reopened, r.rep.Done = err == nil, err == nil
			return err
		}
		r.rep.Reopened = root.state == reopened || root.state == deleting
		switch root.state {
		case "":
			s, err := scan(ctx, &r.o, r.b)
			if err != nil {
				return err
			}
			if root.etag == "" && s.objects == 0 {
				return r.unlock(ctx)
			}
			if err := r.judge(ctx, root, s); err != nil {
				if s.stopper == nil || r.g.CheckOnly || !errors.Is(err, ErrInUse) && !errors.Is(err, ErrOldEmpty) {
					return err
				}
				if errors.Is(err, ErrOldEmpty) { // a release is for good, so look twice
					if err := sleep(ctx, 4*r.o.retryDelay); err != nil {
						return err
					}
					if list, err := r.o.old(r.b).list(ctx); err != nil {
						return err
					} else if len(list.objs) > 0 {
						continue
					}
				}
				return errors.Join(err, r.release(ctx, root, s))
			}
			if r.g.CheckOnly {
				return nil
			}
			// The scan has seen everything before the stopper, and nothing can be
			// confirmed after it.
			if s.stopper == nil {
				r.o.step("stopping")
				if done, err := r.stop(ctx, root, s); err != nil {
					return err
				} else if !done {
					continue // somebody wrote meanwhile
				}
				r.o.step("stopped")
			}
			if err := r.move(ctx, root, closed); err != nil {
				return err
			}

		case closed:
			if r.g.CheckOnly {
				return nil
			}
			if err := r.delete(ctx, FenceKey(r.o.Space), root.etag); err != nil {
				return err
			}
			if err := r.move(ctx, root, reopened); err != nil {
				return err
			}

		case reopened: // The fence may be that of a second move now. It stays.
			early, err := root.early(r.o.now())
			if err != nil && root.id != r.id {
				return err
			}
			if err != nil { // the first step is done, whatever the time
				r.rep.CleanUp = r.o.now().Add(removalWait)
				return nil
			}
			if early {
				r.rep.CleanUp = root.written.Add(removalWait)
				return nil
			}
			if r.g.CheckOnly {
				return nil
			}
			if err := r.move(ctx, root, deleting); err != nil {
				return err
			}

		case deleting:
			if r.g.CheckOnly {
				return nil
			}
			if root.id == r.id {
				return r.remove(ctx, root.etag)
			}
			if err := r.move(ctx, root, deleting); err != nil { // take over
				return err
			}
			if err := sleep(ctx, r.o.grace); err != nil {
				return err
			}
		}
		r.o.step("moved")
	}
	return errors.New("importer: go back: the new drive keeps changing, stop ospacefs on every computer")
}

// unlock is all there is to do without a new drive.
func (r *goBack) unlock(ctx context.Context) error {
	list, err := r.o.old(r.b).list(ctx)
	if err != nil {
		return err
	}
	if !list.fenced && len(list.objs) == 0 {
		return fmt.Errorf("%w in space %q", ErrNothing, r.o.Space)
	}
	if r.g.CheckOnly {
		return nil
	}
	if list.fenced {
		if err := r.delete(ctx, FenceKey(r.o.Space), ""); err != nil {
			return err
		}
	}
	r.rep.Reopened, r.rep.Done = true, true
	return nil
}

// remove deletes everything below v3/, ROOT last.
func (r *goBack) remove(ctx context.Context, etag string) error {
	root := metalog.RootKey(r.o.Space)
	for left := true; left; {
		objs, err := listV3(ctx, &r.o, r.b)
		if err != nil {
			return err
		}
		left = false
		for i, o := range objs {
			if o.Key == root {
				continue
			}
			if err := r.delete(ctx, o.Key, etag); err != nil {
				return err
			}
			left = true // look again, something may have arrived late
			r.rep.Deleted++
			r.o.Progress(Progress{"delete", i + 1, len(objs)})
			r.o.step("deleted")
		}
	}
	if err := r.delete(ctx, root, etag); err != nil {
		return err
	}
	r.rep.Deleted++
	r.rep.Done = true
	return nil
}

// delete is the only place that deletes anything of a bucket.
func (r *goBack) delete(ctx context.Context, key, etag string) error {
	return r.guarded(ctx, etag, func(ctx context.Context) error {
		if err := r.b.Delete(ctx, key); err != nil {
			return fmt.Errorf("importer: go back: %w", err)
		}
		return nil
	})
}

// guarded sends a request if ROOT is still the version etag ("" for none), and not
// later than deleteTimeout after it looked.
func (r *goBack) guarded(ctx context.Context, etag string, send func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, deleteTimeout)
	defer cancel()
	wall, mono := r.o.now(), r.o.mono()
	ctx = awake{ctx, func() {
		if r.o.now().Sub(wall).Abs() > deleteTimeout || r.o.mono()-mono > deleteTimeout {
			cancel()
		}
	}}
	root, err := readRoot(ctx, r.b, r.o.Space)
	if err != nil {
		return err
	}
	if root.etag != etag {
		return fmt.Errorf("%w: another call is going back", ErrSuperseded)
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("importer: going back was interrupted, do it again: %w", err)
	}
	return send(ctx)
}

// awake is a context that looks at the clocks whenever somebody asks whether it is
// done. The timer of a context stands still while the machine sleeps, and the
// S3 client repeats failed requests by itself. HTTP asks before each attempt, so
// none is sent hours later, when the key may belong to another drive.
type awake struct {
	context.Context
	look func()
}

func (a awake) Done() <-chan struct{} { a.look(); return a.Context.Done() }
func (a awake) Err() error            { a.look(); return a.Context.Err() }

// The steps after a ROOT was replaced by a tombstone.
const (
	closed   = "closed"   // nobody can use the new drive, the fence may still be there
	reopened = "reopened" // the old drive can be used
	deleting = "deleting" // the new drive is being deleted, by the call with this id
)

// storedRoot is what is known about ROOT.
type storedRoot struct {
	etag        string     // "" if there is none
	state       string     // of a tombstone, "" for a real ROOT
	id          string     // of the call that wrote the tombstone
	logID       metalog.ID // of a real one
	used        bool       // a real one that was changed since it was made, which no import does
	written, at time.Time
}

// early says whether the tombstone is too new to delete anything. After an error
// nobody can say.
func (s *storedRoot) early(local time.Time) (bool, error) {
	if s.written.IsZero() {
		return false, fmt.Errorf("importer: %w: the server did not say when it stored ROOT", metalog.ErrClock)
	}
	now, err := (&metalog.StoredRoot{At: s.at, Written: s.written}).ServerTime(local)
	if err != nil {
		return false, fmt.Errorf("importer: %w", err)
	}
	return now.Sub(s.written) < removalWait, nil
}

// tombstone has the outer form of ROOT, with a format that no client knows. So
// nobody can open the drive or make a new ROOT.
type tombstone struct {
	Magic  string          `json:"magic"`
	Format int             `json:"format"`
	Sum    string          `json:"sha256"`
	Body   json.RawMessage `json:"body"`
}

type stoneBody struct {
	State string `json:"going_back"`
	ID    string `json:"id"`
}

func encodeStone(state, id string) []byte {
	body, _ := json.Marshal(stoneBody{state, id}) // cannot fail
	sum := sha256.Sum256(append(fmt.Appendf(nil, "%d\n", metalog.RootFormatRemoved), body...))
	out, _ := json.Marshal(tombstone{"open-spacefs root", metalog.RootFormatRemoved, hex.EncodeToString(sum[:]), body})
	return out
}

func readRoot(ctx context.Context, b store.Backend, space string) (s storedRoot, err error) {
	var at store.ServerTime
	data, info, err := readAll(store.WithServerTime(ctx, &at), b, metalog.RootKey(space))
	if store.IsNotFound(err) {
		return s, nil
	}
	if err != nil {
		return s, err
	}
	s.etag, s.written, s.at = info.ETag, info.ModTime, at.Time()
	var stone tombstone
	if json.Unmarshal(data, &stone) == nil && stone.Format == metalog.RootFormatRemoved {
		var body stoneBody
		err := json.Unmarshal(stone.Body, &body)
		if s.state, s.id = body.State, body.ID; err != nil || s.state != closed && s.state != reopened && s.state != deleting {
			return s, fmt.Errorf("importer: ROOT is an unknown tombstone: %.200q", data)
		}
		return s, nil
	}
	root, err := metalog.DecodeRoot(data)
	if err != nil {
		return s, fmt.Errorf("importer: %w", err)
	}
	s.logID = root.LogID
	s.used = root.Rev != 1 || root.Checkpoint != nil || root.GC != nil || root.LogFloor != 1
	return s, nil
}

func (r *goBack) root(ctx context.Context) (root storedRoot, err error) {
	err = r.o.old(r.b).retry(ctx, func(ctx context.Context) (err error) {
		root, err = readRoot(ctx, r.b, r.o.Space)
		return err
	})
	return root, err
}

// move replaces the ROOT that was read by a tombstone, or does nothing if that is
// not the current one any more. The caller has to look.
func (r *goBack) move(ctx context.Context, root storedRoot, state string) error {
	var err error
	if key, data := metalog.RootKey(r.o.Space), encodeStone(state, r.id); root.etag == "" {
		_, err = r.b.PutIfAbsent(ctx, key, data)
	} else {
		_, err = r.b.PutIfMatch(ctx, key, data, root.etag)
	}
	_, err = landed(ctx, err)
	return err
}

// landed interprets the outcome of a conditional PUT. false means that it did not
// land or that nobody knows, and the caller looks again.
func landed(ctx context.Context, err error) (bool, error) {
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

// stop puts the stopper at the end of the log, unless something else is there.
func (r *goBack) stop(ctx context.Context, root storedRoot, s *found) (bool, error) {
	data, err := newStopper(s.next, s.last(root))
	if err != nil {
		return false, err
	}
	// Guarded, since the same number may be free in the log of a second move.
	err = r.guarded(ctx, root.etag, func(ctx context.Context) error {
		_, err := r.b.PutIfAbsent(ctx, metalog.SegmentKey(r.o.Space, s.next), data)
		return err
	})
	if errors.Is(err, ErrSuperseded) {
		return false, nil
	}
	return landed(ctx, err)
}

// release gives the drive back to its users: the way back was begun, and then turned
// out to be closed. ROOT is changed first, so that no other call, which may not have
// seen the reason, can still replace it by a tombstone. Then an empty segment takes
// the place of the stopper. It cannot hit anything else, however late it arrives.
func (r *goBack) release(ctx context.Context, root storedRoot, s *found) error {
	if !root.used {
		cur, err := metalog.LoadRoot(ctx, r.b, r.o.Space)
		if err == nil && cur.LogID != root.logID {
			err = ErrSuperseded
		}
		if err == nil {
			_, err = metalog.UpdateRoot(ctx, r.b, r.o.Space, cur, func(*metalog.Root) error { return nil })
		}
		if err != nil {
			return fmt.Errorf("importer: %w", err)
		}
	}
	seg := metalog.Segment{Header: metalog.Header{
		Seq: s.next, Created: time.Now().UnixMilli(), Writer: metalog.NewID(), Nonce: metalog.NewID(), Prev: s.last(root),
	}}
	data, err := seg.Encode()
	if err != nil {
		return fmt.Errorf("importer: %w", err)
	}
	_, err = r.b.PutIfMatch(ctx, s.stopper.key, data, s.stopper.etag)
	if err != nil && !store.IsPreconditionFailed(err) { // else another call was faster
		return fmt.Errorf("importer: go back: give the new drive back: %w", err)
	}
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

// Removed returns nil if the new drive of a space is not being removed. Otherwise it
// returns ErrGoingBack, or ErrReopened with the time from which on GoBack can clean
// up. A mount should ask if the log says metalog.ErrUnsupported or ErrGap.
func Removed(ctx context.Context, b store.Backend, space string) error {
	root, err := readRoot(ctx, b, space)
	if err != nil {
		return err
	}
	switch root.state {
	case reopened:
		return fmt.Errorf("%w (possible from %s on)", ErrReopened, stamp(root.written.Add(removalWait)))
	case closed, deleting:
		return ErrGoingBack
	}
	// The stopper is the last segment.
	objs, err := b.List(ctx, metalog.LogPrefix(space))
	if err != nil {
		return fmt.Errorf("importer: %w", err)
	}
	if len(objs) == 0 {
		return nil
	}
	data, _, err := readAll(ctx, b, objs[len(objs)-1].Key)
	if err == nil && isStopper(data) {
		return ErrGoingBack
	}
	if store.IsNotFound(err) {
		err = nil
	}
	return err
}
