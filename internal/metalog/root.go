package metalog

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

const (
	rootFormat  = 1
	maxRootSize = 64 << 10
	// rootHistory is how many updates back a writer can still prove that its
	// own update landed.
	rootHistory = 16

	// MaxClockError is how far the local clock may be from the server's before
	// ServerTime trusts neither. S3 servers usually refuse requests that were
	// signed with a clock that is further off.
	MaxClockError = 15 * time.Minute
	// rootSettled is how long ROOT must have said something before all Logs know it,
	// for what cannot be undone. That is twice the longest time that any build in use
	// trusts a ROOT. The first ones did so for an hour, so this does not become less
	// with RootMaxAge.
	rootSettled = 2 * time.Hour
	// backwards is how much earlier an answer may seem than the one before it.
	// Not all servers behind one address have the same time.
	backwards = time.Minute
)

// Root is the entry point of a space.
type Root struct {
	// LogID names this log. It never changes; a space that was deleted and
	// created again has another one.
	LogID ID `json:"log_id"`
	// Rev counts updates.
	Rev uint64 `json:"rev"`
	// Updates are the nonces of the last updates, newest first. They make every
	// version unique and let a writer recognise its own.
	Updates []ID `json:"updates"`

	// Checkpoint is the newest checkpoint, nil before the first.
	Checkpoint *Checkpoint `json:"checkpoint,omitempty"`
	// LogFloor is the first segment that is sure to exist. Segments below it
	// may be deleted, but only TruncateGrace after ROOT said so. It is at least
	// 1 and at most Checkpoint.Seq: the log is never empty again once it has
	// segments, so a reader that is behind always sees a gap.
	LogFloor uint64 `json:"log_floor"`
	// LogFloorAt is when LogFloor was raised, in Unix milliseconds of the
	// server's clock, see StoredRoot.ServerTime. Only the machine that truncates
	// the log uses it, and only through StoredRoot.MayTruncate. The floor
	// must stay where it is for TruncateGrace after that: raising it more often
	// would start the wait again each time, and nothing would ever be deleted.
	LogFloorAt int64 `json:"log_floor_at,omitempty"`

	// GC is the garbage collection lease, nil if nobody holds it.
	GC *Lease `json:"gc,omitempty"`
}

// Checkpoint says where the namespace as of segment Seq is stored.
type Checkpoint struct {
	Seq   uint64   `json:"seq"`
	Nonce ID       `json:"nonce"` // of that segment, for Position
	Root  pack.Ref `json:"root"`  // top page, in a meta pack
}

// Lease is a claim that ends by itself.
type Lease struct {
	Owner ID `json:"owner"`
	// Epoch grows with every new owner, to tell a late one.
	Epoch uint64 `json:"epoch"`
	// Expires is in Unix milliseconds of the server's clock.
	Expires int64 `json:"expires"`
}

// StoredRoot is a Root with the ETag needed to replace it. The times are by the
// server's clock as it was reported, so they may be wrong or, if it did not say,
// zero.
type StoredRoot struct {
	Root
	ETag string
	// At is when the server answered with this version.
	At time.Time
	// Written is when this version was stored, or a moment later.
	Written time.Time
}

// ServerTime returns the server's time for decisions that delete something or
// end somebody's claim. local is the caller's clock now. It only has a veto: if
// the two are more than MaxClockError apart, one of them is wrong and nobody
// knows which, so the result is ErrClock. This is also so if r was read long ago:
// read ROOT for each decision. Do nothing after an error, and tell the user if it
// lasts, because the clock of the machine may have to be set.
func (r *StoredRoot) ServerTime(local time.Time) (time.Time, error) {
	switch {
	case r.At.IsZero():
		return time.Time{}, fmt.Errorf("%w: the server did not send its time", ErrClock)
	case r.At.Sub(local).Abs() > MaxClockError:
		return time.Time{}, fmt.Errorf("%w: the server said %v, the local clock says %v", ErrClock, r.At, local.UTC())
	case r.At.Before(r.Written.Add(-backwards)):
		return time.Time{}, fmt.Errorf("%w: the server said %v, but stored root at %v", ErrClock, r.At, r.Written)
	}
	return r.At, nil
}

// MayTruncate returns nil if the segments below r.LogFloor may be deleted.
// Otherwise it returns ErrTooEarly or ErrClock, and nothing may be deleted. A
// nil stays valid for this floor, however long the deletion takes.
//
// r is ROOT as just read, and local the caller's clock now. Two things must be
// true by the server's clock. LogFloorAt is TruncateGrace ago. And every Log has
// read ROOT again since it had this floor, which cannot be concluded from
// LogFloorAt: that was written into the update before it was sent, and the
// update may have landed much later. When ROOT was last written tells that, but
// each update for another reason hides it. So a caller that updates ROOT first,
// say to take the lease, should pass as earlier what it had read before, and one
// that keeps running the oldest version it has seen with this floor. earlier may
// be nil, and is ignored if it has another floor.
func (r *StoredRoot) MayTruncate(earlier *StoredRoot, local time.Time) error {
	now, err := r.ServerTime(local)
	if err != nil {
		return err
	}
	if at := time.UnixMilli(r.LogFloorAt).UTC(); now.Sub(at) < TruncateGrace {
		return fmt.Errorf("%w: the floor %d was set at %v, it is %v", ErrTooEarly, r.LogFloor, at, now)
	}
	seen := r.Written
	if e := earlier; e != nil && e.LogID == r.LogID && e.LogFloor == r.LogFloor && !e.Written.IsZero() &&
		(seen.IsZero() || e.Written.Before(seen)) {
		seen = e.Written
	}
	if seen.IsZero() {
		return fmt.Errorf("%w: the server did not say when it stored root", ErrClock)
	}
	if now.Sub(seen) < rootSettled {
		return fmt.Errorf("%w: the floor %d is only known to be in root since %v, it is %v", ErrTooEarly, r.LogFloor, seen, now)
	}
	return nil
}

// rootFile is the stored document. The checksum covers the format number and
// the exact bytes of Body. Every later format keeps these four fields as they are,
// so that a build can tell a newer ROOT, where it has to stop, from a damaged one.
type rootFile struct {
	Magic  string          `json:"magic"`
	Format int             `json:"format"`
	Sum    string          `json:"sha256"`
	Body   json.RawMessage `json:"body"`
}

const rootMagic = "open-spacefs root"

func rootSum(format int, body []byte) string {
	h := sha256.New()
	fmt.Fprintf(h, "%d\n", format)
	h.Write(body)
	return hex.EncodeToString(h.Sum(nil))
}

// EncodeRoot returns the stored form of r.
func EncodeRoot(r *Root) ([]byte, error) {
	if err := r.validate(); err != nil {
		return nil, err
	}
	body, err := json.Marshal(r)
	if err != nil {
		return nil, fmt.Errorf("metalog: encode root: %w", err)
	}
	return json.Marshal(rootFile{rootMagic, rootFormat, rootSum(rootFormat, body), body})
}

// DecodeRoot parses a stored ROOT. Like DecodeSegment it tells damage from a
// newer format. A field it does not know is a newer format too: rewriting ROOT
// without that field would lose it.
func DecodeRoot(b []byte) (*Root, error) {
	if len(b) > maxRootSize {
		return nil, fmt.Errorf("%w: root of %d bytes", ErrUnsupported, len(b))
	}
	var f rootFile
	if err := strictJSON(b, &f); err != nil {
		return nil, fmt.Errorf("%w: root: %v", ErrCorrupt, err)
	}
	// There is one spelling of a file, so any changed byte shows.
	if again, err := json.Marshal(f); err != nil || !bytes.Equal(again, b) {
		return nil, fmt.Errorf("%w: root is not in canonical form", ErrCorrupt)
	}
	if f.Magic != rootMagic || f.Sum != rootSum(f.Format, f.Body) {
		return nil, fmt.Errorf("%w: root checksum or magic mismatch", ErrCorrupt)
	}
	if f.Format != rootFormat {
		return nil, fmt.Errorf("%w: root format %d", ErrUnsupported, f.Format)
	}
	var r Root
	if err := strictJSON(f.Body, &r); err != nil {
		return nil, fmt.Errorf("%w: root: %v", ErrUnsupported, err)
	}
	if err := r.validate(); err != nil {
		if errors.Is(err, ErrUnsupported) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: root: %v", ErrCorrupt, err)
	}
	return &r, nil
}

func strictJSON(b []byte, v any) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	if _, err := d.Token(); err != io.EOF {
		return errors.New("data after the document")
	}
	return nil
}

func (r *Root) validate() error {
	if r.LogID.IsZero() || r.Rev == 0 || len(r.Updates) == 0 || len(r.Updates) > rootHistory || r.LogFloor == 0 {
		return fmt.Errorf("%w: root %+v", ErrInvalid, *r)
	}
	for i, id := range r.Updates {
		if id.IsZero() || slices.Contains(r.Updates[:i], id) {
			return fmt.Errorf("%w: root update %s", ErrInvalid, id)
		}
	}
	if c := r.Checkpoint; c != nil {
		if c.Seq == 0 || c.Nonce.IsZero() {
			return fmt.Errorf("%w: checkpoint at segment %d", ErrInvalid, c.Seq)
		}
		if err := checkRef(c.Root); err != nil {
			return err
		}
	}
	if r.LogFloor > 1 && (r.Checkpoint == nil || r.LogFloor > r.Checkpoint.Seq) {
		return fmt.Errorf("%w: log floor %d is not covered by a checkpoint", ErrInvalid, r.LogFloor)
	}
	if g := r.GC; g != nil && (g.Owner.IsZero() || g.Epoch == 0) {
		return fmt.Errorf("%w: gc lease %+v", ErrInvalid, *g)
	}
	return nil
}

// Prefix returns the key prefix of all v3 objects of a space. The space name
// must already be validated.
func Prefix(space string) string { return "spaces/" + space + "/v3/" }

// RootKey returns the key of ROOT.
func RootKey(space string) string { return Prefix(space) + "ROOT" }

// LogPrefix returns the prefix of all segment keys.
func LogPrefix(space string) string { return Prefix(space) + "log/" }

// SegmentKey returns the key of segment seq.
func SegmentKey(space string, seq uint64) string {
	return fmt.Sprintf("%s%016x", LogPrefix(space), seq)
}

// LoadRoot reads ROOT. It returns ErrNoLog if there is none.
func LoadRoot(ctx context.Context, b store.Backend, space string) (*StoredRoot, error) {
	var at store.ServerTime
	data, info, err := readObject(store.WithServerTime(ctx, &at), b, RootKey(space), maxRootSize)
	if store.IsNotFound(err) {
		return nil, fmt.Errorf("%w: %s", ErrNoLog, space)
	}
	if err != nil {
		return nil, err
	}
	r, err := DecodeRoot(data)
	if err != nil {
		return nil, err
	}
	return &StoredRoot{Root: *r, ETag: info.ETag, At: at.Time(), Written: info.ModTime}, nil
}

// CreateRoot starts the log of a space, or returns the ROOT that is there.
func CreateRoot(ctx context.Context, b store.Backend, space string) (*StoredRoot, error) {
	r := &Root{LogID: NewID(), Rev: 1, Updates: []ID{NewID()}, LogFloor: 1}
	body, err := EncodeRoot(r)
	if err != nil {
		return nil, err
	}
	etag, at, open, err := putDecided(ctx, rootRetry, func(ctx context.Context) (string, error) {
		return b.PutIfAbsent(ctx, RootKey(space), body)
	})
	if store.IsPreconditionFailed(err) { // ours or another's, either will do
		return LoadRoot(ctx, b, space)
	}
	if err != nil {
		return nil, unsure(open, fmt.Errorf("metalog: create root: %w", err))
	}
	return &StoredRoot{Root: *r, ETag: etag, At: at, Written: at}, nil
}

// UpdateRoot replaces the ROOT cur by what change makes of it. LogID, Rev and
// Updates are managed here. If another update came first it returns
// ErrRootChanged: load ROOT and decide again. Who raises LogFloor must set
// LogFloorAt to cur.ServerTime, at least TruncateGrace after the old one. If it
// returns ErrOutcomeUnknown the update may have landed; it can no longer land
// once ROOT has changed.
//
// The result may be newer than the caller's own update, if another writer built
// on it already.
func UpdateRoot(ctx context.Context, b store.Backend, space string, cur *StoredRoot, change func(*Root) error) (*StoredRoot, error) {
	next := cur.Root
	if c := cur.Checkpoint; c != nil { // change must not write through to cur
		cc := *c
		next.Checkpoint = &cc
	}
	if g := cur.GC; g != nil {
		gg := *g
		next.GC = &gg
	}
	if err := change(&next); err != nil {
		return nil, err
	}
	next.LogID, next.Rev = cur.LogID, cur.Rev+1
	mine := NewID()
	next.Updates = append([]ID{mine}, cur.Updates[:min(len(cur.Updates), rootHistory-1)]...)
	if old, c := cur.Checkpoint, next.Checkpoint; next.LogFloor < cur.LogFloor ||
		old != nil && (c == nil || c.Seq < old.Seq) {
		return nil, fmt.Errorf("%w: root update moves the log floor or checkpoint back", ErrInvalid)
	}
	if next.LogFloor == cur.LogFloor {
		if next.LogFloorAt != cur.LogFloorAt {
			return nil, fmt.Errorf("%w: root update changes the time of an old log floor", ErrInvalid)
		}
	} else if at := time.UnixMilli(next.LogFloorAt); next.LogFloorAt <= 0 ||
		cur.LogFloorAt > 0 && at.Sub(time.UnixMilli(cur.LogFloorAt)) < TruncateGrace {
		return nil, fmt.Errorf("%w: log floor raised at %v, the last time was %v; wait %v in between",
			ErrInvalid, at, time.UnixMilli(cur.LogFloorAt), TruncateGrace)
	} else if cur.At.IsZero() {
		return nil, fmt.Errorf("%w: log floor raised without the server's time", ErrClock)
	} else if at.Sub(cur.At).Abs() > MaxClockError {
		// Too early would let segments be deleted too soon, too late never.
		return nil, fmt.Errorf("%w: log floor raised at %v, but the server said %v", ErrInvalid, at.UTC(), cur.At)
	}
	body, err := EncodeRoot(&next)
	if err != nil {
		return nil, err
	}
	etag, at, open, err := putDecided(ctx, rootRetry, func(ctx context.Context) (string, error) {
		return b.PutIfMatch(ctx, RootKey(space), body, cur.ETag)
	})
	if err == nil {
		return &StoredRoot{Root: next, ETag: etag, At: at, Written: at}, nil
	}
	if !store.IsPreconditionFailed(err) {
		return nil, unsure(open, fmt.Errorf("metalog: update root: %w", err))
	}
	// Someone's version is in the way. No version ever repeats, so ours is in
	// its history or will never land.
	now, err := LoadRoot(ctx, b, space)
	if err != nil {
		return nil, fmt.Errorf("%w: update root: read back: %w", ErrOutcomeUnknown, err)
	}
	if now.LogID == cur.LogID && slices.Contains(now.Updates, mine) {
		return now, nil
	}
	if now.LogID == cur.LogID && now.Rev >= next.Rev+rootHistory {
		return nil, fmt.Errorf("%w: update root: %d updates since", ErrOutcomeUnknown, now.Rev-cur.Rev)
	}
	return nil, fmt.Errorf("%w: revision %d, expected %d", ErrRootChanged, now.Rev, cur.Rev)
}

// retry bounds how long a conditional PUT is repeated.
type retry struct {
	attempts    int
	first, most time.Duration // delays between attempts
	timeout     time.Duration // of one request
}

// About two minutes in all, plus the time the requests take.
var defaultRetry = retry{attempts: 12, first: 250 * time.Millisecond, most: 20 * time.Second, timeout: time.Minute}

// rootRetry is changed by tests only.
var rootRetry = defaultRetry

// wait sleeps before attempt n+1. It returns false if there is none.
func (r retry) wait(ctx context.Context, n int) bool {
	if n >= r.attempts {
		return false
	}
	d := r.most
	if n < 16 {
		d = min(d, r.first<<(n-1))
	}
	return sleep(ctx, jitter(d)) == nil
}

func (r retry) limit(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, r.timeout)
}

// putDecided repeats the same conditional PUT until its outcome is known: nil,
// ErrPreconditionFailed (the object in the way may be the caller's own) or a
// refusal. open says that an attempt may still land although err is not nil. at
// is the server's time of the last answer, or zero.
func putDecided(ctx context.Context, r retry, put func(context.Context) (string, error)) (etag string, at time.Time, open bool, err error) {
	for n := 1; ; n++ {
		pctx, cancel := r.limit(ctx)
		var date store.ServerTime
		etag, err = put(store.WithServerTime(pctx, &date))
		at = date.Time()
		cancel()
		switch {
		case err == nil || store.IsPreconditionFailed(err):
			return etag, at, open, err
		case errors.Is(err, store.ErrAmbiguousWrite):
			open = true
		case !store.IsTransient(err):
			return "", at, open, err
		}
		if !r.wait(ctx, n) {
			return "", at, open, err
		}
	}
}

// unsure marks err as leaving the outcome open.
func unsure(open bool, err error) error {
	if !open || errors.Is(err, ErrOutcomeUnknown) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrOutcomeUnknown, err)
}

func jitter(d time.Duration) time.Duration {
	return d/2 + rand.N(d/2+1)
}

func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

var errNoRoom = errors.New("metalog: no room for this object now")

// readObject reads a whole object of at most limit bytes. An answer that breaks
// off is an ordinary error, so that it is not taken for a damaged object.
func readObject(ctx context.Context, b store.Backend, key string, limit int64) ([]byte, store.ObjectInfo, error) {
	return readObjectIf(ctx, b, key, limit, func(int64) bool { return true })
}

// readObjectIf is readObject, but returns errNoRoom instead of reading the body
// if room refuses its size.
func readObjectIf(ctx context.Context, b store.Backend, key string, limit int64, room func(size int64) bool) ([]byte, store.ObjectInfo, error) {
	rc, info, err := b.GetWithInfo(ctx, key, 0, 0)
	if err != nil {
		return nil, info, fmt.Errorf("metalog: read %s: %w", key, err)
	}
	defer rc.Close()
	if info.Size > limit {
		return nil, info, fmt.Errorf("%w: %s has %d bytes", ErrUnsupported, key, info.Size)
	}
	if !room(info.Size) {
		return nil, info, errNoRoom
	}
	data := make([]byte, info.Size)
	if _, err := io.ReadFull(rc, data); err != nil {
		return nil, info, fmt.Errorf("metalog: read %s: %w", key, err)
	}
	return data, info, nil
}
