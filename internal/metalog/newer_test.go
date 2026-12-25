package metalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// The tests in this file play the repair of T6-D7 as far as the builds of today
// have to do with it: it raises the format of ROOT, waits for repairWait by the
// clock of the server, and lists the log.
const repairWait = 2 * RootMaxAge

func newerRoot(t testing.TB, format int, body string) []byte {
	t.Helper()
	return must[[]byte](t)(json.Marshal(rootFile{rootMagic, format, rootSum(format, []byte(body)), json.RawMessage(body)}))
}

// TestRootOuterFields: these bytes are frozen for every format there will ever be.
// If this test fails, builds that are in use take a newer drive for a damaged one,
// or the other way round.
func TestRootOuterFields(t *testing.T) {
	const later = `{"magic":"open-spacefs root","format":2,` +
		`"sha256":"95d9c89ac7afc16f0300cf788f0121c2a4325506022f146081d86943bf7052b5",` +
		`"body":{"freeze":{"run":"x"}}}`
	if got := string(newerRoot(t, 2, `{"freeze":{"run":"x"}}`)); got != later {
		t.Errorf("format 2 is\n%s, want\n%s", got, later)
	}
	_, err := DecodeRoot([]byte(later))
	wantErr(t, err, ErrUnsupported)
	for what, change := range map[string][2]string{
		"another magic":     {"open-spacefs root", "open-spacefs Root"},
		"another format":    {`"format":2`, `"format":3`},
		"format as text":    {`"format":2`, `"format":"2"`},
		"a changed sum":     {`"sha256":"9`, `"sha256":"0`},
		"a changed body":    {`"run":"x"`, `"run":"y"`},
		"another order":     {`{"magic":"open-spacefs root","format":2,`, `{"format":2,"magic":"open-spacefs root",`},
		"a field more":      {`"body"`, `"x":1,"body"`},
		"space":             {`"format":2`, `"format": 2`},
		"something behind":  {`"x"}}}`, `"x"}}} {}`},
		"no body":           {`,"body":{"freeze":{"run":"x"}}`, ``},
		"capital in a name": {`"format"`, `"Format"`},
	} {
		b := strings.Replace(later, change[0], change[1], 1)
		if b == later {
			t.Fatalf("%s: nothing was changed", what)
		}
		if _, err := DecodeRoot([]byte(b)); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v", what, err)
		}
	}
}

// TestNewerRootSpelling: the body of a newer format has to be spelled as json.Marshal
// does it. That is no virtue, but builds in use demand it, so it is as frozen as the
// outer fields. The checksum is right in all cases.
func TestNewerRootSpelling(t *testing.T) {
	file := func(body string) []byte {
		return fmt.Appendf(nil, `{"magic":"open-spacefs root","format":2,"sha256":"%s","body":%s}`, rootSum(2, []byte(body)), body)
	}
	for body, want := range map[string]error{
		`{"host":"a\u003cb"}`:       ErrUnsupported,
		`{"host":"a<b"}`:            ErrCorrupt,
		`{"host":"a\u003eb"}`:       ErrUnsupported,
		`{"host":"a>b"}`:            ErrCorrupt,
		`{"host":"a\u0026b"}`:       ErrUnsupported,
		`{"host":"a&b"}`:            ErrCorrupt,
		`{"host":"a\u2028b"}`:       ErrUnsupported,
		"{\"host\":\"a\u2028b\"}":   ErrCorrupt,
		`{"host":"a\u2029b"}`:       ErrUnsupported,
		"{\"host\":\"a\u2029b\"}":   ErrCorrupt,
		`{"host":"ü","n":[1,2.50]}`: ErrUnsupported,
		`{"host": "a"}`:             ErrCorrupt,
		`{"host":"a","n":[1, 2]}`:   ErrCorrupt,
		"{\n\"host\":\"a\"}":        ErrCorrupt,
		` {}`:                       ErrCorrupt,
		`{} `:                       ErrCorrupt,
		`{}`:                        ErrUnsupported,
	} {
		if _, err := DecodeRoot(file(body)); !errors.Is(err, want) {
			t.Errorf("%q: %v, want %v", body, err, want)
		}
	}
	if _, err := DecodeRoot(append(file(`{}`), '\n')); !errors.Is(err, ErrCorrupt) {
		t.Errorf("a newline at the end: %v", err)
	}
}

// TestRootMaxAgeOnlyFalls: a repair waits for what this build promises.
func TestRootMaxAgeOnlyFalls(t *testing.T) {
	if RootMaxAge > 10*time.Minute || RootMaxAge < 2*time.Minute {
		t.Errorf("RootMaxAge is %v: more breaks the promise to later builds, and less than twice what the clocks of servers differ is no use", RootMaxAge)
	}
	b := newSpace(t)
	cfg := Config{Backend: b, Space: testSpace, State: NewMemState(), RootMaxAge: RootMaxAge + 1}
	if _, err := Open(t.Context(), cfg); err == nil {
		t.Error("a Log may trust ROOT for longer")
	}
	cfg.RootMaxAge = -1
	if _, err := Open(t.Context(), cfg); err == nil {
		t.Error("a Log may trust ROOT for a negative time")
	}
	f := &flaky{Backend: b}
	clock := &testClock{}
	cfg.Backend, cfg.RootMaxAge = f, time.Second
	l := must[*Log](t)(open(t.Context(), cfg, func(l *Log) { l.clock = clock.now }))
	defer l.Close(t.Context())
	check(t, l.CatchUp(t.Context()))
	f.roots.Store(0)
	clock.off.Add(int64(2 * time.Second))
	check(t, l.CatchUp(t.Context()))
	if n := f.roots.Load(); n != 1 {
		t.Errorf("ROOT was read %d times, want 1", n)
	}
}

// TestNewerRoot: whatever a later build writes into the body, this one says that
// it is too old, from every way in, and changes nothing.
func TestNewerRoot(t *testing.T) {
	ctx := t.Context()
	good := must[[]byte](t)(json.Marshal(&Root{LogID: NewID(), Rev: 1, Updates: []ID{NewID()}, LogFloor: 1}))
	for name, stone := range map[string][]byte{
		"format 2":            newerRoot(t, 2, `{"freeze":{}}`),
		"the body of today":   newerRoot(t, 2, string(good)),
		"format 3, no object": newerRoot(t, 3, `[1,"x",null]`),
		"null":                newerRoot(t, 4, `null`),
		"below the removed":   newerRoot(t, RootFormatRemoved-1, `{}`),
		"above the removed":   newerRoot(t, RootFormatRemoved+1, `{}`),
		"the highest":         newerRoot(t, math.MaxInt32, `{}`),
		"a new field":         newerRoot(t, rootFormat, strings.TrimSuffix(string(good), "}")+`,"x":1}`),
		"larger than allowed": newerRoot(t, 2, `"`+strings.Repeat("x", maxRootSize)+`"`),
	} {
		t.Run(name, func(t *testing.T) {
			b := newSpace(t)
			m := newMachine(t, b, "A")
			m.do(newFile(RootIno, "f", "x"))
			old := must[*StoredRoot](t)(LoadRoot(ctx, b, testSpace))
			must[string](t)(b.PutIfMatch(ctx, RootKey(testSpace), stone, old.ETag))
			before := objects(t, b)

			_, err := LoadRoot(ctx, b, testSpace)
			wantErr(t, err, ErrUnsupported)
			_, err = CreateRoot(ctx, b, testSpace)
			wantErr(t, err, ErrUnsupported)
			_, err = UpdateRoot(ctx, b, testSpace, old, func(r *Root) error { r.GC = &Lease{Owner: NewID(), Epoch: 1}; return nil })
			wantErr(t, err, ErrUnsupported)
			_, err = Open(ctx, Config{Backend: b, Space: testSpace, State: NewMemState()})
			wantErr(t, err, ErrUnsupported)
			_, err = Open(ctx, Config{Backend: b, Space: testSpace, State: m.st})
			wantErr(t, err, ErrUnsupported)
			m.l.rootAt = stamp{}
			_, err = m.l.HasNew(ctx)
			wantErr(t, err, ErrUnsupported)
			wantErr(t, m.l.CatchUp(ctx), ErrUnsupported)
			_, err = m.try(newFile(RootIno, "g", "x"))
			wantErr(t, err, ErrUnsupported)
			if errors.Is(err, ErrOutcomeUnknown) {
				t.Errorf("nothing was sent, but %v", err)
			}
			if !maps.Equal(before, objects(t, b)) {
				t.Error("something was changed")
			}
			if m.child(RootIno, "f") == 0 {
				t.Error("what was known cannot be read any more")
			}
		})
	}
}

// objects returns the ETag of each object.
func objects(t testing.TB, b store.Backend) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, o := range must[[]store.ObjectInfo](t)(b.List(context.Background(), "")) {
		out[o.Key] = o.ETag
	}
	return out
}

// freezeWorld is a space whose ROOT a later build raises at some moment.
type freezeWorld struct {
	t    testing.TB
	mem  *store.Memory
	days *calendar

	mu     sync.Mutex // guards the rest
	old    []byte     // ROOT before
	stone  []byte     // ROOT after
	raised time.Time
	// listing is what the repair finds: all transactions, and all objects.
	listing map[TxnID]bool
	objects map[string]string
	gone    map[TxnID]bool // were in a segment that the store lost or damaged
	done    []TxnID        // reported as done
	savers  []*saver
}

func newFreezeWorld(t testing.TB) *freezeWorld {
	x := &freezeWorld{t: t, mem: newSpace(t), gone: map[TxnID]bool{}}
	x.days = newCalendar(x.mem)
	return x
}

// raise is the first step of a repair.
func (x *freezeWorld) raise() {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.stone != nil {
		return
	}
	x.old, _, _ = readObject(context.Background(), x.mem, RootKey(testSpace), maxRootSize)
	x.stone = newerRoot(x.t, 2, `{"freeze":{}}`)
	x.put(x.stone)
	x.raised = x.days.now().wall
}

func (x *freezeWorld) put(root []byte) {
	if err := x.mem.Put(context.Background(), RootKey(testSpace), strings.NewReader(string(root)), int64(len(root))); err != nil {
		x.t.Error(err)
	}
}

// pass moves the clock of the server on, and that of all machines. When the wait
// is over the repair lists the log, also if a machine is asleep right then.
func (x *freezeWorld) pass(d time.Duration) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.stone != nil && x.listing == nil {
		if left := x.raised.Add(repairWait).Sub(x.days.now().wall); left <= d {
			x.days.pass(max(left, 0))
			d -= max(left, 0)
			x.list()
		}
	}
	x.days.pass(d)
}

func (x *freezeWorld) list() {
	x.listing, x.objects = map[TxnID]bool{}, objects(x.t, x.mem)
	for key := range x.objects {
		for _, id := range x.txns(key) {
			x.listing[id] = true
		}
	}
	for _, id := range x.done {
		x.saved(id)
	}
}

// txns returns what is in the segment key, readable by itself or not at all.
func (x *freezeWorld) txns(key string) (ids []TxnID) {
	seq, err := parseSeq(strings.TrimPrefix(key, LogPrefix(testSpace)))
	if err != nil {
		return nil
	}
	data, _, err := readObject(context.Background(), x.mem, key, maxObject)
	if err != nil {
		x.t.Error(err)
	}
	if seg, err := DecodeSegment(data, seq); err == nil {
		for _, txn := range seg.Txns {
			ids = append(ids, txn.ID)
		}
	}
	return ids
}

func (x *freezeWorld) saved(id TxnID) {
	if !x.listing[id] && !x.gone[id] {
		x.t.Errorf("%s was reported as done, but the listing does not have it", id)
	}
}

// report notes that somebody was told that id is done.
func (x *freezeWorld) report(id TxnID) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.done = append(x.done, id)
	if x.listing != nil {
		x.saved(id)
	}
}

// lose has the store lose segments, or damage them.
func (x *freezeWorld) lose(damage bool, seqs ...uint64) {
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, seq := range seqs {
		key := SegmentKey(testSpace, seq)
		for _, id := range x.txns(key) {
			x.gone[id] = true
		}
		var err error
		if damage {
			err = x.mem.Put(context.Background(), key, strings.NewReader("?"), 1)
		} else {
			err = x.mem.Delete(context.Background(), key)
		}
		if err != nil {
			x.t.Error(err)
		}
	}
}

// saver is a machine with a write log: what is saved there stays until the Log
// says what became of it.
type saver struct {
	*machine
	x     *freezeWorld
	name  string
	n     int
	wal   []Request
	state State // of the Log; st or a wrapper of it
	tune  func(*Log)

	net *net
	// missed is what its clocks have not noticed: the wall clock, and the one that
	// goes on in sleep.
	missed [2]atomic.Int64
	good   int // for TestFreezeRandom: 1 the wall clock, 2 the other one, 0 none for sure
}

// net is the way of one machine to the store.
type net struct {
	store.Backend
	s *saver
	// event is called before and after each request, and may let time pass. What it
	// returns after a PUT takes the place of the answer.
	event func(what string, after bool) error
}

func (n *net) do(what string, fn func()) error {
	if e := n.event; e != nil {
		if err := e(what, false); err != nil {
			return err
		}
		fn()
		return e(what, true)
	}
	fn()
	return nil
}

func kind(what, key string) string {
	if key == RootKey(testSpace) {
		return what + " root"
	}
	return what
}

func (n *net) GetWithInfo(ctx context.Context, key string, off, size int64) (rc io.ReadCloser, info store.ObjectInfo, err error) {
	_ = n.do(kind("get", key), func() { rc, info, err = n.Backend.GetWithInfo(ctx, key, off, size) })
	return rc, info, err
}

func (n *net) Stat(ctx context.Context, key string) (info store.ObjectInfo, err error) {
	_ = n.do("head", func() { info, err = n.Backend.Stat(ctx, key) })
	return info, err
}

func (n *net) ListAfter(ctx context.Context, prefix, after string, limit int) (objs []store.ObjectInfo, err error) {
	_ = n.do("list", func() { objs, err = n.Backend.ListAfter(ctx, prefix, after, limit) })
	return objs, err
}

func (n *net) PutIfAbsent(ctx context.Context, key string, body []byte) (etag string, err error) {
	if lost := n.do(kind("put", key), func() { etag, err = n.Backend.PutIfAbsent(ctx, key, body) }); lost != nil {
		return "", lost
	}
	return etag, err
}

func (s *saver) clock() stamp {
	now := s.x.days.now().wall
	return stamp{
		wall: now.Add(-time.Duration(s.missed[0].Load())),
		boot: now.Sub(startOfDays) - time.Duration(s.missed[1].Load()),
	}
}

var startOfDays = time.Now().Add(-time.Hour)

// sleep lets time pass that only the clocks named here notice.
func (s *saver) sleep(d time.Duration, wall, boot bool) {
	if !wall {
		s.missed[0].Add(int64(d))
	}
	if !boot {
		s.missed[1].Add(int64(d))
	}
	s.x.pass(d)
}

// honest reports whether one of its clocks has noticed all sleep so far. If each has
// missed another part, none may have seen how long it was in all.
func (s *saver) honest() bool { return s.missed[0].Load() == 0 || s.missed[1].Load() == 0 }

func (x *freezeWorld) join(name string) *saver {
	x.t.Helper()
	s := &saver{x: x, name: name}
	s.net = &net{Backend: x.mem, s: s}
	st := NewMemState()
	s.state = st
	s.machine = &machine{t: x.t, st: st, stream: NewID()}
	x.t.Cleanup(func() { s.stop() })
	check(x.t, s.start())
	x.savers = append(x.savers, s)
	return s
}

// start opens the Log, as a new process does. It does not know what became of the
// requests in the write log.
func (s *saver) start() error {
	l, err := open(context.Background(), Config{Backend: s.net, Space: testSpace, Host: s.name, State: s.state}, func(l *Log) {
		l.retry, l.clock = fastRetry, s.clock
		if s.tune != nil {
			s.tune(l)
		}
	})
	if err != nil {
		return err
	}
	s.l = l
	for i := range s.wal {
		s.wal[i].Resubmit = true
	}
	return nil
}

func (s *saver) stop() {
	if s.l != nil {
		s.kill()
		s.l = nil
	}
}

// save writes a new file into the write log, and uploads what is there.
func (s *saver) save() error {
	s.n++
	s.wal = append(s.wal, Request{ID: s.id(), Ops: []Op{newFile(RootIno, fmt.Sprintf("%s%d", s.name, s.n), "x")}})
	return s.upload()
}

func (s *saver) upload() error {
	for s.l != nil && len(s.wal) > 0 {
		req := s.wal[0]
		_, err := s.l.Commit(context.Background(), req)
		var rej *RejectError
		if errors.As(err, &rej) {
			s.t.Errorf("%s: %s was refused: %v", s.name, req.ID, err)
			return err
		}
		if err != nil {
			s.wal[0].Resubmit = req.Resubmit || errors.Is(err, ErrOutcomeUnknown)
			return err
		}
		s.x.report(req.ID)
		s.wal = s.wal[1:]
	}
	return nil
}

// use is what a machine does in some minutes. It returns the last error.
func (s *saver) use() (err error) {
	if s.l == nil {
		return s.start()
	}
	_, err1 := s.l.HasNew(context.Background())
	err2 := s.l.CatchUp(context.Background())
	return errors.Join(err1, err2, s.save())
}

// stopped fails the test unless s says from every way in that its build is too old.
// Then it is started again.
func (s *saver) stopped(restart bool) {
	s.t.Helper()
	if s.l != nil {
		_, err := s.l.HasNew(s.t.Context())
		wantErr(s.t, err, ErrUnsupported)
		wantErr(s.t, s.l.CatchUp(s.t.Context()), ErrUnsupported)
		wantErr(s.t, s.save(), ErrUnsupported)
	}
	if !restart {
		return
	}
	s.stop()
	pos := must[Position](s.t)(position(s.state))
	wantErr(s.t, s.start(), ErrUnsupported)
	if now := must[Position](s.t)(position(s.state)); now != pos {
		s.t.Errorf("%s: a start moved the state from %d to %d", s.name, pos.Seq, now.Seq)
	}
}

func position(st State) (pos Position, err error) {
	err = st.View(context.Background(), func(v View) (err error) { pos, err = v.Position(); return err })
	return pos, err
}

// end is what must hold when all machines have met the new ROOT, or have come back
// from wherever they were. At most stray segments may be later than the listing. If
// whole, nothing was lost before, and the drive goes on when the old ROOT is back.
func (x *freezeWorld) end(stray int, whole bool) {
	t := x.t
	t.Helper()
	x.pass(repairWait)
	for i := range 3 {
		for _, s := range x.savers {
			s.net.event = nil
			s.stopped(i == 1)
		}
		x.pass(72 * time.Hour)
	}
	now := objects(t, x.mem)
	for key, etag := range x.objects {
		if now[key] != etag {
			t.Errorf("%s was changed or deleted", key)
		}
	}
	if n := len(now) - len(x.objects); n > stray {
		t.Errorf("%d segments were added after the listing, want at most %d", n, stray)
	}
	if root, _, err := readObject(t.Context(), x.mem, RootKey(testSpace), maxRootSize); err != nil || string(root) != string(x.stone) {
		t.Errorf("ROOT was changed: %s, %v", root, err)
	}
	if !whole {
		return
	}
	x.mu.Lock()
	x.put(x.old)
	x.stone, x.listing = nil, nil
	x.mu.Unlock()
	x.pass(time.Hour)
	for _, s := range x.savers {
		check(t, s.start())
		check(t, s.upload())
	}
	for _, s := range x.savers {
		check(t, s.l.CatchUp(t.Context()))
	}
	seqs, want := txnSeqs(t, x.mem), replay(t, x.mem).Digest()
	for _, s := range x.savers {
		for n := 1; n <= s.n; n++ {
			if s.child(RootIno, fmt.Sprintf("%s%d", s.name, n)) == 0 {
				t.Errorf("%s%d is missing", s.name, n)
			}
			if seqs[TxnID{s.stream, uint64(n)}] == 0 {
				t.Errorf("transaction %d of %s is missing", n, s.name)
			}
		}
		if s.st.Digest() != want {
			t.Errorf("%s has another state than the log", s.name)
		}
	}
}

// badSegment is one that no state accepts.
func (x *freezeWorld) badSegment(after Position) {
	x.t.Helper()
	n := newFile(12345, "nowhere", "")
	seg := &Segment{
		Header: Header{Seq: after.Seq + 1, Created: 1, Writer: NewID(), Nonce: NewID(), Prev: after.Nonce},
		Txns:   []Txn{{ID: TxnID{NewID(), 1}, Records: []Record{&CreateRecord{Inode: n.Inode}}}},
	}
	must[string](x.t)(x.mem.PutIfAbsent(x.t.Context(), SegmentKey(testSpace, seg.Seq), must[[]byte](x.t)(seg.Encode())))
}

// lax is a state whose index is damaged, so that it takes a segment that no other
// takes. It stands for the machine that made the log unreadable, and for one that
// knows too little to notice.
type lax struct{ *MemState }

func (s lax) Apply(ctx context.Context, seg *Segment) error {
	if err := s.MemState.Apply(ctx, seg); err == nil || !errors.Is(err, ErrDiverged) {
		return err
	}
	return s.MemState.Apply(ctx, &Segment{Header: seg.Header})
}

// TestFreeze has a repair meet a machine in every position that it can be in. No
// commit is reported as done that the repair would not find, and later nothing of
// the drive changes.
func TestFreeze(t *testing.T) {
	unsup := func(t testing.TB, err error) { t.Helper(); wantErr(t, err, ErrUnsupported) }
	// steady is a drive that is used all the time. For the first minutes nobody has
	// noticed, which is allowed.
	steady := func(x *freezeWorld, s *saver, want error) {
		x.raise()
		for range 3 {
			x.pass(3 * time.Minute)
			if err := s.use(); !errors.Is(err, want) {
				x.t.Errorf("before it reads ROOT again: %v, want %v", err, want)
			}
		}
		x.pass(time.Minute)
		unsup(x.t, s.use())
	}
	type row struct {
		play  func(*freezeWorld, *saver)
		stray int
		hurt  bool // something was lost before, so the drive cannot go on
	}
	rows := map[string]row{
		"in use": {play: func(x *freezeWorld, s *saver) { steady(x, s, nil) }},
		"idle":   {play: func(x *freezeWorld, s *saver) { x.raise(); x.pass(RootMaxAge) }},
		"two in use": {play: func(x *freezeWorld, s *saver) {
			o := x.join("o")
			x.raise()
			for range 4 {
				x.pass(150 * time.Second)
				_, _ = s.use(), o.use()
			}
		}},
		"not mounted": {play: func(x *freezeWorld, s *saver) {
			s.stop()
			x.raise()
			unsup(x.t, s.start())
		}},
		"new": {play: func(x *freezeWorld, s *saver) {
			x.raise()
			_, err := Open(x.t.Context(), Config{Backend: x.mem, Space: testSpace, State: NewMemState()})
			unsup(x.t, err)
		}},
		"behind": {play: func(x *freezeWorld, s *saver) {
			o := x.join("o")
			for range 9 {
				check(x.t, o.save())
			}
			x.raise()
			x.pass(RootMaxAge)
			unsup(x.t, s.use())
			if p := s.pos(); p.Seq != 2 {
				x.t.Errorf("went on to %d", p.Seq)
			}
		}},
		"stopped at a bad segment": {hurt: true, play: func(x *freezeWorld, s *saver) {
			x.badSegment(s.pos())
			steady(x, s, ErrDiverged)
		}},
		"past a bad segment": {hurt: true, play: func(x *freezeWorld, s *saver) {
			s.stop()
			s.state = lax{s.st}
			check(x.t, s.start())
			x.badSegment(s.pos())
			check(x.t, s.use())
			steady(x, s, nil)
		}},
		"ahead": {hurt: true, play: func(x *freezeWorld, s *saver) {
			o := x.join("o")
			check(x.t, o.use())
			for range 3 {
				check(x.t, s.save())
			}
			x.lose(false, 5, 6) // o has read 3
			check(x.t, o.save())
			steady(x, s, nil)
			unsup(x.t, o.use())
		}},
		"before a hole": {hurt: true, play: func(x *freezeWorld, s *saver) {
			o := x.join("o")
			for range 4 {
				check(x.t, o.save()) // 3 to 6
			}
			x.lose(false, 3, 4)
			x.raise()
			check(x.t, s.save()) // into the hole, which it cannot know
			unsup(x.t, s.save()) // now it shows, and the Log looks at ROOT at once
			x.pass(RootMaxAge)
			unsup(x.t, s.use())
		}},
		"at a hole that is known, with something damaged in it": {hurt: true, play: func(x *freezeWorld, s *saver) {
			o := x.join("o")
			for range 3 {
				check(x.t, o.save()) // 3 to 5
			}
			x.lose(false, 3)
			wantErr(x.t, s.save(), ErrGap)
			x.lose(true, 3) // which s has just sent
			steady(x, s, ErrCorrupt)
		}},
		"before a damaged one": {hurt: true, play: func(x *freezeWorld, s *saver) {
			check(x.t, x.join("o").save())
			x.lose(true, 3)
			steady(x, s, ErrCorrupt)
		}},
	}
	// The answer to a PUT is lost, and the machine tries again after the wait.
	for _, landed := range []bool{false, true} {
		for _, restart := range []bool{false, true} {
			rows[fmt.Sprintf("no answer, landed %v, restart %v", landed, restart)] = row{play: func(x *freezeWorld, s *saver) {
				s.net.event = func(what string, after bool) error {
					if what == "put" && after == landed {
						return lostErr()
					}
					return nil
				}
				wantErr(x.t, s.save(), ErrOutcomeUnknown)
				x.raise()
				s.net.event = nil
				if restart {
					s.stop()
					return
				}
				x.pass(RootMaxAge)
				err := s.save()
				unsup(x.t, err)
				wantErr(x.t, err, ErrOutcomeUnknown)
			}}
		}
	}
	// It sleeps for longer than the wait, with some of its clocks standing still.
	for clocks, on := range map[string][2]bool{
		"all clocks go on": {true, true}, "only the wall clock goes on": {true, false},
		"only the boot clock goes on": {false, true}, "all clocks stand still": {false, false},
	} {
		still := !on[0] && !on[1]
		stray := 0
		if still {
			stray = 1 // it has no way to know before it asks
		}
		// The second length puts the end of the sleep between the two halves of the
		// wait, where the listing does not have to miss anything yet.
		for _, d := range []time.Duration{72 * time.Hour, RootMaxAge + time.Second} {
			rows[fmt.Sprintf("asleep for %v, %s", d, clocks)] = row{stray: stray, play: func(x *freezeWorld, s *saver) {
				x.raise()
				s.sleep(d, on[0], on[1])
				err := s.save()
				unsup(x.t, err)
				if errors.Is(err, ErrOutcomeUnknown) != still {
					x.t.Errorf("sent %v, but %v", still, err)
				}
			}}
			for _, first := range []string{"HasNew", "CatchUp"} {
				rows[fmt.Sprintf("asleep for %v, %s, then %s", d, clocks, first)] = row{play: func(x *freezeWorld, s *saver) {
					x.raise()
					s.sleep(d, on[0], on[1])
					if first == "CatchUp" {
						unsup(x.t, s.l.CatchUp(x.t.Context()))
					} else {
						_, err := s.l.HasNew(x.t.Context())
						unsup(x.t, err)
					}
					// It knows now, so nothing is sent, although its clocks may say that the
					// ROOT it had before is new.
					err := s.save()
					unsup(x.t, err)
					if errors.Is(err, ErrOutcomeUnknown) {
						x.t.Errorf("sent something: %v", err)
					}
				}}
			}
			// Asleep in the middle of a request.
			for _, what := range []string{"put", "get", "list", "head", "get root"} {
				for _, after := range []bool{false, true} {
					name := fmt.Sprintf("asleep for %v, %s, %s after %v", d, clocks, what, after)
					rows[name] = row{stray: 1, play: func(x *freezeWorld, s *saver) {
						if what == "get root" || what == "list" { // or there is none
							x.pass(listMaxAge)
						}
						var once sync.Once
						s.net.event = func(w string, a bool) error {
							if w == what && a == after {
								once.Do(func() { x.raise(); s.sleep(d, on[0], on[1]) })
							}
							return nil
						}
						_ = s.use()
						if x.raised.IsZero() {
							x.t.Errorf("there was no %s", what)
						}
						// Whatever that was worth, the next one is not.
						unsup(x.t, s.save())
					}}
				}
			}
		}
	}
	for name, r := range rows {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			x := newFreezeWorld(t)
			s := x.join("s")
			check(t, s.use())
			check(t, s.use())
			r.play(x, s)
			x.end(r.stray, !r.hurt)
		})
	}
}

// TestFreezeWithoutServerTime shows the limit that the package doc admits. A store
// that does not tell the time, and a machine on which no clock moves: it reports a
// commit as done that the repair did not see. So a repair must not begin without
// the server's time.
func TestFreezeWithoutServerTime(t *testing.T) {
	x := newFreezeWorld(t)
	s := x.join("s")
	s.stop()
	s.net.Backend = &dates{x.mem, func(string, time.Time) time.Time { return time.Time{} }}
	check(t, s.start())
	check(t, s.save())
	x.raise()
	s.sleep(repairWait, false, false)
	id := TxnID{NewID(), 1}
	must[Result](t)(s.l.Commit(t.Context(), Request{ID: id, Ops: []Op{newFile(RootIno, "late", "x")}}))
	if x.listing == nil || x.listing[id] {
		t.Error("the listing has it: this test shows nothing")
	}
	// With one clock that moves it is over.
	s.sleep(RootMaxAge, false, true)
	wantErr(t, s.save(), ErrUnsupported)
}

// TestFreezeRandom does the same with several machines and everything at once:
// lost answers, sleep in and between requests, segments that get lost or damaged,
// and a repair that begins at any moment.
func TestFreezeRandom(t *testing.T) {
	var done, open, strays, lost atomic.Int64
	world := func(seed uint64) func(*testing.T) {
		return func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewPCG(seed, 7))
			x := newFreezeWorld(t)
			var (
				events sync.Mutex // one at a time, and none inside of another
				ready  atomic.Bool
				hurt   bool
			)
			names := []string{"a", "b", "c"}[:1+r.IntN(3)]
			quiet := r.IntN(2) == 0 // nothing happens while segments are read
			nap := func(s *saver) {
				d := []time.Duration{time.Minute, RootMaxAge - time.Second, RootMaxAge, repairWait, 72 * time.Hour}[r.IntN(5)]
				wall, boot := r.IntN(2) == 0, r.IntN(2) == 0
				s.sleep(d, wall || s.good == 1, boot || s.good == 2)
			}
			hit := func() {
				hurt = true
				end := uint64(0)
				for key := range objects(t, x.mem) {
					if seq, err := parseSeq(strings.TrimPrefix(key, LogPrefix(testSpace))); err == nil {
						end = max(end, seq)
					}
				}
				if end > 0 {
					seq := max(1, end-min(end-1, uint64(r.IntN(3))))
					if _, err := x.mem.Stat(context.Background(), SegmentKey(testSpace, seq)); err == nil {
						x.lose(r.IntN(3) == 0, seq)
					}
				}
			}
			event := func(s *saver) func(string, bool) error {
				return func(what string, after bool) error {
					if what == "put" && !after {
						// It has just looked at ROOT, by clocks that were right.
						x.mu.Lock()
						if quiet && s.honest() && !x.raised.IsZero() && x.days.now().wall.Sub(x.raised) >= RootMaxAge+time.Second {
							t.Errorf("%s sends a segment %v after ROOT was raised", s.name, x.days.now().wall.Sub(x.raised))
						}
						x.mu.Unlock()
					}
					if quiet && (what == "get" || what == "head") || !ready.Load() || !events.TryLock() {
						return nil
					}
					defer events.Unlock()
					switch r.IntN(12) {
					case 0:
						nap(s)
					case 1:
						if r.IntN(4) == 0 {
							x.raise()
						}
					case 2:
						if o := x.savers[r.IntN(len(x.savers))]; o != s {
							_ = o.upload()
						}
					case 3, 4:
						if what == "put" {
							return lostErr()
						}
					}
					return nil
				}
			}
			for _, name := range names {
				s := x.join(name)
				s.net.event, s.good = event(s), r.IntN(3)
			}
			damage := r.IntN(2) == 0
			ready.Store(true)
			step := func() {
				s := x.savers[r.IntN(len(x.savers))]
				switch n := r.IntN(20); {
				case n < 9:
					_ = s.save()
				case n < 12:
					if s.l != nil {
						_ = s.l.CatchUp(context.Background())
					}
				case n < 13:
					s.stop()
					_ = s.start()
				case n < 15:
					events.Lock()
					nap(s)
					events.Unlock()
				case n < 19:
					events.Lock()
					x.pass(time.Duration(r.IntN(240)) * time.Second)
					events.Unlock()
				case damage && x.listing == nil:
					events.Lock()
					hit()
					events.Unlock()
				}
			}
			for range 10 + r.IntN(30) {
				step()
			}
			events.Lock()
			x.raise()
			events.Unlock()
			for range 40 {
				step()
			}
			// Now everything that can still come comes.
			x.pass(repairWait)
			for _, s := range x.savers {
				s.net.event = nil
				_ = s.upload()
			}
			if x.t.Failed() {
				return
			}
			done.Add(int64(len(x.done)))
			for _, s := range x.savers {
				open.Add(int64(len(s.wal)))
			}
			strays.Add(int64(len(objects(t, x.mem)) - len(x.objects)))
			for _, id := range x.done {
				if x.gone[id] {
					lost.Add(1)
				}
			}
			x.end(math.MaxInt, !hurt)
		}
	}
	// In portions, as each world that waits for its turn takes memory.
	const portion = 500
	for from := 0; from < *modelRounds*25; from += portion {
		t.Run("from "+fmt.Sprint(from), func(t *testing.T) {
			for seed := from; seed < min(from+portion, *modelRounds*25); seed++ {
				t.Run(fmt.Sprint(seed), world(uint64(seed)))
			}
		})
	}
	t.Logf("%d commits done, %d of them lost by the store, %d still open, %d segments after the listing",
		done.Load(), lost.Load(), open.Load(), strays.Load())
}
