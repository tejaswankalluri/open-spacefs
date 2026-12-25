package ingest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// TestUnreadableModel is one machine that is started by different builds. Each
// cannot read some records of the WAL, goes on working all the same, and dies. Now
// and then the WAL is salvaged, with or without loss. In the end comes a build
// that can read everything. Then
//
//   - every line that was written is in the log or still in the WAL, unless the
//     user saw it and removed or replaced the file, or the salvage lost it
//   - no file has a content that nobody ever saved
//   - no inode number was used twice, neither in the log nor by two transactions
//   - no file got its changes in another order than they were made in
//   - nothing is left in the WAL, unless the salvage lost something
//
// Second copies are allowed.
func TestUnreadableModel(t *testing.T) {
	t.Parallel()
	eachSeed(t, *modelRuns, func(t *testing.T, seed uint64) {
		x := &unreadModel{t: t, r: rand.New(rand.NewPCG(seed, 3)), contents: map[string]bool{"": true}, tokens: map[string]bool{}, bad: map[uint64]bool{}, lossy: seed%3 == 0}
		x.run(seed)
	})
}

type unreadModel struct {
	t   *testing.T
	r   *rand.Rand
	b   *netStore
	m   *machine
	log journal

	contents map[string]bool // of any file at any time
	tokens   map[string]bool // lines, false once one may be gone
	lines    int
	mode     uint32
	bad      map[uint64]bool // records that the running build cannot read
	lossy    bool            // a salvage loses records
	lost     bool            // one did
}

func (x *unreadModel) fail(format string, args ...any) {
	x.t.Helper()
	x.log.print(x.t)
	x.t.Fatalf(format, args...)
}

func (x *unreadModel) run(seed uint64) {
	r := x.r
	x.b = newStore(x.t)
	x.b.nsdb = *modelNsdb || seed%10 == 1
	x.b.latency = time.Duration(r.IntN(1500)) * time.Millisecond
	x.m = newMachine(x.t, x.b, func(c *Config) { c.MaxAge = 3 * time.Second; c.InlineBytes = 1 + int64(seed%4)*1500 })
	defer func() { x.m.stop() }()
	onlyOneTxn(x.t, x.m.mem, func(s string) { x.log.add("  %s", s) })
	for i := range 150 {
		if r.IntN(6) == 0 {
			x.m.mem.flaky.Store(r.Int32N(2) * r.Int32N(80))
		}
		x.step(i)
		if r.IntN(12) == 0 {
			x.reboot(r.IntN(4) > 0)
		}
	}
	x.reboot(false)
	x.b.down.Store(false)
	for i := range 3 { // the log learns with a commit that a stream is over, and says so with the next
		x.m.save(root, fmt.Sprint("last", i), nil)
		time.Sleep(time.Minute)
	}
	// With poor luck there are a dozen commits that wait for each other and for credit.
	for i := 0; i < 5 && x.m.in.Stats().Pending > x.m.in.Stats().Parked; i++ {
		time.Sleep(time.Minute)
	}
	x.check()
}

// step does what a user could do. The names are looked up again if a number changes on
// the way, like in the drive.
func (x *unreadModel) step(i int) {
	in := []string{"", "", "", "", "dir", "dir", "dir2", "dir2", "dir2"}[x.r.IntN(9)]
	k := x.r.IntN(24)
	name, name2 := string("abcd"[x.r.IntN(4)]), string("abcd"[x.r.IntN(4)])
	check(x.t, x.m.call(func(ctx context.Context) error {
		dir := uint64(root)
		if in != "" {
			s, err := x.m.in.Lookup(ctx, root, in)
			if errors.Is(err, ErrNumbers) {
				return err
			} else if err == nil {
				dir = s.Ino
			} else {
				in = ""
			}
		}
		if err := x.do(ctx, i, k, dir, in, name, name2); errors.Is(err, ErrNumbers) {
			return err
		}
		return nil
	}))
}

func (x *unreadModel) do(ctx context.Context, i, k int, dir uint64, in, name, name2 string) error {
	m, r := x.m, x.r
	old, ino, ok, err := x.read(ctx, dir, name)
	if err != nil {
		return err
	}
	var what string
	switch {
	case k < 7 && (ok || ino == 0):
		var f *File
		what = "append"
		if ok {
			f, err = m.in.Open(ctx, ino)
		} else {
			f, err = m.in.Create(ctx, dir, name, 0, 1)
		}
		if err == nil {
			what, err = x.put(f, old)
		}
	case k < 9 && ok:
		var f *File
		if f, err = m.in.Open(ctx, ino); err == nil {
			if err = f.Truncate(bg, 0, 1); err == nil {
				x.removed(old)
				what, err = x.put(f, "")
				what = "anew, " + what
			} else {
				_ = f.Close()
			}
		}
	case k < 13: // an editor
		if _, tmp, _, err := x.read(ctx, dir, "tmp"); err != nil || tmp != 0 || ino != 0 && !ok {
			return err
		}
		var f *File
		if f, err = m.in.Create(ctx, dir, "tmp", 0, 1); err == nil {
			if what, err = x.put(f, ""); err == nil {
				x.removed(old)
				err = m.call(func(ctx context.Context) error { // the number of dir can be another one by now
					dir := uint64(root)
					if in != "" {
						s, err := m.in.Lookup(ctx, root, in)
						if err != nil {
							return err
						}
						dir = s.Ino
					}
					return m.in.Rename(ctx, dir, "tmp", dir, name)
				})
			}
			what = "editor, " + what
		}
	case k < 15 && ok && name != name2:
		what = "rename to " + name2
		over, ino2, ok2, err2 := x.read(ctx, dir, name2)
		if err2 != nil || ino2 != 0 && !ok2 {
			return err2
		}
		x.removed(over)
		err = m.in.Rename(ctx, dir, name, dir, name2)
	case k < 16 && ok:
		what = "remove"
		x.removed(old)
		err = m.in.Remove(ctx, dir, name, false)
	case k < 18 && ino != 0 && x.mode < 0o777:
		x.mode++
		what = fmt.Sprintf("chmod %o", x.mode)
		mode := x.mode
		err = m.in.SetAttr(ctx, ino, &mode, nil)
	case k < 19:
		what, name = "mkdir", "dir"
		_, err = m.in.Mkdir(ctx, root, "dir", 0, 1)
	case k == 19:
		what, name = "rename to dir2", "dir"
		err = m.in.Rename(ctx, root, "dir", root, "dir2")
	default:
		time.Sleep(time.Duration(r.IntN(3000)) * time.Millisecond)
		x.b.down.Store(r.IntN(4) == 0)
		return nil
	}
	x.log.add("%d %s/%s (%d): %s: %v", i, in, name, ino, what, err)
	return err
}

// put appends a line and closes f.
func (x *unreadModel) put(f *File, old string) (string, error) {
	x.lines++
	s := fmt.Sprintf("<%d %s>\n", x.lines, strings.Repeat("z", x.r.IntN(1500)))
	x.contents[old+s] = true
	_, err := f.WriteAt(bg, []byte(s), int64(len(old)), 1)
	x.tokens[s] = err == nil
	_ = f.Close()
	return fmt.Sprintf("line %d after %d bytes", x.lines, len(old)), err
}

// removed notes that the user has seen s and does not need it any more.
func (x *unreadModel) removed(s string) {
	for _, l := range strings.SplitAfter(s, "\n") {
		if l != "" {
			x.tokens[l] = false
		}
	}
}

// read returns ErrNumbers or no error.
func (x *unreadModel) read(ctx context.Context, dir uint64, name string) (data string, ino uint64, ok bool, err error) {
	s, err := x.m.in.Lookup(ctx, dir, name)
	if errors.Is(err, ErrNumbers) {
		return "", 0, false, err
	} else if err != nil {
		return "", 0, false, nil
	}
	if s.Type != metalog.TypeFile {
		return "", s.Ino, false, nil
	}
	f, err := x.m.in.Open(ctx, s.Ino)
	if errors.Is(err, ErrNumbers) {
		return "", 0, false, err
	} else if err != nil {
		return "", s.Ino, false, nil
	}
	defer f.Close()
	if n := f.Stat().Size; n > 0 {
		if _, _, _, err := f.ReadAt(make([]byte, n), 0); errors.Is(err, errRecord) {
			return "", s.Ino, false, nil
		}
	}
	data = string(x.m.readFile(f))
	if !x.contents[data] {
		x.fail("the user sees a content of %s that nobody ever saved: %.200q", name, data)
	}
	return data, s.Ino, true, nil
}

// reboot starts another build. If all is not set, it can read everything.
func (x *unreadModel) reboot(some bool) {
	m, r := x.m, x.r
	power := false
	if r.IntN(2) == 0 && !m.gate.isDead() {
		power = m.in.Sync(bg) == nil && r.IntN(2) == 0
	}
	m.crash()
	if power {
		m.mem.losePower(r)
	}
	flip := func(seq uint64, d byte) {
		if rec := m.mem.recs[seq]; rec != nil {
			rec.data[0] += d
		}
	}
	for _, seq := range slices.Sorted(maps.Keys(x.bad)) {
		if !some || r.IntN(2) == 0 {
			flip(seq, 255)
			delete(x.bad, seq)
			x.log.add("  %d can be read again", seq)
		}
	}
	if r.IntN(6) == 0 {
		x.salvage()
	}
	if some {
		only := recordTypes[r.IntN(len(recordTypes))]
		for _, rec := range m.mem.Live() {
			if x.bad[rec.Seq] || only != nil && !slices.Contains(only, rec.Type) {
				continue
			}
			if r.IntN(12) == 0 || (rec.Type == recDone || only != nil) && r.IntN(4) == 0 {
				x.bad[rec.Seq] = true
				flip(rec.Seq, 1)
				x.log.add("  %d of type %d cannot be read", rec.Seq, rec.Type)
			}
		}
	}
	for _, rec := range m.mem.Live() {
		id, other := parseIDs(rec.Header)
		x.log.add("    has %d type %d id %d %d", rec.Seq, rec.Type, id, other)
	}
	m.mem.flaky.Store(r.Int32N(2) * r.Int32N(60))
	for {
		err := m.start(&gate{})
		x.log.add("restart, power loss %v: %v", power, err)
		if err == nil {
			break
		}
		if !errors.Is(err, errDisk) && !errors.Is(err, context.DeadlineExceeded) {
			x.fail("start: %v", err)
		}
		m.crash()
		m.mem.flaky.Store(r.Int32N(2) * r.Int32N(60))
	}
	if !some || r.IntN(3) > 0 {
		m.mem.flaky.Store(0)
	}
}

var recordTypes = [][]uint16{nil, nil, nil, {recDone}, {recIntent}, {recDone, recIntent}, {recBase, recNext, recCreate}, {recRename, recRemove, recAttr}, {recData, recTruncate}, {recStream}}

// salvage copies the WAL record by record into a new one, as wal.Salvage does.
func (x *unreadModel) salvage() {
	r, from, to := x.r, x.m.mem, newMemWAL()
	for _, rec := range from.Live() { // see Adopt
		if x.bad[rec.Seq] && rec.Type == recDone {
			from.recs[rec.Seq].data[0]--
			delete(x.bad, rec.Seq)
		}
	}
	s := Salvaged{ID: from.id, Seqs: map[uint64]uint64{}}
	to.last = uint64(r.IntN(2)) * from.last / 2 // so that some numbers mean something in both
	to.maxBytes, to.maxRecords, to.maxPayload = from.maxBytes, from.maxRecords, from.maxPayload
	bad := map[uint64]bool{}
	doneLost := r.IntN(2) == 0
	for _, rec := range from.Live() {
		data := from.recs[rec.Seq].data
		// What Adopt noted is lost if both of these are.
		safe := doneLost && rec.Type == recLost || !doneLost && rec.Type == recDone
		if x.lossy && !safe && r.IntN(25) == 0 {
			x.lost = true
			switch r.IntN(4) {
			case 0:
				s.Gone = append(s.Gone, rec)
			case 1:
				s.Gone = append(s.Gone, wal.Record{Location: rec.Location, Header: wal.Header{}})
			case 2:
				s.Missing = append(s.Missing, wal.SeqRange{First: rec.Seq, Last: rec.Seq})
			default: // it had been moved to the end of the log
				s.Missing = append(s.Missing, wal.SeqRange{First: from.last + 1, Last: from.last + 1})
			}
			x.log.add("  %d of type %d is lost", rec.Seq, rec.Type)
			for l := range x.tokens {
				if strings.Contains(string(data), l) {
					x.tokens[l] = false
				}
			}
			continue
		}
		loc, err := to.Append(bg, rec.Header, data)
		check(x.t, err)
		s.Seqs[rec.Seq] = loc.Seq
		if x.bad[rec.Seq] {
			bad[loc.Seq] = true
		}
	}
	for _, z := range from.zombies {
		if from.recs[z.Seq] == nil {
			s.Gone = append(s.Gone, z.Record)
		}
	}
	n, err := Adopt(bg, to, s)
	check(x.t, err)
	if n > 0 && !x.lossy {
		x.fail("%d inodes are said to miss something", n)
	}
	x.log.add("  salvaged: %v, %d inodes miss something", s.Seqs, n)
	to.set(func() { to.onAppend = from.onAppend })
	x.m.wal, x.m.mem, x.bad = to, to, bad
}

func (x *unreadModel) check() {
	m := x.m
	synctest.Wait()
	for _, e := range m.takeEvents() {
		x.log.add("event %+v", e)
	}
	left := ""
	for _, rec := range m.mem.Live() {
		left += string(m.mem.recs[rec.Seq].data)
	}
	st := m.in.Stats()
	if !x.lost && (st.Pending > 0 || st.Parked > 0 || len(m.mem.Live()) > 4) {
		x.fail("left: %+v %+v", st, m.mem.Live())
	}
	if st.Pending > st.Parked {
		x.fail("does not go on: %+v", st)
	}
	_, files := logFiles(x.t, x.b)
	all := ""
	for path, data := range files {
		if !x.contents[string(data)] {
			x.fail("%s has a content that nobody ever saved: %.200q", path, data)
		}
		all += string(data)
	}
	for l, needed := range x.tokens {
		if needed && !strings.Contains(all, l) && !strings.Contains(left, l) {
			x.fail("lost: %.10q", l)
		}
	}
	// A mode that comes again is of a commit that was sent as a new one, see rule 3 in
	// the package doc.
	modes, had := map[uint64]uint32{}, map[string]bool{}
	for _, s := range segments(x.t, x.b) {
		for _, txn := range s.Txns {
			for _, rec := range txn.Records {
				if a, ok := rec.(*metalog.AttrRecord); ok && a.Mode != nil {
					id := fmt.Sprint(a.Ino, " ", *a.Mode)
					again := had[id]
					if had[id] = true; *a.Mode < modes[a.Ino] && !again {
						x.fail("inode %d got mode %o after %o", a.Ino, *a.Mode, modes[a.Ino])
					}
					modes[a.Ino] = *a.Mode
				}
			}
		}
	}
}
