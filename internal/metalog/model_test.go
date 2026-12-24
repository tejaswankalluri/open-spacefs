package metalog

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

var modelRounds = flag.Int("rounds", 6, "random worlds for TestModel")

// actor is a machine with a local queue, as T6-09 will be: every request is
// noted in wal before it is submitted and leaves it once its outcome is known.
type actor struct {
	t    *testing.T
	b    store.Backend
	name string
	r    *rand.Rand
	m    *machine
	disk *MemState // an older copy of the state, for restarts

	stream  ID
	n       uint64
	wal     []Request
	tickets []*Ticket         // of wal, same order
	latest  map[uint64]uint64 // versions this machine wrote on top of what it saw

	acked    map[TxnID]Result
	rejected map[TxnID]error
	sent     map[TxnID][]Op
	restarts int
}

func (a *actor) start(st *MemState) {
	a.m = openMachine(a.t, a.b, a.name, st, func(l *Log) { l.retry.attempts = 4 })
	a.stream, a.n = NewID(), 0
	a.tickets = make([]*Ticket, len(a.wal))
	for i := range a.wal {
		a.wal[i].Resubmit = true
	}
	a.collect()
}

// crash drops everything but the wal and a state that may be old.
func (a *actor) crash() {
	a.restarts++
	a.m.kill()
	a.collect() // outcomes that were delivered in time
	st := a.m.st
	if a.disk != nil && a.r.IntN(2) == 0 {
		st = a.disk
	}
	a.start(st.Clone())
}

func (a *actor) submit(ops ...Op) {
	a.n++
	req := Request{ID: TxnID{a.stream, a.n}, Ops: ops}
	a.wal = append(a.wal, req)
	a.sent[req.ID] = ops
	if a.wal[0].ID.Stream != a.stream { // an old stream has to be finished first
		a.tickets = append(a.tickets, nil)
		return
	}
	// Something older may have failed this moment. The Log has to notice.
	a.tickets = append(a.tickets, a.m.l.Submit(req))
}

// collect takes finished requests off the wal.
func (a *actor) collect() {
	var wal []Request
	var tickets []*Ticket
	for i, x := range a.tickets {
		req := a.wal[i]
		if x == nil {
			wal, tickets = append(wal, req), append(tickets, x)
			continue
		}
		select {
		case <-x.done:
		default:
			wal, tickets = append(wal, req), append(tickets, x)
			continue
		}
		var rej *RejectError
		switch {
		case x.err == nil:
			if old, ok := a.acked[req.ID]; ok && old.Seq != x.res.Seq {
				a.t.Errorf("transaction %s reported at %d and %d", req.ID, old.Seq, x.res.Seq)
			}
			a.acked[req.ID] = x.res
		case errors.As(x.err, &rej):
			if errors.Is(x.err, ErrDiverged) || errors.Is(x.err, ErrInvalid) {
				a.t.Errorf("transaction %s: %v", req.ID, x.err)
			}
			a.rejected[req.ID] = x.err
		case errors.Is(x.err, ErrTxnSettled):
			a.t.Errorf("transaction %s: %v", req.ID, x.err)
			a.rejected[req.ID] = x.err
		default: // unknown, or not sent: stays in the wal
			req.Resubmit = errors.Is(x.err, ErrOutcomeUnknown) || req.Resubmit
			wal = append(wal, req)
			tickets = append(tickets, nil)
		}
	}
	// What failed goes in again, in order.
	a.wal, a.tickets = wal, tickets
	for i := range tickets {
		if tickets[i] == nil && wal[i].ID.Stream == wal[0].ID.Stream {
			a.tickets[i] = a.m.l.Submit(wal[i])
		}
	}
	if len(a.wal) == 0 {
		a.m.l.Settled(a.stream, a.n+1)
	}
}

// act does something random to what this machine sees now, which may be old.
func (a *actor) act() {
	r := a.r
	var all []*Inode
	shown := map[uint64]uint64{} // versions in the state
	a.m.st.mu.RLock()
	for _, n := range a.m.st.l.inodes {
		all = append(all, n)
		shown[n.Ino] = n.Ver
	}
	a.m.st.mu.RUnlock()
	slices.SortFunc(all, func(x, y *Inode) int { return int(x.Ino>>1) - int(y.Ino>>1) })
	pick := func(types ...FileType) *Inode {
		var fit []*Inode
		for _, n := range all {
			if slices.Contains(types, n.Type) {
				fit = append(fit, n)
			}
		}
		if len(fit) == 0 {
			return nil
		}
		c := *fit[r.IntN(len(fit))]
		if v, ok := a.latest[c.Ino]; ok && r.IntN(3) > 0 { // built on its own open edit
			c.Ver = v
		}
		return &c
	}
	dir := pick(TypeDir).Ino
	name := fmt.Sprintf("n%d", r.IntN(6))
	body := func() string { return fmt.Sprintf("%s-%d", a.name, r.Uint64()) }
	file, any := pick(TypeFile), pick(TypeFile, TypeDir, TypeSymlink)
	switch k := r.IntN(12); {
	case k < 2 || file == nil:
		f := newFile(dir, name, body())
		a.latest[f.Inode.Ino] = f.Inode.Ver
		ops := []Op{f}
		if r.IntN(2) == 0 {
			w := edit(&f.Inode, body())
			a.latest[f.Inode.Ino] = w.Ver
			ops = append(ops, w)
		}
		a.submit(ops...)
	case k < 3:
		d := newDir(dir, name)
		a.submit(d)
		a.submit(newFile(d.Inode.Ino, name, body()))
	case k < 7:
		w := edit(file, body())
		a.latest[file.Ino] = w.Ver
		a.submit(w)
	case k < 8 && any.Ino != RootIno:
		a.submit(&Remove{Ino: any.Ino, Seen: any.Ver})
	case k < 9:
		a.submit(&Remove{Ino: file.Ino, Seen: file.Ver})
	case k < 10 && any.Ino != RootIno:
		op := &Rename{Ino: any.Ino, Seen: any.Ver, SeenInLog: any.Ver == shown[any.Ino], Parent: dir, Name: name, ParentName: "moved"}
		a.submit(op)
	case k < 11: // the way editors save
		tmp := newFile(file.Parent, "tmp"+name, body())
		a.submit(tmp, &Rename{
			Ino: tmp.Inode.Ino, Seen: tmp.Inode.Ver, Parent: file.Parent, Name: file.Name, ParentName: "saved",
			Replace: file.Ino, ReplaceSeen: file.Ver,
		})
	default:
		a.submit(&SetAttr{Ino: any.Ino, Seen: any.Ver, SeenInLog: any.Ver == shown[any.Ino], Mode: ptr(uint32(r.IntN(MaxMode)))})
	}
}

// TestModel lets machines do random things to one space over a backend that
// lies, with crashes, and then checks the log and every state against what the
// machines were told.
func TestModel(t *testing.T) {
	for i := range *modelRounds {
		seed := rand.Uint64()
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Logf("seed %d (concurrency makes runs differ anyway)", seed)
			runModel(t, seed, 5, 150)
		})
	}
}

func runModel(t *testing.T, seed uint64, machines, steps int) {
	mem := newSpace(t)
	b := &faulty{
		Backend: mem, conflict: 5, lostBefore: 5, lostAfter: 8, late: 8, repeated: 5, lateBy: 5 * time.Millisecond,
		putDelay: func() time.Duration { return rand.N(300 * time.Microsecond) },
		getDelay: func() time.Duration { return rand.N(200 * time.Microsecond) },
	}
	actors := make([]*actor, machines)
	var wg sync.WaitGroup
	for i := range actors {
		a := &actor{
			t: t, b: b, name: fmt.Sprintf("m%d", i), r: rand.New(rand.NewPCG(seed, uint64(i))),
			latest: map[uint64]uint64{}, acked: map[TxnID]Result{}, rejected: map[TxnID]error{}, sent: map[TxnID][]Op{},
		}
		actors[i] = a
		a.start(NewMemState())
		wg.Go(func() {
			for range steps {
				switch k := a.r.IntN(100); {
				case k < 3:
					a.crash()
				case k < 6:
					a.disk = a.m.st.Clone()
				case k < 15:
					_ = a.m.l.CatchUp(context.Background()) // errors show again later
				case k < 30:
					time.Sleep(time.Duration(a.r.IntN(1500)) * time.Microsecond)
				}
				a.act()
				a.collect()
			}
			for end := time.Now().Add(30 * time.Second); len(a.wal) > 0; a.collect() {
				if time.Now().After(end) {
					t.Errorf("%s: %d requests never settled", a.name, len(a.wal))
					return
				}
				time.Sleep(200 * time.Microsecond)
			}
		})
	}
	wg.Wait()
	b.late_.Wait()

	inLog := txnSeqs(t, mem)
	final := replay(t, mem)
	diverted, crashes, commits := 0, 0, len(readLog(t, mem))
	sent := map[TxnID]bool{}
	for _, a := range actors {
		a.m.sync()
		if a.m.st.Digest() != final.Digest() {
			t.Errorf("%s has another state than a replay of the log", a.name)
		}
		crashes += a.restarts
		for id := range a.sent {
			sent[id] = true
			res, acked := a.acked[id]
			_, rejected := a.rejected[id]
			seq, there := inLog[id]
			if acked == rejected || acked != there || acked && res.Seq != seq {
				t.Errorf("%s: transaction %s: acknowledged %v at %d, rejected %v, in the log %v at %d", a.name, id, acked, res.Seq, rejected, there, seq)
			}
			for _, e := range res.Effects {
				if e.Diverted {
					diverted++
				}
			}
		}
	}
	for id := range inLog {
		if !sent[id] {
			t.Errorf("transaction %s was never sent", id)
		}
	}

	// Edits and creates of one stream landed before everything with a higher N,
	// so nothing overtook what it may build on. Other changes can be refused, and
	// if the answer to the PUT of that batch is lost, they are judged again later.
	last := map[ID]uint64{}
	ops := map[TxnID][]Op{}
	for _, a := range actors {
		maps.Copy(ops, a.sent)
	}
	for _, s := range readLog(t, mem) {
		for _, x := range s.Txns {
			refusable := slices.ContainsFunc(ops[x.ID], func(op Op) bool {
				switch op.(type) {
				case *Create, *Write:
					return false
				}
				return true
			})
			if x.ID.N <= last[x.ID.Stream] {
				if refusable {
					continue
				}
				t.Errorf("transaction %s is behind number %d", x.ID, last[x.ID.Stream])
			}
			last[x.ID.Stream] = x.ID.N
		}
	}

	// Every version that got in is still there, unless someone who had seen it
	// replaced or deleted it.
	written, gone := map[uint64]string{}, map[uint64]bool{}
	for _, a := range actors {
		for id, ops := range a.sent {
			if _, ok := inLog[id]; !ok {
				continue
			}
			for _, op := range ops {
				switch op := op.(type) {
				case *Create:
					if op.Inode.Type == TypeFile {
						written[op.Inode.Ver] = text(&op.Inode)
					}
				case *Write:
					written[op.Ver] = text(&Inode{Content: op.Content})
					gone[op.Base] = true
				case *Remove:
					gone[op.Seen] = true
				case *Rename:
					gone[op.ReplaceSeen] = true
				}
			}
		}
	}
	for _, n := range final.l.inodes {
		n = final.l.full(n.Ino)
		if want, ok := written[n.Ver]; ok {
			if text(n) != want {
				t.Errorf("version %d holds %q, written was %q", n.Ver, text(n), want)
			}
			delete(written, n.Ver)
		} else if n.Type == TypeFile {
			t.Errorf("version %d was never written", n.Ver)
		}
	}
	for v, content := range written {
		if !gone[v] {
			t.Errorf("version %d (%s) was lost", v, content)
		}
	}
	checkTree(t, final)
	t.Logf("%d transactions in %d segments, %d diverted effects, %d crashes, %d inodes left",
		len(inLog), commits, diverted, crashes, len(final.l.inodes))
}

// checkTree checks that every inode hangs in the tree and the indexes agree.
func checkTree(t *testing.T, st *MemState) {
	t.Helper()
	counts := map[uint64]int64{}
	for ino, n := range st.l.inodes {
		if ino == RootIno {
			continue
		}
		counts[n.Parent]++
		if p := st.l.inodes[n.Parent]; p == nil || p.Type != TypeDir || st.l.names[childKey{n.Parent, n.Name}] != ino {
			t.Errorf("inode %d (%s) is not in its directory", ino, n.Name)
			continue
		}
		steps := 0
		for at := n; at.Ino != RootIno; at = st.l.inodes[at.Parent] {
			if steps++; steps > len(st.l.inodes) {
				t.Fatalf("inode %d is in a cycle", ino)
			}
		}
	}
	if len(st.l.names) != len(st.l.inodes)-1 {
		t.Errorf("%d names for %d inodes", len(st.l.names), len(st.l.inodes))
	}
	for ino, n := range st.l.inodes {
		c := st.l.contents[ino]
		if (n.Type == TypeFile) != (c != nil) || c != nil && c.Size != n.Content.Size || len(n.Content.Chunks) > 0 {
			t.Errorf("inode %d of type %d has content %+v, %+v", ino, n.Type, n.Content, c)
		}
		if n.Origin != 0 && st.l.copies[copyKey{n.Origin, n.Ver}] != ino {
			t.Errorf("copy %d is not in the index", ino)
		}
	}
	for ino, n := range st.l.counts {
		if counts[ino] != n {
			t.Errorf("directory %d counts %d entries, has %d", ino, n, counts[ino])
		}
	}
}

// TestWriters: many writers at once, each acknowledged file is there once.
func TestWriters(t *testing.T) {
	for name, b := range map[string]*faulty{
		"clean": {},
		"faulty": {
			conflict: 5, lostBefore: 5, lostAfter: 10, late: 10, repeated: 5, lateBy: 4 * time.Millisecond,
			putDelay: func() time.Duration { return rand.N(400 * time.Microsecond) },
			getDelay: func() time.Duration { return rand.N(400 * time.Microsecond) },
		},
	} {
		t.Run(name, func(t *testing.T) {
			mem := newSpace(t)
			b.Backend = mem
			const writers, callers, each = 10, 5, 10
			var wg sync.WaitGroup
			var mu sync.Mutex
			acked := map[TxnID]uint64{}
			ms := make([]*machine, writers)
			for w := range ms {
				ms[w] = newMachine(t, b, fmt.Sprint("h", w), func(l *Log) { l.retry.attempts = 1000 })
				for c := range callers {
					stream := NewID()
					wg.Go(func() {
						for i := range each {
							id := TxnID{stream, uint64(i)}
							r, err := ms[w].l.Commit(context.Background(), Request{ID: id, Ops: []Op{newFile(RootIno, fmt.Sprintf("%d-%d-%d", w, c, i), "x")}})
							if err != nil || r.Duplicate || r.Effects[0].Diverted {
								t.Errorf("%+v, %v", r, err)
							}
							mu.Lock()
							acked[id] = r.Seq
							mu.Unlock()
						}
					})
				}
			}
			wg.Wait()
			b.late_.Wait()
			got := txnSeqs(t, mem)
			if len(got) != len(acked) || len(acked) != writers*callers*each {
				t.Errorf("%d in the log, %d acknowledged", len(got), len(acked))
			}
			for id, seq := range acked {
				if got[id] != seq {
					t.Errorf("%s: at %d, reported at %d", id, got[id], seq)
				}
			}
			final := replay(t, mem)
			if len(final.l.inodes) != 1+writers*callers*each {
				t.Errorf("%d inodes", len(final.l.inodes))
			}
			for w, m := range ms {
				m.sync()
				if m.st.Digest() != final.Digest() {
					t.Errorf("writer %d differs", w)
				}
			}
		})
	}
}
