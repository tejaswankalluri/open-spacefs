package collector

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

var worlds = flag.Int("worlds", 1, "factor for the number of random histories")

// world is a drive with several machines, on which days pass in milliseconds. Only
// the clock of the server moves. Those of the machines stand still, as if each of
// them was a virtual machine that is paused all the time.
//
// Sweep only makes plans. The world carries them out, by the steps in the design of
// T6-13, and looks at each DELETE whether anybody could still need the pack.
type world struct {
	t     testing.TB
	r     *rand.Rand
	b     *store.Memory
	ahead time.Duration
	rules Rules

	h        *history
	machines []*machine
	builder  map[pack.Kind]*pack.Builder
	data     map[pack.Hash][]byte
	refs     []pack.Ref // of data chunks that were committed, wherever they are now
	inos     []uint64
	stored   map[pack.ID]time.Time // when a job uploaded it
	unnamed  map[pack.ID]time.Time // when the end of the log was lost that had its name
	owned    []owned               // packs of checkpoints that were in ROOT
	root     uint64                // checkpoint in ROOT
	floors   map[uint64]raising
	nested   bool // days pass while a machine is paused or sweeps
	noFaults bool
	late     []event

	n struct {
		sweeps, noPlan, retired, givenUp, barred, deleted, droppedDeleted, stuck, unusedLive int
		slow, restarts, refused, parked, pausedWriter, lateWriter, crashed, moved, paged     int
		during, changed, behind, lost, ahead, history                                        int
		gone, off, leased, lateDelete, latePut                                               int
		segments, below                                                                      int
		emptied, relocated, lostNames, lateFloors                                            int
	}
}

type owned struct {
	packs []pack.ID
	live  map[pack.ID]int64 // bytes of the pages in use
	until time.Time         // zero while it is in ROOT
}

type machine struct {
	w      *world
	name   string
	st     metalog.State
	log    *metalog.Log
	stream metalog.ID
	n      uint64
	until  time.Time // asleep or offline
	jobs   []*job

	dir   string // for the file of a Collector
	state int    // the generation of its namespace
	next  time.Time
}

func newWorld(t testing.TB, seed uint64, machines int) *world {
	t.Helper()
	w := &world{
		t: t, r: rand.New(rand.NewPCG(seed, 13)), b: store.NewMemory(), h: newHistory(), inos: []uint64{metalog.RootIno},
		builder: map[pack.Kind]*pack.Builder{}, data: map[pack.Hash][]byte{}, stored: map[pack.ID]time.Time{}, unnamed: map[pack.ID]time.Time{}, floors: map[uint64]raising{},
	}
	w.b.SetClock(w.now)
	for _, k := range []pack.Kind{pack.KindData, pack.KindMeta} {
		w.builder[k] = must[*pack.Builder](t)(pack.NewBuilder(k))
	}
	must[*metalog.StoredRoot](t)(metalog.CreateRoot(ctx, w.b, testSpace))
	for i := range machines {
		w.join(fmt.Sprint("m", i))
	}
	return w
}

func (w *world) join(name string) *machine {
	m := &machine{w: w, name: name}
	m.open()
	w.t.Cleanup(m.close)
	w.machines = append(w.machines, m)
	return m
}

// open gives the machine a new state.
func (m *machine) open() {
	m.stream, m.n = metalog.NewID(), 0
	m.load()
}

// load makes a state from the checkpoint, if the log does not begin at the start any
// more. Here that is the reference up to there; that both are the same is for the tests of
// package checkpoint.
func (m *machine) load() {
	if m.log != nil {
		m.close()
	}
	m.st = metalog.NewMemState()
	if root := m.w.storedRoot(); root.LogFloor > 1 {
		m.w.h.catchUp(m.w.t, m.w.b, m.w.now())
		check(m.w.t, m.st.Init(ctx, root.LogID))
		for _, s := range m.w.h.segs[:root.Checkpoint.Seq] {
			check(m.w.t, m.st.Apply(ctx, s))
		}
	}
	m.log = must[*metalog.Log](m.w.t)(metalog.Open(ctx, metalog.Config{Backend: m.w.b, Space: testSpace, Host: m.name, State: m.st}))
	check(m.w.t, m.log.CatchUp(ctx))
}

func (m *machine) close() {
	done, cancel := context.WithCancel(ctx)
	cancel()
	_ = m.log.Close(done)
}

func (w *world) now() time.Time { return time.Now().Add(w.ahead) }

func (w *world) store() checkpoint.Store { return checkpoint.Store{Backend: w.b, Space: testSpace} }

func (w *world) exists(id pack.ID) bool {
	_, err := w.b.Stat(ctx, pack.Key(testSpace, id))
	if err != nil && !store.IsNotFound(err) {
		w.t.Fatal(err)
	}
	return err == nil
}

// readable reports whether a reader who has this place gets the chunk, by the way
// the read path goes.
func (w *world) readable(ref pack.Ref) bool {
	for !w.exists(ref.Pack) {
		i := slices.IndexFunc(w.h.remaps, func(r *metalog.RemapRecord) bool { return r.From == ref.Pack && r.To.Hash == ref.Hash })
		if i < 0 {
			return false
		}
		ref = w.h.remaps[i].To
	}
	return true
}

func (m *machine) catchUp() {
	m.w.t.Helper()
	err := m.log.CatchUp(ctx)
	if errors.Is(err, metalog.ErrNeedCheckpoint) {
		m.w.n.below++
		m.load()
		return
	}
	check(m.w.t, err)
}

func (m *machine) commit(ops ...metalog.Op) (metalog.Result, error) {
	m.n++
	req := metalog.Request{ID: metalog.TxnID{Stream: m.stream, N: m.n}, Ops: ops}
	res, err := m.log.Commit(ctx, req)
	if errors.Is(err, metalog.ErrNeedCheckpoint) {
		m.w.n.below++
		m.load()
		res, err = m.log.Commit(ctx, req)
	}
	var rej *metalog.RejectError
	if err != nil && !errors.As(err, &rej) || errors.Is(err, metalog.ErrInvalid) {
		m.w.t.Fatalf("%s: %v", m.name, err)
	}
	for _, e := range res.Effects {
		if e.Ino != 0 && !slices.Contains(m.w.inos, e.Ino) {
			m.w.inos = append(m.w.inos, e.Ino)
		}
	}
	m.w.h.catchUp(m.w.t, m.w.b, m.w.now())
	return res, err
}

// see returns an inode as this machine knows it.
func (m *machine) see(ino uint64) (n *metalog.Inode, c metalog.Content) {
	check(m.w.t, m.st.View(ctx, func(v metalog.View) (err error) {
		if n, err = v.Inode(ino); err != nil || n == nil || n.Type != metalog.TypeFile {
			return err
		}
		p, err := v.Content(ino)
		if p != nil {
			c = *p
		}
		return err
	}))
	return n, c
}

func (m *machine) pick(typ metalog.FileType) *metalog.Inode {
	for range 30 {
		if n, _ := m.see(m.w.inos[m.w.r.IntN(len(m.w.inos))]); n != nil && n.Type == typ {
			return n
		}
	}
	if typ == metalog.TypeDir {
		n, _ := m.see(metalog.RootIno)
		return n
	}
	return nil
}

func (m *machine) live(id pack.ID) (ok bool) {
	check(m.w.t, m.st.View(ctx, func(v metalog.View) error {
		p, err := v.Pack(id)
		ok = p != nil && p.State == metalog.PackLive
		return err
	}))
	return ok
}

// job is a save, which may take weeks. It uploads its packs one after the other,
// announces them, and commits the content.
type job struct {
	m     *machine
	ino   uint64 // 0 for a new file
	base  uint64
	parts []part
	paged bool

	chunks  []metalog.Chunk
	content metalog.Content
	packs   []*upload
	stored  int // of packs
	told    bool
	pause   time.Duration // between two steps
	next    time.Time
	begun   time.Time // this attempt
}

// part is a chunk of the new content.
type part struct {
	hash pack.Hash
	ref  *pack.Ref // it is said to be here already
	old  bool      // the machine itself does not have the bytes
}

type upload struct {
	id   pack.ID
	kind pack.Kind
	body []byte
}

func (w *world) bytes() pack.Hash {
	b := make([]byte, 1+w.r.IntN(3000))
	for i := range b {
		b[i] = byte(w.r.Uint32())
	}
	h := pack.Sum(b)
	w.data[h] = b
	return h
}

// save begins to save a file. With days the upload takes about that long.
func (m *machine) save(days int) {
	w, r := m.w, m.w.r
	j := &job{m: m, paged: r.IntN(6) == 0}
	if n := m.pick(metalog.TypeFile); n != nil && r.IntN(4) > 0 {
		_, c := m.see(n.Ino)
		j.ino, j.base = n.Ino, n.Ver
		old := c.Chunks
		for _, p := range c.Pages {
			old = append(slices.Clone(old), w.h.pages[p.Ref.Hash]...)
		}
		if r.IntN(2) == 0 { // a change in a part of it
			for _, ch := range old {
				if ref, ok := ch.Ref(); ok && r.IntN(3) > 0 {
					j.parts = append(j.parts, part{ref.Hash, &ref, true})
				}
			}
		}
	}
	for range 1 + r.IntN(4) + 2*days {
		p := part{hash: w.bytes()}
		if len(w.refs) > 0 && r.IntN(4) == 0 { // the index says that this is stored, which may be long ago
			ref := w.refs[r.IntN(len(w.refs))]
			p = part{hash: ref.Hash, ref: &ref}
		}
		j.parts = append(j.parts, p)
	}
	if days > 0 {
		j.pause = time.Duration(days) * day / time.Duration(1+len(j.parts)/2)
		w.n.slow++
	}
	if !j.prepare(false) {
		return
	}
	m.jobs = append(m.jobs, j)
	j.step()
}

// prepare makes the packs. With again, some were refused, so all that is not live is
// stored anew, as ingest does. It returns false if an old part is gone.
func (j *job) prepare(again bool) bool {
	w := j.m.w
	j.chunks, j.packs, j.stored, j.told, j.begun = nil, nil, 0, false, w.now()
	b := w.builder[pack.KindData]
	seal := func(b *pack.Builder, kind pack.Kind) {
		if b.Count() > 0 {
			j.packs = append(j.packs, &upload{b.ID(), kind, slices.Clone(must[[]byte](w.t)(b.Seal()))})
			b.Reset()
		}
	}
	here := map[pack.Hash]pack.Ref{}
	for _, p := range j.parts {
		if p.ref != nil && (!again || j.m.live(p.ref.Pack)) {
			j.chunks = append(j.chunks, metalog.PackedChunk(*p.ref))
			continue
		}
		if p.old && !w.readable(*p.ref) {
			w.n.parked++ // gap A in the design
			return false
		}
		ref, ok := here[p.hash]
		if !ok {
			ref = must[pack.Ref](w.t)(b.Add(w.data[p.hash]))
			here[p.hash] = ref
		}
		j.chunks = append(j.chunks, metalog.PackedChunk(ref))
		if b.Count() >= 2 {
			seal(b, pack.KindData)
			clear(here)
		}
	}
	seal(b, pack.KindData)
	if w.r.IntN(8) == 0 {
		j.chunks = append(j.chunks, metalog.LegacyChunk(pack.Sum(fmt.Append(nil, w.r.Uint64())), 1000))
	}
	j.content = metalog.NewContent(j.chunks...)
	if j.paged {
		w.n.paged++
		b := w.builder[pack.KindMeta]
		var pages []metalog.Page
		for part := range slices.Chunk(j.chunks, 3) {
			for _, p := range must[[]metalog.EncodedPage](w.t)(metalog.SplitPages(part)) {
				ref, err := b.Add(p.Data)
				check(w.t, err)
				pages = append(pages, metalog.Page{Ref: ref, Len: p.Len})
				w.h.pages[ref.Hash] = slices.Clone(part)
			}
		}
		seal(b, pack.KindMeta)
		j.content = metalog.NewPagedContent(j.chunks, pages)
	}
	return true
}

// step goes on with a job as far as the time allows, and reports whether it is done.
func (j *job) step() bool {
	m, w := j.m, j.m.w
	for {
		if w.now().Before(j.next) || w.now().Before(m.until) {
			return false
		}
		if j.stored < len(j.packs) {
			p := j.packs[j.stored]
			check(w.t, w.b.Put(ctx, pack.Key(testSpace, p.id), bytes.NewReader(p.body), int64(len(p.body))))
			w.stored[p.id] = w.now()
			if w.r.IntN(15) == 0 { // it was sent twice, and once it takes weeks
				w.later(func() {
					w.n.latePut++
					check(w.t, w.b.Put(ctx, pack.Key(testSpace, p.id), bytes.NewReader(p.body), int64(len(p.body))))
				})
			}
			j.stored++
			if j.pause > 0 {
				j.next = w.now().Add(j.pause)
			}
			continue
		}
		if !j.told {
			for _, p := range j.packs {
				if _, err := m.commit(&metalog.AddPack{Pack: p.id, Size: int64(len(p.body)), Kind: p.kind}); err != nil {
					if !errors.Is(err, metalog.ErrPackExists) {
						w.t.Fatal(err)
					}
					w.n.refused++
					return j.again()
				}
			}
			j.told = true
			if w.r.IntN(12) == 0 { // the line breaks
				j.next = w.now().Add(time.Duration(w.r.IntN(50)) * time.Hour)
				continue
			}
		}
		var op metalog.Op = &metalog.Write{Ino: j.ino, Base: j.base, Ver: metalog.NewVersion(), Content: j.content, Parent: metalog.RootIno, Name: "f", ParentName: "p", Mode: 0o600}
		if j.ino == 0 {
			dir := m.pick(metalog.TypeDir)
			op = &metalog.Create{Inode: metalog.Inode{Ino: metalog.NewIno(), Parent: dir.Ino, Name: fmt.Sprint("n", w.r.IntN(40)), Type: metalog.TypeFile, Ver: metalog.NewVersion(), Content: j.content}, ParentName: "p"}
		}
		_, err := m.commit(op)
		if errors.Is(err, metalog.ErrPackNotLive) {
			return j.again()
		}
		if err == nil {
			for _, ch := range j.chunks {
				if ref, ok := ch.Ref(); ok {
					w.refs = append(w.refs, ref)
				}
			}
		}
		return true
	}
}

// again starts over after a refusal. A job that goes on without a long break must
// never have to because of packs that it stored itself (B3 of the review).
func (j *job) again() (done bool) {
	w := j.m.w
	w.n.restarts++
	if age := w.now().Sub(j.begun); age < 14*day {
		for _, p := range j.packs {
			if w.h.states[p.id] == metalog.PackBarred {
				w.t.Errorf("an upload that began %v ago has to start over", age)
			}
		}
	}
	return !j.prepare(true)
}

// edit does one random thing.
func (m *machine) edit() {
	w, r := m.w, m.w.r
	if r.IntN(3) > 0 {
		m.catchUp()
	}
	dir := m.pick(metalog.TypeDir)
	switch k := r.IntN(20); {
	case k < 9:
		m.save(0)
	case k < 10:
		m.save(1 + r.IntN(12))
	case k < 14:
		if n := m.pick(metalog.TypeFile); n != nil {
			_, _ = m.commit(&metalog.Remove{Ino: n.Ino, Seen: n.Ver})
		}
	case k < 15:
		_, _ = m.commit(&metalog.Create{Inode: metalog.Inode{Ino: metalog.NewIno(), Parent: dir.Ino, Name: fmt.Sprint("d", r.IntN(5)), Type: metalog.TypeDir}, ParentName: "p"})
	case k < 17:
		if n := m.pick(metalog.TypeFile); n != nil {
			_, _ = m.commit(&metalog.Rename{Ino: n.Ino, Seen: n.Ver, SeenInLog: true, Parent: dir.Ino, Name: fmt.Sprint("n", r.IntN(40)), ParentName: "p"})
		}
	case k < 18:
		m.until = w.now().Add(time.Duration(r.IntN(20*24)) * time.Hour)
	case k < 19:
		w.compact(m)
	default:
		m.checkpoint()
	}
}

// compact moves the chunks that are in use out of a pack, but not in all files, and in
// another order than Collector.compact.
func (w *world) compact(m *machine) {
	m.catchUp()
	used, _ := w.h.inUse(uint64(len(w.h.segs)), uint64(len(w.h.segs)))
	var ids []pack.ID
	for id := range used {
		if w.h.states[id] == metalog.PackLive {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return
	}
	from := slices.MinFunc(ids, comparePacks)
	b := w.builder[pack.KindData]
	to := map[pack.Hash]pack.Ref{}
	for _, c := range w.h.files {
		for _, ref := range w.h.refs(c) {
			if data := w.data[ref.Hash]; ref.Pack == from && data != nil {
				if _, ok := to[ref.Hash]; !ok {
					to[ref.Hash] = must[pack.Ref](w.t)(b.Add(data))
				}
			}
		}
	}
	if len(to) == 0 { // it has pages
		return
	}
	id, body := b.ID(), slices.Clone(must[[]byte](w.t)(b.Seal()))
	b.Reset()
	must[metalog.Result](w.t)(m.commit(&metalog.SetPackState{Pack: from, State: metalog.PackRetiring}))
	check(w.t, w.b.Put(ctx, pack.Key(testSpace, id), bytes.NewReader(body), int64(len(body))))
	ops := []metalog.Op{&metalog.AddPack{Pack: id, Size: int64(len(body)), Kind: pack.KindData}}
	for _, ref := range to {
		ops = append(ops, &metalog.RemapChunk{From: from, To: ref})
	}
	must[metalog.Result](w.t)(m.commit(ops...))
	for _, ino := range w.inos {
		n, c := m.see(ino)
		if n == nil || n.Type != metalog.TypeFile || len(c.Pages) > 0 || w.r.IntN(5) == 0 {
			continue
		}
		c.Chunks = slices.Clone(c.Chunks)
		hit := false
		for i, ch := range c.Chunks {
			if ch.Kind == metalog.ChunkPacked && ch.Pack == from {
				c.Chunks[i], hit = metalog.PackedChunk(to[ch.Hash]), true
			}
		}
		if hit {
			if _, err := m.commit(&metalog.Relocate{Ino: ino, Ver: n.Ver, Content: c}); err == nil {
				w.n.moved++
			}
		}
	}
}

// hooked calls before for each PUT, which can let time pass or say that the machine
// has crashed.
type hooked struct {
	store.Backend
	before func(key string) error
}

func (h *hooked) Put(ctx context.Context, key string, r io.Reader, n int64) error {
	if err := h.before(key); err != nil {
		return err
	}
	return h.Backend.Put(ctx, key, r, n)
}

func (h *hooked) PutIfMatch(ctx context.Context, key string, b []byte, tag string) (string, error) {
	if err := h.before(key); err != nil {
		return "", err
	}
	return h.Backend.PutIfMatch(ctx, key, b, tag)
}

// checkpoint writes one. The machine may crash on the way, or be paused for days
// right before the swap.
func (m *machine) checkpoint() {
	w, r := m.w, m.w.r
	mode, crashAt := r.IntN(6), 1+r.IntN(2)
	if w.noFaults {
		mode = 5
	}
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	puts := 0
	b := &hooked{Backend: w.b, before: func(key string) error {
		puts++
		switch {
		case mode == 0 && puts > crashAt:
			cancel()
			return fmt.Errorf("off: %w", context.Canceled)
		case mode == 1 && key == metalog.RootKey(testSpace) && !w.nested:
			w.nested = true
			w.n.pausedWriter++
			until := m.until
			m.until = w.now().Add(1000 * day) // it does nothing else
			w.days(1 + r.IntN(20))
			m.until = until
			w.nested = false
		}
		return nil
	}}
	_, _, err := checkpoint.Write(wctx, checkpoint.Store{Backend: b, Space: testSpace}, checkpoint.WriteOptions{})
	switch {
	case mode == 0 && err != nil:
		w.n.crashed++
	case mode == 1 && err != nil:
		w.n.lateWriter++
	case err != nil && !errors.Is(err, checkpoint.ErrNothingNew) && !errors.Is(err, checkpoint.ErrSuperseded):
		w.t.Fatal(err)
	}
	w.seeRoot()
}

// seeRoot takes note of the checkpoint in ROOT, and reads it as a new mount would.
func (w *world) seeRoot() {
	root := must[*metalog.StoredRoot](w.t)(metalog.LoadRoot(ctx, w.b, testSpace))
	if root.Checkpoint == nil || root.Checkpoint.Seq == w.root {
		return
	}
	lists := must[*checkpoint.Lists](w.t)(must[*checkpoint.Reader](w.t)(checkpoint.OpenReader(ctx, w.store(), root, 0)).Walk(ctx, nil))
	if n := len(w.owned); n > 0 {
		w.owned[n-1].until = w.now()
	}
	own := owned{live: map[pack.ID]int64{}}
	for _, x := range lists.Own {
		own.packs, own.live[x.ID] = append(own.packs, x.ID), x.Live
	}
	w.owned, w.root = append(w.owned, own), root.Checkpoint.Seq
}

// reader is all that a sweep gets: it cannot write. It may say that something does
// not exist, or leave it out of a listing.
type reader struct {
	w    *world
	lies int // one in so many
	mu   sync.Mutex
	told int // lies

	at   int          // so many requests before
	do   func()       // this
	busy sync.RWMutex // requests hold it for reading, do for writing
}

var errWrite = errors.New("test: a sweep must not write")

func (b *reader) lie() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.lies > 0 && b.w.r.IntN(b.lies) == 0 {
		b.told++
		return true
	}
	return false
}

func (b *reader) Probe(ctx context.Context) error { return nil }
func (b *reader) Close() error                    { return nil }
func (b *reader) no(key string) error {
	b.w.t.Errorf("a sweep writes %s", key)
	return errWrite
}
func (b *reader) Put(_ context.Context, key string, _ io.Reader, _ int64) error { return b.no(key) }
func (b *reader) PutIfAbsent(_ context.Context, key string, _ []byte) (string, error) {
	return "", b.no(key)
}
func (b *reader) PutIfMatch(_ context.Context, key string, _ []byte, _ string) (string, error) {
	return "", b.no(key)
}
func (b *reader) Delete(_ context.Context, key string) error { return b.no(key) }

// inside makes sure that no request leaves v3/.
func (b *reader) inside(key string) {
	if !strings.HasPrefix(key, metalog.Prefix(testSpace)) {
		b.w.t.Errorf("a sweep asks for %s", key)
	}
}

// enter is called at the beginning of each request, and what it returns at the end.
// In front of one of them other things happen, while no request is under way.
func (b *reader) enter(key string) (leave func()) {
	b.inside(key)
	b.mu.Lock()
	do := b.do
	if b.at--; b.at >= 0 {
		do = nil
	}
	if do != nil {
		b.do = nil
	}
	b.mu.Unlock()
	if do != nil {
		func() {
			b.busy.Lock()
			defer b.busy.Unlock()
			do()
		}()
	}
	b.busy.RLock()
	return b.busy.RUnlock
}

func (b *reader) Get(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	rc, _, err := b.GetWithInfo(ctx, key, off, n)
	return rc, err
}

func (b *reader) GetWithInfo(ctx context.Context, key string, off, n int64) (io.ReadCloser, store.ObjectInfo, error) {
	defer b.enter(key)()
	if key != metalog.RootKey(testSpace) && b.lie() {
		return nil, store.ObjectInfo{}, fmt.Errorf("%w: %s", store.ErrNotFound, key)
	}
	return b.w.b.GetWithInfo(ctx, key, off, n)
}

func (b *reader) Stat(ctx context.Context, key string) (store.ObjectInfo, error) {
	defer b.enter(key)()
	if b.lie() {
		return store.ObjectInfo{}, fmt.Errorf("%w: %s", store.ErrNotFound, key)
	}
	return b.w.b.Stat(ctx, key)
}

func (b *reader) List(ctx context.Context, prefix string) ([]store.ObjectInfo, error) {
	return b.ListAfter(ctx, prefix, "", 0)
}

func (b *reader) ListAfter(ctx context.Context, prefix, after string, limit int) ([]store.ObjectInfo, error) {
	defer b.enter(prefix)()
	objs, err := b.w.b.ListAfter(ctx, prefix, after, limit)
	return slices.DeleteFunc(objs, func(store.ObjectInfo) bool { return b.lie() }), err
}

// meanwhile lets the others work while this machine is in the middle of a sweep. It
// may sleep for weeks then.
func (m *machine) meanwhile() {
	w := m.w
	until := m.until
	w.nested, m.until = true, w.now().Add(1000*day)
	defer func() { w.nested, m.until = false, until }()
	w.n.during++
	if w.r.IntN(2) == 0 {
		w.days(1 + w.r.IntN(20))
		return
	}
	for range 1 + w.r.IntN(5) {
		if o := w.machines[w.r.IntN(len(w.machines))]; w.now().After(o.until) {
			o.edit()
		}
	}
}

// loseEnd deletes the last segments of the log, but none that the checkpoint has. The
// machines that have applied them must not get a plan, and start with a new state.
func (w *world) loseEnd() {
	w.t.Helper()
	w.h.catchUp(w.t, w.b, w.now())
	root := must[*metalog.StoredRoot](w.t)(metalog.LoadRoot(ctx, w.b, testSpace))
	n := uint64(1 + w.r.IntN(3))
	if root.Checkpoint == nil || root.Checkpoint.Seq+n > uint64(len(w.h.segs)) {
		return
	}
	w.lose(n)
}

// lose takes away the last n segments.
func (w *world) lose(n uint64) {
	w.t.Helper()
	end := uint64(len(w.h.segs))
	w.n.lost++
	for seq := end; seq > end-n; seq-- {
		check(w.t, w.b.Delete(ctx, metalog.SegmentKey(testSpace, seq)))
	}
	// What was in a file until now has to stay readable for a while.
	past, pages, old, states := w.h.past, w.h.pages, w.h.old, w.h.states
	for _, c := range w.h.files {
		past = append(past, replaced{w.h.refs(c), w.now()})
	}
	w.h = newHistory()
	w.h.pages, w.h.old = pages, old
	w.h.catchUp(w.t, w.b, w.now())
	w.h.past = past
	for id := range states {
		if _, ok := w.h.states[id]; !ok {
			w.unnamed[id] = w.now()
		}
	}

	for i, m := range w.machines {
		pos := must[metalog.Position](w.t)(m.log.Position(ctx))
		if pos.Seq <= end-n {
			continue
		}
		if i < 2 {
			cfg := Config{Store: checkpoint.Store{Backend: &reader{w: w}, Space: testSpace}, Rules: w.rules, Local: m.log.Position, clock: w.now}
			mem := must[*Memory](w.t)(Load(m.path(), testSpace))
			if _, _, err := Sweep(ctx, cfg, mem); !errors.Is(err, ErrAhead) && !errors.Is(err, ErrHistory) {
				w.t.Fatalf("the local log is at %d, the other ends at %d: %v", pos.Seq, end-n, err)
			}
			w.n.ahead++
		}
		m.open()
		// The memory belongs to the state that is gone. A machine that is awake keeps
		// it here, so that a sweep has to find out by itself.
		if w.now().Before(m.until) {
			m.state++
		}
	}
}

// actor is what a Collector gets. It can change ROOT and delete packs and segments, and
// nothing else. The machine may crash at each write, and a DELETE may arrive weeks later.
type actor struct {
	*reader
	crash   int // at this write, 0 for never
	stop    context.CancelFunc
	crashed bool
	late    int // one DELETE in so many
}

var (
	errCrash = errors.New("test: the machine is off")
	errLate  = errors.New("test: no answer")
)

func (a *actor) step() error {
	if a.crash > 0 {
		if a.crash--; a.crash == 0 {
			a.crashed = true
			a.stop()
		}
	}
	if a.crashed {
		return errCrash
	}
	return nil
}

func (a *actor) PutIfMatch(ctx context.Context, key string, data []byte, tag string) (string, error) {
	defer a.enter(key)()
	if key != metalog.RootKey(testSpace) {
		return "", a.no(key)
	}
	if err := a.step(); err != nil {
		return "", err
	}
	tag, err := a.w.b.PutIfMatch(ctx, key, data, tag)
	a.w.seeFloor()
	return tag, err
}

// raising is when a log floor was raised, as ROOT says, and when it was first in ROOT. If the
// machine sleeps before it sends the update, that is later.
type raising struct{ raised, seen time.Time }

// seeFloor is called after each change of the floor.
func (w *world) seeFloor() {
	root := w.storedRoot()
	if _, ok := w.floors[root.LogFloor]; !ok {
		w.floors[root.LogFloor] = raising{time.UnixMilli(root.LogFloorAt), w.now()}
	}
}

// Put is for the packs of a compaction.
func (a *actor) Put(ctx context.Context, key string, r io.Reader, n int64) error {
	defer a.enter(key)()
	id, err := pack.ParseID(strings.TrimPrefix(key, pack.KeyPrefix(testSpace)))
	if err != nil || a.w.exists(id) {
		return a.no(key)
	}
	if err := a.step(); err != nil {
		return err
	}
	if err := a.w.b.Put(ctx, key, r, n); err != nil {
		return err
	}
	return a.step()
}

func (a *actor) Delete(_ context.Context, key string) error {
	defer a.enter(key)()
	do := func() { a.w.deleteSegment(key) }
	if !strings.HasPrefix(key, metalog.LogPrefix(testSpace)) {
		id, err := pack.ParseID(strings.TrimPrefix(key, pack.KeyPrefix(testSpace)))
		if err != nil {
			return a.no(key)
		}
		do = func() { a.w.delete(id) }
	}
	if err := a.step(); err != nil {
		return err
	}
	if a.late > 0 && a.w.r.IntN(a.late) == 0 {
		a.w.later(func() { a.w.n.lateDelete++; do() })
		return errLate
	}
	do()
	return nil
}

// later lets something happen in the next weeks.
func (w *world) later(do func()) {
	w.late = append(w.late, event{w.now().Add(time.Duration(w.r.IntN(25*24)) * time.Hour), do})
}

type event struct {
	at time.Time
	do func()
}

// ownLog is the Log of a machine, for its Collector.
type ownLog struct {
	*metalog.Log
	m      *machine
	a      *actor
	behind bool
}

func (l *ownLog) CatchUp(ctx context.Context) error {
	if l.behind {
		return nil
	}
	return l.Log.CatchUp(ctx)
}

func (l *ownLog) Commit(ctx context.Context, req metalog.Request) (metalog.Result, error) {
	if err := l.a.step(); err != nil {
		return metalog.Result{}, err
	}
	res, err := l.Log.Commit(ctx, req)
	l.m.w.h.catchUp(l.m.w.t, l.m.w.b, l.m.w.now())
	if serr := l.a.step(); serr != nil { // it has landed, but nobody knows
		return metalog.Result{}, serr
	}
	return res, err
}

// sweep lets the Collector of this machine run, and compares its plan with the
// reference. The Collector is a new one each time, as after a restart.
func (m *machine) sweep() *Plan {
	w := m.w
	w.t.Helper()
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	b := &actor{reader: &reader{w: w}, stop: cancel}
	log := &ownLog{Log: m.log, m: m, a: b}
	order := Order{Act: true}
	if !w.noFaults {
		if w.r.IntN(3) == 0 {
			b.lies = 200
		}
		log.behind = w.r.IntN(10) == 0
		if !w.nested && w.r.IntN(4) == 0 {
			b.at, b.do = w.r.IntN(30), m.meanwhile
		}
		if w.r.IntN(6) == 0 {
			b.crash = 1 + w.r.IntN(12)
		}
		b.late = 15
		order.Act = w.r.IntN(20) > 0
		order.TakeLease = order.Act && w.r.IntN(12) == 0
	}
	o := m.options(b)
	o.Log = log
	o.Checkpoint = func(context.Context) error {
		if err := b.step(); err != nil {
			return err
		}
		m.checkpoint()
		return nil
	}
	o.planned = func(p *Plan) {
		w.h.catchUp(w.t, w.b, w.now())
		if root := w.storedRoot(); root.Checkpoint != nil && root.Checkpoint.Seq != p.Checkpoint {
			w.t.Fatalf("a plan by checkpoint %d, but ROOT has %d", p.Checkpoint, root.Checkpoint.Seq)
		}
		w.compare(p)
	}
	o.News = func(n News) {
		if n.Kind != LogEndLost || w.n.lost == 0 && b.told == 0 {
			w.t.Fatalf("news: %+v", n)
		}
		w.n.history++
	}
	c := open(w.t, o)
	w.n.sweeps++
	rep, err := c.Run(cctx, order)
	m.next = time.UnixMilli(c.known().Next)
	w.n.deleted += rep.Deleted
	w.n.retired += rep.Retired
	w.n.givenUp += rep.GivenUp
	w.n.emptied += rep.Emptied
	w.n.relocated += rep.Moved
	if rep.Emptied+rep.Moved > 0 {
		w.verify()
	}
	w.n.barred += rep.Barred
	var lease *LeaseError
	switch {
	case err == nil:
	case b.crashed:
		w.n.off++
		m.next = w.now().Add(time.Duration(w.r.IntN(30)) * time.Hour)
	case errors.As(err, &lease):
		w.n.leased++
	case errors.Is(err, errLate):
	case errors.Is(err, metalog.ErrNeedCheckpoint):
		w.n.below++
		m.load()
	case b.told > 0:
		w.n.noPlan++
	case b.do == nil && errors.Is(err, metalog.ErrRootChanged):
		w.n.changed++
	case log.behind && errors.Is(err, ErrBehind):
		w.n.behind++
	default:
		w.t.Fatalf("run: %v", err)
	}
	return rep.Plan
}

func (w *world) compare(p *Plan) {
	w.t.Helper()
	if len(p.Alarm) > 0 {
		w.t.Fatalf("alarm: %v", p.Alarm)
	}
	used, remapped := w.h.inUse(p.Checkpoint, p.End.Seq)
	paged := map[pack.ID]bool{}
	for _, list := range w.h.pages {
		for _, ch := range list {
			paged[ch.Pack] = true
		}
	}
	seen, states := map[pack.ID]bool{}, w.h.statesAt(p.End.Seq)
	for _, x := range p.Packs {
		seen[x.ID] = true
		want := used[x.ID] != nil || remapped[x.ID]
		if got := x.Reason == Used || x.Reason == Stuck; got != want {
			w.t.Fatalf("pack %s is %q, but used: %v, by remap: %v", x.ID, x.Reason, used[x.ID] != nil, remapped[x.ID])
		}
		if st := states[x.ID]; st != x.State {
			w.t.Fatalf("pack %s has state %d, not %d", x.ID, x.State, st)
		}
		live := int64(0)
		for pl := range used[x.ID] {
			live += pl.n
		}
		if x.Reason == Own { // compare is called with the checkpoint in ROOT
			w.seeRoot()
			live = w.owned[len(w.owned)-1].live[x.ID]
		}
		if x.Live < live || x.Live != live && !paged[x.ID] && !remapped[x.ID] {
			w.t.Fatalf("pack %s has %d bytes in use, not %d", x.ID, x.Live, live)
		}
		switch {
		case x.Reason == Stuck:
			w.n.stuck++
		case x.Reason == Unused && x.next == Keep:
			w.n.unusedLive++
		}
	}
	for id := range used {
		if !seen[id] {
			w.t.Fatalf("pack %s is in use and not in the plan", id)
		}
	}
}

// delete deletes a pack after it has looked whether anybody could need it.
func (w *world) delete(id pack.ID) {
	w.t.Helper()
	now := w.now()
	root := must[*metalog.StoredRoot](w.t)(metalog.LoadRoot(ctx, w.b, testSpace))
	end := uint64(len(w.h.segs))
	used, remapped := w.h.inUse(root.Checkpoint.Seq, end)
	if used[id] != nil || remapped[id] {
		w.t.Fatalf("delete %s, which ROOT's checkpoint or a later segment uses", id)
	}
	// If all of the log after the checkpoint is lost, nobody may think that it is there.
	if st := w.h.statesAt(root.Checkpoint.Seq)[id]; st == metalog.PackLive || st == metalog.PackRetiring {
		w.t.Fatalf("delete %s, which has state %d in ROOT's checkpoint", id, st)
	}
	for _, o := range w.owned {
		if (o.until.IsZero() || now.Sub(o.until) < 48*time.Hour-time.Minute) && slices.Contains(o.packs, id) {
			w.t.Fatalf("delete %s, a pack of a checkpoint that was in use until %v", id, o.until)
		}
	}
	info, serr := w.b.Stat(ctx, pack.Key(testSpace, id))
	existed := serr == nil
	check(w.t, w.b.Delete(ctx, pack.Key(testSpace, id)))
	switch st, logged := w.h.states[id]; {
	case existed && logged && st >= metalog.PackDeleted:
		w.n.gone++
	case existed && !logged:
		w.n.droppedDeleted++
	}
	// Who is no further behind than the least wait can still read all it knows. But a pack
	// whose name was lost with the end of the log is one that nobody has named, and its 14
	// days are over that long after the upload. The file is lost with the name. A computer
	// that knew it, and has changed a part of it offline, may have to park that change. This
	// is a known limit.
	stored := w.stored[id]
	if stored.IsZero() {
		stored = info.ModTime
	}
	least := must[Rules](w.t)(w.rules.withDefaults()).FullWait - time.Minute
	for _, p := range w.h.past {
		if now.Sub(p.until) >= least {
			continue
		}
		for _, ref := range p.refs {
			if ref.Pack != id || w.readable(ref) {
				continue
			}
			if at, ok := w.unnamed[id]; ok && w.h.states[id] == metalog.PackBarred && !p.until.After(at) && now.Sub(stored) >= unnamedWait-time.Minute {
				w.n.lostNames++
				continue
			}
			w.t.Fatalf("delete %s, which a file used until %v ago. It has state %d, was stored %v ago, and its name was lost at %v", id, now.Sub(p.until), w.h.states[id], now.Sub(stored), w.unnamed[id])
		}
	}
}

// deleteSegment deletes a segment after it has looked whether it is old enough and
// whether a checkpoint has it.
func (w *world) deleteSegment(key string) {
	w.t.Helper()
	var seq uint64
	must[int](w.t)(fmt.Sscanf(strings.TrimPrefix(key, metalog.LogPrefix(testSpace)), "%x", &seq))
	root := w.storedRoot()
	if seq >= root.LogFloor || root.LogFloor > root.Checkpoint.Seq {
		w.t.Fatalf("delete segment %d, but the floor is %d and the checkpoint %d", seq, root.LogFloor, root.Checkpoint.Seq)
	}
	// The 48 hours count from when it was raised. That can have come into ROOT later, but
	// everybody has to know it, which takes two hours. See checkpoint.Truncator.
	ok, late := false, true
	for f, at := range w.floors {
		ok = ok || f > seq && w.now().Sub(at.raised) >= 48*time.Hour-time.Minute && w.now().Sub(at.seen) >= 2*time.Hour-time.Minute
		late = late && (f <= seq || w.now().Sub(at.seen) < 48*time.Hour-time.Minute)
	}
	if !ok {
		w.t.Fatalf("delete segment %d at %v, too early for the floors %v", seq, w.now(), w.floors)
	}
	if late {
		w.n.lateFloors++
	}
	if info, err := w.b.Stat(ctx, key); err == nil && w.h.old[seq] == nil { // else it is a stray of a sleeper
		rules := must[Rules](w.t)(w.rules.withDefaults())
		if age := w.now().Sub(info.ModTime); age < rules.FullWait || rules.Full > 1 && age < rules.Wait {
			w.t.Fatalf("delete segment %d after %v", seq, age)
		}
		rc := must[io.ReadCloser](w.t)(w.b.Get(ctx, key, 0, 0))
		w.h.old[seq] = must[[]byte](w.t)(io.ReadAll(rc))
	}
	check(w.t, w.b.Delete(ctx, key))
	w.n.segments++
}

// days lets time pass, in which the machines work and the collectors run.
func (w *world) days(n int) {
	w.t.Helper()
	for end := w.now().Add(time.Duration(n) * day); w.now().Before(end); {
		w.ahead += time.Duration(1+w.r.IntN(8*60)) * time.Minute
		m := w.machines[w.r.IntN(len(w.machines))]
		if w.now().After(m.until) {
			m.edit()
		}
		w.background()
		if !w.nested && w.r.IntN(25) == 0 {
			w.loseEnd()
		}
	}
}

// verify reads all files and compares them with what was saved.
func (w *world) verify() {
	w.t.Helper()
	w.h.catchUp(w.t, w.b, w.now())
	for ino, c := range w.h.files {
		for _, ref := range w.h.refs(c) {
			for !w.exists(ref.Pack) {
				i := slices.IndexFunc(w.h.remaps, func(r *metalog.RemapRecord) bool { return r.From == ref.Pack && r.To.Hash == ref.Hash })
				if i < 0 {
					w.t.Fatalf("inode %d needs pack %s, which is gone", ino, ref.Pack)
				}
				ref = w.h.remaps[i].To
			}
			got, err := pack.ReadChunk(ctx, object{w.b, pack.Key(testSpace, ref.Pack)}, ref)
			if err != nil {
				w.t.Fatalf("inode %d: %v", ino, err)
			}
			if want, ok := w.data[ref.Hash]; ok && !bytes.Equal(got, want) {
				w.t.Fatalf("inode %d has other bytes", ino)
			}
		}
	}
}

func (w *world) background() {
	w.t.Helper()
	w.late = slices.DeleteFunc(w.late, func(e event) bool {
		if w.now().Before(e.at) {
			return false
		}
		e.do()
		return true
	})
	for _, m := range w.machines {
		if w.now().Before(m.until) {
			continue
		}
		m.jobs = slices.DeleteFunc(m.jobs, (*job).step)
	}
	for _, m := range w.machines[:2] { // two of them think that they have the lease
		if w.now().After(m.until) && !w.now().Before(m.next) {
			m.sweep()
		}
	}
	w.h.catchUp(w.t, w.b, w.now())
	for ino, c := range w.h.files {
		for _, ref := range w.h.refs(c) {
			if !w.readable(ref) {
				w.t.Fatalf("inode %d needs pack %s, which is gone", ino, ref.Pack)
			}
		}
	}
}

// settle lets the machines finish and then only the collector work. In the end there
// is nothing left that nobody needs.
func (w *world) settle() {
	w.t.Helper()
	w.noFaults = true
	for i := range w.late {
		w.late[i].at = w.now()
	}
	for _, m := range w.machines {
		m.until = time.Time{}
		for _, j := range m.jobs { // on a fast line now
			j.pause, j.next = 0, time.Time{}
		}
	}
	// 7 days until a lease ends, 2 + 14 of waiting, a few until the last checkpoint and
	// after it, and some more as a new holder of the lease begins to wait then.
	for range 100 {
		w.ahead += 12 * time.Hour
		w.background()
	}
	root := w.storedRoot()
	first := must[[]store.ObjectInfo](w.t)(w.b.ListAfter(ctx, metalog.LogPrefix(testSpace), "", 1))[0]
	if age := w.now().Sub(first.ModTime); first.Key < metalog.SegmentKey(testSpace, root.Checkpoint.Seq) && age > w.rules.Wait+20*day {
		w.t.Errorf("%s is still there after %v, floor %d", first.Key, age, root.LogFloor)
	}
	for _, m := range w.machines {
		if len(m.jobs) > 0 {
			w.t.Fatalf("%s has %d jobs left", m.name, len(m.jobs))
		}
	}
	w.verify()
	last, _, err := Sweep(ctx, w.config(), nil)
	check(w.t, err)
	for _, s := range last.sources {
		if !s.begun { // of these, more than half may be missing
			w.t.Errorf("pack %s could still be emptied: %d of %d", s.id, s.need, s.size)
		}
	}
	for _, x := range last.Packs {
		if x.Reason != Used && x.Reason != Own && x.Reason != Stuck {
			w.t.Errorf("pack %s is still there: %+v", x.ID, x)
		}
	}
	if n := len(must[[]store.ObjectInfo](w.t)(w.b.List(ctx, pack.KeyPrefix(testSpace)))); n != len(last.Packs) {
		w.t.Errorf("%d packs, but %d in the plan", n, len(last.Packs))
	}
}

// TestRandomWorlds: no plan ever deletes what somebody may need, and all garbage is
// gone in the end.
func TestRandomWorlds(t *testing.T) {
	sum := newWorld(t, 0, 0).n
	runs := 3 * *worlds
	if raceOn { // that takes much longer
		runs = *worlds
	}
	for seed := range uint64(runs) {
		// A test of its own, so that the memory of a world is free after it.
		ok := t.Run(fmt.Sprint(seed), func(t *testing.T) {
			w := newWorld(t, seed, 4)
			if seed%2 == 1 {
				w.rules = Rules{Full: 1} // always too full
			}
			if seed%8 == 2 {
				w.rules = Rules{Wait: 48 * time.Hour}
			}
			w.rules.minGain = 1
			w.days(70)
			t.Logf("seed %d: %d segments, %+v", seed, len(w.h.segs), w.n)
			w.settle()
			add(&sum.sweeps, w.n.sweeps, &sum.noPlan, w.n.noPlan, &sum.retired, w.n.retired, &sum.givenUp, w.n.givenUp, &sum.barred, w.n.barred,
				&sum.deleted, w.n.deleted, &sum.droppedDeleted, w.n.droppedDeleted, &sum.stuck, w.n.stuck, &sum.unusedLive, w.n.unusedLive,
				&sum.slow, w.n.slow, &sum.restarts, w.n.restarts, &sum.refused, w.n.refused, &sum.parked, w.n.parked, &sum.pausedWriter, w.n.pausedWriter,
				&sum.lateWriter, w.n.lateWriter, &sum.crashed, w.n.crashed, &sum.moved, w.n.moved, &sum.paged, w.n.paged,
				&sum.during, w.n.during, &sum.changed, w.n.changed, &sum.behind, w.n.behind, &sum.lost, w.n.lost, &sum.ahead, w.n.ahead, &sum.history, w.n.history,
				&sum.gone, w.n.gone, &sum.off, w.n.off, &sum.leased, w.n.leased, &sum.lateDelete, w.n.lateDelete, &sum.latePut, w.n.latePut, &sum.segments, w.n.segments, &sum.below, w.n.below,
				&sum.emptied, w.n.emptied, &sum.relocated, w.n.relocated, &sum.lostNames, w.n.lostNames, &sum.lateFloors, w.n.lateFloors)
		})
		if !ok {
			return
		}
	}
	t.Logf("%+v", sum)
	if runs < 3*8 { // with a few it can happen that nobody has crashed, or was too slow
		return
	}
	// refused are uploads that took longer than the wait and had to start over.
	if sum.refused == 0 || sum.noPlan == 0 || sum.givenUp == 0 || sum.barred == 0 || sum.deleted == 0 || sum.droppedDeleted == 0 || sum.stuck == 0 || sum.unusedLive == 0 ||
		sum.slow == 0 || sum.restarts == 0 || sum.lateWriter == 0 || sum.crashed == 0 || sum.moved == 0 || sum.paged == 0 ||
		sum.during == 0 || sum.behind == 0 || sum.ahead == 0 ||
		sum.gone == 0 || sum.off == 0 || sum.leased == 0 || sum.lateDelete == 0 || sum.latePut == 0 || sum.segments == 0 || sum.below == 0 || sum.emptied == 0 || sum.relocated == 0 {
		t.Error("the test did not get to all it is for")
	}
}

func add(pairs ...any) {
	for i := 0; i < len(pairs); i += 2 {
		*pairs[i].(*int) += pairs[i+1].(int)
	}
}
