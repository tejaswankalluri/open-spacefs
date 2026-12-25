package ingest

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// Record types in wal.Header.Type. Never reuse a number. The package doc has the
// format of the payloads.
const (
	recStream   = 1
	recBase     = 2
	recData     = 3
	recTruncate = 4
	recCreate   = 5
	recAttr     = 6
	recRename   = 7
	recRemove   = 8
	recIntent   = 9
	recDone     = 10
	recNext     = 11
	recLost     = 12
)

// recVersion is the first byte of every payload. A new layout of the data record
// needs a new type as well, because Open does not read the data.
const recVersion = 1

// errRecord means that the WAL holds something this build cannot read. Nothing
// is changed then.
var errRecord = errors.New("ingest: unreadable record in the write log")

// info is what is known about an inode once all of its settled changes are
// applied: what a pending change is based on.
type info struct {
	id         uint64 // names it in the WAL, for good: what logIno is changes
	typ        metalog.FileType
	parent     uint64
	name       string
	parentName string
	mode       uint32
	mtime      int64
	size       int64 // files only

	// The inode in the log that further changes go to: another one after a
	// conflict.
	logIno uint64
	ver    uint64
	// inLog says that the State has shown ver for logIno (metalog.Rename.SeenInLog).
	inLog bool
	// content is that of version ver. For a change that needs no content it is not
	// looked up, and hasContent is false.
	hasContent bool
	content    metalog.Content
}

type createRec struct {
	id         uint64 // also the number it gets in the log, unless that has to change
	typ        metalog.FileType
	parent     uint64
	name       string
	parentName string
	mode       uint32
	mtime      int64
	target     string
}

type attrRec struct {
	id    uint64
	mode  *uint32
	mtime *int64
}

type renameRec struct {
	id         uint64
	from       metalog.Place
	parent     uint64
	name       string
	parentName string
	replaced   uint64 // the id of the inode that had the name, 0 if none
}

type removeRec struct {
	id   uint64
	from metalog.Place
}

// intentRec is a transaction that was or will be submitted.
type intentRec struct {
	wal    uint64 // the ID of the WAL that covers refers to
	id     metalog.TxnID
	credit int64    // see credit.state
	covers []uint64 // the records whose changes it makes, ascending
	ops    []metalog.Op
}

// doneRec says which of all records before it are still needed. The others are
// finished, even if a power loss brings them back.
type doneRec struct {
	wal    uint64 // the ID of the WAL that sent and live refer to
	credit int64  // see credit.state
	// sent: no transaction whose intent is up to here is submitted again, and
	// every change up to here may have landed with one.
	sent uint64
	live []uint64 // ascending
	// late are changes that were set aside once, ascending. See replayer.op.
	late []uint64
	// moved are numbers in records that lead to another one now, see setIno.
	moved []movedIno
}

// movedIno says that from in a record before that with the number before means to. A
// later one means what others have under from. 0 is the record that this is in.
type movedIno struct{ from, to, before uint64 }

type writer struct{ b []byte }

func newWriter() *writer       { return &writer{b: []byte{recVersion}} }
func (w *writer) num(n uint64) { w.b = binary.AppendUvarint(w.b, n) }
func (w *writer) time(t int64) { w.b = binary.LittleEndian.AppendUint64(w.b, uint64(t)) }
func (w *writer) id(n uint64)  { w.b = binary.LittleEndian.AppendUint64(w.b, n) }
func (w *writer) byte(b byte)  { w.b = append(w.b, b) }
func (w *writer) raw(b []byte) { w.b = append(w.b, b...) }
func (w *writer) str(s string) { w.num(uint64(len(s))); w.b = append(w.b, s...) }
func (w *writer) flag(f bool)  { w.byte(map[bool]byte{true: 1}[f]) }
func (w *writer) seqs(seqs []uint64) { // ascending
	w.num(uint64(len(seqs)))
	last := uint64(0)
	for _, s := range seqs {
		w.num(s - last)
		last = s
	}
}

func (w *writer) content(c *metalog.Content) error {
	b, err := metalog.AppendContent(nil, c)
	if err != nil {
		return err
	}
	w.num(uint64(len(b)))
	w.raw(b)
	return nil
}

func (w *writer) attrs(mode *uint32, mtime *int64) {
	w.flag(mode != nil)
	if mode != nil {
		w.num(uint64(*mode))
	}
	w.flag(mtime != nil)
	if mtime != nil {
		w.time(*mtime)
	}
}

type reader struct {
	b   []byte
	bad bool
}

func newReader(b []byte) *reader {
	r := &reader{b: b}
	if r.byte() != recVersion {
		r.bad = true
	}
	return r
}

func (r *reader) take(n uint64) []byte {
	if r.bad || n > uint64(len(r.b)) {
		r.bad = true
		return nil
	}
	b := r.b[:n]
	r.b = r.b[n:]
	return b
}

func (r *reader) byte() byte {
	if b := r.take(1); b != nil {
		return b[0]
	}
	return 0
}

func (r *reader) flag() bool {
	b := r.byte()
	r.bad = r.bad || b > 1
	return b == 1
}

func (r *reader) num() uint64 {
	n, size := binary.Uvarint(r.b)
	if r.bad || size <= 0 {
		r.bad = true
		return 0
	}
	r.b = r.b[size:]
	return n
}

func (r *reader) time() int64 {
	if b := r.take(8); b != nil {
		return int64(binary.LittleEndian.Uint64(b))
	}
	return 0
}

func (r *reader) id() uint64 { return uint64(r.time()) }

func (r *reader) str() string { return string(r.take(r.num())) }

// count reads the length of a list whose elements take at least a byte each.
func (r *reader) count() int {
	n := r.num()
	if n > uint64(len(r.b)) {
		r.bad = true
		return 0
	}
	return int(n)
}

func (r *reader) seqs() []uint64 {
	n := r.count()
	seqs := make([]uint64, 0, n)
	last := uint64(0)
	for range n {
		last += r.num()
		seqs = append(seqs, last)
	}
	return seqs
}

func (r *reader) content() metalog.Content {
	b := r.take(r.num())
	if r.bad {
		return metalog.Content{}
	}
	c, err := metalog.DecodeContent(b)
	r.bad = r.bad || err != nil
	return c
}

func (r *reader) attrs() (mode *uint32, mtime *int64) {
	if r.flag() {
		m := uint32(r.num())
		mode = &m
	}
	if r.flag() {
		t := r.time()
		mtime = &t
	}
	return mode, mtime
}

func (r *reader) end(what string) error {
	if r.bad || len(r.b) > 0 {
		return fmt.Errorf("%w: %s", errRecord, what)
	}
	return nil
}

// recHeader is for a record about an inode. The id is in the header too, so that
// a build that cannot read the payload knows which file to leave alone. replaced
// is a second inode it is about, or 0.
func recHeader(typ uint16, id, replaced uint64) wal.Header {
	h := wal.Header{Type: typ}
	binary.LittleEndian.PutUint64(h.File[:], id)
	binary.LittleEndian.PutUint64(h.File[8:], replaced)
	return h
}

// dataHeader puts all but the data in the header, so that a restart need not read
// that.
func dataHeader(typ uint16, id uint64, mtime, off int64) wal.Header {
	h := wal.Header{Type: typ, Offset: off}
	binary.LittleEndian.PutUint64(h.File[:], id)
	binary.LittleEndian.PutUint64(h.File[8:], uint64(mtime))
	return h
}

// dataVersion checks the first byte of a data or truncate record.
func dataVersion(b []byte) error {
	if len(b) == 0 || b[0] != recVersion {
		return fmt.Errorf("%w: data in an unknown layout", errRecord)
	}
	return nil
}

func parseIDs(h wal.Header) (id, other uint64) {
	return binary.LittleEndian.Uint64(h.File[:]), binary.LittleEndian.Uint64(h.File[8:])
}

func parseDataHeader(h wal.Header) (id uint64, mtime int64) {
	return binary.LittleEndian.Uint64(h.File[:]), int64(binary.LittleEndian.Uint64(h.File[8:]))
}

func encodeStream(id metalog.ID) []byte {
	w := newWriter()
	w.raw(id[:])
	return w.b
}

func decodeStream(b []byte) (id metalog.ID, err error) {
	r := newReader(b)
	copy(id[:], r.take(uint64(len(id))))
	return id, r.end("stream")
}

func (w *writer) info(n *info) error {
	w.num(n.id)
	w.byte(byte(n.typ))
	w.num(n.parent)
	w.str(n.name)
	w.str(n.parentName)
	w.num(uint64(n.mode))
	w.time(n.mtime)
	w.num(uint64(n.size))
	w.num(n.logIno)
	w.num(n.ver)
	w.flag(n.inLog)
	w.flag(n.hasContent)
	if n.hasContent {
		return w.content(&n.content)
	}
	return nil
}

func (r *reader) info() (n info) {
	n.id = r.num()
	n.typ = metalog.FileType(r.byte())
	n.parent = r.num()
	n.name = r.str()
	n.parentName = r.str()
	n.mode = uint32(r.num())
	n.mtime = r.time()
	n.size = int64(r.num())
	n.logIno = r.num()
	n.ver = r.num()
	n.inLog = r.flag()
	if n.hasContent = r.flag(); n.hasContent {
		n.content = r.content()
	}
	return n
}

func encodeBase(n *info) ([]byte, error) {
	w := newWriter()
	err := w.info(n)
	return w.b, err
}

func decodeBase(b []byte) (info, error) {
	r := newReader(b)
	n := r.info()
	return n, r.end("base")
}

func (c *createRec) encode() []byte {
	w := newWriter()
	w.num(c.id)
	w.byte(byte(c.typ))
	w.num(c.parent)
	w.str(c.name)
	w.str(c.parentName)
	w.num(uint64(c.mode))
	w.time(c.mtime)
	w.str(c.target)
	return w.b
}

func decodeCreate(b []byte) (c createRec, err error) {
	r := newReader(b)
	c = createRec{id: r.num(), typ: metalog.FileType(r.byte()), parent: r.num(), name: r.str(), parentName: r.str()}
	c.mode, c.mtime, c.target = uint32(r.num()), r.time(), r.str()
	return c, r.end("create")
}

func (a *attrRec) encode() []byte {
	w := newWriter()
	w.num(a.id)
	w.attrs(a.mode, a.mtime)
	return w.b
}

func decodeAttr(b []byte) (a attrRec, err error) {
	r := newReader(b)
	a.id = r.num()
	a.mode, a.mtime = r.attrs()
	return a, r.end("setattr")
}

func (n *renameRec) encode() []byte {
	w := newWriter()
	w.num(n.id)
	w.num(n.from.Parent)
	w.str(n.from.Name)
	w.num(n.parent)
	w.str(n.name)
	w.str(n.parentName)
	w.num(n.replaced)
	return w.b
}

func decodeRename(b []byte) (n renameRec, err error) {
	r := newReader(b)
	n = renameRec{id: r.num(), from: metalog.Place{Parent: r.num(), Name: r.str()}, parent: r.num(), name: r.str(), parentName: r.str(), replaced: r.num()}
	return n, r.end("rename")
}

func (n *removeRec) encode() []byte {
	w := newWriter()
	w.num(n.id)
	w.num(n.from.Parent)
	w.str(n.from.Name)
	return w.b
}

func decodeRemove(b []byte) (n removeRec, err error) {
	r := newReader(b)
	n = removeRec{id: r.num(), from: metalog.Place{Parent: r.num(), Name: r.str()}}
	return n, r.end("remove")
}

// Operations of an intent. Never reuse a number.
const (
	opCreate  = 1
	opWrite   = 2
	opAttr    = 3
	opRename  = 4
	opRemove  = 5
	opAddPack = 6
)

func (t *intentRec) encode() ([]byte, error) {
	w := newWriter()
	w.id(t.wal)
	w.raw(t.id.Stream[:])
	w.num(t.id.N)
	w.time(t.credit)
	w.seqs(t.covers)
	w.num(uint64(len(t.ops)))
	for _, op := range t.ops {
		switch o := op.(type) {
		case *metalog.Create:
			n := &o.Inode
			w.byte(opCreate)
			w.num(n.Ino)
			w.byte(byte(n.Type))
			w.num(n.Parent)
			w.str(n.Name)
			w.str(o.ParentName)
			w.num(uint64(n.Mode))
			w.time(n.Mtime)
			w.num(n.Ver)
			w.str(n.Target)
			if err := w.content(&n.Content); err != nil {
				return nil, err
			}
		case *metalog.Write:
			w.byte(opWrite)
			w.num(o.Ino)
			w.num(o.Base)
			w.num(o.Ver)
			w.time(o.Mtime)
			w.num(o.Parent)
			w.str(o.Name)
			w.str(o.ParentName)
			w.num(uint64(o.Mode))
			if err := w.content(&o.Content); err != nil {
				return nil, err
			}
		case *metalog.SetAttr:
			w.byte(opAttr)
			w.num(o.Ino)
			w.num(o.Seen)
			w.flag(o.SeenInLog)
			w.attrs(o.Mode, o.Mtime)
		case *metalog.Rename:
			w.byte(opRename)
			w.num(o.Ino)
			w.num(o.Seen)
			w.flag(o.SeenInLog)
			w.num(o.Parent)
			w.str(o.Name)
			w.str(o.ParentName)
			w.num(o.Replace)
			w.num(o.ReplaceSeen)
		case *metalog.Remove:
			w.byte(opRemove)
			w.num(o.Ino)
			w.num(o.Seen)
		case *metalog.AddPack:
			w.byte(opAddPack)
			w.raw(o.Pack[:])
			w.num(uint64(o.Size))
			w.byte(byte(o.Kind))
		default:
			return nil, fmt.Errorf("%w: operation %T", ErrInvalid, op)
		}
	}
	return w.b, nil
}

func decodeIntent(b []byte) (t intentRec, err error) {
	r := newReader(b)
	t.wal = r.id()
	copy(t.id.Stream[:], r.take(uint64(len(t.id.Stream))))
	t.id.N = r.num()
	t.credit = r.time()
	t.covers = r.seqs()
	for range r.count() {
		var op metalog.Op
		switch r.byte() {
		case opCreate:
			o := &metalog.Create{}
			n := &o.Inode
			n.Ino, n.Type, n.Parent, n.Name = r.num(), metalog.FileType(r.byte()), r.num(), r.str()
			o.ParentName = r.str()
			n.Mode, n.Mtime, n.Ver, n.Target = uint32(r.num()), r.time(), r.num(), r.str()
			n.Content = r.content()
			op = o
		case opWrite:
			o := &metalog.Write{Ino: r.num(), Base: r.num(), Ver: r.num(), Mtime: r.time()}
			o.Parent, o.Name, o.ParentName, o.Mode = r.num(), r.str(), r.str(), uint32(r.num())
			o.Content = r.content()
			op = o
		case opAttr:
			o := &metalog.SetAttr{Ino: r.num(), Seen: r.num(), SeenInLog: r.flag()}
			o.Mode, o.Mtime = r.attrs()
			op = o
		case opRename:
			op = &metalog.Rename{
				Ino: r.num(), Seen: r.num(), SeenInLog: r.flag(),
				Parent: r.num(), Name: r.str(), ParentName: r.str(), Replace: r.num(), ReplaceSeen: r.num(),
			}
		case opRemove:
			op = &metalog.Remove{Ino: r.num(), Seen: r.num()}
		case opAddPack:
			o := &metalog.AddPack{}
			copy(o.Pack[:], r.take(uint64(len(o.Pack))))
			o.Size, o.Kind = int64(r.num()), pack.Kind(r.byte())
			op = o
		default:
			r.bad = true
		}
		if r.bad {
			break
		}
		t.ops = append(t.ops, op)
	}
	return t, r.end("intent")
}

func (d *doneRec) encode() []byte {
	w := newWriter()
	w.id(d.wal)
	w.time(d.credit)
	w.num(d.sent)
	w.seqs(d.live)
	w.seqs(d.late)
	w.num(uint64(len(d.moved)))
	for _, m := range d.moved {
		w.num(m.from)
		w.num(m.to)
		w.num(m.before)
	}
	return w.b
}

func decodeDone(b []byte) (d doneRec, err error) {
	r := newReader(b)
	d.wal, d.credit, d.sent = r.id(), r.time(), r.num()
	d.live, d.late = r.seqs(), r.seqs()
	for range r.count() {
		d.moved = append(d.moved, movedIno{r.num(), r.num(), r.num()})
	}
	return d, r.end("done")
}

func (d *doneRec) isLive(seq uint64) bool {
	_, ok := slices.BinarySearch(d.live, seq)
	return ok
}
