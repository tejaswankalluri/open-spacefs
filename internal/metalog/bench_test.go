package metalog

import (
	"bytes"
	"compress/flate"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/pack"
)

const benchFiles = 10_000

// benchOps are the operations for 10k small files in 100 folders, 170 files to
// a pack, one transaction per file.
func benchOps(inline int) [][]Op {
	var txns [][]Op
	var dir uint64
	var p pack.ID
	var off int64
	for i := range benchFiles {
		var ops []Op
		if i%100 == 0 {
			d := newDir(RootIno, fmt.Sprintf("folder-%04d", i/100))
			dir = d.Inode.Ino
			ops = append(ops, d)
		}
		f := newFile(dir, fmt.Sprintf("IMG_20261225_%06d.jpg", i), "")
		f.Inode.Mtime = 1766620800123456789 + int64(i)*7919123
		if inline > 0 {
			f.Inode.Content = NewContent(InlineChunk(bytes.Repeat([]byte{byte(i)}, inline)))
		} else {
			if i%170 == 0 {
				p, off = pack.NewID(), pack.HeaderSize
				ops = append(ops, &AddPack{p, 16 << 20, pack.KindData})
			}
			n := int64(60_000 + i%5000)
			f.Inode.Content = NewContent(PackedChunk(pack.Ref{Hash: pack.Sum(fmt.Append(nil, i)), Pack: p, Off: off, StoredLen: n, Len: n}))
			off += n
		}
		txns = append(txns, append(ops, f))
	}
	return txns
}

func benchResolve(b testing.TB, v View, txns [][]Op) []Txn {
	stream := NewID()
	state := &layer{base: v}
	out := make([]Txn, len(txns))
	for i, ops := range txns {
		r := newResolver("host", time.Now(), state)
		if _, err := r.run(ops); err != nil {
			b.Fatal(err)
		}
		r.tx.mergeInto(state)
		out[i] = Txn{TxnID{stream, uint64(i)}, r.recs}
	}
	return out
}

func benchSegment(b testing.TB) (*MemState, *Segment, []byte) {
	st := NewMemState()
	logID := NewID()
	check(b, st.Init(context.Background(), logID))
	seg := &Segment{Header: Header{Seq: 1, Writer: NewID(), Nonce: NewID(), Prev: logID}, Txns: benchResolve(b, st.l, benchOps(0))}
	return st, seg, must[[]byte](b)(seg.Encode())
}

func perFile(b *testing.B) {
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/benchFiles, "ns/file")
	b.ReportAllocs()
}

func BenchmarkResolve(b *testing.B) {
	st, _, _ := benchSegment(b)
	ops := benchOps(0)
	for b.Loop() {
		benchResolve(b, st.l, ops)
	}
	perFile(b)
}

func BenchmarkEncode(b *testing.B) {
	_, seg, obj := benchSegment(b)
	b.SetBytes(int64(len(obj)))
	for b.Loop() {
		must[[]byte](b)(seg.Encode())
	}
	b.ReportMetric(float64(len(obj))/benchFiles, "bytes/file")
	// What compression would save, see "Encoding" in the package doc.
	var z bytes.Buffer
	w := must[*flate.Writer](b)(flate.NewWriter(&z, flate.DefaultCompression))
	_, _ = w.Write(obj)
	_ = w.Close()
	b.ReportMetric(float64(z.Len())/benchFiles, "deflated/file")
	perFile(b)
}

func BenchmarkDecode(b *testing.B) {
	_, _, obj := benchSegment(b)
	b.SetBytes(int64(len(obj)))
	for b.Loop() {
		must[*Segment](b)(DecodeSegment(obj, 1))
	}
	perFile(b)
}

func BenchmarkApply(b *testing.B) {
	st, seg, _ := benchSegment(b)
	for b.Loop() {
		check(b, st.Clone().Apply(context.Background(), seg))
	}
	perFile(b)
}

// BenchmarkCatchUp applies 1000 segments of 10 files each.
func BenchmarkCatchUp(b *testing.B) {
	mem := newSpace(b)
	w := newMachine(b, mem, "w")
	txns := benchOps(0)
	for i := 0; i < len(txns); i += 10 {
		var ops []Op
		for _, t := range txns[i : i+10] {
			ops = append(ops, t...)
		}
		w.do(ops...)
	}
	for _, scale := range []time.Duration{0, 25} {
		name := "no latency"
		f := &faulty{Backend: mem}
		if scale > 0 {
			name = "450ms GET, scaled 1:25"
			f.getDelay = func() time.Duration { return 450 * time.Millisecond / scale }
		}
		b.Run(name, func(b *testing.B) {
			for b.Loop() {
				r := newMachine(b, f, "r")
				r.sync()
				r.kill()
			}
			if scale > 0 {
				b.ReportMetric(b.Elapsed().Seconds()/float64(b.N)*float64(scale), "s-real/op")
			}
		})
	}
}
