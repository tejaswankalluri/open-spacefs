package pack

import (
	"fmt"
	"math/rand/v2"
	"testing"
)

var benchShapes = []struct{ chunk, count int }{
	{1 << 20, 15},
	{64 << 10, 250},
	{960, MaxChunks},
}

func benchChunks(size, count int) ([][]byte, []Hash) {
	r := rand.New(rand.NewPCG(5, 6))
	chunks, hashes := make([][]byte, count), make([]Hash, count)
	for i := range chunks {
		chunks[i] = randBytes(r, size)
		hashes[i] = Sum(chunks[i])
	}
	return chunks, hashes
}

func fill(b *testing.B, pb *Builder, chunks [][]byte, hashes []Hash) []byte {
	for i, c := range chunks {
		var err error
		if hashes != nil {
			_, err = pb.AddHashed(hashes[i], c)
		} else {
			_, err = pb.Add(c)
		}
		if err != nil {
			b.Fatal(err)
		}
	}
	obj, err := pb.Seal()
	if err != nil {
		b.Fatal(err)
	}
	return obj
}

func BenchmarkBuild(b *testing.B) {
	for _, s := range benchShapes {
		chunks, hashes := benchChunks(s.chunk, s.count)
		for name, h := range map[string][]Hash{"hash": nil, "prehashed": hashes} {
			b.Run(fmt.Sprintf("%dx%d/%s", s.count, s.chunk, name), func(b *testing.B) {
				pb := newBuilder(b, KindData)
				fill(b, pb, chunks, h) // warm the reusable buffers
				b.SetBytes(int64(s.chunk * s.count))
				b.ReportAllocs()
				for b.Loop() {
					pb.Reset()
					fill(b, pb, chunks, h)
				}
			})
		}
	}
}

// BenchmarkFirstBuild shows the memory one Builder allocates in its lifetime.
func BenchmarkFirstBuild(b *testing.B) {
	for _, s := range benchShapes {
		chunks, hashes := benchChunks(s.chunk, s.count)
		b.Run(fmt.Sprintf("%dx%d", s.count, s.chunk), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				fill(b, newBuilder(b, KindData), chunks, hashes)
			}
		})
	}
}

func BenchmarkParseTail(b *testing.B) {
	for _, s := range benchShapes {
		chunks, hashes := benchChunks(s.chunk, s.count)
		pb := newBuilder(b, KindData)
		obj := fill(b, pb, chunks, hashes)
		tail := obj[len(obj)-trailerSize-footerBaseSize-s.count*entrySize:]
		b.Run(fmt.Sprintf("%dchunks", s.count), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := ParseTail(pb.ID(), int64(len(obj)), tail); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkPlan(b *testing.B) {
	_, refs := buildPack(b, func() [][]byte { c, _ := benchChunks(4<<10, 1000); return c }()...)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Plan(refs, DefaultMaxGap, DefaultMaxRange); err != nil {
			b.Fatal(err)
		}
	}
}
