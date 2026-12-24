package scaletest

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"math/rand/v2"
)

// source returns an independent deterministic byte stream per (seed, label, i).
func source(seed uint64, label string, i int) *rand.ChaCha8 {
	b := binary.LittleEndian.AppendUint64(nil, seed)
	b = binary.LittleEndian.AppendUint64(b, uint64(i))
	return rand.NewChaCha8(sha256.Sum256(append(b, label...)))
}

// FileSet describes Count files of Size random bytes each. All contents,
// UUIDs and paths differ, and depend only on the fields.
type FileSet struct {
	Seed   uint64
	Count  int
	Size   int
	PerDir int // files per directory; 0 puts all in the root
}

func (fs FileSet) UUID(i int) string {
	var b [16]byte
	_, _ = source(fs.Seed, "uuid", i).Read(b[:]) // never fails
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}

func (fs FileSet) Path(i int) string {
	if fs.PerDir <= 0 {
		return fmt.Sprintf("f%07d.bin", i)
	}
	return fmt.Sprintf("d%05d/f%07d.bin", i/fs.PerDir, i)
}

// Data returns the content of file i in a new slice.
func (fs FileSet) Data(i int) []byte {
	b := make([]byte, fs.Size)
	_, _ = source(fs.Seed, "data", i).Read(b) // never fails
	return b
}

// Random streams size incompressible bytes that depend only on seed, without
// holding them in memory.
func Random(seed uint64, size int64) io.Reader {
	return io.LimitReader(source(seed, "stream", 0), size)
}

// WithInsert streams Random(seed, size) with ins inserted at offset at.
func WithInsert(seed uint64, size, at int64, ins []byte) io.Reader {
	r := Random(seed, size)
	return io.MultiReader(io.LimitReader(r, at), bytes.NewReader(ins), r)
}
