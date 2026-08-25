package proto

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
)

const testBS = int64(4) << 20

func validManifest(size int64) *Manifest {
	m := &Manifest{
		Version:   3,
		FileUUID:  "0192f3a4-b5c6-7890-abcd-ef0123456789",
		Space:     "projects",
		Path:      "renders/shot_010.mov",
		Size:      size,
		BlockSize: testBS,
		MtimeUnix: 1779000000,
		Writer:    "ospacefsd@host-a",
	}
	n := NumBlocks(size, testBS)
	for i := int64(0); i < n; i++ {
		sum := sha256.Sum256([]byte{byte(i)})
		key := hex.EncodeToString(sum[:])
		length := testBS
		if i == n-1 {
			length = size - i*testBS
		}
		m.Blocks = append(m.Blocks, Block{Idx: i, Key: key, Len: length})
	}
	return m
}

func TestValidateOK(t *testing.T) {
	sizes := []int64{1, 4096, testBS, testBS + 1, 10 * testBS, 10*testBS + 12345}
	for _, size := range sizes {
		m := validManifest(size)
		if err := m.Validate(); err != nil {
			t.Errorf("size %d: unexpected error %v", size, err)
		}
	}
	if err := (&Manifest{
		Version: 1, FileUUID: "x", Space: "s", Path: "p",
		BlockSize: testBS,
	}).Validate(); err != nil {
		t.Errorf("empty file: unexpected error %v", err)
	}
}

func TestValidateErrors(t *testing.T) {
	base := func() *Manifest { return validManifest(2*testBS + 7) }

	breakers := map[string]func(*Manifest){
		"version zero":       func(m *Manifest) { m.Version = 0 },
		"empty uuid":         func(m *Manifest) { m.FileUUID = "" },
		"uuid bad char":      func(m *Manifest) { m.FileUUID = "abc def" },
		"empty space":        func(m *Manifest) { m.Space = "" },
		"absolute path":      func(m *Manifest) { m.Path = "/abs/x" },
		"dotdot path":        func(m *Manifest) { m.Path = "a/../b" },
		"trailing slash":     func(m *Manifest) { m.Path = "a/b/" },
		"negative size":      func(m *Manifest) { m.Size = -1; m.Blocks = nil },
		"bad block size":     func(m *Manifest) { m.BlockSize = 3000000 },
		"too few blocks":     func(m *Manifest) { m.Size = 9 * testBS },
		"idx not sequential": func(m *Manifest) { m.Blocks[1].Idx = 5 },
		"bad key":            func(m *Manifest) { m.Blocks[0].Key = "zz" },
		"uppercase key":      func(m *Manifest) { m.Blocks[0].Key = strings.ToUpper(m.Blocks[0].Key) },
		"zero len block":     func(m *Manifest) { m.Blocks[1].Len = 0 },
		"oversize mid len":   func(m *Manifest) { m.Blocks[0].Len = testBS + 1 },
		"sum mismatch":       func(m *Manifest) { m.Size++ },
	}
	for name, breakIt := range breakers {
		m := base()
		breakIt(m)
		if err := m.Validate(); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestRoundTripAndGoldenFields(t *testing.T) {
	m := validManifest(testBS + 42)
	var buf bytes.Buffer
	if err := m.Encode(&buf); err != nil {
		t.Fatal(err)
	}
	got := buf.String()
	if !strings.Contains(got, `"version": 3`) || !strings.Contains(got, `"file_uuid": "0192f3a4`) {
		t.Errorf("field names drifted:\n%s", got[:200])
	}

	back, err := Decode(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if back.Size != m.Size || len(back.Blocks) != len(m.Blocks) ||
		back.Blocks[1].Len != m.Blocks[1].Len {
		t.Errorf("round trip mismatch: %+v vs %+v", back, m)
	}
}

func TestDecodeRejectsGarbage(t *testing.T) {
	for _, doc := range []string{
		``, `{`, `{"version":1}`, // truncated / partial
		`{"version":"one"}`, // wrong type
	} {
		if _, err := Decode(strings.NewReader(doc)); err == nil {
			t.Errorf("doc %q: expected error", doc)
		}
	}
}

func TestKeys(t *testing.T) {
	if got := ManifestKey("projects", "uuid-1"); got != "spaces/projects/files/uuid-1.manifest.json" {
		t.Errorf("manifest key = %s", got)
	}
	if got := BlockKey("projects", strings.Repeat("ab", 32)); got != "spaces/projects/blocks/"+strings.Repeat("ab", 32) {
		t.Errorf("block key = %s", got)
	}
}

func TestBlockSpanCoverage(t *testing.T) {
	size := int64(3)*testBS + 100
	m := validManifest(size)
	var covered int64
	for i := int64(0); i < NumBlocks(size, testBS); i++ {
		off, length, ok := m.BlockSpan(i)
		if !ok || off != covered {
			t.Fatalf("block %d span (%d,%d), contiguous start expected %d", i, off, length, covered)
		}
		covered += length
	}
	if covered != size {
		t.Errorf("covered %d, want %d", covered, size)
	}
	if _, _, ok := m.BlockSpan(-1); ok {
		t.Error("negative idx should not be ok")
	}
	if _, _, ok := m.BlockSpan(int64(len(m.Blocks))); ok {
		t.Error("past-end idx should not be ok")
	}
}

func TestNumBlocks(t *testing.T) {
	cases := []struct{ size, bs, want int64 }{
		{0, testBS, 0},
		{1, testBS, 1},
		{testBS, testBS, 1},
		{testBS + 1, testBS, 2},
		{5 * testBS, testBS, 5},
	}
	for _, c := range cases {
		if got := NumBlocks(c.size, c.bs); got != c.want {
			t.Errorf("NumBlocks(%d,%d)=%d want %d", c.size, c.bs, got, c.want)
		}
	}
}
