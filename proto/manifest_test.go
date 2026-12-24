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
		m.Blocks = append(m.Blocks, Block{Idx: i, Off: i * testBS, Key: key, Len: length})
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

func v2Params() *ChunkingParams {
	return &ChunkingParams{Algo: "fastcdc-v1.0.0", Target: testBS, Min: MinBlockSize, Max: 16 << 20}
}

func v2Key(parts ...byte) string {
	sum := sha256.Sum256(parts)
	return hex.EncodeToString(sum[:])
}

// validV2 builds a v2 manifest with the given chunk lengths (last may be
// short; others must respect min/max). Empty lens = empty file.
func validV2(lens ...int64) *Manifest {
	var size int64
	for _, l := range lens {
		size += l
	}
	m := &Manifest{
		Version:   5,
		FileUUID:  "0192f3a4-cdc0-4000-8000-v20000000000",
		Space:     "projects",
		Path:      "v2/file.bin",
		Size:      size,
		BlockSize: testBS,
		MtimeUnix: 1779000000,
		Writer:    "test",
		Chunking:  v2Params(),
		ChunkHash: ChunkHashSHA256,
	}
	var off int64
	for i, l := range lens {
		m.Blocks = append(m.Blocks, Block{Idx: int64(i), Off: off, Key: v2Key(byte(i), byte(len(lens))), Len: l})
		off += l
	}
	return m
}

func mustV2Encode(t *testing.T, m *Manifest) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := m.Encode(&buf); err != nil {
		t.Fatalf("encode: %v", err)
	}
	return buf.Bytes()
}

func mustV2Decode(t *testing.T, doc []byte) *Manifest {
	t.Helper()
	m, err := Decode(bytes.NewReader(doc))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	return m
}

func TestV2RoundTrip(t *testing.T) {
	m := validV2(3<<20, 5<<20, 12345)
	m.FileHash = FileHashPrefix + strings.Repeat("ab", 32)
	back := mustV2Decode(t, mustV2Encode(t, m))
	if !back.IsCDC() || back.Chunking.Algo != m.Chunking.Algo ||
		back.Chunking.Target != testBS || back.Chunking.Min != MinBlockSize ||
		back.Chunking.Max != 16<<20 || back.ChunkHash != "sha256" ||
		back.FileHash != m.FileHash || back.Size != m.Size ||
		len(back.Blocks) != 3 {
		t.Fatalf("round trip dropped v2 fields: %+v", back)
	}
	for i := range m.Blocks {
		if back.Blocks[i] != m.Blocks[i] {
			t.Fatalf("block %d: %+v vs %+v", i, back.Blocks[i], m.Blocks[i])
		}
	}
	raw := string(mustV2Encode(t, m))
	if !strings.Contains(raw, `"chunking"`) || !strings.Contains(raw, `"off"`) {
		t.Errorf("v2 JSON missing chunking/off fields:\n%s", raw[:300])
	}
}

func TestV2ValidateOK(t *testing.T) {
	kib := int64(1024)
	cases := map[string]*Manifest{
		"empty file":         validV2(),
		"single short chunk": validV2(100),
		"single min chunk":   validV2(MinBlockSize),
		"min/max/tail":       validV2(MinBlockSize, 16<<20, 7),
		"mixed":              validV2(3<<20, 5<<20, 12345),
		"no chunk_hash":      func() *Manifest { m := validV2(3 << 20); m.ChunkHash = ""; return m }(),
		"no file_hash":       func() *Manifest { m := validV2(3 << 20); m.FileHash = ""; return m }(),
		"tail exactly 1":     validV2(3<<20, 1),
		"max-size chunks":    validV2(16<<20, 16<<20, 16<<20),
		"small min chunks":   validV2(600*kib, 700*kib, 9),
	}
	for name, m := range cases {
		if err := m.Validate(); err != nil {
			t.Errorf("%s: unexpected error %v", name, err)
		}
		// Encoded form must also validate (round-trip stability).
		if err := mustV2Decode(t, mustV2Encode(t, m)).Validate(); err != nil {
			t.Errorf("%s: round-tripped manifest invalid: %v", name, err)
		}
	}
}

func TestV2ValidateErrors(t *testing.T) {
	fh := FileHashPrefix + strings.Repeat("ab", 32)
	breakers := map[string]func(*Manifest){
		// chunking params
		"empty algo":         func(m *Manifest) { m.Chunking.Algo = "" },
		"target non-pow2":    func(m *Manifest) { m.Chunking.Target = 6 << 20; m.BlockSize = 6 << 20 },
		"target below floor": func(m *Manifest) { m.Chunking.Target = 64 << 10; m.BlockSize = 64 << 10 },
		"target above cap":   func(m *Manifest) { m.Chunking.Target = 128 << 20; m.BlockSize = 128 << 20 },
		"min>=target":        func(m *Manifest) { m.Chunking.Min = testBS },
		"max<=target":        func(m *Manifest) { m.Chunking.Max = testBS },
		"min below floor":    func(m *Manifest) { m.Chunking.Min = 64 },
		"max above cap":      func(m *Manifest) { m.Chunking.Max = 1 << 30 },
		"block_size!=target": func(m *Manifest) { m.BlockSize = 8 << 20 },
		"block_size<target":  func(m *Manifest) { m.BlockSize = 1 << 20 },
		// hash fields
		"chunk_hash md5":      func(m *Manifest) { m.ChunkHash = "md5" },
		"chunk_hash case":     func(m *Manifest) { m.ChunkHash = "SHA256" },
		"file_hash no prefix": func(m *Manifest) { m.FileHash = strings.Repeat("ab", 32) },
		"file_hash short":     func(m *Manifest) { m.FileHash = FileHashPrefix + "ab" },
		"file_hash long":      func(m *Manifest) { m.FileHash = FileHashPrefix + strings.Repeat("ab", 33) },
		"file_hash upper":     func(m *Manifest) { m.FileHash = FileHashPrefix + strings.Repeat("AB", 32) },
		"file_hash nonhex":    func(m *Manifest) { m.FileHash = FileHashPrefix + strings.Repeat("zz", 32) },
		"file_hash bare":      func(m *Manifest) { m.FileHash = FileHashPrefix },
		// geometry
		"off0 nonzero":     func(m *Manifest) { m.Blocks[0].Off = 5 },
		"gap":              func(m *Manifest) { m.Blocks[1].Off++ },
		"overlap":          func(m *Manifest) { m.Blocks[1].Off-- },
		"zero len":         func(m *Manifest) { m.Blocks[0].Len = 0 },
		"zero len tail":    func(m *Manifest) { m.Blocks[len(m.Blocks)-1].Len = 0 },
		"len above max":    func(m *Manifest) { m.Blocks[0].Len = (16 << 20) + 1 },
		"non-final < min":  func(m *Manifest) { m.Blocks[0].Len = 100; m.Blocks[1].Off = 100 },
		"idx dup":          func(m *Manifest) { m.Blocks[1].Idx = 0 },
		"idx gap":          func(m *Manifest) { m.Blocks[1].Idx = 7 },
		"idx negative":     func(m *Manifest) { m.Blocks[0].Idx = -1 },
		"bad key short":    func(m *Manifest) { m.Blocks[0].Key = "ab" },
		"bad key upper":    func(m *Manifest) { m.Blocks[0].Key = strings.ToUpper(m.Blocks[0].Key) },
		"bad key nonhex":   func(m *Manifest) { m.Blocks[0].Key = strings.Repeat("zz", 32) },
		"size+1":           func(m *Manifest) { m.Size++ },
		"size-1":           func(m *Manifest) { m.Size-- },
		"size0 with block": func(m *Manifest) { m.Size = 0 },
		"blocks0 size>0":   func(m *Manifest) { m.Blocks = nil },
		// common fields still enforced on v2
		"version zero":   func(m *Manifest) { m.Version = 0 },
		"empty uuid":     func(m *Manifest) { m.FileUUID = "" },
		"empty space":    func(m *Manifest) { m.Space = "" },
		"bad path":       func(m *Manifest) { m.Path = "/abs" },
		"negative size":  func(m *Manifest) { m.Size = -1; m.Blocks = nil },
		"bad block_size": func(m *Manifest) { m.BlockSize = 3000000 },
	}
	for name, breakIt := range breakers {
		m := validV2(3<<20, 5<<20, 12345)
		m.FileHash = fh
		breakIt(m)
		if err := m.Validate(); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
	// Single-chunk manifests need their own base (index 1/2 breakers above
	// would be out of range).
	single := validV2(100)
	single.FileHash = fh
	if err := single.Validate(); err != nil {
		t.Errorf("single short chunk should be valid: %v", err)
	}
	empty := validV2()
	if err := empty.Validate(); err != nil {
		t.Errorf("empty v2 should be valid: %v", err)
	}
	empty.Size = 1
	if err := empty.Validate(); err == nil {
		t.Errorf("empty blocks with size>0: expected error")
	}
}

// TestUnknownAlgoAcceptedStructurally locks the layering decision: proto
// validates wire structure, while which algos this daemon can cut is enforced
// by the chunker package and its consumers (ADR-019).
func TestUnknownAlgoAcceptedStructurally(t *testing.T) {
	m := validV2(3 << 20)
	m.Chunking.Algo = "future-cdc-v9"
	if err := m.Validate(); err != nil {
		t.Errorf("unknown algo should pass structural validation: %v", err)
	}
}

// TestV1FixtureDecode decodes a byte-exact v1 document as stored by M1–M4
// binaries: no chunking/off/chunk_hash/file_hash. Offsets derive canonically.
func TestV1FixtureDecode(t *testing.T) {
	k0 := v2Key('a')
	k1 := v2Key('b')
	k2 := v2Key('c')
	doc := `{
  "version": 7,
  "file_uuid": "0192f3a4-b5c6-7890-abcd-ef0123456789",
  "space": "projects",
  "path": "renders/shot_010.mov",
  "size": 8388609,
  "block_size": 4194304,
  "mtime_unix": 1779000000,
  "writer": "ospacefsd@host-a",
  "blocks": [
    {"idx": 0, "key": "` + k0 + `", "len": 4194304},
    {"idx": 1, "key": "` + k1 + `", "len": 4194304},
    {"idx": 2, "key": "` + k2 + `", "len": 1}
  ]
}`
	m := mustV2Decode(t, []byte(doc))
	if m.IsCDC() {
		t.Error("v1 fixture must not be CDC")
	}
	if m.Blocks[0].Off != 0 || m.Blocks[1].Off != testBS || m.Blocks[2].Off != 2*testBS {
		t.Errorf("v1 offsets not derived: %+v", m.Blocks)
	}
	off, length, ok := m.BlockSpan(1)
	if !ok || off != testBS || length != testBS {
		t.Errorf("v1 span = (%d,%d,%v)", off, length, ok)
	}
	if off, length, ok := m.BlockSpan(2); !ok || off != 2*testBS || length != 1 {
		t.Errorf("v1 tail span = (%d,%d,%v)", off, length, ok)
	}
}

// TestV1DecodeOverwritesBogusOff locks the canonical-v1 rule: stored "off"
// values in a chunking-less document are overwritten by idx × block_size,
// never trusted.
func TestV1DecodeOverwritesBogusOff(t *testing.T) {
	m := validManifest(2*testBS + 7)
	m.Blocks[1].Off = 12345
	raw := mustV2Encode(t, m)
	if !strings.Contains(string(raw), `"off": 12345`) {
		t.Fatal("fixture did not carry the bogus off")
	}
	back := mustV2Decode(t, raw)
	if back.Blocks[1].Off != testBS {
		t.Errorf("bogus v1 off survived decode: %d", back.Blocks[1].Off)
	}
}

func TestV1NullChunkingAndUnknownFields(t *testing.T) {
	doc := `{"version":1,"file_uuid":"x","space":"s","path":"p","size":0,
	  "block_size":4194304,"mtime_unix":0,"blocks":[],"chunking":null,
	  "future_field":{"nested":[1,2,3]}}`
	m := mustV2Decode(t, []byte(doc))
	if m.IsCDC() {
		t.Error("explicit null chunking must decode as v1")
	}
}

func TestBlockSpanV2(t *testing.T) {
	m := validV2(3<<20, 5<<20, 100)
	var covered int64
	for i := range m.Blocks {
		off, length, ok := m.BlockSpan(int64(i))
		if !ok || off != covered || length != m.Blocks[i].Len {
			t.Fatalf("block %d span (%d,%d,%v), want off %d len %d",
				i, off, length, ok, covered, m.Blocks[i].Len)
		}
		covered += length
	}
	if covered != m.Size {
		t.Errorf("covered %d, want %d", covered, m.Size)
	}
	if _, _, ok := m.BlockSpan(-1); ok {
		t.Error("negative idx should not be ok")
	}
	if _, _, ok := m.BlockSpan(int64(len(m.Blocks))); ok {
		t.Error("past-end idx should not be ok")
	}
	// Clamp behavior on an inconsistent (unvalidated) struct.
	odd := validV2(3 << 20)
	odd.Size = 100
	if _, length, ok := odd.BlockSpan(0); !ok || length != 100 {
		t.Errorf("clamp span = (%d,%v), want (100,true)", length, ok)
	}
}

func TestIsCDC(t *testing.T) {
	if validManifest(10).IsCDC() {
		t.Error("v1 must not be CDC")
	}
	if !validV2(10).IsCDC() {
		t.Error("v2 must be CDC")
	}
}

func TestBuildManifestSetsOff(t *testing.T) {
	payload := bytes.Repeat([]byte{7}, int(testBS)+42)
	m, _ := BuildManifest("s", "u", "p", payload, testBS, 1)
	for i, b := range m.Blocks {
		if b.Off != int64(i)*testBS {
			t.Fatalf("block %d off %d, want %d", i, b.Off, int64(i)*testBS)
		}
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("built manifest invalid: %v", err)
	}
}

func TestDecodeRejectsMoreGarbage(t *testing.T) {
	for _, doc := range []string{
		`null`, `"str"`, `[1,2]`,
	} {
		if _, err := Decode(strings.NewReader(doc)); err == nil {
			t.Errorf("doc %q: expected error", doc)
		}
	}
}
