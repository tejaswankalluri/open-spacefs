// Package proto defines the on-storage wire types of Open-SpaceFS: file
// manifests and block addressing. The manifest is the single source of truth
// for a file's content mapping (architecture.md §4.2). Field names are part
// of the storage contract — never rename them without a migration ADR.
//
// Two manifest generations exist (ADR-019):
//   - v1 (M1–M4): fixed-size blocks. No "chunking" object; block offsets are
//     implied (idx × block_size). Decode derives Off so all downstream code
//     reads stored offsets uniformly.
//   - v2 (M5): content-defined chunks. "chunking" carries the exact algorithm
//     string plus target/min/max; every block stores its explicit byte offset.
package proto

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

const (
	MinBlockSize = int64(512) << 10
	MaxBlockSize = int64(64) << 20
	HashHexLen   = 64 // hex sha256
)

const (
	// ChunkHashSHA256 is the only supported per-chunk hash. Chunk keys are
	// hex sha256 of chunk bytes in both generations, so existing blocks stay
	// valid across the v1→v2 migration with no key rewrite.
	ChunkHashSHA256 = "sha256"
	// FileHashPrefix prefixes whole-file identity hashes
	// ("blake3-<64 hex>", T5-06 computes them; T5-02 only fixes the format).
	FileHashPrefix = "blake3-"
)

// Block references one immutable chunk in object storage.
type Block struct {
	Idx int64  `json:"idx"` // 0-based, sequential
	Off int64  `json:"off"` // byte offset of this chunk in the file
	Key string `json:"key"` // object-store key suffix: hex sha256 of block bytes
	Len int64  `json:"len"` // actual byte length; last block may be short
}

// ChunkingParams records the content-defined chunking that cut a v2
// manifest's blocks. Nil means v1 fixed-size blocks (block_size rules).
// The Algo string is exact and versioned (e.g. "fastcdc-v1.0.0"): the legacy
// unversioned "fastcdc" cuts different boundaries at identical sizes and must
// never appear here. Proto validates structure only (non-empty algo,
// consistent sizes); which algos this daemon can *cut* is enforced by the
// chunker package and its consumers.
type ChunkingParams struct {
	Algo   string `json:"algo"`
	Target int64  `json:"target_size"`
	Min    int64  `json:"min_size"`
	Max    int64  `json:"max_size"`
}

// Manifest describes one file. Immutable once written; edits create a new
// version (CAS by Version).
type Manifest struct {
	Version   int64   `json:"version"`
	FileUUID  string  `json:"file_uuid"`
	Space     string  `json:"space"`
	Path      string  `json:"path"` // slash-separated, no leading/trailing slash
	Size      int64   `json:"size"`
	BlockSize int64   `json:"block_size"`
	MtimeUnix int64   `json:"mtime_unix"`
	Writer    string  `json:"writer,omitempty"` // daemon@host identifier
	Blocks    []Block `json:"blocks"`
	// V2 fields (M5): absent/nil Chunking means v1 fixed blocks.
	Chunking  *ChunkingParams `json:"chunking,omitempty"`
	ChunkHash string          `json:"chunk_hash,omitempty"` // "" = sha256 (v1 default)
	FileHash  string          `json:"file_hash,omitempty"`  // "" = absent (v1); else blake3-<hex>
}

// IsCDC reports whether the manifest uses content-defined chunks (v2).
func (m *Manifest) IsCDC() bool { return m.Chunking != nil }

// ManifestKey is the object key of a file's manifest document.
func ManifestKey(space, fileUUID string) string {
	return fmt.Sprintf("spaces/%s/files/%s.manifest.json", space, fileUUID)
}

// BlockKey is the object key of one content-addressed block.
func BlockKey(space, hashHex string) string {
	return fmt.Sprintf("spaces/%s/blocks/%s", space, hashHex)
}

// NumBlocks returns how many fixed-size blocks cover size at the given block
// size (v1 geometry helper; v2 manifests carry explicit offsets instead).
func NumBlocks(size, blockSize int64) int64 {
	if size <= 0 {
		return 0
	}
	return (size + blockSize - 1) / blockSize
}

// BuildManifest chunks payload into blockSize blocks and returns the manifest
// plus the exact block payloads keyed by their hex sha256 (the object keys'
// final element). Callers upload each blob to BlockKey(space, key).
func BuildManifest(space, uuid, path string, payload []byte, blockSize int64, mtimeUnix int64) (*Manifest, map[string][]byte) {
	m := &Manifest{
		Version:   1,
		FileUUID:  uuid,
		Space:     space,
		Path:      path,
		Size:      int64(len(payload)),
		BlockSize: blockSize,
		MtimeUnix: mtimeUnix,
		Writer:    "proto.BuildManifest",
	}
	blobs := make(map[string][]byte)
	for i := int64(0); i*blockSize < int64(len(payload)) || i == 0; i++ {
		start := i * blockSize
		end := start + blockSize
		if end > int64(len(payload)) {
			end = int64(len(payload))
		}
		chunk := payload[start:end]
		sum := sha256.Sum256(chunk)
		key := hex.EncodeToString(sum[:])
		m.Blocks = append(m.Blocks, Block{Idx: i, Off: start, Key: key, Len: end - start})
		blobs[key] = chunk
	}
	return m, blobs
}

// BlockSpan returns the byte range [off, off+len) covered by block idx,
// clamped to the file size. Offsets come from the stored block (derived at
// decode for v1), so this is correct for both generations.
func (m *Manifest) BlockSpan(idx int64) (off, length int64, ok bool) {
	if idx < 0 || idx >= int64(len(m.Blocks)) {
		return 0, 0, false
	}
	off = m.Blocks[idx].Off
	length = m.Blocks[idx].Len
	if off < 0 {
		return 0, 0, false
	}
	if off+length > m.Size {
		length = m.Size - off
	}
	return off, length, true
}

// Encode writes the manifest as indented JSON (stable field order via struct).
func (m *Manifest) Encode(w io.Writer) error {
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return fmt.Errorf("proto: encode manifest: %w", err)
	}
	data = append(data, '\n')
	if _, err := w.Write(data); err != nil {
		return fmt.Errorf("proto: write manifest: %w", err)
	}
	return nil
}

// Decode reads and validates a manifest. Invalid documents are rejected here
// so downstream layers can trust the invariants (blocks contiguous, sizes exact).
// V1 documents (no "chunking" object) predate stored offsets: their block
// offsets are derived as idx × block_size, which is canonical v1 semantics —
// any "off" values present in such a document are overwritten, never trusted.
func Decode(r io.Reader) (*Manifest, error) {
	dec := json.NewDecoder(r)
	var m Manifest
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("proto: decode manifest: %w", err)
	}
	if m.Chunking == nil {
		for i := range m.Blocks {
			m.Blocks[i].Off = int64(i) * m.BlockSize
		}
	}
	if err := m.Validate(); err != nil {
		return nil, fmt.Errorf("proto: %w", err)
	}
	return &m, nil
}

// Validate enforces the manifest invariants documented in architecture §4.2.
// Common rules (both generations): version/uuid/space/path/size sanity,
// chunk_hash "" or "sha256", file_hash "" or "blake3-<64 hex>", sequential
// idx, lowercase hex sha256 keys, contiguous off/len covering exactly Size.
// Generation rules: v1 (Chunking == nil) requires block_size-sized non-final
// blocks; v2 requires block_size == chunking target with per-chunk lengths
// inside [min, max] (final chunk may be short).
func (m *Manifest) Validate() error {
	if m.Version < 1 {
		return fmt.Errorf("manifest version %d must be >= 1", m.Version)
	}
	if err := validateUUID(m.FileUUID); err != nil {
		return fmt.Errorf("file_uuid: %w", err)
	}
	if m.Space == "" {
		return fmt.Errorf("space must not be empty")
	}
	if err := validatePath(m.Path); err != nil {
		return fmt.Errorf("path %q: %w", m.Path, err)
	}
	if m.Size < 0 {
		return fmt.Errorf("size %d must be >= 0", m.Size)
	}
	if m.BlockSize < MinBlockSize || m.BlockSize > MaxBlockSize || m.BlockSize&(m.BlockSize-1) != 0 {
		return fmt.Errorf("block_size %d invalid (power of two, %d..%d)",
			m.BlockSize, MinBlockSize, MaxBlockSize)
	}
	if m.ChunkHash != "" && m.ChunkHash != ChunkHashSHA256 {
		return fmt.Errorf("chunk_hash %q unsupported (want %q or empty)", m.ChunkHash, ChunkHashSHA256)
	}
	if err := validateFileHash(m.FileHash); err != nil {
		return err
	}
	if m.Chunking == nil {
		return m.validateV1()
	}
	return m.validateV2()
}

// validateV1 enforces fixed-size geometry: exactly the blocks Size needs at
// BlockSize, non-final blocks exactly BlockSize, lengths summing to Size.
func (m *Manifest) validateV1() error {
	want := NumBlocks(m.Size, m.BlockSize)
	if int64(len(m.Blocks)) != want {
		return fmt.Errorf("%d blocks listed but size %d needs %d",
			len(m.Blocks), m.Size, want)
	}
	var total int64
	for i, b := range m.Blocks {
		if b.Idx != int64(i) {
			return fmt.Errorf("block %d has idx %d (must be sequential)", i, b.Idx)
		}
		if b.Off != int64(i)*m.BlockSize {
			return fmt.Errorf("block %d off %d, want %d (v1 fixed geometry)",
				i, b.Off, int64(i)*m.BlockSize)
		}
		if err := validateHash(b.Key); err != nil {
			return fmt.Errorf("block %d key: %w", i, err)
		}
		maxLen := m.BlockSize
		if int64(i) == want-1 {
			maxLen = m.Size - total // final block may be short
			if maxLen > m.BlockSize {
				maxLen = m.BlockSize
			}
		}
		if b.Len < 1 || b.Len > maxLen {
			return fmt.Errorf("block %d len %d out of range 1..%d", i, b.Len, maxLen)
		}
		total += b.Len
	}
	if total != m.Size {
		return fmt.Errorf("blocks sum to %d but size is %d", total, m.Size)
	}
	return nil
}

// validateV2 enforces content-defined geometry: chunking params consistent
// with block_size (= target), then per-chunk bounds with explicit offsets.
func (m *Manifest) validateV2() error {
	cp := m.Chunking
	if cp.Algo == "" {
		return fmt.Errorf("chunking.algo must not be empty")
	}
	for name, v := range map[string]int64{
		"chunking.target_size": cp.Target, "chunking.min_size": cp.Min, "chunking.max_size": cp.Max,
	} {
		if v < MinBlockSize || v > MaxBlockSize {
			return fmt.Errorf("%s %d out of range %d..%d", name, v, MinBlockSize, MaxBlockSize)
		}
	}
	if cp.Target&(cp.Target-1) != 0 {
		return fmt.Errorf("chunking.target_size %d must be a power of two", cp.Target)
	}
	if cp.Min >= cp.Target {
		return fmt.Errorf("chunking.min_size %d must be < target_size %d", cp.Min, cp.Target)
	}
	if cp.Max <= cp.Target {
		return fmt.Errorf("chunking.max_size %d must be > target_size %d", cp.Max, cp.Target)
	}
	if m.BlockSize != cp.Target {
		return fmt.Errorf("block_size %d must equal chunking.target_size %d (v2)",
			m.BlockSize, cp.Target)
	}
	if len(m.Blocks) == 0 {
		if m.Size != 0 {
			return fmt.Errorf("no blocks listed but size is %d", m.Size)
		}
		return nil
	}
	var total int64
	for i, b := range m.Blocks {
		if b.Idx != int64(i) {
			return fmt.Errorf("block %d has idx %d (must be sequential)", i, b.Idx)
		}
		if b.Off != total {
			return fmt.Errorf("block %d off %d breaks contiguity (want %d)", i, b.Off, total)
		}
		if err := validateHash(b.Key); err != nil {
			return fmt.Errorf("block %d key: %w", i, err)
		}
		last := i == len(m.Blocks)-1
		if b.Len < 1 || b.Len > cp.Max {
			return fmt.Errorf("block %d len %d out of range 1..%d", i, b.Len, cp.Max)
		}
		if !last && b.Len < cp.Min {
			return fmt.Errorf("block %d len %d below chunking.min_size %d (only the final chunk may be short)",
				i, b.Len, cp.Min)
		}
		total += b.Len
	}
	if total != m.Size {
		return fmt.Errorf("blocks sum to %d but size is %d", total, m.Size)
	}
	return nil
}

// validateFileHash enforces "" (v1 absent) or "blake3-<64 lowercase hex>".
// Hash computation lands in T5-06; this locks the wire format now.
func validateFileHash(s string) error {
	if s == "" {
		return nil
	}
	hexPart, ok := strings.CutPrefix(s, FileHashPrefix)
	if !ok {
		return fmt.Errorf("file_hash %q must start with %q", s, FileHashPrefix)
	}
	if len(hexPart) != HashHexLen {
		return fmt.Errorf("file_hash %q hex part must be %d chars", s, HashHexLen)
	}
	if hexPart != strings.ToLower(hexPart) {
		return fmt.Errorf("file_hash %q must be lowercase", s)
	}
	if _, err := hex.DecodeString(hexPart); err != nil {
		return fmt.Errorf("file_hash %q not valid hex: %v", s, err)
	}
	return nil
}

func validateUUID(s string) error {
	if s == "" {
		return fmt.Errorf("must not be empty")
	}
	if len(s) > 128 {
		return fmt.Errorf("too long")
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '-' || c == '_' || c >= '0' && c <= '9' ||
			c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' {
			continue
		}
		return fmt.Errorf("invalid character %q", rune(c))
	}
	return nil
}

func validatePath(p string) error {
	if p == "" {
		return fmt.Errorf("must not be empty")
	}
	if strings.HasPrefix(p, "/") || strings.HasSuffix(p, "/") {
		return fmt.Errorf("must be relative without trailing slash")
	}
	for _, seg := range strings.Split(p, "/") {
		switch seg {
		case "", ".", "..":
			return fmt.Errorf("invalid path element %q", seg)
		}
	}
	return nil
}

func validateHash(k string) error {
	if len(k) != HashHexLen {
		return fmt.Errorf("key %q must be %d-char hex sha256", k, HashHexLen)
	}
	if k != strings.ToLower(k) {
		return fmt.Errorf("key %q must be lowercase", k)
	}
	if _, err := hex.DecodeString(k); err != nil {
		return fmt.Errorf("key %q not valid hex: %v", k, err)
	}
	return nil
}
