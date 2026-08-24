// Package proto defines the on-storage wire types of Open-SpaceFS: file
// manifests and block addressing. The manifest is the single source of truth
// for a file's content mapping (architecture.md §4.2). Field names are part
// of the storage contract — never rename them without a migration ADR.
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

// Block references one immutable chunk in object storage.
type Block struct {
	Idx int64  `json:"idx"` // 0-based, sequential
	Key string `json:"key"` // object-store key suffix: hex sha256 of block bytes
	Len int64  `json:"len"` // actual byte length; last block may be short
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
}

// ManifestKey is the object key of a file's manifest document.
func ManifestKey(space, fileUUID string) string {
	return fmt.Sprintf("spaces/%s/files/%s.manifest.json", space, fileUUID)
}

// BlockKey is the object key of one content-addressed block.
func BlockKey(space, hashHex string) string {
	return fmt.Sprintf("spaces/%s/blocks/%s", space, hashHex)
}

// NumBlocks returns how many blocks cover size at the given block size.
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
		m.Blocks = append(m.Blocks, Block{Idx: i, Key: key, Len: end - start})
		blobs[key] = chunk
	}
	return m, blobs
}

// BlockSpan returns the byte range [off, off+len) covered by block idx.
func (m *Manifest) BlockSpan(idx int64) (off, length int64, ok bool) {
	if idx < 0 || idx >= int64(len(m.Blocks)) {
		return 0, 0, false
	}
	off = idx * m.BlockSize
	length = m.Blocks[idx].Len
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
func Decode(r io.Reader) (*Manifest, error) {
	dec := json.NewDecoder(r)
	var m Manifest
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("proto: decode manifest: %w", err)
	}
	if err := m.Validate(); err != nil {
		return nil, fmt.Errorf("proto: %w", err)
	}
	return &m, nil
}

// Validate enforces the manifest invariants documented in architecture §4.2:
// blocks are sequential and contiguous, non-final blocks are exactly
// BlockSize, the sum of lengths equals Size, keys are lowercase hex sha256.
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
