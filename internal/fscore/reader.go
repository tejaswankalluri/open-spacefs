package fscore

import (
	"context"
	"fmt"
	"io"
	"sort"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// FetchManifest loads and validates a file's manifest from object storage.
func FetchManifest(ctx context.Context, b store.Backend, space, fileUUID string) (*proto.Manifest, error) {
	rc, err := b.Get(ctx, proto.ManifestKey(space, fileUUID), 0, -1)
	if err != nil {
		return nil, fmt.Errorf("fscore: fetch manifest %s: %w", fileUUID, err)
	}
	defer rc.Close()
	man, err := proto.Decode(rc)
	if err != nil {
		return nil, fmt.Errorf("fscore: manifest %s: %w", fileUUID, err)
	}
	return man, nil
}

// FileReader serves positioned reads for one immutable file by streaming the
// required byte ranges from object storage (no caching — M1 semantics; the
// sparse block cache lands in M2 around this type).
type FileReader struct {
	b     store.Backend
	space string
	man   *proto.Manifest
}

// OpenReader fetches the manifest for f and returns a reader.
func OpenReader(ctx context.Context, b store.Backend, f *FileEntry) (*FileReader, error) {
	man, err := FetchManifest(ctx, b, f.Space, f.UUID)
	if err != nil {
		return nil, err
	}
	return &FileReader{b: b, space: f.Space, man: man}, nil
}

// Size reports the file size per its manifest.
func (r *FileReader) Size() int64 { return r.man.Size }

// Version reports the version of its manifest.
func (r *FileReader) Version() int64 { return r.man.Version }

// ReadAt implements io.ReaderAt over block spans. Safe for concurrent use;
// each call is independent and stateless.
func (r *FileReader) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, fmt.Errorf("fscore: negative offset %d", off)
	}
	size := r.man.Size
	if off >= size {
		return 0, io.EOF
	}
	ctx := context.Background()

	total := 0
	for len(p) > 0 && off < size {
		idx, spanOff, spanLen, ok := r.ChunkAt(off)
		if !ok {
			return total, fmt.Errorf("fscore: no chunk covers offset %d", off)
		}
		rel := off - spanOff
		want := int64(len(p))
		if rel+want > spanLen {
			want = spanLen - rel
		}
		if end := off + want; end > size { // final block tail clamp
			want = size - off
		}
		rc, err := r.b.Get(ctx,
			proto.BlockKey(r.space, r.man.Blocks[idx].Key), rel, want)
		if err != nil {
			return total, fmt.Errorf("fscore: read block %d: %w", idx, err)
		}
		n, err := io.ReadFull(rc, p[:want])
		rc.Close()
		total += n
		p = p[n:]
		off += int64(n)
		if err != nil {
			return total, fmt.Errorf("fscore: short read block %d: %w", idx, err)
		}
	}
	if len(p) > 0 && off >= size {
		return total, io.EOF
	}
	return total, nil
}

// ReadBlock returns the full logical bytes of block idx (final block short).
// Callers typically memoize this; see internal/vfs/nfs.
func (r *FileReader) ReadBlock(ctx context.Context, idx int64) ([]byte, error) {
	if idx < 0 || idx >= int64(len(r.man.Blocks)) {
		return nil, fmt.Errorf("fscore: block %d out of range", idx)
	}
	_, length, ok := r.man.BlockSpan(idx)
	if !ok {
		return nil, fmt.Errorf("fscore: block %d span", idx)
	}
	rc, err := r.b.Get(ctx, proto.BlockKey(r.space, r.man.Blocks[idx].Key), 0, length)
	if err != nil {
		return nil, fmt.Errorf("fscore: fetch block %d: %w", idx, err)
	}
	defer rc.Close()
	buf := make([]byte, length)
	if _, err := io.ReadFull(rc, buf); err != nil {
		return nil, fmt.Errorf("fscore: read block %d: %w", idx, err)
	}
	return buf, nil
}

// BlockCount exposes how many blocks cover the file.
func (r *FileReader) BlockCount() int64 { return int64(len(r.man.Blocks)) }

// ChunkAt maps a file offset to its chunk (index, file offset, length) by
// binary search over stored chunk offsets. Valid for fixed and
// content-defined manifests alike (v1 offsets derive at decode).
func (r *FileReader) ChunkAt(off int64) (idx, coff, clen int64, ok bool) {
	blocks := r.man.Blocks
	if off < 0 || off >= r.man.Size || len(blocks) == 0 {
		return 0, 0, 0, false
	}
	i := sort.Search(len(blocks), func(i int) bool {
		return blocks[i].Off+blocks[i].Len > off
	})
	if i >= len(blocks) || off < blocks[i].Off {
		return 0, 0, 0, false // gap: only possible in an unvalidated manifest
	}
	return int64(i), blocks[i].Off, blocks[i].Len, true
}

// BlockSize exposes the manifest block size.
func (r *FileReader) BlockSize() int64 { return r.man.BlockSize }
