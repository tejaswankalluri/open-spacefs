package nfs

import (
	"context"
	"io"
	"strconv"
	"syscall"

	lru "github.com/hashicorp/golang-lru/v2"

	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
)

// caches memoizes manifests-opened-as-readers and whole blocks per backend.
// go-nfs re-Opens the file for every kernel READ op; without these caches each
// 64 KiB read would cost a manifest GET + block GET against object storage.
// This is an interim in-process cache; M2 adds the real on-disk sparse block
// cache (architecture.md §4.4) underneath fscore, after which this shrinks to
// reader reuse only.
type caches struct {
	readers *lru.Cache[string, *fscore.FileReader] // key: file path
	blocks  *lru.Cache[string, []byte]             // key: file path + "#" + idx
}

func newCaches() *caches {
	readers, _ := lru.New[string, *fscore.FileReader](256)
	blocks, _ := lru.New[string, []byte](64) // 64 × 4 MiB ≈ 256 MiB ceiling
	return &caches{readers: readers, blocks: blocks}
}

func (c *caches) reader(p string, open func() (*fscore.FileReader, error)) (*fscore.FileReader, error) {
	if r, ok := c.readers.Get(p); ok {
		return r, nil
	}
	r, err := open()
	if err != nil {
		return nil, err
	}
	c.readers.Add(p, r)
	return r, nil
}

func (c *caches) block(key string, load func() ([]byte, error)) ([]byte, error) {
	if b, ok := c.blocks.Get(key); ok {
		return b, nil
	}
	b, err := load()
	if err != nil {
		return nil, err
	}
	c.blocks.Add(key, b)
	return b, nil
}

func (b *backend) cachedReader(p string) (*fscore.FileReader, error) {
	return b.caches.reader(p, func() (*fscore.FileReader, error) {
		n, err := b.node(p)
		if err != nil {
			return nil, err
		}
		if n.IsDir || n.File == nil {
			return nil, syscall.EISDIR
		}
		return fscore.OpenReader(context.Background(), b.backend, n.File)
	})
}

// readThrough serves p[offset:offset+len(dst)] from memoized blocks.
func (b *backend) readThrough(p string, dst []byte, offset int64) (int, error) {
	r, err := b.cachedReader(p)
	if err != nil {
		return 0, err
	}
	size := r.Size()
	if offset >= size {
		return 0, io.EOF
	}
	end := offset + int64(len(dst))
	if end > size {
		end = size
	}
	total := 0
	for off := offset; off < end; {
		idx := off / blockSizeOf(r)
		block, err := b.caches.block(cacheKey(p, idx), func() ([]byte, error) {
			return r.ReadBlock(context.Background(), idx)
		})
		if err != nil {
			return total, err
		}
		start := off - idx*blockSizeOf(r)
		n := copy(dst[total:], block[start:])
		total += n
		off += int64(n)
	}
	return total, nil
}

func cacheKey(p string, idx int64) string {
	return p + "#" + strconv.FormatInt(idx, 10)
}
