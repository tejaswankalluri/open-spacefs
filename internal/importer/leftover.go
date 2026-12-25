package importer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"slices"
	"strings"

	"github.com/tejaswankalluri/open-spacefs/internal/chunkcache"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/readpath"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// keptFile is a file that is only in the new drive.
type keptFile struct {
	path    string
	content metalog.Content
}

// leftovers checks that the blocks of the leftovers of c exist. Those whose data is
// missing become another problem. It returns the blocks that were found and the
// files that have all of theirs. Without leftovers it costs nothing.
func (o *oldDrive) leftovers(ctx context.Context, c *comparison) (map[pack.Hash]int64, []keptFile, error) {
	if len(c.leftovers) == 0 {
		return nil, nil, nil
	}
	inos := make([]uint64, 0, len(c.leftovers))
	for _, ino := range c.leftovers {
		inos = append(inos, ino)
	}
	contents, err := readContents(ctx, o.b, o.space, inos)
	if err != nil {
		return nil, nil, err
	}
	lists := map[int][]metalog.Chunk{}
	sizes := map[pack.Hash]int64{}
	for i, ino := range c.leftovers {
		content, ok := contents[ino]
		if !ok { // it changed this moment
			return nil, nil, fmt.Errorf("%w: %q", ErrForeign, c.problems[i].Path)
		}
		chunks := slices.Clone(content.Chunks)
		for _, p := range content.Pages {
			err := o.retry(ctx, func(ctx context.Context) error {
				page, err := readPage(ctx, o.b, o.space, p)
				if err == nil {
					chunks = append(chunks, page...)
				}
				return err
			})
			if err != nil {
				return nil, nil, fmt.Errorf("importer: block list of %q: %w", c.problems[i].Path, err)
			}
		}
		lists[i] = chunks
		for _, k := range chunks {
			if k.Kind == metalog.ChunkLegacy {
				sizes[k.Hash] = -1
			}
		}
	}
	if err := o.eachBlock(ctx, func(h pack.Hash, size int64) {
		if _, ok := sizes[h]; ok {
			sizes[h] = size
		}
	}); err != nil {
		return nil, nil, err
	}
	found := map[pack.Hash]int64{}
	var kept []keptFile
	for i, chunks := range lists {
		missing := 0
		for _, k := range chunks {
			switch {
			case k.Kind != metalog.ChunkLegacy:
			case sizes[k.Hash] == k.Len:
				found[k.Hash] = k.Len
			default:
				missing++
			}
		}
		p := &c.problems[i]
		if missing > 0 {
			p.Kind = LeftoverNoData
			p.Detail = fmt.Sprintf("%d of %d blocks are missing or have a wrong size, the file cannot be read", missing, len(chunks))
			continue
		}
		kept = append(kept, keptFile{p.Path, contents[c.leftovers[i]]})
	}
	return found, kept, nil
}

// readContents reads the whole log again to get the contents of a few files, which
// state does not keep.
func readContents(ctx context.Context, b store.Backend, space string, inos []uint64) (map[uint64]metalog.Content, error) {
	mem := metalog.NewMemState()
	log, err := metalog.Open(ctx, metalog.Config{Backend: b, Space: space, State: mem})
	if err != nil {
		return nil, openError(ctx, b, space, err)
	}
	err = log.CatchUp(ctx)
	_ = log.Close(ctx) // nothing was submitted
	if err != nil {
		return nil, openError(ctx, b, space, err)
	}
	out := map[uint64]metalog.Content{}
	return out, mem.View(ctx, func(v metalog.View) error {
		for _, ino := range inos {
			c, err := v.Content(ino)
			if err != nil {
				return err
			}
			if c != nil {
				out[ino] = *c
			}
		}
		return nil
	})
}

// onlyHere returns the files that only the new drive can still give: those that an
// import kept because the old drive has lost or damaged their manifests. damaged says
// whether it has any such manifests. Only that is known if st is nil.
func onlyHere(ctx context.Context, o *Options, b *counted, st *state) (kept []keptFile, damaged bool, err error) {
	old := o.old(b)
	list, err := old.list(ctx)
	if err != nil {
		return nil, false, err
	}
	t, problems, err := look(ctx, old, list, &Report{})
	if err != nil {
		return nil, false, err
	}
	if st == nil {
		return nil, unclear(problems), nil
	}
	c, err := st.compare(t, unclear(problems))
	if err != nil {
		return nil, false, err
	}
	_, kept, err = old.leftovers(ctx, c)
	return kept, unclear(problems), err
}

// readState reads the log of the new drive.
func readState(ctx context.Context, o *Options, b *counted) (*state, error) {
	st := newState()
	log, err := metalog.Open(ctx, metalog.Config{Backend: b, Space: o.Space, Host: o.Host, State: st})
	if errors.Is(err, metalog.ErrNoLog) {
		return nil, ErrNotImported
	}
	if err != nil {
		return nil, openError(ctx, b, o.Space, err)
	}
	err = log.CatchUp(ctx)
	_ = log.Close(ctx) // nothing was submitted
	if err != nil {
		return nil, openError(ctx, b, o.Space, err)
	}
	return st, nil
}

// CopyOut copies files that would be lost if GoBack removed the new drive into the
// local folder dir, which must exist: those that something else than an import
// created or changed, and those that the old drive does not have any more. It is
// meant for a drive that cannot be mounted because its import is unfinished. It
// returns the paths of the copies, and never overwrites a local file. Links and
// empty folders are not copied.
func CopyOut(ctx context.Context, o Options, dir string) (copied []string, err error) {
	b, err := o.prepare()
	if err != nil {
		return nil, err
	}
	st, err := readState(ctx, &o, b)
	if err != nil {
		return nil, err
	}
	files, _, err := onlyHere(ctx, &o, b, st)
	if err != nil {
		return nil, err
	}
	paths := map[string]bool{}
	for _, f := range files {
		paths[f.path] = true
	}
	var inos []uint64
	for ino := range st.touched {
		if n := st.nodes[ino]; n != nil && n.typ == metalog.TypeFile && !paths[st.path(ino)] {
			inos = append(inos, ino)
		}
	}
	if len(inos) > 0 {
		contents, err := readContents(ctx, b, o.Space, inos)
		if err != nil {
			return nil, err
		}
		for ino, c := range contents {
			files = append(files, keptFile{st.path(ino), c})
		}
	}
	if len(files) == 0 {
		return nil, nil
	}
	slices.SortFunc(files, func(a, b keptFile) int { return strings.Compare(a.path, b.path) })
	root, err := os.OpenRoot(dir) // no name can lead out of it
	if err != nil {
		return nil, fmt.Errorf("importer: %w", err)
	}
	defer root.Close()
	cache, err := chunkcache.Open(chunkcache.Options{RAMBytes: 64 << 20})
	if err != nil {
		return nil, fmt.Errorf("importer: %w", err)
	}
	defer cache.Close()
	fetch, err := readpath.New(readpath.Options{Space: o.Space, Backend: b, Cache: cache})
	if err != nil {
		return nil, fmt.Errorf("importer: %w", err)
	}
	defer fetch.Close()
	var failed []error // one bad file must not keep the others from being saved
	for _, f := range files {
		if err := copyOut(ctx, fetch, root, f.path, f.content); err != nil {
			if ctx.Err() != nil {
				return copied, ctx.Err()
			}
			failed = append(failed, fmt.Errorf("importer: copy %q: %w", f.path, err))
			continue
		}
		copied = append(copied, f.path)
	}
	return copied, errors.Join(failed...)
}

func copyOut(ctx context.Context, fetch *readpath.Fetcher, root *os.Root, name string, c metalog.Content) (err error) {
	in, err := fetch.Open(c)
	if err != nil {
		return err
	}
	defer in.Close()
	if err := root.MkdirAll(path.Dir(name), 0o755); err != nil {
		return err
	}
	out, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := out.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			_ = root.Remove(name)
		}
	}()
	buf := make([]byte, 1<<20)
	for off := int64(0); off < c.Size; {
		n, err := in.ReadAt(ctx, buf[:min(int64(len(buf)), c.Size-off)], off)
		if n == 0 && err != nil {
			return err
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if _, err := out.Write(buf[:n]); err != nil {
			return err
		}
		off += int64(n)
	}
	return out.Sync()
}
