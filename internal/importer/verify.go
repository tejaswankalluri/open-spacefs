package importer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/tejaswankalluri/open-spacefs/internal/chunkcache"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/pack"
	"github.com/tejaswankalluri/open-spacefs/internal/readpath"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// VerifyOptions says how much file data Verify downloads: none by default.
type VerifyOptions struct {
	// SampleFiles is how many files, chosen at random, are read through the new
	// read path. This checks their blocks against their hashes.
	SampleFiles int
	// SampleBytes bounds the bytes read. Of a file that does not fit, only a part
	// is read. The default is 100 MiB. Blocks are read whole, so up to 64 MiB more
	// per file may be downloaded.
	SampleBytes int64
}

// VerifyReport is the result of Verify.
type VerifyReport struct {
	Report
	// Differences between the new drive and the files that can be imported from the
	// old one, and samples that could not be read.
	Differences []string

	SampledFiles int
	SampledBytes int64

	accept string
}

// OK reports whether the new drive is finished and equal to the old one, and the
// Problems are none or exactly those of Options.Accept.
func (r *VerifyReport) OK() bool {
	id := r.ProblemsID()
	return r.Finished && len(r.Differences) == 0 && (id == "" || id == r.accept)
}

// Verify reads both drives anew and compares them. It changes nothing. It is meant
// for the time between an import and the first use: later changes in either drive
// are differences, too. If the import was finished with Options.Accept, give Verify
// the same.
func Verify(ctx context.Context, o Options, v VerifyOptions) (rep *VerifyReport, err error) {
	start := time.Now()
	b, err := o.prepare()
	if err != nil {
		return nil, err
	}
	if v.SampleBytes <= 0 {
		v.SampleBytes = 100 << 20
	}
	st, err := readState(ctx, &o, b)
	if err != nil {
		return nil, err
	}

	old := o.old(b)
	list, err := old.list(ctx)
	if err != nil {
		return nil, err
	}
	rep = &VerifyReport{accept: o.Accept, Report: Report{Space: o.Space, Finished: st.finished, Resumed: st.started, Rounds: 1}}
	defer func() { rep.Used, rep.Elapsed = b.used(), time.Since(start) }()
	t, problems, err := look(ctx, old, list, &rep.Report)
	if err != nil {
		return rep, err
	}
	sortProblems(rep.Notices)

	if err := st.loadPages(ctx, old, func(path string, err error) {
		rep.Differences = append(rep.Differences, fmt.Sprintf("%q: block list: %v", path, err))
	}); err != nil {
		return rep, err
	}
	c, err := st.compare(t, unclear(problems))
	if err != nil {
		return rep, err
	}
	_, kept, err := old.leftovers(ctx, c)
	if err != nil {
		return rep, err
	}
	rep.Problems = explain(problems, c.problems)
	sortProblems(rep.Problems)
	for _, ch := range c.changes {
		rep.Differences = append(rep.Differences, st.describe(t, ch))
	}
	err = rep.sample(ctx, &o, b, st, t, kept, v)
	if rep.SampledFiles > 0 {
		rep.Warnings[0] = fmt.Sprintf("The data of %d of %d files was read and checked (%d bytes).",
			rep.SampledFiles, rep.Files+len(kept), rep.SampledBytes)
	}
	return rep, err
}

// loadPages reads the block lists that are stored in packs and replaces their
// sums by those of the lists. bad is told which are damaged.
func (s *state) loadPages(ctx context.Context, old *oldDrive, bad func(string, error)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for ino, n := range s.nodes {
		if n.paged == nil {
			continue
		}
		pages := make([][]metalog.Chunk, len(n.paged.Pages))
		g, gctx := errgroup.WithContext(ctx)
		g.SetLimit(old.parallel)
		for i, p := range n.paged.Pages {
			g.Go(func() (err error) {
				pages[i], err = readPage(gctx, old, p)
				return err
			})
		}
		if err := g.Wait(); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !isDamage(err) {
				return fmt.Errorf("importer: read the block list of %q: %w", s.path(ino), err)
			}
			bad(s.path(ino), err)
			continue
		}
		var l listSum
		for _, chunks := range pages {
			for i := range chunks {
				l.add(chunks[i].Hash, chunks[i].Len)
			}
		}
		n.sum = l.done()
	}
	return nil
}

// isDamage tells what is wrong in the bucket from a connection that failed, which
// says nothing about the drive.
func isDamage(err error) bool {
	return store.IsNotFound(err) || errors.Is(err, readpath.ErrMissing) || errors.Is(err, readpath.ErrInvalid) ||
		errors.Is(err, pack.ErrCorrupt) || errors.Is(err, pack.ErrUnsupported) || errors.Is(err, metalog.ErrCorrupt)
}

func readPage(ctx context.Context, old *oldDrive, p metalog.Page) ([]metalog.Chunk, error) {
	data := make([]byte, p.Ref.StoredLen)
	if err := old.retry(ctx, func(ctx context.Context) error {
		rc, err := old.b.Get(ctx, pack.Key(old.space, p.Ref.Pack), p.Ref.Off, p.Ref.StoredLen)
		if err != nil {
			return err
		}
		defer rc.Close()
		_, err = io.ReadFull(rc, data)
		return err
	}); err != nil {
		return nil, err
	}
	if err := p.Ref.Check(data); err != nil {
		return nil, err
	}
	return p.Decode(data)
}

// sample reads some files the way the new drive will.
func (r *VerifyReport) sample(ctx context.Context, o *Options, b *counted, st *state, t *tree, kept []keptFile, v VerifyOptions) error {
	all := len(t.files) + len(kept)
	n := min(v.SampleFiles, all)
	if n <= 0 {
		return nil
	}
	cache, err := chunkcache.Open(chunkcache.Options{RAMBytes: 64 << 20})
	if err != nil {
		return fmt.Errorf("importer: %w", err)
	}
	defer cache.Close()
	f, err := readpath.New(readpath.Options{Space: o.Space, Backend: b, Cache: cache})
	if err != nil {
		return fmt.Errorf("importer: %w", err)
	}
	defer f.Close()

	left := v.SampleBytes
	buf := make([]byte, 1<<20)
	for _, i := range rand.Perm(all)[:n] {
		var file keptFile
		if i < len(t.files) {
			content, ok := st.contentOf(t, i)
			if !ok {
				continue // already a difference
			}
			file = keptFile{t.files[i].path, content}
		} else {
			file = kept[i-len(t.files)]
		}
		h, err := f.Open(file.content)
		if err != nil {
			r.Differences = append(r.Differences, fmt.Sprintf("%q: read: %v", file.path, err))
			continue
		}
		// Of a file that is too large, a piece at a random place.
		from, size := int64(0), min(file.content.Size, max(left, 1))
		if size < file.content.Size {
			from = rand.N(file.content.Size - size + 1)
		}
		for off := from; off < from+size; {
			var got int
			got, err = h.ReadAt(ctx, buf[:min(int64(len(buf)), from+size-off)], off)
			off += int64(got)
			r.SampledBytes += int64(got)
			if err != nil && !(errors.Is(err, io.EOF) && off == file.content.Size) {
				break
			}
			err = nil
		}
		h.Close()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil && !isDamage(err) {
			return fmt.Errorf("importer: read %q: %w", file.path, err)
		}
		if err != nil {
			r.Differences = append(r.Differences, fmt.Sprintf("%q: read: %v", file.path, err))
		}
		r.SampledFiles++
		if left -= size; left <= 0 {
			break
		}
	}
	return nil
}

// contentOf returns the content of file i of t as the new drive has it. The state
// has only the sum of a chunk list. If that is right, so is the list of the old
// drive.
func (s *state) contentOf(t *tree, i int) (metalog.Content, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	f := t.files[i]
	var path []string
	for d := t.in[i]; d >= 0; d = t.folders[d].parent {
		path = append(path, t.folders[d].name)
	}
	n := s.nodes[metalog.RootIno]
	for j := len(path) - 1; j >= 0 && n != nil; j-- {
		n = s.nodes[n.kids[path[j]]]
	}
	if n != nil {
		n = s.nodes[n.kids[baseName(f.path)]]
	}
	if n == nil || n.typ != metalog.TypeFile {
		return metalog.Content{}, false
	}
	if same, err := n.holds(f); err != nil || !same {
		return metalog.Content{}, false
	}
	if n.paged != nil {
		return *n.paged, true
	}
	return metalog.NewContent(f.chunks(0, len(f.blocks))...), true
}
