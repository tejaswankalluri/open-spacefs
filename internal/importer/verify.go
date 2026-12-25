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
	st := newState()
	log, err := metalog.Open(ctx, metalog.Config{Backend: b, Space: o.Space, Host: o.Host, State: st})
	if errors.Is(err, metalog.ErrNoLog) {
		return nil, ErrNotImported
	}
	if err != nil {
		return nil, fmt.Errorf("importer: open the new drive: %w", err)
	}
	err = log.CatchUp(ctx)
	_ = log.Close(ctx) // nothing was submitted

	if err != nil {
		return nil, fmt.Errorf("importer: read the new drive: %w", err)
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

	if err := st.loadPages(ctx, b, o.Space, o.Parallel, func(path string, err error) {
		rep.Differences = append(rep.Differences, fmt.Sprintf("%q: block list: %v", path, err))
	}); err != nil {
		return rep, err
	}
	c, err := st.compare(t, unclear(problems))
	if err != nil {
		return rep, err
	}
	rep.Problems = append(problems, c.problems...)
	sortProblems(rep.Problems)
	for _, ch := range c.changes {
		rep.Differences = append(rep.Differences, st.describe(t, ch))
	}
	err = rep.sample(ctx, &o, b, st, t, v)
	if rep.SampledFiles > 0 {
		rep.Warnings[0] = fmt.Sprintf("The data of %d of %d files was read and checked (%d of %d bytes).",
			rep.SampledFiles, rep.Files, rep.SampledBytes, rep.Bytes)
	}
	return rep, err
}

// loadPages reads the block lists that are stored in packs and replaces their
// sums by those of the lists. bad is told which cannot be read.
func (s *state) loadPages(ctx context.Context, b *counted, space string, parallel int, bad func(string, error)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for ino, n := range s.nodes {
		if n.paged == nil {
			continue
		}
		pages := make([][]metalog.Chunk, len(n.paged.Pages))
		g, gctx := errgroup.WithContext(ctx)
		g.SetLimit(parallel)
		for i, p := range n.paged.Pages {
			g.Go(func() (err error) {
				pages[i], err = readPage(gctx, b, space, p)
				return err
			})
		}
		if err := g.Wait(); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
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

func readPage(ctx context.Context, b *counted, space string, p metalog.Page) ([]metalog.Chunk, error) {
	rc, err := b.Get(ctx, pack.Key(space, p.Ref.Pack), p.Ref.Off, p.Ref.StoredLen)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	data := make([]byte, p.Ref.StoredLen)
	if _, err := io.ReadFull(rc, data); err != nil {
		return nil, err
	}
	if err := p.Ref.Check(data); err != nil {
		return nil, err
	}
	return p.Decode(data)
}

// sample reads some files the way the new drive will.
func (r *VerifyReport) sample(ctx context.Context, o *Options, b *counted, st *state, t *tree, v VerifyOptions) error {
	n := min(v.SampleFiles, len(t.files))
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
	for _, i := range rand.Perm(len(t.files))[:n] {
		file := t.files[i]
		content, ok := st.contentOf(t, i)
		if !ok {
			continue // already a difference
		}
		h, err := f.Open(content)
		if err != nil {
			r.Differences = append(r.Differences, fmt.Sprintf("%q: read: %v", file.path, err))
			continue
		}
		// Of a file that is too large, a piece at a random place.
		from, size := int64(0), min(file.size, max(left, 1))
		if size < file.size {
			from = rand.N(file.size - size + 1)
		}
		for off := from; off < from+size; {
			var got int
			got, err = h.ReadAt(ctx, buf[:min(int64(len(buf)), from+size-off)], off)
			off += int64(got)
			r.SampledBytes += int64(got)
			if err != nil && !(errors.Is(err, io.EOF) && off == file.size) {
				break
			}
			err = nil
		}
		h.Close()
		if ctx.Err() != nil {
			return ctx.Err()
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
