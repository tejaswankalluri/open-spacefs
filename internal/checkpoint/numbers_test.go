package checkpoint

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/scaletest"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// packGets counts the reads of packs, which are all of checkpoints here.
type packGets struct {
	store.Backend
	n atomic.Int64
}

func (p *packGets) count(key string) {
	if strings.Contains(key, "/packs/") {
		p.n.Add(1)
	}
}

func (p *packGets) Get(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	p.count(key)
	return p.Backend.Get(ctx, key, off, length)
}

func (p *packGets) GetWithInfo(ctx context.Context, key string, off, length int64) (io.ReadCloser, store.ObjectInfo, error) {
	p.count(key)
	return p.Backend.GetWithInfo(ctx, key, off, length)
}

// TestNewNumbers measures what new files cost on a drive that is not fully loaded:
// nothing but the segments if the numbers are from the open Log, and a few reads of
// the checkpoint if they are from an earlier process, because then somebody else may
// have used them.
func TestNewNumbers(t *testing.T) {
	files, clone, pending := *scaleFiles, 10_000, 1000
	if files == 0 {
		files, clone, pending = size(20_000, 2000), size(2000, 300), size(1000, 300)
	}
	in := scaletest.Wrap(store.NewMemory())
	m := newMaker(t, in, *scalePerDir)
	for i := 1; i <= files; i++ {
		if m.file(); i%2000 == 0 || i == files {
			m.commit()
		}
	}
	st := Store{in, testSpace}
	_, _, err := Write(ctx, st, WriteOptions{})
	check(t, err)
	taken := m.files[3]

	run := func(what string, n int, own bool) (packs int64) {
		b := &packGets{Backend: in}
		s, l, err := Mount(ctx, Config{Store: Store{b, testSpace}, Dir: t.TempDir(), Host: "h"})
		check(t, err)
		defer s.Close()
		defer l.Close(ctx)
		s.bg.Wait()
		number := metalog.NewIno
		if own {
			number = l.NewIno
		}
		in.SetAllLatency(20 * time.Millisecond)
		defer in.SetAllLatency(0)
		in.Reset()
		b.n.Store(0)
		start := time.Now()
		stream, txn := metalog.NewID(), uint64(0)
		submit := func(dir uint64, name string, typ metalog.FileType, ino uint64) *metalog.Ticket {
			i := metalog.Inode{Ino: ino, Parent: dir, Name: name, Type: typ, Mode: 0o644, Mtime: 1}
			if typ == metalog.TypeFile {
				i.Ver, i.Content = metalog.NewVersion(), metalog.NewContent(metalog.InlineChunk([]byte(name)))
			}
			txn++
			return l.Submit(metalog.Request{ID: metalog.TxnID{Stream: stream, N: txn}, Ops: []metalog.Op{&metalog.Create{Inode: i}}})
		}
		var tickets []*metalog.Ticket
		var dir uint64
		for i := range n {
			if i%20 == 0 {
				parent := uint64(metalog.RootIno)
				if i%100 != 0 {
					parent = dir
				}
				dir = number()
				tickets = append(tickets, submit(parent, fmt.Sprintf("%s %d", what, i), metalog.TypeDir, dir))
			}
			tickets = append(tickets, submit(dir, fmt.Sprintf("file %d.go", i), metalog.TypeFile, number()))
		}
		for _, k := range tickets {
			must[metalog.Result](t)(k.Wait(ctx))
		}
		packs = b.n.Load()
		t.Logf("%s: %d files in a drive of %d: %.2fs, %d reads of packs; %s", what, n, files, time.Since(start).Seconds(), packs, in.Snapshot())
		_, err = submit(metalog.RootIno, what+" again", metalog.TypeFile, taken.Ino).Wait(ctx)
		wantErr(t, err, metalog.ErrInodeExists)
		return packs
	}
	if n := run("clone", clone, true); n > 0 {
		t.Errorf("%d reads of packs for numbers that must be free", n)
	}
	// The pages with the numbers of a million files are about 360. Those of a small
	// drive are read by the mount.
	if n := run("restart", pending, false); n > int64(pending/2) {
		t.Errorf("%d reads of packs for %d numbers of an earlier process", n, pending)
	}
	pos := loadRoot(t, in).Checkpoint.Seq
	for {
		_, err := in.Stat(ctx, metalog.SegmentKey(testSpace, pos+1))
		if store.IsNotFound(err) {
			break
		}
		check(t, err)
		pos++
	}
	replayTo(t, in, pos) // no segment is refused
}
