package main

import (
	"context"
	"errors"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/importer"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/nsdb"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// TestAdmit checks that a new drive is taken and one that was imported is not.
func TestAdmit(t *testing.T) {
	ctx := context.Background()
	for _, imported := range []bool{false, true} {
		b := store.NewMemory()
		if err := makeSpace(ctx, b, "s"); err != nil {
			t.Fatal(err)
		}
		if _, err := b.Stat(ctx, importer.FenceKey("s")); err != nil {
			t.Errorf("no fence: %v", err)
		}
		root, err := metalog.LoadRoot(ctx, b, "s")
		if err != nil {
			t.Fatal(err)
		}
		if err := makeSpace(ctx, b, "s"); err != nil {
			t.Fatal(err)
		}
		if again, err := metalog.LoadRoot(ctx, b, "s"); err != nil || again.LogID != root.LogID {
			t.Errorf("made twice: %v", err)
		}
		if imported {
			db, err := nsdb.Open(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			l, err := metalog.Open(ctx, metalog.Config{Backend: b, Space: "s", Host: "h", State: db})
			if err == nil {
				err = l.CatchUp(ctx)
			}
			if err == nil {
				_, err = l.Commit(ctx, metalog.Request{ID: metalog.TxnID{Stream: importer.Stream, N: 1}, Ops: []metalog.Op{
					&metalog.Create{Inode: metalog.Inode{Ino: metalog.NewIno(), Parent: metalog.RootIno, Name: "g", Type: metalog.TypeDir, Mode: 0o755}},
				}})
			}
			if err != nil {
				t.Fatal(err)
			}
			_, _ = l.Close(ctx), db.Close()
		}
		d, err := drive.Open(ctx, drive.Config{Backend: b, Space: "s", Host: "h", Dir: t.TempDir(), Admit: admit})
		if imported != errors.Is(err, drive.ErrNotAdmitted) || !imported && err != nil {
			t.Errorf("imported %v: %v", imported, err)
		}
		if err == nil {
			_ = d.Close(ctx)
		}
	}
}
