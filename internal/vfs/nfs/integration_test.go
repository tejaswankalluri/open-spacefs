//go:build integration

package nfs

// Reproduces kernel-style random-offset reads directly against the backend,
// bypassing NFS, to isolate EIO sources. Requires SPACEFS_* env (.env).

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/cache"
	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/meta"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

func TestIntegrationRandomOffsetsAgainstR2(t *testing.T) {
	cfg := config.Defaults()
	if _, err := config.LoadDotEnv("../../../.env"); err != nil {
		t.Fatal(err)
	}
	cfg.Storage.ApplyEnv(os.LookupEnv)
	if cfg.Storage.Endpoint == "" || cfg.Storage.Bucket == "" {
		t.Skip("no R2 creds")
	}
	be, err := store.OpenS3(cfg.Storage)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := be.Probe(ctx); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	mdb, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer mdb.Close()
	tree, err := fscore.LoadSpace(ctx, be, mdb, "demo")
	if err != nil {
		t.Fatal(err)
	}
	ch, err := cache.Open(cache.Options{
		Dir: filepath.Join(dir, "cache"), BudgetBytes: 1 << 30, MaxReadahead: 3,
	}, mdb)
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()

	b := newBackend("demo", tree, be, ch, 3)
	fh, err := b.openRO("/media/big.bin")
	if err != nil {
		t.Fatalf("openRO: %v", err)
	}
	defer fh.Close()

	size := int64(10 << 20)
	buf := make([]byte, 65536)
	rnd := uint32(7)
	nextRand := func(n int) int { rnd = rnd*1664525 + 1013904223; return int(rnd>>16) % n }
	for i := 0; i < 50; i++ {
		off := int64(nextRand(int(size - int64(len(buf)))))
		n, err := fh.ReadAt(buf, off)
		if err != nil && n == 0 {
			t.Fatalf("read %d @%d failed after %d ok: %v", i, off, i, err)
		}
	}
	_ = rand.Reader
	_ = bytes.MinRead
	_ = fmt.Sprint
	_ = time.Now
}
