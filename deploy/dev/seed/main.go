// Command seed uploads a synthetic demo space to the configured bucket:
// spaces/<space>/{files/*.manifest.json, blocks/*}. The bucket is
// that of the variables SPACEFS_*, or of the file in SPACEFS_ENV_FILE. Idempotent: identical content produces identical block keys.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

func main() {
	space := flag.String("space", "demo", "space name to populate")
	bigMB := flag.Int("big-mb", 10, "size of media/big.bin in MiB")
	bs := flag.Int64("block-size", int64(4)<<20, "block size in bytes")
	flag.Parse()

	if err := config.LoadEnvFile(); err != nil {
		fatal(err)
	}
	cfg := config.Defaults().Storage
	cfg.ApplyEnv(os.LookupEnv)
	if cfg.Endpoint == "" || cfg.Bucket == "" {
		fatal(fmt.Errorf("SPACEFS_ENDPOINT / SPACEFS_BUCKET not set"))
	}
	backend, err := store.OpenS3(cfg)
	if err != nil {
		fatal(err)
	}
	ctx := context.Background()
	if err := backend.Probe(ctx); err != nil {
		fatal(err)
	}

	now := time.Now().Unix()
	files := []struct {
		uuid, path string
		payload    []byte
	}{
		{fmt.Sprintf("%s-readme", *space), "readme.txt", []byte("Hello from Open-SpaceFS.\nThis file was seeded by deploy/dev/seed.\n")},
		{fmt.Sprintf("%s-guide", *space), "docs/guide.md", []byte("# Guide\n\nScrub me: byte-range reads only fetch needed blocks.\n")},
	}
	if *bigMB > 0 {
		big := make([]byte, *bigMB<<20)
		if _, err := rand.Read(big); err != nil {
			fatal(err)
		}
		files = append(files, struct {
			uuid, path string
			payload    []byte
		}{fmt.Sprintf("%s-big", *space), "media/big.bin", big})
	}

	for _, f := range files {
		m, blobs := proto.BuildManifest(*space, f.uuid, f.path, f.payload, *bs, now)
		for key, chunk := range blobs {
			if err := backend.Put(ctx, proto.BlockKey(*space, key), bytes.NewReader(chunk), int64(len(chunk))); err != nil {
				fatal(fmt.Errorf("block %s: %w", key[:12], err))
			}
		}
		var buf bytes.Buffer
		if err := m.Encode(&buf); err != nil {
			fatal(err)
		}
		if err := backend.Put(ctx, proto.ManifestKey(*space, f.uuid), &buf, int64(buf.Len())); err != nil {
			fatal(fmt.Errorf("manifest %s: %w", f.uuid, err))
		}
		sum := sha256.Sum256(f.payload)
		fmt.Printf("seeded %-16s %8d bytes  sha256=%x\n", f.path, len(f.payload), sum)
	}
	fmt.Printf("done: space %q ready (%d files)\n", *space, len(files))
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "seed:", err)
	os.Exit(1)
}
