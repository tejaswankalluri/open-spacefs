package main

import (
	"context"
	"fmt"
	"os"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/fscore"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

func main() {
	if err := config.LoadEnvFile(); err != nil {
		panic(err)
	}
	cfg := config.Defaults().Storage
	cfg.ApplyEnv(os.LookupEnv)
	b, err := store.OpenS3(cfg)
	if err != nil {
		panic(err)
	}
	ctx := context.Background()
	space := os.Args[1]
	objs, err := b.List(ctx, "spaces/"+space+"/files/")
	if err != nil {
		panic(err)
	}
	for _, o := range objs {
		base := o.Key
		for i := len(base) - 1; i >= 0; i-- {
			if base[i] == '/' {
				base = base[i+1:]
				break
			}
		}
		uuid := base[:len(base)-len(".manifest.json")]
		m, err := fscore.FetchManifest(ctx, b, space, uuid)
		if err != nil {
			fmt.Println("ERR", o.Key, err)
			continue
		}
		first := ""
		if len(m.Blocks) > 0 {
			first = m.Blocks[0].Key[:16]
		}
		fmt.Printf("%-40s v=%d size=%-10d blocks=%-3d first-block=%s etag=%s\n",
			o.Key, m.Version, m.Size, len(m.Blocks), first, o.ETag)
	}
}
