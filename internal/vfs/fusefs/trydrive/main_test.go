package main

import (
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/fence"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

func TestMakeSpace(t *testing.T) {
	ctx, b := t.Context(), store.NewMemory()
	var log metalog.ID
	for range 2 {
		if err := makeSpace(ctx, b, "s"); err != nil {
			t.Fatal(err)
		}
		root, err := metalog.LoadRoot(ctx, b, "s")
		if err != nil {
			t.Fatal(err)
		}
		if there, err := fence.Present(ctx, b, "s"); err != nil || !there || !log.IsZero() && root.LogID != log {
			t.Errorf("fence %v, %v; log %v, before %v", there, err, root.LogID, log)
		}
		log = root.LogID
	}
	d, err := drive.Open(ctx, drive.Config{Backend: b, Space: "s", Host: "h", Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Close(ctx); err != nil {
		t.Error(err)
	}
}
