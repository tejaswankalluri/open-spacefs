//go:build linux

package main

import (
	"os"
	"strings"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/fence"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// Files of an old version under a name that is locked for the new format. The tests of
// package fence show what an old daemon does there.
func TestFencedDrive(t *testing.T) {
	r := newRig(t)
	block := proto.BlockKey(testSpace, strings.Repeat("0", 64))
	r.b.mu.Lock()
	clear(r.b.objects)
	r.b.objects[fence.Key(testSpace)] = []byte(fence.Body)
	r.b.objects[block] = []byte("unused")
	r.b.mu.Unlock()
	out, code := r.run("mount", testSpace, "--at", r.mnt)
	if code == 0 || !strings.Contains(out, "locked out") {
		t.Errorf("mount: %d, %s\n%s", code, out, r.log())
	}
	if files, err := os.ReadDir(r.mnt); err == nil && len(files) > 0 {
		t.Errorf("%d files are shown", len(files))
	}
	r.b.mu.Lock()
	defer r.b.mu.Unlock()
	if len(r.b.objects) != 2 || string(r.b.objects[fence.Key(testSpace)]) != fence.Body || string(r.b.objects[block]) != "unused" {
		t.Errorf("the bucket has changed: %d objects", len(r.b.objects))
	}
}
