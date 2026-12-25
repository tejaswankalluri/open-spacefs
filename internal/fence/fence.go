// Package fence keeps programs of storage v1 and v2 away from a drive of storage v3.
//
// The fence is an object among the manifests of the old format that no old program can
// read. One that starts on such a drive refuses to mount it, and its clean-up deletes
// nothing, since it cannot tell which blocks are in use. The tests show it with the
// code of v1 and v2 in this tree. The review of T6-17 ran the same key and content
// against the older commits 5d96ff5 (main) and 252853e (m5-fastcdc), with the same result.
//
// It does not stop a program that has mounted the space before the fence was written:
// that one may go on saving files there. They do no harm to the v3 drive, which has
// nothing below files/ and blocks/ but the fence, but it does not show them either.
//
// Whoever makes a drive writes the fence before ROOT, so that no old program ever takes
// the space for an empty one. No code deletes it. If an old program saves a file at that
// moment, there may be no v3 drive in the end, and only then the user may remove it by
// hand: messages.ForKind says how.
package fence

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// Key is the key of the fence of a space. An old program shows it in its error, so its
// name says what to do.
func Key(space string) string {
	return proto.ManifestKey(space, "MOVED-TO-STORAGE-V3-PLEASE-UPDATE-OSPACEFS")
}

// Body is what the fence contains. It is JSON, but no manifest.
const Body = `{"moved":"This drive uses storage v3. Update ospacefs on this machine. Do not delete this file, it protects the data."}` + "\n"

// Write makes the fence if it is not there. After an error it can be repeated.
func Write(ctx context.Context, b store.Backend, space string) error {
	_, err := b.PutIfAbsent(ctx, Key(space), []byte(Body))
	if err != nil && !store.IsPreconditionFailed(err) {
		return fmt.Errorf("fence: lock out old versions: %w", err)
	}
	return nil
}

// Present says whether the fence is there.
func Present(ctx context.Context, b store.Backend, space string) (bool, error) {
	_, err := b.Stat(ctx, Key(space))
	if store.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("fence: check whether old versions are locked out: %w", err)
	}
	return true, nil
}

// HasOldFiles says whether there is anything of an old drive in the space. Blocks
// without a manifest count too: an old program uploads them first.
func HasOldFiles(ctx context.Context, b store.Backend, space string) (bool, error) {
	var found [2]bool
	var errs [2]error
	var wg sync.WaitGroup
	for i, dir := range []string{"files/", "blocks/"} {
		wg.Go(func() {
			objs, err := b.ListAfter(ctx, "spaces/"+space+"/"+dir, "", 2) // one can be the fence
			if err != nil {
				errs[i] = fmt.Errorf("fence: look for files of old versions: %w", err)
			}
			found[i] = slices.ContainsFunc(objs, func(o store.ObjectInfo) bool { return o.Key != Key(space) })
		})
	}
	wg.Wait()
	if err := cmp.Or(errs[0], errs[1]); err != nil {
		return false, err
	}
	return found[0] || found[1], nil
}
