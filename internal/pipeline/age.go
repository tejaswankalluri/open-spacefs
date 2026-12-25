package pipeline

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/proto"
)

// Claims keep the GC of this machine away from a block that is uploaded, but in no manifest
// yet. Other machines know nothing of them. For those there is a rule about time:
//
//   - A manifest is stored at most reuseLimit after the upload of each new block in it. A
//     commit that takes longer, perhaps because the machine slept, uploads them again.
//   - A block is deleted only if it is in no manifest, and was uploaded more than BlockAge
//     before the manifests were listed.
//
// So the list has every manifest that could count on the block. An upload of a block that
// is there already makes it new again. What is left is an upload in the moment between the
// last look at the age and the DELETE.
const (
	// BlockAge is by the server's clock. Files can be large and connections slow, so
	// there is much room.
	BlockAge = 72 * time.Hour
	// reuseLimit is by the clock of the machine that uploads.
	reuseLimit = 48 * time.Hour
)

// oldEnough says whether a block that was uploaded then can be deleted, if no manifest that
// was listed at that time has it. Without the times it cannot.
func oldEnough(uploaded, listed time.Time, minAge time.Duration) bool {
	return minAge < 0 || !uploaded.IsZero() && !listed.IsZero() && !uploaded.After(listed.Add(-minAge))
}

// uploadTime returns when the block was uploaded last and what time it is, both by the
// server's clock.
func uploadTime(ctx context.Context, b store.Backend, space, key string) (uploaded, now time.Time, err error) {
	var at store.ServerTime
	info, err := b.Stat(store.WithServerTime(ctx, &at), proto.BlockKey(space, key))
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	if info.ModTime.IsZero() || at.Time().IsZero() {
		return time.Time{}, time.Time{}, fmt.Errorf("pipeline: the server does not say how old block %s is", key)
	}
	return info.ModTime, at.Time(), nil
}

// wallClock goes on while the machine sleeps, other than what time.Since goes by.
var wallClock = func() time.Time { return time.Now().Round(0) }

// stale says that the upload is too long ago for a manifest that does not have the block yet.
func (c *Claim) stale() bool { return wallClock().Sub(c.uploaded) > reuseLimit }

// stale says whether a block has to be uploaded again before a manifest can be stored that
// follows base, whose blocks nobody deletes.
func (s claimSet) stale(base *proto.Manifest) bool {
	var stored map[string]bool
	for key, c := range s {
		if !c.stale() {
			continue
		}
		if stored == nil {
			stored = map[string]bool{}
			if base != nil {
				for _, b := range base.Blocks {
					stored[b.Key] = true
				}
			}
		}
		if !stored[key] {
			return true
		}
	}
	return false
}

var errStale = errors.New("pipeline: blocks were uploaded too long ago for a manifest")

// freshBody is the body of a manifest. The store reads it anew each time it tries the
// request, and between two tries the machine can sleep.
type freshBody struct {
	r     *bytes.Reader // not embedded: a store must not find another way to read it
	stale func() bool
}

func (b *freshBody) Read(p []byte) (int, error) {
	if b.stale() {
		return 0, errStale
	}
	return b.r.Read(p)
}

func (b *freshBody) Seek(offset int64, whence int) (int64, error) { return b.r.Seek(offset, whence) }
