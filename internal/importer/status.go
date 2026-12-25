package importer

import (
	"context"
	"fmt"
	"math"
	"strings"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// FenceKey is the key of an object that keeps old clients away from a space. It
// looks like a manifest that cannot be read, so an old client that starts after it
// was written refuses to mount the space and deletes nothing.
//
// It is only a second line of defence. It does not stop a client that was started
// before: that one may go on writing files, and it deletes blocks by a list of
// manifests that is as old as the time it took to read them all, many minutes in a
// large drive, plus 30 seconds. So every old client must be stopped, whether there
// is a fence or not.
//
// The import does not write it, as it writes nothing outside the new drive.
// Whoever starts an import must, before it, with PutIfAbsent and FenceBody.
// Whoever creates a new space in storage v3 should do the same, before its ROOT, so
// that no old client ever saves files there.
//
// Never delete it by hand: that would leave two drives that both seem to be valid.
// GoBack deletes it, after it has closed the new drive for everybody.
func FenceKey(space string) string {
	return filesPrefix(space) + "MOVED-TO-STORAGE-V3-PLEASE-UPDATE-OSPACEFS" + manifestSuffix
}

// FenceBody is the content for FenceKey.
const FenceBody = `{"moved":"This drive uses storage v3. Update ospacefs on this machine. Do not delete this file, it protects the data."}` + "\n"

// Status says how far the import of a space is.
type Status int

const (
	NotStarted Status = iota
	Unfinished
	Finished
)

func (s Status) String() string {
	return [...]string{"not started", "unfinished", "finished"}[s]
}

// StatusOf reads the status from any State of the space that is up to date with
// the log. It needs nothing that a partly loaded one could lack.
func StatusOf(v metalog.View) (Status, error) {
	seq, err := v.TxnSeq(startTxn)
	if err != nil || seq != startSeq { // or the drive was in use before
		return NotStarted, err
	}
	if seq, err = v.TxnSeq(finishTxn); err != nil || seq == 0 {
		return Unfinished, err
	}
	return Finished, nil
}

// NoFenceAdvice is what to tell a user if Ready returns ErrNotLocked. The names of
// commands in braces are those of Checklist.
const NoFenceAdvice = `The files of the old version are still there, but nothing locks old versions out of
this drive any more. On each computer that has an old version: wait until its files are
uploaded, then unmount it and quit ospacefs.
If nobody has started an old version since the move:
  - The new drive is already in use: {lock}, then mount it.
  - It was never mounted: {lock}, then {verify}. If that says OK, mount it.
Otherwise do not mount it: it may be outdated, and files may have lost their data.
If no computer has ever mounted the new drive, go back: {go-back}.
`

// Ready must be asked before a new drive is mounted, with a state that has just
// caught up with the log. It costs a request or two. It returns
//
//   - nil if the import is finished or the space has no old drive,
//   - ErrNotLocked if the import is finished, but there are old manifests and no
//     fence. Then an old client may have changed the old drive and deleted blocks
//     that the new one needs. See NoFenceAdvice,
//   - ErrUnfinished or ErrNotImported if the new drive must not be mounted,
//   - ErrOldFiles, with their number, if the drive has been in use without an import
//     and the space has files of old clients too: either an old client saved them
//     later, or this was an old drive and somebody mounted it without asking Ready.
//     All that was ever in the new drive is there, so it may be mounted if its user
//     is told about the other files. See "Old files beside a new drive" in the
//     package comment.
func Ready(ctx context.Context, b store.Backend, space string, v metalog.View) error {
	st, err := StatusOf(v)
	if err != nil {
		return fmt.Errorf("importer: %w", err)
	}
	if st == Unfinished {
		return ErrUnfinished
	}
	if st == Finished {
		_, err := b.Stat(ctx, FenceKey(space))
		if err == nil {
			return nil
		}
		if !store.IsNotFound(err) {
			return fmt.Errorf("importer: cannot check whether old versions are locked out: %w", err)
		}
		n, err := manifests(ctx, b, space, 1)
		if err == nil && n > 0 {
			err = ErrNotLocked
		}
		return err
	}
	pos, err := v.Position()
	if err != nil {
		return fmt.Errorf("importer: %w", err)
	}
	if pos.Seq == 0 { // an import would have been the first to write
		n, err := manifests(ctx, b, space, 1)
		if err == nil && n > 0 {
			err = ErrNotImported
		}
		return err
	}
	n, err := manifests(ctx, b, space, math.MaxInt)
	if err == nil && n > 0 {
		err = fmt.Errorf("%w: %d files", ErrOldFiles, n)
	}
	return err
}

// manifests counts the manifests of the old drive until there are enough.
func manifests(ctx context.Context, b store.Backend, space string, enough int) (n int, err error) {
	for after := ""; ; {
		objs, err := b.ListAfter(ctx, filesPrefix(space), after, listPage)
		if err != nil {
			return 0, fmt.Errorf("importer: cannot look for files of old versions: %w", err)
		}
		for _, o := range objs {
			if strings.HasSuffix(o.Key, manifestSuffix) && o.Key != FenceKey(space) {
				n++
			}
		}
		if n >= enough || len(objs) < listPage {
			return n, nil
		}
		after = objs[len(objs)-1].Key
	}
}
