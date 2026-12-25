package importer

import (
	"context"
	"fmt"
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
// Whoever starts an import should, before it, with PutIfAbsent and FenceBody.
// Whoever creates a new space in storage v3 should do the same, before its ROOT, so
// that no old client ever saves files there.
//
// Never delete it by hand: that would leave two drives that both seem to be valid.
// GoBack deletes it, after it has removed the new drive.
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

// Ready must be asked before a new drive is mounted. It costs a LIST request if
// there was no import. It returns
//
//   - nil if the import is finished or the space has no old drive,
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
	switch st {
	case Finished:
		return nil
	case Unfinished:
		return ErrUnfinished
	}
	pos, err := v.Position()
	if err != nil {
		return fmt.Errorf("importer: %w", err)
	}
	prefix, after, n := filesPrefix(space), "", 0
	for {
		objs, err := b.ListAfter(ctx, prefix, after, listPage)
		if err != nil {
			return fmt.Errorf("importer: %w", err)
		}
		for _, o := range objs {
			if strings.HasSuffix(o.Key, manifestSuffix) && o.Key != FenceKey(space) {
				n++
			}
		}
		if n > 0 && pos.Seq == 0 { // an import would have been the first to write
			return ErrNotImported
		}
		if len(objs) == listPage {
			after = objs[len(objs)-1].Key
			continue
		}
		if n > 0 {
			return fmt.Errorf("%w: %d files", ErrOldFiles, n)
		}
		return nil
	}
}
