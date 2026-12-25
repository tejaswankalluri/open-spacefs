package importer

import (
	"context"
	"fmt"
	"strings"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// FenceKey is the key of an object that keeps old clients away from a space. It
// looks like a manifest that cannot be read. An old client then refuses to mount
// the space, and its garbage collection deletes no block, neither at a mount nor in
// a client that is still running, because it cannot tell which blocks are in use.
//
// The import does not write it, as it writes nothing outside the new drive.
// Whoever switches a drive over should, with PutIfAbsent and FenceBody, before
// the import. To go back to the old client, delete it.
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
	if seq, err := v.TxnSeq(finishTxn); err != nil || seq != 0 {
		return Finished, err
	}
	if seq, err := v.TxnSeq(startTxn); err != nil || seq != 0 {
		return Unfinished, err
	}
	return NotStarted, nil
}

// Ready must be asked before a new drive is mounted. It returns nil if the import
// is finished or the space has no old drive, ErrUnfinished, or ErrNotImported. It
// costs a LIST request if there was no import.
func Ready(ctx context.Context, b store.Backend, space string, v metalog.View) error {
	st, err := StatusOf(v)
	switch {
	case err != nil:
		return fmt.Errorf("importer: %w", err)
	case st == Finished:
		return nil
	case st == Unfinished:
		return ErrUnfinished
	}
	prefix, after := filesPrefix(space), ""
	for {
		objs, err := b.ListAfter(ctx, prefix, after, 10)
		if err != nil {
			return fmt.Errorf("importer: %w", err)
		}
		for _, o := range objs {
			if strings.HasSuffix(o.Key, manifestSuffix) && o.Key != FenceKey(space) {
				return ErrNotImported
			}
		}
		if len(objs) < 10 {
			return nil
		}
		after = objs[len(objs)-1].Key
	}
}
