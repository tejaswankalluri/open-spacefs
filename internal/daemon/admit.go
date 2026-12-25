package daemon

import (
	"cmp"
	"context"
	"sync"

	"github.com/tejaswankalluri/open-spacefs/internal/fence"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// admit is drive.Config.Admit: may this drive be used? The drive itself has made sure that
// this build knows its format, and that it is the one that the folder belongs to.
//
// An answer that a program can give without a network is a *messages.Error. All others are
// about the connection, and then it is asked again.
func (d *daemon) admit(ctx context.Context, v metalog.State) error {
	var pos metalog.Position
	err := v.View(ctx, func(v metalog.View) (err error) {
		pos, err = v.Position()
		return err
	})
	if err != nil {
		return err
	}
	if a, err := localstate.ReadAdmitted(d.held.Dir); err != nil || !a.For(pos.LogID) {
		// It is new here. Two folders with changes for one drive must not come about.
		f, err := d.held.Elsewhere(d.State, pos.LogID)
		if err != nil {
			return err
		}
		if f != nil {
			return messages.UsedElsewhere(d.Space, f.Bucket, f.ID())
		}
	}
	var there, old bool
	var noFence, noFiles error
	var wg sync.WaitGroup
	wg.Go(func() { there, noFence = fence.Present(ctx, d.Backend, d.Space) })
	wg.Go(func() { old, noFiles = fence.HasOldFiles(ctx, d.Backend, d.Space) })
	wg.Wait()
	if err := cmp.Or(noFence, noFiles); err != nil {
		return err
	}
	if !there {
		if err := fence.Write(ctx, d.Backend, d.Space); err != nil {
			return err
		}
		d.notice(messages.FenceMissing(d.Space))
		if old, err = fence.HasOldFiles(ctx, d.Backend, d.Space); err != nil { // until it was there
			return err
		}
	}
	if old {
		d.notice(messages.OldFilesBeside(d.Space))
	}
	return d.held.Admit(pos.LogID)
}

// offline is drive.Config.Offline: may the drive be used although nobody could ask?
func (d *daemon) offline(log metalog.ID) error {
	if a, err := localstate.ReadAdmitted(d.held.Dir); err != nil || !a.For(log) {
		return messages.NeedsNetwork(d.Space)
	}
	return nil
}
