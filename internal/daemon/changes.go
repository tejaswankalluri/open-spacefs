package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"maps"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// changes lists what cannot be uploaded.
func (d *daemon) changes(ctx context.Context) ([]control.Change, error) {
	all, err := d.drive.Parked(ctx)
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	copies := maps.Clone(d.copies)
	d.mu.Unlock()
	out := []control.Change{}
	for _, p := range all {
		c := control.Change{
			ID: p.ID, Path: p.Path, Type: "file", Op: p.Op, At: p.Time,
			HasContent: p.HasData, New: p.New, With: p.With, Copy: copies[p.ID], Reason: messages.WhyKept(p.Err),
		}
		switch p.Type {
		case metalog.TypeDir:
			c.Type = "folder"
		case metalog.TypeSymlink:
			c.Type = "link"
		}
		if p.HasData {
			c.Size = maybe.Exactly(p.Size)
		}
		out = append(out, c)
	}
	return out, nil
}

// lastChanges is for the note about the time when the drive is not mounted. It is nil if
// nobody can tell.
func (d *daemon) lastChanges() []control.Change {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	all, err := d.changes(ctx)
	if err != nil {
		d.Log.Warn("list what cannot be uploaded", "err", err)
	}
	return all
}

// kept answers the calls about what cannot be uploaded.
func (d *daemon) kept(ctx context.Context, r *replies, req control.Request) {
	var result any
	done := make(chan error, 1)
	go func() {
		var err error
		switch req.Call {
		case control.CallSave:
			result, err = d.save(ctx, req.ID, req.Folder)
		case control.CallDiscard:
			result = struct{}{}
			// Once begun it goes on, also if nobody waits any more.
			err = d.drive.DiscardParked(context.WithoutCancel(ctx), req.IDs...)
			d.Log.Info("changes were given up", "ids", req.IDs, "err", err)
		default:
			result, err = d.changes(ctx)
		}
		done <- err
	}()
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case err := <-done:
			var data []byte
			if err == nil {
				data, err = json.Marshal(result)
			}
			if err != nil {
				var said *messages.Error
				if errors.Is(err, drive.ErrClosed) { // it only uploads what is left
					said = messages.Finishing(d.Space)
				} else if !errors.As(err, &said) {
					said = &messages.Error{Message: messages.Explain(err, messages.About{Drive: d.Space})}
				}
				_ = r.fail(said)
				return
			}
			r.result(data)
			return
		case <-t.C:
			r.progress(r.said)
		}
	}
}

func (d *daemon) save(ctx context.Context, id, folder string) (*control.Saved, error) {
	s, err := d.drive.SaveParked(ctx, id, folder)
	if errors.As(err, new(*fs.PathError)) {
		return nil, messages.CannotSave(folder, err)
	}
	if err != nil {
		return nil, err
	}
	out := &control.Saved{File: s.File, Size: s.Size, Complete: len(s.Missing)+len(s.Notes) == 0, List: s.List}
	var missing int64
	known := len(s.Notes) == 0
	for _, m := range s.Missing {
		known = known && m.Len >= 0
		missing += m.Len
	}
	if known {
		out.Missing = maybe.Exactly(missing)
	}
	if out.Complete {
		d.mu.Lock()
		if d.copies == nil {
			d.copies = map[string]string{}
		}
		d.copies[id] = out.File
		d.mu.Unlock()
	}
	return out, nil
}
