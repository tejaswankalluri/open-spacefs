package daemon

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/maybe"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
)

// maxEvents is how many are kept.
const maxEvents = 100

// notice is something that the user has to know as long as this daemon runs.
func (d *daemon) notice(m messages.Message) {
	d.mu.Lock()
	_, known := d.notices[m.Code]
	d.notices[m.Code] = m
	d.mu.Unlock()
	if !known {
		d.Log.Warn(m.Text)
		d.Start.warn(m)
	}
}

// status says how the drive is now, or how it was at the end.
func (d *daemon) status() control.Status {
	select {
	case <-d.ended:
		return d.final
	default:
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, sent := d.drive.Status(ctx), d.Backend.Traffic()
	st := control.Status{Space: d.Space, MountPoint: d.MountPoint, At: time.Now(), Online: online(sent, time.Now())}
	if s.Repairing == nil && !d.closing.Load() {
		st.Pending = maybe.Exactly(int64(s.Upload.Pending))
	}
	if s.Connected {
		st.Looked = sent.Answered
	}
	d.mu.Lock()
	for _, code := range slices.Sorted(maps.Keys(d.notices)) {
		st.NeedsYou = append(st.NeedsYou, d.notices[code])
	}
	st.Events = slices.Clone(d.events[max(0, len(d.events)-20):])
	d.mu.Unlock()
	st.NeedsYou = append(st.NeedsYou, needs(s, messages.About{Drive: d.Space, Pending: st.Pending})...)
	st.Details = details(s, sent)
	return st
}

// online reports whether the bucket has answered lately. A drive that is idle asks it
// every 30 s.
func online(t store.Traffic, now time.Time) bool {
	return t.Answered.After(t.Failed) && now.Sub(t.Answered) < 2*time.Minute
}

// needs are the things that do not get better by themselves.
func needs(s drive.Status, about messages.About) (out []messages.Message) {
	add := func(err error) {
		if err == nil {
			return
		}
		m := messages.Explain(err, about)
		if !slices.ContainsFunc(out, func(o messages.Message) bool { return o.Code == m.Code }) {
			out = append(out, m)
		}
	}
	add(s.ReadOnly)
	add(s.Newer)
	if s.Repairing != nil && drive.Classify(s.Repairing) == drive.Stop {
		out = append(out, messages.Unusable(about.Drive, s.Repairing))
	}
	add(s.Upload.WALErr)
	add(s.Upload.Stopped)
	if err := s.Upload.LastErr; err != nil {
		switch messages.Explain(err, about).Code {
		case "access-refused", "clock-wrong", "no-bucket", "disk-full", "same-writer":
			add(err)
		}
	}
	if s.NoCheckpoints != nil {
		add(fmt.Errorf("%w: %w", messages.ErrNoCheckpoints, s.NoCheckpoints))
	}
	for i, p := range s.Parked {
		if i == 20 {
			break
		}
		out = append(out, messages.CannotUpload(p.Path, p.Err))
	}
	return out
}

func details(s drive.Status, sent store.Traffic) map[string]any {
	d := map[string]any{
		"requests since the mount, writes and lists (R2 class A)": sent.Writes,
		"requests since the mount, reads (R2 class B)":            sent.Reads,
		"last segment of the log":                                 s.Position.Seq,
		"checkpoint at segment":                                   s.Checkpoint.Checkpoint,
		"write log, bytes":                                        s.Upload.WAL.UsedBytes,
		"cache, bytes":                                            s.Cache.DiskBytes,
		"changes that cannot be uploaded":                         s.Upload.Parked,
	}
	if err := s.Upload.LastErr; err != nil {
		d["last error of the upload"] = err.Error()
	}
	if s.Repairing != nil {
		d["is being repaired"] = s.Repairing.Error()
	}
	if !s.Checked.At.IsZero() {
		d["last check of the local index"] = s.Checked.At.Local().Format(time.DateTime)
	}
	return d
}

// event is drive.Config.OnEvent. It must not wait.
func (d *daemon) event(e ingest.Event) {
	d.Log.Warn("a change did not go as asked", "kind", e.Kind.String(), "op", e.Op, "name", e.Name, "err", e.Err)
	var m messages.Message
	switch {
	case e.Kind == ingest.Conflict && e.Name != "":
		m = messages.WentElsewhere(e.Name, true, e.Err)
	case e.Kind == ingest.Refused:
		m = messages.WentElsewhere(e.Name, false, e.Err)
	default: // a parked one is under "Needs you" as long as it is
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if n := len(d.events); n > 0 && d.events[n-1].Path == e.Name && d.events[n-1].Message.Code == m.Code && time.Since(d.events[n-1].At) < time.Minute {
		return // it can come twice
	}
	d.events = append(d.events, control.Event{At: time.Now(), Path: e.Name, Message: m})
	d.events = slices.Clone(d.events[max(0, len(d.events)-maxEvents):])
	select {
	case d.eventing <- struct{}{}:
	default:
	}
}

// writeEvents keeps them for the next daemon. It returns after d.ended.
func (d *daemon) writeEvents() {
	write := func() {
		select {
		case <-d.eventing:
		default:
			return
		}
		d.mu.Lock()
		events := slices.Clone(d.events)
		d.mu.Unlock()
		if err := localstate.Write(d.held.Dir, localstate.EventsFile, events); err != nil {
			d.Log.Warn("keep the events", "err", err)
		}
	}
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			write()
		case <-d.ended:
			write()
			return
		}
	}
}
