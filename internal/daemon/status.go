package daemon

import (
	"context"
	"errors"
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
	if s.Counted {
		st.Pending = maybe.Exactly(int64(s.Upload.Pending))
	}
	if s.Connected {
		st.Looked = sent.Answered
	}
	d.named(ctx)
	d.mu.Lock()
	for _, code := range slices.Sorted(maps.Keys(d.notices)) {
		st.NeedsYou = append(st.NeedsYou, d.notices[code])
	}
	st.Events = slices.Clone(d.events[max(0, len(d.events)-20):])
	d.mu.Unlock()
	st.NeedsYou = append(st.NeedsYou, needs(s, messages.About{Drive: d.Space, Pending: st.Pending})...)
	var more []messages.Message
	st.Cleanup, more = d.cleanup()
	st.NeedsYou = append(st.NeedsYou, more...)
	if s, _, err := d.drive.CollectorStatus(); err == nil && !s.Last.Time.IsZero() {
		st.Stored = &control.Stored{Bytes: maybe.Exactly(s.Last.Total), At: s.Last.Time}
	}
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
	if s.Repairing != nil && s.Problem != "" && s.ReadOnly == nil && s.Newer == nil {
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
		out = append(out, messages.CannotUpload(about.Drive, p.Path, p.Err))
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

// event is drive.Config.OnEvent. It must not wait, so named looks up the path later.
func (d *daemon) event(e ingest.Event) {
	d.Log.Warn("a change did not go as asked", "kind", e.Kind.String(), "op", e.Op, "name", e.Name, "err", e.Err)
	if e.Kind != ingest.Refused && (e.Kind != ingest.Conflict || e.Name == "") {
		return // a parked one is under "Needs you" as long as it is
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.fresh = append(d.fresh, freshEvent{time.Now(), e})
	d.fresh = d.fresh[max(0, len(d.fresh)-maxEvents):]
	d.write()
}

type freshEvent struct {
	at time.Time
	ingest.Event
}

// notSaved has the files of messages.NotSaved, for sync and the end. Two can sync at the same
// time, and each has to name what nobody was told of when it began.
type notSaved struct {
	files map[string]int // by path, which one it was at last
	last  int
	told  int // the user was told of those up to this one
}

// told returns where notSaved has to begin. It is for the start of a sync.
func (d *daemon) told() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.unsaved.told
}

// tell notes that the user was told of the files up to n.
func (d *daemon) tell(n int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.unsaved.told = max(d.unsaved.told, n)
}

// notSaved returns the files after since, and the number of the last one.
func (d *daemon) notSaved(since int) (paths []string, last int) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	d.named(ctx)
	d.mu.Lock()
	defer d.mu.Unlock()
	for path, n := range d.unsaved.files {
		if n > since {
			paths = append(paths, path)
		}
	}
	slices.Sort(paths)
	return paths, d.unsaved.last
}

// happened adds an event, unless it is there already: some come twice.
func (d *daemon) happened(e control.Event) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if n := len(d.events); n > 0 && d.events[n-1].Path == e.Path && d.events[n-1].Message.Code == e.Message.Code && e.At.Sub(d.events[n-1].At) <= time.Minute {
		return
	}
	d.events = append(d.events, e)
	d.events = slices.Clone(d.events[max(0, len(d.events)-maxEvents):])
	d.write()
}

// write makes writeEvents write.
func (d *daemon) write() {
	select {
	case d.eventing <- struct{}{}:
	default:
	}
}

// named moves the new events to those that status shows, with their paths.
func (d *daemon) named(ctx context.Context) {
	d.naming.Lock()
	defer d.naming.Unlock()
	d.mu.Lock()
	fresh := d.fresh
	d.fresh = nil
	d.mu.Unlock()
	for _, e := range fresh {
		path := e.Name
		if path != "" {
			path = d.drive.PathOf(ctx, e.Parent, e.Name)
		}
		d.happened(control.Event{At: e.at, Path: path, Message: messages.WentElsewhere(path, e.Kind == ingest.Conflict, e.Err)})
	}
	lost := d.lost()
	for _, id := range slices.Sorted(maps.Keys(lost)) {
		path := d.drive.PathOfFile(ctx, id)
		if path == "" {
			path = "a file"
		}
		d.Log.Error("what a program has written through a memory map is not saved", "path", path, "err", lost[id])
		d.happened(control.Event{At: time.Now(), Path: path, Message: messages.NotSaved(errors.Is(lost[id], drive.ErrClosed), lost[id])})
		d.mu.Lock()
		if d.unsaved.files == nil {
			d.unsaved.files = map[string]int{}
		}
		d.unsaved.last++
		d.unsaved.files[path] = d.unsaved.last
		d.mu.Unlock()
	}
}

// writeEvents keeps them for the next daemon. It returns after d.ended.
func (d *daemon) writeEvents() {
	write := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		d.named(ctx)
		cancel()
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
