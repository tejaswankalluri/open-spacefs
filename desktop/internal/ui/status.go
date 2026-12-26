package ui

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/tejaswankalluri/open-spacefs/desktop/internal/program"
)

// What ospacefs says with --json, as far as the app uses it. A test with the real program
// looks after that.

type statusAnswer struct {
	Mounts  []mountRow `json:"mounts"`
	Waiting []struct {
		Space string `json:"space"`
		Text  string `json:"text"`
	} `json:"waiting"`
	Unsaved []struct {
		Space string `json:"space"`
		Files int    `json:"files"`
		Dir   string `json:"dir"`
	} `json:"unsaved"`
}

// cleanupRow is the cleanup part of a mount's status, as far as the app uses it.
type cleanupRow struct {
	On        bool      `json:"on"`
	Waiting   int64     `json:"waiting_bytes"`
	Alarm     string    `json:"alarm,omitempty"`
	Elsewhere time.Time `json:"elsewhere_until,omitzero"` // until when another computer does it
}

type mountRow struct {
	Space      string `json:"space"`
	Alive      *bool  `json:"alive"` // null if nobody knows
	MountPoint string `json:"mountpoint"`
	Error      string `json:"error"`
	Finishing  bool   `json:"finishing"`
	// Status is only there for the new format, Daemon only for the old one.
	Status *struct {
		Online   bool              `json:"online"`
		Pending  *int64            `json:"pending"`
		Cleanup  *cleanupRow       `json:"cleanup,omitempty"`
		NeedsYou []program.Message `json:"needs_you"`
		Events   []struct {
			At      time.Time       `json:"at"`
			Path    string          `json:"path"`
			Message program.Message `json:"message"`
		} `json:"events"`
	} `json:"status"`
	Daemon *struct {
		Pending *struct {
			Files int64  `json:"files"`
			Error string `json:"error"`
		} `json:"pending"`
	} `json:"daemon"`
}

type listAnswer struct {
	Spaces []string `json:"spaces"`
	Sizes  map[string]struct {
		Bytes int64 `json:"bytes"`
	} `json:"sizes"`
}

// Space is one line of the list. The page and the menu of the icon show the same.
type Space struct {
	Name   string `json:"name"`
	Folder string `json:"folder,omitempty"` // only while it is mounted
	State  string `json:"state"`            // one of the constants, for the look
	Text   string `json:"text"`             // the same in words
	Left   *int64 `json:"left,omitempty"`   // changes that are not uploaded, if that is known
	Bytes  *int64 `json:"bytes,omitempty"`  // in the bucket, as of the last listing
	// CleanupWaiting and CleanupOn are only there for a mounted space of the new format
	// whose daemon says how its cleanup stands.
	CleanupWaiting *int64 `json:"cleanupWaiting,omitempty"` // bytes that can be freed
	CleanupOn      *bool  `json:"cleanupOn,omitempty"`      // whether the cleanup is switched on
	Alarm          string `json:"alarm,omitempty"`          // of the cleanup, if it is stopped
	LeaseElsewhere bool   `json:"leaseElsewhere,omitempty"` // another computer does the cleanup
	Notes          []Note `json:"notes,omitempty"`

	Busy  string           `json:"busy,omitempty"`  // what is being done with it
	Error *program.Message `json:"error,omitempty"` // of the last action
	About string           `json:"about,omitempty"` // to be read once

	CanMount   bool `json:"canMount"`
	CanUnmount bool `json:"canUnmount"`
	CanOpen    bool `json:"canOpen"`
	CanSync    bool `json:"canSync"`
}

// Note is something that the user should know of a space.
type Note struct {
	Text string `json:"text"`
	Next string `json:"next,omitempty"`
	ID   string `json:"id,omitempty"` // of a cleanup message that can be marked seen
}

// States of a Space.
const (
	Unmounted = "unmounted"
	Uploaded  = "uploaded"
	Uploading = "uploading"
	Offline   = "offline"
	Attention = "attention" // needs the user
	Unknown   = "unknown"
)

// seenID takes the ID out of an advice to mark a cleanup message seen
// ("... --seen <id>"), if the advice has one in that form.
func seenID(next string) string {
	f := strings.Fields(next)
	if len(f) >= 2 && f[len(f)-2] == "--seen" {
		return f[len(f)-1]
	}
	return ""
}

// bytesText says a number of bytes as the page does.
func bytesText(n int64) string {
	if n < 1000 {
		return fmt.Sprintf("%d B", n)
	}
	f := float64(n)
	for _, unit := range []string{"kB", "MB", "GB", "TB"} {
		f /= 1000
		if f < 999.5 || unit == "TB" {
			if f < 9.95 {
				return fmt.Sprintf("%.1f %s", f, unit)
			}
			return fmt.Sprintf("%.0f %s", f, unit)
		}
	}
	return fmt.Sprintf("%d B", n)
}

func changes(n int64) string {
	if n == 1 {
		return "1 change"
	}
	return fmt.Sprintf("%d changes", n)
}

// describe says how a mounted space is, or one that was mounted. A text can name ospacefs
// for the terminal.
func describe(r mountRow, ospacefs string) Space {
	s := Space{Name: r.Space}
	switch {
	case r.Alive == nil:
		s.State, s.Text = Unknown, "Not known whether it is mounted"
		s.Notes = []Note{{Text: r.Error}}
		return s
	case !*r.Alive:
		s.State, s.Text, s.CanMount = Attention, "Its ospacefsd has ended", true
		return s
	}
	s.CanUnmount = true
	if r.Finishing {
		s.State, s.Text = Uploading, "Unmounted, and still uploading"
		if r.Status != nil {
			s.Left = r.Status.Pending
		}
		s.CanUnmount = false
		return s
	}
	s.Folder, s.CanOpen = r.MountPoint, r.MountPoint != ""
	if r.Status == nil {
		describeOld(&s, r)
		return s
	}
	st := r.Status
	s.CanSync, s.Left = true, st.Pending
	if st.Cleanup != nil {
		waiting, on := st.Cleanup.Waiting, st.Cleanup.On
		s.CleanupWaiting, s.CleanupOn = &waiting, &on
		s.Alarm = st.Cleanup.Alarm
		s.LeaseElsewhere = st.Cleanup.Elsewhere.After(time.Now())
	}
	switch {
	case st.Pending == nil:
		s.State, s.Text = Uploading, "Uploading"
	case *st.Pending == 0:
		s.State, s.Text = Uploaded, "Everything is uploaded"
	default:
		s.State, s.Text = Uploading, "Uploading, "+changes(*st.Pending)+" left"
	}
	if !st.Online {
		s.State, s.Text = Offline, "No connection to the bucket"
		if st.Pending != nil && *st.Pending > 0 {
			s.Text += ", " + changes(*st.Pending) + " wait"
		}
	}
	for _, m := range st.NeedsYou {
		s.State = Attention
		next := strings.NewReplacer("{ospacefs}", ospacefs, "{space}", r.Space).Replace(message(&m).Next)
		if last := len(s.Notes) - 1; last >= 0 && s.Notes[last].Next == next {
			s.Notes[last].Next = "" // once is enough
		}
		s.Notes = append(s.Notes, Note{Text: m.Text, Next: next, ID: seenID(next)})
	}
	if s.State == Attention {
		s.Text = "Needs you" // the notes say why; "uploading" would contradict them
	}
	const most = 3
	for i, ev := range slices.Backward(st.Events) {
		if i < len(st.Events)-most {
			break
		}
		s.Notes = append(s.Notes, Note{Text: strings.TrimSpace(ev.At.Local().Format("2 Jan 15:04") + "  " + ev.Path + ": " + ev.Message.Text)})
	}
	return s
}

func describeOld(s *Space, r mountRow) {
	switch d := r.Daemon; {
	case r.Error != "" || d == nil:
		s.State, s.Text = Unknown, "Its ospacefsd does not answer"
		if r.Error != "" {
			s.Notes = []Note{{Text: r.Error}}
		}
	case d.Pending == nil: // of a version that does not say it
		s.State, s.Text = Unknown, "Mounted"
	case d.Pending.Error != "":
		s.State, s.Text, s.Left = Attention, "Cannot upload", &d.Pending.Files
		s.Notes = []Note{{Text: d.Pending.Error}}
	case d.Pending.Files > 0:
		s.State, s.Text, s.Left = Uploading, "Uploading, "+changes(d.Pending.Files)+" left", &d.Pending.Files
	default:
		s.State, s.Text, s.Left = Uploaded, "Everything is uploaded", &d.Pending.Files
	}
}

// merge makes the list out of the names in the bucket and what this computer knows.
func merge(names []string, sizes map[string]int64, st statusAnswer, ospacefs string) []Space {
	by := map[string]*Space{}
	add := func(s Space) { by[s.Name] = &s }
	for _, name := range names {
		add(Space{Name: name, State: Unmounted, Text: "Not mounted", CanMount: true})
	}
	for _, r := range st.Mounts {
		add(describe(r, ospacefs))
	}
	for _, w := range st.Waiting {
		s := by[w.Space]
		if s == nil {
			add(Space{Name: w.Space, State: Unmounted, Text: "Not mounted", CanMount: true})
			s = by[w.Space]
		}
		s.State = Attention
		s.Notes = append(s.Notes, Note{Text: w.Text, Next: "Mount it to upload them."})
		if !s.CanMount { // the mounted one is another space with the same name
			s.Notes[len(s.Notes)-1].Next = "They belong to another space with this name, from another bucket."
		}
	}
	for _, u := range st.Unsaved {
		s := by[u.Space]
		if s == nil {
			add(Space{Name: u.Space, State: Unmounted, Text: "Not mounted", CanMount: true})
			s = by[u.Space]
		}
		s.State = Attention
		files := "1 file"
		if u.Files != 1 {
			files = fmt.Sprintf("%d files", u.Files)
		}
		s.Notes = append(s.Notes, Note{Text: files + " did not get into the bucket: " + u.Dir})
	}
	out := make([]Space, 0, len(by))
	for _, s := range by {
		if n, ok := sizes[s.Name]; ok {
			s.Bytes = &n
		}
		out = append(out, *s)
	}
	slices.SortFunc(out, func(a, b Space) int { return strings.Compare(a.Name, b.Name) })
	return out
}
