package daemon

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/localstate"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/store/s3test"
)

// If the kernel does not hand over in time what programs have written, nobody may say that
// all is uploaded, although the drive has sent all that it knows of.
func TestFinishWithoutHandOver(t *testing.T) {
	for _, slow := range []bool{false, true} {
		b, err := store.OpenS3(s3test.New(t, "").Storage(""))
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()
		if _, err := metalog.CreateRoot(t.Context(), b, "photos"); err != nil {
			t.Fatal(err)
		}
		d := &daemon{
			Options: Options{Space: "photos", Backend: b, Log: slog.New(slog.DiscardHandler)},
			gone:    make(chan struct{}), term: make(chan struct{}), now: make(chan struct{}), ended: make(chan struct{}),
			notices: map[string]messages.Message{}, eventing: make(chan struct{}, 1),
			lost: func() map[uint64]error { return nil },
			writeBack: func(context.Context) error {
				if slow {
					return context.DeadlineExceeded
				}
				return nil
			},
		}
		if d.held, err = localstate.Open(t.TempDir(), localstate.Address{Space: "photos"}); err != nil {
			t.Fatal(err)
		}
		if _, err := d.held.MarkUnsent(); err != nil {
			t.Fatal(err)
		}
		if d.drive, err = drive.Open(t.Context(), drive.Config{Backend: b, Space: "photos", Dir: d.held.Dir, CacheDir: t.TempDir()}); err != nil {
			t.Fatal(err)
		}
		abort := filepath.Join(t.TempDir(), "abort")
		if d.abort, err = os.Create(abort); err != nil {
			t.Fatal(err)
		}
		if !slow { // the mount has ended
			close(d.gone)
		}
		d.finish(control.DefaultWait)
		// The connection to the kernel is ended if it is still there.
		if data, err := os.ReadFile(abort); err != nil || (len(data) > 0) != slow {
			t.Errorf("slow %v: abort %q %v", slow, data, err)
		}
		var st control.Status
		if err := localstate.Read(d.held.Dir, localstate.StatusFile, &st); err != nil {
			t.Fatal(err)
		}
		_, err = os.Stat(filepath.Join(d.held.Dir, localstate.UnsentFile))
		if marked := err == nil; marked != slow || st.Pending.None() == slow || d.final.Pending != st.Pending {
			t.Errorf("slow %v: marked %v, pending %v", slow, marked, st.Pending)
		}
		d.held.Close()
	}
}
