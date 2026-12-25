//go:build linux

package fusefs

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/drive"
)

// TestCacheRules checks what the kernel is told to keep. In the other tests the
// notifications hide most mistakes here: these rules are for an answer that is on its
// way while something changes.
func TestCacheRules(t *testing.T) {
	b := newStore()
	m, o := start(t, b, t.TempDir(), tune{}), start(t, b, t.TempDir(), tune{})
	ctx := context.Background()
	m.write("f", "one")
	var a drive.Attr
	within(t, "the file", func() (err error) { a, err = o.d.Resolve(ctx, "f"); return err })
	m.flush()
	time.Sleep(300 * time.Millisecond)
	o.fs.keep(a.ID)
	want(t, "kept if nothing has changed", o.fs.keep(a.ID), true)
	v := o.d.Version()
	want(t, "an answer that is right may be cached", o.fs.expires(v, true).IsZero(), false)
	want(t, "if the drive allows it", o.fs.expires(v, false).IsZero(), true)

	m.write("f", "two")
	within(t, "the change", func() error {
		if o.d.Version() == v {
			return errors.New("not there")
		}
		return nil
	})
	m.flush()
	time.Sleep(300 * time.Millisecond)
	want(t, "an answer from before the change expires", o.fs.expires(v, true).IsZero(), true)
	want(t, "pages from before the change are kept", o.fs.keep(a.ID), false)
	want(t, "those after it", o.fs.keep(a.ID), true)

	// A name can reach the kernel after the notification about it.
	left := func(name string) (n int) {
		o.fs.inval.mu.Lock()
		defer o.fs.inval.mu.Unlock()
		for _, l := range o.fs.inval.second {
			if l.c.Name == name {
				n++
			}
		}
		return n
	}
	o.fs.inval.add([]drive.Change{{ID: drive.RootID, Name: "name"}})
	within(t, "sent once", func() error {
		if left("name") != 1 {
			return errors.New("not going to be sent again")
		}
		return nil
	})
	within(t, "sent twice", func() error {
		if left("name") != 0 {
			return errors.New("still waiting")
		}
		return nil
	})
}
