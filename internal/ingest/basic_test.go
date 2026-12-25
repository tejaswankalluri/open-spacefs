package ingest

import (
	"bytes"
	"testing"
	"testing/synctest"
	"time"
)

func TestSaveAndRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newStore(t)
		m := newMachine(t, b, nil)
		defer m.stop()
		d := m.mkdir(root, "docs")
		small, big := []byte("hello"), noise(1, 3<<20)
		m.save(d, "small", small)
		m.save(d, "big", big)
		_, err := m.in.Symlink(bg, root, "link", "docs/small", 1)
		check(t, err)
		want := m.seen()
		if len(want) != 4 {
			t.Fatalf("%v", want)
		}
		m.flush()
		if s := diff(logTree(t, b), want); s != "" {
			t.Fatal(s)
		}
		if s := diff(m.seen(), want); s != "" {
			t.Fatal(s)
		}
		f := m.open(d, "big")
		m.write(f, 1<<20, []byte("changed"))
		copy(big[1<<20:], "changed")
		if !bytes.Equal(m.readFile(f), big) {
			t.Fatal("open file has the wrong bytes")
		}
		check(t, f.Close())
		check(t, m.in.Rename(bg, d, "small", root, "moved"))
		check(t, m.in.Remove(bg, root, "link", false))
		want = m.seen()
		m.flush()
		if s := diff(logTree(t, b), want); s != "" {
			t.Fatal(s)
		}
		m.noEvents()
		time.Sleep(5 * time.Second)
		if n := len(m.mem.Live()); n > 2 {
			t.Fatalf("%d records are left", n)
		}
	})
}
