package ingest

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

// twoNodes is what a test does with one conflict copy that has two nodes.
type twoNodes struct {
	first string // what is written first: "copy" or "file"
	act   string // what is done to the copy
	again string // when the process ends once more
	open  bool   // both files stay open until then, and are written to once more
	late  string // what is done to all that there is after that
	// pace is the time between two of these, in which more lands. 0 means that the
	// network is away until all is done.
	pace time.Duration
}

// TestTwoNodes: a change of x is sent, and the process ends before it knows the outcome. It
// has become a conflict copy, which the next process finds in the State, while it still
// waits for the outcome. The user changes both x and the copy. Once the outcome is there,
// both changes are of the same file in the log, and one of them fits. Everything that was
// written has to be in the space in the end, on each machine, and each new name be told.
//
// What the user has seen under a name and then deletes or replaces is not needed any more.
// A name can show the other content once an outcome is there, as x itself does after every
// conflict, so the test looks right before each of these.
func TestTwoNodes(t *testing.T) {
	count := 0
	for _, first := range []string{"copy", "file"} {
		for _, act := range []string{"write", "rename", "chmod", "write, rename", "save over", "remove"} {
			for _, again := range []string{"never", "before the outcome", "outcome stored", "one landed", "both landed"} {
				for _, open := range []bool{false, true} {
					if open && (act == "remove" || act == "save over") {
						continue // nobody else can write to that
					}
					for _, late := range []string{"write", "save over", "remove", "chmod"} {
						for i, pace := range []time.Duration{0, 10, 40, 100, 1000} {
							if count++; !*modelCheck && (count/5+i)%5 != 0 {
								continue
							}
							x := twoNodes{first, act, again, open, late, pace * time.Millisecond}
							t.Run(fmt.Sprintf("%s first, %s, ends again %s, open %v, late %s, pace %d", first, act, again, open, late, pace), func(t *testing.T) {
								bubble(t, nil, x.run)
							})
						}
					}
				}
			}
		}
	}
}

func (x twoNodes) run(t *testing.T, b *netStore, m *machine) {
	o := newOther(t, b)
	defer o.log.Close(bg)
	_, goOn := landingCopy(t, b, m, o)
	b.down.Store(true)
	m.gate.kill()
	m.st.set(func() { m.st.applied = nil })
	goOn()
	m.stop()

	hold := make(chan struct{})
	var hook atomic.Pointer[func(*metalog.Request)] // changed while m runs
	submit := func(fn func(*metalog.Request)) { hook.Store(&fn) }
	submit(func(*metalog.Request) { <-hold })
	m.onSubmit = func(r *metalog.Request) { (*hook.Load())(r) }
	b.latency = 30 * time.Millisecond
	check(t, m.start(&gate{}))
	b.down.Store(false)

	marks := []string{"AAAA"}
	known := map[string]bool{} // what the user has seen and then given up
	add := func(f *File, mark string) {
		t.Helper()
		m.write(f, f.Stat().Size, []byte(mark))
		marks = append(marks, mark)
	}
	var files []*File
	onCopy := func() {
		if strings.HasPrefix(x.act, "write") {
			f, err := m.in.Open(bg, m.lookup(root, newCopy).Ino)
			check(t, err)
			add(f, "<copy 1>")
			files = append(files, f)
		}
		mode := uint32(0o600)
		switch x.act {
		case "chmod":
			check(t, m.in.SetAttr(bg, m.lookup(root, newCopy).Ino, &mode, nil))
		case "rename", "write, rename":
			check(t, m.in.Rename(bg, root, newCopy, root, "y"))
		case "save over":
			m.save(root, "tmp", []byte("<saved>"))
			marks = append(marks, "<saved>")
			check(t, m.in.Rename(bg, root, "tmp", root, newCopy))
		case "remove":
			check(t, m.in.Remove(bg, root, newCopy, false))
		}
	}
	onFile := func() {
		f := m.open(root, "x")
		if s := string(m.readFile(f)); s != "AAAA............" {
			t.Fatalf("x is %q", s)
		}
		add(f, "<file 1>")
		if x.first == "file" { // else a program would have to wait for the copy
			check(t, f.Close())
			return
		}
		files = append(files, f)
	}
	if x.first == "copy" {
		onCopy()
		onFile()
	} else {
		onFile()
		onCopy()
	}
	check(t, m.in.Sync(bg)) // the user is told that it is saved

	end := func() {
		m.gate.kill()
		select {
		case <-hold:
		default:
			close(hold)
		}
		m.stop()
		files = nil
	}
	online := make(chan struct{})
	restarted := func(*metalog.Request) {
		if x.pace == 0 {
			<-online
		}
	}
	if x.again == "before the outcome" {
		end()
		submit(restarted)
		check(t, m.start(&gate{}))
	} else {
		// Only the old commits go through for now.
		next := make(chan struct{})
		submit(func(r *metalog.Request) {
			if !r.Resubmit {
				<-next
			}
		})
		close(hold)
		time.Sleep(time.Minute)
		synctest.Wait()
		two := 0
		m.in.mu.Lock()
		numbers := map[uint64]map[*node]bool{}
		for _, s := range m.in.steps {
			if s.state != stepSettled {
				if numbers[s.node.base.logIno] == nil {
					numbers[s.node.base.logIno] = map[*node]bool{}
				}
				numbers[s.node.base.logIno][s.node] = true
				two = max(two, len(numbers[s.node.base.logIno]))
			}
		}
		m.in.mu.Unlock()
		if want := map[bool]int{true: 1, false: 2}[x.act == "save over"]; two != want {
			t.Errorf("%d nodes have one number, want %d", two, want)
		}
		if x.open {
			for i, f := range files {
				add(f, fmt.Sprintf("<open %d>", i))
			}
			check(t, m.in.Sync(bg))
		}
		switch x.again {
		case "never":
			if x.pace == 0 {
				go func() { <-online; close(next) }()
			} else {
				close(next)
			}
		case "outcome stored":
			m.gate.kill()
			close(next)
			end()
			submit(restarted)
			check(t, m.start(&gate{}))
		default:
			most := map[string]int{"one landed": 1, "both landed": 2}[x.again]
			landed := 0
			m.st.set(func() {
				m.st.applied = func() {
					if landed++; landed == most {
						m.gate.kill()
					}
				}
			})
			for _, f := range files {
				check(t, f.Close())
			}
			files = nil
			close(next)
			time.Sleep(time.Minute)
			m.st.set(func() { m.st.applied = nil })
			end()
			submit(restarted)
			check(t, m.start(&gate{}))
		}
	}
	for _, f := range files {
		check(t, f.Close())
	}
	// The user goes on with whatever is there under a name.
	names := map[string]bool{}
	for name := range m.in.Overlay(root) {
		names[name] = true
	}
	check(t, m.st.View(bg, func(v metalog.View) error {
		for _, ino := range m.st.all() {
			if n, _ := v.Inode(ino); n != nil && n.Parent == root && ino != root {
				names[n.Name] = true
			}
		}
		return nil
	}))
	for i, name := range slices.Sorted(maps.Keys(names)) {
		time.Sleep(x.pace)
		synctest.Wait() // so nothing lands between the look and the change
		s, err := m.in.Lookup(bg, root, name)
		if errors.Is(err, ErrNotExist) || name == "z" {
			continue
		}
		check(t, err)
		f, err := m.in.Open(bg, s.Ino)
		check(t, err)
		text := string(m.readFile(f))
		if testing.Verbose() {
			t.Logf("  the user sees %s: %q", name, text)
		}
		mark, mode := fmt.Sprintf("<late %d>", i), uint32(0o640)
		if x.late == "write" {
			add(f, mark)
		}
		check(t, f.Close())
		gone := func() {
			for _, mark := range marks {
				known[mark] = known[mark] || strings.Contains(text, mark)
			}
		}
		switch x.late {
		case "chmod":
			check(t, m.in.SetAttr(bg, s.Ino, &mode, nil))
		case "save over":
			gone()
			m.save(root, "tmp", []byte(mark))
			marks = append(marks, mark)
			check(t, m.in.Rename(bg, root, "tmp", root, name))
		case "remove":
			gone()
			check(t, m.in.Remove(bg, root, name, false))
		}
	}
	check(t, m.in.Sync(bg))
	close(online)
	m.flush()
	check(t, m.log.CatchUp(bg))

	all, texts := logFiles(t, b)
	if d := diff(m.seen(), all); d != "" {
		t.Errorf("this machine and the space differ: %s", d)
	}
	told := map[string]bool{"x": true, "y": true, "z": true}
	events := m.takeEvents()
	for _, e := range events {
		if e.Kind != Conflict && !(e.Kind == Refused && (e.Op == "remove" || e.Op == "rename")) { // it was changed, and stays
			t.Errorf("event %+v", e)
		}
		told[e.Name] = true
	}
	for name, text := range texts {
		if o.at(name) == nil || !told[name] {
			t.Errorf("nobody was told of %s: %q", name, text)
		}
	}
	for _, mark := range marks {
		if mark == "AAAA" && (x.act == "remove" || x.act == "save over") {
			continue
		}
		if !known[mark] && !slices.ContainsFunc(slices.Collect(maps.Values(texts)), func(s []byte) bool { return strings.Contains(string(s), mark) }) {
			t.Errorf("LOST: %s", mark)
		}
	}
	if t.Failed() || testing.Verbose() {
		for name, text := range texts {
			t.Logf("  %s: %q", name, text)
		}
		for _, e := range events {
			t.Logf("  event %v %s %q", e.Kind, e.Op, e.Name)
		}
	}
}
