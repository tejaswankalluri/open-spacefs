package fusefs

import (
	"errors"
	"sync"
	"syscall"
	"time"

	"github.com/jacobsa/fuse"
	"github.com/jacobsa/fuse/fuseops"

	"github.com/tejaswankalluri/open-spacefs/internal/drive"
)

// resend is when everything is sent for the second time, see the package doc.
const resend = 1500 * time.Millisecond

// notifier tells the kernel what it has to forget.
type notifier struct {
	fs     *FS
	kernel *fuse.Notifier

	mu sync.Mutex
	// first is what has not been sent yet, each once and in order.
	first   []drive.Change
	waiting map[drive.Change]bool
	// second is what has to be sent again.
	second []later
	wake   chan struct{}
}

type later struct {
	c     drive.Change
	due   time.Time
	tries int // that failed
}

func newNotifier(fs *FS) *notifier {
	return &notifier{fs: fs, kernel: fuse.NewNotifier(), waiting: map[drive.Change]bool{}, wake: make(chan struct{}, 1)}
}

func (n *notifier) add(cs []drive.Change) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, c := range cs {
		if !n.waiting[c] {
			n.waiting[c] = true
			n.first = append(n.first, c)
		}
	}
	select {
	case n.wake <- struct{}{}:
	default:
	}
}

// take returns what to send now, or how long to wait.
func (n *notifier) take() (l later, isFirst bool, wait time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(n.first) > 0 {
		c := n.first[0]
		n.first = n.first[1:]
		delete(n.waiting, c) // before it is sent: a change from now on needs another
		return later{c: c}, true, 0
	}
	if len(n.second) == 0 {
		return l, false, time.Hour
	}
	l = n.second[0]
	if wait = time.Until(l.due); wait <= 0 {
		n.second = n.second[1:]
	}
	return l, false, wait
}

func (n *notifier) again(l later, d time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	l.due = time.Now().Add(d)
	n.second = append(n.second, l)
}

func (n *notifier) run(stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		default:
		}
		l, isFirst, wait := n.take()
		if wait > 0 {
			t := time.NewTimer(wait)
			select {
			case <-t.C:
			case <-n.wake:
			case <-stop:
				t.Stop()
				return
			}
			t.Stop()
			continue
		}
		if l.c.All {
			n.add(n.fs.d.Known())
			continue
		}
		err := n.send(l.c)
		switch {
		case err != nil && !errors.Is(err, syscall.ENOENT):
			if l.tries++; l.tries <= 10 {
				n.again(l, resend)
			} else {
				n.fs.o.Logger.Warn("fuse: the kernel was not told about a change", "id", l.c.ID, "err", err)
			}
		case isFirst:
			// The kernel handles late content itself, so do not drop it twice.
			l.c.Data = false
			n.again(l, resend)
		}
	}
}

func (n *notifier) send(c drive.Change) error {
	id := fuseops.InodeID(c.ID)
	switch {
	case c.Name != "":
		return n.kernel.InvalidateEntry(id, c.Name)
	case c.Data:
		return n.kernel.InvalidateInode(id, 0, 0)
	}
	return n.kernel.InvalidateInode(id, -1, 0)
}
