package daemon

import (
	"encoding/json"
	"os"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/messages"
)

// Start tells the ospacefs that has started this process how it goes. All its methods
// also work if nobody listens, or not any more: that never ends a daemon.
type Start struct {
	mu   sync.Mutex
	pipe *os.File // nil if nobody listens
}

// OpenStart takes the pipe from the environment. Call it before anything else: a program
// that is started before would keep the pipe open, and ospacefs would wait for it.
func OpenStart() *Start {
	text, ok := os.LookupEnv(control.StartFD)
	_ = os.Unsetenv(control.StartFD)
	fd, err := strconv.Atoi(text)
	if !ok || err != nil || fd < 3 {
		return &Start{}
	}
	syscall.CloseOnExec(fd)
	_ = syscall.SetNonblock(fd, true) // for the deadline
	return &Start{pipe: os.NewFile(uintptr(fd), "start")}
}

func (s *Start) send(ev control.StartEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pipe == nil {
		return
	}
	_ = s.pipe.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if err := json.NewEncoder(s.pipe).Encode(ev); err != nil || ev.Error != nil || ev.Ready != nil {
		s.pipe.Close()
		s.pipe = nil
	}
}

func (s *Start) phase(name string) {
	s.send(control.StartEvent{Progress: &control.Progress{Phase: name}})
}

func (s *Start) warn(m messages.Message) { s.send(control.StartEvent{Warning: &m}) }

// Fail says why there will be no mount.
func (s *Start) Fail(m messages.Message) { s.send(control.StartEvent{Error: &m}) }

// beat shows that the daemon is alive until the returned function is called.
func (s *Start) beat() (stop func()) {
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(control.Heartbeat)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				s.send(control.StartEvent{})
			case <-done:
				return
			}
		}
	}()
	return sync.OnceFunc(func() { close(done) })
}
