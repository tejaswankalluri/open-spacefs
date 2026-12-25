//go:build linux || darwin

package chunkcache

import (
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// A program that is being started holds a copy of every open file for a moment. That
// must not keep a lock that was given back.
func TestLockWhileProgramsStart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "lock")
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					_ = exec.Command("true").Run()
				}
			}
		})
	}
	n, bad := 0, 0
	for end := time.Now().Add(300 * time.Millisecond); time.Now().Before(end); n++ {
		f, err := lockDir(path)
		if err != nil {
			bad++
			continue
		}
		f.Close()
	}
	close(stop)
	wg.Wait()
	if bad > 0 {
		t.Errorf("%d of %d locks failed though nobody had it", bad, n)
	}
}
