//go:build linux

package main

import (
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/checkpoint"
	"github.com/tejaswankalluri/open-spacefs/internal/daemon"
	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/fence"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/store/s3test"
)

// These tests kill the real programs with SIGKILL at each of their requests, before it has
// an effect and after it, when nobody gets the answer. Whatever a program was told is saved
// must be there afterwards, and all commands must go on as their texts say.

// manyCheckpoints in the environment makes a daemon write a checkpoint after a few commits.
const manyCheckpoints = "TEST_MANY_CHECKPOINTS"

func init() {
	if os.Getenv(manyCheckpoints) == "" {
		return
	}
	daemon.Tune = func(c *drive.Config) {
		c.Upkeep = 50 * time.Millisecond
		c.Policy = checkpoint.Policy{MinAge: 1, LargeMinAge: 1, LargeFiles: 500_000, Segments: 2, Backlog: 2, Records: 200_000, Quiet: 1, IdleSegments: 2, Spread: 1}
	}
}

// each calls do for the kill at the first request, the second, and so on, until do says
// that there was none. Without CRASH_FULL it leaves some out after the first ones, unless
// all is set.
func each(t *testing.T, all bool, do func(t *testing.T, kill func(pid func() int) (killed func() bool), b *s3test.Server) bool) {
	for _, after := range []bool{false, true} {
		for k := int64(1); ; k++ {
			if !all && os.Getenv("CRASH_FULL") == "" && k > 6 {
				k += 2
			}
			b := s3test.New(t, "")
			var n, dead atomic.Int64
			more := false
			kill := func(pid func() int) (killed func() bool) {
				n.Store(0)
				hook := func(w http.ResponseWriter, _ *http.Request, _ string) bool {
					if n.Add(1) != k {
						return dead.Load() != 0 // nothing after its death counts
					}
					// The request can be faster than the note about who sends it.
					err := errors.New("the process is not known")
					for end := time.Now().Add(10 * time.Second); err != nil && time.Now().Before(end); time.Sleep(time.Millisecond) {
						if p := pid(); p > 1 { // 0 would be this test and all around it
							dead.Store(1) // before it, as mount can end at once
							err = syscall.Kill(p, syscall.SIGKILL)
						}
					}
					if err != nil {
						t.Errorf("nobody was killed at request %d: %v", k, err)
					}
					s3test.Drop(w)
					return true
				}
				b.Set(func(s *s3test.Server) {
					if after {
						s.After = hook
					} else {
						s.Before = hook
					}
				})
				return func() bool {
					b.Set(func(s *s3test.Server) { s.Before, s.After = nil, nil })
					return dead.Load() != 0
				}
			}
			name := fmt.Sprintf("before %d", k)
			if after {
				name = fmt.Sprintf("after %d", k)
			}
			if !t.Run(name, func(t *testing.T) { more = do(t, kill, b) }) {
				return
			}
			if !more {
				break
			}
		}
	}
}

func (c *computer) daemonPID() int {
	if e := c.entry(); e != nil {
		return e.PID
	}
	return 0 // not yet
}

func TestV3CrashCreate(t *testing.T) {
	each(t, true, func(t *testing.T, kill func(func() int) func() bool, b *s3test.Server) bool {
		c := newComputer(t, b)
		cmd := c.cmd("create", testSpace)
		var pid atomic.Int64
		killed := kill(func() int { return int(pid.Load()) })
		b.SetDown(false)
		must(t, cmd.Start())
		pid.Store(int64(cmd.Process.Pid))
		_ = cmd.Wait()
		dead := killed()
		_, _, root := b.Get(metalog.RootKey(testSpace))
		if _, _, fenced := b.Get(fence.Key(testSpace)); root && !fenced {
			t.Error("a drive without the fence")
		}
		want := "is ready"
		if root {
			want = "Nothing was saved in it yet"
		}
		c.run(0, []string{"create", testSpace}, want)
		c.mount()
		must(t, write(c.path("a"), []byte("a"), false))
		c.unmount()
		return dead
	})
}

// The first mount, and one of a drive with changes that are not uploaded.
func TestV3CrashMount(t *testing.T) {
	for _, first := range []bool{true, false} {
		t.Run(fmt.Sprint("first ", first), func(t *testing.T) {
			each(t, false, func(t *testing.T, kill func(func() int) func() bool, b *s3test.Server) bool {
				c := newComputer(t, b)
				c.run(0, []string{"create", testSpace})
				if !first {
					c.mount()
					must(t, write(c.path("a"), []byte("before"), false))
					c.run(0, []string{"sync", testSpace})
					b.SetDown(true)
					must(t, write(c.path("a"), []byte("after"), false))
					must(t, os.Mkdir(c.path("d"), 0o755))
					must(t, write(c.path("d/b"), noise(100_000), false))
					c.run(0, []string{"unmount", testSpace, "--wait", "10ms"}, "not uploaded yet")
					b.SetDown(false)
				}
				killed := kill(c.daemonPID)
				out, err := c.cmd("mount", testSpace, "--at", c.mnt).CombinedOutput()
				if !killed() {
					must(t, err)
					c.unmount()
					return false
				}
				if err != nil { // else it was killed right after the mount
					if !strings.Contains(string(out), "ospacefs") {
						t.Errorf("no reason: %s", out)
					}
				} else {
					c.wantEnd(5 * time.Second)
				}
				c.mount()
				if !first {
					c.want("a", []byte("after"))
					c.want("d/b", noise(100_000))
				}
				must(t, write(c.path("c"), []byte("c"), false))
				c.unmount()
				c.run(0, []string{"forget", testSpace}, "still in the bucket")
				c.mount()
				c.want("c", []byte("c"))
				if !first {
					c.want("a", []byte("after"))
				}
				c.unmount()
				return true
			})
		})
	}
}

// saver writes files, and knows what must be there after a crash.
type saver struct {
	c    *computer
	sure map[string]string // what was saved for certain
	may  map[string]string // the last try, which can be there or not
}

func (s *saver) put(name, content string) bool {
	s.may[name] = content
	f, err := os.OpenFile(s.c.path(name), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return false
	}
	_, err = f.WriteString(content)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err != nil || cerr != nil {
		return false
	}
	s.sure[name] = content
	delete(s.may, name)
	return true
}

func (s *saver) check(c *computer) {
	c.t.Helper()
	for _, name := range slices.Sorted(maps.Keys(s.sure)) {
		data, err := os.ReadFile(c.path(name))
		if got := string(data); err != nil || got != s.sure[name] {
			// While it is written again it can be empty or have a part, as on any disk.
			if next, ok := s.may[name]; ok && err == nil && strings.HasPrefix(next, got) {
				continue
			}
			c.t.Errorf("%s: %v, %d bytes %.20q, saved were %d bytes %.20q", name, err, len(got), got, len(s.sure[name]), s.sure[name])
		}
	}
}

func (s *saver) work() bool {
	for i := range 8 {
		if !s.put(fmt.Sprintf("f%d", i), strings.Repeat(fmt.Sprintf("file %d ", i), 1+i*3000)) {
			return false
		}
		if i%3 == 2 && !s.put("again", fmt.Sprint("round ", i)) {
			return false
		}
		time.Sleep(30 * time.Millisecond) // for some commits, and so checkpoints
	}
	return true
}

func TestV3CrashSave(t *testing.T) {
	var checkpoints atomic.Int64
	each(t, false, func(t *testing.T, kill func(func() int) func() bool, b *s3test.Server) bool {
		c := newComputer(t, b)
		c.env = append(c.env, manyCheckpoints+"=1")
		c.run(0, []string{"create", testSpace})
		c.mount()
		s := &saver{c, map[string]string{}, map[string]string{}}
		killed := kill(c.daemonPID)
		done := s.work()
		if done {
			_ = c.cmd("sync", testSpace).Run()
		}
		dead := killed()
		if !dead && !done {
			t.Error("it cannot save, although nothing was killed")
		}
		if dead {
			c.wantEnd(5 * time.Second)
			c.run(0, []string{"status"}, "has ended")
			c.mount()
		}
		s.check(c)
		c.run(0, []string{"sync", testSpace}, "Everything is uploaded.")
		other := newComputer(t, b)
		other.mount()
		s.check(other)
		other.unmount()
		c.unmount()
		c.run(0, []string{"forget", testSpace}, "still in the bucket")
		_, body, _ := b.Get(metalog.RootKey(testSpace))
		if root, err := metalog.DecodeRoot(body); err != nil || root.Checkpoint != nil {
			must(t, err)
			checkpoints.Add(1)
		}
		return dead
	})
	if checkpoints.Load() == 0 {
		t.Error("there was never a checkpoint")
	}
}

func TestV3CrashUnmount(t *testing.T) {
	each(t, false, func(t *testing.T, kill func(func() int) func() bool, b *s3test.Server) bool {
		c := newComputer(t, b)
		c.env = append(c.env, manyCheckpoints+"=1")
		c.run(0, []string{"create", testSpace})
		c.mount()
		s := &saver{c, map[string]string{}, map[string]string{}}
		b.SetDown(true) // so that all is still to be done
		if !s.work() {
			t.Fatal("cannot save without a network")
		}
		killed := kill(c.daemonPID)
		b.SetDown(false)
		out, err := c.cmd("unmount", testSpace).CombinedOutput()
		if !killed() {
			must(t, err)
			return false
		}
		if strings.Contains(string(out), "Everything is uploaded") && c.has("unsent") {
			t.Errorf("it says that all is uploaded: %s", out)
		}
		if c.isMounted() && err == nil {
			t.Errorf("still mounted: %s", out)
		}
		c.run(0, []string{"status"})
		c.mount()
		s.check(c)
		c.unmount()
		other := newComputer(t, b)
		other.mount()
		s.check(other)
		other.unmount()
		return true
	})
}

// There is either all that this computer has of the drive, or nothing.
func TestV3CrashForget(t *testing.T) {
	b, c := newMounted(t)
	must(t, write(c.path("a"), noise(100_000), false))
	c.unmount()
	whole, half := 0, 0
	for i := range 40 {
		cmd := c.cmd("forget", testSpace)
		must(t, cmd.Start())
		time.Sleep(time.Duration(i) * 500 * time.Microsecond)
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		dirs, _ := filepath.Glob(filepath.Join(c.dir, "state", "open-spacefs", "drives", "*"))
		if len(dirs) == 0 {
			half++
			c.mount()
			c.want("a", noise(100_000))
			c.unmount()
			continue
		}
		whole++
		for _, file := range []string{"drive.json", "admitted", "last-status.json"} {
			if !c.has(file) {
				t.Fatalf("round %d: %s is missing", i, file)
			}
		}
	}
	t.Logf("%d times it was still there, %d times not", whole, half)
	c.run(0, []string{"forget", testSpace})
	b.SetDown(true)
	c.run(6, []string{"mount", testSpace, "--at", c.mnt}, "needs the internet")
}
