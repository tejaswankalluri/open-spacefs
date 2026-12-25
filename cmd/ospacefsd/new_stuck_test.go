//go:build linux

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	gosync "sync"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/daemon"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/drive"
	"github.com/tejaswankalluri/open-spacefs/internal/ingest"
	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// stuckWrites in the environment makes a daemon keep all writes waiting for good as soon
// as there is a file of this name. It makes the same name with ".now" when one waits.
const stuckWrites = "TEST_STUCK_WRITES"

// smallLog in the environment gives a daemon a small write log, and it does not wait for room.
const smallLog = "TEST_SMALL_LOG"

type stuckWAL struct {
	ingest.WAL
	file string
}

func (w stuckWAL) Append(ctx context.Context, h wal.Header, payload ...[]byte) (wal.Location, error) {
	if _, err := os.Stat(w.file); err == nil {
		_ = os.WriteFile(w.file+".now", nil, 0o600)
		select {}
	}
	return w.WAL.Append(ctx, h, payload...)
}

// mapFile in the environment makes this program change the file of that name through a
// memory map, say so, and wait for the end of its input. The test cannot do that itself: it
// would hang, even when it only starts a program.
const (
	mapFile = "TEST_MAP_FILE"
	mapOn   = "TEST_MAP_ON" // go on changing it, and note in this file what is there
)

func mapping(t *testing.T, path, on string) (end func()) {
	t.Helper()
	program := exec.Command("/proc/self/exe")
	program.Env = []string{mapFile + "=" + path}
	if on != "" {
		program.Env = append(program.Env, mapOn+"="+on)
	}
	in, err := program.StdinPipe()
	must(t, err)
	out, err := program.StdoutPipe()
	must(t, err)
	must(t, program.Start())
	end = gosync.OnceFunc(func() { in.Close(); _ = program.Wait() })
	t.Cleanup(end)
	if _, err := bufio.NewReader(out).ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	return end
}

func init() {
	if path := os.Getenv(mapFile); path != "" {
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			panic(err)
		}
		m, err := syscall.Mmap(int(f.Fd()), 0, 6, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
		if err != nil {
			panic(err)
		}
		copy(m, "second")
		fmt.Println("ready")
		if path := os.Getenv(mapOn); path != "" {
			f, err := os.OpenFile(path, os.O_RDWR, 0)
			if err != nil {
				panic(err)
			}
			noted, err := syscall.Mmap(int(f.Fd()), 0, 6, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
			if err != nil {
				panic(err)
			}
			go func() {
				for i := 0; ; i++ {
					now := fmt.Sprintf("%06d", i%1e6)
					copy(m, now) // it ends here if the drive is gone
					copy(noted, now)
					time.Sleep(100 * time.Microsecond)
				}
			}()
		}
		_, _ = io.Copy(io.Discard, os.Stdin)
		os.Exit(0)
	}
	if os.Getenv(smallLog) != "" {
		daemon.Tune = func(c *drive.Config) {
			before := c.Ingest
			c.Ingest = func(c *ingest.Config) {
				before(c)
				c.MaxBytes, c.FullWait = 20<<20, -1
			}
		}
	}
	file := os.Getenv(stuckWrites)
	if file == "" {
		return
	}
	daemon.Tune = func(c *drive.Config) {
		before := c.Ingest
		c.Ingest = func(c *ingest.Config) {
			before(c)
			c.WAL = stuckWAL{c.WAL, file}
		}
	}
}

// If the daemon ends while the kernel waits for it with data of a memory map, SIGKILL alone
// leaves a process that never ends, and with it the locks and the program with the map.
func TestV3KilledWhileAsked(t *testing.T) {
	for _, how := range []string{"status", "mount", "unmount", "forget", "not announced", "told about a change"} {
		t.Run(how, func(t *testing.T) {
			b, c := newMounted(t)
			must(t, write(c.path("a"), []byte("before"), false))
			c.run(0, []string{"unmount", testSpace}, "Everything is uploaded.")
			other := newComputer(t, b)
			other.mount()
			file := filepath.Join(t.TempDir(), "stuck")
			env := c.env
			c.env = append(c.env[:len(c.env):len(c.env)], stuckWrites+"="+file)
			c.mount()
			c.env = env
			id, err := daemonctl.MountID(c.mnt)
			must(t, err)
			abort, err := daemonctl.OpenAbort(id)
			must(t, err)
			pid := c.entry().PID
			end := mapping(t, c.path("a"), "")
			t.Cleanup(func() { _, _ = abort.WriteString("1"); abort.Close() }) // before that, or it hangs
			must(t, os.WriteFile(file, nil, 0o600))
			sync := c.cmd("sync", testSpace)
			if how == "told about a change" { // which makes the daemon talk to the kernel by itself
				must(t, write(other.path("a"), []byte("others"), false))
				other.run(0, []string{"sync", testSpace})
				sync = c.cmd("version")
			}
			must(t, sync.Start())
			defer sync.Wait()
			eventually(t, "the write", 10*time.Second, func() bool { _, err := os.Stat(file + ".now"); return err == nil })
			must(t, syscall.Kill(pid, syscall.SIGKILL))
			time.Sleep(time.Second)
			if threads, _ := os.ReadDir(fmt.Sprintf("/proc/%d/task", pid)); len(threads) == 0 {
				t.Fatal("it has ended by itself, so this tests nothing")
			}
			switch how {
			case "status":
				if text := c.run(0, []string{"status"}, "has ended"); strings.Contains(text, "uploads") {
					t.Error(text)
				}
			case "unmount":
				c.run(0, []string{"unmount", testSpace}, "unmounted")
			case "forget":
				c.run(1, []string{"forget", testSpace})
			case "not announced": // as if it had come only as far as the mount
				path := filepath.Join(c.dir, "state", "open-spacefs", "mounts", testSpace+".json")
				data, err := os.ReadFile(path)
				must(t, err)
				var e map[string]any
				must(t, json.Unmarshal(data, &e))
				delete(e, "socket")
				delete(e, "device")
				e["format"] = "unknown"
				data, err = json.Marshal(e)
				must(t, err)
				must(t, os.WriteFile(path, data, 0o600))
			}
			c.mount()
			_ = sync.Wait()
			end()
			if how == "told about a change" {
				c.want("a", []byte("others"))
			} else {
				c.want("a", []byte("before"))
			}
			must(t, write(c.path("a"), []byte("third"), false))
			c.run(0, []string{"sync", testSpace}, "Everything is uploaded.")
			c.unmount()
		})
	}
}

// The kernel saves later what was written through a memory map. If that fails, no program
// learns of it, so ospacefs has to say it.
func TestV3MappedNotSaved(t *testing.T) {
	const size = 8 << 20
	for _, how := range []string{"sync", "unmount"} {
		t.Run(how, func(t *testing.T) {
			b, c := newMounted(t)
			must(t, os.Mkdir(c.path("d"), 0o755))
			must(t, write(c.path("d/a"), make([]byte, size), false))
			c.run(0, []string{"unmount", testSpace}, "Everything is uploaded.")
			env := c.env
			c.env = append(c.env[:len(c.env):len(c.env)], smallLog+"=1")
			c.mount()
			c.env = env
			m, end := mapped(t, c.path("d/a"), size)
			defer end()
			_ = bytes.Count(m, []byte{1}) // so that all of it is in the cache
			b.SetDown(true)
			for round := range 5 { // more than fits
				for i := range m {
					m[i] = byte(round + i*i>>8)
				}
				if round < 4 {
					_ = c.cmd("sync", testSpace, "--wait", "1s").Run()
				}
			}
			b.SetDown(false)
			if how == "sync" {
				c.run(1, []string{"sync", testSpace}, "Not all that programs have changed could be saved: d/a", "again")
				c.run(0, []string{"status"}, "d/a: Not all that a program has changed in it could be saved.")
				must(t, write(c.path("d/a"), noise(5), false))
				c.run(0, []string{"sync", testSpace}, "Everything is uploaded.")
				end()
				c.unmount()
				return
			}
			end()
			if text := c.run(0, []string{"unmount", testSpace}); strings.Contains(text, "Everything is uploaded") || !c.has("unsent") {
				t.Errorf("mark %v: %s", c.has("unsent"), text)
			}
			c.mount()
			c.run(0, []string{"status"}, "d/a: Not all that a program has changed in it could be saved.")
			c.unmount()
		})
	}
}

// A program goes on changing a file while the drive is taken away. If its last changes are
// lost nobody may say that everything is uploaded.
func TestV3MappedUntilTheEnd(t *testing.T) {
	lost := 0
	for range 6 {
		_, c := newMounted(t)
		must(t, write(c.path("a"), []byte("before"), false))
		noted := filepath.Join(t.TempDir(), "noted")
		must(t, os.WriteFile(noted, []byte("before"), 0o600))
		end := mapping(t, c.path("a"), noted)
		must(t, syscall.Kill(c.entry().PID, syscall.SIGTERM))
		c.wantEnd(30 * time.Second)
		end()
		unsent, pending := c.has("unsent"), c.lastPending()
		c.mount()
		if unsent != (pending != "0") {
			t.Errorf("mark %v, %s changes", unsent, pending)
		}
		if unsent {
			lost++
			c.run(0, []string{"status"}, "a: A program was still changing it when the drive was unmounted.")
		} else {
			want, err := os.ReadFile(noted)
			must(t, err)
			c.want("a", want)
		}
		c.unmount()
	}
	t.Logf("%d of 6 times something was lost, and it said so", lost)
}
