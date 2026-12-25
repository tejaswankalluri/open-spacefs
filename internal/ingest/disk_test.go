package ingest

import (
	"bufio"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/wal"
)

// The tests here use the real write log on a disk, and real time.

func diskMachine(t testing.TB, b *netStore, dir string, o wal.Options, g *gate, more ...func(*Config)) *machine {
	t.Helper()
	w, err := wal.Open(dir, o)
	check(t, err)
	t.Cleanup(func() { w.Close() })
	m := &machine{t: t, b: b, wal: w, st: newState(), host: "me", tune: func(c *Config) {
		c.Interval, c.Linger, c.MaxAge = 20*time.Millisecond, time.Millisecond, 100*time.Millisecond
		for _, fn := range more {
			fn(c)
		}
	}}
	check(t, m.start(g))
	return m
}

// Without a network, large files come and go, and small ones stay. Each keeps a
// segment of dead records on the disk until these are compacted.
func TestCompactOffline(t *testing.T) {
	heavy(t)
	b := newStore(t)
	m := diskMachine(t, b, t.TempDir(), wal.Options{SegmentSize: 1 << 20, MaxBytes: 8 << 20}, &gate{})
	defer m.stop()
	m.in.mu.Lock()
	m.in.cfg.FullWait = 40 * time.Second
	m.in.mu.Unlock()
	b.down.Store(true)
	for i := range 40 {
		m.save(root, "large", noise(uint64(i), 700<<10))
		m.save(root, fmt.Sprint(i), []byte("small"))
		check(t, m.in.Remove(bg, root, "large", false))
	}
	want := m.seen()
	b.down.Store(false)
	m.in.Resume()
	m.flush()
	if s := diff(logTree(t, b), want); s != "" {
		t.Fatal(s)
	}
}

// TestSmallDisk writes much more than the WAL can hold, next to a file that is
// never closed and so keeps old records alive.
func TestSmallDisk(t *testing.T) {
	heavy(t)
	b := newStore(t)
	m := diskMachine(t, b, t.TempDir(), wal.Options{SegmentSize: 1 << 20, MaxBytes: 8 << 20}, &gate{})
	defer m.stop()
	log := m.create(root, "log")
	for i := range 60 {
		m.write(log, int64(i*10), []byte("0123456789"))
		m.save(root, fmt.Sprint(i), noise(uint64(i), 700<<10))
		if i%3 == 0 {
			check(t, m.in.Remove(bg, root, fmt.Sprint(i), false))
		}
	}
	want := m.seen()
	if len(want) != 41 {
		t.Fatalf("%d files", len(want))
	}
	m.flush()
	check(t, log.Close())
	if s := diff(logTree(t, b), want); s != "" {
		t.Fatal(s)
	}
	m.noEvents()
}

const killDir = "INGEST_KILL_DIR"

// TestKillChild is the process that TestKillNine kills. It has no network, and
// says on stdout which files it has closed.
func TestKillChild(t *testing.T) {
	dir := os.Getenv(killDir)
	if dir == "" {
		t.Skip("helper for TestKillNine")
	}
	time.AfterFunc(20*time.Second, func() { os.Exit(3) }) // in case the parent died
	b := newStore(t)
	m := diskMachine(t, b, dir, wal.Options{}, &gate{}, func(*Config) {
		// Before the first upload: nobody else will ever see what lands in this store.
		b.down.Store(true)
	})
	for i := 0; ; i++ {
		name := fmt.Sprintf("%s-%d", os.Getenv(killDir+"_RUN"), i)
		m.save(root, name, noise(uint64(i), i*777%20_000))
		if i%4 == 3 {
			check(t, m.in.Rename(bg, root, name, root, name+"r"))
			name += "r"
		}
		fmt.Println("closed", name, i)
	}
}

// TestKillNine kills a real process and checks that all it had closed is still
// there, and arrives.
func TestKillNine(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "wal")
	closed := map[string]int{}
	for run := range 3 {
		cmd := exec.Command(os.Args[0], "-test.run=^TestKillChild$")
		cmd.Env = append(os.Environ(), killDir+"="+dir, fmt.Sprintf("%s_RUN=%d", killDir, run))
		out, err := cmd.StdoutPipe()
		check(t, err)
		check(t, cmd.Start())
		time.AfterFunc(time.Duration(200+rand.IntN(300))*time.Millisecond, func() { _ = cmd.Process.Kill() })
		lines := bufio.NewReader(out)
		for {
			line, err := lines.ReadString('\n')
			if err == io.EOF {
				break // the last line may be cut off
			}
			check(t, err)
			var name string
			var i int
			if _, err := fmt.Sscanf(line, "closed %s %d", &name, &i); err == nil {
				closed[name] = i
			} else if strings.Contains(line, "FAIL") {
				t.Fatal(line)
			}
		}
		_ = cmd.Wait()
	}
	if len(closed) < 20 {
		t.Fatalf("only %d files", len(closed))
	}
	b := newStore(t)
	m := diskMachine(t, b, dir, wal.Options{}, &gate{})
	defer m.stop()
	m.flush()
	_, files := logFiles(t, b)
	for name, i := range closed {
		if string(files[name]) != string(noise(uint64(i), i*777%20_000)) {
			t.Errorf("%s: %d bytes in the log", name, len(files[name]))
		}
	}
	t.Logf("%d files, %d in the log, %d commits", len(closed), len(files), b.commits.Load())
}
