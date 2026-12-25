//go:build linux

package main

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math/rand/v2"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/store/s3test"
)

// TestV3Soak runs only with SOAK set to how long, such as SOAK=20m. Two computers with the
// real programs work with one drive, while requests fail, answers get lost, the network goes
// away, daemons are killed, and the drive is unmounted and mounted. After each minute both
// upload everything, and each must have what the other has saved.
//
// SOAK_SEED repeats the choices of a run, though not its timing.
func TestV3Soak(t *testing.T) {
	limit, err := time.ParseDuration(os.Getenv("SOAK"))
	if err != nil {
		t.Skip("set SOAK to how long it is to run")
	}
	seed := uint64(time.Now().UnixNano())
	if s := os.Getenv("SOAK_SEED"); s != "" {
		_, err := fmt.Sscan(s, &seed)
		must(t, err)
	}
	t.Logf("SOAK_SEED=%d", seed)
	b := s3test.New(t, "")
	users := []*user{newUser(t, b, "one", seed), newUser(t, b, "two", seed+1)}
	users[0].run(0, []string{"create", testSpace})
	for _, u := range users {
		u.env = append(u.env, manyCheckpoints+"=1")
		u.mount()
		must(t, os.MkdirAll(u.path(u.name), 0o755))
	}
	must(t, os.MkdirAll(users[0].path("shared"), 0o755))
	users[0].run(0, []string{"sync", testSpace})
	eventually(t, "the shared folder", time.Minute, func() bool { _, err := os.Stat(users[1].path("shared")); return err == nil })

	rnd := rand.New(rand.NewPCG(seed, 99))
	begin := time.Now()
	for round := 1; time.Since(begin) < limit; round++ {
		b.Set(func(s *s3test.Server) { s.Fail, s.Lose, s.Latency = 0.01, 0.01, 5*time.Millisecond })
		var wg sync.WaitGroup
		end := time.Now().Add(min(time.Minute, limit/4))
		for _, u := range users {
			wg.Go(func() { u.work(end) })
		}
		for time.Until(end) > 15*time.Second { // the network
			time.Sleep(time.Duration(rnd.IntN(12_000)) * time.Millisecond)
			network.cut()
			b.SetDown(true)
			time.Sleep(time.Duration(rnd.IntN(8_000)) * time.Millisecond)
			b.SetDown(false)
			network.back()
		}
		wg.Wait()
		if t.Failed() {
			return
		}
		b.Set(func(s *s3test.Server) { s.Fail, s.Lose = 0, 0 })
		for _, u := range users {
			u.run(0, []string{"sync", testSpace, "--wait", "2m"}, "Everything is uploaded.")
		}
		// What is uploaded shows on the other computer after a moment.
		var first, second map[string]string
		same := func() bool {
			first, second = users[0].tree(), users[1].tree()
			return maps.Equal(first, second)
		}
		for wait := time.Now().Add(40 * time.Second); !same(); time.Sleep(time.Second) {
			if time.Now().After(wait) {
				t.Fatalf("round %d: the computers have different files:\n%s", round, difference(first, second))
			}
		}
		for _, u := range users {
			own := map[string]string{}
			for name, sum := range first {
				if strings.HasPrefix(name, u.name+"/") {
					own[name] = sum
				}
			}
			if !maps.Equal(own, u.files) {
				t.Fatalf("round %d: %s has saved other files:\n%s", round, u.name, difference(own, u.files))
			}
			if st := u.status(); len(st.NeedsYou) != 0 || !st.Online || !st.Pending.None() {
				t.Errorf("round %d: %s: %+v", round, u.name, st)
			}
			mb, files := u.resources()
			t.Logf("%v round %d, %s: %d files, %d steps, %d kills, %d mounts, %d reads without a network, %d MB, %d open files", time.Since(begin).Round(time.Second), round, u.name, len(u.files), u.steps, u.kills, u.mounts, u.unread, mb, files)
			if mb > 800 || files > 300 {
				t.Errorf("round %d: %s uses too much", round, u.name)
			}
		}
	}
	counts := b.Counts()
	t.Logf("requests: %v", counts)
	for _, u := range users {
		u.unmount()
		u.run(0, []string{"forget", testSpace}, "still in the bucket")
	}
	third := &user{computer: newComputer(t, b)} // it has nothing but the bucket
	third.mount()
	third.computer.unmount()
	third.mount()
	for _, u := range users {
		all := third.tree()
		for name, sum := range u.files {
			if all[name] != sum {
				t.Errorf("a new computer has something else as %s", name)
			}
		}
	}
	third.unmount()
}

// outage knows when the network was away.
type outage struct {
	mu    sync.Mutex
	down  bool
	ended time.Time
}

var network outage

func (o *outage) cut()  { o.mu.Lock(); o.down = true; o.mu.Unlock() }
func (o *outage) back() { o.mu.Lock(); o.down, o.ended = false, time.Now(); o.mu.Unlock() }

// felt says whether the network was away at some time after t.
func (o *outage) felt(t time.Time) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.down || o.ended.After(t)
}

// read reads a file. What is uploaded and not in the cache needs the network, so while that
// is away EIO is right. It must work again soon after, and any other EIO is a mistake.
func (u *user) read(name string) ([]byte, error) {
	for until := time.Now().Add(30 * time.Second); ; time.Sleep(300 * time.Millisecond) {
		began := time.Now()
		data, err := os.ReadFile(u.path(name))
		if !errors.Is(err, syscall.EIO) || !network.felt(began.Add(-time.Second)) || time.Now().After(until) {
			return data, err
		}
		u.unread++
	}
}

// user works on one computer, one step after the other.
type user struct {
	*computer
	name string
	rnd  *rand.Rand
	// files has the hash of each file in the folder of this user. Nobody else writes there.
	files map[string]string
	// loose are files that may be as they were at one of the last steps if the daemon is
	// killed, since no fsync has confirmed them: all that they have been, "" for not there.
	loose                map[string][]string
	steps, kills, mounts int
	unread               int // reads that failed while the network was away
}

func newUser(t *testing.T, b *s3test.Server, name string, seed uint64) *user {
	return &user{
		computer: newComputer(t, b), name: name, rnd: rand.New(rand.NewPCG(seed, 1)),
		files: map[string]string{}, loose: map[string][]string{},
	}
}

func hash(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data))[:16] }

func (u *user) work(end time.Time) {
	disturb := time.Now().Add(time.Duration(10+u.rnd.IntN(20)) * time.Second)
	for time.Now().Before(end) && !u.t.Failed() {
		if time.Now().After(disturb) {
			disturb = time.Now().Add(time.Duration(10+u.rnd.IntN(25)) * time.Second)
			if u.rnd.IntN(3) > 0 {
				u.kill()
			} else if out, err := u.cmd("unmount", testSpace, "--wait", fmt.Sprint(u.rnd.IntN(4000)+1, "ms")).CombinedOutput(); err != nil {
				u.t.Errorf("%s: unmount: %v %s", u.name, err, out)
			}
			if out, err := u.cmd("mount", testSpace, "--at", u.mnt).CombinedOutput(); err != nil {
				u.t.Errorf("%s: mount again: %v %s", u.name, err, out)
				return
			}
			u.mounts++
			u.settle()
		}
		u.steps++
		if err := u.step(); err != nil {
			u.t.Errorf("%s: step %d: %v", u.name, u.steps, err)
		}
		time.Sleep(time.Duration(u.rnd.IntN(120)) * time.Millisecond)
	}
}

func (u *user) kill() {
	u.kills++
	if err := syscall.Kill(u.entry().PID, syscall.SIGKILL); err != nil {
		u.t.Error(err)
	}
	eventually(u.t, "the end after SIGKILL", 10*time.Second, func() bool { return !u.entry().Running() })
}

// settle finds out which of the steps without an fsync are there after a new start.
func (u *user) settle() {
	for name, states := range u.loose {
		now := ""
		if data, err := u.read(name); err == nil {
			now = hash(data)
		} else if !errors.Is(err, fs.ErrNotExist) {
			u.t.Errorf("%s: %s: %v", u.name, name, err)
		}
		if !slices.Contains(states, now) && !strings.HasSuffix(name, ".tmp") { // that one can be half
			u.t.Errorf("%s: %s has a content that it never had: %q, not one of %q", u.name, name, now, states)
		}
		u.is(name, now)
	}
	clear(u.loose)
}

func (u *user) is(name, sum string) {
	if sum == "" {
		delete(u.files, name)
	} else {
		u.files[name] = sum
	}
}

// change notes a step that no fsync has confirmed.
func (u *user) change(name, sum string) {
	if len(u.loose[name]) == 0 {
		u.loose[name] = []string{u.files[name]}
	}
	u.loose[name] = append(u.loose[name], sum)
	u.is(name, sum)
}

func (u *user) content() []byte {
	n := u.rnd.IntN(16 << 10)
	if u.rnd.IntN(50) == 0 {
		n = u.rnd.IntN(2 << 20)
	}
	data := make([]byte, n)
	for i := range data {
		data[i] = byte(u.rnd.Uint32())
	}
	return data
}

// some returns a file that is there, or "".
func (u *user) some() string {
	names := slices.Sorted(maps.Keys(u.files))
	if len(names) == 0 {
		return ""
	}
	return names[u.rnd.IntN(len(names))]
}

func (u *user) fresh() string {
	return fmt.Sprintf("%s/d%d/f%d", u.name, u.rnd.IntN(12), u.rnd.IntN(60))
}

func (u *user) step() error {
	name := u.some()
	switch what := u.rnd.IntN(20); {
	case what < 9 || name == "":
		name = u.fresh()
		fallthrough
	case what < 12: // all of a file, new or not
		data := u.content()
		if err := os.MkdirAll(u.path(path.Dir(name)), 0o755); err != nil {
			return err
		}
		sync := u.rnd.IntN(2) == 0
		// First beside it, as programs do that care: so it never has half of a content.
		if err := write(u.path(name+".tmp"), data, sync); err != nil {
			return err
		}
		if err := os.Rename(u.path(name+".tmp"), u.path(name)); err != nil {
			return err
		}
		u.loose[name+".tmp"] = append(u.loose[name+".tmp"], "", hash(data))
		u.change(name, hash(data))
		if sync {
			d, err := os.Open(u.path(path.Dir(name)))
			if err != nil {
				return err
			}
			defer d.Close()
			if err := d.Sync(); err != nil {
				return err
			}
			u.loose[name] = []string{hash(data)}
		}
		return nil
	case what < 14:
		data, err := u.read(name)
		if err == nil && hash(data) != u.files[name] {
			err = fmt.Errorf("%s has another content than was saved", name)
		}
		return err
	case what < 16:
		if err := os.Remove(u.path(name)); err != nil {
			return err
		}
		u.change(name, "")
		return nil
	case what < 18:
		to := u.fresh()
		if to == name {
			return nil
		}
		if err := os.MkdirAll(u.path(path.Dir(to)), 0o755); err != nil {
			return err
		}
		if err := os.Rename(u.path(name), u.path(to)); err != nil {
			return err
		}
		sum := u.files[name]
		u.change(name, "")
		u.change(to, sum)
		return nil
	}
	// Both write here, so nobody knows what must be there, only that it is the same.
	err := write(u.path(fmt.Sprintf("shared/s%d", u.rnd.IntN(8))), u.content(), u.rnd.IntN(2) == 0)
	if errors.Is(err, syscall.ESTALE) { // the other one has replaced it at this moment
		err = nil
	}
	return err
}

// tree has the hash of each file.
func (u *user) tree() map[string]string {
	out := map[string]string{}
	err := filepath.WalkDir(u.mnt, func(p string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			return err
		}
		data, err := os.ReadFile(p)
		out[strings.TrimPrefix(p, u.mnt+"/")] = hash(data)
		return err
	})
	if err != nil {
		out["error"] = err.Error()
	}
	return out
}

func difference(a, b map[string]string) string {
	var out strings.Builder
	n := 0
	names := maps.Clone(a)
	maps.Copy(names, b)
	for _, name := range slices.Sorted(maps.Keys(names)) {
		if a[name] != b[name] {
			if n++; n <= 20 {
				fmt.Fprintf(&out, "  %s: %q and %q\n", name, a[name], b[name])
			}
		}
	}
	return fmt.Sprintf("%s%d differences", out.String(), n)
}

// resources are the memory and the open files of the daemon.
func (u *user) resources() (mb, files int) {
	pid := u.entry().PID
	data, _ := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	for line := range strings.Lines(string(data)) {
		if rest, ok := strings.CutPrefix(line, "VmRSS:"); ok {
			_, _ = fmt.Sscan(rest, &mb)
		}
	}
	fds, _ := os.ReadDir(fmt.Sprintf("/proc/%d/fd", pid))
	return mb / 1024, len(fds)
}
