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
// The bucket is in a folder. Nothing in it is ever freed yet, so a long run writes more of
// what it has written before, see freshBytes. In a run of three hours or more nobody kills or
// unmounts the daemon of the second computer after the first hour: its memory in the last
// hour is compared with that in the second one.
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
	dir, err := os.MkdirTemp("", "t616-bucket-")
	must(t, err)
	cleanLater(t, dir)
	t.Cleanup(func() { os.RemoveAll(dir) })
	b := s3test.New(t, dir) // in memory it would be too large
	users := []*user{newUser(t, b, "one", seed), newUser(t, b, "two", seed+1)}
	for _, u := range users {
		u.share = min(1, freshBytes/float64(limit.Minutes()*bytesPerMinute))
		u.limitCache(256 << 20)
	}
	long := limit >= 3*time.Hour
	var memory []sample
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
		all := megabytes(dir)
		t.Logf("%v round %d: bucket %d MB", time.Since(begin).Round(time.Second), round, all)
		for _, u := range users {
			clear(u.loose) // all of it is uploaded, so nothing can go back any more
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
			mb, files, cached := u.resources()
			disk := megabytes(u.dir)
			all += disk
			t.Logf("%v round %d, %s: %d files, %d steps, %d kills, %d mounts, %d reads without a network, %d MB, %d open files and %d of the cache, disk %d MB", time.Since(begin).Round(time.Second), round, u.name, len(u.files), u.steps, u.kills, u.mounts, u.unread, mb, files, cached, disk)
			if mb > 800 || files > 300 {
				t.Errorf("round %d: %s uses too much", round, u.name)
			}
			if u == users[1] {
				memory = append(memory, sample{time.Since(begin), mb})
			}
		}
		if all > mostDisk {
			t.Fatalf("round %d: %d MB on the disk", round, all)
		}
		users[1].calm = long && time.Since(begin) > time.Hour
	}
	if long {
		second, last, bad := grown(memory)
		t.Logf("memory of %s: %d MB in the second hour, %d MB in the last one", users[1].name, second, last)
		if bad {
			t.Errorf("the memory of a daemon grows")
		}
	}
	t.Logf("requests: %v", b.Counts())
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

const (
	// freshBytes is about how much new content a run writes at most. The log and the
	// checkpoints take about 3.3 MB more a minute, so 12 hours make a bucket of about 4 GB.
	freshBytes = 3 << 29
	mostDisk   = 7000 // MB, for all together
	// bytesPerMinute is what both write if all of it is new.
	bytesPerMinute = 40 << 20
)

type sample struct {
	at time.Duration
	mb int
}

// grown compares the average of the last hour with that of the second one.
func grown(s []sample) (second, last int, bad bool) {
	average := func(from, to time.Duration) int {
		sum, n := 0, 0
		for _, x := range s {
			if x.at > from && x.at <= to {
				sum += x.mb
				n++
			}
		}
		return sum / max(n, 1)
	}
	end := s[len(s)-1].at
	second, last = average(time.Hour, 2*time.Hour), average(end-time.Hour, end)
	return second, last, last > second*3/2+50
}

func TestGrown(t *testing.T) {
	for _, c := range []struct {
		name string
		mb   func(minute int) int
		bad  bool
	}{
		{"even", func(int) int { return 100 }, false},
		{"up and down", func(m int) int { return 60 + m*37%120 }, false},
		{"much in the first hour", func(m int) int { return max(100, 700-10*m) }, false},
		{"one high value at the end", func(m int) int { return 100 + m/719*600 }, false},
		{"20 MB more each hour", func(m int) int { return 100 + m/3 }, true},
	} {
		var s []sample
		for m := range 720 {
			s = append(s, sample{time.Duration(m) * time.Minute, c.mb(m)})
		}
		if second, last, bad := grown(s); bad != c.bad {
			t.Errorf("%s: %d and %d MB: %v", c.name, second, last, bad)
		}
	}
}

// megabytes is what the files in dir take.
func megabytes(dir string) int64 {
	var sum int64
	_ = filepath.WalkDir(dir, func(p string, e fs.DirEntry, err error) error {
		if err != nil {
			return nil // it was deleted this moment
		}
		if e.IsDir() && e.Name() == "mnt" {
			return fs.SkipDir
		}
		var st syscall.Stat_t
		if syscall.Lstat(p, &st) == nil {
			sum += st.Blocks * 512
		}
		return nil
	})
	return sum >> 20
}

// limitCache is for the next mount.
func (u *user) limitCache(bytes int64) {
	path := filepath.Join(u.dir, "config.yaml")
	data, err := os.ReadFile(path)
	must(u.t, err)
	now := strings.Replace(string(data), "cache: {", fmt.Sprintf("cache: {budget_bytes: %d, ", bytes), 1)
	if now == string(data) {
		u.t.Fatalf("no cache in %s", data)
	}
	must(u.t, os.WriteFile(path, []byte(now), 0o600))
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
	unread               int  // reads that failed while the network was away
	calm                 bool // nobody kills or unmounts the daemon
	// share is how much of the content is new. The rest is from earlier contents, of which
	// the seeds are in old.
	share float64
	old   []uint64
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
		if !u.calm && time.Now().After(disturb) {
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
	var seed uint64
	if len(u.old) < 200 || u.rnd.Float64() < u.share {
		seed = u.rnd.Uint64()
		if u.old = append(u.old, seed); len(u.old) > 2000 {
			u.old = slices.Clone(u.old[1000:])
		}
	} else {
		seed = u.old[u.rnd.IntN(len(u.old))]
	}
	rnd := rand.New(rand.NewPCG(seed, 2))
	n := rnd.IntN(16 << 10)
	if rnd.IntN(50) == 0 {
		n = rnd.IntN(2 << 20)
	}
	data := make([]byte, n)
	for i := range data {
		data[i] = byte(rnd.Uint32())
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

// resources are the memory and the open files of the daemon. Those of the cache are counted
// apart: each start leaves a few small ones, and only the budget of the cache ends them (T6-D38).
func (u *user) resources() (mb, files, cached int) {
	pid := u.entry().PID
	data, _ := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	for line := range strings.Lines(string(data)) {
		if rest, ok := strings.CutPrefix(line, "VmRSS:"); ok {
			_, _ = fmt.Sscan(rest, &mb)
		}
	}
	fds, _ := filepath.Glob(fmt.Sprintf("/proc/%d/fd/*", pid))
	for _, fd := range fds {
		if to, _ := os.Readlink(fd); strings.HasPrefix(to, u.dir+"/cache/") {
			cached++
		} else {
			files++
		}
	}
	return mb / 1024, files, cached
}
