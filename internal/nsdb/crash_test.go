package nsdb

import (
	"bufio"
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
)

var kills = flag.Int("kills", size(12, 5), "how often TestKill kills the process")

// saved is a history on disk, with the digest of the state after each segment.
type saved struct {
	logID   metalog.ID
	segs    []*metalog.Segment
	digests [][sha256.Size]byte // [0] is the state after Init
}

func newSaved(t testing.TB, steps int) *saved {
	t.Helper()
	return newSavedOf(t, rand.Uint64(), steps)
}

func newSavedOf(t testing.TB, seed uint64, steps int) *saved {
	t.Helper()
	w := newWorld(t, seed, metalog.NewMemState(), metalog.NewMemState())
	w.run(steps)
	h := &saved{}
	h.logID, h.segs = w.history()
	mem := metalog.NewMemState()
	check(t, mem.Init(ctx, h.logID))
	h.digests = append(h.digests, mem.Digest())
	for _, s := range h.segs {
		check(t, mem.Apply(ctx, s))
		h.digests = append(h.digests, mem.Digest())
	}
	return h
}

func segFile(dir string, i int) string { return filepath.Join(dir, fmt.Sprintf("%06d", i)) }

// at checks that d holds exactly the state after some segment, and returns its
// number, or -1 for a state that was never initialised.
func (h *saved) at(t testing.TB, d *DB) int {
	t.Helper()
	pos := must[metalog.Position](t)(d.Position(ctx))
	if pos == (metalog.Position{}) {
		return -1
	}
	if digest(t, d) != h.digests[pos.Seq] {
		t.Fatalf("the state at segment %d is not the state after segment %d", pos.Seq, pos.Seq)
	}
	return int(pos.Seq)
}

func (h *saved) finish(t testing.TB, d *DB) {
	t.Helper()
	if h.at(t, d) < 0 {
		check(t, d.Init(ctx, h.logID))
	}
	for _, s := range h.segs {
		check(t, d.Apply(ctx, s)) // those it has are no-ops
	}
	if got := h.at(t, d); got != len(h.segs) {
		t.Fatalf("ended at segment %d of %d", got, len(h.segs))
	}
	check(t, d.Check(ctx))
}

// TestApplyProcess is not a test but the process that TestKill kills.
func TestApplyProcess(t *testing.T) {
	dir := os.Getenv("NSDB_APPLY_DIR")
	if dir == "" {
		t.Skip("started by TestKill")
	}
	fmt.Println("ready")
	d := must[*DB](t)(Open(dir))
	if d.MovedAside() != nil {
		t.Fatal(d.MovedAside().Reason)
	}
	setWAL(d, 30, 200) // so that kills hit checkpoints, too
	segs := os.Getenv("NSDB_APPLY_SEGS")
	if must[metalog.Position](t)(d.Position(ctx)) == (metalog.Position{}) {
		var id metalog.ID
		check(t, id.UnmarshalText(must[[]byte](t)(os.ReadFile(filepath.Join(segs, "id")))))
		check(t, d.Init(ctx, id))
	}
	for i := int(must[metalog.Position](t)(d.Position(ctx)).Seq) + 1; ; i++ {
		b, err := os.ReadFile(segFile(segs, i))
		if err != nil {
			break
		}
		check(t, d.Apply(ctx, must[*metalog.Segment](t)(metalog.DecodeSegment(b, uint64(i)))))
		fmt.Println(i)
	}
	fmt.Println("done")
	time.Sleep(time.Minute) // to be killed with everything still in the WAL
}

func TestKill(t *testing.T) {
	h := newSaved(t, size(150, 40))
	segs, dir := t.TempDir(), t.TempDir()
	check(t, os.WriteFile(filepath.Join(segs, "id"), []byte(h.logID.String()), 0o600))
	for i, s := range h.segs {
		check(t, os.WriteFile(segFile(segs, i+1), must[[]byte](t)(s.Encode()), 0o600))
	}
	partly, last := 0, -1
	for round := range *kills {
		cmd := exec.Command(os.Args[0], "-test.run=^TestApplyProcess$")
		cmd.Env = append(os.Environ(), "NSDB_APPLY_DIR="+dir, "NSDB_APPLY_SEGS="+segs)
		cmd.Stderr = os.Stderr
		out := bufio.NewReader(must[io.ReadCloser](t)(cmd.StdoutPipe()))
		check(t, cmd.Start())
		if line, err := out.ReadString('\n'); err != nil || line != "ready\n" {
			t.Fatalf("the process said %q, %v", line, err)
		}
		// Wait for some segments, and then for a part of the next one.
		for range rand.IntN(len(h.segs) / 4) {
			if line, err := out.ReadString('\n'); err != nil || line == "done\n" {
				break
			}
		}
		time.Sleep(time.Duration(rand.IntN(1500)) * time.Microsecond)
		check(t, cmd.Process.Kill())
		_ = cmd.Wait()

		d := must[*DB](t)(Open(dir))
		if a := d.MovedAside(); a != nil {
			t.Fatalf("round %d: damaged by a kill: %v", round, a.Reason)
		}
		at := h.at(t, d)
		if at < last {
			t.Errorf("round %d: went back from segment %d to %d without a power loss", round, last, at)
		}
		if last = at; at > 0 && at < len(h.segs) {
			partly++
		}
		check(t, d.Close())
		if at == len(h.segs) { // start over
			last = -1
			check(t, os.RemoveAll(filepath.Join(dir, "live")))
		}
	}
	h.finish(t, openDB(t, dir))
	if partly == 0 {
		t.Error("no kill came before the end")
	}
	t.Logf("%d of %d kills hit the middle of %d segments", partly, *kills, len(h.segs))
}

// TestPowerLoss cuts the WAL off anywhere, as happens to what was not synced.
func TestPowerLoss(t *testing.T) {
	t.Parallel()
	h := newSaved(t, size(60, 30))
	dir := t.TempDir()
	d := openDB(t, dir)
	h.finish(t, d)
	main := must[[]byte](t)(os.ReadFile(d.path()))
	mark := must[[]byte](t)(os.ReadFile(filepath.Join(d.live(), markFile)))
	wal := must[[]byte](t)(os.ReadFile(d.path() + "-wal"))
	seen := map[int]bool{}
	for range size(25, 10) {
		cut := t.TempDir()
		check(t, os.Mkdir(filepath.Join(cut, "live"), 0o700))
		check(t, os.WriteFile(filepath.Join(cut, "live", dbFile), main, 0o600))
		check(t, os.WriteFile(filepath.Join(cut, "live", markFile), mark, 0o600))
		part := append([]byte(nil), wal[:rand.IntN(len(wal)+1)]...)
		if len(part) > 100_000 && rand.IntN(2) == 0 { // blocks can also arrive in any order
			at := rand.IntN(len(part)/4096) * 4096
			clear(part[at:min(at+4096, len(part))])
		}
		check(t, os.WriteFile(filepath.Join(cut, "live", dbFile+"-wal"), part, 0o600))
		c := openDB(t, cut)
		if a := c.MovedAside(); a != nil {
			t.Fatal(a.Reason)
		}
		seen[h.at(t, c)] = true
		h.finish(t, c)
		check(t, c.Close())
	}
	if len(seen) < 5 {
		t.Errorf("only came back at %v", seen)
	}
}

func TestSettings(t *testing.T) {
	d := openDB(t, t.TempDir())
	check(t, d.update(ctx, func(x *tx) error {
		for pragma, want := range map[string]int64{"synchronous": 1, "checkpoint_fullfsync": 1, "cell_size_check": 1, "wal_autocheckpoint": 0, "application_id": applicationID, "user_version": schemaVersion} {
			if got := query(t, x.conn, "PRAGMA "+pragma)[0][0]; got != want {
				t.Errorf("%s is %v", pragma, got)
			}
		}
		if got := query(t, x.conn, "PRAGMA journal_mode")[0][0]; got != "wal" {
			t.Errorf("journal mode %v", got)
		}
		return nil
	}))
	check(t, d.read(ctx, func(v *view) error {
		for pragma, want := range map[string]int64{"query_only": 1, "cell_size_check": 1, "trusted_schema": 0} {
			if got := query(t, v.conn, "PRAGMA "+pragma)[0][0]; got != want {
				t.Errorf("%s of a reader is %v", pragma, got)
			}
		}
		return nil
	}))
}

// TestFullDisk checks that a segment that does not fit leaves nothing behind.
func TestFullDisk(t *testing.T) {
	failed := 0
	for i := 0; i < 5 && failed == 0; i++ { // a short history may need no new pages
		failed = fillDisk(t, newSaved(t, size(60, 30)))
	}
	if failed == 0 {
		t.Error("the limit had no effect")
	}
}

func fillDisk(t *testing.T, h *saved) (failed int) {
	d := openDB(t, t.TempDir())
	check(t, d.Init(ctx, h.logID))
	for i, s := range h.segs {
		// 1 means the present size. It goes with the connection, which is not
		// used again after SQLite ended its transaction.
		c := <-d.writer
		if c != nil {
			check(t, c.run("PRAGMA max_page_count = 1"))
		}
		d.writer <- c
		if err := d.Apply(ctx, s); err != nil {
			if errors.Is(err, ErrDamaged) {
				t.Fatal(err)
			}
			failed++
			if got := h.at(t, d); got != i {
				t.Fatalf("at segment %d after segment %d failed", got, i+1)
			}
			check(t, d.Apply(ctx, s))
		}
	}
	h.finish(t, d)
	return failed
}

// TestCancelAnywhere cancels at every point of Apply. Whatever it returns,
// Position must say what is stored.
func TestCancelAnywhere(t *testing.T) {
	t.Parallel()
	h := newSaved(t, size(40, 15))
	d := openDB(t, t.TempDir())
	check(t, d.Init(ctx, h.logID))
	refused := 0
	for i, s := range h.segs {
		for limit := int64(0); ; limit += 1 + limit/4 {
			c, cancel := context.WithCancel(ctx)
			var n atomic.Int64
			err := d.Apply(countdown{c, cancel, &n, limit}, s)
			cancel()
			pos := must[metalog.Position](t)(d.Position(ctx))
			if err == nil {
				if pos.Seq != s.Seq {
					t.Fatalf("at %d after segment %d", pos.Seq, s.Seq)
				}
				break
			}
			wantErr(t, err, context.Canceled)
			refused++
			if pos.Seq != uint64(i) {
				t.Fatalf("at %d after segment %d was cancelled", pos.Seq, s.Seq)
			}
		}
		if h.at(t, d) != i+1 {
			t.Fatal("wrong state")
		}
	}
	t.Logf("cancelled %d times in %d segments", refused, len(h.segs))
}
