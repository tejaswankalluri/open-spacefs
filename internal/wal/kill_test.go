package wal

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"
)

// childPayload is derivable from its id, so the parent can check contents.
func childPayload(id int) []byte {
	b := make([]byte, id*7919%6000)
	for i := range b {
		b[i] = byte(id + i*13)
	}
	return b
}

// TestKillChild is the process that TestKillNine kills. It reports every
// acknowledgement on stdout, one write per line.
func TestKillChild(t *testing.T) {
	dir := os.Getenv("WAL_KILL_DIR")
	if dir == "" {
		t.Skip("helper for TestKillNine")
	}
	time.AfterFunc(20*time.Second, func() { os.Exit(3) }) // in case the parent died
	l, err := Open(dir, killOptions)
	if err != nil {
		fmt.Printf("E %v\n", err)
		os.Exit(1)
	}
	var base int
	fmt.Sscan(os.Getenv("WAL_KILL_BASE"), &base)
	say := func(format string, args ...any) { fmt.Fprintf(os.Stdout, format+"\n", args...) }
	die := func(err error) {
		if err != nil {
			say("E %v", err)
			os.Exit(1)
		}
	}
	go func() {
		for {
			_, err := l.Compact(bg, 0.8)
			die(err)
			time.Sleep(time.Millisecond)
		}
	}()
	var wg sync.WaitGroup
	for w := range 6 {
		wg.Go(func() {
			for i := 0; ; i++ {
				id := base + i*6 + w
				loc, err := l.Append(bg, Header{Offset: int64(id)}, childPayload(id))
				die(err)
				say("A %d %d", loc.Seq, id)
				if i%4 == w%4 {
					die(l.Sync(bg))
				}
				if i%8 != 0 {
					say("r %d", loc.Seq)
					die(l.Release(loc.Seq))
					say("R %d", loc.Seq)
				}
			}
		})
	}
	wg.Wait()
}

var killOptions = Options{SegmentSize: 64 << 10, MaxBytes: 256 << 20}

func TestKillNine(t *testing.T) {
	if testing.Short() {
		t.Skip("starts subprocesses")
	}
	dir := t.TempDir()
	const (
		live = iota
		releasing
		released
	)
	state := map[uint64]int{}
	ids := map[uint64]int{}
	total := 0
	for round := range 8 {
		cmd := exec.Command(os.Args[0], "-test.run=^TestKillChild$")
		cmd.Env = append(os.Environ(), "WAL_KILL_DIR="+dir, fmt.Sprintf("WAL_KILL_BASE=%d", round*10_000_000))
		out, err := cmd.StdoutPipe()
		noErr(t, err)
		noErr(t, cmd.Start())
		acks := 0
		r := bufio.NewReader(out)
		for {
			line, err := r.ReadString('\n')
			if err == io.EOF {
				break // everything written before the kill has been read
			}
			noErr(t, err)
			var op string
			var seq uint64
			var id int
			fmt.Sscan(line, &op, &seq, &id)
			switch op {
			case "A":
				ids[seq] = id
				if acks++; acks == 1 {
					time.AfterFunc(time.Duration(40+round*30)*time.Millisecond, func() { cmd.Process.Kill() })
				}
			case "r":
				state[seq] = releasing
			case "R":
				state[seq] = released
			case "E":
				t.Errorf("child: %s", strings.TrimSpace(line))
			}
		}
		_ = cmd.Wait() // killed
		if t.Failed() || acks == 0 {
			t.Fatalf("round %d: child failed, %d appends", round, acks)
		}
		total += acks

		l, err := Open(dir, killOptions)
		noErr(t, err)
		got := map[uint64]bool{}
		noErr(t, l.Replay(func(rec Record, p []byte) error {
			got[rec.Seq] = true
			id := int(rec.Header.Offset)
			if known, ok := ids[rec.Seq]; ok && known != id {
				return fmt.Errorf("record %d has id %d, want %d", rec.Seq, id, known)
			}
			ids[rec.Seq] = id // may have been killed before reporting it
			if !bytes.Equal(p, childPayload(id)) {
				return fmt.Errorf("record %d: wrong contents", rec.Seq)
			}
			return nil
		}))
		for seq := range ids {
			switch {
			case state[seq] == live && !got[seq]:
				t.Errorf("round %d: acknowledged record %d lost", round, seq)
			case state[seq] == released && got[seq]:
				t.Errorf("round %d: released record %d replayed", round, seq)
			case state[seq] == releasing && !got[seq]:
				state[seq] = released
			case state[seq] == releasing:
				state[seq] = live
			}
		}
		noErr(t, l.Close())
	}
	t.Logf("%d appends acknowledged over 8 kills, %d records seen", total, len(ids))
}
