package cli

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/control"
	"github.com/tejaswankalluri/open-spacefs/internal/daemonctl"
	"github.com/tejaswankalluri/open-spacefs/internal/store/s3test"
	"github.com/tejaswankalluri/open-spacefs/internal/testenv"
)

// scenario is what the fake daemon does. It is this test binary under the name
// ospacefsd, and gets the scenario from its environment.
type scenario struct {
	Old     bool   // answers only on its address
	Status  string // of an old one: the file with the answer. Nothing in it: an error; "end": it ends
	Keeps   string // an old one puts a file there when it is told to end
	Start   []control.StartEvent
	Socket  string
	Log     string // where it notes its arguments and requests
	Replies map[string][]control.Reply
	Dies    string // after the replies to this call
	Ignore  bool   // SIGTERM
	Hangs   bool   // it never gets ready
	Slow    bool   // it takes a while to stop
}

const scenarioEnv = "CLI_TEST_DAEMON"

func TestMain(m *testing.M) {
	text := os.Getenv(scenarioEnv)
	if filepath.Base(os.Args[0]) != daemonctl.DaemonName {
		os.Exit(testenv.Run(m))
	}
	if text == "" {
		os.Exit(5) // a mount in a test without a scenario
	}
	var sc scenario
	if err := json.Unmarshal([]byte(text), &sc); err != nil {
		panic(err)
	}
	sc.run()
}

func (sc *scenario) note(text string) {
	f, err := os.OpenFile(sc.Log, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		panic(err)
	}
	fmt.Fprintln(f, text)
	f.Close()
}

func (sc *scenario) run() {
	time.AfterFunc(time.Minute, func() { os.Exit(9) })
	if sc.Ignore {
		signal.Ignore(syscall.SIGTERM)
	}
	if sc.Slow {
		told := make(chan os.Signal, 1)
		signal.Notify(told, syscall.SIGTERM)
		go func() {
			<-told
			time.Sleep(time.Second)
			os.Exit(0)
		}()
	}
	sc.note("args " + strings.Join(os.Args[1:], " "))
	if sc.Old {
		addr := os.Args[slices.Index(os.Args, "-admin-addr")+1]
		if sc.Keeps != "" {
			told := make(chan os.Signal, 1)
			signal.Notify(told, syscall.SIGTERM, syscall.SIGINT)
			go func() {
				<-told
				_ = os.MkdirAll(filepath.Dir(sc.Keeps), 0o700)
				_ = os.WriteFile(sc.Keeps, []byte("changes"), 0o600)
				os.Exit(0)
			}()
		}
		panic(http.ListenAndServe(addr, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			answer, err := os.ReadFile(sc.Status)
			switch {
			case err != nil:
				answer = []byte("{}")
			case len(answer) == 0:
				w.WriteHeader(http.StatusServiceUnavailable)
			case string(answer) == "end":
				os.Exit(0)
			}
			_, _ = w.Write(answer)
		})))
	}
	l, err := net.Listen("unix", sc.Socket)
	if err != nil {
		panic(err)
	}
	fd, _ := strconv.Atoi(os.Getenv(control.StartFD))
	start := json.NewEncoder(os.NewFile(uintptr(fd), "start"))
	for _, ev := range sc.Start {
		_ = start.Encode(ev)
		if ev.Error != nil {
			os.Exit(1)
		}
	}
	for {
		conn, err := l.Accept()
		if err != nil {
			panic(err)
		}
		req, err := control.ReadRequest(conn)
		if err != nil {
			panic(err)
		}
		sc.note(fmt.Sprint("call ", req.Call, " ", req.Wait))
		out := json.NewEncoder(conn)
		for _, r := range sc.Replies[req.Call] {
			_ = out.Encode(r)
		}
		conn.Close()
		if sc.Dies == req.Call {
			os.Exit(0)
		}
	}
}

// world is a computer with a bucket for one test.
type world struct {
	t      *testing.T
	bucket *s3test.Server
	config string
	state  string
	at     string // is always mounted
	log    string
}

func newWorld(t *testing.T) *world {
	w := &world{t: t, bucket: s3test.New(t, ""), at: filepath.Join(t.TempDir(), "photos")}
	t.Chdir(t.TempDir()) // without .env
	for _, name := range os.Environ() {
		if name, _, _ = strings.Cut(name, "="); strings.HasPrefix(name, "SPACEFS_") || strings.HasPrefix(name, "AWS_") || strings.HasPrefix(name, "R2_") {
			t.Setenv(name, "")
			os.Unsetenv(name)
		}
	}
	xdg := t.TempDir()
	t.Setenv("XDG_STATE_HOME", xdg)
	t.Setenv("HOME", t.TempDir())
	bin := t.TempDir()
	for name, script := range map[string]string{
		"mount": "echo x on " + w.at + " type fuse", "umount": "", "fusermount3": "", "diskutil": "",
		"ospacefsd": "exit 1", // it is never started
	} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+script+"\n"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	var err error
	if w.state, err = daemonctl.StateDir(); err != nil || !strings.HasPrefix(w.state, xdg) {
		t.Fatalf("state in %s, %v", w.state, err)
	}
	w.config = filepath.Join(t.TempDir(), "config.yaml")
	s := w.bucket.Storage("")
	text := fmt.Sprintf("storage: {endpoint: %q, bucket: %s, region: %s, access_key_id: %s, secret_access_key: %s}\n",
		s.Endpoint, s.Bucket, s.Region, s.AccessKeyID, s.SecretAccessKey)
	if err := os.WriteFile(w.config, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	old, device := parts, fuseDevice
	fuseDevice = os.DevNull // nothing is really mounted
	t.Cleanup(func() { parts, fuseDevice = old, device })
	return w
}

// daemon sets what the next daemon does, and ends it with the test.
func (w *world) daemon(sc scenario) {
	w.t.Helper()
	dir, err := os.MkdirTemp("", "x") // the path of a socket must be short
	if err != nil {
		w.t.Fatal(err)
	}
	sc.Socket, sc.Log = filepath.Join(dir, "s"), filepath.Join(dir, "log")
	w.log = sc.Log
	if !sc.Old && len(sc.Start) == 0 {
		sc.Start = []control.StartEvent{{}}
	}
	if n := len(sc.Start); !sc.Hangs && n > 0 && sc.Start[n-1].Error == nil {
		sc.Start = append(sc.Start, control.StartEvent{Ready: &control.Ready{Socket: sc.Socket}})
	}
	text, err := json.Marshal(sc)
	if err != nil {
		w.t.Fatal(err)
	}
	w.t.Setenv(scenarioEnv, string(text))
	w.t.Cleanup(func() {
		if e := w.entry(); e != nil && e.Running() {
			_ = syscall.Kill(e.PID, syscall.SIGKILL)
		}
		os.RemoveAll(dir)
	})
}

func (w *world) entry() *daemonctl.Entry {
	e, err := daemonctl.LoadEntry("photos")
	if err != nil {
		w.t.Error(err)
	}
	return e
}

// noted returns what the daemon has noted.
func (w *world) noted() (lines []string) {
	f, err := os.Open(w.log)
	if err != nil {
		return nil
	}
	defer f.Close()
	for in := bufio.NewScanner(f); in.Scan(); {
		lines = append(lines, in.Text())
	}
	return lines
}

// run runs a command, and checks its exit code and that its output has all of wants.
func (w *world) run(code int, args []string, wants ...string) (stdout string) {
	w.t.Helper()
	var out, errb bytes.Buffer
	got := Run(append([]string{"--config", w.config}, args...), &out, &errb)
	all := out.String() + errb.String()
	if got != code {
		w.t.Errorf("%v: code %d, want %d: %s", args, got, code, all)
	}
	for _, want := range wants {
		if !strings.Contains(all, want) {
			w.t.Errorf("%v: nothing about %q in: %s", args, want, all)
		}
	}
	return out.String()
}

func mustJSON(v any) json.RawMessage {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return data
}
