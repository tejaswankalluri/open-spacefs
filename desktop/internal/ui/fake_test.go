package ui

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/testenv"
)

// The test program is also a fake ospacefs, if this variable names a folder. There it finds
// what to answer: a file for each command. It notes what it was asked.
const fakeEnv = "DESKTOP_TEST_FAKE"

type reply struct {
	Out  json.RawMessage `json:"out"`
	Err  string          `json:"err,omitempty"`
	Code int             `json:"code,omitempty"`
	Wait time.Duration   `json:"wait,omitempty"`
}

func TestMain(m *testing.M) {
	if dir := os.Getenv(fakeEnv); dir != "" && filepath.Base(os.Args[0]) == "ospacefs" {
		os.Exit(fakeMain(dir))
	}
	os.Exit(testenv.Run(m)) // never the settings, spaces or bucket of whoever runs this
}

func fakeMain(dir string) int {
	in, _ := io.ReadAll(os.Stdin)
	args := os.Args[1:]
	note, _ := json.Marshal(call{args, string(in)})
	f, err := os.OpenFile(filepath.Join(dir, "calls"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		panic(err)
	}
	fmt.Fprintf(f, "%s\n", note)
	f.Close()
	if len(args) == 0 || args[0] != "--json" {
		return 2
	}
	var r reply
	for n := len(args); n > 1; n-- { // the longest name that there is
		name := strings.ReplaceAll(strings.Join(args[1:n], "-"), "/", "_")
		if data, err := os.ReadFile(filepath.Join(dir, name+".json")); err == nil {
			if err := json.Unmarshal(data, &r); err != nil {
				panic(err)
			}
			time.Sleep(r.Wait)
			fmt.Print(string(r.Out))
			fmt.Fprint(os.Stderr, r.Err)
			return r.Code
		}
	}
	fmt.Fprintf(os.Stderr, "ospacefs: no answer for %q\n", args)
	return 1
}

type call struct {
	Args  []string
	Stdin string
}

// fake is the folder of a fake ospacefs.
type fake struct {
	t   testing.TB
	dir string
}

func newFake(t testing.TB) *fake {
	t.Helper()
	f := &fake{t, t.TempDir()}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(self, f.program()); err != nil {
		t.Fatal(err)
	}
	if t, ok := t.(*testing.T); ok {
		t.Setenv(fakeEnv, f.dir)
	}
	f.says("version", `{"version":"v9","interface":1}`)
	f.says("status", `{"mounts":null}`)
	f.says("spaces list", `{"spaces":[],"sizes":{}}`)
	f.says("config get", `{"storage.endpoint":"https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com","storage.region":"auto","storage.bucket":"my-files","storage.access_key_id":"AKID","storage.secret_access_key":"***"}`)
	return f
}

func (f *fake) program() string { return filepath.Join(f.dir, "ospacefs") }

func (f *fake) put(command string, r reply) {
	f.t.Helper()
	data, err := json.Marshal(r)
	if err != nil {
		f.t.Fatal(err)
	}
	name := filepath.Join(f.dir, strings.ReplaceAll(command, " ", "-")+".json")
	if err := os.WriteFile(name+".new", data, 0o600); err != nil {
		f.t.Fatal(err)
	}
	if err := os.Rename(name+".new", name); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fake) says(command, out string) {
	f.t.Helper()
	f.put(command, reply{Out: json.RawMessage(out)})
}

// fails is a command that ends with an error of ospacefs.
func (f *fake) fails(command, code, text, next string) {
	f.t.Helper()
	out, _ := json.Marshal(map[string]any{"error": map[string]string{"code": code, "text": text, "next": next}})
	f.put(command, reply{Out: out, Code: 1, Err: "ospacefs: " + text})
}

// calls returns those that begin with a command.
func (f *fake) calls(command ...string) (out []call) {
	f.t.Helper()
	data, err := os.ReadFile(filepath.Join(f.dir, "calls"))
	if err != nil {
		f.t.Fatal(err)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var c call
		if err := json.Unmarshal([]byte(line), &c); err != nil {
			f.t.Fatal(err)
		}
		if strings.HasPrefix(strings.Join(c.Args, " ")+" ", "--json "+strings.Join(command, " ")+" ") {
			out = append(out, c)
		}
	}
	return out
}
