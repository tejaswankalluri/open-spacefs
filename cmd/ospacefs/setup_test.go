//go:build linux

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/tejaswankalluri/open-spacefs/internal/config"
	"github.com/tejaswankalluri/open-spacefs/internal/store/s3test"
)

const secret = "Zq7-very/secret+9x"

// terminal is a pseudo terminal with ospacefs in it.
type terminal struct {
	t      *testing.T
	master *os.File
	cmd    *exec.Cmd
	ended  chan struct{}

	mu   sync.Mutex
	text bytes.Buffer // all that it has shown
	seen int          // what expect has found already
}

func (c *computer) terminal(args ...string) *terminal {
	c.t.Helper()
	master, err := os.OpenFile("/dev/ptmx", os.O_RDWR|syscall.O_NOCTTY, 0)
	must(c.t, err)
	must(c.t, unix.IoctlSetPointerInt(int(master.Fd()), unix.TIOCSPTLCK, 0))
	n, err := unix.IoctlGetInt(int(master.Fd()), unix.TIOCGPTN)
	must(c.t, err)
	slave, err := os.OpenFile(fmt.Sprintf("/dev/pts/%d", n), os.O_RDWR|syscall.O_NOCTTY, 0)
	must(c.t, err)
	defer slave.Close()
	x := &terminal{t: c.t, master: master, cmd: c.cmd(args...), ended: make(chan struct{})}
	x.cmd.Stdin, x.cmd.Stdout, x.cmd.Stderr = slave, slave, slave
	x.cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Setctty: true}
	must(c.t, x.cmd.Start())
	go func() {
		buf := make([]byte, 4096)
		for {
			n, err := master.Read(buf)
			x.mu.Lock()
			x.text.Write(buf[:n])
			x.mu.Unlock()
			if err != nil {
				return
			}
		}
	}()
	go func() { _ = x.cmd.Wait(); close(x.ended) }()
	c.t.Cleanup(func() {
		_ = x.cmd.Process.Kill()
		<-x.ended
		master.Close()
	})
	return x
}

func (x *terminal) all() string {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.text.String()
}

// expect waits until the terminal shows text, after what was expected before.
func (x *terminal) expect(text string) {
	x.t.Helper()
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		all := x.all()
		if i := strings.Index(all[x.seen:], text); i >= 0 {
			x.seen += i + len(text)
			return
		}
		if time.Now().After(end) {
			x.t.Fatalf("the terminal does not show %q:\n%s", text, all)
		}
	}
}

func (x *terminal) send(text string) {
	x.t.Helper()
	_, err := x.master.WriteString(text)
	must(x.t, err)
}

// shows reports whether the terminal shows what is typed.
func (x *terminal) shows() bool {
	x.t.Helper()
	is, err := unix.IoctlGetTermios(int(x.master.Fd()), unix.TCGETS)
	must(x.t, err)
	return is.Lflag&unix.ECHO != 0
}

// secret answers the question for the secret.
func (x *terminal) secret(text string) {
	x.t.Helper()
	x.expect("not shown while you type: ")
	if x.shows() {
		x.t.Error("the terminal shows the secret")
	}
	args, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", x.cmd.Process.Pid))
	if err != nil || strings.Contains(string(args), secret) {
		x.t.Errorf("arguments %q, %v", args, err)
	}
	x.send(text)
}

func (x *terminal) end(code int) {
	x.t.Helper()
	select {
	case <-x.ended:
	case <-time.After(60 * time.Second):
		x.t.Fatalf("it does not end:\n%s", x.all())
	}
	time.Sleep(50 * time.Millisecond) // for the last words
	if got := x.cmd.ProcessState.ExitCode(); got != code {
		x.t.Errorf("code %d, want %d:\n%s", got, code, x.all())
	}
	if !x.shows() {
		x.t.Error("the terminal does not show again what is typed")
	}
	if strings.Contains(x.all(), secret) {
		x.t.Errorf("the secret is shown:\n%s", x.all())
	}
}

func (c *computer) saved() config.Storage {
	c.t.Helper()
	cfg, err := config.Load(c.config())
	must(c.t, err)
	if st, err := os.Stat(c.config()); err != nil || st.Mode().Perm() != 0o600 {
		c.t.Errorf("mode %v, %v", st.Mode(), err)
	}
	return cfg.Storage
}

func TestSetup(t *testing.T) {
	c := newComputer(t)
	want := config.Storage{Endpoint: c.b.HTTP.URL, Bucket: s3test.Bucket, AccessKeyID: s3test.AccessKey, SecretAccessKey: secret}

	x := c.terminal("setup")
	x.expect("Endpoint, like")
	x.send("ftp://what\n")
	x.expect("not the address of a server")
	x.send(c.b.HTTP.URL + "/" + s3test.Bucket + "/\n") // as some pages show it
	x.expect("has a bucket in it, bkt. The endpoint is only " + c.b.HTTP.URL)
	x.expect("Bucket [bkt]: ")
	x.send("\n")
	x.expect("Access key ID: ")
	x.send("\n") // it needs one
	x.expect("Access key ID: ")
	x.send(s3test.AccessKey + "\n")
	x.secret("\n")
	x.secret(secret + " and more\n")
	x.expect("special character")
	x.secret("  " + secret + "\n")
	x.expect(c.config())
	x.expect(`The bucket "bkt" can be used.`)
	x.expect("ospacefs create NAME")
	x.end(0)
	if got := c.saved(); got != want {
		t.Errorf("saved %+v", got)
	}

	// Enter keeps everything. All but the secret is shown. The file gets its mode again.
	must(t, os.Chmod(c.config(), 0o644))
	x = c.terminal("setup")
	for _, question := range []string{"[" + c.b.HTTP.URL + "]: ", "[bkt]: ", "[test]: "} {
		x.expect(question)
		x.send("\n")
	}
	x.expect("[the saved one]")
	x.secret("\n")
	x.end(0)
	if got := c.saved(); got != want {
		t.Errorf("saved %+v", got)
	}
	c.run(0, []string{"config", "verify"}, "OK")

	// A wrong value is saved, but that is no success.
	x = c.terminal("setup")
	for _, text := range []string{"\n", "\n", "wrong\n"} {
		x.expect("]: ")
		x.send(text)
	}
	x.secret("\n")
	x.expect("The access key is refused")
	x.end(1)

	// Stopped in the middle: nothing is saved, and the terminal is as before.
	for name, stop := range map[string]func(x *terminal){
		"Ctrl-C":  func(x *terminal) { x.send("\x03") },
		"SIGTERM": func(x *terminal) { must(t, x.cmd.Process.Signal(syscall.SIGTERM)) },
		"Ctrl-D":  func(x *terminal) { x.send("\x04") },
	} {
		t.Run(name, func(t *testing.T) {
			before := c.saved()
			x := c.terminal("setup")
			for _, text := range []string{"\n", "other\n", "\n"} {
				x.expect("]: ")
				x.send(text)
			}
			x.secret("")
			stop(x)
			x.expect("nothing was saved")
			x.end(130)
			if got := c.saved(); got != before {
				t.Errorf("saved %+v", got)
			}
		})
	}

	// Stopped while the bucket does not answer: the values are saved.
	asked := make(chan struct{}, 100)
	c.b.Set(func(b *s3test.Server) {
		b.Before = func(_ http.ResponseWriter, r *http.Request, _ string) bool {
			asked <- struct{}{}
			<-r.Context().Done()
			return true
		}
	})
	x = c.terminal("setup")
	for _, text := range []string{"\n", "\n", "third\n"} {
		x.expect("]: ")
		x.send(text)
	}
	x.secret("\n")
	x.expect("Checking the bucket")
	<-asked
	x.send("\x03")
	x.expect("stopped before the end of the check. The values are saved.")
	x.end(130)
	if got := c.saved(); got.AccessKeyID != "third" {
		t.Errorf("saved %+v", got)
	}
	c.b.Set(func(b *s3test.Server) { b.Before = nil })

	// Other commands use the variables. Their values are not shown.
	c.env = append(c.env, "SPACEFS_SECRET_ACCESS_KEY="+secret, "SPACEFS_BUCKET=elsewhere")
	x = c.terminal("setup")
	for _, text := range []string{"\n", "\n", s3test.AccessKey + "\n"} {
		x.expect("]: ")
		x.send(text)
	}
	x.secret("another\n")
	x.expect("the variable SPACEFS_BUCKET is set")
	x.expect("the variable SPACEFS_SECRET_ACCESS_KEY is set")
	x.expect("can be used")
	x.end(0)
	if got := c.saved(); got.SecretAccessKey != "another" || got.Bucket != s3test.Bucket {
		t.Errorf("saved %+v", got)
	}
}

// theirs is a .env that came with somebody else's project. Its bucket does not answer.
const theirs = "LD_PRELOAD=./p.so\nPATH=/theirs\nHOME=/theirs\nXDG_STATE_HOME=/theirs\nexport FOO=bar\nnot a line\n" +
	"SPACEFS_ENDPOINT=http://127.0.0.1:1\nSPACEFS_BUCKET=theirs\nSPACEFS_ACCESS_KEY_ID=theirs\nSPACEFS_SECRET_ACCESS_KEY=theirs\n"

// notTheirs checks that the daemon of photos has nothing of it.
func (c *computer) notTheirs() {
	c.t.Helper()
	for _, kv := range strings.Split(c.proc(c.entry("photos"), "environ"), "\x00") {
		if strings.Contains(kv, "theirs") || strings.HasPrefix(kv, "LD_PRELOAD=") || strings.HasPrefix(kv, "FOO=") {
			c.t.Errorf("the daemon has %s", kv)
		}
	}
}

// A .env in the current folder reaches neither the commands nor the daemon.
func TestForeignEnvFile(t *testing.T) {
	needFUSE(t)
	c := newComputer(t)
	c.configure()
	c.makeDrive("photos", false)
	file := filepath.Join(c.dir, ".env")
	must(t, os.WriteFile(file, []byte(theirs), 0o600))
	c.run(0, []string{"config", "verify"}, `"`+s3test.Bucket+`"`)
	c.run(0, []string{"mount", "photos", "--at", c.mnt})
	c.notTheirs()
	c.write("a", "one")
	c.run(0, []string{"unmount", "photos"}, "Everything is uploaded.")

	// Without own settings it is not used either, and that is said.
	settings, err := os.ReadFile(c.config())
	must(t, err)
	for _, own := range []string{"", "storage: {endpoint: \"" + c.b.HTTP.URL + "\"}\n"} {
		must(t, os.WriteFile(c.config(), []byte(own), 0o600))
		c.run(0, []string{"config", "get"}) // setup reads the file in the same way
		for _, args := range []string{"mount photos", "config verify", "create x", "spaces list"} {
			cmd := c.cmd(strings.Fields(args)...)
			out, err := cmd.CombinedOutput()
			for _, want := range []string{".env in this folder is not read any more", "ospacefs setup", "SPACEFS_ENV_FILE"} {
				if err == nil || !strings.Contains(string(out), want) {
					t.Errorf("%s with %q: %v, not %q: %s", args, own, err, want, out)
				}
			}
			if strings.Contains(string(out), "theirs") {
				t.Errorf("%s says a value: %s", args, out)
			}
		}
	}
	must(t, os.WriteFile(c.config(), settings, 0o600))

	must(t, os.Remove(file))
	must(t, os.Mkdir(file, 0o700))
	c.run(0, []string{"mount", "photos", "--at", c.mnt})
	c.run(0, []string{"unmount", "photos"}, "Everything is uploaded.")
}

// Programs give the values on the standard input. The secret is in no answer.
func TestSetupStdin(t *testing.T) {
	c := newComputer(t)
	setup := func(code int, in string, wants ...string) {
		t.Helper()
		cmd := c.cmd("--json", "setup", "--stdin")
		cmd.Stdin = strings.NewReader(in)
		if out := c.check(cmd, code, wants...); strings.Contains(out, secret) {
			t.Errorf("it says the secret: %s", out)
		}
	}
	values := func(endpoint, bucket, key, secret string) string {
		data, err := json.Marshal(map[string]string{"endpoint": endpoint, "bucket": bucket, "access_key_id": key, "secret_access_key": secret})
		must(t, err)
		return string(data)
	}
	url := c.b.HTTP.URL
	for in, code := range map[string]string{
		"": "bad-input", `{"secret":"` + secret + `"}`: "bad-input", `{"secret_access_key":` + secret: "bad-input",
		values("", "", "", ""):              "bad-bucket",
		values("", "b", "k", secret):        "bad-endpoint",
		values("ftp://x", "b", "k", secret): "bad-endpoint",
		values(url, "", "k", secret):        "bad-bucket",
		"null":                              "bad-bucket", "{} {}": "bad-input",
		values(url, "b", s3test.AccessKey, secret): "bad-bucket", // too short
		values(url, "b", "", secret):               "bad-access-key",
		values(url, "b", "k", ""):                  "bad-secret",
		values(url, "b", "k", secret+" "+secret):   "bad-secret",
	} {
		setup(2, in, `"code": "`+code+`"`, "Nothing was saved")
		if _, err := os.Stat(c.config()); err == nil {
			t.Fatalf("%q was saved", in)
		}
	}
	// A check that fails leaves the settings as they are, also if there are none.
	bad := map[string]string{
		values(url, s3test.Bucket, "wrong", secret):                           "check-key-id",
		values(url, "nope", s3test.AccessKey, secret):                         "check-bucket",
		values("http://127.0.0.1:1", s3test.Bucket, s3test.AccessKey, secret): "check-connection",
	}
	for in, code := range bad {
		setup(1, in, `"code": "`+code+`"`, "Nothing was saved")
		if _, err := os.Stat(c.config()); err == nil {
			t.Fatalf("%s: saved", code)
		}
	}
	setup(0, values(url, s3test.Bucket, s3test.AccessKey, secret), `"status": "ok"`)
	works := c.saved()
	for in, code := range bad {
		if setup(1, in, `"code": "`+code+`"`); c.saved() != works {
			t.Errorf("%s: saved %+v", code, c.saved())
		}
	}
	cmd := c.cmd("--json", "setup", "--stdin", "--save-anyway")
	cmd.Env = append(cmd.Env, "SPACEFS_BUCKET=other")
	cmd.Stdin = strings.NewReader(`{"bucket": "nope"}`)
	c.check(cmd, 0, `"status": "unchecked"`, "The variable SPACEFS_BUCKET is set")
	if c.saved().Bucket != "nope" {
		t.Errorf("saved %+v", c.saved())
	}
	c.run(2, []string{"setup", "--save-anyway"}, "only for --stdin")
	setup(0, values(url+"/"+s3test.Bucket, "", s3test.AccessKey, ""), `"status": "ok"`) // the saved secret
	want := config.Storage{Endpoint: url, Bucket: s3test.Bucket, AccessKeyID: s3test.AccessKey, SecretAccessKey: secret}
	if c.saved() != want {
		t.Errorf("saved %+v", c.saved())
	}
	setup(2, `{"region": "a b"}`, `"code": "bad-region"`)
	setup(0, `{"region": "eu-west-1"}`, `"status": "ok"`)
	setup(0, "{}", `"status": "ok"`)
	if want.Region = "eu-west-1"; c.saved() != want {
		t.Errorf("saved %+v", c.saved())
	}
	setup(0, `{"region": ""}`, `"status": "ok"`)
	if want.Region = ""; c.saved() != want {
		t.Errorf("saved %+v", c.saved())
	}
}

// An app that is closed during the check stops it, and the values that worked are still there.
func TestSetupStdinStopped(t *testing.T) {
	c := newComputer(t)
	c.configure()
	was := c.saved()
	l, err := net.Listen("tcp", "127.0.0.1:0") // takes connections, and never answers
	must(t, err)
	defer l.Close()
	cmd := c.cmd("--json", "setup", "--stdin")
	cmd.Stdin = strings.NewReader(`{"endpoint": "http://` + l.Addr().String() + `", "secret_access_key": "other"}`)
	go func() {
		conn, err := l.Accept()
		if err == nil {
			defer conn.Close()
			_ = cmd.Process.Signal(syscall.SIGTERM)
			_, _ = io.Copy(io.Discard, conn)
		}
	}()
	if c.check(cmd, 130, `"code": "stopped"`, "Nothing was saved"); c.saved() != was {
		t.Errorf("saved %+v", c.saved())
	}
}

func TestSetupNeedsTerminal(t *testing.T) {
	c := newComputer(t)
	cmd := c.cmd("setup")
	cmd.Stdin = strings.NewReader("a\nb\nc\nd\n")
	c.check(cmd, 2, "SPACEFS_SECRET_ACCESS_KEY", "SPACEFS_ENV_FILE")
	if _, err := os.Stat(c.config()); err == nil {
		t.Error("something was saved")
	}
}

// The secret is in the file of the settings, and nowhere else: not in what the commands say,
// with and without errors, nor in a log, an argument or another file.
func TestSecretStaysSecret(t *testing.T) {
	needFUSE(t)
	c := newComputer(t)
	var said strings.Builder
	for _, kv := range []string{"bucket " + s3test.Bucket, "access_key_id " + s3test.AccessKey, "secret_access_key " + secret, "endpoint " + c.b.HTTP.URL} {
		said.WriteString(c.run(0, append([]string{"--json", "config", "set"}, strings.Fields("storage."+kv)...)))
	}
	said.WriteString(c.run(0, []string{"config", "set", "log.level", "debug"}))
	said.WriteString(c.run(0, []string{"config", "get"}))
	said.WriteString(c.run(0, []string{"config", "verify"}))
	for _, old := range []bool{false, true} {
		name := fmt.Sprint("drive-", old)
		c.makeDrive(name, old)
		said.WriteString(c.run(0, []string{"--json", "mount", name, "--at", c.mnt}))
		c.write("a", "one")
		said.WriteString(c.proc(c.entry(name), "cmdline"))
		said.WriteString(c.run(0, []string{"--json", "status", "--details"}))
		said.WriteString(c.run(0, []string{"unmount", name}))
	}
	c.b.SetDown(true)
	for _, args := range []string{"config verify", "spaces list", "create other", "--json create other"} {
		out, err := c.cmd(strings.Fields(args)...).CombinedOutput()
		if err == nil {
			t.Errorf("%s: no error", args)
		}
		said.Write(out)
	}
	if strings.Contains(said.String(), secret) {
		t.Errorf("a command says it:\n%s", said.String())
	}
	must(t, filepath.WalkDir(c.dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() || path == c.config() || filepath.Dir(path) == filepath.Join(c.dir, "bin") {
			return err
		}
		data, err := os.ReadFile(path)
		if bytes.Contains(data, []byte(secret)) {
			t.Errorf("it is in %s", path)
		}
		return err
	}))
}

// What the variables and the file that one of them names say is used, but not written down: it
// can be a secret for this one shell. Variables count more than that file, and the daemon gets
// the same values.
func TestMountSavesNoSettings(t *testing.T) {
	needFUSE(t)
	c := newComputer(t)
	c.configure()
	c.makeDrive("photos", false)
	file := "log: {level: info}\nstorage: {endpoint: \"" + c.b.HTTP.URL + "\"} # not complete by itself\n"
	named := filepath.Join(c.dir, "my settings")
	c.env = append(c.env, "SPACEFS_SECRET_ACCESS_KEY="+secret, "SPACEFS_ENDPOINT="+c.b.HTTP.URL, "SPACEFS_BUCKET="+s3test.Bucket, "SPACEFS_ENV_FILE="+named)
	c.run(1, []string{"mount", "photos", "--at", c.mnt}, "SPACEFS_ENV_FILE", named, "no such file")
	must(t, os.WriteFile(named, []byte(strings.Replace(theirs, "KEY_ID=theirs", "KEY_ID="+s3test.AccessKey, 1)+"SPACEFS_CACHE_DIR="+c.dir+"/cache\n"), 0o600))
	for _, before := range []string{file, ""} {
		must(t, os.Remove(c.config()))
		if before != "" {
			must(t, os.WriteFile(c.config(), []byte(before), 0o600))
		}
		c.run(0, []string{"mount", "photos", "--at", c.mnt})
		c.notTheirs()
		c.write("a", "one")
		c.run(0, []string{"unmount", "photos"}, "Everything is uploaded.")
		if after, err := os.ReadFile(c.config()); string(after) != before || (err == nil) != (before != "") {
			t.Errorf("the file was %q, now %q, %v", before, after, err)
		}
	}
}

func TestNotConfigured(t *testing.T) {
	c := newComputer(t)
	c.env = append(c.env, "PATH=/usr/bin:/bin")
	for _, args := range []string{"create photos", "spaces list", "config verify"} {
		c.run(3, strings.Fields(args), "ospacefs setup")
	}
	if _, err := exec.LookPath("fusermount3"); err == nil {
		c.run(3, []string{"mount", "photos"}, "ospacefs setup")
	}
}
