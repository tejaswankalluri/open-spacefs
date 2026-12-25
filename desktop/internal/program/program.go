// Package program runs the command ospacefs, which does all the work of the app.
package program

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

// Needed is the oldest interface that has all that the app uses. See ospacefs version --json.
const Needed = 1

// Message is an error for people, as ospacefs writes it.
type Message struct {
	Code string `json:"code"`
	Text string `json:"text"`
	Next string `json:"next,omitempty"`
}

func (m *Message) Error() string { return strings.TrimSpace(m.Text + "\n" + m.Next) }

// Program is an ospacefs that the app can use.
type Program struct {
	Path    string
	Version string
}

// Places returns where an ospacefs may be, the best one first. The PATH is not used: it can
// have a folder that somebody else writes to.
func Places() []string {
	var dirs []string
	if self, err := os.Executable(); err == nil {
		if self, err = filepath.EvalSymlinks(self); err == nil {
			dirs = append(dirs, filepath.Dir(self))
		}
	}
	if home, err := os.UserHomeDir(); err == nil && filepath.IsAbs(home) {
		dirs = append(dirs, filepath.Join(home, ".local/bin"), filepath.Join(home, "go/bin"))
	}
	dirs = append(dirs, "/usr/local/bin", "/usr/bin")
	for i := range dirs {
		dirs[i] = filepath.Join(dirs[i], "ospacefs")
	}
	return dirs
}

// Find returns the first one that can be used. If there is none, the error is about the
// first one that is there.
func Find(ctx context.Context, places []string) (*Program, error) {
	var first error
	for _, path := range places {
		info, err := os.Stat(path)
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
			continue
		}
		var p *Program
		if err == nil {
			p, err = look(ctx, path, info)
		}
		if err == nil {
			return p, nil
		}
		first = cmp.Or(first, err)
	}
	if first != nil {
		return nil, first
	}
	return nil, &Message{
		Code: "no-program", Text: "The program ospacefs is missing. This app needs it for everything.",
		Next: "Install both from the same download: https://github.com/tejaswankalluri/open-spacefs/releases",
	}
}

func look(ctx context.Context, path string, info os.FileInfo) (*Program, error) {
	if m := info.Mode(); !m.IsRegular() || m&0o111 == 0 || m&0o002 != 0 {
		return nil, &Message{Code: "bad-program", Text: path + " is not used: it is no program, or everybody on this computer can change it.", Next: "Install ospacefs again."}
	}
	p := &Program{Path: path}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	var v struct {
		Version   string
		Interface int
	}
	if err := p.Run(ctx, nil, &v, "version"); err != nil {
		return nil, &Message{Code: "bad-program", Text: path + " does not work: " + err.Error(), Next: "Install ospacefs again."}
	}
	if v.Interface < Needed {
		return nil, &Message{Code: "old-program", Text: fmt.Sprintf("%s is too old for this app: it is version %s.", path, v.Version), Next: "Install the newest ospacefs."}
	}
	p.Version = v.Version
	return p, nil
}

// Run runs a command, and reads what it says into out. An error is a *Message.
//
// The arguments never go through a shell. Names must come after "--". Secrets must be in
// stdin, since everybody can read arguments.
//
// When ctx ends, ospacefs is asked to stop, and it stops a mount cleanly.
func (p *Program) Run(ctx context.Context, stdin []byte, out any, args ...string) error {
	cmd := exec.CommandContext(ctx, p.Path, append([]string{"--json"}, args...)...)
	cmd.Dir = "/" // the daemon stays there as long as a space is mounted
	cmd.Stdin = bytes.NewReader(stdin)
	stdout, stderr := &limited{max: 64 << 20}, &limited{max: 64 << 10}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 20 * time.Second
	err := cmd.Run()
	if err == nil {
		if !stdout.full && json.Unmarshal(stdout.buf.Bytes(), out) == nil {
			return nil
		}
		return &Message{Code: "bad-answer", Text: "The app does not understand the answer of ospacefs.", Next: "Install both from the same download."}
	}
	var said struct{ Error *Message }
	if json.Unmarshal(stdout.buf.Bytes(), &said) == nil && said.Error != nil && said.Error.Text != "" {
		return said.Error
	}
	if ctx.Err() != nil {
		return &Message{Code: "timeout", Text: "ospacefs did not answer in time, so it was stopped.", Next: "Check the internet connection. Then try again."}
	}
	text := strings.TrimPrefix(strings.TrimSpace(stderr.buf.String()), "ospacefs: ")
	if text == "" {
		text = fmt.Sprintf("ospacefs has failed: %v", err)
	}
	return &Message{Code: "failed", Text: text}
}

// limited keeps the first max bytes, so that a program that writes without end fills nothing.
type limited struct {
	buf  bytes.Buffer // not embedded: io.Copy would find its ReadFrom
	max  int
	full bool
}

func (l *limited) Write(p []byte) (int, error) {
	if room := l.max - l.buf.Len(); len(p) > room {
		l.full = true
		l.buf.Write(p[:room])
		return len(p), nil
	}
	return l.buf.Write(p)
}
