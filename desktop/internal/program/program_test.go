package program

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func script(t *testing.T, name, text string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+text), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
	return path
}

func code(err error) string {
	var m *Message
	if errors.As(err, &m) {
		return m.Code
	}
	return ""
}

func TestFind(t *testing.T) {
	good := script(t, "good", `echo '{"version":"v2","interface":1}'`, 0o755)
	other := script(t, "other", `echo '{"version":"v3","interface":7}'`, 0o755)
	old := script(t, "old", `echo '{"version":"v0.1.0"}'`, 0o755)
	open := script(t, "open", `echo '{"version":"v2","interface":1}'`, 0o757)
	broken := script(t, "broken", `exit 3`, 0o755)
	none := filepath.Join(t.TempDir(), "none")
	for _, c := range []struct {
		places     []string
		path, code string
	}{
		{[]string{none, good, other}, good, ""},
		{[]string{old, other}, other, ""}, // the app is newer than what is beside it
		{[]string{open, good}, good, ""},
		{[]string{none, old, broken}, "", "old-program"},
		{[]string{open}, "", "bad-program"},
		{[]string{broken}, "", "bad-program"},
		{[]string{t.TempDir()}, "", "bad-program"},
		{[]string{none, good + "/x"}, "", "no-program"},
	} {
		p, err := Find(context.Background(), c.places)
		if code(err) != c.code || c.path != "" && (p == nil || p.Path != c.path) {
			t.Errorf("%v: %+v, %v", c.places, p, err)
		}
	}
}

// The PATH can have folders of others.
func TestPlacesWithoutPath(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PATH", dir)
	places := Places()
	for _, p := range places {
		if strings.HasPrefix(p, dir) || !filepath.IsAbs(p) {
			t.Errorf("%s", p)
		}
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(filepath.Dir(self), "ospacefs"); places[0] != want {
		t.Errorf("first %s, want %s", places[0], want)
	}
}

func TestRun(t *testing.T) {
	dir := t.TempDir()
	p := &Program{Path: script(t, "ospacefs", `echo "$#: $*" > `+dir+`/args; pwd > `+dir+`/pwd; cat > `+dir+`/in; echo '{"a": 5}'`, 0o755)}
	var out struct{ A int }
	if err := p.Run(context.Background(), []byte("secret"), &out, "mount", "--", "$(id) ; x"); err != nil || out.A != 5 {
		t.Fatal(out, err)
	}
	for name, want := range map[string]string{"args": "4: --json mount -- $(id) ; x\n", "pwd": "/\n", "in": "secret"} {
		if data, err := os.ReadFile(filepath.Join(dir, name)); string(data) != want {
			t.Errorf("%s: %q, %v", name, data, err)
		}
	}
	for text, want := range map[string]Message{
		`echo '{"error":{"code":"offline","text":"No."}}'; echo x >&2; exit 1`: {Code: "offline", Text: "No."},
		`echo 'ospacefs: it is broken' >&2; exit 2`:                            {Code: "failed", Text: "it is broken"},
		`exit 4`:     {Code: "failed", Text: "ospacefs has failed: exit status 4"},
		`echo hello`: {Code: "bad-answer"},
		`kill -9 $$`: {Code: "failed", Text: "ospacefs has failed: signal: killed"},
	} {
		p := &Program{Path: script(t, "ospacefs", text, 0o755)}
		var m *Message
		if err := p.Run(context.Background(), nil, &out); !errors.As(err, &m) || m.Code != want.Code || want.Text != "" && m.Text != want.Text {
			t.Errorf("%s: %+v", text, m)
		}
	}
}

// A program that hangs is asked to stop, so that it can clean up.
func TestRunStops(t *testing.T) {
	mark := filepath.Join(t.TempDir(), "asked")
	p := &Program{Path: script(t, "ospacefs", `trap 'echo x > `+mark+`; exit 1' TERM; while :; do sleep 0.05; done`, 0o755)}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := p.Run(ctx, nil, new(struct{})); code(err) != "timeout" {
		t.Error(err)
	}
	if _, err := os.Stat(mark); err != nil {
		t.Error("it was not asked")
	}
}

func TestLimited(t *testing.T) {
	l := &limited{max: 5}
	for range 3 {
		if n, err := l.Write([]byte("abc")); n != 3 || err != nil {
			t.Fatal(n, err)
		}
	}
	if l.buf.String() != "abcab" || !l.full {
		t.Errorf("%q", l.buf.String())
	}
}
