package messages

import (
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tejaswankalluri/open-spacefs/internal/importer"
	"github.com/tejaswankalluri/open-spacefs/internal/metalog"
	"github.com/tejaswankalluri/open-spacefs/internal/store"
	"github.com/tejaswankalluri/open-spacefs/internal/store/s3test"
)

// packages are those whose errors a user can meet. One that does not exist yet
// counts from the day on which it is merged.
var packages = []string{
	"store", "metalog", "nsdb", "checkpoint", "wal", "chunkcache", "readpath", "pack", "importer",
	"ingest", "drive", "collector", "spaces", "localstate", "copyout",
}

// silent are the errors that need no text, and why.
var silent = map[string]string{
	"store.ErrNotFound":            "means something else each time; the callers say what",
	"store.ErrOutOfRange":          "a mistake in the program",
	"store.ErrPreconditionFailed":  "somebody else was faster; the callers look again",
	"store.ErrConditionalConflict": "counts as a failure of the connection, see store.IsTransient",

	"metalog.ErrOutcomeUnknown": "sent again by itself",
	"metalog.ErrNotLoaded":      "loaded by itself",
	"metalog.ErrOutOfOrder":     "sent again by itself",
	"metalog.ErrTxnSettled":     "a mistake in the program",
	"metalog.ErrClosed":         "only at the end",
	"metalog.ErrRootChanged":    "the callers look again",
	"metalog.ErrTooEarly":       "deleted later by itself",

	"nsdb.ErrClosed":   "only at the end",
	"nsdb.ErrNotExist": "an answer for programs that use files",
	"nsdb.ErrNotDir":   "an answer for programs that use files",

	"checkpoint.ErrBehind":      "the drive opens its state again by itself",
	"checkpoint.ErrDeletionOff": "nothing was asked for",
	"checkpoint.ErrNone":        "the log is read from its start",
	"checkpoint.ErrSuperseded":  "another computer has made one",
	"checkpoint.ErrNothingNew":  "nothing to do",

	"wal.ErrClosed":   "only at the end",
	"wal.ErrReleased": "a mistake in the program",

	"chunkcache.ErrNotCached": "loaded from the bucket",
	"chunkcache.ErrClosed":    "only at the end",
	"chunkcache.ErrSize":      "a mistake in the program",

	"readpath.ErrClosed":    "only at the end",
	"readpath.ErrCacheSlow": "read without the cache",

	"pack.ErrInvalid": "a mistake in the program",
	"pack.ErrFull":    "the next pack is begun",
	"pack.ErrSealed":  "a mistake in the program",
	"pack.ErrEmpty":   "a mistake in the program",
}

// exported returns the exported error variables of a package, by its source.
func exported(t *testing.T, pkg string) (names []string) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join("..", pkg, "*.go"))
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			vars, ok := d.(*ast.GenDecl)
			if !ok || vars.Tok != token.VAR {
				continue
			}
			for _, spec := range vars.Specs {
				for _, name := range spec.(*ast.ValueSpec).Names {
					if strings.HasPrefix(name.Name, "Err") {
						names = append(names, pkg+"."+name.Name)
					}
				}
			}
		}
	}
	return names
}

func TestEveryErrorHasText(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), "explain.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	has := map[string]bool{}
	for _, d := range f.Decls {
		if vars, ok := d.(*ast.GenDecl); !ok || vars.Tok != token.VAR {
			continue
		}
		ast.Inspect(d, func(n ast.Node) bool {
			if s, ok := n.(*ast.SelectorExpr); ok {
				if x, ok := s.X.(*ast.Ident); ok {
					has[x.Name+"."+s.Sel.Name] = true
				}
			}
			return true
		})
	}
	known := map[string]bool{}
	for _, pkg := range packages {
		names := exported(t, pkg)
		if _, err := os.Stat(filepath.Join("..", pkg)); err == nil && len(names) == 0 && pkg != "spaces" && pkg != "localstate" {
			t.Errorf("no errors found in %s", pkg)
		}
		for _, name := range names {
			known[name] = true
			switch _, quiet := silent[name]; {
			case !has[name] && !quiet:
				t.Errorf("%s has no text: add it to the table in explain.go, or say in silent why no user can meet it", name)
			case has[name] && quiet:
				t.Errorf("%s has a text and is in silent", name)
			}
		}
	}
	for name := range silent {
		if !known[name] {
			t.Errorf("%s in silent does not exist", name)
		}
	}
}

// mention is where a text tells the user to run something.
var mention = regexp.MustCompile(`[:,] ospacefs |ospacefs (?:move|copy-out|changes) `)

// Every command that a text names. The later ones do not exist yet, see T6-16.
var command = regexp.MustCompile(`^ospacefs (?:(?:mount|unmount|logs|status|forget|rescue|create|sync) photos|copy-out photos FOLDER|spaces list|config verify|changes list photos|` +
	`move (?:check|lock|start|verify|back|guide) photos|move copy-out photos FOLDER)`)

func TestTexts(t *testing.T) {
	for i, e := range table {
		for _, used := range []bool{false, true} {
			if e.used != nil && *e.used != used {
				continue
			}
			for _, pending := range []int{0, 1, 12, -1} {
				err := fmt.Errorf("outer: %w", errors.New("technical"))
				if len(e.errs) > 0 {
					err = fmt.Errorf("outer: %w", e.errs[0])
				}
				one := []entry{e}
				if e.is != nil {
					one[0].is = func(error) bool { return true }
				}
				old := table
				table = one
				m := Explain(err, About{Drive: "photos", Used: used, Pending: pending})
				table = old

				all := m.String()
				if m.Code != e.code || m.Text == "" || m.Next == "" && e.code != "not-locked" || m.Detail != err.Error() {
					t.Errorf("%d: incomplete: %+v", i, m)
				}
				if strings.ContainsAny(all, "{}") {
					t.Errorf("%s: a name in braces is left: %s", e.code, all)
				}
				for _, at := range mention.FindAllStringIndex(all, -1) {
					if rest := all[at[0]+strings.Index(all[at[0]:], "ospacefs "):]; !command.MatchString(rest) {
						t.Errorf("%s: unknown command: %s", e.code, rest)
					}
				}
				for _, word := range []string{"segment", "checkpoint", "ROOT", "manifest", "pack ", "WAL", "fence", "space ", "metadata"} {
					if strings.Contains(all, word) {
						t.Errorf("%s: %q is no word for users: %s", e.code, word, all)
					}
				}
				if want := map[int]string{1: " 1 change is", 12: " 12 changes are", -1: "are kept on this computer"}[pending]; e.pending && !strings.Contains(m.Text, want) {
					t.Errorf("%s: nothing about %d changes: %s", e.code, pending, m.Text)
				}
			}
		}
	}
}

// An error of each kind that can come with a used drive must not lead to the end of
// that drive. Only what itself says that somebody goes back may name that command.
func TestNeverGoBackAfterUse(t *testing.T) {
	allowed := map[string]bool{"going-back": true, "went-back": true, "move-debris": true, "move-mismatch": true}
	for _, e := range table {
		for _, err := range e.errs {
			m := Explain(err, About{Drive: "photos", Used: true})
			if strings.Contains(m.String(), "move back") && !allowed[m.Code] {
				t.Errorf("%v: %s", err, m)
			}
		}
	}
}

func TestExplain(t *testing.T) {
	for _, c := range []struct {
		name string
		err  error
		used bool
		code string
	}{
		{"gap before the first use", fmt.Errorf("%w: %w", importer.ErrStray, metalog.ErrGap), false, "move-broken"},
		{"gap after it", fmt.Errorf("%w: %w", importer.ErrStray, metalog.ErrGap), true, "history-damaged"},
		{"gap in a new drive", metalog.ErrGap, false, "history-damaged"},
		{"refused change", &metalog.RejectError{Op: 2, Err: metalog.ErrNotEmpty}, true, "change-refused"},
		{"disk full", &fs.PathError{Op: "write", Path: "/x", Err: syscall.ENOSPC}, true, "disk-full"},
		{"other error of the disk", &fs.PathError{Op: "open", Path: "/x", Err: syscall.EACCES}, true, "internal"},
		{"timeout", context.DeadlineExceeded, true, "offline"},
		{"connection and damage", errors.Join(metalog.ErrCorrupt, context.DeadlineExceeded), true, "offline"},
		{"stopped", fmt.Errorf("x: %w", context.Canceled), true, "stopped"},
		{"stopped during a write", fmt.Errorf("%w: %w", store.ErrAmbiguousWrite, context.Canceled), true, "stopped"},
		{"unknown", errors.New("x"), true, "internal"},
	} {
		if m := Explain(c.err, About{Drive: "photos", Used: c.used}); m.Code != c.code {
			t.Errorf("%s: %s, want %s", c.name, m.Code, c.code)
		}
	}
	if m := Explain(nil, About{}); m != (Message{}) {
		t.Errorf("no error: %+v", m)
	}
}

// What the real client makes of the answers of a server.
func TestExplainRequests(t *testing.T) {
	answer := func(status int, code string) func(*s3test.Server) {
		return func(s *s3test.Server) {
			s.Before = func(w http.ResponseWriter, _ *http.Request, _ string) bool {
				s3test.Error(w, status, code)
				return true
			}
		}
	}
	for _, c := range []struct {
		name  string
		setup func(*s3test.Server)
		key   string
		code  string
	}{
		{"wrong key", func(*s3test.Server) {}, "other", "access-refused"},
		{"clock", answer(403, "RequestTimeTooSkewed"), "", "clock-wrong"},
		{"no bucket", answer(404, "NoSuchBucket"), "", "no-bucket"},
		{"busy server", answer(503, "SlowDown"), "", "offline"},
		{"down", func(s *s3test.Server) { s.SetDown(true) }, "", "offline"},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := s3test.New(t, "")
			c.setup(s)
			cfg := s.Storage("")
			if c.key != "" {
				cfg.AccessKeyID = c.key
			}
			b, err := store.OpenS3(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			rc, err := b.Get(ctx, "k", 0, 0)
			if err == nil {
				rc.Close()
				t.Fatal("no error")
			}
			if m := Explain(err, About{Drive: "photos", Used: true, Pending: 3}); m.Code != c.code || !strings.Contains(m.Text, "3 changes") {
				t.Errorf("%v: %+v, want %s", err, m, c.code)
			}
		})
	}
}

func TestCommands(t *testing.T) {
	for name, text := range map[string]string{"checklist": importer.Checklist, "advice": importer.NoFenceAdvice, "stray": importer.ErrStray.Error()} {
		got := Commands(text, "photos")
		if got == text || strings.ContainsAny(got, "{}") {
			t.Errorf("%s: names in braces are left", name)
		}
	}
}
