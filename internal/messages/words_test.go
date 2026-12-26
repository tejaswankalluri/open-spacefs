package messages

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// For users it is a space, not a drive. In the code it stays a drive: a name, the start of
// an error ("drive: ..."), a code ("no-drive"), a file, the head of one, and {drive} are no texts.
var driveWord = regexp.MustCompile(`(?i)(?:^|[^\w{./-])drives?(?:[^\w}:./-]|[.:]\s+\S*|\.?$)`)

func TestNoDrives(t *testing.T) {
	names := regexp.MustCompile("^[\"`](?:drives?: |drives?[\"`]$|[a-z:]*json:|open-spacefs drive state )")
	n := 0
	for _, dir := range []string{"messages", "cli", "daemon", "daemonctl", "daemonmain", "drive", "collector", "localstate"} {
		err := filepath.WalkDir(filepath.Join("..", dir), func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			set := token.NewFileSet()
			f, err := parser.ParseFile(set, path, nil, 0)
			if err != nil {
				return err
			}
			ast.Inspect(f, func(x ast.Node) bool {
				if l, ok := x.(*ast.BasicLit); ok && l.Kind == token.STRING {
					n++
					if !names.MatchString(l.Value) && driveWord.MatchString(l.Value[1:len(l.Value)-1]) {
						t.Errorf("%s: say space, not drive: %s", set.Position(l.Pos()), l.Value)
					}
				}
				return true
			})
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if n < 500 {
		t.Errorf("only %d texts", n)
	}
	files, err := filepath.Glob("../../docs/*.md")
	if err != nil || len(files) < 5 {
		t.Fatal(files, err)
	}
	for _, name := range append(files, "../../README.md", "../../install.sh") {
		b, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		for i, line := range strings.Split(string(b), "\n") {
			if driveWord.MatchString(line) {
				t.Errorf("%s:%d: say space, not drive: %s", name, i+1, line)
			}
		}
	}
}
