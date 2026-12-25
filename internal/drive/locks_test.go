package drive

import (
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// underLock are the calls that are allowed while Drive.mu is held: none waits for
// anything, or takes another lock. ingest calls onLanded with a lock of its own held, so
// a call into ingest from here, however small, would hang now and then. Functions of this
// package that are in the list are looked through themselves.
var underLock = strings.Fields(`
	len cap append delete min max make clear close uint64 int64 any
	slices.Clone slices.Contains slices.Delete slices.DeleteFunc
	time.Now time.Since time.Now().Add time.Now().Before
	errors.Is errors.As errors.Join fmt.Errorf
	metalog.NewIno d.wg.Go d.version.Add d.moves.Add d.moves.Load ctx.Value ctx.Value(movesKey{}).
	n.file.stale.Store o.file.stale.Store f.own.Load o.own.Load o.seen.Load f.own.Store f.news.Add
	held Classify isNewer notOurs kick
	d.now d.still d.each d.unlink d.know d.drop d.move d.attr d.giveLocked d.holdLocked d.emit d.newParent
	n.tell n.maybeEnd n.wrote f.n.maybeEnd f.n.wrote l.note c.inode c.place
	d.put d.mark d.goOn d.places.get d.places.add d.places.remove d.places.moved d.places.all
	m.get m.set m.add m.remove t.at o.at maps.Clone
	fn yield
	emit
`)

// receivers are the names that variables of these types have in this package.
var receivers = map[string]string{"d": "*Drive", "n": "*node", "f": "*file", "l": "*Listing", "c": "*changes",
	"places": "*marks", "m": "*marks", "t": "*touch", "o": "*touch"}

// TestNothingUnderLock lists what is called between d.mu.Lock and d.mu.Unlock, in the
// order of the source, and in the functions of this package that are called there. fn is
// the function that each gets, which is found where it is written, and emit that of the
// front end, see Listing.Read.
func TestNothingUnderLock(t *testing.T) {
	fs := token.NewFileSet()
	files, err := filepath.Glob("*.go")
	ok(t, err)
	decls := map[string][]*ast.FuncDecl{}
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := parser.ParseFile(fs, name, nil, 0)
		ok(t, err)
		for _, d := range src.Decls {
			if fn, isFunc := d.(*ast.FuncDecl); isFunc && fn.Body != nil {
				decls[fn.Name.Name] = append(decls[fn.Name.Name], fn)
			}
		}
	}
	name := func(n ast.Node) string {
		var b strings.Builder
		ok(t, printer.Fprint(&b, fs, n))
		return b.String()
	}
	seen, done := map[string]bool{}, map[*ast.FuncDecl]bool{}
	var look func(fn *ast.FuncDecl, held bool)
	look = func(fn *ast.FuncDecl, held bool) {
		if held {
			if done[fn] {
				return
			}
			done[fn] = true
		}
		// What a goroutine or a deferred function does is not done here.
		var skip []ast.Node
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.DeferStmt:
				skip = append(skip, n)
			case *ast.CallExpr:
				if s, isSel := n.Fun.(*ast.SelectorExpr); isSel && s.Sel.Name == "Go" {
					for _, a := range n.Args {
						skip = append(skip, a)
					}
				}
			}
			return true
		})
		var leave []func()
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			if n == nil {
				leave[len(leave)-1]()
				leave = leave[:len(leave)-1]
				return true
			}
			if slices.Contains(skip, n) {
				return false
			}
			after := func() {}
			switch n := n.(type) {
			case *ast.IfStmt:
				if len(n.Body.List) == 0 {
					break
				}
				switch n.Body.List[len(n.Body.List)-1].(type) {
				case *ast.ReturnStmt, *ast.BranchStmt: // what it unlocks is locked behind it
					was := held
					after = func() { held = was }
				}
			case *ast.ReturnStmt:
				if slices.ContainsFunc(n.Results, func(x ast.Expr) bool { _, isLit := x.(*ast.FuncLit); return isLit }) {
					was := held // it runs later
					held, after = false, func() { held = was }
				}
			case *ast.CallExpr:
				switch what := name(n.Fun); {
				case strings.HasSuffix(what, "d.mu.Lock"):
					if held {
						t.Errorf("%s: locked twice", fs.Position(n.Pos()))
					}
					held = true
				case strings.HasSuffix(what, "d.mu.Unlock"):
					held = false
				case held:
					seen[what] = true
					if !slices.Contains(underLock, what) {
						t.Errorf("%s: %s is called with d.mu held", fs.Position(n.Pos()), what)
					}
					if p := strings.Split(what, "."); len(p) == 1 || receivers[p[len(p)-2]] != "" {
						for _, own := range decls[p[len(p)-1]] {
							typ := ""
							if own.Recv != nil {
								typ = name(own.Recv.List[0].Type)
							}
							if len(p) == 1 && typ == "" || len(p) > 1 && typ == receivers[p[len(p)-2]] {
								look(own, true)
							}
						}
					}
				}
			}
			leave = append(leave, after)
			return true
		})
	}
	for _, all := range decls {
		for _, fn := range all {
			look(fn, false)
		}
	}
	if len(seen) < 30 {
		t.Errorf("found only %d calls", len(seen))
	}
	t.Logf("%d kinds of calls, and %d functions that are called with it held", len(seen), len(done))
}
