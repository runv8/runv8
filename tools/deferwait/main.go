// Command deferwait lists every deferred call of the product, and fails when the
// list in defers.txt differs from the tree.
//
// A panic runs the deferred calls of the goroutines it unwinds through, with the
// locks the panicking code still holds; a deferred call that waits for one of
// them waits for ever. This check does not decide whether a call waits, nor
// what a call is: it reads the syntax only, with no types. It makes every defer
// visible: one is added, moved or changed, and the gate fails until defers.txt
// shows it, in the diff of the change. See README.md.
package main

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

const listFile = "tools/deferwait/defers.txt"

// An entry is one defer: the file, the top-level declaration that holds it (a
// function literal inside it included), its text, and which of the equal ones of
// that declaration it is.
type entry struct {
	file, decl, text string
	nth              int
}

// key is the three fields of a line of the list: the file, the declaration (with
// "[n]" for the n-th of equal defers, n > 1), and the defer as go/printer writes
// it, quoted so that it stands on one line and every space of it counts.
func (e entry) key() string {
	decl := e.decl
	if e.nth > 1 {
		decl += "[" + strconv.Itoa(e.nth) + "]"
	}
	return e.file + "\t" + decl + "\t" + strconv.Quote(e.text)
}

func main() {
	write := len(os.Args) > 1 && os.Args[1] == "-write"
	if write {
		os.Args = append(os.Args[:1], os.Args[2:]...)
	}
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: deferwait [-write] dir...   (run at the module root)")
		os.Exit(2)
	}
	entries, err := listed(".", os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "deferwait:", err)
		os.Exit(1)
	}
	old, _ := os.ReadFile(listFile)
	if write {
		if err := os.WriteFile(listFile, []byte(render(entries, string(old))), 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "deferwait:", err)
			os.Exit(1)
		}
		return
	}
	problems := compare(entries, string(old))
	for _, p := range problems {
		fmt.Fprintln(os.Stderr, p)
	}
	if len(problems) > 0 {
		fmt.Fprintln(os.Stderr, "deferwait: run `go run ./tools/deferwait -write cmd internal`, then read the changed entries in "+listFile)
		os.Exit(1)
	}
	fmt.Fprintf(os.Stderr, "deferwait: %d defers, all listed\n", len(entries))
}

// listed is every defer of every Go file under the directories that is not a
// test file (all build tags: the check reads syntax, it does not build). A file
// that does not parse is an error. The whole syntax tree of each declaration is
// walked, so a function literal in a constant, a variable or a type counts.
func listed(root string, tops []string) (out []entry, err error) {
	var files []string
	for _, top := range tops {
		if info, err := os.Lstat(filepath.Join(root, top)); err == nil && info.Mode()&fs.ModeSymlink != 0 {
			return nil, fmt.Errorf("%s is a symbolic link", top)
		}
		err := filepath.WalkDir(filepath.Join(root, top), func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.Type()&fs.ModeSymlink != 0 {
				return fmt.Errorf("%s is a symbolic link: the walk does not follow it, so what it holds would not be read", path)
			}
			if d.IsDir() && (d.Name() == "testdata" || strings.HasPrefix(d.Name(), ".")) {
				return filepath.SkipDir
			}
			if !d.IsDir() && strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, "_test.go") {
				files = append(files, path)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	sort.Strings(files)
	fset := token.NewFileSet()
	for _, path := range files {
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return nil, err
		}
		rel, _ := filepath.Rel(root, path)
		seen := map[string]int{}
		named := map[string]int{}
		for _, u := range units(fset, filepath.Base(filepath.Dir(path)), file) {
			name := u.name
			// A name that a file has twice (var _, init) is told apart by its order.
			if named[name]++; named[name] > 1 {
				name += "@" + strconv.Itoa(named[name])
			}
			ast.Inspect(u.node, func(n ast.Node) bool {
				if d, ok := n.(*ast.DeferStmt); ok {
					text := printed(fset, d)
					seen[name+"\x00"+text]++
					out = append(out, entry{filepath.ToSlash(rel), name, text, seen[name+"\x00"+text]})
				}
				return true
			})
		}
	}
	return out, nil
}

// A unit is what a defer is listed under: a function, or one spec of a var, const
// or type declaration, with its name.
type unit struct {
	name string
	node ast.Node
}

// units are the top-level units of a file: the directory's name and the function
// (with its receiver type) or "var a,b", "const c", "type T" for a spec. The
// names are on one line.
func units(fset *token.FileSet, pkg string, file *ast.File) (out []unit) {
	for _, decl := range file.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			name := d.Name.Name
			if d.Recv != nil && len(d.Recv.List) > 0 {
				name = "(" + oneLine(printed(fset, d.Recv.List[0].Type)) + ")." + name
			}
			out = append(out, unit{pkg + "." + name, d})
		case *ast.GenDecl:
			for _, spec := range d.Specs {
				name := d.Tok.String()
				switch s := spec.(type) {
				case *ast.ValueSpec:
					var names []string
					for _, id := range s.Names {
						names = append(names, id.Name)
					}
					name += " " + strings.Join(names, ",")
				case *ast.TypeSpec:
					name += " " + s.Name.Name
				}
				out = append(out, unit{pkg + "." + name, spec})
			}
		}
	}
	return out
}

func oneLine(s string) string { return strings.Join(strings.Fields(s), " ") }

func printed(fset *token.FileSet, n ast.Node) string {
	var b bytes.Buffer
	_ = printer.Fprint(&b, fset, n)
	return b.String()
}

// notes reads the list: each line is the file, the declaration and the quoted
// defer, then an optional note, separated by tabs. The lines of equal defers
// carry "[n]", so a line stands once.
func notes(list string) map[string]string {
	out := map[string]string{}
	for _, l := range strings.Split(list, "\n") {
		if f := strings.Split(l, "\t"); len(f) >= 3 && !strings.HasPrefix(l, "#") {
			out[strings.Join(f[:3], "\t")] = strings.Join(f[3:], "\t")
		}
	}
	return out
}

// compare reports every difference between the tree and the list. The notes are
// not looked at.
func compare(entries []entry, list string) (problems []string) {
	have := notes(list)
	for _, e := range entries {
		if _, ok := have[e.key()]; !ok {
			problems = append(problems, "not in "+listFile+": "+e.key())
		}
		delete(have, e.key())
	}
	for k := range have {
		problems = append(problems, "in "+listFile+" but not in the tree: "+k)
	}
	sort.Strings(problems)
	return problems
}

// render is the list for the tree, with the notes already there kept.
func render(entries []entry, old string) string {
	have := notes(old)
	var lines []string
	for _, e := range entries {
		line := e.key()
		if n := have[line]; n != "" {
			line += "\t" + n
		}
		lines = append(lines, line)
	}
	return "# Every defer of cmd and internal (see README.md): file, declaration, the defer as go/printer writes it (quoted), and a note some entries have.\n# Written by `go run ./tools/deferwait -write cmd internal`. The check compares the first three fields and ignores the note.\n" + strings.Join(lines, "\n") + "\n"
}
