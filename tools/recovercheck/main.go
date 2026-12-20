// Command recovercheck fails when Go product code calls the builtin recover.
//
// The Manager relies on a panic ending the process: the steps at the end of its
// transitions that take its locks again run only after a normal return, and a
// recover above them would let the process go on with a lock or a fence held.
// The check reads every Go file under the directories it is given (generated
// files included, test files not) and looks at the callee of every call,
// after parentheses are removed, so (recover)() and defer recover() are found
// as well as recover(). A file that does not parse fails the check.
package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: recovercheck dir...")
		os.Exit(2)
	}
	failed := false
	fset := token.NewFileSet()
	for _, root := range os.Args[1:] {
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
			if err != nil {
				fmt.Fprintf(os.Stderr, "recovercheck: cannot parse %s: %v\n", path, err)
				failed = true
				return nil
			}
			ast.Inspect(file, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				if ident, ok := ast.Unparen(call.Fun).(*ast.Ident); ok && ident.Name == "recover" {
					fmt.Fprintf(os.Stderr, "%s: call of the builtin recover\n", fset.Position(call.Pos()))
					failed = true
				}
				return true
			})
			return nil
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "recovercheck: %v\n", err)
			failed = true
		}
	}
	if failed {
		os.Exit(1)
	}
}
