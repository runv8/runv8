package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// entries lists a source file as the one file of a tree under a temporary root.
func entries(t *testing.T, src string) []entry {
	t.Helper()
	root := t.TempDir()
	dir := filepath.Join(root, "internal", "c")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "c.go"), []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := listed(root, []string{"internal"})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func read(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// Every defer of every file of testdata/listed is on the list: the files are
// the shapes a check that follows types or values got wrong, and the ones that
// stand in a place a walk of the function bodies does not reach (a constant, a
// variable, a type). The word "defer " stands in a file only as a statement.
func TestListed(t *testing.T) {
	files, _ := filepath.Glob("testdata/listed/*.go")
	if len(files) < 20 {
		t.Fatalf("only %d cases", len(files))
	}
	for _, f := range files {
		t.Run(strings.TrimSuffix(filepath.Base(f), ".go"), func(t *testing.T) {
			src := read(t, f)
			want := strings.Count(src, "defer ")
			got := entries(t, src)
			if len(got) != want || want == 0 {
				t.Fatalf("%d defers listed, the file has %d", len(got), want)
			}
			// What is written is read back as the same list, one line each.
			list := render(got, "")
			if lines := strings.Split(strings.TrimSpace(list), "\n"); len(lines) != want+2 {
				t.Fatalf("%d lines for %d defers:\n%s", len(lines), want, list)
			}
			if problems := compare(got, list); len(problems) != 0 {
				t.Fatalf("the list written is not the list read: %v", problems)
			}
		})
	}
}

// Test files, testdata and files that are not Go are not listed; a file that does
// not parse is an error.
func TestWhichFiles(t *testing.T) {
	root := t.TempDir()
	for name, src := range map[string]string{
		"internal/a/a.go":              "package a\nfunc f() { defer g() }\n",
		"internal/a/a_test.go":         "package a\nfunc f() { defer g() }\n",
		"internal/a/testdata/x/x.go":   "package x\nfunc f() { defer g() }\n",
		"internal/a/other_windows.go":  "package a\nfunc h() { defer g() }\n",
		"internal/a/notes.txt":         "defer g()\n",
		"cmd/m/main.go":                "package main\nfunc main() { defer g() }\n",
		"tools/deferwait/defers.txt":   "",
		"internal/b/.hidden/hidden.go": "package b\nfunc f() { defer g() }\n",
	} {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(src), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	got, err := listed(root, []string{"cmd", "internal"})
	if err != nil {
		t.Fatal(err)
	}
	var files []string
	for _, e := range got {
		files = append(files, e.file)
	}
	if want := "cmd/m/main.go internal/a/a.go internal/a/other_windows.go"; strings.Join(files, " ") != want {
		t.Fatalf("listed %v, want %s", files, want)
	}
	if err := os.WriteFile(filepath.Join(root, "internal/a/broken.go"), []byte("package a\nfunc {"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := listed(root, []string{"internal"}); err == nil {
		t.Fatal("a file that does not parse is not an error")
	}
}

const source = `package c

import "sync"

var mu sync.Mutex

func f() {
	defer func() { mu.Unlock() }()
}
`

// The gate fails on a defer that is not on the list, an entry of nothing, a
// changed defer and a defer that stands once for two; it ignores the notes.
func TestList(t *testing.T) {
	got := entries(t, source)
	list := render(got, "")
	if problems := compare(got, list); len(problems) != 0 {
		t.Fatalf("a listed defer without a note is refused: %v", problems)
	}
	list = strings.TrimRight(list, "\n") + "\tunlocks a mutex\n"
	if problems := compare(got, list); len(problems) != 0 {
		t.Fatalf("a listed defer with a note is refused: %v", problems)
	}
	if problems := compare(got, ""); len(problems) != 1 {
		t.Fatalf("a defer missing from the list: %v", problems)
	}
	if problems := compare(nil, list); len(problems) != 1 {
		t.Fatalf("an entry of nothing: %v", problems)
	}
	changed := entries(t, strings.Replace(source, "mu.Unlock()", "mu.Unlock(); mu.Lock()", 1))
	if problems := compare(changed, list); len(problems) != 2 {
		t.Fatalf("a changed defer (one not listed, one of nothing): %v", problems)
	}
	// The same defer twice in a function needs two lines, told apart by their order.
	twice := entries(t, strings.Replace(source, "\tdefer func() { mu.Unlock() }()\n", "\tdefer func() { mu.Unlock() }()\n\tdefer func() { mu.Unlock() }()\n", 1))
	if len(twice) != 2 || twice[0].key() == twice[1].key() {
		t.Fatalf("%v", twice)
	}
	if problems := compare(twice, list); len(problems) != 1 {
		t.Fatalf("a second equal defer: %v", problems)
	}
	// The note stays with its line when the list is written again.
	if again := render(twice, list); !strings.Contains(again, "unlocks a mutex") || len(strings.Split(strings.TrimSpace(again), "\n")) != 4 {
		t.Fatalf("the written list lost the note or a line:\n%s", again)
	}
}

// A space inside a string literal is part of the defer: the list tells them apart.
func TestTextIsExact(t *testing.T) {
	a := entries(t, "package c\nfunc f() { defer g(\"a b\") }\n")
	b := entries(t, "package c\nfunc f() { defer g(\"a  b\") }\n")
	if len(a) != 1 || len(b) != 1 || a[0].key() == b[0].key() {
		t.Fatalf("%v %v", a, b)
	}
}

// Each spec of a var, const or type declaration is a declaration of its own, by
// its names; a receiver type on two lines is one name on one line.
func TestDeclarationNames(t *testing.T) {
	var names []string
	for _, e := range entries(t, read(t, "testdata/listed/separate_var_declarations.go")) {
		names = append(names, e.decl)
	}
	if want := "c.var work c.var stop c.var left,right c.var other"; strings.Join(names, " ") != want {
		t.Fatalf("%v, want %s", names, want)
	}
	got := entries(t, read(t, "testdata/listed/receiver_type_on_two_lines.go"))
	if len(got) != 1 || got[0].decl != "c.(P[A, B]).release" {
		t.Fatalf("%v", got)
	}
	got = entries(t, "package c\nconst a, b = func() { defer g() }, 1\ntype T [func() int { defer g(); return 1 }()]int\n")
	if len(got) != 2 || got[0].decl != "c.const a,b" || got[1].decl != "c.type T" {
		t.Fatalf("%v", got)
	}
}

// A symbolic link under a directory that is read, to a directory or a file, fails
// the check: the walk would not follow it.
func TestSymbolicLink(t *testing.T) {
	for _, target := range []string{"a", "a/a.go"} {
		root := t.TempDir()
		if err := os.MkdirAll(filepath.Join(root, "internal", "a"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "internal", "a", "a.go"), []byte("package a\nfunc f() { defer g() }\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := listed(root, []string{"internal"}); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, filepath.Join(root, "internal", "link")); err != nil {
			t.Fatal(err)
		}
		if _, err := listed(root, []string{"internal"}); err == nil || !strings.Contains(err.Error(), "symbolic link") {
			t.Fatalf("a link to %s: %v", target, err)
		}
	}
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "real"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("real", filepath.Join(root, "internal")); err != nil {
		t.Fatal(err)
	}
	if _, err := listed(root, []string{"internal"}); err == nil {
		t.Fatal("a directory read that is a link passes")
	}
}

// Declarations of one name in a file (var _, init) are told apart by their order,
// so a defer that moves from the first to the second changes the list.
func TestDeclarationsOfOneName(t *testing.T) {
	src := read(t, "testdata/listed/declarations_of_one_name.go")
	var names []string
	for _, e := range entries(t, src) {
		names = append(names, e.decl)
	}
	if want := "c.var _ c.var _@2 c.init c.init@2"; strings.Join(names, " ") != want {
		t.Fatalf("%v, want %s", names, want)
	}
	list := render(entries(t, src), "")
	moved := strings.NewReplacer("defer mu.Lock()", "defer mu.Unlock()", "defer mu.Unlock()", "defer mu.Lock()").Replace(src)
	if problems := compare(entries(t, moved), list); len(problems) != 8 {
		t.Fatalf("the defers of the two declarations swapped: %v", problems)
	}
	// Only the first declaration's defer moves to the second: the first has none.
	one := strings.Replace(src, "var _ = func() {\n\tdefer mu.Lock()\n}", "var _ = func() {\n}", 1)
	one = strings.Replace(one, "var _ = func() {\n\tdefer mu.Unlock()\n}", "var _ = func() {\n\tdefer mu.Unlock()\n\tdefer mu.Lock()\n}", 1)
	if problems := compare(entries(t, one), list); len(problems) == 0 {
		t.Fatal("a defer moved from the first var _ to the second is not a change")
	}
}
