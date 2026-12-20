# deferwait

A panic runs the deferred calls of the goroutines it unwinds through, with the
locks the panicking code still holds. A deferred call that waits for one of
those locks (or for something that does) waits for ever: the process neither
ends with the panic's stack nor serves. The Manager's transitions therefore run
every step that waits after a normal return, never in a `defer`.

## What the check guarantees

**Every `defer` in a Go file of `cmd` and `internal` that is not a test file is
on the list in `defers.txt`, and a change to that set shows in the diff.** That
is all.

- It reads the syntax only (`go/parser`, no types, no build). Every `.go` file
  under the two directories counts, whatever its build constraints, except
  `_test.go` files, `testdata` directories and directories that start with a dot.
  A file that does not parse fails the check, and so does a symbolic link under
  the directories (the walk does not follow one, so what it holds would not be
  read).
- The whole syntax tree of each top-level declaration is walked, so a `defer` in
  a function literal of a constant, a variable or a type is listed too.
- A line of the list has the file, the top-level declaration that holds the
  defer (`dir.(*T).Method`, `dir.Func`, or `var work`, `var a,b`, `const c`,
  `type T`: each spec of a declaration by its names; a name a file has twice,
  such as `var _` or `init`, gets `@2`, `@3` for its order in the file),
  the defer as `go/printer` writes it, quoted (so a space inside a string
  literal counts), and an optional note, separated by tabs. Equal defers of one
  declaration are told apart by their order (`#2`, `#3` after the declaration).
  A line has no line number, so it does not change when the code around it
  moves.
- `go run ./tools/deferwait cmd internal` (the gate) fails when a defer of the
  tree is not on the list, or a line of the list has no defer in the tree.
  `go run ./tools/deferwait -write cmd internal` rewrites the list from the tree
  and keeps the notes already there.

**The list is there so that a change is found in review**: a new or changed
defer shows as a line in the diff of the change, and the reviewer reads the code
it calls. It is not a record that each defer was read.

**The note is a person's remark and nothing checks it.** An entry with no note
has not been marked as read; an entry with one holds what its writer wrote, true
or not. The notes that are there were written when the deferred calls were read
in earlier forms of this check (a function or a defer with the same text), and
for the defers that only close descriptors the function owns.

## Why every defer is listed

An earlier form listed only the defers that were not "leaves" (an unlock, a
close, a cancel), and decided that with types. The decision is not safe: a call
that is `(sync.Locker).Unlock`, `(net.Conn).Close` or `(*http.Server).Close` goes
through whatever implements it, and an implementation can wait; and a name that
types resolve to a shallow function field (an embedded struct's `Done`) can be
taken for the deep `WaitGroup.Done`. A review showed the second, so the check no
longer judges what a call is. A reviewer read the deferred calls of those three
kinds and found that, on the paths of the product today, they do not wait for
one another in a cycle; the tool does not check that, and a changed one shows as
a line in the diff like any other.

## What it does not guarantee

The check does not say that a listed defer does not wait. That is judged by the
review of the diff that shows it, and for the panic paths of the Manager by the
injection tests (`internal/childtest`, the rows of the `panic_sites_test.go`
files). In particular:

- A change *under* a listed defer is not seen: a function that a listed defer
  calls, a `cancel` that is reassigned, a function value, the body of an
  interface method's implementation, the code a `Once` runs. The line stays the
  same and the gate stays green. Only the text of the defer itself and the
  declaration it is in are on the list.
- The list shows the set of the defers of a declaration, not their order or
  their place: a defer that moves inside its function, or between two branches of
  it, is not a change. That is seen in the diff of the source itself.
- A defer edited so that its text, as `go/printer` writes it, is the same (and
  the same declaration holds it) is not a change. Comments inside a defer are not
  part of it.
- Waits that are I/O, system calls and `Sleep`; implementations outside the
  module; callbacks the standard library calls; `reflect`, cgo,
  `go:linkname`; `_test.go` files.
- Whether a note is true, or whether an entry without one was read.
- Deadlocks that do not start in a `defer`: a goroutine that holds a lock and
  has no defer to wait with, or one whose last step after a normal return waits.

## Writing a note

A note, when one is written, says why the call cannot wait for a lock the
panicking code holds: what it takes, what releases it, whether the caller can
hold it. Read the code that the defer calls, not only the defer.

## Tests

`go test ./tools/deferwait`:

- every defer of every file of `testdata/listed` is listed (the files are the
  shapes an earlier form of this check had to get right, among them a function
  field of an embedded struct called as `h.Done()`, and a `defer` in a function
  literal of a constant, a variable and an array type);
- test files, `testdata`, hidden directories and files that are not Go are not
  read, a file of another platform is, and a file that does not parse is an
  error;
- the gate fails on a defer missing from the list, an entry of nothing, a
  changed defer and a second equal defer, and does not look at the notes;
- two defers that differ only by a space inside a string literal are two lines.
