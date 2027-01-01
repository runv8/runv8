#!/bin/sh
# Fast static gate for the product tree: formatting of every Go file git knows (tracked, or new and
# not ignored), build and vet of all the Go packages for linux/amd64, their import boundaries
# (tools/boundaries.sh), the syntax of the installer's shell files, cargo check of the Host, the module
# path, the Host's task limit on both sides, and the checks on recover() and defer below. Exits non-zero
# when any check fails (all checks run; the summary lists every failure).
#
# Environment: RUSTY_V8_ARCHIVE as for `make build`; CARGO (default cargo).
set -u
here=$(dirname -- "$0") && CDPATH= cd -- "$here/.." || exit 1
roots="./..."
dirs="cmd internal host tools"
failed=""
fail() { failed="$failed $1"; echo "gate: FAIL $1" >&2; }

git rev-parse --git-dir >/dev/null 2>&1 || fail git-tree
unformatted=$(git ls-files -z -co --exclude-standard '*.go' | xargs -0 gofmt -l) || fail gofmt-run
if [ -n "$unformatted" ]; then
	echo "$unformatted" >&2
	fail gofmt
fi
GOOS=linux GOARCH=amd64 go build $roots || fail go-build
GOOS=linux GOARCH=amd64 go vet $roots || fail go-vet
sh tools/boundaries.sh || fail boundaries
for f in deploy/*.sh deploy/runtime/*.sh; do # what an install runs or reads
	sh -n "$f" || fail shell-syntax
done
${CARGO:-cargo} check --quiet --locked --manifest-path host/Cargo.toml --target-dir host/target || fail cargo-check

# Lazy Web API groups run after a module may have changed built-ins. Keep the factory wrapper
# uniform and catch common ways of depending on ambient globals and iterators. Review still
# checks what a factory can call and which intrinsics it takes from its private kit.
for f in host/src/workers/web_api/*.js; do
	awk '
		function reject() { print FILENAME ":" FNR ": invalid Web API group syntax"; bad = 1 }
		FNR == 1 && $0 != "(function (kit) {" { reject() }
		FNR == 2 && $0 != "  \"use strict\";" { reject() }
		/(^|[^[:alnum:]_$])(globalThis|eval|Function|import)([^[:alnum:]_$]|$)|\.\.\./ { reject() }
		/(^|[^[:alnum:]_$])(const|let|var)[[:space:]]*\[|(^|[^[:alnum:]_$])with[[:space:]]*\(/ { reject() }
		/(^|[^[:alnum:]_$])for([[:space:]]+await|[[:space:]]*$)/ { reject() }
		/(^|[^[:alnum:]_$])for[[:space:]]*\(/ && $0 !~ /for[[:space:]]*\([^;]*;[^;]*;[^)]*\)/ { reject() }
		END {
			if ($0 != "});") reject()
			exit bad
		}
	' "$f" >&2 || fail web-api-groups
done

# The supervisor keeps its process records itself: no other part names them.
if grep -rnF --include='*.go' -e ProcessRecordKind cmd internal | grep -v '^internal/supervisor/' >&2; then
	fail supervisor-records
fi

# The Manager places at most as many tasks on a Host as the Host takes: the two
# constants are written apart, in Go and in Rust.
go_tasks=$(sed -n 's/^[[:space:]]*MaxTasksPerHost:[[:space:]]*\([0-9][0-9]*\),$/\1/p' cmd/runv8-manager/limits_linux_amd64.go)
host_tasks=$(sed -n 's/^const MAX_TASKS: usize = \([0-9][0-9]*\);$/\1/p' host/src/host_runtime.rs)
[ -n "$go_tasks" ] && [ "$go_tasks" = "$host_tasks" ] || fail max-tasks

# No product code calls the builtin recover(). The Create and Delete transitions
# of the Manager do not return when they panic: the steps at their end that take
# a lock again run only after a normal return, so a panic ends the process. A
# recover() anywhere above them would let the process go on with a lock or a
# fence held, and every later request that needs it would wait for it. So no
# recover() is placed on the path above them. tools/recovercheck reads the Go
# syntax of cmd and internal (a file that does not parse fails the gate).
go run ./tools/recovercheck cmd internal || fail recover

# A deferred call runs during a panic with the locks the panicking code holds. So
# no deferred call may wait. tools/deferwait does not judge that: it lists every
# defer of cmd and internal in tools/deferwait/defers.txt (it reads the syntax
# only) and fails when the tree and the list differ, so a new or changed defer
# shows in the diff of the change for a reviewer to read (README.md there).
go run ./tools/deferwait cmd internal || fail deferwait

# The module is github.com/runv8/runv8. Any other module path ending in /runv8,
# in an import, a string, a script, go.mod or go.sum, is a former path.
module=github.com/runv8/runv8
[ "$(head -n 1 go.mod)" = "module $module" ] || fail module-path
path='[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)+(/[A-Za-z0-9._-]+)*/runv8(/|"|$|[[:space:]])'
if { grep -rnoE --include='*.go' --include='*.rs' --include='*.sh' --exclude=gate.sh -e "$path" $dirs
	grep -rnoE -e "$path" deploy Makefile go.mod go.sum; } |
	sed -E 's#(/|"|[[:space:]])$##' | grep -vE ":$module\$" >&2; then
	fail module-path
fi

if [ -n "$failed" ]; then
	echo "gate: failed:$failed" >&2
	exit 1
fi
echo "gate: ok"
