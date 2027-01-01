#!/bin/sh
# Check which of the product packages (every package of the module)
# import which (linux/amd64 build, tests excluded) against the rules and the
# allow-list below; exit non-zero on a violation, naming the rule or the edge.
# With "report", print every edge ("edge from -> to") and each package's direct
# internal imports instead.
#
# A named rule fails even if its edge is allowed below. Every other edge must
# be in the allow-list: a new edge is added here deliberately, while removing
# an unused edge is allowed. The same holds for type aliases to another product
# package's type (the alias list). The alias check reads "type A = pkg.B"
# through the file's named imports only: an alias through a dot import (". path"
# then "type A = B") or to a pointer is not seen.
here=$(dirname -- "$0") && CDPATH= cd -- "$here/.." || exit 1
module=$(go list -m) || exit 1
roots="./..."
graph=$(GOOS=linux GOARCH=amd64 go list -f '{{.ImportPath}}{{range .Imports}} {{.}}{{end}}' \
	$roots) || { echo "boundaries: go list failed" >&2; exit 1; }
# Each list is made on its own and then sorted, so that a failure to make it is seen.
edges=$(awk -v m="$module" '
	function rel(p) { return p == m ? "." : substr(p, length(m) + 2) }
	{
		from = rel($1)
		for (i = 2; i <= NF; i++) if ($i == m || index($i, m "/") == 1) print from " -> " rel($i)
	}' <<GRAPH
$graph
GRAPH
) || { echo "boundaries: the imports could not be listed" >&2; exit 1; }
edges=$(echo "$edges" | sort -u) || exit 1

if [ "${1:-}" = report ]; then
	echo "$edges" | sed 's/^/edge /'
	echo "$graph" | awk -v m="$module" '
		function rel(p) { return p == m ? "." : substr(p, length(m) + 2) }
		{
			deps = ""
			for (i = 2; i <= NF; i++) if ($i == m || index($i, m "/") == 1) deps = deps " " rel($i)
			print "pkg  " rel($1) ":" deps
		}' | sort
	exit 0
fi

# Named rules: "name|from|to ...|reason" (to: one or more packages, space-separated).
# The reason is also the package comment's sentence on what the package must not import.
rules=$(cat <<'RULES'
manager-hostclient|internal/manager|internal/hostclient|the Manager does not import the Host client: it reaches Hosts through the Host pool
manager-taskservice|internal/manager|internal/taskservice|the Manager does not import the task service: cmd wires it in, and the two meet only through interfaces
manager-podfront|internal/manager|internal/podfront|the Manager does not import the Pod front: it declares the interface it needs and cmd wires the registry in
hostpool|internal/hostpool|internal/manager internal/podfront internal/taskservice internal/launchsvc internal/rolerun|the Host pool imports neither the Manager nor another role: its user drives it through its methods and the interfaces it declares (Processes, EventHandler)
launchsvc|internal/launchsvc|internal/manager internal/hostpool internal/podfront internal/taskservice internal/hostclient internal/supervisor|the launcher transport imports neither the Manager nor a role: the Manager is its Handler, and it knows only the wire (api, bundle) and the files it guards (fsguard)
fsguard|internal/fsguard|internal/manager internal/hostpool internal/launchsvc internal/podfront internal/taskservice internal/hostclient internal/supervisor internal/rolerun internal/privatedir internal/diag internal/diaglog internal/bundle internal/hostproto internal/podcgroup internal/rootfs internal/stdio internal/version|fsguard is a leaf: it imports no product package but api, so every role can use it
podfront|internal/podfront|internal/manager internal/hostpool internal/taskservice internal/launchsvc internal/hostclient|the Pod front imports neither the Manager nor another role: cmd wires it to the Manager (SetInvoke and the Manager's interfaces)
taskservice|internal/taskservice|internal/manager internal/hostpool internal/podfront internal/launchsvc internal/hostclient internal/supervisor|the task service imports neither the Manager nor another role: it reaches the Manager only through the ManagerClient and ManagerRegistrar it is given
RULES
)

allowed=$(cat <<'ALLOWED'
cmd/containerd-shim-runv8-v2 -> internal/diag
cmd/containerd-shim-runv8-v2 -> internal/diaglog
cmd/containerd-shim-runv8-v2 -> internal/taskservice
cmd/containerd-shim-runv8-v2 -> internal/version
cmd/runv8-manager -> internal/api
cmd/runv8-manager -> internal/bundle
cmd/runv8-manager -> internal/criruntime
cmd/runv8-manager -> internal/dedicatedjournal
cmd/runv8-manager -> internal/diag
cmd/runv8-manager -> internal/diaglog
cmd/runv8-manager -> internal/egress
cmd/runv8-manager -> internal/fsguard
cmd/runv8-manager -> internal/hostpool
cmd/runv8-manager -> internal/hostproto
cmd/runv8-manager -> internal/keylock
cmd/runv8-manager -> internal/launchsvc
cmd/runv8-manager -> internal/manager
cmd/runv8-manager -> internal/placement
cmd/runv8-manager -> internal/podcgroup
cmd/runv8-manager -> internal/podfront
cmd/runv8-manager -> internal/privatedir
cmd/runv8-manager -> internal/rolerun
cmd/runv8-manager -> internal/supervisor
cmd/runv8-manager -> internal/taskservice
cmd/runv8-manager -> internal/timing
internal/api -> internal/bundle
internal/bundle -> internal/criruntime
internal/bundle -> internal/hostproto
internal/bundle -> internal/jsontext
internal/bundle -> internal/podcgroup
internal/dedicatedjournal -> internal/fsguard
internal/dedicatedjournal -> internal/hostproto
internal/dedicatedjournal -> internal/podcgroup
internal/dedicatedjournal -> internal/privatedir
internal/diag -> internal/api
internal/diag -> internal/bundle
internal/diaglog -> internal/diag
internal/diaglog -> internal/version
internal/egress -> internal/diag
internal/egress -> internal/diaglog
internal/egress -> internal/grant
internal/egress -> internal/hostproto
internal/fsguard -> internal/api
internal/hostclient -> internal/diag
internal/hostclient -> internal/diaglog
internal/hostclient -> internal/grant
internal/hostclient -> internal/hostproto
internal/hostclient -> internal/logbuf
internal/hostclient -> internal/timing
internal/hostpool -> internal/api
internal/hostpool -> internal/diag
internal/hostpool -> internal/diaglog
internal/hostpool -> internal/fsguard
internal/hostpool -> internal/grant
internal/hostpool -> internal/hostclient
internal/hostpool -> internal/hostproto
internal/hostpool -> internal/logbuf
internal/hostpool -> internal/privatedir
internal/hostpool -> internal/supervisor
internal/hostpool -> internal/timing
internal/hostproto -> internal/jsontext
internal/launchsvc -> internal/api
internal/launchsvc -> internal/bundle
internal/launchsvc -> internal/fsguard
internal/manager -> internal/api
internal/manager -> internal/bundle
internal/manager -> internal/criruntime
internal/manager -> internal/diag
internal/manager -> internal/diaglog
internal/manager -> internal/fsguard
internal/manager -> internal/grant
internal/manager -> internal/hostpool
internal/manager -> internal/hostproto
internal/manager -> internal/launchsvc
internal/manager -> internal/logbuf
internal/manager -> internal/podcgroup
internal/manager -> internal/privatedir
internal/manager -> internal/rolerun
internal/manager -> internal/supervisor
internal/manager -> internal/timing
internal/placement -> internal/bundle
internal/placement -> internal/fsguard
internal/placement -> internal/keylock
internal/placement -> internal/privatedir
internal/placement -> internal/systembus
internal/podcgroup -> internal/criruntime
internal/podfront -> internal/api
internal/podfront -> internal/bundle
internal/podfront -> internal/hostproto
internal/podfront -> internal/keylock
internal/podfront -> internal/podcgroup
internal/podfront -> internal/rolerun
internal/podfront -> internal/supervisor
internal/podfront -> internal/timing
internal/rolerun -> internal/diag
internal/rolerun -> internal/diaglog
internal/stdio -> internal/api
internal/supervisor -> internal/dedicatedjournal
internal/supervisor -> internal/diag
internal/supervisor -> internal/diaglog
internal/supervisor -> internal/fsguard
internal/supervisor -> internal/hostproto
internal/supervisor -> internal/keylock
internal/supervisor -> internal/podcgroup
internal/supervisor -> internal/systembus
internal/taskservice -> internal/api
internal/taskservice -> internal/bundle
internal/taskservice -> internal/criruntime
internal/taskservice -> internal/diag
internal/taskservice -> internal/diaglog
internal/taskservice -> internal/fsguard
internal/taskservice -> internal/logbuf
internal/taskservice -> internal/placement
internal/taskservice -> internal/privatedir
internal/taskservice -> internal/rolerun
internal/taskservice -> internal/rootfs
internal/taskservice -> internal/stdio
internal/taskservice -> internal/version
ALLOWED
)

# Type aliases from one product package to another's type: such an alias
# re-exports the type, so a package may use it without importing its owner.
# Each must be listed here ("package.Name = package.Type").
aliases_allowed=$(cat <<'ALIASES'
internal/manager.FrontIdentity = internal/rolerun.Identity
internal/manager.JSONMessage = internal/api.Message
internal/podfront.FrontIdentity = internal/rolerun.Identity
ALIASES
)
# find hands the names to awk itself, so that none is read again as a shell word, and ends with a failure
# when it cannot list the files or an awk ends with one.
aliases=$(find cmd internal -name '*.go' ! -name '*_test.go' -exec awk -v m="$module" '
	FNR == 1 { split("", imp); inimp = 0; intype = 0; dir = FILENAME; sub(/\/[^\/]*$/, "", dir) }
	/^import \(/ { inimp = 1; next }
	inimp && /^\)/ { inimp = 0; next }
	inimp || /^import "/ || /^import [A-Za-z_][A-Za-z0-9_]* "/ {
		line = $0; sub(/^import /, "", line)
		if (match(line, /"[^"]+"/)) {
			path = substr(line, RSTART + 1, RLENGTH - 2)
			n = split(line, f, " ")
			if (f[1] ~ /^"/) { k = split(path, parts, "/"); name = parts[k] } else name = f[1]
			imp[name] = path
		}
		next
	}
	/^type \(/ { intype = 1; next }
	intype && /^\)/ { intype = 0; next }
	(/^type [A-Za-z_][A-Za-z0-9_]* +=  *[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_]/ || intype && /^\t[A-Za-z_][A-Za-z0-9_]* +=  *[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_]/) {
		line = $0; sub(/^type /, "", line); sub(/^\t/, "", line)
		split(line, f, " "); split(f[3], q, ".")
		target = imp[q[1]]
		if (index(target, m "/") == 1) print dir "." f[1] " = " substr(target, length(m) + 2) "." q[2]
	}' {} +) || { echo "boundaries: the type aliases could not be listed" >&2; exit 1; }
aliases=$(echo "$aliases" | sort -u) || exit 1

failed=0
while IFS='|' read -r name from targets reason; do
	[ -n "$name" ] || continue
	for to in $targets; do
		if echo "$edges" | grep -qxF "$from -> $to"; then
			echo "boundaries: FAIL rule $name: $from -> $to ($reason)" >&2
			failed=1
		fi
	done
done <<RULES
$rules
RULES
for edge in $(echo "$edges" | tr ' ' '#'); do
	edge=$(echo "$edge" | tr '#' ' ')
	if ! echo "$allowed" | grep -qxF "$edge"; then
		echo "boundaries: FAIL edge not in the allow-list: $edge" >&2
		failed=1
	fi
done
for alias in $(echo "$aliases" | tr ' ' '#'); do
	alias=$(echo "$alias" | tr '#' ' ')
	if ! echo "$aliases_allowed" | grep -qxF "$alias"; then
		echo "boundaries: FAIL type alias not in the alias list: $alias" >&2
		failed=1
	fi
done
[ "$failed" -eq 0 ] || exit 1
echo "boundaries: ok ($(echo "$edges" | wc -l | tr -d ' ') edges)"
