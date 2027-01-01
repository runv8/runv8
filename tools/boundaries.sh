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

# Check the full graph so standard-library and third-party imports are visible.
# Domain packages share rules only within their area. Use cases and node state
# can use those rules, and node use cases can also call node state. Wiring
# supplies cross-area operations and adapters through the use cases' contracts.
# The standard packages below support value handling, errors and coordination.
# Check in review that domain uses time for values and fmt for formatting only.
layer_violations=$(awk -v m="$module" '
	function in_tree(p, root) { return p == root || index(p, root "/") == 1 }
	{
		from = substr($1, length(m) + 2)
		split(from, path, "/")
		area = path[2]
		layer = path[3]
		if (path[1] != "internal" || area !~ /^(workload|placement|node)$/) next
		if (layer !~ /^(domain|usecase)$/ && !(area == "node" && layer == "state")) next
		domain = m "/internal/" area "/domain"
		for (i = 2; i <= NF; i++) {
			to = $i
			if (in_tree(to, domain)) continue
			if (layer == "usecase" && area == "node" && in_tree(to, m "/internal/node/state")) continue
			if (to ~ /^(crypto\/sha256|encoding\/binary|encoding\/hex|errors|fmt|math|path|strings|time|unicode\/utf8)$/) continue
			if (layer == "usecase" && to ~ /^(bytes|context|iter|slices|sort|sync)$/) continue
			if (layer == "state" && to == "sync") continue
			print "boundaries: FAIL rule " layer " imports: " from " -> " to
		}
	}' <<GRAPH
$graph
GRAPH
) || { echo "boundaries: the layer imports could not be checked" >&2; exit 1; }

# Named rules: "name|from|to ...|reason" (to: one or more packages, space-separated).
# The reason explains how the packages connect.
rules=$(cat <<'RULES'
manager-hostclient|internal/adapters/roles/manager|internal/adapters/hostlink/hostclient|the Manager reaches Hosts through the Host pool
manager-taskservice|internal/adapters/roles/manager|internal/adapters/task/taskservice|wiring connects the Manager and the task service through their interfaces
manager-podfront|internal/adapters/roles/manager|internal/adapters/http|wiring supplies the Pod front registry through the interface declared by the Manager
hostpool|internal/adapters/hostlink/hostpool|internal/adapters/roles/manager internal/adapters/http internal/adapters/task/taskservice internal/adapters/bootstrap/launchsvc internal/adapters/roles/rolerun|the Host pool imports neither the Manager nor another role: its user drives it through its methods and the interfaces it declares (Processes, EventHandler)
launchsvc|internal/adapters/bootstrap/launchsvc|internal/adapters/roles/manager internal/adapters/hostlink/hostpool internal/adapters/http internal/adapters/task/taskservice internal/adapters/hostlink/hostclient internal/adapters/linux/process/supervisor|the launcher transport imports neither the Manager nor a role: the Manager is its Handler, and it knows only the wire (api, bundle) and the files it guards (fsguard)
fsguard|internal/adapters/linux/files/fsguard|internal/adapters/roles/manager internal/adapters/hostlink/hostpool internal/adapters/bootstrap/launchsvc internal/adapters/http internal/adapters/task/taskservice internal/adapters/hostlink/hostclient internal/adapters/linux/process/supervisor internal/adapters/roles/rolerun internal/adapters/linux/files/privatedir internal/adapters/logs/diag internal/adapters/logs/diaglog internal/adapters/oci internal/adapters/hostlink/hostproto internal/adapters/linux/cgroup internal/adapters/linux/rootfs internal/adapters/linux/stdio internal/version|fsguard is a leaf: it imports no product package but api, so every role can use it
podfront|internal/adapters/http|internal/adapters/roles/manager internal/adapters/hostlink/hostpool internal/adapters/task/taskservice internal/adapters/bootstrap/launchsvc internal/adapters/hostlink/hostclient|wiring connects the Pod front to the Manager through SetInvoke and the Manager's interfaces
taskservice|internal/adapters/task/taskservice|internal/adapters/roles/manager internal/adapters/hostlink/hostpool internal/adapters/http internal/adapters/bootstrap/launchsvc internal/adapters/hostlink/hostclient internal/adapters/linux/process/supervisor|the task service imports neither the Manager nor another role: it reaches the Manager only through the ManagerClient and ManagerRegistrar it is given
RULES
)

allowed=$(cat <<'ALLOWED'
cmd/containerd-shim-runv8-v2 -> internal/adapters/bootstrap/shim
cmd/containerd-shim-runv8-v2 -> internal/adapters/logs/diaglog
cmd/runv8-image -> internal/adapters/image
cmd/runv8-manager -> internal/wiring
internal/adapters/bootstrap/launchsvc -> internal/adapters/linux/files/fsguard
internal/adapters/bootstrap/launchsvc -> internal/adapters/oci
internal/adapters/bootstrap/launchsvc -> internal/adapters/task/api
internal/adapters/bootstrap/shim -> internal/adapters/logs/diag
internal/adapters/bootstrap/shim -> internal/adapters/logs/diaglog
internal/adapters/bootstrap/shim -> internal/adapters/task/taskservice
internal/adapters/bootstrap/shim -> internal/version
internal/adapters/containerd -> internal/adapters/task/criruntime/contract
internal/adapters/crio -> internal/adapters/task/criruntime/contract
internal/adapters/hostlink/hostclient -> internal/adapters/hostlink/grant
internal/adapters/hostlink/hostclient -> internal/adapters/hostlink/hostproto
internal/adapters/hostlink/hostclient -> internal/adapters/logs/diag
internal/adapters/hostlink/hostclient -> internal/adapters/logs/diaglog
internal/adapters/hostlink/hostclient -> internal/adapters/logs/logbuf
internal/adapters/hostlink/hostclient -> internal/adapters/settings/timing
internal/adapters/hostlink/hostpool -> internal/adapters/hostlink/grant
internal/adapters/hostlink/hostpool -> internal/adapters/hostlink/hostclient
internal/adapters/hostlink/hostpool -> internal/adapters/hostlink/hostproto
internal/adapters/hostlink/hostpool -> internal/adapters/linux/files/fsguard
internal/adapters/hostlink/hostpool -> internal/adapters/linux/files/privatedir
internal/adapters/hostlink/hostpool -> internal/adapters/linux/process
internal/adapters/hostlink/hostpool -> internal/adapters/linux/process/supervisor
internal/adapters/hostlink/hostpool -> internal/adapters/logs/diag
internal/adapters/hostlink/hostpool -> internal/adapters/logs/diaglog
internal/adapters/hostlink/hostpool -> internal/adapters/logs/logbuf
internal/adapters/hostlink/hostpool -> internal/adapters/settings/timing
internal/adapters/hostlink/hostpool -> internal/adapters/task/api
internal/adapters/hostlink/hostproto -> internal/adapters/jsontext
internal/adapters/http -> internal/adapters/hostlink/hostproto
internal/adapters/http -> internal/adapters/linux/cgroup
internal/adapters/http -> internal/adapters/linux/process/supervisor
internal/adapters/http -> internal/adapters/locking
internal/adapters/http -> internal/adapters/oci
internal/adapters/http -> internal/adapters/roles/rolerun
internal/adapters/http -> internal/adapters/settings/timing
internal/adapters/http -> internal/adapters/task/api
internal/adapters/linux/cgroup -> internal/adapters/task/criruntime
internal/adapters/linux/egress -> internal/adapters/hostlink/grant
internal/adapters/linux/egress -> internal/adapters/hostlink/hostproto
internal/adapters/linux/egress -> internal/adapters/logs/diag
internal/adapters/linux/egress -> internal/adapters/logs/diaglog
internal/adapters/linux/egress -> internal/node/usecase/access
internal/adapters/linux/files/fsguard -> internal/adapters/task/api
internal/adapters/linux/process/supervisor -> internal/adapters/hostlink/hostproto
internal/adapters/linux/process/supervisor -> internal/adapters/linux/cgroup
internal/adapters/linux/process/supervisor -> internal/adapters/linux/files/fsguard
internal/adapters/linux/process/supervisor -> internal/adapters/locking
internal/adapters/linux/process/supervisor -> internal/adapters/logs/diag
internal/adapters/linux/process/supervisor -> internal/adapters/logs/diaglog
internal/adapters/linux/process/supervisor -> internal/adapters/records/dedicatedjournal
internal/adapters/linux/process/supervisor -> internal/adapters/systemd
internal/adapters/linux/stdio -> internal/adapters/task/api
internal/adapters/logs/diag -> internal/adapters/oci
internal/adapters/logs/diag -> internal/adapters/task/api
internal/adapters/logs/diaglog -> internal/adapters/logs/diag
internal/adapters/logs/diaglog -> internal/version
internal/adapters/oci -> internal/adapters/hostlink/hostproto
internal/adapters/oci -> internal/adapters/jsontext
internal/adapters/oci -> internal/adapters/linux/cgroup
internal/adapters/oci -> internal/adapters/task/criruntime
internal/adapters/oci -> internal/workload/domain
internal/adapters/oci -> internal/workload/usecase
internal/adapters/records/dedicatedjournal -> internal/adapters/hostlink/hostproto
internal/adapters/records/dedicatedjournal -> internal/adapters/linux/cgroup
internal/adapters/records/dedicatedjournal -> internal/adapters/linux/files/fsguard
internal/adapters/records/dedicatedjournal -> internal/adapters/linux/files/privatedir
internal/adapters/records/dedicatedjournal -> internal/node/domain/hosts
internal/adapters/records/dedicatedjournal -> internal/node/usecase/recover
internal/adapters/records/placement -> internal/adapters/linux/files/fsguard
internal/adapters/records/placement -> internal/adapters/linux/files/privatedir
internal/adapters/records/placement -> internal/adapters/locking
internal/adapters/records/placement -> internal/adapters/oci
internal/adapters/records/placement -> internal/adapters/systemd
internal/adapters/roles/manager -> internal/adapters/bootstrap/launchsvc
internal/adapters/roles/manager -> internal/adapters/hostlink/grant
internal/adapters/roles/manager -> internal/adapters/hostlink/hostpool
internal/adapters/roles/manager -> internal/adapters/hostlink/hostproto
internal/adapters/roles/manager -> internal/adapters/linux/cgroup
internal/adapters/roles/manager -> internal/adapters/linux/files/fsguard
internal/adapters/roles/manager -> internal/adapters/linux/files/privatedir
internal/adapters/roles/manager -> internal/adapters/linux/process/supervisor
internal/adapters/roles/manager -> internal/adapters/logs/diag
internal/adapters/roles/manager -> internal/adapters/logs/diaglog
internal/adapters/roles/manager -> internal/adapters/logs/logbuf
internal/adapters/roles/manager -> internal/adapters/oci
internal/adapters/roles/manager -> internal/adapters/roles/rolerun
internal/adapters/roles/manager -> internal/adapters/settings/timing
internal/adapters/roles/manager -> internal/adapters/task/api
internal/adapters/roles/manager -> internal/adapters/task/criruntime
internal/adapters/roles/manager -> internal/node/domain/access
internal/adapters/roles/manager -> internal/node/domain/hosts
internal/adapters/roles/manager -> internal/node/domain/instance
internal/adapters/roles/manager -> internal/node/domain/routing
internal/adapters/roles/manager -> internal/node/state
internal/adapters/roles/manager -> internal/node/usecase/create
internal/adapters/roles/manager -> internal/node/usecase/invoke
internal/adapters/roles/manager -> internal/node/usecase/observe
internal/adapters/roles/manager -> internal/node/usecase/recover
internal/adapters/roles/manager -> internal/node/usecase/start
internal/adapters/roles/manager -> internal/node/usecase/stop
internal/adapters/roles/manager -> internal/placement/domain
internal/adapters/roles/manager -> internal/placement/usecase
internal/adapters/roles/rolerun -> internal/adapters/logs/diag
internal/adapters/roles/rolerun -> internal/adapters/logs/diaglog
internal/adapters/settings -> internal/adapters/hostlink/hostproto
internal/adapters/settings -> internal/adapters/logs/diag
internal/adapters/settings -> internal/adapters/settings/timing
internal/adapters/settings -> internal/node/domain/hosts
internal/adapters/settings -> internal/placement/domain
internal/adapters/task/api -> internal/adapters/oci
internal/adapters/task/criruntime -> internal/adapters/containerd
internal/adapters/task/criruntime -> internal/adapters/crio
internal/adapters/task/criruntime -> internal/adapters/task/criruntime/contract
internal/adapters/task/taskservice -> internal/adapters/linux/files/fsguard
internal/adapters/task/taskservice -> internal/adapters/linux/files/privatedir
internal/adapters/task/taskservice -> internal/adapters/linux/rootfs
internal/adapters/task/taskservice -> internal/adapters/linux/stdio
internal/adapters/task/taskservice -> internal/adapters/logs/diag
internal/adapters/task/taskservice -> internal/adapters/logs/diaglog
internal/adapters/task/taskservice -> internal/adapters/logs/logbuf
internal/adapters/task/taskservice -> internal/adapters/oci
internal/adapters/task/taskservice -> internal/adapters/records/placement
internal/adapters/task/taskservice -> internal/adapters/roles/rolerun
internal/adapters/task/taskservice -> internal/adapters/task/api
internal/adapters/task/taskservice -> internal/adapters/task/criruntime
internal/adapters/task/taskservice -> internal/version
internal/node/usecase/access -> internal/node/domain/access
internal/node/usecase/observe -> internal/node/domain/hosts
internal/node/usecase/recover -> internal/node/domain/hosts
internal/node/usecase/start -> internal/node/domain/instance
internal/placement/usecase -> internal/placement/domain
internal/wiring -> internal/adapters/bootstrap/launchsvc
internal/wiring -> internal/adapters/hostlink/hostpool
internal/wiring -> internal/adapters/hostlink/hostproto
internal/wiring -> internal/adapters/http
internal/wiring -> internal/adapters/linux/cgroup
internal/wiring -> internal/adapters/linux/egress
internal/wiring -> internal/adapters/linux/files/fsguard
internal/wiring -> internal/adapters/linux/files/privatedir
internal/wiring -> internal/adapters/linux/process/supervisor
internal/wiring -> internal/adapters/locking
internal/wiring -> internal/adapters/logs/diag
internal/wiring -> internal/adapters/logs/diaglog
internal/wiring -> internal/adapters/oci
internal/wiring -> internal/adapters/records/dedicatedjournal
internal/wiring -> internal/adapters/records/placement
internal/wiring -> internal/adapters/roles/manager
internal/wiring -> internal/adapters/roles/rolerun
internal/wiring -> internal/adapters/settings
internal/wiring -> internal/adapters/settings/timing
internal/wiring -> internal/adapters/task/api
internal/wiring -> internal/adapters/task/criruntime
internal/wiring -> internal/adapters/task/taskservice
internal/wiring -> internal/placement/domain
internal/wiring -> internal/placement/usecase
internal/workload/usecase -> internal/workload/domain
ALLOWED
)

# Type aliases from one product package to another's type: such an alias
# re-exports the type, so a package may use it without importing its owner.
# Each must be listed here ("package.Name = package.Type").
aliases_allowed=$(cat <<'ALIASES'
internal/adapters/http.FrontIdentity = internal/adapters/roles/rolerun.Identity
internal/adapters/roles/manager.FrontIdentity = internal/adapters/roles/rolerun.Identity
internal/adapters/roles/manager.JSONMessage = internal/adapters/task/api.Message
internal/adapters/roles/manager.hostUsage = internal/node/state.ReservationUsage
internal/adapters/roles/manager.invokeCorrelation = internal/node/state.InvokeCorrelation
internal/adapters/roles/manager.taskEndWant = internal/node/domain/instance.EndMode
internal/adapters/roles/manager.taskSettle = internal/node/domain/instance.Settlement
internal/adapters/task/criruntime.Container = internal/adapters/task/criruntime/contract.Container
internal/adapters/task/criruntime.EndedRuns = internal/adapters/crio.EndedRuns
internal/adapters/task/criruntime.ExitMarkers = internal/adapters/crio.ExitMarkers
internal/adapters/task/criruntime.ExitNotices = internal/adapters/task/criruntime/contract.ExitNotices
internal/adapters/task/criruntime.Limits = internal/adapters/task/criruntime/contract.Limits
internal/adapters/task/criruntime.NoExitNotices = internal/adapters/containerd.NoExitNotices
internal/adapters/task/criruntime.Pod = internal/adapters/task/criruntime/contract.Pod
internal/adapters/task/criruntime.RepeatedExit = internal/adapters/crio.RepeatedExit
internal/wiring.configFile = internal/adapters/settings.File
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
if [ -n "$layer_violations" ]; then
	echo "$layer_violations" >&2
	failed=1
fi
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
