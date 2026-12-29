#!/bin/sh
# Installs what `make` built in bin/ and the files in deploy/ on a single node, for the containerd
# of k3s (the default) or for CRI-O (--cri-o, under k3s or another Kubernetes).
# Run as root after `make`; it never builds, and it never overwrites an existing policy.
#
#   sh deploy/install.sh                   one Gateway per range of Pods, placed by the Manager (the default)
#   sh deploy/install.sh --gateway         the same, named explicitly (kept for older instructions)
#   sh deploy/install.sh --single-manager  one Manager that runs every Host itself
#   --cri-o, added to any of these         for CRI-O; the container runtime is never guessed
#
# Either way it restarts runv8-manager and the Gateways (and, in the default layout, the
# Manager of dedicated Pods, runv8-dedicated). The restart ends every runv8 sandbox on the
# node; kubelet recreates their Pods. It does not restart k3s or CRI-O. Once it has installed
# the files and reloaded systemd, it ends by saying to restart the runtime's service (sudo
# systemctl restart k3s; with --cri-o, crio) unless the running service already has
# RUNV8_PLACEMENT=1 in its environment (in the default layout; does not have it with
# --single-manager) and started after the runtime's runv8 drop-in was written. That no restart
# is needed is said only by a run that succeeded; one that stops earlier says neither.
#
# With --cri-o it needs CRI-O 1.36.8 or later (of 1.37, 1.37.3 or later). Without /usr/local/bin/k3s
# it does not touch the cluster and says how to apply the RuntimeClasses.
set -eu
cd "$(dirname "$0")/.."
K3S=/usr/local/bin/k3s
K3S_CONTAINERD=/var/lib/rancher/k3s/agent/etc/containerd
K3S_UNIT_DROPIN=/etc/systemd/system/k3s.service.d/60-runv8-placement.conf
CRIO_DROPIN=/etc/crio/crio.conf.d/60-runv8.conf
CRIO_UNIT_DROPINS=/etc/systemd/system/crio.service.d

usage() {
	echo "usage: install.sh [--gateway | --single-manager] [--cri-o]" >&2
	exit 2
}
mode= runtime=containerd
for arg; do
	case "$arg" in
	--gateway) [ -z "$mode" ] || usage; mode=gateway ;;
	--single-manager) [ -z "$mode" ] || usage; mode=single ;;
	--cri-o) [ "$runtime" = containerd ] || usage; runtime=cri-o ;;
	'') [ "$#" = 1 ] || usage ;;
	*) usage ;;
	esac
done
mode=${mode:-gateway}

# What the chosen runtime needs: the drop-in that names the handlers, the drop-in of the
# runtime's own unit, and the names the last line uses.
case "$runtime" in
containerd)
	[ -x "$K3S" ] || {
		echo "install.sh: $K3S is missing; without --cri-o this installs for the containerd of k3s. Nothing installed." >&2
		exit 1
	}
	runtime_name=k3s runtime_unit=k3s restart_effect=
	dropin=$K3S_CONTAINERD/config-v3.toml.d/runv8.toml dropin_source=deploy/containerd-runv8.toml
	unit_dropin=$K3S_UNIT_DROPIN
	;;
cri-o)
	systemctl cat crio.service >/dev/null 2>&1 || {
		echo "install.sh: systemd knows no crio.service; --cri-o is for a node with CRI-O. Nothing installed." >&2
		exit 1
	}
	# The executable of the service (sudo's PATH may have another one, or none), as its unit files
	# say now: this script reloads them below in any case.
	systemctl daemon-reload
	crio=$(systemctl show crio.service -p ExecStart --value | sed -n '1s/^{ path=\(\/[^ ;]*\) .*/\1/p')
	crio_version=
	[ -z "$crio" ] || crio_version=$("$crio" --version 2>/dev/null | sed -n '1s/^crio version \([0-9][0-9]*\.[0-9][0-9]*\.[0-9][0-9]*\).*/\1/p')
	case "$crio_version" in
	'')
		echo "install.sh: the version of CRI-O could not be read (${crio:-the executable of crio.service} --version); runv8 needs 1.36.8 or later (of 1.37, 1.37.3 or later). Nothing installed." >&2
		exit 1
		;;
	0.* | 1.[0-9].* | 1.[12][0-9].* | 1.3[0-5].* | 1.36.[0-7] | 1.37.[0-2])
		echo "install.sh: CRI-O $crio_version is too old: runv8 needs 1.36.8 or later (of 1.37, 1.37.3 or later). With an older one a restart of a runv8 service leaves Pods that cannot be deleted, and CRI-O crashes at its next start. Nothing installed." >&2
		exit 1
		;;
	esac
	runtime_name=CRI-O runtime_unit=crio restart_effect=" (running Pods keep running)"
	dropin=$CRIO_DROPIN dropin_source=deploy/crio-runv8.conf
	unit_dropin=$CRIO_UNIT_DROPINS/60-runv8-placement.conf
	;;
esac

# Refuse binaries older than the sources: this script does not build (run `make` first).
for b in runv8-manager runv8-host containerd-shim-runv8-v2 runv8-image; do
	[ -f "bin/$b" ] || { echo "install.sh: bin/$b is missing; run make first" >&2; exit 1; }
	newer=$(find cmd internal host go.mod go.sum -type f \( -name '*.go' -o -name '*.rs' -o -name '*.js' -o -name 'go.mod' -o -name 'go.sum' -o -name 'Cargo.toml' -o -name 'Cargo.lock' \) -not -path '*/target/*' -newer "bin/$b" -print -quit 2>/dev/null)
	[ -z "$newer" ] || { echo "install.sh: bin/$b is older than $newer; run make first" >&2; exit 1; }
done

# An existing policy must be one the new Manager accepts, and the new binary is asked once, here, before anything
# is changed: a Manager that refuses its policy would leave every service down. Nothing is rewritten for the
# operator (a value that no longer exists cannot be mapped to another without changing what Pods share), so a
# policy that is not accepted stops the install and the Manager's own reason is shown. A policy that cannot be
# read, or a dangling link, counts as not accepted.
policy=/etc/runv8/policy.json
if [ -e "$policy" ] || [ -L "$policy" ]; then
	if ! check_out=$(bin/runv8-manager --check-policy="$policy" 2>&1); then
		echo "install.sh: $policy is not accepted by this release; nothing installed." >&2
		echo "  $check_out" >&2
		echo "  Fix the file (deploy/README.md describes it) and run install.sh again." >&2
		exit 1
	fi
fi

# The account the Hosts of dedicated Pods run as: a systemd unit that runs as a user needs the user to
# exist. Its uid and gid are the ones of --dedicated-host-user (deploy/runv8-dedicated.service, deploy/single/runv8-manager.service). Created when absent, kept
# when it is already this account, refused when the name or the numbers belong to something else; checked
# before anything is stopped or replaced. A group of this name and gid without the user is what an earlier
# run left when it stopped between the two steps: only the user is made then.
host_uid=61001 host_name=runv8-host
host_refuse() { echo "install.sh: the name $host_name or the uid/gid $host_uid belongs to another account; nothing installed" >&2; exit 1; }
if id -u "$host_name" >/dev/null 2>&1; then
	[ "$(id -u "$host_name")" = "$host_uid" ] && [ "$(id -g "$host_name")" = "$host_uid" ] || host_refuse
else
	getent passwd "$host_uid" >/dev/null && host_refuse
	if getent group "$host_name" >/dev/null; then
		[ "$(getent group "$host_name" | cut -d: -f3)" = "$host_uid" ] || host_refuse
	else
		getent group "$host_uid" >/dev/null && host_refuse
		groupadd --system -g "$host_uid" "$host_name"
	fi
	useradd --system --no-create-home --shell /sbin/nologin -u "$host_uid" -g "$host_uid" "$host_name"
fi

# Stop the running Manager and Gateways before their binaries are replaced; if one does not stop,
# install nothing (a new launcher must not meet an old Manager). A first install has none to stop.
if systemctl cat runv8-manager.service >/dev/null 2>&1; then
	systemctl stop runv8-manager.service || { echo "install.sh: runv8-manager.service did not stop; nothing installed" >&2; exit 1; }
fi
if systemctl cat runv8-dedicated.service >/dev/null 2>&1; then
	systemctl stop runv8-dedicated.service || { echo "install.sh: runv8-dedicated.service did not stop; nothing installed" >&2; exit 1; }
fi
for unit in $(systemctl list-units --all --plain --no-legend 'runv8-gw@*.service' 2>/dev/null | awk '{print $1}'); do
	systemctl stop "$unit" || { echo "install.sh: $unit did not stop; nothing installed" >&2; exit 1; }
done
for b in runv8-manager runv8-host runv8-image; do
	install -m 0755 "bin/$b" "/usr/local/bin/$b.new"
	mv -f "/usr/local/bin/$b.new" "/usr/local/bin/$b"
done
# The launcher of each handler (RuntimeClass): the same binary under the handler's name, which is
# how it learns the handler. runv8-shared takes a share of a Host as far as the policy's group_by
# allows; runv8-dedicated gets a Host of its own. There is no plain runv8 handler, so a launcher
# of that name that an earlier install left is removed.
for handler in shared dedicated; do
	install -m 0755 bin/containerd-shim-runv8-v2 "/usr/local/bin/containerd-shim-runv8-$handler-v2.new"
	mv -f "/usr/local/bin/containerd-shim-runv8-$handler-v2.new" "/usr/local/bin/containerd-shim-runv8-$handler-v2"
done
rm -f /usr/local/bin/containerd-shim-runv8-v2
install -d -m 0755 /usr/local/libexec/runv8
install -d -m 0755 /etc/runv8
# Keep an existing policy (it holds the operator's mode); install the default only when none exists.
[ -e /etc/runv8/policy.json ] || install -m 0600 deploy/policy.json /etc/runv8/policy.json
# The start of ExecStart= in the units of both layouts that run Hosts.
install -m 0755 deploy/runv8-delegate-memory /usr/local/libexec/runv8/runv8-delegate-memory
case "$mode" in
gateway)
	install -m 0755 deploy/runv8-manager-prestart /usr/local/libexec/runv8/runv8-manager-prestart
	install -m 0755 deploy/runv8-gateway-prestart /usr/local/libexec/runv8/runv8-gateway-prestart
	install -m 0644 deploy/runv8-manager.service /etc/systemd/system/runv8-manager.service
	install -m 0644 deploy/runv8-gw@.service /etc/systemd/system/runv8-gw@.service
	# The Manager that serves dedicated Pods: the launcher sends that handler to it, not to a Gateway.
	install -m 0755 deploy/runv8-dedicated-prestart /usr/local/libexec/runv8/runv8-dedicated-prestart
	install -m 0644 deploy/runv8-dedicated.service /etc/systemd/system/runv8-dedicated.service
	# The runtime starts the launcher, so the runtime's own environment says the layout.
	install -d -m 0755 "${unit_dropin%/*}"
	install -T -m 0644 deploy/runv8-placement.conf "$unit_dropin"
	;;
single)
	install -m 0755 deploy/single/runv8-manager-prestart /usr/local/libexec/runv8/runv8-manager-prestart
	install -m 0644 deploy/single/runv8-manager.service /etc/systemd/system/runv8-manager.service
	# Files of the Gateway layout would send the launcher to a placement Manager that is not there.
	systemctl disable runv8-dedicated.service >/dev/null 2>&1 || true
	rm -f /usr/local/libexec/runv8/runv8-gateway-prestart /etc/systemd/system/runv8-gw@.service "$unit_dropin" \
		/usr/local/libexec/runv8/runv8-dedicated-prestart /etc/systemd/system/runv8-dedicated.service
	;;
esac

# The files of the chosen runtime, and none of the other's. On CRI-O each installed unit gets a
# drop-in that names CRI-O's directories.
units="runv8-manager.service runv8-dedicated.service runv8-gw@.service"
remove_unit_dropin() {
	[ ! -e "/etc/systemd/system/$1.d/60-runv8-cri-o.conf" ] || {
		rm -f "/etc/systemd/system/$1.d/60-runv8-cri-o.conf"
		rmdir "/etc/systemd/system/$1.d" 2>/dev/null || true
	}
}
case "$runtime" in
containerd)
	rm -f "$CRIO_DROPIN" "$CRIO_UNIT_DROPINS/60-runv8-placement.conf"
	for u in $units; do remove_unit_dropin "$u"; done
	;;
cri-o)
	rm -f "$K3S_CONTAINERD/config-v3.toml.d/runv8.toml" "$K3S_UNIT_DROPIN"
	for u in $units; do
		if [ -e "/etc/systemd/system/$u" ]; then
			install -d -m 0755 "/etc/systemd/system/$u.d"
			install -T -m 0644 deploy/runv8-cri-o.conf "/etc/systemd/system/$u.d/60-runv8-cri-o.conf"
		else
			remove_unit_dropin "$u"
		fi
	done
	;;
esac
install -d -m 0755 "${dropin%/*}"
# A runtime drop-in that is already as this would install it is left alone, so that its modification
# time says since when the runtime must have started to have read it. Anything else in its place (a link,
# a FIFO, another owner or mode, other contents) is replaced.
dropin_kept=yes
[ -f "$dropin" ] && [ ! -L "$dropin" ] && [ "$(stat -c '%u:%g %a' "$dropin")" = "0:0 644" ] &&
	cmp -s "$dropin_source" "$dropin" || {
	dropin_kept=no
	install -T -m 0644 "$dropin_source" "$dropin"
}
restorecon -R /usr/local/bin /usr/local/libexec/runv8 /etc/runv8 /etc/systemd/system/runv8-manager.service /etc/systemd/system/runv8-gw@.service /etc/systemd/system/runv8-dedicated.service /etc/systemd/system/k3s.service.d 2>/dev/null || true
[ "$runtime" != cri-o ] ||
	restorecon -R "$dropin" "$CRIO_UNIT_DROPINS" /etc/systemd/system/runv8-*.service.d 2>/dev/null || true
systemctl daemon-reload

# Whether the running runtime (k3s, or CRI-O) has what the two runv8 drop-ins say, judged from what is
# there now, so that every run gets the same answer. The unit drop-in sets one thing, RUNV8_PLACEMENT=1:
# the environment of the runtime's process has it in the Gateway layout and not with --single-manager.
# The runtime reads its other drop-in when it starts, so it must have started after that file was written
# (the same second does not tell, and neither do the times when this run wrote it). What cannot be told
# counts as no.
runtime_has_read_them() {
	[ "$dropin_kept" = yes ] || return 1
	shown=$(TZ=UTC LC_ALL=C systemctl show "$runtime_unit.service" -p ActiveState -p ExecMainStartTimestamp -p MainPID) || return 1
	[ "$(printf '%s\n' "$shown" | sed -n 's/^ActiveState=//p')" = active ] || return 1
	pid=$(printf '%s\n' "$shown" | sed -n 's/^MainPID=//p')
	# CRI-O must run the executable whose version was read above, not one it has replaced since.
	[ "$runtime" != cri-o ] || [ "/proc/$pid/exe" -ef "$crio" ] || return 1
	# Read once, one variable a line, and only the answer comes back: whatever else is in it must not reach
	# this shell, or a trace of it. The last line says that all of it was read; an environment that is empty
	# or could not be read to its end matches no layout.
	has=$({ tr '\0\n' '\n ' 2>/dev/null <"/proc/$pid/environ" && echo end; } | awk '
		$0 == "RUNV8_PLACEMENT=1" { found = 1 }
		{ last = $0 }
		END { if (NR > 1 && last == "end") print found ? "gateway" : "single" }') || return 1
	[ "$has" = "$mode" ] || return 1
	started=$(printf '%s\n' "$shown" | sed -n 's/^ExecMainStartTimestamp=//p')
	[ -n "$started" ] && started=$(date -d "$started" +%s) &&
		written=$(stat -c %Y "$dropin") && [ "$written" -lt "$started" ]
}
# The last thing said, however the script ends from here on (before here the drop-ins or what systemd has
# loaded may be incomplete, and a restart then would not be enough). That no restart is needed is said
# only when nothing failed, so that it does not follow the reason of a failure.
restart_notice() {
	status=$?
	if runtime_has_read_them; then
		[ "$status" != 0 ] || echo "install.sh: $runtime_name does not need a restart: it is running with these runv8 drop-ins"
	else
		echo "install.sh: restart $runtime_name, which has not been seen running with these runv8 drop-ins: sudo systemctl restart $runtime_unit$restart_effect"
	fi
}
trap restart_notice EXIT

# Starting the shared Pods' Manager (first), applying the RuntimeClasses and starting the Manager of
# dedicated Pods are each tried whatever happens to the others: a failure of one (the API of k3s not
# being up yet, for example) must not leave a Manager stopped that could run. What failed is said
# once all of them have been tried.
enable_and_start() {
	enabled=0
	systemctl enable "$1" || enabled=1
	systemctl start "$1" && return "$enabled"
}
manager=ok classes=ok dedicated=ok
enable_and_start runv8-manager.service || manager=failed
if [ -x "$K3S" ]; then
	"$K3S" kubectl apply -f deploy/runtimeclass.yaml --request-timeout=30s || classes=failed
fi
if [ "$mode" = gateway ]; then
	enable_and_start runv8-dedicated.service || dedicated=failed
fi
[ "$manager" = ok ] ||
	echo "install.sh: installed, but enabling or starting runv8-manager.service failed, and the Pods it serves are refused while it is not running (see systemctl's error above and journalctl -u runv8-manager); then run install.sh again" >&2
[ "$classes" = ok ] ||
	echo "install.sh: installed, but the RuntimeClasses could not be applied (kubectl's error is above); when the API of k3s answers, run install.sh again" >&2
[ "$dedicated" = ok ] ||
	echo "install.sh: installed, but enabling or starting runv8-dedicated.service failed, and dedicated Pods are refused while it is not running (see systemctl's error above and journalctl -u runv8-dedicated); then run install.sh again" >&2
[ "$manager $classes $dedicated" = "ok ok ok" ] || exit 1
# Without k3s on this node the cluster is left to its administrator.
if [ ! -x "$K3S" ]; then
	echo "install.sh: installed; $K3S is not on this node, so apply the RuntimeClasses once, where an administrator's kubectl works: kubectl apply -f deploy/runtimeclass.yaml"
	exit 0
fi
# The RuntimeClass runv8 of an earlier install names a handler the containerd drop-in no longer has. It is
# handled last, only when everything above succeeded, so that a failure here leaves nothing stopped: run
# install.sh again. Only one whose handler is still runv8 is removed (an alias an administrator made, another
# handler, stays). It is read once, with its UID, and deleted with that UID as a precondition, so a class that
# was replaced in between is left alone. Any failure other than "not found" ends the script with that said, and
# each request has a 30 s limit (kubectl has none by default).
old_class=runv8
old=$("$K3S" kubectl get runtimeclass "$old_class" --ignore-not-found --request-timeout=30s -o jsonpath='{.metadata.uid} {.handler}') || {
	echo "install.sh: installed and running, but the RuntimeClass $old_class of an earlier install could not be read; run install.sh again" >&2
	exit 1
}
if [ "${old#* }" = "$old_class" ]; then
	delete_status=0
	delete_out=$(printf '{"kind":"DeleteOptions","apiVersion":"v1","preconditions":{"uid":"%s"}}' "${old% *}" |
		"$K3S" kubectl delete --raw "/apis/node.k8s.io/v1/runtimeclasses/$old_class" -f - --request-timeout=30s 2>&1) || delete_status=$?
	if [ "$delete_status" != 0 ]; then
		case "$delete_out" in
		*NotFound*) ;;
		*Conflict*) echo "install.sh: the RuntimeClass $old_class was replaced while it was being removed; it was left alone" >&2 ;;
		*) echo "install.sh: installed and running, but the RuntimeClass $old_class of an earlier install could not be removed ($delete_out); run install.sh again" >&2; exit 1 ;;
		esac
	fi
fi
