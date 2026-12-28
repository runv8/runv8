#!/bin/sh
# Installs what `make` built in bin/ and the files in deploy/ on a single-node k3s host.
# Run as root after `make`; it never builds, and it never overwrites an existing policy.
#
#   sh deploy/install.sh                   one Gateway per range of Pods, placed by the Manager (the default)
#   sh deploy/install.sh --gateway         the same, named explicitly (kept for older instructions)
#   sh deploy/install.sh --single-manager  one Manager that runs every Host itself
#
# Either way it restarts runv8-manager and the Gateways (and, in the default layout, the
# Manager of dedicated Pods, runv8-dedicated). The restart ends every runv8 sandbox on the
# node; kubelet recreates their Pods. It does not restart k3s. Once it has installed the files
# and reloaded systemd, it ends by saying to restart k3s (sudo systemctl restart k3s) unless the
# running k3s already has RUNV8_PLACEMENT=1 in its environment (in the default layout; does not
# have it with --single-manager) and started after the containerd drop-in was written. That no
# restart is needed is said only by a run that succeeded; one that stops earlier says neither.
set -eu
cd "$(dirname "$0")/.."
K3S_CONTAINERD=/var/lib/rancher/k3s/agent/etc/containerd
K3S_UNIT_DROPIN=/etc/systemd/system/k3s.service.d/60-runv8-placement.conf

mode=gateway
case "${1:-}" in
'' | --gateway) ;;
--single-manager) mode=single ;;
*) echo "usage: install.sh [--gateway | --single-manager]" >&2; exit 2 ;;
esac
[ "$#" -le 1 ] || { echo "usage: install.sh [--gateway | --single-manager]" >&2; exit 2; }

# Refuse binaries older than the sources: this script does not build (run `make` first).
for b in runv8-manager runv8-host containerd-shim-runv8-v2 runv8-image; do
	[ -f "bin/$b" ] || { echo "install.sh: bin/$b is missing; run make first" >&2; exit 1; }
	newer=$(find cmd internal host go.mod go.sum -type f \( -name '*.go' -o -name '*.rs' -o -name 'go.mod' -o -name 'go.sum' -o -name 'Cargo.toml' -o -name 'Cargo.lock' \) -not -path '*/target/*' -newer "bin/$b" -print -quit 2>/dev/null)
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
	install -d -m 0755 /etc/systemd/system/k3s.service.d
	install -T -m 0644 deploy/k3s-runv8-placement.conf "$K3S_UNIT_DROPIN"
	;;
single)
	install -m 0755 deploy/single/runv8-manager-prestart /usr/local/libexec/runv8/runv8-manager-prestart
	install -m 0644 deploy/single/runv8-manager.service /etc/systemd/system/runv8-manager.service
	# Files of the Gateway layout would send the launcher to a placement Manager that is not there.
	systemctl disable runv8-dedicated.service >/dev/null 2>&1 || true
	rm -f /usr/local/libexec/runv8/runv8-gateway-prestart /etc/systemd/system/runv8-gw@.service "$K3S_UNIT_DROPIN" \
		/usr/local/libexec/runv8/runv8-dedicated-prestart /etc/systemd/system/runv8-dedicated.service
	;;
esac
install -d -m 0755 "$K3S_CONTAINERD/config-v3.toml.d"
# A containerd drop-in that is already as this would install it is left alone, so that its modification
# time says since when k3s must have started to have read it. Anything else in its place (a link, a FIFO,
# another owner or mode, other contents) is replaced.
dropin=$K3S_CONTAINERD/config-v3.toml.d/runv8.toml
dropin_kept=yes
[ -f "$dropin" ] && [ ! -L "$dropin" ] && [ "$(stat -c '%u:%g %a' "$dropin")" = "0:0 644" ] &&
	cmp -s deploy/containerd-runv8.toml "$dropin" || {
	dropin_kept=no
	install -T -m 0644 deploy/containerd-runv8.toml "$dropin"
}
restorecon -R /usr/local/bin /usr/local/libexec/runv8 /etc/runv8 /etc/systemd/system/runv8-manager.service /etc/systemd/system/runv8-gw@.service /etc/systemd/system/runv8-dedicated.service /etc/systemd/system/k3s.service.d 2>/dev/null || true
systemctl daemon-reload

# Whether the running k3s has what the two runv8 drop-ins say, judged from what is there now, so that
# every run gets the same answer. The unit drop-in sets one thing, RUNV8_PLACEMENT=1: the environment of
# the k3s process has it in the Gateway layout and not with --single-manager. containerd reads its drop-in
# when k3s starts it, so k3s must have started after that file was written (the same second does not
# tell, and neither do the times when this run wrote it). What cannot be told counts as no.
k3s_has_read_them() {
	[ "$dropin_kept" = yes ] || return 1
	shown=$(TZ=UTC LC_ALL=C systemctl show k3s.service -p ActiveState -p ExecMainStartTimestamp -p MainPID) || return 1
	[ "$(printf '%s\n' "$shown" | sed -n 's/^ActiveState=//p')" = active ] || return 1
	pid=$(printf '%s\n' "$shown" | sed -n 's/^MainPID=//p')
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
k3s_notice() {
	status=$?
	if k3s_has_read_them; then
		[ "$status" != 0 ] || echo "install.sh: k3s does not need a restart: it is running with these runv8 drop-ins"
	else
		echo "install.sh: restart k3s, which has not been seen running with these runv8 drop-ins: sudo systemctl restart k3s"
	fi
}
trap k3s_notice EXIT

# Starting the shared Pods' Manager (first), applying the RuntimeClasses and starting the Manager of
# dedicated Pods are each tried whatever happens to the others: a failure of one (the API of k3s not
# being up yet, for example) must not leave a Manager stopped that could run. What failed is said
# once all of them have been tried.
manager=ok classes=ok dedicated=ok
{ systemctl enable runv8-manager.service && systemctl start runv8-manager.service; } || manager=failed
/usr/local/bin/k3s kubectl apply -f deploy/runtimeclass.yaml --request-timeout=30s || classes=failed
if [ "$mode" = gateway ]; then
	{ systemctl enable runv8-dedicated.service && systemctl start runv8-dedicated.service; } || dedicated=failed
fi
[ "$manager" = ok ] ||
	echo "install.sh: installed, but enabling or starting runv8-manager.service failed, and the Pods it serves are refused while it is not running (see systemctl's error above and journalctl -u runv8-manager); then run install.sh again" >&2
[ "$classes" = ok ] ||
	echo "install.sh: installed, but the RuntimeClasses could not be applied (kubectl's error is above); when the API of k3s answers, run install.sh again" >&2
[ "$dedicated" = ok ] ||
	echo "install.sh: installed, but enabling or starting runv8-dedicated.service failed, and dedicated Pods are refused while it is not running (see systemctl's error above and journalctl -u runv8-dedicated); then run install.sh again" >&2
[ "$manager $classes $dedicated" = "ok ok ok" ] || exit 1
# The RuntimeClass runv8 of an earlier install names a handler the containerd drop-in no longer has. It is
# handled last, only when everything above succeeded, so that a failure here leaves nothing stopped: run
# install.sh again. Only one whose handler is still runv8 is removed (an alias an administrator made, another
# handler, stays). It is read once, with its UID, and deleted with that UID as a precondition, so a class that
# was replaced in between is left alone. Any failure other than "not found" ends the script with that said, and
# each request has a 30 s limit (kubectl has none by default).
old_class=runv8
old=$(/usr/local/bin/k3s kubectl get runtimeclass "$old_class" --ignore-not-found --request-timeout=30s -o jsonpath='{.metadata.uid} {.handler}') || {
	echo "install.sh: installed and running, but the RuntimeClass $old_class of an earlier install could not be read; run install.sh again" >&2
	exit 1
}
if [ "${old#* }" = "$old_class" ]; then
	delete_status=0
	delete_out=$(printf '{"kind":"DeleteOptions","apiVersion":"v1","preconditions":{"uid":"%s"}}' "${old% *}" |
		/usr/local/bin/k3s kubectl delete --raw "/apis/node.k8s.io/v1/runtimeclasses/$old_class" -f - --request-timeout=30s 2>&1) || delete_status=$?
	if [ "$delete_status" != 0 ]; then
		case "$delete_out" in
		*NotFound*) ;;
		*Conflict*) echo "install.sh: the RuntimeClass $old_class was replaced while it was being removed; it was left alone" >&2 ;;
		*) echo "install.sh: installed and running, but the RuntimeClass $old_class of an earlier install could not be removed ($delete_out); run install.sh again" >&2; exit 1 ;;
		esac
	fi
fi
