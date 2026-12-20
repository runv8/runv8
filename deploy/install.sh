#!/bin/sh
# Installs what `make` built in bin/ and the files in deploy/ on a single-node k3s host.
# Run as root after `make`; it never builds, and it never overwrites an existing policy.
#
#   sh deploy/install.sh                   one Gateway per range of Pods, placed by the Manager (the default)
#   sh deploy/install.sh --gateway         the same, named explicitly (kept for older instructions)
#   sh deploy/install.sh --single-manager  one Manager that runs every Host itself
#
# Either way it restarts runv8-manager and the Gateways (and, in the default layout, the
# Manager of dedicated Pods, runv8-dedicated); restart k3s yourself when the
# containerd drop-in or k3s's runv8 drop-in is new or changed. The restart ends every runv8
# sandbox on the node; kubelet recreates their Pods.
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
	install -m 0644 deploy/k3s-runv8-placement.conf "$K3S_UNIT_DROPIN"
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
install -m 0644 deploy/containerd-runv8.toml "$K3S_CONTAINERD/config-v3.toml.d/runv8.toml"
restorecon -R /usr/local/bin /usr/local/libexec/runv8 /etc/runv8 /etc/systemd/system/runv8-manager.service /etc/systemd/system/runv8-gw@.service /etc/systemd/system/runv8-dedicated.service /etc/systemd/system/k3s.service.d 2>/dev/null || true
systemctl daemon-reload
# The shared Pods' Manager and the RuntimeClasses come first: a failure of the Manager of
# dedicated Pods must not leave the shared handler without its Manager.
systemctl enable runv8-manager.service
systemctl start runv8-manager.service
/usr/local/bin/k3s kubectl apply -f deploy/runtimeclass.yaml
if [ "$mode" = gateway ]; then
	if ! { systemctl enable runv8-dedicated.service && systemctl start runv8-dedicated.service; }; then
		echo "install.sh: runv8-dedicated.service did not start; the shared handler is installed and running, dedicated Pods will be refused until it does (journalctl -u runv8-dedicated)" >&2
		exit 1
	fi
fi
# The RuntimeClass runv8 of an earlier install names a handler the containerd drop-in no longer has. It is
# handled last, after every service is running, so that a failure here leaves nothing stopped: run install.sh
# again. Only one whose handler is still runv8 is removed (an alias an administrator made, another handler,
# stays). It is read once, with its UID, and deleted with that UID as a precondition, so a class that was
# replaced in between is left alone. Any failure other than "not found" ends the script with that said, and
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
