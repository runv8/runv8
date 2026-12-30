# CRI-O, under k3s or another Kubernetes: read by deploy/install.sh with --cri-o, which says what a file
# like this defines.
runtime_name=CRI-O runtime_unit=crio restart_effect=" (running Pods keep running)"
dropin=$CRIO_DROPIN dropin_source=deploy/crio-runv8.conf unit_dropin=$CRIO_UNIT_DROPIN
unit_source=deploy/runv8-cri-o.conf
above=/etc/crio

# check_crio <which CRI-O it is> <its executable>: a version before a release (1.36.8-dev) does not say
# what is in it, and is not taken.
check_crio() {
	crio_says=$([ -n "$2" ] && "$2" --version 2>/dev/null) || crio_says=
	crio_version=$(printf '%s\n' "$crio_says" | sed -n '1s/^crio version \([0-9][0-9]*\.[0-9][0-9]*\.[0-9][0-9]*\)\(+[0-9A-Za-z-][0-9A-Za-z-]*\(\.[0-9A-Za-z-][0-9A-Za-z-]*\)*\)\{0,1\}$/\1/p')
	case "$crio_version" in
	'' | 0[0-9]* | *.0[0-9]*)
		refuse "$1 does not say a released version (${2:-the executable of crio.service} --version: $(printf '%s\n' "${crio_says:-no answer}" | sed -n 1p)); runv8 needs 1.36.8 or later (of 1.37, 1.37.3 or later)"
		;;
	0.* | 1.[0-9].* | 1.[12][0-9].* | 1.3[0-5].* | 1.36.[0-7] | 1.37.[0-2])
		refuse "$1 is $crio_version, which is too old: runv8 needs 1.36.8 or later (of 1.37, 1.37.3 or later). With an older one a restart of a runv8 service leaves Pods that cannot be deleted, and CRI-O crashes at its next start"
		;;
	esac
}

# The CRI-O that starts next: the executable that crio.service names with its drop-ins as they are now (sudo's
# PATH may have another one, or none). What an administrator has written for the units of runv8 is not looked at.
runtime_dropins() {
	crio=$(systemctl show crio.service -p ExecStart --value) || refuse "systemd did not show crio.service"
	case "$crio" in
	*" ; argv[]="*" ; argv[]="*) crio= ;; # a name that could end at either
	"{ path=/"*" ; argv[]="*) crio=${crio#"{ path="} crio=${crio%%" ; argv[]="*} ;;
	*) crio= ;;
	esac
	[ -z "$crio" ] || outside_run "$crio"
	check_crio "the installed CRI-O" "$crio"
}

# look_at_crio: sets crio_now to whether CRI-O runs, and since which start.
look_at_crio() {
	look crio.service
	crio_now="$active $pid $run"
}

runtime_unchanged() {
	look_at_crio
	[ "$crio_now" = "$crio_was" ] || refuse "CRI-O was started or stopped meanwhile; run install.sh again"
}

# Last in the file: see install.sh.
runtime_ready() {
	systemctl cat crio.service >/dev/null 2>&1 || refuse "systemd knows no crio.service; --cri-o is for a node with CRI-O"
	runtime_dropins
	# One that has been replaced on disk since it started still runs as it was.
	look_at_crio
	crio_was=$crio_now
	if is_running; then
		check_crio "the running CRI-O (restart it if a newer one is installed)" "/proc/$pid/exe"
	else
		has_stopped || refuse "crio.service is starting or stopping; run install.sh again when it runs or has stopped"
	fi
}
