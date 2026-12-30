# The containerd of k3s: read by deploy/install.sh without --cri-o, which says what a file like this defines.
runtime_name=k3s runtime_unit=k3s restart_effect=
dropin=$K3S_DROPIN dropin_source=deploy/containerd-runv8.toml unit_dropin=$K3S_UNIT_DROPIN
unit_source=
above="/var/lib/rancher /var/lib/rancher/k3s /var/lib/rancher/k3s/agent /var/lib/rancher/k3s/agent/etc /var/lib/rancher/k3s/agent/etc/containerd"

# An administrator's drop-in that names the directories of CRI-O would win over the units of the
# containerd install, and its Pods would not start. The drop-ins of this script are replaced. Each
# assignment of an Environment= line is looked at as systemd takes it, quotes included (not a continued line,
# an escape, or the file of an EnvironmentFile=).
runtime_dropins() { runv8_drop_ins names_no_other_directory; }
names_no_other_directory() {
	case "$1" in *.service.d) return 0 ;; esac # the directory of a Gateway's
	case " $cri_o_dropins " in *" $1 "*) return 0 ;; esac
	[ ! "$1" -ef /dev/null ] || return 0 # turned off
	[ -f "$1" ] || refuse "$1 is not a file that can be read"
	verdict=0
	awk '
		# Whether every directory of the list is one the Manager takes for this variable (it takes no
		# colon for stdio, and no colon or backslash for rootfs) and is in those of k3s.
		function of_k3s(name, list,   n, i, dirs) {
			n = split(list, dirs, ",")
			for (i = 1; i <= n; i++) {
				if (dirs[i] !~ /^\/(run|var\/lib\/rancher)\/k3s(\/[^\/]+)+$/ || dirs[i] ~ /\/\.\.?(\/|$)/) return 0
				if (name ~ /STDIO/ && dirs[i] ~ /:/ || name ~ /ROOTFS/ && dirs[i] ~ /[\\:]/) return 0
			}
			return n > 0
		}
		function assignment(word,   at, name, value) {
			at = index(word, "=")
			name = substr(word, 1, at - 1)
			value = substr(word, at + 1)
			if (name ~ /^RUNV8_(CRIO_EXITS_DIR|ROOTS_PRIVATE)$/ && value != "") found = 1
			if (name !~ /^RUNV8_(BUNDLE|STDIO|ROOTFS)_ROOTS$/) return
			# systemd puts something else for a %, so what the Manager is given is not what is written
			if (index(value, "%")) replaced = 1
			else if (!of_k3s(name, value)) found = 1
		}
		sub(/^[ \t]*Environment[ \t]*=/, "") {
			word = quote = ""
			for (i = 1; i <= length($0); i++) {
				c = substr($0, i, 1)
				if (quote != "") { if (c == quote) quote = ""; else word = word c }
				else if (c == "\"" || c == "\047") quote = c
				else if (c ~ /[ \t\r]/) { assignment(word); word = "" }
				else word = word c
			}
			assignment(word)
		}
		END { exit replaced ? 4 : found ? 3 : 0 }' "$1" || verdict=$?
	case "$verdict" in
	0) ;;
	3) refuse "$1 sets a directory that is not of the containerd of k3s: remove it, or those lines of it, and run install.sh again" ;;
	4) refuse "$1 names a directory with a %, which systemd replaces: write the path itself there, without a systemd specifier, and run install.sh again" ;;
	*) refuse "$1 could not be read" ;;
	esac
}

# Nothing of containerd is checked a second time once the services are stopped.
runtime_unchanged() { :; }

# Last in the file: see install.sh.
runtime_ready() {
	[ -n "$k3s" ] || refuse "$K3S is missing; without --cri-o this installs for the containerd of k3s"
	# RUNV8_ROOTFS_ROOTS in the units: a Manager takes no link on the way to the images.
	f=
	for part in var lib rancher k3s agent containerd io.containerd.snapshotter.v1.overlayfs; do
		f=$f/$part
		gone "$f" || case "$seen" in *" symbolic link "*) refuse "$f is a symbolic link, and runv8 follows none to the images of containerd, so no container could be created: mount the directory there instead" ;; esac
	done
	runtime_dropins
}
