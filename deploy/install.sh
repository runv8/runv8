#!/bin/sh
# Installs what `make` built in bin/ and the files in deploy/ on a single node, for the containerd
# of k3s (the default) or for CRI-O (--cri-o, under k3s or another Kubernetes).
# Run as root after `make`; it never builds, it never overwrites an existing policy, and it never writes
# /etc/runv8/config.json.
#
#   sh deploy/install.sh                   one Gateway per range of Pods, placed by the Manager (the default)
#   sh deploy/install.sh --gateway         the same, named explicitly (kept for older instructions)
#   sh deploy/install.sh --single-manager  one Manager that runs every Host itself
#   --cri-o, added to any of these         for CRI-O; the container runtime is never guessed
#
# Either way it stops and starts runv8-manager and, in the default layout, the Manager of dedicated
# Pods, runv8-dedicated; it also stops the Gateways, and the Manager starts each again when it next
# places a Pod there. Every runv8 container on the node ends with them, and kubelet creates it again as
# its Pod's restart policy says. It does not restart k3s or CRI-O. Once the files are in place it ends
# by saying to restart the runtime's service (sudo systemctl restart k3s; with --cri-o, crio) unless
# it sees that the one that runs has read what this script last put in place for it; it says so after a
# failure too.
# That no restart is needed is said only by a run that succeeded. If that service has read it but was
# told the other layout, by a setting of the administrator, this fails and says so.
#
# With --cri-o it needs CRI-O 1.36.8 or later (of 1.37, 1.37.3 or later). Without /usr/local/bin/k3s
# it does not touch the cluster and says how to apply the RuntimeClasses.
set -eu
umask 022
export LC_ALL=C SYSTEMD_COLORS=0 SYSTEMD_PAGER=
here=$(dirname -- "$0") # on its own, so that a failure ends the script
CDPATH= cd -- "$here/.."
K3S=/usr/local/bin/k3s
UNITS=/etc/systemd/system
CGROUPS=/sys/fs/cgroup
BIN=/usr/local/bin
LIBEXEC=/usr/local/libexec/runv8
# What each container runtime has in place: an install for one removes the other's, so both are known
# here. The copy of CRI-O's drop-in is made above its place, because CRI-O reads every file of its
# drop-in directory, whatever its name.
K3S_DROPIN=/var/lib/rancher/k3s/agent/etc/containerd/config-v3.toml.d/runv8.toml
K3S_UNIT_DROPIN=$UNITS/k3s.service.d/60-runv8-placement.conf
CRIO_DROPIN=/etc/crio/crio.conf.d/60-runv8.conf
CRIO_DROPIN_COPY=${CRIO_DROPIN%/*/*}/60-runv8.conf.runv8-new
CRIO_UNIT_DROPIN=$UNITS/crio.service.d/60-runv8-placement.conf
# The drop-ins that name CRI-O's directories to the units of runv8; an install for containerd removes them.
cri_o_dropins="$UNITS/runv8-manager.service.d/60-runv8-cri-o.conf $UNITS/runv8-dedicated.service.d/60-runv8-cri-o.conf $UNITS/runv8-gw@.service.d/60-runv8-cri-o.conf"

newline='
'
refuse() {
	refused=yes
	printf '%s\n' "install.sh: $1. Nothing has been replaced." >&2
	exit 1
}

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

# What is done and said when the script ends, however it ends, by how far it has come. While nothing has
# been replaced (checking), what has been stopped can run again and is started. That is still so when the
# first move failed and the copy and its place (first) are both seen to be as they were (untouched).
phase=checking stopped= refused= crio= first= untouched=
first_state() { for f in $first; do if gone "$f"; then echo none; else printf '%s\n' "$seen"; fi; done; }
# stat_of <path> [-L]: the number of links, the kind, when it was last changed and, as the last word, the device and
# the inode of what is there or, with -L, where the link there leads.
stat_of() { TZ=UTC0 stat ${2-} -c '%h %F %z %d:%i' -- "$1"; }
# is_answer <status> <answer>: whether stat_of has said that, on one line with its three numbers.
is_answer() {
	case "$2" in *"$newline"*) return 1 ;; esac
	case "$1/${2%% *}/${2##* }" in
	*[!0-9:/]* | */*/*/* | *:*/* | *:*:*) return 1 ;;
	0/[0-9]*/[0-9]*:[0-9]*) ;;
	*) return 1 ;;
	esac
}
# has_line <text> <line>: asks no other command, whose failure would read as the line not being there.
has_line() { case "$newline$1$newline" in *"$newline$2$newline"*) ;; *) return 1 ;; esac; }
# made has a line for each copy that this run has made: what stat_of says of it, and its path. Something else can come
# to the name of a copy, when a mount goes away for example. So a copy is noted by way of 8, where make_copy has it
# open, and remove_mine leaves alone what is not as it was noted. making names the copy that is being made: from when
# 8 is open until it is noted, the end of the script can still note it. What 8 has open is not a copy unless it is a
# regular file with one link. It must also be empty until make_copy changes is_a, just before it runs the command that
# writes the copy. is_a is the required prefix of the answer from stat_of.
copies= made= making= is_a=
note_copy() {
	now=$(stat_of /proc/self/fd/8 -L) && is_answer 0 "$now" || return
	case "$now" in "$is_a"*) ;; *) return 1 ;; esac
	made="$made$newline$now $making" making=
}
remove_mine() {
	[ -z "$making" ] || note_copy 2>/dev/null
	[ -n "$made" ] || return 0
	for f in $copies; do
		now=$(stat_of "$f" 2>/dev/null) || continue
		! has_line "$made" "$now $f" || rm -f "$f"
	done
}
# finish [<status>]: a signal calls it with the status, and does not exit first: the shell would leave out what is
# left of the end if another signal came before finish ignores them.
finish() {
	status=${1:-$?}
	trap '' HUP INT TERM PIPE
	trap - EXIT
	set +e
	[ -z "$untouched" ] || { now=$(first_state 2>/dev/null) && [ "$now" = "$untouched" ] && phase=checking; }
	remove_mine
	case "$phase" in
	checking)
		for unit in $stopped; do
			systemctl start "$unit" || echo "install.sh: $unit could not be started again" >&2
		done
		[ -n "$refused" ] || echo "install.sh: it ended before anything was replaced (see the error above)" >&2
		;;
	replacing) echo "install.sh: it ended before every file was in place and known to systemd, and the services of runv8 are stopped; see the error above, and run install.sh again" >&2 ;;
	installed) restart_notice ;;
	esac
	exit "$status"
}
trap finish EXIT
end_on_signals() { trap 'finish 129' HUP; trap 'finish 130' INT; trap 'finish 143' TERM; trap 'finish 141' PIPE; }
end_on_signals

# One at a time on a node: the lock is on the directory of the units, and leaves no file.
exec 9<"$UNITS" 8>&-
flock -n 9 || refuse "another install.sh is running on this node, or $UNITS cannot be locked"
[ -e "$CGROUPS/cgroup.controllers" ] || refuse "$CGROUPS is not cgroup v2"

# Every file is first copied next to its place, under its name and .runv8-new, so that between stopping the
# services and starting them the copies only have to be moved. (The copy of CRI-O's drop-in is in the
# directory above. A filesystem can refuse a rename between the two on one mount and device too; mv may
# then copy the file.) These are all the copies there can be, in any layout and for any runtime (install.sh
# of 0.1.1 named some .new). Those that a run which was killed left are removed once everything has been
# checked that can be before a file is written; those of this run, when it ends.
policy=/etc/runv8/policy.json
# The config file is the administrator's: there is none unless it was written, and no run puts one there.
config=/etc/runv8/config.json
# copy_of <place>: sets copy to where the copy of a file is made (one of those below).
copy_of() { case "$1" in "$CRIO_DROPIN") copy=$CRIO_DROPIN_COPY ;; *) copy=$1.runv8-new ;; esac; }
copies="$policy.runv8-new $CRIO_DROPIN_COPY"
for f in "$BIN/runv8-manager" "$BIN/runv8-host" "$BIN/runv8-image" \
	"$BIN/containerd-shim-runv8-shared-v2" "$BIN/containerd-shim-runv8-dedicated-v2" \
	"$LIBEXEC/runv8-delegate-memory" "$LIBEXEC/runv8-manager-prestart" \
	"$LIBEXEC/runv8-gateway-prestart" "$LIBEXEC/runv8-dedicated-prestart" \
	"$UNITS/runv8-manager.service" "$UNITS/runv8-dedicated.service" "$UNITS/runv8-gw@.service" \
	$cri_o_dropins "$K3S_DROPIN" "$K3S_UNIT_DROPIN" "$CRIO_UNIT_DROPIN"; do
	copies="$copies $f.runv8-new"
done
for b in runv8-manager runv8-host runv8-image containerd-shim-runv8-shared-v2 containerd-shim-runv8-dedicated-v2; do
	copies="$copies $BIN/$b.new"
done

# gone <path> [-L]: whether nothing is there, or, with -L, where the link there leads. Of what is there it sets
# seen to what stat_of says. Not being able to look, or an answer that is not one, is taken for neither: a test of the
# shell (-e, -L, -ef) would say no then.
gone() {
	stat_status=0
	seen=$(stat_of "$1" ${2-} 2>&1) || stat_status=$?
	! is_answer "$stat_status" "$seen" || return 1
	case "$stat_status $seen" in
	*"$newline"*) ;;
	"1 "*": No such file or directory") seen= && return 0 ;;
	esac
	refuse "$1 could not be looked at ($seen)"
}
# append_only <path>: whether the file or directory is append-only (chattr +a). A directory is passed with a slash at
# its end, so that lsattr follows a link to it. An unsupported check is accepted only if lsattr reports it for this
# exact path, and the check has not worked for that path before in this run (attributed). Every other error is refused.
attributed=
append_only() {
	if attributes=$(lsattr -d -- "$1" 2>&1); then
		flags=${attributes%" $1"}
		case "$flags" in
		'' | "$attributes" | *[!A-Za-z-]*) ;;
		*a*) return 0 ;;
		*) attributed="$attributed$newline$1" && return 1 ;;
		esac
	else
		reading="While reading flags on $1"
		case "$attributes" in
		"lsattr: Operation not supported $reading" | "lsattr: Inappropriate ioctl for device $reading" | \
			"lsattr: Function not implemented $reading") has_line "$attributed" "$1" || return 1 ;;
		esac
	fi
	refuse "the attributes of $1 could not be read ($attributes)"
}
# are_one <path> <path>: whether both are there and are one file or directory.
are_one() { ! gone "$1" -L && one=${seen##* } && ! gone "$2" -L && [ "$one" = "${seen##* }" ]; }
# a_copy <path>: whether a copy is there. It is a file with no other link, and anything else there is refused.
a_copy() {
	! gone "$1" || return 1
	case "$seen" in "1 regular "*) ;; *) refuse "$1 is not a file that install.sh has left there, and it keeps that name for itself: move it away" ;; esac
}
# as_made <path>: whether the copy that this run has made is there, and nothing has changed it.
as_made() { ! gone "$1" && has_line "$made" "$seen $1"; }
# make_copy <path> <mode> <command>...: what the command prints is the copy. With set -C the shell does not open a
# regular file that has come meanwhile, but it does open a pipe or a device, so nothing is written, and no mode is set,
# before what is open is seen to be a file with nothing in it. The mode is set before anything is written. A default
# ACL of the directory takes the place of the umask. Whoever opens the copy before its mode is set can keep it open. So
# a copy made with group or other permission bits outside its final mode is not used. The group bits can represent the
# mask of the ACL even if no other user has those permissions.
# If the script ends in between, remove_mine notes and removes what there is of the copy, but not what was seen here to
# be something else.
make_copy() {
	gone "$1" || refuse "$1 has come meanwhile, and install.sh keeps that name for itself"
	making=$1 bits=$2 is_a="1 regular empty file "
	shift 2
	set -C
	umask 077
	exec 8>"$making"
	umask 022
	set +C
	now=$(stat_of /proc/self/fd/8 -L) && is_answer 0 "$now" || refuse "$making could not be looked at"
	case "$now" in
	"$is_a"*) ;;
	*) now=$making making= && refuse "$now is not the file that install.sh has just made there" ;;
	esac
	given=$(stat -L -c %a /proc/self/fd/8) && case "$given" in '' | *[!0-7]* | ?????*) false ;; esac ||
		refuse "$making could not be looked at"
	[ "$((0$given & 077 & ~0$bits))" = 0 ] ||
		refuse "$making was created with mode $given, which has group or other permissions that $bits does not have: look at the default ACL of ${making%/*}"
	chmod "$bits" /proc/self/fd/8
	is_a="1 regular "
	"$@" >&8
	note_copy || refuse "$making is not the file that install.sh has just made there, or could not be looked at"
	exec 8>&-
}
# in_list <list> <device and inode>: whether it is in the list, which has a line with these and the path of each
# file or directory; it sets known to the path.
in_list() {
	[ -n "$2" ] || return 1
	case "$1" in *"$newline$2 "*) ;; *) return 1 ;; esac
	known=${1#*"$newline$2 "}
	known=${known%%"$newline"*}
}
# What is in a directory that the services of runv8 have in /run can go when one of them stops, or starts. So
# the way to a place of this script, to the policy, to the config file, to a drop-in or to an executable does
# not lead there, nor through a link there.
# is_run_directory <path> <device and inode>: whether it is one of these directories, by its name in /run or,
# mounted at another place, as the same directory; it sets where to what is said of it.
is_run_directory() {
	where=$1
	case "${1##*/}" in runv8*) ! are_one "${1%/*}/" /run || return 0 ;; esac
	in_list "$run_directories" "$2" && where="$known, which is mounted at $1"
}
# outside_run <path> [<list>]: follows it one name at a time, as far as it is there, and refuses one that leads
# through such a directory; through a file or a link that is, under any name, one of the copies that are there or
# one of the list; or through a link that leads nowhere: that could come to lead somewhere through a directory that
# this script or a service of runv8 makes, after what it leads to has been looked for. The kernel follows 40 links.
outside_run() {
	way= rest=$1/ links=0
	while [ -n "$rest" ]; do
		name=${rest%%/*} rest=${rest#*/}
		case "$name" in
		'' | .) continue ;;
		..) way=${way%/*} && continue ;;
		esac
		way=$way/$name
		gone "$way" || :
		what=$seen
		! is_run_directory "$way" "${what##* }" || refuse "$1 leads to $where, and a service of runv8 can remove what is there: keep it outside /run/runv8*"
		! in_list "$copies_there${2-}" "${what##* }" || refuse "$1 leads to $known, which install.sh replaces or removes: keep it elsewhere"
		case "$what" in *" symbolic link "*) ;; *) continue ;; esac
		! gone "$way" -L || refuse "$way is a symbolic link that leads nowhere"
		links=$((links + 1))
		[ "$links" -le 40 ] || refuse "$1 leads through more than 40 symbolic links"
		target=$(readlink -n -- "$way" && echo .) || refuse "the link $way could not be read"
		target=${target%.} # so that a newline at the end of the name is kept
		case "$target" in /*) way= ;; *) way=${way%/*} ;; esac
		rest=$target/$rest
	done
}

# The directories that get or lose a file, in any layout and for any runtime. The last one gets the links that
# enabling a service makes.
places=
for f in $copies "$CRIO_DROPIN" "$UNITS/multi-user.target.wants/"; do
	case "$places " in *" ${f%/*} "*) ;; *) places="$places ${f%/*}" ;; esac
done
# check_ways: looks at the way to every place, before anything is written and again once every directory has
# been made. Each directory is a different one: a file put into one must not be the one removed from another, and
# CRI-O reads every file of its drop-in directory.
check_ways() {
	run_directories= there= copies_there= left_there=
	for f in /run/runv8*; do
		gone "$f" || case "$seen" in *" directory "*)
			case "$f" in *"$newline"*) refuse "the name of a directory in /run has a newline in it" ;; esac
			run_directories="$run_directories$newline${seen##* } $f"
			;;
		esac
	done
	for directory in $places; do
		outside_run "$directory"
		! gone "$directory" -L || continue
		case "$seen" in *" directory "*) ;; *) refuse "$directory is not a directory" ;; esac
		! in_list "$there" "${seen##* }" || refuse "$known and $directory are the same directory, and install.sh needs two"
		there="$there$newline${seen##* } $directory"
	done
	for f in $copies; do
		! a_copy "$f" || copies_there="$copies_there$newline${seen##* } $f" left_there="$left_there$newline$seen $f"
	done
	outside_run "$policy"
	outside_run "$config"
	outside_run "$K3S"
	drop_ins_there outside_run
}
# drop_ins_there <function>: calls it with each file that a unit of runv8, the one of k3s or of CRI-O, containerd or
# CRI-O reads as a drop-in, this script's and the administrator's, and with the directory of each Gateway's (the
# others are among the places). What leads nowhere is left alone if it is of the runtime that is not the chosen one.
# CRI-O reads every file, also in the directories below, and follows no link to a directory there.
drop_ins_there() {
	runv8_drop_ins "$1"
	of_k3s=$1 of_crio=$1
	case "$runtime" in cri-o) of_k3s=if_there ;; *) of_crio=if_there ;; esac
	found_in "$of_k3s" "${K3S_UNIT_DROPIN%/*}" '[!.]*.conf' '-maxdepth 1'
	found_in "$of_k3s" "${K3S_DROPIN%/*}" '*.toml' '-maxdepth 1'
	found_in "$of_crio" "${CRIO_UNIT_DROPIN%/*}" '[!.]*.conf' '-maxdepth 1'
	found_in "$of_crio" "${CRIO_DROPIN%/*}" '*'
}
if_there() {
	gone "$1" || case "$seen" in *" symbolic link "*) ! gone "$1" -L || return 0 ;; esac
	"$look_with" "$1"
}
# runv8_drop_ins <function>: the part of it that the units of runv8 read.
runv8_drop_ins() {
	look_with=$1
	found_in of_gateway "$UNITS" 'runv8-gw@?*.service.d' '-maxdepth 1'
	found_in "$1" "$UNITS/runv8-gw@.service.d" '[!.]*.conf' '-maxdepth 1'
	found_in "$1" "$UNITS/runv8-manager.service.d" '[!.]*.conf' '-maxdepth 1'
	found_in "$1" "$UNITS/runv8-dedicated.service.d" '[!.]*.conf' '-maxdepth 1'
}
of_gateway() {
	"$look_with" "$1"
	gone "$1" -L || case "$seen" in *" directory "*) found_in "$look_with" "$1" '[!.]*.conf' '-maxdepth 1' ;; esac
}
# found_in <function> <directory> <pattern> [<depth>]: calls it with each path found there, in the order of the names.
# One with a newline in its name is refused, because the list is read line by line. END, which sorts after every
# path, shows that the list was handed on whole, to sort and from it.
found_in() {
	! gone "$2" || return 0
	found=$(find "$2/" -mindepth 1 ${4-} -name "$3" \( -name "*$newline*" -printf '.\n' -o -print \)) && found=$(sort <<EOF
$found
END
EOF
	) || refuse "$2 could not be listed"
	f=
	while IFS= read -r f || refuse "the list of $2 could not be read"; [ "$f" != END ]; do
		case "$f" in
		'') ;;
		.) refuse "a name in $2 has a newline in it" ;;
		*) "$1" "$f" ;;
		esac
	done <<EOF
$found
EOF
	[ "$f" = END ] || refuse "the list of $2 could not be read"
}
check_ways

# A shared Host takes the limit of open files of the unit that runs it, and does not start with less
# than that unit sets: a drop-in can set less. systemd cannot be asked for the value that will be in
# effect: until the new units are in place it answers for the old ones, and it lists no drop-in of a
# unit that it does not have. So the drop-ins are read as systemd takes them: of those with one name the
# one in the first of these directories, there the unit's before its template's and the prefix's, and
# those of all services last; then in the order of the names. This script's own are replaced or removed.
unit_roots="$UNITS /run/systemd/system /usr/local/lib/systemd/system /usr/lib/systemd/system"
take_drop_in() {
	case " $cri_o_dropins " in *" $1 "*) return 0 ;; esac
	case "$newline$drop_ins_of" in *"$newline${1##*/}/"*) return 0 ;; esac
	drop_ins_of="$drop_ins_of${1##*/}/$1$newline"
}
# check_limit <unit> [<its template>]: refuses when the drop-ins leave the hard limit below $need. The
# Host raises its soft limit to the hard one.
check_limit() {
	drop_ins_of= short=
	for root in $unit_roots; do
		for of in "$1" ${2+"$2"} runv8-.service; do found_in take_drop_in "$root/$of.d" '[!.]*.conf' '-maxdepth 1'; done
	done
	for root in $unit_roots; do found_in take_drop_in "$root/service.d" '[!.]*.conf' '-maxdepth 1'; done
	drop_ins_of=$(sort -t/ -k1,1 <<EOF
$drop_ins_of
EOF
	) || refuse "the drop-ins of $1 could not be put in order"
	while IFS= read -r line; do
		f=${line#*/}
		# an empty line, or a drop-in that is turned off
		[ -n "$line" ] && [ ! "$f" -ef /dev/null ] || continue
		[ -f "$f" ] && said=$(awk -v need="$need" '
			function count(s) { return s == "infinity" || s ~ /^(0|[1-9][0-9]*)$/ }
			/^[ \t]*\[/ { service = /^[ \t]*\[Service\][ \t\r]*$/; next }
			service && /^[ \t]*LimitNOFILE[ \t]*=/ {
				sub(/^[^=]*=[ \t]*/, "")
				sub(/[ \t\r]+$/, "")
				if ($0 == "") next # systemd ignores an empty value
				n = split($0, part, ":")
				# systemd ignores a line with a blank before the colon or before infinity
				if (n == 2 && (part[1] ~ /[ \t]$/ || part[2] ~ /^[ \t]+infinity$/)) next
				if (n == 2) sub(/^[ \t]+/, "", part[2])
				# Another form counts as enough: a Host refuses a low limit itself, and no sound node is refused.
				if (n > 2 || !count(part[1]) || !count(part[n])) { hard = "infinity"; next }
				# systemd ignores a soft limit above the hard one
				if (part[n] != "infinity" && (part[1] == "infinity" || part[1] + 0 > part[n] + 0)) next
				hard = part[n]
			}
			END { if (hard != "") print (hard == "infinity" || hard + 0 >= need + 0 ? "enough" : hard) }' "$f") ||
			refuse "$f could not be read"
		case "$said" in
		'') ;;
		enough) short= ;;
		*) short=$said short_in=$f ;;
		esac
	done <<EOF
$drop_ins_of
EOF
	[ -z "$short" ] || refuse "$short_in sets the hard limit of open files (LimitNOFILE) of $1 to $short, and runv8 needs $need. Remove that line, or set $need or more there, and run install.sh again"
}
# check_instance_limit <path>: the same for a Gateway that has a drop-in directory of its own. The
# Manager names its Gateways with 32 lowercase hexadecimal digits.
check_instance_limit() {
	id=${1##*/runv8-gw@}
	id=${id%.service.d}
	case "$id" in *[!0-9a-f]*) return 0 ;; esac
	[ "${#id}" = 32 ] || return 0
	gone "$1" -L || case "$seen" in *" directory "*) check_limit "runv8-gw@$id.service" runv8-gw@.service ;; esac
}

# may_come: what does not have to be there. SELinux is on where its file is.
k3s= may_come="$places /sys/fs/selinux/enforce $config"
k3s_runs() { ! gone "$K3S" -L && case "$seen" in *" regular "*) [ -x "$K3S" ] ;; *) false ;; esac; }
if k3s_runs; then
	k3s=yes
	# one with nothing but white space in it is empty too
	[ -f deploy/runtimeclass.yaml ] && classes_yaml=$(cat deploy/runtimeclass.yaml) &&
		case "$classes_yaml" in *[![:space:]]*) ;; *) false ;; esac ||
		refuse "deploy/runtimeclass.yaml could not be read, or is empty"
else
	may_come="$may_come $K3S"
fi

# look <unit>: sets active, pid, run (of which start it is) and cgroup to what systemd says of the unit now.
# One that systemd does not know is inactive.
look() {
	shown=$(systemctl show "$1" -p ActiveState -p MainPID -p InvocationID -p ControlGroup) || refuse "systemd did not show $1"
	active= pid= run= cgroup=
	while IFS='=' read -r name value; do
		case "$name" in
		ActiveState) active=$value ;;
		MainPID) pid=$value ;;
		InvocationID) run=$value ;;
		ControlGroup) cgroup=$value ;;
		esac
	done <<EOF
$shown
EOF
	case "$pid" in *[!0-9]*) pid= ;; esac
}
# Of what look set: whether the unit runs, with the start it is of known, and whether it has stopped.
is_running() { case "$active:$pid:$run" in active:[1-9]*:?*) ;; *) return 1 ;; esac; }
has_stopped() { case "$active:$pid" in inactive:0 | failed:0) ;; *) return 1 ;; esac; }

# What differs between the container runtimes is in deploy/runtime/<runtime>.sh, and only the chosen one is
# read. Each of the two sets
#   runtime_name, runtime_unit, restart_effect   how the runtime and its service are called
#   dropin, dropin_source                        the drop-in that names the handlers: its place and its source
#   unit_dropin                                  the place of the drop-in of the runtime's unit
#   unit_source                                  what each installed unit of runv8 gets; empty for nothing
#   above                                        the directories above dropin that this script may make
# and defines
#   runtime_ready      refuses a node where the runtime is not there, or cannot be installed for; it calls
#                      runtime_dropins
#   runtime_dropins    checks the drop-ins of the administrator: for containerd the directories they name, for
#                      CRI-O the version of the executable they name; called again once every directory is made
#   runtime_unchanged  for CRI-O, refuses one that was started or stopped since runtime_ready; called before
#                      the services are stopped and again once they have stopped
# Check all of these before stopping any service, including those that are only used later. runtime_ready is
# defined last, so a runtime file that is cut short fails here. The two places must be those of the chosen
# runtime, because those of the other are removed below.
[ -f "deploy/runtime/$runtime.sh" ] && [ -r "deploy/runtime/$runtime.sh" ] || refuse "deploy/runtime/$runtime.sh could not be read"
. "deploy/runtime/$runtime.sh"
: "${runtime_name:?}${runtime_unit:?}${restart_effect?}${dropin:?}${dropin_source:?}${unit_dropin:?}${unit_source?}${above:?}"
case "$runtime $dropin $unit_dropin" in
"containerd $K3S_DROPIN $K3S_UNIT_DROPIN" | "cri-o $CRIO_DROPIN $CRIO_UNIT_DROPIN") ;;
*) refuse "deploy/runtime/$runtime.sh names other places for its drop-ins" ;;
esac
for f in runtime_dropins runtime_unchanged; do
	command -v "$f" >/dev/null || refuse "deploy/runtime/$runtime.sh does not define $f"
done
systemctl daemon-reload # so that systemd answers for the files as they are
runtime_ready
# The drop-in of the runtime's unit hides one of the same name in a directory of lower priority, and with it
# what that one sets: another executable, for example.
in_effect=$(systemctl show "$runtime_unit.service" -p DropInPaths --value) || refuse "systemd did not show $runtime_unit.service"
for f in $in_effect; do
	[ "${f##*/}" != "${unit_dropin##*/}" ] || [ "$f" -ef "$unit_dropin" ] ||
		refuse "$f is in effect, and $unit_dropin would hide it: give it another name"
done

# Refuse binaries older, by the times of the files, than what they are built from: this script does not
# build (run `make` first).
for b in runv8-manager runv8-host containerd-shim-runv8-v2 runv8-image; do
	changelog=CHANGELOG.md # its first version is the one the binaries carry, but for runv8-image
	[ "$b" != runv8-image ] && ! gone CHANGELOG.md -L || changelog=
	toolchain=rust-toolchain.toml # what the Host is built with
	[ "$b" = runv8-host ] && ! gone rust-toolchain.toml -L || toolchain=
	[ -f "bin/$b" ] || refuse "bin/$b is missing; run make first"
	newer=$(find -H cmd internal host go.mod go.sum Makefile $changelog $toolchain -type f \( -name '*.go' -o -name '*.rs' -o -name '*.js' -o -name 'go.mod' -o -name 'go.sum' -o -name 'Cargo.toml' -o -name 'Cargo.lock' -o -name Makefile -o -name CHANGELOG.md -o -name rust-toolchain.toml \) -not -path '*/target/*' -newer "bin/$b" -print -quit) ||
		refuse "the sources could not be read, so whether bin/$b is up to date is not known"
	[ -z "$newer" ] || refuse "bin/$b is older than $newer; run make first"
done

# A config file, where there is one, must be one the new Manager accepts: it is asked here, before a file
# is put anywhere. A name that is there counts, also one that cannot be read. What the Manager lists for a
# file that passes is not shown.
if ! gone "$config"; then
	check_out=$(bin/runv8-manager --check-config="$config" 2>&1) || refuse "$config is not accepted by this release: $check_out
  Fix the file (deploy/README.md describes it) and run install.sh again"
fi

# Only the drop-ins of the unit that runs this layout's shared Hosts are looked at, for the number in
# its file. A Host of a dedicated Pod is given its limit with its own unit.
case "$mode" in
gateway) limit_source=deploy/runv8-gw@.service ;;
single) limit_source=deploy/single/runv8-manager.service ;;
esac
need=$(sed -n 's/^LimitNOFILE=\([0-9][0-9]*\)$/\1/p' "$limit_source") && [ -n "$need" ] ||
	refuse "LimitNOFILE could not be read from $limit_source"
if [ "$mode" = gateway ]; then
	check_limit runv8-gw@.service
	for root in $unit_roots; do found_in check_instance_limit "$root" 'runv8-gw@?*.service.d' '-maxdepth 1'; done
else
	check_limit runv8-manager.service
fi

# The policy must be one the new Manager accepts, and the new binary is asked once, here, before a service
# stops: a Manager that refuses its policy would leave every service down. Nothing is rewritten for the
# operator (a value that no longer exists cannot be mapped to another without changing what Pods share), so a
# policy that is not accepted stops the install and the Manager's own reason is shown. A policy that cannot be
# read counts as not accepted. Where there is none the default is put there, whole and
# never over one that has come meanwhile (mv -n does not say so in every version, but the copy is still there).
for f in $copies; do
	if a_copy "$f"; then
		has_line "$left_there" "$seen $f" || refuse "$f has come or changed meanwhile, and install.sh keeps that name for itself"
		rm -f "$f"
	fi
done
asked=$policy
mkdir -p /etc/runv8
if gone "$policy"; then
	! append_only /etc/runv8/ || refuse "$policy could not be put there: /etc/runv8 can only be appended to (chattr +a)"
	copy_of "$policy"
	asked=$copy
	make_copy "$copy" 0600 cat deploy/policy.json
fi
if ! check_out=$(bin/runv8-manager --check-policy="$asked" 2>&1); then
	refuse "$asked is not accepted by this release: $check_out
  Fix the file (deploy/README.md describes it) and run install.sh again"
fi
[ "$asked" = "$policy" ] || { as_made "$asked" && mv -nT "$asked" "$policy" && gone "$asked" && made=; } ||
	refuse "$policy could not be put there, or has come meanwhile"

# The account the Hosts of dedicated Pods run as: a systemd unit that runs as a user needs the user to
# exist. Its uid and gid are the ones of --dedicated-host-user (deploy/runv8-dedicated.service and
# deploy/single/runv8-manager.service). The name and the uid must lead to one entry, or neither be taken.
# A user that has the name and both numbers is kept, whatever its group is called: what the group's name or
# number belongs to stops the install only when the user is still to be created. The group is created only
# when both are free.
host_id=61001 host_name=runv8-host
# look_up <database>: sets named and entry to what the name and the number stand for, empty for one that is
# not taken; getent ends with 2 when it finds nothing.
look_up() {
	named=$(getent "$1" "$host_name") || [ "$?" = 2 ] || refuse "$host_name could not be looked up in the $1 database"
	entry=$(getent "$1" "$host_id") || [ "$?" = 2 ] || refuse "$host_id could not be looked up in the $1 database"
}
# one_account <database>: refuses unless look_up found one entry, or none.
one_account() {
	[ "$named" = "$entry" ] || refuse "the name $host_name or the uid/gid $host_id belongs to another account (name and number in the $1 database: $(printf '%s\n' "${named:-none}" "${entry:-none}" | cut -d: -f1,3 | paste -s -d ' '))"
}
look_up passwd
one_account passwd
user=$entry
[ -z "$user" ] || [ "$(printf '%s\n' "$user" | cut -d: -f4)" = "$host_id" ] || refuse "the group of the user $host_name is not $host_id"
look_up group
[ -n "$user" ] || one_account group
[ -n "$named$entry" ] || groupadd --system -g "$host_id" "$host_name"
[ -n "$user" ] || useradd --system --no-create-home --shell /sbin/nologin -u "$host_id" -g "$host_id" "$host_name"

# moves has <copy>:<place> of each file, remove what this layout and this runtime have no use for.
moves= remove= enabled=
# mount_of <path>: the mount it is on, which a rename cannot leave.
mount_of() { sed -n 's/^mnt_id:[[:space:]]*//p' /proc/self/fdinfo/0 <"$1"; }
# replaceable <place> [<copy>]: refuses a place that the copy could not be moved to in one step, or, with no copy,
# what is there if it could not be removed. It adds what is there to the list changed. Asking whether the file
# itself can be written finds one that is immutable. A file that is append-only can be written, but not renamed or
# removed, and in a directory that is append-only no file can be renamed or removed. A link to a directory is refused:
# the way to a file that is installed could lead through it.
replaceable() {
	file= step=
	if gone "$1"; then
		[ -n "${2-}" ] || return 0
	else
		changed="$changed$newline${seen##* } $1"
		case "$seen" in
		*" symbolic link "*) gone "$1" -L || case "$seen" in *" directory "*) refuse "$1 is not a file" ;; esac ;;
		*" regular "*)
			[ "$1" != "$enabled" ] || refuse "$enabled is not the link any more that enabling the service made"
			file=$1
			;;
		*) refuse "$1 is not a file" ;;
		esac
	fi
	from=${2-$1}
	from=${from%/*}
	[ "$from" != "${1%/*}" ] || from=
	for spot in $from "${1%/*}" $file; do
		[ -w "$spot" ] || refuse "$1 could not be replaced or removed: $spot cannot be written"
		mount=$(mount_of "$spot") && [ -n "$mount" ] || refuse "the mount of $spot could not be read"
		# A rename can fail on one mount too, between two devices (a subvolume of Btrfs, for example). A file is
		# not asked: on an overlay it can name another device than its directory.
		if [ "$spot" = "$file" ]; then
			! append_only "$spot"
		else
			device=$(stat -L -c %d -- "$spot") || refuse "the device of $spot could not be read"
			! append_only "$spot/"
		fi || refuse "$1 could not be replaced or removed: $spot can only be appended to (chattr +a)"
		[ "${step:=$device $mount}" = "$device $mount" ] ||
			refuse "$1 could not be replaced or removed in one step: $spot is a mount of its own or on another device"
	done
}
# move <place>: sets copy to where the caller makes the copy.
move() {
	copy_of "$1"
	[ -n "$first" ] || first="$copy $1"
	mkdir -p "${1%/*}"
	changed=
	replaceable "$1" "$copy"
	moves="$moves $copy:$1"
}
# place <mode> <source> <place>
place() {
	move "$3"
	make_copy "$copy" "$1" cat "$2"
}
place 0755 bin/runv8-manager "$BIN/runv8-manager"
place 0755 bin/runv8-host "$BIN/runv8-host"
place 0755 bin/runv8-image "$BIN/runv8-image"
# The launcher of each handler (RuntimeClass) is the same binary under the handler's name, which is
# how it learns the handler. runv8-shared takes a share of a Host as far as the policy's group_by
# allows; runv8-dedicated gets a Host of its own. There is no plain runv8 handler, so a launcher
# of that name that an earlier install left is removed.
place 0755 bin/containerd-shim-runv8-v2 "$BIN/containerd-shim-runv8-shared-v2"
place 0755 bin/containerd-shim-runv8-v2 "$BIN/containerd-shim-runv8-dedicated-v2"
remove=$BIN/containerd-shim-runv8-v2
# The start of ExecStart= in the units of both layouts that run Hosts.
place 0755 deploy/runv8-delegate-memory "$LIBEXEC/runv8-delegate-memory"
case "$mode" in
gateway)
	units="runv8-manager.service runv8-dedicated.service runv8-gw@.service"
	place 0755 deploy/runv8-manager-prestart "$LIBEXEC/runv8-manager-prestart"
	place 0755 deploy/runv8-gateway-prestart "$LIBEXEC/runv8-gateway-prestart"
	place 0755 deploy/runv8-dedicated-prestart "$LIBEXEC/runv8-dedicated-prestart"
	place 0644 deploy/runv8-manager.service "$UNITS/runv8-manager.service"
	place 0644 deploy/runv8-gw@.service "$UNITS/runv8-gw@.service"
	# The Manager that serves dedicated Pods: the launcher sends that handler to it, not to a Gateway.
	place 0644 deploy/runv8-dedicated.service "$UNITS/runv8-dedicated.service"
	;;
single)
	units=runv8-manager.service
	place 0755 deploy/single/runv8-manager-prestart "$LIBEXEC/runv8-manager-prestart"
	place 0644 deploy/single/runv8-manager.service "$UNITS/runv8-manager.service"
	# The files of the Gateway layout, and the link that enabling runv8-dedicated made.
	remove="$remove $LIBEXEC/runv8-gateway-prestart $LIBEXEC/runv8-dedicated-prestart $UNITS/runv8-gw@.service"
	remove="$remove $UNITS/runv8-dedicated.service"
	enabled=$UNITS/multi-user.target.wants/runv8-dedicated.service
	# A file of that name, where systemctl makes a link, is the administrator's.
	gone "$enabled" || case "$seen" in *" symbolic link "*) remove="$remove $enabled" ;; esac
	;;
esac
# Each installed unit gets the runtime's drop-in for them, where it has one (CRI-O: its directories).
for f in $cri_o_dropins; do
	unit=${f%.d/*}
	case "${unit_source:+ $units }" in
	*" ${unit##*/} "*) place 0644 "$unit_source" "$f" ;;
	*) remove="$remove $f" ;;
	esac
done
# Remove the other runtime's two drop-ins.
for f in "$K3S_DROPIN" "$K3S_UNIT_DROPIN" "$CRIO_DROPIN" "$CRIO_UNIT_DROPIN"; do
	case "$f" in "$dropin" | "$unit_dropin") ;; *) remove="$remove $f" ;; esac
done
# The runtime reads both of its drop-ins only when it starts. The one of its unit sets an identifier in its
# environment, a new one whenever this script changes either of them, so a runtime that has it has read
# both. (It is renamed before the other: a run that is cut off between the two finds the other one changed
# next time, and makes a new identifier.) In the Gateway layout the same file tells the launchers, which the
# runtime starts, to go through the placement Manager.
unit_dropin_text() { printf '%s\n' "$unit_text" "Environment=RUNV8_DROP_INS=$drop_ins"; }
unit_text="[Service]" drop_ins=
[ "$mode" != gateway ] || unit_text=$(cat deploy/runv8-placement.conf)
move "$unit_dropin"
unit_copy=$copy
place 0644 "$dropin_source" "$dropin"
[ ! -f "$unit_dropin" ] || drop_ins=$(sed -n 's/^Environment=RUNV8_DROP_INS=\([0-9a-f]\{8\}\(-[0-9a-f]\{4\}\)\{3\}-[0-9a-f]\{12\}\)$/\1/p' "$unit_dropin")
[ -n "$drop_ins" ] && unit_dropin_text | cmp -s - "$unit_dropin" && [ -f "$dropin" ] && cmp -s "$copy" "$dropin" ||
	read -r drop_ins </proc/sys/kernel/random/uuid
make_copy "$unit_copy" 0644 unit_dropin_text
# When a Manager starts, its prestart copies the policy to its runtime directory, and the Manager puts
# its copy of the config file there.
for d in /run/runv8 /run/runv8-ded; do
	! are_one "$policy" "$d/policy.json" || refuse "$policy and $d/policy.json are the same file, and a Manager could not start: runv8 copies the one to the other"
	! are_one "$config" "$d/config.json" || refuse "$config and $d/config.json are the same file: a Manager puts its copy of the one in the place of the other"
done
check_ways
# can_change: refuses a file that could not be replaced or removed, or would take the policy or the config file
# with it, as itself or as a link on the way to it. It is asked here, when the directories above these files have
# all been made and a file that is itself a link can lead to one of them, and again before the first file is
# replaced.
can_change() {
	changed=
	for pair in $moves; do replaceable "${pair#*:}" "${pair%%:*}"; done
	for f in $remove; do replaceable "$f"; done
	outside_run "$policy" "$changed"
	outside_run "$config" "$changed"
}
can_change
# The directories that were made can have changed what the drop-ins of the administrator say.
systemctl daemon-reload
runtime_dropins

is_stopped() {
	look "$1"
	has_stopped
}
# own_cgroup <unit>: refuses a cgroup that look has set and that is not the unit's own.
own_cgroup() { case "$cgroup" in '' | */"$1") ;; *) refuse "$1 is not in a cgroup of its own ($cgroup)" ;; esac; }
# stop_unit <unit>: stops it and ends what is left in its cgroup. A Host that a single Manager of 0.1.0
# left there keeps systemd 258 and later from starting the unit again. systemd names no cgroup of a unit
# that has stopped: a Host of a dedicated Pod had one in its Pod's, every other unit in system.slice.
stop_unit() {
	look "$1"
	own_cgroup "$1"
	left=$cgroup
	case "$1:$left" in
	runv8-app-*:) has_stopped || refuse "systemd does not say in which cgroup $1 runs" ;;
	esac
	said=$(systemctl stop "$1" 2>&1) || :
	is_stopped "$1" || refuse "$1 did not stop${said:+ ($said)}"
	# A cgroup that systemd names now is looked at as well, and waited for if it named none before the stop.
	own_cgroup "$1"
	[ "${left:-$cgroup}" = "${cgroup:-$left}" ] || refuse "$1 was in the cgroup $left and is now in $cgroup"
	left=${left:-$cgroup}
	case "$1:$left" in
	runv8-app-*:) return 0 ;;
	*:) left=/system.slice/$1 ;;
	esac
	tries=0 said=
	while ! gone "$CGROUPS$left"; do
		[ "$tries" -lt 100 ] || refuse "what $1 left in $CGROUPS$left does not end${said:+ ($said)}"
		[ "$tries" = 0 ] || sleep 0.1
		tries=$((tries + 1))
		error=$({ echo 1 >"$CGROUPS$left/cgroup.kill" && find "$CGROUPS$left" -depth -type d -exec rmdir {} +; } 2>&1) || :
		said=${error:-$said}
	done
}
# list_others: sets listed to every loaded Gateway and Host of a dedicated Pod, by the names runv8 gives them
# (32 lowercase hexadecimal digits).
list_others() {
	listed=$(systemctl list-units --all --plain --no-legend --full 'runv8-*.service') || refuse "systemd did not list the services of runv8"
	listed=$(awk '$1 ~ /^runv8-(gw@|app-)[0-9a-f]+\.service$/ {
		id = $1
		sub(/^runv8-(gw@|app-)/, "", id)
		if (length(id) == 32 + length(".service")) print $1
	}' <<EOF
$listed
EOF
	) || refuse "the services of runv8 could not be told from the others"
}
# stop_all: the Managers first, since they start the others. The Manager of the other layout would not know of
# a Host that is left.
stop_all() {
	for unit in runv8-manager.service runv8-dedicated.service; do
		look "$unit"
		case "$active" in active | activating | reloading) stopped="$stopped $unit" ;; esac
		stop_unit "$unit"
	done
	list_others
	for unit in $listed; do stop_unit "$unit"; done
}

# what_is_there: which file or directory is at each place that has to outlast the services: a line with the
# device, the inode and the path. One that has been removed and is only still mounted there has no link left. k3s must
# still be, or not be, one that can be run.
which_it_is() {
	! gone "$1" -L && [ "${seen%% *}" != 0 ] || refuse "$1: not there any more"
	note "${seen##* }" "$1"
}
note() { printf '%s %s\n' "$1" "$2" || refuse "what is at $2 could not be noted"; }
what_is_there() {
	for f in "$policy" ${k3s:+"$K3S"} ${crio:+"$crio"}; do which_it_is "$f"; done
	now=
	! k3s_runs || now=yes
	[ "$now" = "$k3s" ] || refuse "whether $K3S can be run is not what it was"
	for f in $may_come; do if gone "$f"; then note none "$f"; else which_it_is "$f"; fi; done
	drop_ins_there which_it_is
}
# check_copies: refuses unless each copy that is to be moved is there as it was made (a changed attribute or mode shows
# too), and none of the other names a copy can have is taken. One that has become a mount of its own could not be moved.
check_copies() {
	for f in $copies; do
		if gone "$f"; then
			case "$moves" in *" $f:"*) refuse "$f: not there any more" ;; esac
			continue
		fi
		has_line "$made" "$seen $f" && [ -w "$f" ] || refuse "$f has come or changed meanwhile, and install.sh keeps that name for itself"
		mount=$(mount_of "$f") && above_it=$(mount_of "${f%/*}") && [ -n "$mount" ] && [ "$mount" = "$above_it" ] ||
			refuse "$f has become a mount of its own, or its mount could not be read"
	done
}

# From here until the Managers have been started a signal does not end the script: they would stay
# stopped. If a service does not stop, nothing is replaced (a new launcher must not meet an old Manager).
# The second round is for what started during the first. A first install has none to stop. Before anything
# stops, check that systemd can list the services, and repeat the runtime's own check.
list_others
runtime_unchanged
check_copies
before=$(what_is_there) || refuse "not every file could be looked at"
trap '' HUP INT TERM PIPE
stop_all
stop_all
runtime_unchanged
# What outside_run does not see, a part of one of runv8's directories in /run that is mounted elsewhere for
# example, can have gone when a service stopped.
after=$(what_is_there) || refuse "not every file is there, or could be looked at, now that the services have stopped"
[ "$before" = "$after" ] || {
	names=$(printf '%s\n' "$before" "$after" | sort | uniq -u | sed 's/^[^ ]* //' | sort -u | paste -s -d ,)
	refuse "$names: not there any more, not what it was, or not there before, now that the services have stopped"
}
can_change
check_copies
selinux=
gone /sys/fs/selinux/enforce || selinux=yes
config_there=
gone "$config" || config_there=$config
untouched=$(first_state) || refuse "what is to be replaced first could not be looked at"
phase=replacing
for pair in $moves; do mv -fT "${pair%%:*}" "${pair#*:}"; untouched=; done
made=
rm -f $remove
labeled=yes
if [ -n "$selinux" ]; then
	# with the directories above the files, whether this run made them or one that was cut off
	labels="${LIBEXEC%/*} $above /etc/runv8 $policy $config_there"
	for pair in $moves; do
		f=${pair#*:}
		labels="$labels ${f%/*} $f"
	done
	restorecon $labels || labeled=no
fi
systemctl daemon-reload

# The last thing said once the files are in place, however the script ends from here on. That no restart is
# needed is said only when nothing failed, so that it does not follow the reason of a failure.
# what_runtime_has prints new when the runtime that runs has the identifier, conflict when it has it and is not
# told what this layout tells the launchers, and otherwise fails. Nothing else of its environment is shown.
what_runtime_has() {
	look "$runtime_unit.service"
	started="$active $pid $run"
	is_running && environment=$(tr '\0\n' '\n ' <"/proc/$pid/environ") || return 1
	look "$runtime_unit.service"
	[ "$active $pid $run" = "$started" ] || return 1
	has_line "$environment" "RUNV8_DROP_INS=$drop_ins" || return 1
	told=single
	if has_line "$environment" RUNV8_PLACEMENT=1; then told=gateway; fi
	if [ "$told" = "$mode" ]; then echo new; else echo conflict; fi
}
restart_notice() {
	case "$(what_runtime_has 2>/dev/null)" in
	new) [ "$status" != 0 ] || echo "install.sh: $runtime_name does not need a restart for runv8: it is running with these runv8 drop-ins" ;;
	conflict)
		echo "install.sh: the $runtime_name that runs has these runv8 drop-ins, but something other than install.sh set or unset RUNV8_PLACEMENT for it, not as this layout needs it, so Pods of runv8 do not start. If that setting is still there (systemctl cat $runtime_unit), remove it; then restart $runtime_name: sudo systemctl daemon-reload && sudo systemctl restart $runtime_unit$restart_effect" >&2
		[ "$status" != 0 ] || status=1
		;;
	*) echo "install.sh: restart $runtime_name, which has not been seen running with these runv8 drop-ins: sudo systemctl restart $runtime_unit$restart_effect" ;;
	esac
}
phase=installed

# Starting the shared Pods' Manager (first), starting the Manager of dedicated Pods and applying the
# RuntimeClasses are each tried whatever happens to the others: a failure of one (the API of k3s not
# being up yet, for example) must not leave a Manager stopped that could run. What failed is said
# as soon as it is known, that of the services together.
# failed is what did not work of a service: enabling, starting, both, or nothing.
enable_and_start() {
	failed=
	systemctl enable "$1" || failed=enabling
	systemctl start "$1" || failed="$failed starting"
}
# say_service <unit> <what did not work> <its Pods>
say_service() {
	case "$2" in *enabling*) echo "install.sh: installed, but enabling $1.service failed, so it may not start with the node (see systemctl's error above); run install.sh again" >&2 ;; esac
	case "$2" in *starting*) echo "install.sh: installed, but starting $1.service failed, and $3 are refused while it is not running (see systemctl's error above and journalctl -u $1); then run install.sh again" >&2 ;; esac
}
classes=ok dedicated=
enable_and_start runv8-manager.service
manager=$failed
if [ "$mode" = gateway ]; then
	enable_and_start runv8-dedicated.service
	dedicated=$failed
fi
[ "$labeled" = yes ] || echo "install.sh: SELinux labels could not be set (see above); a service may be refused its files" >&2
say_service runv8-manager "$manager" "the Pods it serves"
say_service runv8-dedicated "$dedicated" "dedicated Pods"
end_on_signals
if [ -n "$k3s" ]; then
	printf '%s\n' "$classes_yaml" | "$K3S" kubectl apply -f - --request-timeout=30s || classes=failed
fi
[ "$classes" = ok ] ||
	echo "install.sh: installed, but the RuntimeClasses could not be applied (kubectl's error is above); when the API of k3s answers, run install.sh again" >&2
[ "$manager$classes$dedicated" = ok ] || exit 1
# Without k3s on this node the cluster is left to its administrator.
if [ -z "$k3s" ]; then
	echo "install.sh: installed; $K3S is not an executable on this node, so apply the RuntimeClasses once, where an administrator's kubectl works: kubectl apply -f deploy/runtimeclass.yaml"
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
