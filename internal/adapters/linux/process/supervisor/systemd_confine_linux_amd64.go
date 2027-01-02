//go:build linux && amd64

package supervisor

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/godbus/dbus/v5"
	"golang.org/x/sys/unix"
)

// The values of the unit properties that are lists of structures, as
// StartTransientUnit takes them.
type (
	// unitFilter is (bas): an allow list, or with Allow false what is taken
	// out of it.
	unitFilter struct {
		Allow bool
		Names []string
	}
	// unitTmpfs is one entry of TemporaryFileSystem, a(ss).
	unitTmpfs struct{ Path, Options string }
	// unitBind is one entry of BindReadOnlyPaths, a(ssbt).
	unitBind struct {
		Source, Destination string
		IgnoreMissing       bool
		Flags               uint64
	}
)

// dedicatedConfinement is what sets a dedicated Host apart from every other
// Host and from the node: a dynamic user of its own, the node's files
// read-only or hidden, a system call filter and only internet sockets to make.
// Each property is one systemd 254 takes. exe, the gate, and host are bound
// back where they are, in case they are below a hidden directory. Where SELinux
// enforces, PID 1 may be refused the place to bind them at below /home, /root or
// /run/user: the unit then does not start.
func dedicatedConfinement(exe, host string) []unitProperty {
	v := dbus.MakeVariant
	// ProtectHome=tmpfs hides /home, /root and /run/user, but systemd before 257
	// drops the read-only mark it gives them: named here too, they are read-only
	// there as well.
	hidden := []string{"/run", "/var", "/tmp", "/var/tmp", "/dev/shm", "/home", "/root", "/run/user"}
	tmpfs := make([]unitTmpfs, len(hidden))
	for i, directory := range hidden {
		tmpfs[i] = unitTmpfs{directory, "ro"}
	}
	return []unitProperty{
		// systemd allocates the UID and GID and takes them back with the unit.
		{"DynamicUser", v(true)},
		{"ProtectSystem", v("strict")},
		{"ProtectHome", v("tmpfs")},
		{"PrivateDevices", v(true)},
		{"TemporaryFileSystem", v(tmpfs)},
		// What PrivateDevices and the above leave of the node's.
		{"InaccessiblePaths", v([]string{"-/dev/hugepages", "-/dev/pts", "-/dev/ptmx", "-/sys/fs/selinux"})},
		{"ProtectKernelTunables", v(true)},
		{"ProtectControlGroups", v(true)},
		{"BindReadOnlyPaths", v([]unitBind{{exe, exe, false, unix.MS_REC}, {host, host, false, unix.MS_REC}})},
		{"ProtectProc", v("invisible")},
		{"PrivateIPC", v(true)},
		// The allow list first: the second entry takes out of it. @pkey is for
		// V8, which protects its own code pages with it.
		{"SystemCallFilter", v(unitFilter{true, []string{"@system-service", "@pkey"}})},
		{"SystemCallFilter", v(unitFilter{false, []string{"@privileged", "@keyring", "@aio", "unshare", "setns",
			"process_vm_readv", "process_vm_writev", "userfaultfd"}})},
		{"SystemCallErrorNumber", v(int32(unix.EPERM))},
		{"SystemCallArchitectures", v([]string{"native"})},
		// The mask of the namespaces that may still be made: none.
		{"RestrictNamespaces", v(uint64(0))},
		{"RestrictSUIDSGID", v(true)},
		{"RestrictRealtime", v(true)},
		{"LockPersonality", v(true)},
		// Sockets the Manager hands over, and socketpair, are not judged here.
		{"RestrictAddressFamilies", v(unitFilter{true, []string{"AF_INET", "AF_INET6"}})},
	}
}

// othersMayExecute says whether the permission bits let a user with no file
// and no group of its own execute path, as a dynamic user in the unit of
// dedicatedConfinement. It only explains a start that failed. An ACL or a
// security module can refuse what this takes.
func othersMayExecute(path string) bool {
	for component := path; component != "/"; component = filepath.Dir(component) {
		// Below a hidden directory the unit makes the directories down to a
		// bound file itself, open to all.
		if component != path && madeByTheUnit(component) {
			continue
		}
		info, err := os.Stat(component)
		if err != nil || info.Mode()&0o001 == 0 {
			return false
		}
	}
	return true
}

// madeByTheUnit says whether directory is at or below one that
// dedicatedConfinement hides, so that the unit has its own in its place.
func madeByTheUnit(directory string) bool {
	for _, hidden := range []string{"/home", "/root", "/run", "/var", "/tmp", "/dev/shm"} {
		if directory == hidden || strings.HasPrefix(directory, hidden+"/") {
			return true
		}
	}
	return false
}
