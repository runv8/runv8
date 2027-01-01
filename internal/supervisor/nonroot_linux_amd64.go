//go:build linux && amd64

package supervisor

import (
	"errors"
	"path/filepath"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

func validHostIdentity(c *HostIdentity) bool {
	if c.UID <= 0 || c.GID <= 0 || uint64(c.UID) >= 1<<32-1 || uint64(c.GID) >= 1<<32-1 {
		return false
	}
	return validHostSockets(HostSockets{Control: c.ControlSocket, Invoke: c.InvokeSocket})
}

func validHostSockets(s HostSockets) bool {
	for _, p := range []string{s.Control, s.Invoke} {
		if !filepath.IsAbs(p) || filepath.Clean(p) != p || strings.IndexByte(p, 0) >= 0 || filepath.Base(p) == "." {
			return false
		}
	}
	return s.Control != s.Invoke && filepath.Dir(s.Control) == filepath.Dir(s.Invoke)
}

// Called only by the committed gate on a locked OS thread. The directory and
// any socket names remain owned by the recorded writer's retirement protocol.
func prepareNonrootHost(c *HostIdentity) error {
	if unix.Geteuid() != 0 {
		return errors.New("gate is not root")
	}
	// The same bind as a dedicated Host's (bindHostListeners): both paths hand
	// the Host two listening sockets made here, as root, in its private directory.
	listeners, err := bindHostListeners(HostSockets{Control: c.ControlSocket, Invoke: c.InvokeSocket})
	if err != nil {
		return err
	}
	fds := [2]int{-1, -1}
	defer func() {
		for _, fd := range fds {
			if fd >= 0 {
				_ = unix.Close(fd)
			}
		}
	}()
	// The placeholders keep the runtime from allocating 6 or 7. Duplicate both
	// sources above them before replacing either placeholder.
	for i, listener := range listeners {
		fd, e := unix.FcntlInt(listener.Fd(), unix.F_DUPFD_CLOEXEC, 8)
		if e != nil {
			for _, l := range listeners {
				_ = l.Close()
			}
			return e
		}
		fds[i] = fd
	}
	for _, listener := range listeners {
		_ = listener.Close()
	}
	for i, fd := range fds {
		if err = unix.Dup3(fd, 6+i, 0); err != nil {
			return err
		}
	}
	if err = unix.Prctl(unix.PR_CAP_AMBIENT, unix.PR_CAP_AMBIENT_CLEAR_ALL, 0, 0, 0); err != nil {
		return err
	}
	for cap := 0; cap <= unix.CAP_LAST_CAP; cap++ {
		ambient, e := unix.PrctlRetInt(unix.PR_CAP_AMBIENT, unix.PR_CAP_AMBIENT_IS_SET, uintptr(cap), 0, 0)
		if e != nil || ambient != 0 {
			return errors.New("ambient capability remains")
		}
		if err = unix.Prctl(unix.PR_CAPBSET_DROP, uintptr(cap), 0, 0, 0); err != nil {
			return err
		}
		v, e := unix.PrctlRetInt(unix.PR_CAPBSET_READ, uintptr(cap), 0, 0, 0)
		if e != nil || v != 0 {
			return errors.New("capability bounding set remains")
		}
	}
	if _, _, e := syscall.RawSyscall(syscall.SYS_SETGROUPS, 0, 0, 0); e != 0 {
		return e
	}
	if _, _, e := syscall.RawSyscall(syscall.SYS_SETRESGID, uintptr(c.GID), uintptr(c.GID), uintptr(c.GID)); e != 0 {
		return e
	}
	if _, _, e := syscall.RawSyscall(syscall.SYS_SETRESUID, uintptr(c.UID), uintptr(c.UID), uintptr(c.UID)); e != 0 {
		return e
	}
	hdr := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	data := [2]unix.CapUserData{}
	if err = unix.Capset(&hdr, &data[0]); err != nil {
		return err
	}
	if err = unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		return err
	}
	if err = unix.Capget(&hdr, &data[0]); err != nil {
		return err
	}
	if data != [2]unix.CapUserData{} {
		return errors.New("capabilities remain")
	}
	r, e, s := unix.Getresuid()
	if uint32(r) != uint32(c.UID) || uint32(e) != uint32(c.UID) || uint32(s) != uint32(c.UID) {
		return errors.New("UID remains")
	}
	r, e, s = unix.Getresgid()
	if uint32(r) != uint32(c.GID) || uint32(e) != uint32(c.GID) || uint32(s) != uint32(c.GID) {
		return errors.New("GID remains")
	}
	groups, err := unix.Getgroups()
	if err != nil || len(groups) != 0 {
		return errors.New("supplementary groups remain")
	}
	nnp, err := unix.PrctlRetInt(unix.PR_GET_NO_NEW_PRIVS, 0, 0, 0, 0)
	if err != nil || nnp != 1 {
		return errors.New("no_new_privs not set")
	}
	return nil
}
