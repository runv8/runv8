//go:build linux && amd64

package supervisor

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/godbus/dbus/v5"
	podcgroup "github.com/runv8/runv8/internal/adapters/linux/cgroup"
	systembus "github.com/runv8/runv8/internal/adapters/systemd"
	"golang.org/x/sys/unix"
)

// dedicatedGateSpec contains the exact values already selected by the owner,
// and pid, invocation, uid and gid once the Hello has told them. It does not
// create a unit or grant authority to replace an uncertain one.
type dedicatedGateSpec struct {
	unit, invocation            string
	pid                         int
	uid, gid                    uint32
	cpuQuota, cpuPeriod, memory uint64
}

type verifiedDedicatedGate struct {
	pidfd, parent, leaf *os.File
	leafIdentity        podcgroup.CGIdentity
	startTicks          uint64
}

func (g *verifiedDedicatedGate) Close() {
	if g == nil {
		return
	}
	if g.pidfd != nil {
		_ = g.pidfd.Close()
	}
	if g.parent != nil {
		_ = g.parent.Close()
	}
	if g.leaf != nil {
		_ = g.leaf.Close()
	}
}

func sameCGIdentity(a, b podcgroup.CGIdentity) bool {
	return a.Device == b.Device && a.Inode == b.Inode && a.MountID == b.MountID &&
		a.HandleType == b.HandleType && bytes.Equal(a.Handle, b.Handle)
}

func openCgroupDirectoryBeneath(parent *os.File, relative string) (*os.File, error) {
	fd, err := unix.Openat2(int(parent.Fd()), relative, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), relative), nil
}

func dedicatedCGIdentity(file *os.File) (podcgroup.CGIdentity, error) {
	var fs unix.Statfs_t
	if err := unix.Fstatfs(int(file.Fd()), &fs); err != nil {
		return podcgroup.CGIdentity{}, err
	}
	if fs.Type != unix.CGROUP2_SUPER_MAGIC {
		return podcgroup.CGIdentity{}, ErrIdentityMismatch
	}
	id, err := captureCgroupHandle(file, realCgroupHandleKernel{})
	if err != nil {
		return podcgroup.CGIdentity{}, err
	}
	return *id, nil
}

func dedicatedStatus(pid int, uid, gid uint32) error {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return err
	}
	return validateDedicatedStatus(data, uid, gid)
}

func validateDedicatedStatus(data []byte, uid, gid uint32) error {
	// Seccomp: 2 says that the process has a filter, not what it refuses.
	checks := map[string]bool{"Uid:": false, "Gid:": false, "Groups:": false, "NoNewPrivs:": false, "Seccomp:": false,
		"CapInh:": false, "CapPrm:": false, "CapEff:": false, "CapBnd:": false, "CapAmb:": false}
	seen := make(map[string]bool)
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		if _, ok := checks[fields[0]]; !ok {
			continue
		}
		if seen[fields[0]] {
			return ErrIdentityMismatch
		}
		seen[fields[0]] = true
		switch fields[0] {
		case "Uid:", "Gid:":
			want := uid
			if fields[0] == "Gid:" {
				want = gid
			}
			text := strconv.FormatUint(uint64(want), 10)
			checks[fields[0]] = len(fields) == 5 && fields[1] == text && fields[2] == text && fields[3] == text && fields[4] == text
		case "Groups:":
			checks[fields[0]] = true
			for _, group := range fields[1:] {
				if group != strconv.FormatUint(uint64(gid), 10) {
					checks[fields[0]] = false
				}
			}
		case "NoNewPrivs:":
			checks[fields[0]] = len(fields) == 2 && fields[1] == "1"
		case "Seccomp:":
			checks[fields[0]] = len(fields) == 2 && fields[1] == "2"
		default:
			checks[fields[0]] = len(fields) == 2 && len(fields[1]) == 16 && strings.Trim(fields[1], "0") == ""
		}
	}
	for _, ok := range checks {
		if !ok {
			return ErrIdentityMismatch
		}
	}
	return nil
}

func dedicatedGateExecutable(pid int) error {
	self, err := os.Stat("/proc/self/exe")
	if err != nil {
		return err
	}
	gate, err := os.Stat(fmt.Sprintf("/proc/%d/exe", pid))
	if err != nil {
		return err
	}
	if !os.SameFile(self, gate) {
		return ErrIdentityMismatch
	}
	return nil
}

func dedicatedLimits(leaf *os.File, spec dedicatedGateSpec) error {
	expected := map[string]string{
		"cpu.max":         fmt.Sprintf("%d %d", spec.cpuQuota, spec.cpuPeriod),
		"memory.max":      strconv.FormatUint(spec.memory, 10),
		"memory.swap.max": "0",
	}
	for name, want := range expected {
		value, err := readCgroupControlAt(int(leaf.Fd()), name)
		if err != nil {
			return err
		}
		if strings.Join(strings.Fields(string(value)), " ") != want {
			return fmt.Errorf("%s: %w", name, ErrIdentityMismatch)
		}
	}
	return nil
}

func dedicatedNamespace(target podcgroup.Target, pinned *os.File, pid int) error {
	if pinned == nil || target.NetworkNSPath == "" || !path.IsAbs(target.NetworkNSPath) || path.Clean(target.NetworkNSPath) != target.NetworkNSPath {
		return ErrIdentityMismatch
	}
	var fs unix.Statfs_t
	if err := unix.Fstatfs(int(pinned.Fd()), &fs); err != nil {
		return err
	}
	if fs.Type != unix.NSFS_MAGIC {
		return ErrIdentityMismatch
	}
	kind, err := unix.IoctlRetInt(int(pinned.Fd()), unix.NS_GET_NSTYPE)
	if err != nil {
		return err
	}
	if kind != unix.CLONE_NEWNET {
		return ErrIdentityMismatch
	}
	expected, err := pinned.Stat()
	if err != nil {
		return err
	}
	named, err := os.Stat(target.NetworkNSPath)
	if err != nil {
		return err
	}
	process, err := os.Stat(fmt.Sprintf("/proc/%d/ns/net", pid))
	if err != nil {
		return err
	}
	if !os.SameFile(expected, named) || !os.SameFile(expected, process) {
		return ErrIdentityMismatch
	}
	return nil
}

// dedicatedSystemdUnit reads the unit of the process behind pidfd over bus, whose
// context bounds every call.
func dedicatedSystemdUnit(bus *systembus.Conn, spec dedicatedGateSpec, group string, pidfd int) error {
	const manager = dbus.ObjectPath("/org/freedesktop/systemd1")
	var pidPath dbus.ObjectPath
	var unit string
	var invocation []byte
	body, err := bus.Call(manager, "org.freedesktop.systemd1.Manager.GetUnitByPIDFD", dbus.UnixFD(pidfd))
	if err != nil {
		return err
	}
	if err = dbus.Store(body, &pidPath, &unit, &invocation); err != nil {
		return err
	}
	expected, err := hex.DecodeString(spec.invocation)
	if err != nil {
		return err
	}
	if unit != spec.unit || !bytes.Equal(invocation, expected) {
		return ErrIdentityMismatch
	}
	var invocationPath dbus.ObjectPath
	if body, err = bus.Call(manager, "org.freedesktop.systemd1.Manager.GetUnitByInvocationID", expected); err != nil {
		return err
	}
	if err = dbus.Store(body, &invocationPath); err != nil {
		return err
	}
	var unitProps, serviceProps map[string]dbus.Variant
	if body, err = bus.Call(invocationPath, "org.freedesktop.DBus.Properties.GetAll", "org.freedesktop.systemd1.Unit"); err != nil {
		return err
	}
	if err = dbus.Store(body, &unitProps); err != nil {
		return err
	}
	if body, err = bus.Call(invocationPath, "org.freedesktop.DBus.Properties.GetAll", "org.freedesktop.systemd1.Service"); err != nil {
		return err
	}
	if err = dbus.Store(body, &serviceProps); err != nil {
		return err
	}
	if err = validateDedicatedServiceProperties(spec, group, expected, unitProps, serviceProps); err != nil {
		return err
	}
	// The gate's UID is that of the dynamic user the unit names. Where a fixed
	// account has the name systemd would give it, the unit runs as that account,
	// whose UID no dynamic user has: that is refused here.
	var name string
	if body, err = bus.Call(manager, "org.freedesktop.systemd1.Manager.LookupDynamicUserByUID", spec.uid); err != nil {
		return err
	}
	if err = dbus.Store(body, &name); err != nil {
		return err
	}
	if user, ok := serviceProps["User"].Value().(string); !ok || name == "" || user != name {
		return ErrIdentityMismatch
	}
	return nil
}

// errDedicatedUnitStarting says every identity fact matches and the unit is
// only still activating, or PID 1 has not yet taken in the user that the
// unit's process reported: the gate can say Hello a moment before either.
var errDedicatedUnitStarting = errors.New("the unit is still activating")

// unknownID is what the unit's UID and GID read until PID 1 knows them.
const unknownID = ^uint32(0)

func validateDedicatedServiceProperties(spec dedicatedGateSpec, group string, expected []byte, unitProps, serviceProps map[string]dbus.Variant) error {
	actual, ok := unitProps["InvocationID"].Value().([]byte)
	if !ok || !bytes.Equal(actual, expected) || unitProps["Id"].Value() != spec.unit || serviceProps["ControlGroup"].Value() != group ||
		serviceProps["Slice"].Value() != path.Base(path.Dir(group)) || serviceProps["Type"].Value() != "exec" ||
		serviceProps["Restart"].Value() != "no" || serviceProps["Delegate"].Value() != false || serviceProps["KillMode"].Value() != "control-group" ||
		serviceProps["DynamicUser"].Value() != true {
		return ErrIdentityMismatch
	}
	// A UID or GID that PID 1 has taken in and that is not the Hello's is
	// refused at once: only one it has not taken in yet is waited for.
	uid, gid := serviceProps["UID"].Value(), serviceProps["GID"].Value()
	if uid != unknownID && uid != spec.uid || gid != unknownID && gid != spec.gid {
		return ErrIdentityMismatch
	}
	if unitProps["ActiveState"].Value() == "activating" {
		return errDedicatedUnitStarting
	}
	if unitProps["ActiveState"].Value() != "active" || unitProps["SubState"].Value() != "running" ||
		serviceProps["MainPID"].Value() != uint32(spec.pid) {
		return ErrIdentityMismatch
	}
	if uid == unknownID || gid == unknownID {
		return errDedicatedUnitStarting
	}
	return nil
}

// readDedicatedUnit is dedicatedSystemdUnit that waits out a unit that is only
// still starting (errDedicatedUnitStarting), until ctx ends.
func readDedicatedUnit(ctx context.Context, bus *systembus.Conn, spec dedicatedGateSpec, group string, pidfd int) error {
	for wait := 2 * time.Millisecond; ; wait = min(2*wait, 64*time.Millisecond) {
		err := dedicatedSystemdUnit(bus, spec, group, pidfd)
		if !errors.Is(err, errDedicatedUnitStarting) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
}

func dedicatedGateLive(pidfd, pid int, start uint64) error {
	if err := unix.PidfdSendSignal(pidfd, 0, nil, 0); err != nil {
		return err
	}
	actualStart, err := processStartTime(pid)
	if err != nil {
		return err
	}
	if actualStart != start {
		return ErrIdentityMismatch
	}
	dead, err := pollPidfd(pidfd, 0)
	if err != nil {
		return fmt.Errorf("%w: poll pidfd: %v", ErrLivenessUnknown, err)
	}
	if dead {
		return ErrNotLive
	}
	return nil
}

func dedicatedPlacement(ctx context.Context, bus *systembus.Conn, mount, parent, leaf, netns *os.File, target podcgroup.Target, spec dedicatedGateSpec, pidfd int, leafID podcgroup.CGIdentity, start uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := unix.PidfdSendSignal(pidfd, 0, nil, 0); err != nil {
		return err
	}
	actualStart, err := processStartTime(spec.pid)
	if err != nil {
		return err
	}
	if actualStart != start {
		return ErrIdentityMismatch
	}
	if err = readDedicatedUnit(ctx, bus, spec, path.Join(target.Path, spec.unit), pidfd); err != nil {
		return err
	}
	parentID, err := dedicatedCGIdentity(parent)
	if err != nil {
		return err
	}
	if !sameCGIdentity(parentID, target.Identity) {
		return ErrIdentityMismatch
	}
	currentParent, err := openCgroupDirectoryBeneath(mount, strings.TrimPrefix(target.Path, "/"))
	if err != nil {
		return err
	}
	currentParentID, err := dedicatedCGIdentity(currentParent)
	currentParent.Close()
	if err != nil {
		return err
	}
	if !sameCGIdentity(currentParentID, target.Identity) {
		return ErrIdentityMismatch
	}
	currentLeaf, err := openCgroupDirectoryBeneath(parent, spec.unit)
	if err != nil {
		return err
	}
	currentLeafID, err := dedicatedCGIdentity(currentLeaf)
	currentLeaf.Close()
	if err != nil {
		return err
	}
	if !sameCGIdentity(currentLeafID, leafID) {
		return ErrIdentityMismatch
	}
	actualLeafID, err := dedicatedCGIdentity(leaf)
	if err != nil {
		return err
	}
	if !sameCGIdentity(actualLeafID, leafID) {
		return ErrIdentityMismatch
	}
	group := path.Join(target.Path, spec.unit)
	cg, err := os.ReadFile(fmt.Sprintf("/proc/%d/cgroup", spec.pid))
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(cg)) != "0::"+group {
		return ErrIdentityMismatch
	}
	singleGate := false
	err = walkCgroupIDs(ctx, int(leaf.Fd()), "cgroup.procs", func(pid int) bool {
		if singleGate || pid != spec.pid {
			singleGate = false
			return false
		}
		singleGate = true
		return true
	})
	if err != nil {
		return err
	}
	if !singleGate {
		return ErrIdentityMismatch
	}
	if err = dedicatedLimits(leaf, spec); err != nil {
		return err
	}
	if err = dedicatedStatus(spec.pid, spec.uid, spec.gid); err != nil {
		return err
	}
	if err = dedicatedGateExecutable(spec.pid); err != nil {
		return err
	}
	if err = dedicatedNamespace(target, netns, spec.pid); err != nil {
		return err
	}
	if err = readDedicatedUnit(ctx, bus, spec, group, pidfd); err != nil {
		return err
	}
	if err = dedicatedGateLive(pidfd, spec.pid, start); err != nil {
		return err
	}
	return ctx.Err()
}

// hasDeadline says whether ctx exists and ends by itself: the wait for the
// gate's Hello and the connection to systemd both have to end.
func hasDeadline(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	_, ok := ctx.Deadline()
	return ok
}

// validDedicatedGateSpec checks what is known before the Hello: the unit and
// its limits. pid, invocation, uid and gid come from the Hello.
func validDedicatedGateSpec(spec dedicatedGateSpec, target podcgroup.Target) bool {
	return spec.cpuQuota != 0 && spec.cpuPeriod != 0 && spec.memory != 0 &&
		spec.unit != "" && strings.IndexByte(spec.unit, 0) < 0 && path.Base(spec.unit) == spec.unit && strings.HasSuffix(spec.unit, ".service") &&
		target.Path != "/" && path.IsAbs(target.Path) && path.Clean(target.Path) == target.Path && target.Slice != "" && path.Base(target.Path) == target.Slice
}

// placeDedicatedGate is the first stage of a commit: it waits for the gate's
// Hello on channel, takes the pid, the invocation and the sender's uid and gid
// from it, and has PID 1 and the kernel confirm that the process behind the
// Hello's pidfd is the unit's gate, run as the unit's dynamic user and
// confined, placed under target with the limits in spec. It sends nothing to
// the gate. ctx must have a deadline: it bounds the wait for the Hello and the
// one connection to systemd that serves every unit check. The returned spec has
// pid, invocation, uid and gid filled in once a Hello was taken, also where a
// later check fails; any failure leaves the generation uncommitted.
func placeDedicatedGate(ctx context.Context, channel *net.UnixConn, mount, netns *os.File, target podcgroup.Target, spec dedicatedGateSpec) (_ systemdGateHello, _ dedicatedGateSpec, _ *verifiedDedicatedGate, err error) {
	var noHello systemdGateHello
	if !hasDeadline(ctx) || channel == nil || mount == nil || netns == nil || !validDedicatedGateSpec(spec, target) {
		return noHello, spec, nil, ErrInvalidConfig
	}
	if err = ctx.Err(); err != nil {
		return noHello, spec, nil, err
	}
	hello, sender, pidfd, err := receiveSystemdGateHello(ctx, channel)
	if err != nil {
		return noHello, spec, nil, err
	}
	spec.pid, spec.invocation = hello.PID, hello.Invocation
	spec.uid, spec.gid = sender.Uid, sender.Gid
	result := &verifiedDedicatedGate{pidfd: os.NewFile(uintptr(pidfd), "gate-pidfd")}
	success := false
	defer func() {
		if !success {
			result.Close()
		}
	}()
	// Not root and no fixed account: a UID and GID of systemd's dynamic range.
	if !IsDynamicID(int(spec.uid)) || !IsDynamicID(int(spec.gid)) {
		return noHello, spec, nil, ErrIdentityMismatch
	}
	var fs unix.Statfs_t
	if err = unix.Fstatfs(int(mount.Fd()), &fs); err != nil {
		return noHello, spec, nil, err
	}
	if fs.Type != unix.CGROUP2_SUPER_MAGIC {
		return noHello, spec, nil, ErrIdentityMismatch
	}
	result.parent, err = openCgroupDirectoryBeneath(mount, strings.TrimPrefix(target.Path, "/"))
	if err != nil {
		return noHello, spec, nil, err
	}
	parentID, err := dedicatedCGIdentity(result.parent)
	if err != nil {
		return noHello, spec, nil, err
	}
	if !sameCGIdentity(parentID, target.Identity) {
		return noHello, spec, nil, ErrIdentityMismatch
	}
	result.leaf, err = openCgroupDirectoryBeneath(result.parent, spec.unit)
	if err != nil {
		return noHello, spec, nil, err
	}
	result.leafIdentity, err = dedicatedCGIdentity(result.leaf)
	if err != nil {
		return noHello, spec, nil, err
	}
	result.startTicks, err = processStartTime(spec.pid)
	if err != nil {
		return noHello, spec, nil, err
	}
	// The private socket of PID 1, checked to be PID 1: see package systembus.
	bus, err := openSystemBus(ctx)
	if err != nil {
		return noHello, spec, nil, err
	}
	defer bus.Close()
	if err = dedicatedPlacement(ctx, bus, mount, result.parent, result.leaf, netns, target, spec, pidfd, result.leafIdentity, result.startTicks); err != nil {
		return noHello, spec, nil, err
	}
	success = true
	return hello, spec, result, nil
}
