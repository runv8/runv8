package wiring

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"golang.org/x/sys/unix"
)

const delegateMemoryEnv = "RUNV8_DELEGATE_MEMORY"

func claimSupervisorCgroupFD(options managerOptions) (*os.File, error) {
	fd := options.supervisorCgroupFD
	if fd == 0 {
		return nil, nil
	}
	// The readiness ABI uses descriptor 3. systemd activation descriptors
	// start there too and belong to the process identified by LISTEN_PID.
	const firstPassedFD = 3
	listenCount, _ := strconv.ParseUint(os.Getenv("LISTEN_FDS"), 10, 31)
	if (fd == firstPassedFD && options.managerReady) ||
		(os.Getenv("LISTEN_PID") == strconv.Itoa(os.Getpid()) && uint64(fd-firstPassedFD) < listenCount) {
		return nil, errors.New("descriptor is reserved for readiness or socket activation")
	}
	flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
	if err != nil {
		return nil, err
	}
	if flags&unix.FD_CLOEXEC != 0 {
		return nil, errors.New("descriptor was not inherited across exec")
	}
	if _, err := supervisor.CgroupDirectoryID(fd); err != nil {
		return nil, err
	}
	owned, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, firstPassedFD+1)
	if err != nil {
		return nil, err
	}
	if err := unix.Close(fd); err != nil {
		_ = unix.Close(owned)
		return nil, err
	}
	return os.NewFile(uintptr(owned), "inherited supervisor cgroup"), nil
}

// Startup owns these descriptors until the Supervisor takes its own. If old
// cgroups need background cleanup, it retains a separate subtree descriptor.
type startupCgroup struct {
	root, mount *os.File
	canonical   string
	unit        string
	reclaim     bool
}

func (scope *startupCgroup) close() error {
	return errors.Join(closeStartupFile(&scope.root), closeStartupFile(&scope.mount))
}

func closeStartupFile(file **os.File) error {
	if *file == nil {
		return nil
	}
	owned := *file
	*file = nil
	return owned.Close()
}

func prepareStartupCgroup(ctx context.Context, options managerOptions, delegatedUnit string, inherited **os.File) (_ *startupCgroup, err error) {
	const mountPath = supervisor.CgroupMountPath
	fd, err := openAbsoluteDirectoryNoFollow(mountPath)
	if err != nil {
		return nil, fmt.Errorf("open cgroup hierarchy: %w", err)
	}
	scope := &startupCgroup{mount: os.NewFile(uintptr(fd), mountPath)}
	defer func() {
		if err != nil {
			_ = scope.close()
		}
	}()
	if membership, err := supervisor.CgroupMemberPath(fd, mountPath); err != nil || membership != "/" {
		return nil, errors.Join(errors.New("/sys/fs/cgroup does not expose the cgroup v2 hierarchy root"), err)
	}
	own, err := ownCgroupMembership()
	if err != nil {
		return nil, fmt.Errorf("read Manager membership: %w", err)
	}
	selfFD, err := openHierarchyCgroup(fd, own)
	if err != nil {
		return nil, fmt.Errorf("open Manager membership in the cgroup hierarchy: %w", err)
	}
	_ = unix.Close(selfFD)
	if err := checkManagerContext(ctx); err != nil {
		return nil, err
	}
	if delegatedUnit != "" {
		scope.unit = delegatedUnit
		scope.canonical = options.supervisorCgroup
		scope.root, err = prepareDelegatedMemory(ctx, fd, own, delegatedUnit, options.supervisorCgroup)
		scope.reclaim = !options.gateway
	} else {
		scope.root, scope.canonical, err = openStartupCgroup(fd, options.supervisorCgroup, own)
		if err == nil && *inherited != nil {
			err = sameCgroup(*inherited, scope.root)
			closeErr := closeStartupFile(inherited)
			if err != nil {
				return nil, fmt.Errorf("--supervisor-cgroup-fd and configured subtree differ: %w", err)
			}
			if closeErr != nil {
				return nil, fmt.Errorf("close inherited supervisor cgroup: %w", closeErr)
			}
			scope.reclaim = true
		}
	}
	if err != nil {
		return nil, err
	}
	rootFD := int(scope.root.Fd())
	if err := requireMemoryController(rootFD, "cgroup.controllers"); err != nil {
		return nil, err
	}
	if !options.dedicated {
		if err := requireMemoryController(rootFD, "cgroup.subtree_control"); err != nil {
			return nil, err
		}
	}
	if options.gateway {
		if delegatedUnit == "" {
			// A custom Gateway without the wrapper retains its service-local,
			// non-destructive scope check.
			unit := own
			for unit != "/" && !strings.HasSuffix(filepath.Base(unit), ".service") {
				unit = filepath.Dir(unit)
			}
			if unit == "/" || !strings.HasPrefix(scope.canonical, filepath.Join(mountPath, unit)+"/") {
				return nil, errors.New("gateway supervisor subtree must be inside its own service")
			}
		}
		populated, err := supervisor.StartupCgroupPopulation(rootFD)
		if err != nil {
			return nil, fmt.Errorf("read gateway supervisor subtree population: %w", err)
		}
		if populated {
			return nil, errors.New("gateway supervisor subtree is populated")
		}
	} else if !scope.reclaim {
		if err := requireUnusedCgroup(ctx, scope.root); err != nil {
			return nil, err
		}
	}
	if delegatedUnit == "" {
		if err := supervisor.RejectNestedCgroupMounts(scope.canonical, options.supervisorCgroup); err != nil {
			return nil, err
		}
	}
	if err := checkManagerContext(ctx); err != nil {
		return nil, err
	}
	return scope, nil
}

func ownCgroupMembership() (string, error) {
	data, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return "", err
	}
	member, found := "", false
	for line := range strings.SplitSeq(string(data), "\n") {
		if path, ok := strings.CutPrefix(line, "0::"); ok {
			if found || !validManagerOptionPath(path) {
				return "", errors.New("invalid unified cgroup membership")
			}
			member, found = path, true
		}
	}
	if !found {
		return "", errors.New("no unified cgroup membership")
	}
	return member, nil
}

func openHierarchyCgroup(mountFD int, member string) (int, error) {
	relative := strings.TrimPrefix(member, "/")
	if relative == "" {
		relative = "."
	}
	return supervisor.OpenCgroupAt(mountFD, relative, unix.O_RDONLY|unix.O_DIRECTORY)
}

func sameCgroup(first, second *os.File) error {
	expected, err := supervisor.CgroupDirectoryID(int(first.Fd()))
	if err != nil {
		return err
	}
	actual, err := supervisor.CgroupDirectoryID(int(second.Fd()))
	if err != nil {
		return err
	}
	if expected != actual {
		return errors.New("cgroup directory identity differs")
	}
	return nil
}

func openStartupCgroup(mountFD int, configured, own string) (*os.File, string, error) {
	fd, err := openAbsoluteDirectoryNoFollow(configured)
	if err != nil {
		return nil, "", err
	}
	alias := os.NewFile(uintptr(fd), configured)
	defer alias.Close()
	member, err := supervisor.CgroupMemberPath(fd, configured)
	if err != nil {
		return nil, "", err
	}
	if !validManagerOptionPath(member) || member == "/" || own == member || strings.HasPrefix(own, member+"/") {
		return nil, "", fmt.Errorf("cgroup %q does not exclude Manager membership %q", member, own)
	}
	canonical := filepath.Join(supervisor.CgroupMountPath, member)
	canonicalFD, err := openHierarchyCgroup(mountFD, member)
	if err != nil {
		return nil, "", fmt.Errorf("open canonical hierarchy path %q: %w", canonical, err)
	}
	root := os.NewFile(uintptr(canonicalFD), canonical)
	if err := sameCgroup(alias, root); err != nil {
		_ = root.Close()
		return nil, "", err
	}
	return root, canonical, nil
}

func requireMemoryController(fd int, name string) error {
	control, err := supervisor.OpenCgroupControl(fd, name, unix.O_RDONLY)
	if err != nil {
		return fmt.Errorf("open %s: %w", name, err)
	}
	data, err := io.ReadAll(control)
	if err = errors.Join(err, control.Close()); err != nil {
		return fmt.Errorf("read %s: %w", name, err)
	}
	if !slices.Contains(strings.Fields(string(data)), "memory") {
		return fmt.Errorf("memory controller is missing from %s", name)
	}
	return nil
}

func requireUnusedCgroup(ctx context.Context, root *os.File) error {
	fd := int(root.Fd())
	populated, err := supervisor.StartupCgroupPopulation(fd)
	if err != nil {
		return err
	}
	busy := errors.New("a populated subtree or existing child cgroup requires the delegation wrapper or --supervisor-cgroup-fd")
	if populated {
		return busy
	}
	listFD, err := supervisor.OpenCgroupAt(fd, ".", unix.O_RDONLY|unix.O_DIRECTORY)
	if err != nil {
		return err
	}
	list := os.NewFile(uintptr(listFD), root.Name())
	defer list.Close()
	for {
		if err := checkManagerContext(ctx); err != nil {
			return err
		}
		entries, err := list.ReadDir(cgroupBatch)
		for _, entry := range entries {
			if entry.IsDir() {
				return busy
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func prepareDelegatedMemory(ctx context.Context, mountFD int, own, unit, configured string) (_ *os.File, err error) {
	const managerSubgroup, supervisorSubgroup = "manager", "supervisor"
	unitMember := filepath.Dir(own)
	if filepath.Base(own) != managerSubgroup || unitMember == "/" ||
		unit != filepath.Join(supervisor.CgroupMountPath, unitMember) ||
		configured != filepath.Join(unit, supervisorSubgroup) {
		return nil, errors.New("delegation requires the Manager in its unit's manager subgroup and the configured supervisor sibling")
	}
	if err := supervisor.VerifyManagerDelegation(ctx, unitMember, managerSubgroup); err != nil {
		return nil, fmt.Errorf("verify systemd delegation: %w", err)
	}
	unitFD, err := openHierarchyCgroup(mountFD, unitMember)
	if err != nil {
		return nil, err
	}
	defer unix.Close(unitFD)
	if err := supervisor.RejectNestedCgroupMounts(unit); err != nil {
		return nil, err
	}
	if err := requireMemoryController(unitFD, "cgroup.controllers"); err != nil {
		return nil, err
	}
	unitControl, err := supervisor.OpenCgroupControl(unitFD, "cgroup.subtree_control", unix.O_WRONLY)
	if err != nil {
		return nil, err
	}
	defer unitControl.Close()
	openSupervisor := func() (int, error) {
		return supervisor.OpenCgroupAt(unitFD, supervisorSubgroup, unix.O_RDONLY|unix.O_DIRECTORY)
	}
	rootFD, err := openSupervisor()
	if errors.Is(err, unix.ENOENT) {
		if err = checkManagerContext(ctx); err != nil {
			return nil, err
		}
		if err = unix.Mkdirat(unitFD, supervisorSubgroup, 0o777); err != nil && !errors.Is(err, unix.EEXIST) {
			return nil, err
		}
		rootFD, err = openSupervisor()
	}
	if err != nil {
		return nil, err
	}
	root := os.NewFile(uintptr(rootFD), configured)
	defer func() {
		if err != nil {
			_ = root.Close()
		}
	}()
	subtreeControl, err := supervisor.OpenCgroupControl(rootFD, "cgroup.subtree_control", unix.O_WRONLY)
	if err != nil {
		return nil, err
	}
	defer subtreeControl.Close()
	for _, control := range []*os.File{unitControl, subtreeControl} {
		if err := checkManagerContext(ctx); err != nil {
			return nil, err
		}
		if _, err := control.WriteString("+memory\n"); err != nil {
			return nil, fmt.Errorf("enable delegated memory controller: %w", err)
		}
	}
	return root, nil
}
