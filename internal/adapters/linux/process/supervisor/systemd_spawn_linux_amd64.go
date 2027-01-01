//go:build linux && amd64

package supervisor

import (
	"context"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/runv8/runv8/internal/adapters/records/dedicatedjournal"
	"golang.org/x/sys/unix"
)

// dedicatedResources maps the limits of a Pod onto what its Host's unit
// enforces: the CPU quota over its period and MemoryMax. The memory limit comes
// in whole pages, as the kernel keeps memory.max, so the journal, the unit's
// MemoryMax and what is read back from the cgroup all carry the same value. A
// limit that is zero, or a memory limit that is not in whole pages, is refused.
func dedicatedResources(pod DedicatedPod) (quota, period, memory uint64, err error) {
	if pod.CPUQuotaMicros == 0 || pod.CPUPeriodMicros == 0 || pod.MemoryBytes == 0 || pod.MemoryBytes%uint64(os.Getpagesize()) != 0 {
		return 0, 0, 0, ErrInvalidConfig
	}
	return pod.CPUQuotaMicros, pod.CPUPeriodMicros, pod.MemoryBytes, nil
}

// SpawnDedicated starts a dedicated Host: a transient unit placed in its Pod's
// cgroup, run as a dynamic user that systemd gives the unit and confined by the
// unit's settings (dedicatedUnitProperties), with the Pod's limits and network
// namespace. The order is the dedicated journal's Reserve, the unit's
// submission and commit (submitDedicated), then the Host's READY; the Host is
// returned as a ProcessIdentity whose cgroup is the unit's leaf below the Pod.
//
// The Host's listeners are bound here, as root, at cfg.DedicatedSockets and
// handed over with the COMMIT, exactly as the shared path hands them over: the
// Host, a different user, could not bind them in the Manager's private
// directory. Without those paths, with a cfg.HostIdentity, or without a
// journal, nothing is started: ErrInvalidConfig.
//
// A failure leaves nothing started, or ErrUncertainSpawn when the cleanup could
// not prove that: the identity returned with it names the generation (its
// SpawnID and the unit's cgroup path), the Supervisor keeps its record and the
// owner ends it by that SpawnID (SettleFailedSpawn); the journal keeps the
// generation, closed to a new one on the Pod, until then. The caller's context bounds the start;
// the cleanup has a budget of its own, so the call takes at most the startup
// budget (MaxStartupTimeout at most) plus dedicatedSettleBudget.
func (s *Supervisor) SpawnDedicated(ctx context.Context, cfg ProcessConfig, pod DedicatedPod) (_ ProcessIdentity, spawnErr error) {
	if s == nil || s.state == nil || s.state.cfg.DedicatedJournal == nil || cfg.HostIdentity != nil || !validHostSockets(cfg.DedicatedSockets) {
		return ProcessIdentity{}, ErrInvalidConfig
	}
	stage := "validate"
	identity := ProcessIdentity{Role: cfg.Role, SubjectID: cfg.SubjectID}
	defer func() {
		if spawnErr != nil && s.state.cfg.Diag != nil {
			s.logSpawnFailed(identity, stage, spawnErr)
		}
	}()
	s.state.mu.Lock()
	closed := s.state.closed
	s.state.mu.Unlock()
	if closed {
		return ProcessIdentity{}, ErrInvalidConfig
	}
	if ctx == nil {
		ctx = context.Background()
	}
	budget, err := startupBudget(cfg.StartupTimeout)
	if err != nil {
		return ProcessIdentity{}, err
	}
	if err := s.validateProcessConfig(&cfg); err != nil {
		return ProcessIdentity{}, err
	}
	quota, period, memory, err := dedicatedResources(pod)
	if err != nil {
		return ProcessIdentity{}, err
	}
	target := pod.Target
	if target.NetworkNSPath == "" || target.NetworkNSDevice == 0 || target.NetworkNSInode == 0 {
		return ProcessIdentity{}, ErrInvalidConfig
	}
	spawnID, err := freshSpawnID()
	if err != nil {
		return ProcessIdentity{}, err
	}
	unit := "runv8-app-" + spawnID + ".service"
	leafPath := strings.TrimPrefix(path.Join(target.Path, unit), "/")
	identity.SpawnID, identity.ManagerBootID, identity.CgroupPath = spawnID, s.state.cfg.ManagerBootID, leafPath
	startCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()

	mountFD, err := unix.FcntlInt(s.state.mount.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return ProcessIdentity{}, err
	}
	mount := os.NewFile(uintptr(mountFD), "cgroup-mount")
	defer mount.Close()
	netns, err := os.Open(target.NetworkNSPath)
	if err != nil {
		return ProcessIdentity{}, err
	}
	defer netns.Close()
	listeners, err := bindHostListeners(cfg.DedicatedSockets)
	if err != nil {
		return ProcessIdentity{}, err
	}
	defer func() {
		for _, listener := range listeners {
			_ = listener.Close()
		}
	}()
	readyRead, readyWrite, err := os.Pipe()
	if err != nil {
		return ProcessIdentity{}, err
	}
	defer readyRead.Close()

	stage = "start"
	record := dedicatedjournal.Record{
		Sandbox: pod.Sandbox, Task: pod.Task, SpawnID: spawnID, Unit: unit, Pod: target,
		Config: dedicatedjournal.StartConfig{
			Executable: cfg.Executable, Args: append(append([]string(nil), cfg.Args...), managedListenersFlag), Env: cfg.Env, WorkingDir: cfg.WorkingDir,
			NetworkDevice: target.NetworkNSDevice, NetworkInode: target.NetworkNSInode,
			CPUQuota: quota, CPUPeriod: period, MemoryBytes: memory,
		},
	}
	// The Supervisor's table names the generation from here on, so that every
	// way this start can end is answered by the calls the Manager makes by
	// SpawnID (SettleFailedSpawn first among them).
	process := ProcessRecord{
		SchemaVersion: ProcessRecordSchemaVersion, KernelBootID: s.state.kernelBootID,
		SpawnID: spawnID, Role: cfg.Role, SubjectID: cfg.SubjectID,
		ManagerBootID: s.state.cfg.ManagerBootID, CgroupPath: leafPath, State: StateIntent,
	}
	if process.Validate() != nil {
		return ProcessIdentity{}, ErrInvalidConfig // a record the table could not hold is never stored
	}
	s.putRecord(process)
	started, err := submitDedicated(startCtx, dedicatedStart{
		Journal: s.state.cfg.DedicatedJournal, Observer: s.DedicatedObserver(), Killer: s.DedicatedKiller(),
		Record: record,
		Mount:  mount, NetNS: netns, Ready: readyWrite, Listeners: listeners,
	})
	if err != nil {
		if errors.Is(err, ErrUncertainSpawn) {
			// The journal keeps the generation: the identity names it for the
			// owner, who settles it by SpawnID.
			return partialIdentity(identity), err
		}
		s.removeRecord(spawnID)
		return ProcessIdentity{}, err
	}
	defer started.Gate.Close()

	// The Host is committed: from here a failure ends its unit.
	stage = "ready"
	leaf := started.Gate.leafIdentity
	identity.PID, identity.StartTimeTicks = started.PID, started.Gate.startTicks
	identity.CgroupDevice, identity.CgroupInode = leaf.Device, leaf.Inode
	process.PID, process.StartTimeTicks = identity.PID, identity.StartTimeTicks
	process.CgroupDevice, process.CgroupInode = identity.CgroupDevice, identity.CgroupInode
	process.CgroupIdentity = &leaf
	process.State = StateCommitted
	if err := identity.Validate(); err != nil || process.Validate() != nil {
		return s.failCommittedDedicated(ctx, started, identity, errors.Join(ErrIdentityMismatch, err))
	}
	// Committed before anything else can fail: a Host that is up must be found
	// as one (and killed) by whoever settles this SpawnID.
	s.putRecord(process)
	pidfd, err := unix.FcntlInt(started.Gate.pidfd.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return s.failCommittedDedicated(ctx, started, identity, err)
	}
	s.state.mu.Lock()
	if s.state.active == nil {
		s.state.mu.Unlock()
		_ = unix.Close(pidfd)
		return s.failCommittedDedicated(ctx, started, identity, ErrInvalidConfig)
	}
	s.state.active[spawnID] = &managedProcess{identity: identity, pidfd: pidfd}
	s.state.mu.Unlock()
	// A Host that could not enter its working directory or be executed says so
	// in place of READY: the failure names the step (dedicatedAccessError).
	if err := awaitDedicatedReady(startCtx, readyRead); err != nil {
		return s.failCommittedDedicated(ctx, started, identity, err)
	}
	if err := dedicatedGateLive(int(started.Gate.pidfd.Fd()), started.PID, started.Gate.startTicks); err != nil {
		return s.failCommittedDedicated(ctx, started, identity, err)
	}
	s.state.mu.Lock()
	if current := s.state.active[spawnID]; current != nil {
		current.ready = true
	}
	s.state.mu.Unlock()
	if err := s.CheckLive(startCtx, identity); err != nil {
		return s.failCommittedDedicated(ctx, started, identity, err)
	}
	// The Host lives on its own: the unit keeps the generation's lock open, so
	// this Reservation is no longer needed to keep the record from being ended.
	_ = started.Reservation.Close()
	return identity, nil
}

// failCommittedDedicated ends a committed Host that did not come live. A Host
// ended and proven gone leaves nothing (the start was never an identity); one
// that could not be ended in time is returned as an uncertain spawn that names
// it, and its record stays for the Manager's end of it.
func (s *Supervisor) failCommittedDedicated(parent context.Context, started *dedicatedStarted, identity ProcessIdentity, cause error) (ProcessIdentity, error) {
	err := s.endCommittedDedicated(parent, started, identity.SpawnID, cause)
	if errors.Is(err, ErrUncertainSpawn) {
		return partialIdentity(identity), err
	}
	s.removeRecord(identity.SpawnID)
	s.closeActive(identity.SpawnID)
	return ProcessIdentity{}, err
}

// awaitDedicatedReady reads the Host's READY: exactly one byte 'R', or the
// errno the gate reports when it could not enter the Host's working directory
// or execute the Host.
func awaitDedicatedReady(ctx context.Context, ready *os.File) error {
	result := make(chan []byte, 1)
	go func() {
		data, _ := io.ReadAll(io.LimitReader(ready, 16))
		result <- data
	}()
	var data []byte
	select {
	case data = <-result:
	case <-ctx.Done():
		_ = ready.Close()
		return ctx.Err()
	}
	if len(data) == 3 && (data[0] == gateExecFailed || data[0] == gateChdirFailed) {
		if errno := syscall.Errno(uint16(data[1]) | uint16(data[2])<<8); errno > 0 && errno <= 4095 {
			if data[0] == gateChdirFailed {
				return &dedicatedAccessError{stage: "chdir", resource: "host_working_directory", errno: errno}
			}
			return &dedicatedAccessError{stage: "exec", resource: "host_executable", errno: errno}
		}
	}
	if len(data) != 1 || data[0] != readyByte {
		return errors.New("child did not send exactly one READY byte")
	}
	return nil
}

// endCommittedDedicated ends a Host whose COMMIT was sent and that did not
// come READY: it kills every process in the unit's leaf cgroup (through the
// descriptor the Hello's checks pinned, so it is the cgroup this start made and
// no bus is needed), lets go of its own references, and settles the generation
// within the cleanup budget. cause is returned, joined with ErrUncertainSpawn
// when the generation could not be ended in time (the journal keeps it for a
// later pass).
func (s *Supervisor) endCommittedDedicated(parent context.Context, started *dedicatedStarted, spawnID string, cause error) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), dedicatedSettleBudget)
	defer cancel()
	killErr := killLeaf(started.Gate.leaf)
	_ = started.Reservation.Close()
	if killErr == nil && settleGeneration(ctx, s.state.cfg.DedicatedJournal, spawnID) {
		return cause
	}
	return errors.Join(ErrUncertainSpawn, cause, killErr)
}

// bindHostListeners makes the Host's control and invoke sockets: bound at the
// paths given, mode 0600, listening, owned by root, in the private directory
// those paths are in. It returns them in that order.
func bindHostListeners(paths HostSockets) ([]*os.File, error) {
	if !validHostSockets(paths) || unix.Geteuid() != 0 {
		return nil, ErrInvalidConfig
	}
	dir, err := openAbsoluteDirectory(filepath.Dir(paths.Control))
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	var st syscall.Stat_t
	if err = syscall.Fstat(int(dir.Fd()), &st); err != nil {
		return nil, err
	}
	if st.Uid != 0 || st.Mode&07777 != 0700 {
		return nil, errors.New("socket directory is not private and root owned")
	}
	var files []*os.File
	fail := func(err error) ([]*os.File, error) {
		for _, f := range files {
			_ = f.Close()
		}
		return nil, err
	}
	for _, socketPath := range []string{paths.Control, paths.Invoke} {
		fd, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
		if err != nil {
			return fail(err)
		}
		file := os.NewFile(uintptr(fd), "host-listener")
		files = append(files, file)
		if err = unix.Bind(fd, &unix.SockaddrUnix{Name: socketPath}); err != nil {
			return fail(err)
		}
		if err = unix.Chmod(socketPath, 0600); err != nil {
			return fail(err)
		}
		var socketStat unix.Stat_t
		if err = unix.Lstat(socketPath, &socketStat); err != nil {
			return fail(err)
		}
		if socketStat.Uid != 0 || socketStat.Mode&unix.S_IFMT != unix.S_IFSOCK || socketStat.Mode&07777 != 0600 {
			return fail(errors.New("socket ownership or mode is invalid"))
		}
		if err = unix.Listen(fd, unix.SOMAXCONN); err != nil {
			return fail(err)
		}
	}
	return files, nil
}
