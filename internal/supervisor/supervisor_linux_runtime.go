//go:build linux && amd64

package supervisor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unsafe"

	"github.com/runv8/runv8/internal/diag"
	"golang.org/x/sys/unix"
)

func waitPipeWritable(ctx context.Context, fd int) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		timeoutMS := 20
		if deadline, ok := ctx.Deadline(); ok {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				return ctx.Err()
			}
			remainingMS := int(remaining / time.Millisecond)
			if remaining%time.Millisecond != 0 {
				remainingMS++
			}
			if remainingMS < 1 {
				remainingMS = 1
			}
			if remainingMS < timeoutMS {
				timeoutMS = remainingMS
			}
		}
		descriptor := pollDescriptor{FD: int32(fd), Events: 4} // POLLOUT
		_, _, errno := syscall.Syscall(syscall.SYS_POLL, uintptr(unsafe.Pointer(&descriptor)), 1, uintptr(timeoutMS))
		if errno == syscall.EINTR {
			continue
		}
		if errno != 0 {
			return errno
		}
		if descriptor.Revents&4 != 0 {
			return nil
		}
		if descriptor.Revents&(8|16|32) != 0 { // POLLERR|POLLHUP|POLLNVAL
			return syscall.EPIPE
		}
	}
}

func writePipeAllContext(ctx context.Context, file *os.File, data []byte) error {
	if ctx == nil {
		ctx = context.Background()
	}
	fd := int(file.Fd())
	if err := syscall.SetNonblock(fd, true); err != nil {
		return err
	}
	for len(data) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := syscall.Write(fd, data)
		if n > 0 {
			data = data[n:]
		}
		if err == syscall.EINTR {
			continue
		}
		if err == syscall.EAGAIN || err == syscall.EWOULDBLOCK {
			if waitErr := waitPipeWritable(ctx, fd); waitErr != nil {
				return waitErr
			}
			continue
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

type pollDescriptor struct {
	FD      int32
	Events  int16
	Revents int16
}

// cgroupBase is the directory a record's relative cgroup path is below: the
// Supervisor's own subtree for a private process cgroup, the cgroup mount for a
// dedicated Host's leaf (which lies below its Pod's cgroup).
func (s *Supervisor) cgroupBase(relative string) (base *os.File, absolute string, ok bool) {
	switch {
	case !validRelativeCgroupPath(relative):
		return nil, "", false
	case dedicatedLeafPath(relative):
		return s.state.mount, filepath.Join(s.state.mount.Name(), relative), true
	case strings.Contains(relative, string(filepath.Separator)):
		return nil, "", false
	}
	return s.state.root, filepath.Join(s.state.cfg.CgroupSubtree, relative), true
}

func (s *Supervisor) openCgroup(relative string) (*os.File, syscall.Stat_t, error) {
	var st syscall.Stat_t
	base, _, ok := s.cgroupBase(relative)
	if !ok {
		return nil, st, ErrIdentityMismatch
	}
	fd, err := syscall.Openat(int(base.Fd()), relative,
		syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, st, err
	}
	if err := syscall.Fstat(fd, &st); err != nil {
		_ = syscall.Close(fd)
		return nil, syscall.Stat_t{}, err
	}
	if st.Ino == 0 || st.Mode&syscall.S_IFMT != syscall.S_IFDIR {
		_ = syscall.Close(fd)
		return nil, syscall.Stat_t{}, ErrIdentityMismatch
	}
	return os.NewFile(uintptr(fd), relative), st, nil
}

func (s *Supervisor) verifyRoot() error {
	var st syscall.Stat_t
	if err := syscall.Fstat(int(s.state.root.Fd()), &st); err != nil || uint64(st.Dev) != s.state.rootDev || st.Ino != s.state.rootIno {
		return ErrIdentityMismatch
	}
	var fs syscall.Statfs_t
	if err := syscall.Fstatfs(int(s.state.root.Fd()), &fs); err != nil || uint64(fs.Type) != cgroup2SuperMagic {
		return ErrIdentityMismatch
	}
	return nil
}

func (s *Supervisor) loadRecord(identity ProcessIdentity) (ProcessRecord, error) {
	if identity.SpawnID == "" || len(identity.SpawnID) != spawnIDLength || !isLowerHex(identity.SpawnID) {
		return ProcessRecord{}, ErrIdentityMismatch
	}
	process, err := s.getRecord(identity.SpawnID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return ProcessRecord{}, ErrUnknownProcess
		}
		return ProcessRecord{}, err
	}
	if !validProcessRecord(process) || !recordNamesIdentity(process, identity) {
		return ProcessRecord{}, ErrIdentityMismatch
	}
	return process, nil
}

// recordNamesIdentity reports whether the record is the record of the
// whole identity. A PID with another start time, a reused PID, does not match.
func recordNamesIdentity(process ProcessRecord, identity ProcessIdentity) bool {
	return process.SpawnID == identity.SpawnID && process.Role == identity.Role && process.SubjectID == identity.SubjectID &&
		process.ManagerBootID == identity.ManagerBootID && process.CgroupPath == identity.CgroupPath &&
		process.CgroupDevice == identity.CgroupDevice && process.CgroupInode == identity.CgroupInode &&
		process.PID == identity.PID && process.StartTimeTicks == identity.StartTimeTicks
}

func (s *Supervisor) managedFor(identity ProcessIdentity) *managedProcess {
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	return activeIncarnation(s.state.active, identity)
}

// activeIncarnation returns the active entry of the identity's SpawnID when it
// is the entry of the whole identity. The caller holds s.state.mu.
func activeIncarnation(active map[string]*managedProcess, identity ProcessIdentity) *managedProcess {
	managed := active[identity.SpawnID]
	if managed != nil && managed.identity == identity {
		return managed
	}
	return nil
}

// readySeen reports whether the entry found for the identity is still its
// active entry and this Supervisor received its READY byte. The caller holds
// s.state.mu.
func readySeen(active map[string]*managedProcess, managed *managedProcess, identity ProcessIdentity) bool {
	return managed != nil && active[identity.SpawnID] == managed && managed.ready
}

func (s *Supervisor) pidfdFor(identity ProcessIdentity, managed *managedProcess) (int, bool, error) {
	if managed != nil {
		s.state.mu.Lock()
		current := s.state.active[identity.SpawnID]
		if current == managed && managed.pidfd >= 0 {
			fd, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(managed.pidfd), uintptr(1030), 0) // F_DUPFD_CLOEXEC
			s.state.mu.Unlock()
			if errno != 0 {
				return -1, false, errno
			}
			return int(fd), true, nil
		}
		s.state.mu.Unlock()
	}
	fd, err := openIncarnationPidfd(identity.PID, identity.StartTimeTicks)
	if err != nil {
		return -1, false, err
	}
	process, recordErr := s.loadRecord(identity)
	if recordErr != nil {
		syscall.Close(fd)
		return -1, false, recordErr
	}
	if err := s.verifyProcessMembership(process); err != nil {
		_ = syscall.Close(fd)
		return -1, false, err
	}
	return fd, true, nil
}

// openIncarnationPidfd opens a pidfd for pid and keeps it only when the process
// it names has the start time startTicks: a pidfd opened for a reused PID is
// closed and refused (ErrIdentityMismatch). A process that is gone is
// ErrNotLive; a check that could not tell is ErrLivenessUnknown.
func openIncarnationPidfd(pid int, startTicks uint64) (int, error) {
	fd, err := openPidfd(pid)
	if err != nil {
		if errors.Is(err, syscall.ESRCH) {
			return -1, ErrNotLive
		}
		if errors.Is(err, ErrIdentityMismatch) {
			return -1, err
		}
		return -1, fmt.Errorf("%w: open pidfd: %v", ErrLivenessUnknown, err)
	}
	start, err := processStartTime(pid)
	if err != nil {
		err = startTimeUnread(fd, err)
		_ = syscall.Close(fd)
		return -1, err
	}
	if start != startTicks {
		_ = syscall.Close(fd)
		return -1, ErrIdentityMismatch
	}
	return fd, nil
}

// incarnationLive checks that the process of a pidfd bound to the incarnation
// has not exited and that pid still has the incarnation's start time. It
// gives one of three answers besides nil: proven not live (ErrNotLive: the
// pidfd is readable), identity mismatch (ErrIdentityMismatch: pid has
// another start time), or could not tell (ErrLivenessUnknown).
func incarnationLive(pidfd int, pid int, startTicks uint64) error {
	dead, err := pollPidfd(pidfd, 0)
	if err != nil {
		return fmt.Errorf("%w: poll pidfd: %v", ErrLivenessUnknown, err)
	}
	if dead {
		return ErrNotLive
	}
	start, err := processStartTime(pid)
	if err != nil {
		return startTimeUnread(pidfd, err)
	}
	if start != startTicks {
		return ErrIdentityMismatch
	}
	return nil
}

// startTimeUnread answers a start time that could not be read for the process
// of pidfd: proven not live when the pidfd is readable now, otherwise could
// not tell. An absent /proc entry the pidfd does not confirm is no proof.
func startTimeUnread(pidfd int, readErr error) error {
	if dead, err := pollPidfd(pidfd, 0); err == nil && dead {
		return ErrNotLive
	}
	return fmt.Errorf("%w: read start time: %v", ErrLivenessUnknown, readErr)
}

func openPidfd(pid int) (int, error) {
	if pid <= 0 {
		return -1, ErrIdentityMismatch
	}
	fd, _, errno := syscall.Syscall(434, uintptr(pid), 0, 0) // pidfd_open on Linux amd64
	if errno != 0 {
		return -1, errno
	}
	return int(fd), nil
}

func processStartTime(pid int) (uint64, error) {
	data, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "stat"))
	if err != nil {
		return 0, err
	}
	closeParen := strings.LastIndexByte(string(data), ')')
	if closeParen < 0 || closeParen+2 >= len(data) {
		return 0, fmt.Errorf("%w: malformed stat record", ErrLivenessUnknown)
	}
	fields := strings.Fields(string(data[closeParen+1:]))
	if len(fields) <= 19 {
		return 0, fmt.Errorf("%w: short stat record", ErrLivenessUnknown)
	}
	value, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil || value == 0 {
		return 0, fmt.Errorf("%w: invalid start time", ErrLivenessUnknown)
	}
	return value, nil
}

func (s *Supervisor) verifyCgroupMembership(pid int, relative string) error {
	if pid <= 0 || !validRelativeCgroupPath(relative) {
		return ErrIdentityMismatch
	}
	_, full, ok := s.cgroupBase(relative)
	if !ok {
		return ErrIdentityMismatch
	}
	expected, err := cgroupProcPath(full)
	if err != nil {
		return ErrIdentityMismatch
	}
	data, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "cgroup"))
	if err != nil {
		// No pidfd confirms an absence here: the checks that hold one
		// (incarnationLive) prove an exit.
		return fmt.Errorf("%w: read cgroup membership: %v", ErrLivenessUnknown, err)
	}
	matched := false
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.SplitN(line, ":", 3)
		if len(fields) == 3 && fields[0] == "0" && filepath.Clean(fields[2]) == expected {
			matched = true
		}
	}
	if !matched {
		return ErrIdentityMismatch
	}
	cgroupFD, _, err := s.openCgroup(relative)
	if err != nil {
		return ErrIdentityMismatch
	}
	defer cgroupFD.Close()
	data, err = readAtFile(int(cgroupFD.Fd()), "cgroup.procs", 1<<20)
	if err != nil {
		return err
	}
	wanted := strconv.Itoa(pid)
	for _, value := range strings.Fields(string(data)) {
		if value == wanted {
			return nil
		}
	}
	return ErrIdentityMismatch
}

// pollPidfd says whether the process of a pidfd has exited, waiting up to
// timeout for it. An error means that nothing could be told.
func pollPidfd(fd int, timeout time.Duration) (bool, error) {
	if fd < 0 {
		return false, ErrIdentityMismatch
	}
	milliseconds := int(timeout / time.Millisecond)
	if timeout > 0 && milliseconds == 0 {
		milliseconds = 1
	}
	descriptors := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	_, err := unix.Poll(descriptors, milliseconds)
	if err == unix.EINTR {
		// poll looks at the descriptor before it looks for a signal, so an
		// interrupted one saw no exit. The wait may have been cut short.
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return pidfdExited(descriptors[0].Revents)
}

// pidfdExited reads what poll answered for a pidfd polled for POLLIN. The
// kernel makes a pidfd readable when its process has exited (newer kernels add
// POLLHUP once it is reaped) and reports nothing before that. POLLERR, POLLNVAL
// or an event without POLLIN is no answer about the process: it is an error,
// never an exit.
func pidfdExited(revents int16) (bool, error) {
	switch {
	case revents == 0:
		return false, nil
	case revents&(unix.POLLERR|unix.POLLNVAL) != 0, revents&unix.POLLIN == 0:
		return false, fmt.Errorf("poll answered events %#x for a pidfd", uint16(revents))
	}
	return true, nil
}

func waitPidfd(ctx context.Context, fd int) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		dead, err := pollPidfd(fd, 20*time.Millisecond)
		if err != nil {
			return false, err
		}
		if dead {
			return true, nil
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
}

func (s *Supervisor) verifyCgroupIdentity(process ProcessRecord) (*os.File, error) {
	if process.CgroupDevice == 0 || process.CgroupInode == 0 {
		return nil, ErrIdentityMismatch
	}
	cgroupFD, st, err := s.openCgroup(process.CgroupPath)
	if err != nil {
		return nil, err
	}
	if uint64(st.Dev) != process.CgroupDevice || st.Ino != process.CgroupInode {
		_ = cgroupFD.Close()
		return nil, ErrIdentityMismatch
	}
	return cgroupFD, nil
}

// CgroupPopulation reads whether the cgroup open as cgroupFD holds a process.
// Anything but a line "populated 0" or "populated 1" is an error.
func CgroupPopulation(cgroupFD int) (bool, error) {
	data, err := readAtFile(cgroupFD, "cgroup.events", 4096)
	if err != nil {
		return false, err
	}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[0] == "populated" {
			if fields[1] == "0" {
				return false, nil
			}
			if fields[1] == "1" {
				return true, nil
			}
		}
	}
	return false, ErrExitUnproven
}

func writePipeAll(file *os.File, data []byte) error {
	for len(data) > 0 {
		n, err := file.Write(data)
		if n > 0 {
			data = data[n:]
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

func (s *Supervisor) rollbackSpawn(caller context.Context, identity ProcessIdentity, process ProcessRecord, cause error) (ProcessIdentity, error) {
	if caller == nil {
		caller = context.Background()
	}
	if process.Role == RoleHost && errors.Is(cause, context.DeadlineExceeded) {
		// A timed-out Host startup owns the failed spawn.
		// HostPool passes its startup deadline as the caller's deadline.
		caller = context.WithoutCancel(caller)
	}
	cleanupCtx, cancel := context.WithTimeout(caller, s.state.cleanupTimeout)
	defer cancel()
	if process.CgroupDevice == 0 || process.CgroupInode == 0 {
		process.State = StateFailedRetired
		s.putRecord(process)
		return ProcessIdentity{}, cause
	}
	cleanupRecord := process
	if cleanupRecord.State == StateIntent && cleanupRecord.StartTimeTicks == 0 {
		// A clone's PID may be known only in memory before its start ticks
		// were read. Its already-recorded cgroup can retire the uncommitted
		// resources, but this is not a complete process identity or proof.
		cleanupRecord.PID = 0
	}
	method, err := s.exitProven(cleanupCtx, cleanupRecord, true)
	if err != nil {
		return partialIdentity(identity), uncertainSpawn(errors.Join(cause, err))
	}
	process.State = StateFailedRetired
	process.ExitProof = nil
	if process.StartTimeTicks == 0 {
		// A PID without a verified start time is not an identity. Preserve the
		// proven-empty cgroup record, but never record a half identity.
		process.PID = 0
	}
	if process.PID > 0 && process.StartTimeTicks > 0 {
		proof := proofFor(process)
		proof.Method = method
		process.ExitProof = &proof
	}
	s.putRecord(process)
	if err := s.removeProcessCgroup(cleanupCtx, process); err != nil {
		return partialIdentity(identity), uncertainSpawn(errors.Join(cause, err))
	}
	s.closeActive(process.SpawnID)
	return ProcessIdentity{}, cause
}

// retireEmptySpawn marks an intent whose cgroup was never created as retired.
func (s *Supervisor) retireEmptySpawn(process ProcessRecord) {
	process.State = StateFailedRetired
	s.putRecord(process)
}

func proofFor(process ProcessRecord) ProcessExitProof {
	return ProcessExitProof{
		Method: ExitCgroupEmpty, ObservedAt: time.Now().UTC(), ManagerBootID: process.ManagerBootID,
		Role: process.Role, SubjectID: process.SubjectID, PID: process.PID,
		StartTimeTicks: process.StartTimeTicks, CgroupPath: process.CgroupPath,
		CgroupDevice: process.CgroupDevice, CgroupInode: process.CgroupInode,
	}
}

func proofMatches(proof ProcessExitProof, identity ProcessIdentity) bool {
	return proof.Matches(identity)
}

func (s *Supervisor) CheckLive(ctx context.Context, identity ProcessIdentity) error {
	return s.checkLiveIdentity(ctx, identity)
}

func (s *Supervisor) checkLiveIdentity(ctx context.Context, identity ProcessIdentity) error {
	if s == nil || s.state == nil || identity.Validate() != nil {
		return ErrIdentityMismatch
	}
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	unlock := s.state.locks.Lock(identity.SpawnID)
	defer unlock()
	process, err := s.loadRecord(identity)
	if err != nil {
		return err
	}
	if err := recordStateLiveness(process.State); err != nil {
		return err
	}
	managed := s.managedFor(identity)
	if managed == nil {
		return ErrNotLive
	}
	s.state.mu.Lock()
	ready := readySeen(s.state.active, managed, identity)
	s.state.mu.Unlock()
	if !ready {
		return ErrNotLive
	}
	pidfd, owned, err := s.pidfdFor(identity, managed)
	if err != nil {
		return err
	}
	if owned {
		defer syscall.Close(pidfd)
	}
	if err := incarnationLive(pidfd, identity.PID, identity.StartTimeTicks); err != nil {
		return err
	}
	return s.verifyProcessMembership(process)
}

// recordStateLiveness is the record part of CheckLive: only a committed record
// can be live; a fenced or retired one is ErrFenced, an intent ErrUnknownProcess.
func recordStateLiveness(state RecordState) error {
	if state != StateCommitted {
		if state == StateFenced || state == StateRetired || state == StateFailedRetired {
			return ErrFenced
		}
		return ErrUnknownProcess
	}
	return nil
}

func (s *Supervisor) Fence(ctx context.Context, identity ProcessIdentity) (Evidence, error) {
	if s == nil || s.state == nil || identity.Validate() != nil {
		return nil, ErrIdentityMismatch
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if s.state.cfg.Diag != nil {
		ctx = context.WithValue(ctx, fenceLogKey{}, true)
	}
	unlock := s.state.locks.Lock(identity.SpawnID)
	defer unlock()
	process, err := s.loadRecord(identity)
	if err != nil {
		return nil, err
	}
	// A rollback can prove a complete Host process exited, then return its
	// identity as uncertain if the cgroup removal failed.
	// Recheck those exact resources before normalizing its existing proof.
	// PID-less failures and other roles keep the resource-only retirement path.
	if process.State == StateFailedRetired && process.Role == RoleHost && process.ExitProof != nil && proofMatches(*process.ExitProof, identity) {
		cleanupCtx, cancel := context.WithTimeout(ctx, s.state.cleanupTimeout)
		err := s.confirmFailedRetiredInactive(cleanupCtx, process)
		cancel()
		if err != nil {
			s.logExitUnconfirmed(identity, err)
			return nil, err
		}
		process = fencedRecord(process, *process.ExitProof)
	}
	replay, err := fenceStep(process, identity)
	if err != nil {
		return nil, err
	}
	if replay {
		// Unchanged unless a failed-retired Host was normalized above.
		s.putRecord(process)

		s.logLifecycle(diag.EventProcessExitProven, identity, process.ExitProof, true)
		return ProcessExitedEvidence{identity: identity, proof: *process.ExitProof}, nil
	}
	cleanupCtx, cancel := context.WithTimeout(ctx, s.state.cleanupTimeout)
	defer cancel()
	method, err := s.exitProven(cleanupCtx, process, true)
	if err != nil {
		s.logExitUnconfirmed(identity, err)
		return nil, err
	}
	proof := proofFor(process)
	proof.Method = method
	process = fencedRecord(process, proof)
	s.putRecord(process)

	if method == ExitCgroupEmpty {
		s.logFenceFact(diag.EventCgroupEmptyConfirmed, identity, string(method))
	}
	s.logLifecycle(diag.EventProcessExitProven, identity, process.ExitProof, false)
	return ProcessExitedEvidence{identity: identity, proof: proof}, nil
}

// fenceStep decides what Fence does with the loaded record. A fenced or
// retired record with the identity's proof is replayable without a kill.
func fenceStep(process ProcessRecord, identity ProcessIdentity) (replay bool, err error) {
	if process.ExitProof != nil {
		if !proofMatches(*process.ExitProof, identity) {
			return false, ErrIdentityMismatch
		}
		if process.State == StateFenced || process.State == StateRetired {
			return true, nil
		}
	}
	if process.State != StateCommitted {
		return false, ErrUnknownProcess
	}
	return false, nil
}

// fencedRecord is the record kept after the cgroup of a committed record was
// proven empty.
func fencedRecord(process ProcessRecord, proof ProcessExitProof) ProcessRecord {
	process.State = StateFenced
	process.ExitProof = &proof
	return process
}

func (s *Supervisor) AcknowledgeExit(ctx context.Context, identity ProcessIdentity, evidence ProcessExitedEvidence) error {
	if s == nil || s.state == nil || identity.Validate() != nil || evidence.identity != identity || !proofMatches(evidence.proof, identity) {
		return ErrIdentityMismatch
	}
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	unlock := s.state.locks.Lock(identity.SpawnID)
	defer unlock()
	process, err := s.loadRecord(identity)
	if err != nil {
		return err
	}
	process, replayed, err := acknowledgeStep(process, identity, evidence.proof)
	if err != nil {
		return err
	}
	s.putRecord(process)
	if err := s.removeProcessCgroup(ctx, process); err != nil {
		return err
	}
	s.closeActive(process.SpawnID)

	s.logLifecycle(diag.EventProcessExitAcked, identity, process.ExitProof, replayed)
	return nil
}

// acknowledgeStep returns the retired record AcknowledgeExit keeps for the
// evidence's proof, and whether the record was already retired.
func acknowledgeStep(process ProcessRecord, identity ProcessIdentity, proof ProcessExitProof) (ProcessRecord, bool, error) {
	if process.ExitProof == nil || !proofMatches(*process.ExitProof, identity) || *process.ExitProof != proof {
		return ProcessRecord{}, false, ErrExitUnproven
	}
	if process.State != StateFenced && process.State != StateRetired {
		return ProcessRecord{}, false, ErrUnknownProcess
	}
	replayed := process.State == StateRetired
	if !replayed {
		process.State = StateRetired
	}
	return process, replayed, nil
}

func (s *Supervisor) closeActive(spawnID string) {
	s.state.mu.Lock()
	managed := s.state.active[spawnID]
	delete(s.state.active, spawnID)
	fd := -1
	if managed != nil {
		fd = managed.pidfd
		managed.pidfd = -1
	}
	s.state.mu.Unlock()
	if fd >= 0 {
		_ = syscall.Close(fd)
	}
}

// RejectUnknownPopulated fails if any cgroup under the configured subtree is
// still populated, other than the ones named in Config.EmptyingCgroups. The
// Manager calls it once at start, before it admits work; the list is given up
// after it.
func (s *Supervisor) RejectUnknownPopulated() error {
	if s == nil || s.state == nil {
		return ErrInvalidConfig
	}
	defer func() { s.state.cfg.EmptyingCgroups = nil }()
	return s.rejectUnknownPopulated()
}

// Validate checks the record's shape, including schema and the private cgroup.
// It does not establish live process or cgroup authority.
func (process ProcessRecord) Validate() error {
	if !validProcessRecord(process) {
		return ErrIdentityMismatch
	}
	return nil
}

func validProcessRecord(process ProcessRecord) bool {
	if process.SchemaVersion != ProcessRecordSchemaVersion || !validKernelBootID(process.KernelBootID) ||
		len(process.SpawnID) != spawnIDLength || !isLowerHex(process.SpawnID) ||
		!process.Role.valid() || !subjectIDPattern.MatchString(process.SubjectID) || process.ManagerBootID == "" ||
		process.State == "" || !validProcessCgroup(process) {
		return false
	}
	if process.PID < 0 || (process.PID == 0) != (process.StartTimeTicks == 0) {
		return false
	}
	if (process.CgroupDevice == 0) != (process.CgroupInode == 0) {
		return false
	}
	if process.CgroupInode != 0 {
		if !matchesCgroupHandle(process.CgroupIdentity, process.CgroupDevice, process.CgroupInode) {
			return false
		}
	} else if process.CgroupIdentity != nil || process.PID != 0 ||
		process.State != StateIntent && process.State != StateFailedRetired {
		return false
	}
	if process.ExitProof != nil && (process.PID == 0 || !proofMatches(*process.ExitProof, process.Identity())) {
		return false
	}
	switch process.State {
	case StateIntent, StateCommitted, StateFenced, StateFailedRetired, StateRetired:
		return true
	default:
		return false
	}
}

// validProcessCgroup: a private process cgroup is named for its spawn, a
// dedicated Host's leaf is the unit of its spawn below its Pod's cgroup.
func validProcessCgroup(process ProcessRecord) bool {
	if process.CgroupPath == "spawn-"+process.SpawnID {
		return true
	}
	return dedicatedLeafPath(process.CgroupPath) && path.Base(process.CgroupPath) == "runv8-app-"+process.SpawnID+".service"
}

func (s *Supervisor) rejectUnknownPopulated() error {
	if err := s.verifyRoot(); err != nil {
		return err
	}
	return s.rejectPopulatedChildren()
}

// removedCgroup reports whether err is what opening or reading a cgroup that has
// been removed answers: ENOENT for its names, ENODEV for a file opened before.
func removedCgroup(err error) bool {
	return errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ENODEV)
}

// rejectPopulatedChildren is the scan of rejectUnknownPopulated below the
// verified subtree root.
func (s *Supervisor) rejectPopulatedChildren() error {
	fd, err := syscall.Openat(int(s.state.root.Fd()), ".", syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	directory := os.NewFile(uintptr(fd), "supervisor-cgroup-root")
	entries, readErr := directory.ReadDir(-1)
	closeErr := directory.Close()
	if readErr != nil {
		return readErr
	}
	if closeErr != nil {
		return closeErr
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		populated := false
		group, st, err := s.openCgroup(entry.Name())
		if err == nil {
			// One still being emptied is not read. One made under its name since
			// it was listed is another directory, and is read.
			if emptying, ok := s.state.cfg.EmptyingCgroups[entry.Name()]; !ok || emptying != (CgroupID{Device: uint64(st.Dev), Inode: st.Ino}) {
				populated, err = CgroupPopulation(int(group.Fd()))
			}
			_ = group.Close()
		}
		if removedCgroup(err) {
			// Listed, then removed: a cgroup with a process cannot be. Only a
			// name that is gone shows it: one that still opens, or that cannot
			// be opened for another reason, cannot be told empty.
			again, _, openErr := s.openCgroup(entry.Name())
			if errors.Is(openErr, syscall.ENOENT) {
				continue
			}
			if openErr == nil {
				_ = again.Close()
			}
			return fmt.Errorf("check cgroup %s: %v (opened again: %v)", entry.Name(), err, openErr)
		}
		if err != nil {
			return err
		}
		if populated {
			return fmt.Errorf("unknown populated cgroup remains under configured subtree")
		}
	}
	return nil
}
