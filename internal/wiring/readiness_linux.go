//go:build linux && amd64

package wiring

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"syscall"
	"time"

	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
	"golang.org/x/sys/unix"
)

// managerReadinessFD owns a duplicated, validated copy of the inherited fd 3.
// Keeping the duplicate prevents later opens that reuse numeric fd 3 from
// changing which descriptor is closed or receives the readiness byte.
type managerReadinessFD struct {
	fd int
}

func claimManagerReadinessFD(fd int) (*managerReadinessFD, error) {
	var metadata syscall.Stat_t
	if err := syscall.Fstat(fd, &metadata); err != nil {
		return nil, fmt.Errorf("inspect manager readiness descriptor: %w", err)
	}
	if metadata.Mode&syscall.S_IFMT != syscall.S_IFIFO {
		return nil, closeRejectedReadinessFD(fd, errors.New("manager readiness descriptor is not a pipe"))
	}
	flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
	if err != nil {
		return nil, closeRejectedReadinessFD(fd, fmt.Errorf("inspect manager readiness pipe access mode: %w", err))
	}
	if flags&unix.O_ACCMODE == unix.O_RDONLY {
		return nil, closeRejectedReadinessFD(fd, errors.New("manager readiness descriptor must be a writable pipe"))
	}
	ownedFD, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, fd+1)
	if err != nil {
		return nil, closeRejectedReadinessFD(fd, fmt.Errorf("retain manager readiness pipe: %w", err))
	}
	if err := syscall.SetNonblock(ownedFD, true); err != nil {
		_ = syscall.Close(ownedFD)
		return nil, closeRejectedReadinessFD(fd, fmt.Errorf("make manager readiness pipe nonblocking: %w", err))
	}
	if err := syscall.Close(fd); err != nil {
		_ = syscall.Close(ownedFD)
		return nil, fmt.Errorf("release inherited manager readiness descriptor: %w", err)
	}
	return &managerReadinessFD{fd: ownedFD}, nil
}

func closeRejectedReadinessFD(fd int, reason error) error {
	if err := syscall.Close(fd); err != nil && !errors.Is(err, syscall.EBADF) {
		return errors.Join(reason, fmt.Errorf("close rejected manager readiness descriptor: %w", err))
	}
	return reason
}

func (readiness *managerReadinessFD) WriteAndClose() error {
	if readiness == nil || readiness.fd < 0 {
		return errors.New("manager readiness descriptor is not owned")
	}
	fd := readiness.fd
	readiness.fd = -1
	return writeManagerReadyAndClose(fd)
}

func (readiness *managerReadinessFD) Close() error {
	if readiness == nil || readiness.fd < 0 {
		return nil
	}
	fd := readiness.fd
	readiness.fd = -1
	if err := syscall.Close(fd); err != nil && !errors.Is(err, syscall.EBADF) {
		return fmt.Errorf("close retained manager readiness pipe: %w", err)
	}
	return nil
}

// managerRunCleanup preserves descriptor, socket, and runtime-writer ownership
// until the RPC serve loop and every tracked worker have joined, and the writer
// lock also until a dump being written, the emptying of an earlier run's
// cgroups and the role runs have.
const managerTeardownTimeout = 5 * time.Second

// managerServingRunGrace bounds, within the teardown timeout, the wait for role
// runs that served. The deletes containerd starts for the other Pods when the
// TaskServices end are answered only once this process has, and give up after 4.5
// seconds.
const managerServingRunGrace = time.Second

// managerDumpJoinTimeout bounds, within the teardown timeout, the wait for a
// dump being written. It is short because nothing else of this process is
// waiting on the dump, while the next Manager waits for this one to end.
const managerDumpJoinTimeout = time.Second

type managerRunCleanup struct {
	logs                  *managerLog
	readiness             *managerReadinessFD
	stopServer            func() error
	waitServer            func(context.Context) error
	cleanupOwnedSocket    func(context.Context) error
	stopService           func()
	beginManagerClose     func()
	waitManagerClose      func(context.Context) error
	beginRegistryClose    func()
	waitRegistry          func(context.Context) error
	beginRunnerClose      func()
	waitRunner            func(context.Context) error
	closeOwner            func() error
	closeSupervisor       func() error
	closePodCgroups       func() error
	beginJournalRecovery  func()
	waitJournalRecovery   func(context.Context) error
	beginDumpStop         func()
	waitDump              func(context.Context) error
	closeDedicatedJournal func() error
	// emptied, if not nil, is closed once the background emptying of an earlier
	// run's cgroups has ended; stopService ends it.
	emptied         <-chan struct{}
	closeWriterLock func() error
	teardownTimeout time.Duration
}

func (cleanup managerRunCleanup) finish(runErr error) (result error) {
	if err := cleanup.readiness.Close(); err != nil {
		runErr = errors.Join(runErr, err)
	}
	if cleanup.stopServer != nil {
		if err := cleanup.stopServer(); err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("stop manager IPC server: %w", err))
		}
	}
	if cleanup.stopService != nil {
		cleanup.stopService()
	}
	if cleanup.beginRegistryClose != nil {
		cleanup.beginRegistryClose()
	}
	if cleanup.beginManagerClose != nil {
		cleanup.beginManagerClose()
	}
	if cleanup.beginRunnerClose != nil {
		cleanup.beginRunnerClose()
	}
	if cleanup.beginJournalRecovery != nil {
		cleanup.beginJournalRecovery()
	}
	if cleanup.beginDumpStop != nil {
		cleanup.beginDumpStop()
	}

	var teardownCtx context.Context
	var cancelTeardown context.CancelFunc
	if cleanup.waitServer != nil || cleanup.waitRegistry != nil || cleanup.waitManagerClose != nil || cleanup.waitRunner != nil || cleanup.waitJournalRecovery != nil || cleanup.waitDump != nil || cleanup.emptied != nil || cleanup.cleanupOwnedSocket != nil {
		teardownTimeout := cleanup.teardownTimeout
		if teardownTimeout <= 0 {
			teardownTimeout = managerTeardownTimeout
		}
		teardownCtx, cancelTeardown = context.WithTimeout(context.Background(), teardownTimeout)
		defer cancelTeardown()
	}
	var joinErr error
	if cleanup.waitServer != nil {
		if err := cleanup.waitServer(teardownCtx); err != nil {
			joinErr = errors.Join(joinErr, fmt.Errorf("wait for manager IPC server to stop: %w", err))
		}
	}
	if cleanup.waitRegistry != nil {
		if err := cleanup.waitRegistry(teardownCtx); err != nil {
			joinErr = errors.Join(joinErr, fmt.Errorf("wait for manager Registry workers to stop: %w", err))
		}
	}
	if cleanup.waitManagerClose != nil {
		if err := cleanup.waitManagerClose(teardownCtx); err != nil {
			joinErr = errors.Join(joinErr, fmt.Errorf("wait for manager lifecycle to stop: %w", err))
		}
	}
	if cleanup.waitJournalRecovery != nil {
		if err := cleanup.waitJournalRecovery(teardownCtx); err != nil {
			joinErr = errors.Join(joinErr, fmt.Errorf("wait for dedicated journal recovery to stop: %w", err))
		}
	}
	if joinErr != nil {
		// An unjoined RPC, Registry worker, RSS observer or journal recovery may
		// still use the control socket, the journal or the writer lock. Keep them
		// until process exit.
		return errors.Join(runErr, joinErr)
	}
	if cleanup.logs != nil && cleanup.waitServer != nil {
		cleanup.logs.stopEnd()
	}
	if cleanup.cleanupOwnedSocket != nil {
		if cleanup.waitServer == nil {
			return errors.Join(runErr, errors.New("cannot clean up owned manager socket before joining its server"))
		}
		if err := cleanup.cleanupOwnedSocket(teardownCtx); err != nil {
			return errors.Join(runErr, fmt.Errorf("clean up owned manager socket: %w", err))
		}
	}
	if cleanup.closeOwner != nil {
		if err := cleanup.closeOwner(); err != nil {
			return errors.Join(runErr, fmt.Errorf("close manager socket owner: %w", err))
		}
	}
	if cleanup.closeSupervisor != nil {
		if err := cleanup.closeSupervisor(); err != nil {
			return errors.Join(runErr, fmt.Errorf("close process supervisor: %w", err))
		}
	}
	if cleanup.closePodCgroups != nil {
		if err := cleanup.closePodCgroups(); err != nil {
			return errors.Join(runErr, fmt.Errorf("close Pod cgroup controller: %w", err))
		}
	}
	if cleanup.closeDedicatedJournal != nil {
		if err := cleanup.closeDedicatedJournal(); err != nil {
			return errors.Join(runErr, fmt.Errorf("close dedicated journal: %w", err))
		}
	}
	// A dump uses neither the socket nor the journal, but an unjoined one may
	// still write into the runtime directory: then only the locks of that
	// directory are kept until process exit.
	if cleanup.waitDump != nil {
		dumpCtx, cancelDump := context.WithTimeout(teardownCtx, managerDumpJoinTimeout)
		err := cleanup.waitDump(dumpCtx)
		cancelDump()
		if err != nil {
			return errors.Join(runErr, fmt.Errorf("wait for the dump being written: %w", err))
		}
	}
	if cleanup.emptied != nil {
		// An ended emptying is joined even when the time for waiting has run out.
		select {
		case <-cleanup.emptied:
		default:
			select {
			case <-cleanup.emptied:
			case <-teardownCtx.Done():
				return errors.Join(runErr, fmt.Errorf("wait for the emptying of an earlier run's cgroups to end: %w", teardownCtx.Err()))
			}
		}
	}
	// Role runs reach the Manager, which has closed, and nothing closed above.
	// They are waited for last.
	if cleanup.waitRunner != nil {
		err := cleanup.waitRunner(teardownCtx)
		if errors.Is(err, rolerun.ErrServingUnended) {
			// A run that served ends with the process, and only the locks of the
			// runtime directory are kept until then. The stop has not failed.
			return runErr
		}
		if err != nil {
			return errors.Join(runErr, fmt.Errorf("wait for role runs to stop: %w", err))
		}
	}
	if cleanup.closeWriterLock != nil {
		if err := cleanup.closeWriterLock(); err != nil {
			return errors.Join(runErr, fmt.Errorf("release manager runtime writer lock: %w", err))
		}
	}
	return runErr
}

// waitForManagerClose bounds Manager.Close with the same teardown context as
// the RPC and Registry joins. The retained done channel tracks the one join
// goroutine if the deadline expires; cleanup then leaves protected resources
// open until process exit.
func waitForManagerClose(closeManager func() error) func(context.Context) error {
	if closeManager == nil {
		return nil
	}
	done := make(chan struct{})
	var once sync.Once
	var resultMu sync.Mutex
	var result error
	return func(ctx context.Context) error {
		if ctx == nil {
			return errors.New("manager close wait requires a teardown context")
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		once.Do(func() {
			go func() {
				err := closeManager()
				resultMu.Lock()
				result = err
				resultMu.Unlock()
				close(done)
			}()
		})
		select {
		case <-done:
			resultMu.Lock()
			err := result
			resultMu.Unlock()
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
