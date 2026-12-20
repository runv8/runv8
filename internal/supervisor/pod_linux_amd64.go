//go:build linux && amd64

package supervisor

import (
	"context"
	"errors"
	"os"
	"syscall"
	"time"

	"github.com/runv8/runv8/internal/diag"
)

func validKernelBootID(value string) bool {
	if len(value) != 36 {
		return false
	}
	for i, c := range []byte(value) {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return false
			}
			continue
		}
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func (s *Supervisor) verifyProcessMembership(process ProcessRecord) error {
	return s.verifyCgroupMembership(process.PID, process.CgroupPath)
}

func exitUnproven(cause error) error {
	return errors.Join(ErrExitUnproven, cause)
}

func (s *Supervisor) proveProcessGroupEmpty(ctx context.Context, fd *os.File, kill bool, identity ProcessIdentity) error {
	kernel := s.state.handleKernel
	var signal func() error
	if kill && kernel != nil {
		signal = func() error {
			return s.observeChildKill(ctx, identity, fd, func() error { return kernel.KillCgroup(int(fd.Fd())) })
		}
	}
	var observe func(event, method string)
	if ctx.Value(fenceLogKey{}) != nil {
		observe = func(event, method string) { s.logFenceFact(event, identity, method) }
	}
	return proveGroupEmpty(ctx, fd, kernel, signal, observe)
}

func proveGroupEmpty(ctx context.Context, fd *os.File, kernel cgroupHandleKernel, signal func() error, observe func(event, method string)) (err error) {
	if kernel == nil {
		return ErrIdentityMismatch
	}
	if err := ctx.Err(); err != nil {
		return exitFailure("not_empty_deadline", err)
	}
	if signal != nil {
		if err := signal(); err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return exitFailure("not_empty_deadline", err)
			}
			return exitFailure("kill_failed", err)
		}
		if observe != nil {
			observe(diag.EventProcessKillSent, "cgroup.kill")
		}
	}
	// A failed read or an expired budget alone says nothing about population.
	// Report a group only if its last successful read found live occupants.
	var lastPopulated bool
	if observe != nil {
		defer func() {
			var failure *exitProofFailure
			if lastPopulated && errors.As(err, &failure) && failure.reason == "not_empty_deadline" {
				observe(diag.EventCgroupNotEmpty, "")
			}
		}()
	}
	for {
		if err := ctx.Err(); err != nil {
			return exitFailure("not_empty_deadline", err)
		}
		populated, err := kernel.CgroupPopulated(ctx, int(fd.Fd()))
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return exitFailure("not_empty_deadline", err)
			}
			return exitFailure("handle_error", err)
		}
		lastPopulated = populated
		if !populated {
			if err := ctx.Err(); err != nil {
				return exitFailure("not_empty_deadline", err)
			}
			return nil
		}
		if signal == nil {
			return exitFailure("not_empty_deadline", ErrExitUnproven)
		}
		if err = ctx.Err(); err != nil {
			return exitFailure("not_empty_deadline", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func recordedPIDGone(ctx context.Context, process ProcessRecord, kernel cgroupHandleKernel) error {
	// This boundary only reads /proc; no handle decode or signal authority
	// is gained by using the ordinary implementation for a standalone call.
	if kernel == nil {
		kernel = realCgroupHandleKernel{}
	}
	// An uncommitted intent can lack a PID. Its owned cgroups were proven
	// empty above; no complete process identity was ever issued for it.
	if process.PID <= 0 || process.StartTimeTicks == 0 {
		return nil
	}
	start, err := kernel.ProcessStartTime(process.PID)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return exitUnproven(err)
	}
	if start != process.StartTimeTicks {
		return nil
	}
	fd, err := openPidfd(process.PID)
	if errors.Is(err, syscall.ESRCH) {
		return nil
	}
	if err != nil {
		return exitUnproven(err)
	}
	defer syscall.Close(fd)
	start, err = kernel.ProcessStartTime(process.PID)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return exitUnproven(err)
	}
	if start != process.StartTimeTicks {
		return nil
	}
	dead, err := waitPidfd(ctx, fd)
	if err != nil || !dead {
		return errors.Join(ErrExitUnproven, err)
	}
	return nil
}

func (s *Supervisor) removeProcessCgroup(ctx context.Context, process ProcessRecord) error {
	if differentKernelBoot(process.KernelBootID, s.state.kernelBootID) {
		return nil
	}
	_, err := s.exitProven(ctx, process, false)
	return err
}
