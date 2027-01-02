package wiring

import (
	"context"
	"errors"
	"fmt"
	"time"

	"syscall"
)

func startupBudgetError(ctx context.Context, now func() time.Time) error {
	if ctx == nil || now == nil {
		return errors.New("manager startup context or clock is unavailable")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline, ok := ctx.Deadline()
	if !ok || !now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// writeManagerReadyAndClose writes exactly one byte to the inherited readiness
// pipe and closes the descriptor on every path.
func writeManagerReadyAndClose(fd int) (result error) {
	defer func() {
		if err := syscall.Close(fd); result == nil && err != nil {
			result = fmt.Errorf("close manager readiness pipe: %w", err)
		}
	}()
	var info syscall.Stat_t
	if err := syscall.Fstat(fd, &info); err != nil {
		return fmt.Errorf("inspect manager readiness descriptor: %w", err)
	}
	if info.Mode&syscall.S_IFMT != syscall.S_IFIFO {
		return errors.New("manager readiness descriptor is not a pipe")
	}
	if err := syscall.SetNonblock(fd, true); err != nil {
		return fmt.Errorf("make manager readiness pipe nonblocking: %w", err)
	}
	written, err := syscall.Write(fd, []byte{'R'})
	if err != nil {
		return fmt.Errorf("write manager readiness byte: %w", err)
	}
	if written != 1 {
		return errors.New("manager readiness pipe accepted a partial byte")
	}
	return nil
}
