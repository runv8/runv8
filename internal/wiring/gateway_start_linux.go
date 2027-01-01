//go:build linux && amd64

package wiring

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// verifyGatewayRuntime only accepts a fresh private runtime.
func verifyGatewayRuntime(lock *managerRuntimeWriterLock) error {
	var runtimeStat unix.Stat_t
	if err := unix.Fstat(lock.runtimeDirFD, &runtimeStat); err != nil || runtimeStat.Uid != 0 {
		return fmt.Errorf("gateway: runtime must be owned by root")
	}
	if err := verifyManagerDirectoryPath(lock.runtimePath, lock.runtimeDirFD, lock.runtimeDev, lock.runtimeIno); err != nil {
		return fmt.Errorf("gateway: verify runtime: %w", err)
	}
	entries, err := os.ReadDir(lock.runtimePath)
	if err != nil {
		return fmt.Errorf("gateway: read runtime: %w", err)
	}
	for _, entry := range entries {
		if entry.Name() != managerRuntimeWriterLockName {
			return fmt.Errorf("gateway: runtime contains existing resource %q", entry.Name())
		}
	}
	return nil
}
