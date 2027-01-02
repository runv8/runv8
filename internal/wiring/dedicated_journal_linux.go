//go:build linux

package wiring

import (
	"os"

	"golang.org/x/sys/unix"

	"github.com/runv8/runv8/internal/adapters/records/dedicatedjournal"
)

// dedicatedJournal is the journal below the runtime directory, not open yet:
// its Open pins it through the directory the writer lock holds.
func dedicatedJournal(options managerOptions, lock *managerRuntimeWriterLock, bootID string) *dedicatedjournal.Journal {
	runtimeDirectory := func() (*os.File, error) {
		fd, err := unix.FcntlInt(uintptr(lock.runtimeDirFD), unix.F_DUPFD_CLOEXEC, 0)
		if err != nil {
			return nil, err
		}
		return os.NewFile(uintptr(fd), options.runtimeDir), nil
	}
	return dedicatedjournal.New(runtimeDirectory, dedicatedjournal.Owner{Scope: "manager", Generation: bootID})
}
