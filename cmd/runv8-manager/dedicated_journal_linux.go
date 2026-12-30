//go:build linux

package main

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"

	"github.com/runv8/runv8/internal/dedicatedjournal"
)

// openDedicatedJournal pins the journal below the runtime directory. A nil
// result means dedicated placement has no journal: the reason is logged.
func openDedicatedJournal(options managerOptions, lock *managerRuntimeWriterLock, bootID string) *dedicatedjournal.Journal {
	runtimeFD, err := unix.FcntlInt(uintptr(lock.runtimeDirFD), unix.F_DUPFD_CLOEXEC, 0)
	var journal *dedicatedjournal.Journal
	if err == nil {
		runtimeDirectory := os.NewFile(uintptr(runtimeFD), options.runtimeDir)
		journal, err = dedicatedjournal.OpenAt(runtimeDirectory, dedicatedjournal.Owner{Scope: "manager", Generation: bootID})
		_ = runtimeDirectory.Close()
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "runv8-manager: dedicated journal unavailable: %v\n", err)
		return nil
	}
	return journal
}
