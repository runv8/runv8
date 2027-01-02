//go:build linux && amd64

package wiring

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/records/dedicatedjournal"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"golang.org/x/sys/unix"
)

// layoutRecovery ends the dedicated Hosts that the other layout recorded and
// removes their records: the placement Manager those below its own runtime
// directory, which a single Manager wrote, and a single Manager those below
// api.DedicatedRuntimeDir. Its passes run one after another.
type layoutRecovery struct {
	placement bool
	// recordsDir is the runtime directory the records are below, otherDir the
	// other one of this Manager's own and api.DedicatedRuntimeDir.
	recordsDir, otherDir string
	lock                 *managerRuntimeWriterLock
	owner                dedicatedjournal.Owner
	// journal is the one the records are in, kept from pass to pass for the
	// place its next pass starts at.
	journal *dedicatedjournal.Journal
}

// recoverOtherLayout makes the sweeper of a layoutRecovery, not started, and has
// cleanup end it together with the recovery of this Manager's own journal, own
// and ownJournal, which are nil where it keeps none.
func recoverOtherLayout(cleanup *managerRunCleanup, options managerOptions, lock *managerRuntimeWriterLock, bootID string, own *dedicatedjournal.Sweeper, ownJournal *dedicatedjournal.Journal) *dedicatedjournal.Sweeper {
	r := &layoutRecovery{placement: options.placement, recordsDir: api.DedicatedRuntimeDir, otherDir: options.runtimeDir, lock: lock,
		owner: dedicatedjournal.Owner{Scope: "manager", Generation: bootID}}
	if r.placement {
		r.recordsDir, r.otherDir = r.otherDir, r.recordsDir
	}
	sweeper := dedicatedjournal.NewPassSweeper(filepath.Join(r.recordsDir, dedicatedjournal.Directory), r.pass, os.Stderr)
	cleanup.beginJournalRecovery = func() {
		own.Begin()
		sweeper.Begin()
	}
	cleanup.waitJournalRecovery = func(ctx context.Context) error {
		return errors.Join(own.Wait(ctx), sweeper.Wait(ctx))
	}
	cleanup.closeDedicatedJournal = func() error {
		return errors.Join(ownJournal.Close(), r.journal.Close())
	}
	return sweeper
}

func (r *layoutRecovery) pass(ctx context.Context) (dedicatedjournal.RecoverReport, error) {
	dedicated, err := openAbsoluteDirectoryNoFollow(api.DedicatedRuntimeDir)
	if errors.Is(err, unix.ENOENT) {
		dedicated = -1
	} else if err != nil {
		return dedicatedjournal.RecoverReport{}, fmt.Errorf("open %s: %w", api.DedicatedRuntimeDir, err)
	}
	recordsFD, otherFD := dedicated, r.lock.runtimeDirFD
	if r.placement {
		recordsFD, otherFD = otherFD, recordsFD
	}
	report, err := r.passOver(ctx, recordsFD, otherFD)
	if dedicated >= 0 {
		_ = unix.Close(dedicated)
	}
	return report, err
}

// passOver is one pass, with recordsDir and otherDir open as recordsFD and
// otherFD, where -1 stands for none.
func (r *layoutRecovery) passOver(ctx context.Context, recordsFD, otherFD int) (dedicatedjournal.RecoverReport, error) {
	var none dedicatedjournal.RecoverReport
	device, inode, err := dedicatedDirectory(recordsFD)
	if errors.Is(err, unix.ENOENT) {
		return none, nil // nothing was recorded there, and nothing is made
	}
	if err != nil {
		return none, err
	}
	// Records that both layouts use may be of Hosts that are being served.
	otherName := filepath.Join(r.otherDir, dedicatedjournal.Directory)
	switch otherDevice, otherInode, err := dedicatedDirectory(otherFD); {
	case errors.Is(err, unix.ENOENT):
	case err != nil:
		return none, fmt.Errorf("%s: %w", otherName, err)
	case otherDevice == device && otherInode == inode:
		return none, fmt.Errorf("it is the same directory as %s", otherName)
	}
	if r.journal == nil || !r.journal.Holds(device, inode) {
		_ = r.journal.Close()
		if r.journal, err = openRecords(recordsFD, r.recordsDir, r.owner); err != nil {
			return none, err
		}
		if !r.journal.Holds(device, inode) {
			return none, errors.New("the directory changed while it was opened")
		}
	}
	// The placement Manager holds the writer lock of its records itself.
	var ended func() error
	if !r.placement {
		ended = func() error {
			if err := checkNoManagerWriter(recordsFD); err != nil {
				return fmt.Errorf("the Manager of %s is not known to have ended: %w", r.recordsDir, err)
			}
			return nil
		}
	}
	observer := dedicatedjournal.LocalObserver{Units: supervisor.SystemdUnitProbe{}}
	return r.journal.RecoverOnceEnded(ctx, observer, supervisor.MountKiller{}, ended)
}

// dedicatedDirectory identifies the directory of the records below the runtime
// directory open as runtimeDirFD, where -1 stands for none. It follows no
// symlink and crosses no mount.
func dedicatedDirectory(runtimeDirFD int) (uint64, uint64, error) {
	if runtimeDirFD < 0 {
		return 0, 0, unix.ENOENT
	}
	fd, err := unix.Openat2(runtimeDirFD, dedicatedjournal.Directory, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_XDEV | unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return 0, 0, err
	}
	device, inode, err := managerDirectoryIdentity(fd)
	_ = unix.Close(fd)
	return device, inode, err
}

// openRecords opens the journal that is below the runtime directory open as
// runtimeDirFD, whose pathname is runtimeDir. It makes none.
func openRecords(runtimeDirFD int, runtimeDir string, owner dedicatedjournal.Owner) (*dedicatedjournal.Journal, error) {
	fd, err := unix.FcntlInt(uintptr(runtimeDirFD), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	directory := os.NewFile(uintptr(fd), runtimeDir)
	journal, err := dedicatedjournal.OpenAt(directory, owner, false)
	_ = directory.Close()
	return journal, err
}
