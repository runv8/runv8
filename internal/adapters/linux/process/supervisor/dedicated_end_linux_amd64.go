//go:build linux && amd64

package supervisor

import (
	"context"
	"errors"
	"os"
	"path"
	"regexp"

	podcgroup "github.com/runv8/runv8/internal/adapters/linux/cgroup"
	"github.com/runv8/runv8/internal/adapters/records/dedicatedjournal"
	"golang.org/x/sys/unix"
)

var dedicatedLeafName = regexp.MustCompile(`^runv8-app-[0-9a-f]{32}\.service$`)

// dedicatedLeafPath reports whether relative names the leaf cgroup of a
// dedicated Host's unit: a unit's name below its Pod's cgroup (the path from
// the cgroup mount). A private process cgroup has no directory part.
func dedicatedLeafPath(relative string) bool {
	dir, name := path.Split(relative)
	return dir != "" && dedicatedLeafName.MatchString(name)
}

// isDedicatedRecord reports whether the record is of a dedicated Host. Such a
// record is kept in the same table as every other, under the same states; what
// differs is that the unit's cgroup belongs to systemd, so a Host's end is the
// generation's end (dedicatedExit), not the removal of a cgroup.
func isDedicatedRecord(process ProcessRecord) bool {
	return dedicatedLeafPath(process.CgroupPath)
}

// DedicatedObserver is what a pass over the dedicated journal observes with:
// the facts the system manager and the kernel give.
func (s *Supervisor) DedicatedObserver() dedicatedjournal.LocalObserver {
	return dedicatedjournal.LocalObserver{Units: SystemdUnitProbe{}}
}

// DedicatedKiller is the means to end a generation of an earlier Manager that is
// still running, by killing its leaf cgroup. The journal decides which
// generations it may be used on.
func (s *Supervisor) DedicatedKiller() dedicatedjournal.Killer { return leafKiller{s} }

type leafKiller struct{ s *Supervisor }

// Kill kills the leaf the generation's attestation recorded.
func (k leafKiller) Kill(ctx context.Context, r dedicatedjournal.Record) error {
	if k.s == nil || k.s.state == nil || r.Attestation == nil {
		return ErrIdentityMismatch
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return k.s.killRecordedLeaf(&r.Attestation.Leaf)
}

// MountKiller is DedicatedKiller for a caller that keeps no Supervisor: it opens
// the cgroup mount for each kill.
type MountKiller struct{}

// Kill kills the leaf the generation's attestation recorded.
func (MountKiller) Kill(ctx context.Context, r dedicatedjournal.Record) error {
	mount, err := openAbsoluteDirectory("/sys/fs/cgroup")
	if err != nil {
		return err
	}
	var stat unix.Stat_t
	if err = unix.Fstat(int(mount.Fd()), &stat); err == nil {
		s := &Supervisor{state: &supervisorState{mount: mount, mountDevice: uint64(stat.Dev), handleKernel: realCgroupHandleKernel{}}}
		err = leafKiller{s}.Kill(ctx, r)
	}
	_ = mount.Close()
	return err
}

// killLeaf writes cgroup.kill on the same mount as the pinned leaf. A leaf
// that is already gone or vanishes during the operation needs no kill.
func killLeaf(leaf *os.File) error {
	control, err := OpenCgroupControl(int(leaf.Fd()), "cgroup.kill", unix.O_WRONLY)
	if err == nil {
		err = writeAndCloseFile(control, []byte("1"))
	}
	if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENODEV) || errors.Is(err, unix.ESTALE) {
		return nil
	}
	return err
}

// killRecordedLeaf opens the leaf by the handle that was recorded and kills it,
// only if it opens: it is checked against the recorded device and inode, so a
// cgroup that took the place of the recorded one is never touched. A handle that
// is stale names a leaf that is gone.
func (s *Supervisor) killRecordedLeaf(identity *podcgroup.CGIdentity) error {
	leaf, err := s.openRecordedCgroup(identity)
	if err != nil {
		if err == unix.ESTALE {
			return nil
		}
		return err
	}
	defer leaf.Close()
	return killLeaf(leaf)
}

// dedicatedExit is exitProven for a dedicated Host. The unit's cgroup belongs to
// systemd and goes with the unit, so it is never emptied and removed: with kill
// the leaf is killed (if it still opens), the generation is settled (its lock
// free, the unit, the process and the leaf proven gone, its record removed), and
// in every case the proof of the exit is the leaf's handle being stale.
func (s *Supervisor) dedicatedExit(ctx context.Context, process ProcessRecord, kill bool) (ExitMethod, error) {
	if kill {
		if err := s.killRecordedLeaf(process.CgroupIdentity); err != nil {
			return unprovenExit("kill_failed", err)
		}
		if !settleGeneration(ctx, s.state.cfg.DedicatedJournal, process.SpawnID) {
			return unprovenExit("remove_failed", errors.Join(ErrExitUnproven, ctx.Err()))
		}
	}
	leaf, err := s.openRecordedCgroup(process.CgroupIdentity)
	if err == nil {
		_ = leaf.Close()
		return unprovenExit("not_empty_deadline", ErrExitUnproven)
	}
	if err != unix.ESTALE {
		return unprovenExit(handleFailureReason(err), err)
	}
	return checkedExitMethod(ctx, ExitRemovedCgroup)
}
