package placement

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

// RemoveReclaimedSandboxAssignment finishes placement's reclaim with both the
// sandbox lock and the assignment's publication lock still held by the caller.
func RemoveReclaimedSandboxAssignment(ctx context.Context, path, root string, lockFD int, publication *os.File, want SandboxAssignment) error {
	dir, _, err := sandboxLockDir(path, root, want.SandboxID)
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	route, st, err := readSandboxAssignment(publication, want.SandboxID)
	if err != nil {
		return err
	}
	if route != want {
		return fmt.Errorf("sandbox assignment changed: %w", unix.ESTALE)
	}
	return unlinkSwitchAssignment(ctx, dir, root, lockFD, route, st)
}

// unlinkSwitchAssignment consumes a handoff before the assignment that owns
// it. The caller holds the publication flock and, if lockFD is valid, the
// sandbox flock. Single startup alone can encounter an absent sandbox lock.
func unlinkSwitchAssignment(ctx context.Context, dir int, root string, lockFD int, route SandboxAssignment, assignment unix.Stat_t) error {
	name := route.SandboxID + ".assignment"
	if err := checkRecordName(dir, name, assignment); err != nil {
		return err
	}
	if lockFD >= 0 {
		lock, err := sandboxLockStat(lockFD)
		if err != nil {
			return err
		}
		if err := checkRecordName(dir, route.SandboxID+".lock", lock); err != nil {
			return err
		}
		data, err := handoffData(route)
		if err != nil {
			return err
		}
		matched, err := matchHandoff(lockFD, lock, data)
		if err != nil {
			return err
		}
		if matched {
			if err := removeHandoffClaims(ctx, dir, root, route); err != nil {
				return err
			}
		}
	}
	if err := contextEnded(ctx); err != nil {
		return err
	}
	return unlinkSandboxAssignment(dir, name, assignment)
}

func handoffData(route SandboxAssignment) ([]byte, error) {
	data, err := json.Marshal(route)
	if err != nil {
		return nil, err
	}
	return append([]byte("runv8 single-manager publication handoff\n"), data...), nil
}

func matchHandoff(fd int, lock unix.Stat_t, want []byte) (bool, error) {
	if lock.Size != int64(len(want)) {
		return false, nil
	}
	data := make([]byte, len(want))
	n, err := unix.Pread(fd, data, 0)
	if err != nil {
		return false, err
	}
	if n != len(data) {
		return false, io.ErrUnexpectedEOF
	}
	return bytes.Equal(data, want), nil
}

func writeHandoff(ctx context.Context, dir, lockFD int, lock unix.Stat_t, route SandboxAssignment) error {
	data, err := handoffData(route)
	if err != nil {
		return err
	}
	matched, err := matchHandoff(lockFD, lock, data)
	if err != nil {
		return err
	}
	if err := contextEnded(ctx); err != nil {
		return err
	}
	if !matched {
		if err := unix.Ftruncate(lockFD, 0); err != nil {
			return err
		}
		n, err := unix.Pwrite(lockFD, data, 0)
		if err != nil {
			return err
		}
		if n != len(data) {
			return io.ErrShortWrite
		}
	}
	if err := unix.Fsync(lockFD); err != nil {
		return err
	}
	return unix.Fsync(dir)
}

func removeHandoffClaims(ctx context.Context, dir int, root string, route SandboxAssignment) error {
	listing, err := openRecordListing(dir)
	if err != nil {
		return err
	}
	defer listing.Close()
	var claims []string
	err = readRecordNames(ctx, listing, func(name string) error {
		if _, result, ok := sandboxTaskRecordName(route.SandboxID, name); !ok || result {
			return nil
		}
		claim, err := readRecordedClaim(dir, name)
		switch {
		case NotTaskRecord(err):
			return nil
		case err != nil:
			return fmt.Errorf("read %s: %w", name, err)
		case claim.Assignment == route && claim.validate(root) == nil:
			claims = append(claims, name)
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, name := range claims {
		if err := contextEnded(ctx); err != nil {
			return err
		}
		if err := unix.Unlinkat(dir, name, 0); err != nil && !errors.Is(err, unix.ENOENT) {
			return fmt.Errorf("remove %s: %w", name, err)
		}
	}
	if err := contextEnded(ctx); err != nil {
		return err
	}
	// Retry the sync even if a previous attempt already removed the claims.
	return unix.Fsync(dir)
}
