package placement

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"golang.org/x/sys/unix"
)

// ListSandboxIDs names every sandbox that has an assignment or a lock file.
func ListSandboxIDs(path, root string) ([]string, error) {
	names, dir, err := listAssignmentNames(path, root)
	if err != nil {
		return nil, err
	}
	unix.Close(dir)
	var ids []string
	seen := map[string]bool{}
	for _, name := range names {
		id, ok := strings.CutSuffix(name, ".assignment")
		if !ok {
			id, ok = strings.CutSuffix(name, ".lock")
		}
		if ok && fsguard.ValidID(id) && !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	return ids, nil
}

// ListTaskRecords reads the keys of the claim and result files, each key once. A
// file that cannot be read, or whose content does not belong to its name, is
// left out: it is known only by the other file of its key, if that one can be
// read.
func ListTaskRecords(path, root string) ([]TaskClaimKey, error) {
	names, dir, err := listAssignmentNames(path, root)
	if err != nil {
		return nil, err
	}
	defer unix.Close(dir)
	var keys []TaskClaimKey
	seen := map[TaskClaimKey]bool{}
	for _, name := range names {
		index := strings.Index(name, taskRecordInfix)
		if index <= 0 {
			continue
		}
		if _, _, ok := sandboxTaskRecordName(name[:index], name); !ok {
			continue
		}
		if claim, err := readRecordedClaim(dir, name); err == nil && !seen[claim.Key] {
			seen[claim.Key] = true
			keys = append(keys, claim.Key)
		}
	}
	return keys, nil
}

// ErrPublicationLock says that RemoveTaskRecords could not take the lock which
// every task of the sandbox needs.
var ErrPublicationLock = errors.New("publication lock not taken")

// RemoveTaskRecords removes the result and the claim of key if gone still says
// that the task's bundle is no longer there once nobody else can write or remove
// either file. A name that is already gone is not an error.
func RemoveTaskRecords(ctx context.Context, path, root string, key TaskClaimKey, gone func() bool) error {
	claimName, err := taskClaimName(key, ".claim")
	if err != nil {
		return err
	}
	resultName, err := taskClaimName(key, ".result")
	if err != nil {
		return err
	}
	dir, err := taskClaimDir(path, root)
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	// The publication lock keeps out the launchers, which claim, and the
	// retirement of the sandbox's assignment. Without an assignment there is
	// neither.
	publication, err := AcquireSandboxPublicationLock(ctx, path, root, key.SandboxID)
	if err != nil && !errors.Is(err, unix.ENOENT) {
		return fmt.Errorf("%w: %w", ErrPublicationLock, err)
	}
	// The claim's lock keeps out a Gateway which stores a result: it does so
	// only beside a claim that it could lock.
	claim, err := lockTaskClaim(ctx, dir, claimName, waitSandboxLock)
	if NotTaskRecord(err) {
		// There is no claim to lock, only the time to look at.
		err = contextEnded(ctx)
	}
	if err == nil {
		// No assignment of the sandbox is made while this is held.
		unlock := assignmentsMade.Lock(key.SandboxID)
		if err = checkAssignmentStands(dir, key.SandboxID, publication); err == nil {
			// A Delete may be waiting for the claim: no look without time left.
			err = contextEnded(ctx)
		}
		if err == nil && gone() {
			if err = contextEnded(ctx); err == nil {
				err = removeRecordPair(dir, resultName, claimName)
			}
		}
		unlock()
	}
	// Either can be nil, which Close takes.
	_ = claim.Close()
	_ = publication.Close()
	return err
}

// removeRecordPair removes a task's result and claim. The one that the key can be
// read from goes last, so that a removal cut short is found again.
func removeRecordPair(dir int, result, claim string) error {
	first, last := result, claim
	if _, err := readRecordedClaim(dir, claim); NotTaskRecord(err) {
		first, last = claim, result
	} else if err != nil {
		return err
	}
	removed := false
	for _, name := range []string{first, last} {
		if err := unix.Unlinkat(dir, name, 0); err != nil {
			if errors.Is(err, unix.ENOENT) {
				continue
			}
			return err
		}
		removed = true
	}
	if removed {
		return unix.Fsync(dir)
	}
	return nil
}

// checkAssignmentStands reports an assignment of the sandbox other than the one
// whose publication lock is held; nil is no lock. None at all is no error.
func checkAssignmentStands(dir int, sandboxID string, publication *os.File) error {
	var held, named unix.Stat_t
	if err := unix.Fstatat(dir, sandboxID+".assignment", &named, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil
		}
		return err
	}
	if publication == nil {
		return unix.ESTALE
	}
	if err := unix.Fstat(int(publication.Fd()), &held); err != nil {
		return err
	}
	if held.Dev != named.Dev || held.Ino != named.Ino {
		return unix.ESTALE
	}
	return nil
}

func listAssignmentNames(path, root string) ([]string, int, error) {
	dir, err := taskClaimDir(path, root)
	if err != nil {
		return nil, -1, err
	}
	duplicate, err := unix.Dup(dir)
	if err != nil {
		unix.Close(dir)
		return nil, -1, err
	}
	listing := os.NewFile(uintptr(duplicate), "assignments")
	names, err := listing.Readdirnames(-1)
	listing.Close()
	if err != nil {
		unix.Close(dir)
		return nil, -1, err
	}
	return names, dir, nil
}
