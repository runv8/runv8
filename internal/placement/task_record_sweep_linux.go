package placement

import (
	"errors"
	"os"
	"strings"

	"github.com/runv8/runv8/internal/fsguard"
	"golang.org/x/sys/unix"
)

// A TaskRecord is the key of one claim or result file found in the assignments
// directory. Both files of a task name the same key.
type TaskRecord struct {
	Key    TaskClaimKey
	Result bool
}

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

// ListTaskRecords reads the key of every claim and result file. A file that
// cannot be read, or whose content does not belong to its name, is left out: it
// is known only by the other file of its key, if that one can be read.
func ListTaskRecords(path, root string) ([]TaskRecord, error) {
	names, dir, err := listAssignmentNames(path, root)
	if err != nil {
		return nil, err
	}
	defer unix.Close(dir)
	var records []TaskRecord
	for _, name := range names {
		index := strings.Index(name, taskRecordInfix)
		if index <= 0 {
			continue
		}
		_, result, ok := sandboxTaskRecordName(name[:index], name)
		if !ok {
			continue
		}
		var key TaskClaimKey
		if result {
			var record taskDeleteRecord
			if readTaskClaimRecord(dir, name, &record) != nil || record.Claim.validate() != nil {
				continue
			}
			key = record.Claim.Key
		} else {
			var claim TaskClaim
			if readTaskClaimRecord(dir, name, &claim) != nil || claim.validate() != nil {
				continue
			}
			key = claim.Key
		}
		suffix := ".claim"
		if result {
			suffix = ".result"
		}
		if want, err := taskClaimName(key, suffix); err != nil || want != name {
			continue
		}
		records = append(records, TaskRecord{Key: key, Result: result})
	}
	return records, nil
}

// RemoveTaskRecords removes the claim and then the result of key. A name that
// is already gone is not an error. It takes no lock: a claim and a result are
// written once, under the name of their key, and never replaced. The claim goes
// first, so that no claim is left whose result has been taken away, and a result
// stored meanwhile is either removed here or by StoreTaskDeleteResult.
func RemoveTaskRecords(path, root string, key TaskClaimKey) error {
	dir, err := taskClaimDir(path, root)
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	removed := false
	for _, suffix := range []string{".claim", ".result"} {
		name, err := taskClaimName(key, suffix)
		if err != nil {
			return err
		}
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
