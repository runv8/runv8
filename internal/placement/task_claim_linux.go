package placement

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/runv8/runv8/internal/bundle"
	"github.com/runv8/runv8/internal/fsguard"
	"github.com/runv8/runv8/internal/privatedir"
	"golang.org/x/sys/unix"
)

// TaskClaimKey identifies the original task bundle independently of its owner.
type TaskClaimKey struct {
	SandboxID string          `json:"sandbox_id"`
	TaskID    string          `json:"task_id"`
	BundleDir string          `json:"bundle_dir"`
	Bundle    bundle.Identity `json:"bundle"`
}

// TaskClaim binds a task bundle to the assignment which published its address.
type TaskClaim struct {
	Key        TaskClaimKey      `json:"key"`
	Assignment SandboxAssignment `json:"assignment"`
	GatewayID  string            `json:"gateway_id"`
}

// TaskDeleteResult is the confirmed result for a single task.
type TaskDeleteResult struct {
	PID      uint32    `json:"pid"`
	ExitCode uint32    `json:"exit_code"`
	ExitedAt time.Time `json:"exited_at"`
}

type taskDeleteRecord struct {
	Claim  TaskClaim        `json:"claim"`
	Result TaskDeleteResult `json:"result"`
}

func (key TaskClaimKey) validate() error {
	if !fsguard.ValidID(key.SandboxID) || !fsguard.ValidID(key.TaskID) ||
		!utf8.ValidString(key.BundleDir) || !filepath.IsAbs(key.BundleDir) ||
		filepath.Clean(key.BundleDir) != key.BundleDir || len(key.BundleDir) > fsguard.MaxPathBytes ||
		strings.IndexByte(key.BundleDir, 0) >= 0 {
		return unix.EINVAL
	}
	for _, identity := range []bundle.FileIdentity{key.Bundle.Directory, key.Bundle.Config} {
		if identity.Inode == 0 || identity.BirthNanos >= 1_000_000_000 {
			return unix.EINVAL
		}
	}
	if len(key.Bundle.ConfigSHA256) != 64 || strings.Trim(key.Bundle.ConfigSHA256, "0123456789abcdef") != "" {
		return unix.EINVAL
	}
	return nil
}

func (claim TaskClaim) validate() error {
	if err := claim.Key.validate(); err != nil {
		return err
	}
	if err := claim.Assignment.validate(claim.Key.SandboxID); err != nil {
		return err
	}
	if len(claim.GatewayID) != 32 || strings.Trim(claim.GatewayID, "0123456789abcdef") != "" {
		return unix.EINVAL
	}
	return nil
}

func taskClaimName(key TaskClaimKey, suffix string) (string, error) {
	if err := key.validate(); err != nil {
		return "", err
	}
	encoded, err := json.Marshal(key)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(encoded)
	return key.SandboxID + taskRecordInfix + hex.EncodeToString(digest[:]) + suffix, nil
}

// taskRecordInfix follows the sandbox ID in the name of every claim and result
// file, so one sandbox's records can be told apart by name alone.
const taskRecordInfix = ".task-"

// sandboxTaskRecordName reports whether name is exactly the name of a claim or
// result file of sandboxID: the ID, the infix, 64 lower-case hex digits and one
// of the two suffixes.
func sandboxTaskRecordName(sandboxID, name string) bool {
	rest, ok := strings.CutPrefix(name, sandboxID+taskRecordInfix)
	if !ok || len(rest) < 64 {
		return false
	}
	if strings.Trim(rest[:64], "0123456789abcdef") != "" {
		return false
	}
	return rest[64:] == ".claim" || rest[64:] == ".result"
}

func taskClaimDir(path, root string) (int, error) {
	if os.Geteuid() != 0 {
		return -1, unix.EPERM
	}
	return privatedir.Open(path, root)
}

// StoreTaskClaim records a claim without replacing another assignment for the
// same task and bundle. The caller must serialize publication and retirement.
func StoreTaskClaim(path, root string, claim TaskClaim) error {
	if err := claim.validate(); err != nil {
		return err
	}
	name, err := taskClaimName(claim.Key, ".claim")
	if err != nil {
		return err
	}
	dir, err := taskClaimDir(path, root)
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	data, err := json.Marshal(claim)
	if err != nil {
		return err
	}
	return storeTaskClaimRecord(dir, name, data)
}

// LoadTaskClaim returns the claim for the exact original task bundle.
func LoadTaskClaim(path, root string, key TaskClaimKey) (TaskClaim, error) {
	var claim TaskClaim
	name, err := taskClaimName(key, ".claim")
	if err != nil {
		return claim, err
	}
	dir, err := taskClaimDir(path, root)
	if err != nil {
		return claim, err
	}
	defer unix.Close(dir)
	if err := readTaskClaimRecord(dir, name, &claim); err != nil {
		return TaskClaim{}, err
	}
	if claim.Key != key || claim.validate() != nil {
		return TaskClaim{}, unix.ESTALE
	}
	return claim, nil
}

// StoreTaskDeleteResult saves a confirmed result only for the matching claim.
// The caller must serialize this operation with claim retirement.
func StoreTaskDeleteResult(path, root string, claim TaskClaim, result TaskDeleteResult) error {
	if err := claim.validate(); err != nil {
		return err
	}
	if result.ExitedAt.IsZero() || result.ExitedAt.Year() < 1 || result.ExitedAt.Year() > 9999 {
		return unix.EINVAL
	}
	result.ExitedAt = result.ExitedAt.UTC()
	name, err := taskClaimName(claim.Key, ".result")
	if err != nil {
		return err
	}
	dir, err := taskClaimDir(path, root)
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	claimName, _ := taskClaimName(claim.Key, ".claim")
	var existing TaskClaim
	if err := readTaskClaimRecord(dir, claimName, &existing); err != nil {
		return err
	}
	if existing != claim {
		return unix.ESTALE
	}
	data, err := json.Marshal(taskDeleteRecord{Claim: claim, Result: result})
	if err != nil {
		return err
	}
	return storeTaskClaimRecord(dir, name, data)
}

// LoadTaskDeleteResult returns a result only for the matching claim.
func LoadTaskDeleteResult(path, root string, claim TaskClaim) (TaskDeleteResult, error) {
	var result TaskDeleteResult
	if err := claim.validate(); err != nil {
		return result, err
	}
	name, err := taskClaimName(claim.Key, ".result")
	if err != nil {
		return result, err
	}
	dir, err := taskClaimDir(path, root)
	if err != nil {
		return result, err
	}
	defer unix.Close(dir)
	claimName, _ := taskClaimName(claim.Key, ".claim")
	var existing TaskClaim
	if err := readTaskClaimRecord(dir, claimName, &existing); err != nil {
		return result, err
	}
	if existing != claim {
		return result, unix.ESTALE
	}
	var record taskDeleteRecord
	if err := readTaskClaimRecord(dir, name, &record); err != nil {
		return result, err
	}
	if record.Claim != claim || record.Result.ExitedAt.IsZero() {
		return result, unix.ESTALE
	}
	if err := unix.Fsync(dir); err != nil {
		return result, err
	}
	return record.Result, nil
}

// storeTaskClaimRecord writes data to an unnamed file and links it as name, so
// a process that dies halfway leaves no name behind and nothing needs sweeping.
// An existing name is kept when its bytes are equal and ESTALE otherwise.
func storeTaskClaimRecord(dir int, name string, data []byte) error {
	fd, err := unix.Openat(dir, ".", unix.O_TMPFILE|unix.O_WRONLY|unix.O_CLOEXEC, 0600)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(fd), "task-record")
	err = unix.Fchmod(fd, 0600)
	if err == nil {
		_, err = f.Write(data)
	}
	if err == nil {
		err = f.Sync()
	}
	if err == nil {
		err = unix.Linkat(unix.AT_FDCWD, fmt.Sprintf("/proc/self/fd/%d", fd), dir, name, unix.AT_SYMLINK_FOLLOW)
	}
	closeErr := f.Close()
	if err != nil && err != unix.EEXIST {
		return err
	}
	if err == nil && closeErr != nil {
		return closeErr
	}
	if err == unix.EEXIST {
		var existing json.RawMessage
		if err := readTaskClaimRecord(dir, name, &existing); err != nil {
			return err
		}
		if !bytes.Equal(existing, data) {
			return unix.ESTALE
		}
	}
	return unix.Fsync(dir)
}

func readTaskClaimRecord(dir int, name string, value any) error {
	fd, err := unix.Openat(dir, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(fd), name)
	defer f.Close()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return err
	}
	const maxRecord = 32768
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Mode&07777 != 0600 || st.Uid != 0 || st.Nlink != 1 || st.Size <= 0 || st.Size > maxRecord {
		return unix.ESTALE
	}
	data, err := io.ReadAll(io.LimitReader(f, maxRecord+1))
	if err != nil {
		return err
	}
	if len(data) > maxRecord || !utf8.Valid(data) {
		return unix.ESTALE
	}
	if raw, ok := value.(*json.RawMessage); ok {
		*raw = data
		return nil
	}
	if err := json.Unmarshal(data, value); err != nil {
		return fmt.Errorf("invalid task record: %w", err)
	}
	canonical, err := json.Marshal(value)
	if err != nil || !bytes.Equal(canonical, data) {
		return unix.ESTALE
	}
	return nil
}

// notTaskRecord reports a read failure that says the file is not a record of
// this form: another shape (ESTALE), not valid JSON, gone (ENOENT) or a link
// (ELOOP). Any other failure, such as EIO or EMFILE, says nothing about whose
// record it is, so the removal that met it stops and is retried.
func notTaskRecord(err error) bool {
	var syntax *json.SyntaxError
	var typed *json.UnmarshalTypeError
	return errors.Is(err, unix.ESTALE) || errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ELOOP) ||
		errors.As(err, &syntax) || errors.As(err, &typed)
}

// RemoveSandboxTaskRecords removes the claim and result files of assignment's
// sandbox, results first. The caller holds the publication lock and the
// sandbox lock (lockFD) and has proof that every writer ended. Only a file
// whose whole name matches, which is a private regular file of this user with
// one link and which names this very assignment is removed; anything else, a
// record of another assignment included, stays.
func RemoveSandboxTaskRecords(path, root string, lockFD int, assignment SandboxAssignment) error {
	dir, lockName, err := sandboxLockDir(path, root, assignment.SandboxID)
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	var held, named unix.Stat_t
	if err := unix.Fstat(lockFD, &held); err != nil {
		return err
	}
	if err := unix.Fstatat(dir, lockName, &named, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	if held.Dev != named.Dev || held.Ino != named.Ino {
		return fmt.Errorf("sandbox lock name changed: %w", unix.ESTALE)
	}
	duplicate, err := unix.Dup(dir)
	if err != nil {
		return err
	}
	listing := os.NewFile(uintptr(duplicate), "assignments")
	names, err := listing.Readdirnames(-1)
	listing.Close()
	if err != nil {
		return err
	}
	var results, claims []string
	for _, name := range names {
		switch {
		case !sandboxTaskRecordName(assignment.SandboxID, name):
		case strings.HasSuffix(name, ".result"):
			results = append(results, name)
		default:
			claims = append(claims, name)
		}
	}
	removed := false
	for _, name := range append(results, claims...) {
		var owner SandboxAssignment
		if strings.HasSuffix(name, ".result") {
			var record taskDeleteRecord
			if err := readTaskClaimRecord(dir, name, &record); err != nil {
				if notTaskRecord(err) {
					continue
				}
				return err
			}
			owner = record.Claim.Assignment
		} else {
			var claim TaskClaim
			if err := readTaskClaimRecord(dir, name, &claim); err != nil {
				if notTaskRecord(err) {
					continue
				}
				return err
			}
			owner = claim.Assignment
		}
		if owner != assignment {
			continue
		}
		if err := unix.Unlinkat(dir, name, 0); err != nil && !errors.Is(err, unix.ENOENT) {
			return err
		}
		removed = true
	}
	if removed {
		return unix.Fsync(dir)
	}
	return nil
}
