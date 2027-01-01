package placement

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/linux/files/privatedir"
	bundle "github.com/runv8/runv8/internal/adapters/oci"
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

// answerable reports a result within the range that a Delete can answer with.
func (r TaskDeleteResult) answerable() bool {
	year := r.ExitedAt.UTC().Year()
	return r.ExitCode <= math.MaxInt32 && !r.ExitedAt.IsZero() && year >= 1 && year <= 9999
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

// validate checks the claim's form under the placement root: a key, and an
// assignment which names the Gateway it was claimed with.
func (claim TaskClaim) validate(root string) error {
	if err := claim.Key.validate(); err != nil {
		return err
	}
	if err := claim.Assignment.validate(claim.Key.SandboxID); err != nil {
		return err
	}
	instance, _, err := claim.Assignment.Gateway(root)
	if err != nil {
		return err
	}
	if claim.GatewayID != instance {
		return unix.EINVAL
	}
	return nil
}

// taskClaimDigest is the digest of key which names its record files.
func taskClaimDigest(key TaskClaimKey) ([sha256.Size]byte, error) {
	if err := key.validate(); err != nil {
		return [sha256.Size]byte{}, err
	}
	encoded, err := json.Marshal(key)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(encoded), nil
}

func taskClaimName(key TaskClaimKey, suffix string) (string, error) {
	digest, err := taskClaimDigest(key)
	if err != nil {
		return "", err
	}
	return key.SandboxID + taskRecordInfix + hex.EncodeToString(digest[:]) + suffix, nil
}

// taskRecordInfix follows the sandbox ID in the name of every claim and result
// file, so one sandbox's records can be told apart by name alone.
const taskRecordInfix = ".task-"

// sandboxTaskRecordName takes apart the name of a claim or result file of
// sandboxID: the ID, the infix, the key's digest in 64 lower-case hex digits and
// one of the two suffixes. ok is false for every other name.
func sandboxTaskRecordName(sandboxID, name string) (digest [sha256.Size]byte, result, ok bool) {
	rest, found := strings.CutPrefix(name, sandboxID+taskRecordInfix)
	if !found || len(rest) < 2*sha256.Size {
		return digest, false, false
	}
	encoded, suffix := rest[:2*sha256.Size], rest[2*sha256.Size:]
	if suffix != ".claim" && suffix != ".result" || strings.ContainsAny(encoded, "ABCDEF") {
		return digest, false, false
	}
	if _, err := hex.Decode(digest[:], []byte(encoded)); err != nil {
		return [sha256.Size]byte{}, false, false
	}
	return digest, suffix == ".result", true
}

// taskRecordBatch is how many names of the assignments directory, which holds
// the records of every sandbox, are read at a time.
const taskRecordBatch = 128

// readSandboxTaskRecords gives record every claim and result file of sandboxID
// that listing names. On an error the directory was not read to its end, and
// nothing record was given is to be used.
func readSandboxTaskRecords(listing *os.File, sandboxID string, record func(name string, digest [sha256.Size]byte, result bool)) error {
	for {
		names, err := listing.Readdirnames(taskRecordBatch)
		for _, name := range names {
			if digest, result, ok := sandboxTaskRecordName(sandboxID, name); ok {
				record(name, digest, result)
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// recordedTaskBundles is the digest in the name of every claim and result file
// of sandboxID, of whichever assignment. No record is read: an unreadable one
// is known by its name too.
func recordedTaskBundles(path, root, sandboxID string) (map[[sha256.Size]byte]bool, error) {
	dir, _, err := sandboxLockDir(path, root, sandboxID)
	if err != nil {
		return nil, err
	}
	listing := os.NewFile(uintptr(dir), "assignments")
	defer listing.Close()
	digests := make(map[[sha256.Size]byte]bool)
	err = readSandboxTaskRecords(listing, sandboxID, func(_ string, digest [sha256.Size]byte, _ bool) {
		digests[digest] = true
	})
	if err != nil {
		return nil, err
	}
	return digests, nil
}

func taskClaimDir(path, root string) (int, error) {
	if os.Geteuid() != 0 {
		return -1, unix.EPERM
	}
	return privatedir.Open(path, root)
}

// StoreTaskClaim records a claim without replacing another assignment for the
// same task and bundle. The caller holds the sandbox's publication lock.
func StoreTaskClaim(path, root string, claim TaskClaim) error {
	if err := claim.validate(root); err != nil {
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
	name, err := taskClaimName(key, ".claim")
	if err != nil {
		return TaskClaim{}, err
	}
	dir, err := taskClaimDir(path, root)
	if err != nil {
		return TaskClaim{}, err
	}
	defer unix.Close(dir)
	f, err := openTaskRecord(dir, name)
	if err != nil {
		return TaskClaim{}, err
	}
	claim, err := decodeTaskClaim(f, root, key)
	f.Close()
	return claim, err
}

// decodeTaskClaim reads the claim of key from its open file.
func decodeTaskClaim(f *os.File, root string, key TaskClaimKey) (TaskClaim, error) {
	var claim TaskClaim
	if err := decodeTaskRecord(f, &claim); err != nil {
		return TaskClaim{}, err
	}
	if claim.Key != key || claim.validate(root) != nil {
		return TaskClaim{}, errNotTaskRecord
	}
	return claim, nil
}

// ErrResultUnrecordable is of a result which cannot be recorded beside its
// claim: something that is no result stands under the name, or the result is
// out of the range of an answer.
var ErrResultUnrecordable = errors.New("task delete result cannot be recorded")

// StoreTaskDeleteResult fixes the result of the Delete of key's task and returns
// the one that stands: the result stored already, the first one written, else
// result, which is then stored. Without a claim of assignment nothing is stored
// and result stands. It stands with ErrResultUnrecordable too; with any other
// error it is not known which one does. The caller keeps the assignment from
// being retired meanwhile, and the claim's lock, which ctx bounds the wait for,
// keeps the claim from being removed (RemoveTaskRecords).
func StoreTaskDeleteResult(ctx context.Context, path, root string, key TaskClaimKey, assignment SandboxAssignment, result TaskDeleteResult) (TaskDeleteResult, error) {
	claimName, err := taskClaimName(key, ".claim")
	if err != nil {
		return result, err
	}
	dir, err := taskClaimDir(path, root)
	if err != nil {
		return result, err
	}
	defer unix.Close(dir)
	// The turn of a Delete can come after its time, when others were before it.
	held, err := lockTaskClaim(ctx, dir, claimName, takeSandboxLock)
	if NotTaskRecord(err) {
		return result, nil
	}
	if err != nil {
		return result, err
	}
	stands, err := storeResultBeside(held, dir, root, key, assignment, result)
	held.Close()
	return stands, err
}

// storeResultBeside is StoreTaskDeleteResult with the claim's lock taken: held is
// the claim's open file.
func storeResultBeside(held *os.File, dir int, root string, key TaskClaimKey, assignment SandboxAssignment, result TaskDeleteResult) (TaskDeleteResult, error) {
	claim, err := decodeTaskClaim(held, root, key)
	if NotTaskRecord(err) || err == nil && claim.Assignment != assignment {
		return result, nil
	}
	if err != nil {
		return result, err
	}
	stored, err := readTaskDeleteResult(dir, claim)
	if err == nil {
		return stored, nil
	}
	if !NotTaskRecord(err) {
		return result, err
	}
	if !errors.Is(err, unix.ENOENT) {
		return result, fmt.Errorf("%w: %w", ErrResultUnrecordable, err)
	}
	result.ExitedAt = result.ExitedAt.UTC()
	if !result.answerable() {
		return result, ErrResultUnrecordable
	}
	name, err := taskClaimName(key, ".result")
	if err != nil {
		return result, err
	}
	data, err := json.Marshal(taskDeleteRecord{Claim: claim, Result: result})
	if err != nil {
		return result, err
	}
	return result, storeTaskClaimRecord(dir, name, data)
}

// LoadTaskDeleteResult returns the result recorded beside claim.
func LoadTaskDeleteResult(path, root string, claim TaskClaim) (TaskDeleteResult, error) {
	dir, err := taskClaimDir(path, root)
	if err != nil {
		return TaskDeleteResult{}, err
	}
	defer unix.Close(dir)
	return readTaskDeleteResult(dir, claim)
}

// readTaskDeleteResult reads the result recorded for claim's task.
func readTaskDeleteResult(dir int, claim TaskClaim) (TaskDeleteResult, error) {
	name, err := taskClaimName(claim.Key, ".result")
	if err != nil {
		return TaskDeleteResult{}, err
	}
	var record taskDeleteRecord
	if err := readTaskClaimRecord(dir, name, &record); err != nil {
		return TaskDeleteResult{}, err
	}
	if record.Claim != claim || !record.Result.answerable() {
		return TaskDeleteResult{}, errNotTaskRecord
	}
	if err := unix.Fsync(dir); err != nil {
		return TaskDeleteResult{}, err
	}
	return record.Result, nil
}

// storeTaskClaimRecord writes data to an unnamed file and links it as name, so a
// process that dies before the link leaves nothing behind. A name that is there
// is kept, and is as good when its bytes are the same.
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
			return errNotTaskRecord
		}
	}
	return unix.Fsync(dir)
}

// errNotTaskRecord says that a name holds no record of the task: nothing is
// there, or something of another form, or the record of another task or
// assignment.
var errNotTaskRecord = errors.New("not the task's record")

// NotTaskRecord reports such a failure. Any other one, such as EIO or EMFILE,
// leaves open whether there is a record.
func NotTaskRecord(err error) bool { return errors.Is(err, errNotTaskRecord) }

const maxTaskRecord = 32768

// openTaskRecord opens a claim or result file by its name. It is the one place
// which says by an open's failure that there is no record.
func openTaskRecord(dir int, name string) (*os.File, error) {
	fd, err := openRecord(dir, name, unix.O_RDONLY)
	switch err {
	case nil:
	case unix.ENOENT, unix.ELOOP, unix.ENXIO, unix.ENODEV:
		// Nothing, a link, or a socket or device.
		return nil, fmt.Errorf("%w: %w", errNotTaskRecord, err)
	default:
		return nil, err
	}
	f := os.NewFile(uintptr(fd), name)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		f.Close()
		return nil, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Mode&07777 != 0600 || st.Uid != 0 || st.Nlink != 1 || st.Size <= 0 || st.Size > maxTaskRecord {
		f.Close()
		return nil, errNotTaskRecord
	}
	return f, nil
}

func decodeTaskRecord(f *os.File, value any) error {
	data, err := io.ReadAll(io.LimitReader(f, maxTaskRecord+1))
	if err != nil {
		return err
	}
	if len(data) > maxTaskRecord || !utf8.Valid(data) {
		return errNotTaskRecord
	}
	if raw, ok := value.(*json.RawMessage); ok {
		*raw = data
		return nil
	}
	// A decode error, an invalid timestamp included, means that the record is
	// malformed.
	if err := json.Unmarshal(data, value); err != nil {
		return fmt.Errorf("invalid task record: %w: %w", errNotTaskRecord, err)
	}
	canonical, err := json.Marshal(value)
	if err != nil || !bytes.Equal(canonical, data) {
		return errNotTaskRecord
	}
	return nil
}

func readTaskClaimRecord(dir int, name string, value any) error {
	f, err := openTaskRecord(dir, name)
	if err != nil {
		return err
	}
	defer f.Close()
	return decodeTaskRecord(f, value)
}

// readRecordedClaim reads the claim in the claim or result file name, whether or
// not the file can be used for an answer. The name is made from the task's key: a
// file which holds another key is no record, and no reader would use it.
func readRecordedClaim(dir int, name string) (TaskClaim, error) {
	var record taskDeleteRecord
	var err error
	if strings.HasSuffix(name, ".result") {
		err = readTaskClaimRecord(dir, name, &record)
	} else {
		err = readTaskClaimRecord(dir, name, &record.Claim)
	}
	if err != nil {
		return TaskClaim{}, err
	}
	if want, err := taskClaimName(record.Claim.Key, filepath.Ext(name)); err != nil || want != name {
		return TaskClaim{}, errNotTaskRecord
	}
	return record.Claim, nil
}

// lockTaskClaim opens the claim file name and locks it by lock; closing the file
// releases it. A Gateway stores a result only while holding it, and the placement
// Manager removes a claim that can be opened only so. The retirement of the
// assignment does not take it: it excludes both by other locks.
func lockTaskClaim(ctx context.Context, dir int, name string, lock func(ctx context.Context, dir int, name string, f *os.File) error) (*os.File, error) {
	for attempt := 1; ; attempt++ {
		f, err := openTaskRecord(dir, name)
		if err != nil {
			return nil, err
		}
		if err = lock(ctx, dir, name, f); err == nil {
			return f, nil
		}
		f.Close()
		if attempt >= sandboxLockAttempts || !lockNameChanged(err) {
			return nil, err
		}
	}
}

// RemoveSandboxTaskRecords removes the claim and result files of assignment's
// sandbox. The caller holds the publication lock and the sandbox lock (lockFD)
// and has proof that every writer ended. A file goes when it names this very
// assignment, a task's result before its claim. When the other file of the task
// is no record, that one goes first, as only the readable one tells whose both
// are; if it cannot be removed, both stay. So the sweep of gone bundles finds
// what is left of a task that it could find before. Anything else, a record of
// another assignment included, stays. Every file is read before one is removed:
// after an I/O error of a read all of them are there.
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
	// The names of each task's files, the result first.
	tasks := make(map[[sha256.Size]byte][2]string)
	err = readSandboxTaskRecords(listing, assignment.SandboxID, func(name string, digest [sha256.Size]byte, result bool) {
		names := tasks[digest]
		if result {
			names[0] = name
		} else {
			names[1] = name
		}
		tasks[digest] = names
	})
	listing.Close()
	if err != nil {
		return err
	}
	type records struct {
		unreadable string   // the other file, which is no record
		own        []string // the files of assignment, the result first
	}
	var going []records
	for _, names := range tasks {
		var task records
		for _, name := range names {
			if name == "" {
				continue
			}
			claim, err := readRecordedClaim(dir, name)
			switch {
			case NotTaskRecord(err):
				task.unreadable = name
			case err != nil:
				return err
			case claim.Assignment == assignment:
				task.own = append(task.own, name)
			}
		}
		if len(task.own) > 0 {
			going = append(going, task)
		}
	}
	removed := false
	for _, task := range going {
		if task.unreadable != "" {
			if err := unix.Unlinkat(dir, task.unreadable, 0); err != nil && !errors.Is(err, unix.ENOENT) {
				continue
			}
		}
		for _, name := range task.own {
			if err := unix.Unlinkat(dir, name, 0); err != nil && !errors.Is(err, unix.ENOENT) {
				return err
			}
			removed = true
		}
	}
	if removed {
		return unix.Fsync(dir)
	}
	return nil
}
