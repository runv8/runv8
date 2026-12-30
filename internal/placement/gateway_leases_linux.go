package placement

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/runv8/runv8/internal/bundle"
	"github.com/runv8/runv8/internal/fsguard"
	"github.com/runv8/runv8/internal/privatedir"
	"golang.org/x/sys/unix"
)

// GatewayLeases owns accepted assignment locks until retirement or abort.
type GatewayLeases struct {
	assignmentDir, runtimeDir string
	mu                        sync.Mutex
	leases                    map[string]*GatewayLease
}

// GatewayLease represents one staged activation. Its operations may be called concurrently.
type GatewayLease struct {
	owner                        *GatewayLeases
	assignment                   SandboxAssignment
	ioMu                         sync.Mutex
	lockFD, httpFD               int
	committed, removing, removed bool // protected by owner.mu
	// bundles is what the lease knows of its sandbox's task bundles, by the
	// digest in the names of a bundle's record files. It lasts as long as the
	// lease and is written to no file. Protected by owner.mu.
	bundles map[[sha256.Size]byte]taskBundle
	listed  bool // earlier records are noted in bundles; protected by ioMu
}

// taskBundle is one bundle's entry: created is the latest task made from it,
// and closed says that the assignment takes no Create of the bundle: a Delete
// of such a task is recorded, or an earlier assignment left a record of the
// bundle, a claim alone being enough.
type taskBundle struct {
	created taskGeneration
	closed  bool
}

// taskGeneration tells apart the tasks a lease can be asked about: the owner
// session which created a task, and the sequence it did so with. Each session
// counts its sequences from the start.
type taskGeneration struct {
	ownerSession string
	sequence     uint64
}

func NewGatewayLeases(assignmentDir, runtimeDir string) *GatewayLeases {
	return &GatewayLeases{assignmentDir: assignmentDir, runtimeDir: runtimeDir, leases: make(map[string]*GatewayLease)}
}

// Stage takes ownership of the already validated descriptors only on success.
func (g *GatewayLeases) Stage(a GatewayActivation, fds []int) (*GatewayLease, error) {
	if err := a.validate(); err != nil {
		return nil, err
	}
	if len(fds) != 1+boolInt(a.HasHTTPFD) || fds[0] < 0 || (a.HasHTTPFD && (fds[1] < 0 || fds[1] == fds[0])) {
		return nil, fmt.Errorf("invalid activation descriptors")
	}
	l := &GatewayLease{owner: g, assignment: a.Assignment, lockFD: fds[0], httpFD: -1, bundles: make(map[[sha256.Size]byte]taskBundle)}
	if a.HasHTTPFD {
		l.httpFD = fds[1]
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, exists := g.leases[a.Assignment.SandboxID]; exists {
		return nil, fmt.Errorf("sandbox lease already exists")
	}
	g.leases[a.Assignment.SandboxID] = l
	return l, nil
}

// Matches checks only the in-memory identity, including pending leases.
func (g *GatewayLeases) Matches(sandboxID, assignmentID, gatewayGeneration string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	l := g.leases[sandboxID]
	return l != nil && l.assignment.AssignmentID == assignmentID && l.assignment.GatewayGeneration == gatewayGeneration
}

// Commit registers a staged lease without performing I/O. It succeeds once.
func (l *GatewayLease) Commit() bool {
	g := l.owner
	g.mu.Lock()
	defer g.mu.Unlock()
	if l.committed || l.removing || l.removed {
		return false
	}
	l.committed = true
	return true
}

// noteTaskBundle applies note to the entry of key's bundle in the sandbox's
// committed lease. Without such a lease, or with a key which names no record
// file, nothing is noted.
func (g *GatewayLeases) noteTaskBundle(key TaskClaimKey, note func(*taskBundle)) {
	digest, err := taskClaimDigest(key)
	if err != nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if l := g.leases[key.SandboxID]; l != nil && l.committed {
		entry := l.bundles[digest]
		note(&entry)
		l.bundles[digest] = entry
	}
}

// NoteTaskCreate notes that the owner session's Create of sequence made a task
// from the bundle. It does no I/O.
func (g *GatewayLeases) NoteTaskCreate(sandboxID, taskID, bundleDir string, identity bundle.Identity, ownerSession string, sequence uint64) {
	key := TaskClaimKey{SandboxID: sandboxID, TaskID: taskID, BundleDir: bundleDir, Bundle: identity}
	g.noteTaskBundle(key, func(b *taskBundle) { b.created = taskGeneration{ownerSession, sequence} })
}

// NoteTaskDelete notes that a Delete of a task made from the bundle is
// recorded. It does no I/O.
func (g *GatewayLeases) NoteTaskDelete(sandboxID, taskID, bundleDir string, identity bundle.Identity) {
	key := TaskClaimKey{SandboxID: sandboxID, TaskID: taskID, BundleDir: bundleDir, Bundle: identity}
	g.noteTaskBundle(key, func(b *taskBundle) { b.closed = true })
}

// TaskBundleClosed reports that the sandbox's assignment takes no further
// Create of the bundle: a Delete of a task made from it is recorded, or an
// earlier assignment left a record of it. It does no I/O.
func (g *GatewayLeases) TaskBundleClosed(sandboxID, taskID, bundleDir string, identity bundle.Identity) bool {
	digest, err := taskClaimDigest(TaskClaimKey{SandboxID: sandboxID, TaskID: taskID, BundleDir: bundleDir, Bundle: identity})
	if err != nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	l := g.leases[sandboxID]
	return l != nil && l.committed && l.bundles[digest].closed
}

// TakeHTTP transfers the committed lease's HTTP descriptor at most once.
func (g *GatewayLeases) TakeHTTP(sandboxID string) *os.File {
	g.mu.Lock()
	defer g.mu.Unlock()
	l := g.leases[sandboxID]
	if l == nil || !l.committed || l.removing || l.httpFD < 0 {
		return nil
	}
	f := os.NewFile(uintptr(l.httpFD), "gateway-http")
	l.httpFD = -1
	return f
}

// PublishTaskServiceDirectory requires the caller to hold the publication lock.
// It uses the committed ownership lease without reacquiring that lock.
func (g *GatewayLeases) PublishTaskServiceDirectory(sandboxID string) (fsguard.Pin, fsguard.Pin, fsguard.Pin, error) {
	var zero fsguard.Pin
	g.mu.Lock()
	l := g.leases[sandboxID]
	g.mu.Unlock()
	if l == nil {
		return zero, zero, zero, unix.ESTALE
	}
	l.ioMu.Lock()
	defer l.ioMu.Unlock()
	g.mu.Lock()
	valid := g.leases[sandboxID] == l && l.committed && !l.removing && !l.removed
	g.mu.Unlock()
	if !valid {
		return zero, zero, zero, unix.ESTALE
	}
	// The address is not published yet, so this assignment has claimed nothing:
	// every record of the sandbox is an earlier assignment's, whose delete
	// launcher may still be given what it stored.
	if !l.listed {
		digests, err := recordedTaskBundles(g.assignmentDir, g.runtimeDir, sandboxID)
		if err != nil {
			return zero, zero, zero, err
		}
		g.mu.Lock()
		for digest := range digests {
			l.bundles[digest] = taskBundle{closed: true}
		}
		g.mu.Unlock()
		l.listed = true
	}
	if err := PrepareSandboxTaskDirectory(g.assignmentDir, g.runtimeDir, l.lockFD, l.assignment); err != nil {
		return zero, zero, zero, err
	}
	if err := PublishSandboxTaskDirectory(g.assignmentDir, g.runtimeDir, l.lockFD, l.assignment); err != nil {
		return zero, zero, zero, err
	}
	r, err := LoadSandboxTaskDirectoryReservation(g.assignmentDir, g.runtimeDir, l.lockFD, l.assignment)
	if err != nil {
		return zero, zero, zero, err
	}
	dir, _, err := sandboxLockDir(g.assignmentDir, g.runtimeDir, sandboxID)
	if err != nil {
		return zero, zero, zero, err
	}
	defer unix.Close(dir)
	pins, err := readTaskDirectoryPins(dir, sandboxID+".task-directory-pins")
	if err != nil {
		return zero, zero, zero, err
	}
	if pins.AssignmentID != l.assignment.AssignmentID || pins.GatewayGeneration != l.assignment.GatewayGeneration {
		return zero, zero, zero, unix.ESTALE
	}
	return fsguard.Pin{Device: r.ParentDevice, Inode: r.ParentInode, UID: r.ParentUID, Mode: r.ParentMode}, pins.Directory, pins.Probe, nil
}

// AuthorityHold is the hold on a lease's directory authority (its ioMu); Release
// gives it back and does not wait.
type AuthorityHold struct{ mu *sync.Mutex }

func (h AuthorityHold) Release() { h.mu.Unlock() }

// LockTaskServiceDirectoryAuthority verifies the committed assignment and its
// durable directory pins. The caller holds publication until releasing it.
func (g *GatewayLeases) LockTaskServiceDirectoryAuthority(sandboxID string) (AuthorityHold, error) {
	g.mu.Lock()
	l := g.leases[sandboxID]
	g.mu.Unlock()
	if l == nil {
		return AuthorityHold{}, unix.ESTALE
	}
	l.ioMu.Lock()
	g.mu.Lock()
	valid := g.leases[sandboxID] == l && l.committed && !l.removing && !l.removed
	g.mu.Unlock()
	if !valid {
		l.ioMu.Unlock()
		return AuthorityHold{}, unix.ESTALE
	}
	if err := VerifyPublishedTaskDirectory(g.assignmentDir, g.runtimeDir, l.lockFD, l.assignment); err != nil {
		l.ioMu.Unlock()
		return AuthorityHold{}, err
	}
	return AuthorityHold{mu: &l.ioMu}, nil
}

// WithTaskSocketPublication holds publication and committed ownership through
// bind and pin. The callback must not wait for task service shutdown.
func (g *GatewayLeases) WithTaskSocketPublication(ctx context.Context, sandboxID string, bind func(int, func() error, func(int) error, func(unix.Stat_t) error) error) error {
	publication, err := AcquireSandboxPublicationLock(ctx, g.assignmentDir, g.runtimeDir, sandboxID)
	if err != nil {
		return err
	}
	defer publication.Close()
	g.mu.Lock()
	l := g.leases[sandboxID]
	g.mu.Unlock()
	if l == nil {
		return unix.ESTALE
	}
	l.ioMu.Lock()
	defer l.ioMu.Unlock()
	g.mu.Lock()
	valid := g.leases[sandboxID] == l && l.committed && !l.removing && !l.removed
	g.mu.Unlock()
	if !valid {
		return unix.ESTALE
	}
	if err := VerifyPublishedTaskDirectory(g.assignmentDir, g.runtimeDir, l.lockFD, l.assignment); err != nil {
		return err
	}
	records, parent, directory, err := openPinnedTaskSocketDirectory(g.assignmentDir, g.runtimeDir, l.lockFD, l.assignment)
	if err != nil {
		return err
	}
	defer unix.Close(records)
	defer unix.Close(parent)
	defer unix.Close(directory)
	root, err := privatedir.Open(g.runtimeDir, g.runtimeDir)
	if err != nil {
		return err
	}
	defer unix.Close(root)
	verify := func() error {
		var held, named unix.Stat_t
		if err := unix.Fstat(root, &held); err != nil {
			return err
		}
		if err := unix.Fstatat(unix.AT_FDCWD, g.runtimeDir, &named, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return err
		}
		if !fsguard.IsPrivateDirectory(fsguard.IdentityFromStat(&held)) ||
			!fsguard.SameIdentity(fsguard.IdentityFromStat(&held), fsguard.IdentityFromStat(&named)) {
			return unix.ESTALE
		}
		return verifyTaskSocketDirectoryFDs(root, parent, directory, sandboxID)
	}
	if err := verify(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return bind(directory, verify, func(fd int) error {
		if err := verify(); err != nil {
			return err
		}
		return StoreSandboxTaskSocketPin(g.assignmentDir, g.runtimeDir, publication, l.lockFD, l.assignment, fd)
	}, func(expected unix.Stat_t) error {
		if err := verify(); err != nil {
			return err
		}
		var named unix.Stat_t
		if err := unix.Fstatat(directory, "task.sock", &named, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return err
		}
		if expected.Ino == 0 || expected.Uid != uint32(os.Geteuid()) || expected.Mode&unix.S_IFMT != unix.S_IFSOCK ||
			named.Mode&unix.S_IFMT != unix.S_IFSOCK || named.Dev != expected.Dev ||
			named.Ino != expected.Ino || named.Uid != expected.Uid {
			return unix.ESTALE
		}
		if err := unix.Unlinkat(directory, "task.sock", 0); err != nil {
			return err
		}
		return unix.Fsync(directory)
	})
}

// abortPublicationWait bounds how long Abort waits for the publication lock.
const abortPublicationWait = 5 * time.Second

// Abort releases an uncommitted lease even if assignment removal fails. The
// caller must ensure no sandbox writer was reserved for this activation.
func (l *GatewayLease) Abort() error {
	ctx, cancel := context.WithTimeout(context.Background(), abortPublicationWait)
	defer cancel()
	return l.remove(ctx, false)
}

// Retire removes a committed lease after the sandbox has been pruned. It is
// the one place that takes a retired sandbox's records away; ctx bounds the
// wait for the publication lock. A failure before the assignment is removed is
// returned and retried; the steps after it cannot fail the retirement.
func (g *GatewayLeases) Retire(ctx context.Context, sandboxID string) error {
	g.mu.Lock()
	l := g.leases[sandboxID]
	g.mu.Unlock()
	if l == nil {
		return nil
	}
	return l.remove(ctx, true)
}

// ConfirmTaskDelete is where a task's confirmed Delete is fixed, whichever
// entry the Delete came through; ownerSession and sequence are those of the
// task's Create. When the task's claim is this lease's, the result stored for
// it, the first one written, is the answer; else result is stored and answers.
// Without a committed lease or a claim of this lease's assignment, or unless
// the task is the latest one the assignment made from the bundle, nothing is
// written and result answers as it is. unrecorded reports that the claim is
// there and the answer is not beside it: what is there is not a record, or this
// one cannot be made one. Without a claim that can be read nothing can be
// recorded, and the answer is kept only as long as the bundle is there. Only an
// I/O error stops the answer.
func (g *GatewayLeases) ConfirmTaskDelete(sandboxID string, key TaskClaimKey, ownerSession string, sequence uint64, result TaskDeleteResult) (_ TaskDeleteResult, unrecorded bool, _ error) {
	digest, err := taskClaimDigest(key)
	if err != nil {
		// A key which names no record file names no claim.
		return result, false, nil
	}
	g.mu.Lock()
	l := g.leases[sandboxID]
	g.mu.Unlock()
	if l == nil {
		return result, false, nil
	}
	l.ioMu.Lock()
	defer l.ioMu.Unlock()
	g.mu.Lock()
	valid := g.leases[sandboxID] == l && l.committed && !l.removing && !l.removed
	// What is stored for the bundle is given to the delete launcher of the
	// latest task made from it: only that task's answer is stored or read. A
	// task which an earlier assignment's owner session made is another.
	latest := l.bundles[digest].created == taskGeneration{ownerSession, sequence}
	g.mu.Unlock()
	if !valid || !latest {
		return result, false, nil
	}
	claim, err := LoadTaskClaim(g.assignmentDir, g.runtimeDir, key)
	if err != nil {
		if NotTaskRecord(err) {
			return result, false, nil
		}
		return result, false, err
	}
	if claim.Assignment != l.assignment {
		return result, false, nil
	}
	stored, err := LoadTaskDeleteResult(g.assignmentDir, g.runtimeDir, claim)
	if err == nil {
		return stored, false, nil
	}
	if !NotTaskRecord(err) {
		return result, false, err
	}
	if err := StoreTaskDeleteResult(g.assignmentDir, g.runtimeDir, claim, result); err != nil {
		if errors.Is(err, unix.EINVAL) {
			// A result that cannot be recorded (one out of range) is answered
			// as it is.
			return result, true, nil
		}
		if !NotTaskRecord(err) {
			return result, false, err
		}
		// Another writer's result stands, or the claim has gone meanwhile.
		if stored, err = LoadTaskDeleteResult(g.assignmentDir, g.runtimeDir, claim); err != nil {
			if NotTaskRecord(err) {
				return result, true, nil
			}
			return result, false, err
		}
		return stored, false, nil
	}
	return result, false, nil
}

// The publication lock precedes ioMu, which precedes mu; no operation waits
// for ioMu while holding mu. Order of the removal: publication lock, ioMu,
// removing, pins and directory, results, claims, assignment (which is the
// publication lock's file), then the sandbox lock file and the descriptors.
func (l *GatewayLease) remove(ctx context.Context, committed bool) error {
	g := l.owner
	publication, err := AcquireSandboxPublicationLock(ctx, g.assignmentDir, g.runtimeDir, l.assignment.SandboxID)
	// The assignment is the last record the removal takes away, so a missing one
	// means everything before it is done: only the lock file and the descriptors
	// are left.
	assignmentGone := errors.Is(err, unix.ENOENT)
	if assignmentGone || err != nil && !committed {
		// An abort does not wait any longer; nothing publishes for an
		// uncommitted lease.
		publication, err = nil, nil
	}
	if err != nil {
		return err
	}
	if publication != nil {
		defer publication.Close()
	}
	l.ioMu.Lock()
	defer l.ioMu.Unlock()
	g.mu.Lock()
	if l.removed {
		g.mu.Unlock()
		return nil
	}
	if l.committed != committed {
		g.mu.Unlock()
		return fmt.Errorf("lease state does not permit removal")
	}
	l.removing = true
	g.mu.Unlock()
	if !assignmentGone {
		if committed {
			err = ReclaimSandboxTaskDirectory(g.assignmentDir, g.runtimeDir, l.lockFD, l.assignment)
			if err == nil {
				err = RemoveSandboxTaskRecords(g.assignmentDir, g.runtimeDir, l.lockFD, l.assignment)
			}
		}
		if err == nil {
			err = RemoveSandboxAssignment(g.assignmentDir, g.runtimeDir, l.lockFD, l.assignment)
		}
	}
	g.mu.Lock()
	if err != nil && committed {
		l.removing = false
		g.mu.Unlock()
		return err
	}
	delete(g.leases, l.assignment.SandboxID)
	l.removed = true
	lockFD, httpFD := l.lockFD, l.httpFD
	l.lockFD, l.httpFD = -1, -1
	g.mu.Unlock()
	if err == nil {
		// The assignment is gone, so the lock file goes before the lock is let
		// go. Nothing here fails the removal.
		if dir, _, derr := sandboxLockDir(g.assignmentDir, g.runtimeDir, l.assignment.SandboxID); derr == nil {
			_ = unlinkSandboxLock(dir, l.assignment.SandboxID, lockFD)
			unix.Close(dir)
		}
	}
	_ = unix.Close(lockFD)
	if httpFD >= 0 {
		_ = unix.Close(httpFD)
	}
	return err
}
