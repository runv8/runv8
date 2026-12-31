//go:build linux

// Package dedicatedjournal retains unresolved dedicated process generations.
package dedicatedjournal

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/runv8/runv8/internal/fsguard"
	"github.com/runv8/runv8/internal/hostproto"
	"github.com/runv8/runv8/internal/podcgroup"
	"github.com/runv8/runv8/internal/privatedir"
	"golang.org/x/sys/unix"
)

const maxRecord = 128 << 10
const maxEntries = 16384

var (
	ErrUnavailable = errors.New("dedicated journal is unavailable")
	ErrConflict    = errors.New("dedicated Pod has an unresolved generation")
	ErrAuthority   = errors.New("dedicated generation authority does not match")
)

// ConflictError is the ErrConflict of a Reserve: it names the generation that
// holds the Pod, so the caller can ask for that one generation to be ended.
type ConflictError struct{ SpawnID string }

func (e *ConflictError) Error() string        { return ErrConflict.Error() + ": " + e.SpawnID }
func (e *ConflictError) Is(target error) bool { return target == ErrConflict }

type State string

const (
	Intent   State = "intent"
	Attested State = "attested"
)

type Owner struct {
	Scope      string `json:"scope"`
	Generation string `json:"generation"`
}
type LockIdentity struct {
	Device uint64 `json:"device"`
	Inode  uint64 `json:"inode"`
}
type StartConfig struct {
	Executable    string   `json:"executable"`
	Args          []string `json:"args,omitempty"`
	Env           []string `json:"env,omitempty"`
	WorkingDir    string   `json:"working_dir"`
	NetworkDevice uint64   `json:"network_device"`
	NetworkInode  uint64   `json:"network_inode"`
	CPUQuota      uint64   `json:"cpu_quota"`
	CPUPeriod     uint64   `json:"cpu_period"`
	MemoryBytes   uint64   `json:"memory_bytes"`
	SwapBytes     uint64   `json:"swap_bytes"`
}
type Attestation struct {
	Invocation string               `json:"invocation"`
	PID        int                  `json:"pid"`
	StartTicks uint64               `json:"start_ticks"`
	LeafPath   string               `json:"leaf_path"`
	Leaf       podcgroup.CGIdentity `json:"leaf"`
}

// Retirement is the evidence that a generation ended. It is what an Observer
// returns and is never written to disk.
type Retirement struct {
	PIDExited        bool `json:"pid_exited"`
	LeafGone         bool `json:"leaf_gone"`
	InvocationAbsent bool `json:"invocation_absent"`
	UnitAbsent       bool `json:"unit_absent"`
}
type Record struct {
	Version     int               `json:"version"`
	State       State             `json:"state"`
	KernelBoot  string            `json:"kernel_boot"`
	Owner       Owner             `json:"owner"`
	Sandbox     string            `json:"sandbox"`
	Task        hostproto.TaskKey `json:"task"`
	SpawnID     string            `json:"spawn_id"`
	Unit        string            `json:"unit"`
	Pod         podcgroup.Target  `json:"pod"`
	Config      StartConfig       `json:"config"`
	Lock        LockIdentity      `json:"lock"`
	Attestation *Attestation      `json:"attestation,omitempty"`
}
type Journal struct {
	mu sync.Mutex
	// live holds the generations of this Journal whose Reservation is open:
	// their lock is held by this process. It is guarded by mu.
	live map[string]struct{}
	// turn is the SpawnID of the generation that last had its turn in a
	// Recover, which the next one starts after. It is guarded by mu.
	turn              string
	runtime, root     *os.File
	runtimePath       string
	runtimeID, rootID LockIdentity
	owner             Owner
	boot              string
	closed            bool
	// runtimeDirectory gives a Journal of New the directory it opens below, and
	// refused is why Open last could not. Both are guarded by mu.
	runtimeDirectory func() (*os.File, error)
	refused          string
	// opened is set, once, when the fields a Journal reads its directory
	// through are there.
	opened atomic.Bool
}
type Reservation struct {
	journal *Journal
	record  Record
	lock    *os.File
}

func lowerHex(s string, n int) bool {
	if len(s) != n || s != strings.ToLower(s) {
		return false
	}
	_, e := hex.DecodeString(s)
	return e == nil
}
func bootID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i, c := range []byte(s) {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return false
			}
		} else if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}
func cgValid(c podcgroup.CGIdentity) bool {
	return c.Device != 0 && c.Inode != 0 && c.MountID > 0 && len(c.Handle) > 0 && len(c.Handle) <= 128
}
func ownerValid(o Owner) bool { return fsguard.ValidID(o.Scope) && lowerHex(o.Generation, 32) }
func configValid(c StartConfig) bool {
	if !path.IsAbs(c.Executable) || path.Clean(c.Executable) != c.Executable || !path.IsAbs(c.WorkingDir) || path.Clean(c.WorkingDir) != c.WorkingDir ||
		strings.IndexByte(c.Executable, 0) >= 0 || strings.IndexByte(c.WorkingDir, 0) >= 0 ||
		c.NetworkDevice == 0 || c.NetworkInode == 0 || c.CPUQuota == 0 || c.CPUPeriod == 0 || c.MemoryBytes == 0 || c.SwapBytes != 0 {
		return false
	}
	for _, s := range append(append([]string{}, c.Args...), c.Env...) {
		if strings.IndexByte(s, 0) >= 0 {
			return false
		}
	}
	for _, s := range c.Env {
		if !strings.Contains(s, "=") {
			return false
		}
	}
	return true
}
func validRecord(r Record) bool {
	if r.Version != 1 || !bootID(r.KernelBoot) || !ownerValid(r.Owner) || !fsguard.ValidID(r.Sandbox) || r.Task.Validate() != nil ||
		!lowerHex(r.SpawnID, 32) || r.Unit != "runv8-app-"+r.SpawnID+".service" || !path.IsAbs(r.Pod.Path) || path.Clean(r.Pod.Path) != r.Pod.Path || r.Pod.Path == "/" ||
		r.Pod.Slice == "" || path.Base(r.Pod.Path) != r.Pod.Slice || !strings.HasSuffix(r.Pod.Slice, ".slice") || !cgValid(r.Pod.Identity) || !configValid(r.Config) || r.Lock.Device == 0 || r.Lock.Inode == 0 {
		return false
	}
	if r.State == Intent {
		return r.Attestation == nil
	}
	if r.State != Attested {
		return false
	}
	a := r.Attestation
	return a != nil && lowerHex(a.Invocation, 32) && a.Invocation != strings.Repeat("0", 32) && a.PID > 0 && a.StartTicks != 0 && a.LeafPath == path.Join(r.Pod.Path, r.Unit) && cgValid(a.Leaf)
}
func fileIdentity(fd int, kind, mode uint32) (LockIdentity, error) {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return LockIdentity{}, err
	}
	if st.Mode&unix.S_IFMT != kind || st.Mode&07777 != mode || st.Uid != 0 || (kind == unix.S_IFREG && st.Nlink != 1) || st.Ino == 0 {
		return LockIdentity{}, ErrUnavailable
	}
	return LockIdentity{uint64(st.Dev), st.Ino}, nil
}

// OpenAt pins a private journal below a caller-owned runtime directory; create
// makes its directory where there is none. It only pins (mkdir, open, fstat):
// every operation that reads the entries scans them under the index lock.
// Malformed and unknown entries are left intact and close the operation that
// meets them.
func OpenAt(runtime *os.File, owner Owner, create bool) (_ *Journal, err error) {
	if runtime == nil || !ownerValid(owner) {
		return nil, ErrUnavailable
	}
	runtimeID, err := fileIdentity(int(runtime.Fd()), unix.S_IFDIR, 0700)
	if err != nil {
		return nil, err
	}
	runtimePath := runtime.Name()
	if !path.IsAbs(runtimePath) || path.Clean(runtimePath) != runtimePath || runtimePath == "/" {
		return nil, ErrUnavailable
	}
	checked, err := privatedir.Open(runtimePath, runtimePath)
	if err != nil {
		return nil, err
	}
	checkedID, err := fileIdentity(checked, unix.S_IFDIR, 0700)
	unix.Close(checked)
	if err != nil || checkedID != runtimeID {
		return nil, ErrUnavailable
	}
	raw, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return nil, err
	}
	boot := strings.TrimSpace(string(raw))
	if !bootID(boot) {
		return nil, ErrUnavailable
	}
	runtimeFD, err := unix.FcntlInt(runtime.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	runtimeFile := os.NewFile(uintptr(runtimeFD), "runtime")
	keep := false
	defer func() {
		if !keep {
			runtimeFile.Close()
		}
	}()
	if create {
		err = unix.Mkdirat(runtimeFD, Directory, 0700)
		if err != nil && !errors.Is(err, unix.EEXIST) {
			return nil, err
		}
		if err == nil {
			if err = unix.Fsync(runtimeFD); err != nil {
				return nil, err
			}
		}
	}
	fd, err := unix.Openat(runtimeFD, Directory, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	root := os.NewFile(uintptr(fd), Directory)
	defer func() {
		if !keep {
			root.Close()
		}
	}()
	id, err := fileIdentity(fd, unix.S_IFDIR, 0700)
	if err != nil {
		return nil, err
	}
	keep = true
	j := &Journal{runtime: runtimeFile, root: root, runtimePath: runtimePath, runtimeID: runtimeID, rootID: id, owner: owner, boot: boot,
		live: make(map[string]struct{})}
	j.opened.Store(true)
	return j, nil
}

// New makes a Journal that is not open yet: Open opens it with OpenAt below
// the directory runtimeDirectory gives, which it closes again. Until then every
// operation that reads the entries answers ErrUnavailable.
func New(runtimeDirectory func() (*os.File, error), owner Owner) *Journal {
	return &Journal{runtimeDirectory: runtimeDirectory, owner: owner, live: make(map[string]struct{})}
}

// Open opens the Journal if it is not open yet, unless it was closed, and
// reports whether it has been opened. It writes to log why it could not, when
// the reason is not the one it wrote last, and that it opened after a failure.
func (j *Journal) Open(log io.Writer) bool {
	line := ""
	j.mu.Lock()
	if !j.opened.Load() && !j.closed {
		if err := j.openPins(); err != nil {
			if reason := err.Error(); reason != j.refused {
				j.refused = reason
				line = "runv8-manager: dedicated journal unavailable: " + reason
			}
		} else if j.refused != "" {
			line = "runv8-manager: dedicated journal opened"
		}
	}
	j.mu.Unlock()
	if line != "" && log != nil {
		fmt.Fprintln(log, line)
	}
	return j.opened.Load()
}

// openPins takes over the pins of an OpenAt. j.mu is held.
func (j *Journal) openPins() error {
	directory, err := j.runtimeDirectory()
	if err != nil {
		return err
	}
	pinned, err := OpenAt(directory, j.owner, true)
	_ = directory.Close()
	if err != nil {
		return err
	}
	j.runtime, j.root, j.runtimePath = pinned.runtime, pinned.root, pinned.runtimePath
	j.runtimeID, j.rootID, j.boot = pinned.runtimeID, pinned.rootID, pinned.boot
	j.opened.Store(true)
	return nil
}

// Opened reports whether the Journal has been opened. It waits for nothing.
func (j *Journal) Opened() bool { return j.opened.Load() }

// Holds reports whether the Journal is still the one of the directory with this
// device and inode: it is open, that was its directory when it was opened, and
// its pathnames still lead to what it pinned.
func (j *Journal) Holds(device, inode uint64) bool {
	j.mu.Lock()
	holds := j.verifyRoot() == nil && j.rootID == LockIdentity{device, inode}
	j.mu.Unlock()
	return holds
}

func (j *Journal) Close() error {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return nil
	}
	j.closed = true
	if !j.opened.Load() {
		return nil
	}
	return errors.Join(j.root.Close(), j.runtime.Close())
}
func (j *Journal) verifyRoot() error {
	if j.closed || !j.opened.Load() {
		return ErrUnavailable
	}
	runtimeID, err := fileIdentity(int(j.runtime.Fd()), unix.S_IFDIR, 0700)
	if err != nil {
		return err
	}
	namedRuntime, err := privatedir.Open(j.runtimePath, j.runtimePath)
	if err != nil {
		return err
	}
	namedRuntimeID, err := fileIdentity(namedRuntime, unix.S_IFDIR, 0700)
	unix.Close(namedRuntime)
	if err != nil || runtimeID != j.runtimeID || namedRuntimeID != j.runtimeID {
		return ErrUnavailable
	}
	pinned, err := fileIdentity(int(j.root.Fd()), unix.S_IFDIR, 0700)
	if err != nil {
		return err
	}
	fd, err := unix.Openat(int(j.runtime.Fd()), Directory, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	current, err := fileIdentity(fd, unix.S_IFDIR, 0700)
	if err != nil {
		return err
	}
	if pinned != current || pinned != j.rootID {
		return ErrUnavailable
	}
	return nil
}
func (j *Journal) indexLock() (*os.File, error) {
	if err := j.verifyRoot(); err != nil {
		return nil, err
	}
	fd, err := unix.Openat(int(j.root.Fd()), ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), "journal-lock")
	identity, err := fileIdentity(fd, unix.S_IFDIR, 0700)
	if err != nil || identity != j.rootID {
		f.Close()
		return nil, ErrUnavailable
	}
	if err = unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		f.Close()
		return nil, err
	}
	if err = j.verifyRoot(); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

const (
	lockPoll    = 5 * time.Millisecond
	lockWaitCap = 5 * time.Second
)

// retryBusy repeats try while it reports a busy lock. A lock that is busy
// only because a forked child still holds a copy of its descriptor frees
// itself within the fork-to-exec window, so the wait is short polls until
// ctx ends, and never longer than lockWaitCap.
func retryBusy(ctx context.Context, try func() error) error {
	waitCtx, cancel := context.WithTimeout(ctx, lockWaitCap)
	defer cancel()
	for {
		err := try()
		if err == nil || !errors.Is(err, unix.EWOULDBLOCK) && !errors.Is(err, unix.EINTR) {
			return err
		}
		select {
		case <-waitCtx.Done():
			return errors.Join(ErrUnavailable, waitCtx.Err())
		case <-time.After(lockPoll):
		}
	}
}

func (j *Journal) lockIndex(ctx context.Context) (*os.File, error) {
	var f *os.File
	if err := retryBusy(ctx, func() (err error) { f, err = j.indexLock(); return }); err != nil {
		return nil, err
	}
	return f, nil
}

func readRecord(fd int) (Record, error) {
	f := os.NewFile(uintptr(fd), "record")
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxRecord+1))
	if err != nil {
		return Record{}, err
	}
	if len(data) == 0 || len(data) > maxRecord {
		return Record{}, ErrUnavailable
	}
	if err = validateJSON(data); err != nil {
		return Record{}, err
	}
	var r Record
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err = dec.Decode(&r); err != nil {
		return Record{}, err
	}
	var extra any
	if err = dec.Decode(&extra); err != io.EOF || !validRecord(r) {
		return Record{}, ErrUnavailable
	}
	canonical, err := json.Marshal(r)
	if err != nil || !bytes.Equal(data, canonical) {
		return Record{}, ErrUnavailable
	}
	return r, nil
}
func validateJSON(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var value func() error
	value = func() error {
		token, err := dec.Token()
		if err != nil {
			return err
		}
		delim, ok := token.(json.Delim)
		if !ok {
			return nil
		}
		switch delim {
		case '{':
			seen := make(map[string]bool)
			for dec.More() {
				keyToken, err := dec.Token()
				if err != nil {
					return err
				}
				key, ok := keyToken.(string)
				if !ok || seen[key] {
					return ErrUnavailable
				}
				seen[key] = true
				if err = value(); err != nil {
					return err
				}
			}
			end, err := dec.Token()
			if err != nil || end != json.Delim('}') {
				return ErrUnavailable
			}
		case '[':
			for dec.More() {
				if err = value(); err != nil {
					return err
				}
			}
			end, err := dec.Token()
			if err != nil || end != json.Delim(']') {
				return ErrUnavailable
			}
		default:
			return ErrUnavailable
		}
		return nil
	}
	if err := value(); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return ErrUnavailable
	}
	return nil
}
func (j *Journal) scan(ctx context.Context) (map[string]Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := j.verifyRoot(); err != nil {
		return nil, err
	}
	fd, err := unix.Openat(int(j.root.Fd()), ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), "journal")
	// Every name is read to EOF before anything is judged or removed.
	var names []string
	for {
		batch, err := f.Readdirnames(256)
		names = append(names, batch...)
		if err == io.EOF {
			break
		}
		if err != nil || len(names) > maxEntries {
			f.Close()
			if err == nil {
				err = ErrUnavailable
			}
			return nil, err
		}
	}
	f.Close()
	records := make(map[string]Record)
	locks := make(map[string]bool)
	var temporaries []string
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if rest, ok := strings.CutPrefix(name, ".tmp-"); ok && lowerHex(rest, 32) {
			temporaries = append(temporaries, name)
			continue
		}
		if strings.HasPrefix(name, "lock-") && lowerHex(strings.TrimPrefix(name, "lock-"), 32) {
			locks[strings.TrimPrefix(name, "lock-")] = true
			continue
		}
		if !strings.HasPrefix(name, "intent-") || !strings.HasSuffix(name, ".json") {
			return nil, ErrUnavailable
		}
		id := strings.TrimSuffix(strings.TrimPrefix(name, "intent-"), ".json")
		if !lowerHex(id, 32) {
			return nil, ErrUnavailable
		}
		recordFD, e := unix.Openat(int(j.root.Fd()), name, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
		if e != nil {
			return nil, e
		}
		if _, e = fileIdentity(recordFD, unix.S_IFREG, 0600); e != nil {
			unix.Close(recordFD)
			return nil, e
		}
		r, e := readRecord(recordFD)
		if e != nil || r.SpawnID != id {
			return nil, ErrUnavailable
		}
		records[id] = r
	}
	for id, r := range records {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !locks[id] {
			return nil, ErrUnavailable
		}
		fd, e := unix.Openat(int(j.root.Fd()), "lock-"+id, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
		if e != nil {
			return nil, e
		}
		actual, e := fileIdentity(fd, unix.S_IFREG, 0600)
		unix.Close(fd)
		if e != nil || actual != r.Lock {
			return nil, ErrUnavailable
		}
	}
	// Everything is read and every intent verified: what is left over is
	// uncommitted. A name is a generation only once its intent is renamed into
	// place, and a process is only started from a returned Reservation, so a
	// `.tmp-` file and a lock without an intent were never a generation. They
	// are removed here, one name at a time, only when nothing above was
	// malformed (an error returned earlier removes nothing).
	rootFD := int(j.root.Fd())
	var orphans []string
	for id := range locks {
		if _, committed := records[id]; committed {
			continue
		}
		// The type of every orphan is judged before anything is removed: a lock
		// that is not a regular file (a symlink, a directory, a FIFO) is a
		// malformed entry like any other, and then nothing at all is unlinked.
		var st unix.Stat_t
		switch err := unix.Fstatat(rootFD, "lock-"+id, &st, unix.AT_SYMLINK_NOFOLLOW); {
		case errors.Is(err, unix.ENOENT):
			continue
		case err != nil:
			return nil, errors.Join(ErrUnavailable, err)
		case st.Mode&unix.S_IFMT != unix.S_IFREG:
			return nil, ErrUnavailable
		}
		orphans = append(orphans, id)
	}
	for _, name := range temporaries {
		if err := unix.Unlinkat(rootFD, name, 0); err != nil && !errors.Is(err, unix.ENOENT) {
			return nil, errors.Join(ErrUnavailable, err)
		}
	}
	for _, id := range orphans {
		if err := j.reapLock(ctx, id); err != nil {
			return nil, err
		}
	}
	return records, nil
}

// reapLock removes the lock of a generation that has no intent, but only once
// its flock is free: a held lock is not an orphan, and a transient hold
// (a child's copy of the descriptor) is waited out.
func (j *Journal) reapLock(ctx context.Context, id string) error {
	rootFD, name := int(j.root.Fd()), "lock-"+id
	fd, err := unix.Openat(rootFD, name, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return errors.Join(ErrUnavailable, err)
	}
	defer unix.Close(fd)
	var st unix.Stat_t
	if err = unix.Fstat(fd, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG {
		return ErrUnavailable
	}
	if err = retryBusy(ctx, func() error { return unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB) }); err != nil {
		return err
	}
	if err = unix.Unlinkat(rootFD, name, 0); err != nil && !errors.Is(err, unix.ENOENT) {
		return errors.Join(ErrUnavailable, err)
	}
	return nil
}

// removeGeneration unlinks a generation's intent and then its lock: the
// intent is the commit point, so a death between the two leaves a bare lock,
// which the next scan removes. A failed first unlink leaves the pair intact.
func (j *Journal) removeGeneration(id string) error {
	if err := j.unlinkGeneration(id); err != nil {
		return err
	}
	return unix.Fsync(int(j.root.Fd()))
}

// unlinkGeneration is removeGeneration without the directory fsync, for a
// caller that removes several generations and syncs once.
func (j *Journal) unlinkGeneration(id string) error {
	rootFD := int(j.root.Fd())
	if err := unix.Unlinkat(rootFD, "intent-"+id+".json", 0); err != nil && !errors.Is(err, unix.ENOENT) {
		return err
	}
	if err := unix.Unlinkat(rootFD, "lock-"+id, 0); err != nil && !errors.Is(err, unix.ENOENT) {
		return err
	}
	return nil
}

// errLockHeld says a generation's lock is held by a live descriptor (a unit, a
// message in flight, another Manager's generation); errLive says it is held by
// an open Reservation of this Journal: a start still under way.
//
// errGone says the generation's lock file is not there: the generation was
// removed (whole, by whoever settled it first), so there is nothing left to wait
// for.
var (
	errLockHeld = errors.New("generation lock is held")
	errLive     = errors.New("generation lock is held by a start under way")
	errGone     = errors.New("generation is gone")
)

// holdGeneration opens the generation's lock by name, checks that it is the
// file the record names, and takes its flock; the flock lasts until the
// returned file is closed. A busy lock is reported at once as errLive or
// errLockHeld, a missing one as errGone. It is called with j.mu held: every Reservation opens and closes
// under j.mu, so the answer tells a start under way from any other holder, and
// one pass's brief hold of a lock is never seen by another.
func (j *Journal) holdGeneration(ctx context.Context, r Record) (*os.File, error) {
	fd, err := unix.Openat(int(j.root.Fd()), "lock-"+r.SpawnID, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if errors.Is(err, unix.ENOENT) {
		return nil, errGone
	}
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), "generation-lock")
	if id, err := fileIdentity(fd, unix.S_IFREG, 0600); err != nil || id != r.Lock {
		f.Close()
		return nil, ErrUnavailable
	}
	if err = unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); errors.Is(err, unix.EWOULDBLOCK) {
		err = errLockHeld
		if _, live := j.live[r.SpawnID]; live {
			err = errLive
		}
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// retired reports whether the evidence suffices to end a generation in this
// state: an Intent never reached a process, so its unit and leaf must be
// absent; an Attested generation needs all four facts. That the generation's
// lock is free (Recover and Settle see it before they observe anything) is what
// says no sender of it is left.
func retired(s State, e Retirement) bool {
	switch s {
	case Intent:
		return e.UnitAbsent && e.LeafGone
	case Attested:
		return e.PIDExited && e.LeafGone && e.InvocationAbsent && e.UnitAbsent
	}
	return false
}
func conflicts(a, b Record) bool {
	if a.Pod.Path == b.Pod.Path || a.Pod.Slice == b.Pod.Slice {
		return true
	}
	return a.KernelBoot == b.KernelBoot && a.Pod.Identity.Device == b.Pod.Identity.Device && a.Pod.Identity.Inode == b.Pod.Identity.Inode &&
		a.Pod.Identity.MountID == b.Pod.Identity.MountID && a.Pod.Identity.HandleType == b.Pod.Identity.HandleType && bytes.Equal(a.Pod.Identity.Handle, b.Pod.Identity.Handle)
}

// writeRecord writes r to a temporary file and renames it over (or, without
// replace, to) the intent name. renamed reports whether the rename took
// effect: from then on the record on disk is r, whatever error follows. A
// failure before the rename leaves only a `.tmp-` file, which the next scan
// removes.
func (j *Journal) writeRecord(r Record, replace bool) (renamed bool, _ error) {
	data, err := json.Marshal(r)
	if err != nil || len(data) > maxRecord {
		return false, ErrUnavailable
	}
	var nonce [16]byte
	if _, err = rand.Read(nonce[:]); err != nil {
		return false, err
	}
	name := ".tmp-" + hex.EncodeToString(nonce[:])
	fd, err := unix.Openat(int(j.root.Fd()), name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0600)
	if err != nil {
		return false, err
	}
	f := os.NewFile(uintptr(fd), name)
	if _, err = f.Write(data); err != nil {
		f.Close()
		return false, err
	}
	if err = f.Sync(); err != nil {
		f.Close()
		return false, err
	}
	if err = f.Close(); err != nil {
		return false, err
	}
	if err = j.verifyRoot(); err != nil {
		return false, err
	}
	flags := uint(0)
	if !replace {
		flags = unix.RENAME_NOREPLACE
	}
	if err = unix.Renameat2(int(j.root.Fd()), name, int(j.root.Fd()), "intent-"+r.SpawnID+".json", flags); err != nil {
		return false, err
	}
	if err = unix.Fsync(int(j.root.Fd())); err != nil {
		return true, err
	}
	return true, j.verifyRoot()
}

// Snapshot re-reads all records under the cross-process index lock.
func (j *Journal) Snapshot(ctx context.Context) ([]Record, error) {
	if j == nil || ctx == nil {
		return nil, ErrUnavailable
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lock, err := j.lockIndex(ctx)
	if err != nil {
		return nil, err
	}
	defer lock.Close()
	records, err := j.scan(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]Record, 0, len(records))
	for _, r := range records {
		out = append(out, r)
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// Reserve syncs the intent before returning its locked generation FD.
func (j *Journal) Reserve(ctx context.Context, r Record) (_ *Reservation, err error) {
	if j == nil || ctx == nil {
		return nil, ErrUnavailable
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	if r.Version != 0 || r.State != "" || r.KernelBoot != "" || r.Owner != (Owner{}) || r.Lock != (LockIdentity{}) || r.Attestation != nil {
		return nil, ErrAuthority
	}
	r.Version = 1
	r.State = Intent
	r.KernelBoot = j.boot
	r.Owner = j.owner
	// Bound the serialized record using the longest possible real identity.
	r.Lock = LockIdentity{math.MaxUint64, math.MaxUint64}
	if !validRecord(r) {
		return nil, ErrUnavailable
	}
	encoded, err := json.Marshal(r)
	if err != nil || len(encoded) > maxRecord {
		return nil, ErrUnavailable
	}
	var detached Record
	if err = json.Unmarshal(encoded, &detached); err != nil {
		return nil, err
	}
	r = detached
	index, err := j.lockIndex(ctx)
	if err != nil {
		return nil, err
	}
	defer index.Close()
	records, err := j.scan(ctx)
	if err != nil {
		return nil, err
	}
	holder := ""
	for _, other := range records {
		if other.SpawnID == r.SpawnID {
			return nil, ErrConflict
		}
		if conflicts(other, r) && (holder == "" || other.SpawnID < holder) {
			holder = other.SpawnID
		}
	}
	if holder != "" {
		return nil, &ConflictError{SpawnID: holder}
	}
	// Leave two slots for the new pair and one for an atomic attestation
	// replacement's temporary file.
	if !hasReservationSpace(len(records)) {
		return nil, ErrUnavailable
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	fd, err := unix.Openat(int(j.root.Fd()), "lock-"+r.SpawnID, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0600)
	if err != nil {
		return nil, err
	}
	lock := os.NewFile(uintptr(fd), "generation-lock")
	keep := false
	defer func() {
		if !keep {
			lock.Close()
		}
	}()
	r.Lock, err = fileIdentity(fd, unix.S_IFREG, 0600)
	if err != nil {
		return nil, err
	}
	if err = unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return nil, err
	}
	if err = lock.Sync(); err != nil {
		return nil, err
	}
	if err = unix.Fsync(int(j.root.Fd())); err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	if renamed, err := j.writeRecord(r, false); err != nil {
		if renamed {
			// The caller sees a failure and starts nothing: take the whole
			// generation back, still under the index lock.
			_ = j.removeGeneration(r.SpawnID)
		}
		return nil, err
	}
	keep = true
	j.live[r.SpawnID] = struct{}{}
	return &Reservation{journal: j, record: r, lock: lock}, nil
}

func hasReservationSpace(records int) bool {
	return records >= 0 && records <= (maxEntries-3)/2
}

// Attest syncs already-verified evidence for this owner's locked intent.
func (j *Journal) Attest(ctx context.Context, r *Reservation, a Attestation) error {
	if j == nil || ctx == nil || r == nil {
		return ErrAuthority
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if r.journal != j || r.lock == nil || r.record.Owner != j.owner || r.record.KernelBoot != j.boot {
		return ErrAuthority
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	index, err := j.lockIndex(ctx)
	if err != nil {
		return err
	}
	defer index.Close()
	records, err := j.scan(ctx)
	if err != nil {
		return err
	}
	current, ok := records[r.record.SpawnID]
	if !ok || current.State != Intent || !reflect.DeepEqual(current, r.record) {
		return ErrAuthority
	}
	id, err := fileIdentity(int(r.lock.Fd()), unix.S_IFREG, 0600)
	if err != nil || id != current.Lock {
		return ErrAuthority
	}
	a.Leaf.Handle = bytes.Clone(a.Leaf.Handle)
	current.State = Attested
	current.Attestation = &a
	if !validRecord(current) {
		return ErrAuthority
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	renamed, err := j.writeRecord(current, true)
	if renamed {
		// The disk now says Attested, whatever error follows: keep the
		// Reservation in step with it.
		r.record = current
	}
	return err
}

// DuplicateLock shares the locked open file description; never unlock it. Its
// waits for the index lock and the scan end with ctx.
func (r *Reservation) DuplicateLock(ctx context.Context) (*os.File, error) {
	if r == nil || r.journal == nil || ctx == nil {
		return nil, ErrAuthority
	}
	j := r.journal
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed || r.lock == nil || r.record.Owner != j.owner || r.record.KernelBoot != j.boot {
		return nil, ErrAuthority
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	index, err := j.lockIndex(ctx)
	if err != nil {
		return nil, err
	}
	defer index.Close()
	records, err := j.scan(ctx)
	if err != nil {
		return nil, err
	}
	current, ok := records[r.record.SpawnID]
	if !ok || !reflect.DeepEqual(current, r.record) {
		return nil, ErrAuthority
	}
	id, err := fileIdentity(int(r.lock.Fd()), unix.S_IFREG, 0600)
	if err != nil || id != r.record.Lock {
		return nil, ErrAuthority
	}
	fd, err := unix.FcntlInt(r.lock.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), "generation-lock"), nil
}

// Close releases this reference and leaves the durable intent in place.
func (r *Reservation) Close() error {
	if r == nil || r.journal == nil {
		return nil
	}
	r.journal.mu.Lock()
	defer r.journal.mu.Unlock()
	if r.lock == nil {
		return nil
	}
	err := r.lock.Close()
	r.lock = nil
	delete(r.journal.live, r.record.SpawnID)
	return err
}
