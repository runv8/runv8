//go:build linux

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/runv8/runv8/internal/dedicatedjournal"
	"github.com/runv8/runv8/internal/diag"
	"github.com/runv8/runv8/internal/diaglog"
)

// startEmpty prepares the Manager to serve with no history: every task service and
// Front lives in the Manager and dies with it, containerd drops their sandboxes,
// and kubelet recreates the Pods, so nothing on disk or in the supervisor subtree
// can still be answered for. It runs after the writer lock is held and the policy
// is read. The old cgroups are listed once and killed first, so no old Host can
// still write into the runtime directory while it is wiped; the runtime
// directory itself, the lock file and the policy copy stay. Only that list is
// ever killed: the subtree root is where this Manager starts its own Hosts. A
// cgroup that does not empty in time, or an entry that cannot be removed, is
// logged and does not fail start_empty. emptying names the cgroups directly
// below the supervisor subtree that took cgroup.kill and are still being
// emptied in the background; the Manager's check for unknown populated cgroups
// leaves those names out. A cgroup whose cgroup.kill write failed is not named:
// its processes may go on running, so that check judges it.
func startEmpty(options managerOptions, lock *managerRuntimeWriterLock, log *diaglog.Writer) (emptying []string, err error) {
	own, err := ownCgroupPath()
	if err != nil {
		return nil, fmt.Errorf("start_empty: read own cgroup: %w", err)
	}
	subtree := filepath.Clean(options.supervisorCgroup)
	if own == subtree || strings.HasPrefix(own, subtree+"/") {
		return nil, fmt.Errorf("start_empty: the Manager's cgroup %s is inside the supervisor subtree %s", own, subtree)
	}
	// The wipe keeps top-level names only, so refuse layouts it would break.
	if filepath.Dir(filepath.Clean(options.policyFile)) != filepath.Clean(lock.runtimePath) {
		return nil, fmt.Errorf("start_empty: the policy file must sit directly in the runtime directory")
	}
	// The policy file is kept by name, but the journal's name is only ever
	// kept when it is a directory: a policy file of that name would be removed.
	if dedicatedJournalPathConflict(lock.runtimePath, options.policyFile) {
		return nil, fmt.Errorf("start_empty: the policy file %s collides with the dedicated journal", options.policyFile)
	}
	if path := options.logPath; path != "" && pathWithin(lock.runtimePath, path) {
		return nil, fmt.Errorf("start_empty: %s is inside the runtime directory and would be wiped", path)
	}
	targets, _ := filepath.Glob(filepath.Join(subtree, "*"))
	targets = onlyDirs(targets)
	if !options.dedicated {
		// The dedicated Manager touches no cgroup but its own subtree: the
		// Hosts of the Pods it served are in their Pods' cgroups and are ended
		// through the journal.
		scopes, _ := filepath.Glob("/sys/fs/cgroup/kubepods.slice/*/runv8-sandbox-*.scope")
		deeper, _ := filepath.Glob("/sys/fs/cgroup/kubepods.slice/*/*/runv8-sandbox-*.scope")
		targets = append(targets, append(scopes, deeper...)...)
	}
	// A cgroup that was gone before it could take the kill is done with: its
	// name is not looked at again, so it is never taken for a killed one.
	var found startCgroups
	var listed []string
	var killErrs []error
	for _, target := range targets {
		gone, err := killCgroup(target)
		if gone {
			found.gone++
			continue
		}
		listed, killErrs = append(listed, target), append(killErrs, err)
	}
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline) && anyPopulated(listed); {
		time.Sleep(10 * time.Millisecond)
	}
	var left []string
	for i, target := range listed {
		gone := removeCgroupTree(target)
		found.count(target, gone, killErrs[i])
		if !gone {
			left = append(left, target)
			if killErrs[i] == nil && filepath.Dir(target) == subtree {
				emptying = append(emptying, filepath.Base(target))
			}
		}
	}
	found.emit(log)
	if len(left) > 0 {
		go retryEmptyCgroups(left, log)
	}
	// The wipe lists and removes through the directory the writer lock holds, not
	// through its pathname, which could by now name another directory: procfs
	// resolves this path to the directory open as runtimeDirFD. os.RemoveAll
	// then works relative to the parent it opens and follows no symlink below it.
	root := fmt.Sprintf("%s/%d", managerProcFDDir, lock.runtimeDirFD)
	keep := map[string]bool{managerRuntimeWriterLockName: true, filepath.Base(options.policyFile): true}
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, fmt.Errorf("start_empty: read runtime directory: %w", err)
	}
	removed, failed := 0, 0
	for _, entry := range entries {
		if entry.Name() == dedicatedjournal.Directory {
			if gone, err := removeLegacySocketName(lock.runtimeDirFD, entry); err != nil {
				failed++
				fmt.Fprintf(os.Stderr, "runv8-manager start_empty: remove %s: %v\n", entry.Name(), err)
			} else if gone {
				removed++
			}
			continue
		}
		if keep[entry.Name()] {
			continue
		}
		if err := os.RemoveAll(filepath.Join(root, entry.Name())); err != nil {
			failed++
			fmt.Fprintf(os.Stderr, "runv8-manager start_empty: remove %s: %v\n", entry.Name(), err)
			continue
		}
		removed++
	}
	// The log has no event for the runtime entries; their counts are on stderr.
	fmt.Fprintf(os.Stderr, "runv8-manager start_empty: removed %d runtime entries (%d failed), %d cgroup trees emptied, %d left for background retry\n", removed, failed, len(targets)-len(left), len(left))
	return emptying, nil
}

// dedicatedJournalPathConflict reports whether a configured file (the Manager
// socket or the policy file) is the journal's directory or lies inside it.
func dedicatedJournalPathConflict(runtimeDir, file string) bool {
	journalPath := filepath.Join(runtimeDir, dedicatedjournal.Directory)
	return file == journalPath || pathWithin(journalPath, file)
}

// removeLegacySocketName applies the one rule for the journal's name in the
// runtime directory: a directory stays (it is the journal); anything else
// there is an older Manager socket or stray object, and only that one name is
// removed, whatever its type or the configured socket path. The type was read
// before the unlink, so the name may have become a directory since: unlinkat(2)
// with no flags refuses a directory (EISDIR) and never recurses. An ENOENT or
// EISDIR answer is not a failure; any other error is the caller's to report.
func removeLegacySocketName(runtimeDirFD int, entry os.DirEntry) (removed bool, err error) {
	if entry.IsDir() {
		return false, nil
	}
	switch err := unix.Unlinkat(runtimeDirFD, entry.Name(), 0); {
	case err == nil:
		return true, nil
	case errors.Is(err, unix.ENOENT), errors.Is(err, unix.EISDIR):
		return false, nil
	default:
		return false, err
	}
}

func ownCgroupPath() (string, error) {
	file, err := os.Open("/proc/self/cgroup")
	if err != nil {
		return "", err
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		if rest, ok := strings.CutPrefix(scanner.Text(), "0::"); ok {
			return filepath.Join("/sys/fs/cgroup", rest), nil
		}
	}
	return "", fmt.Errorf("no cgroup v2 entry")
}

func onlyDirs(paths []string) []string {
	var dirs []string
	for _, path := range paths {
		if info, err := os.Stat(path); err == nil && info.IsDir() {
			dirs = append(dirs, path)
		}
	}
	return dirs
}

// killCgroup writes cgroup.kill, and returns why the write failed. gone says
// that it could not be written because the directory is no longer there. A
// directory without cgroup.kill is a failure.
func killCgroup(dir string) (gone bool, err error) {
	err = writeCgroupKill(filepath.Join(dir, "cgroup.kill"))
	if err == nil {
		return false, nil
	}
	if _, statErr := os.Lstat(dir); errors.Is(statErr, os.ErrNotExist) {
		return true, nil
	}
	fmt.Fprintf(os.Stderr, "runv8-manager start_empty: cgroup.kill %s: %v\n", dir, err)
	return false, err
}

func writeCgroupKill(path string) error {
	// Without O_CREATE: an absent control file is a failed kill.
	file, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	_, err = file.WriteString("1")
	return errors.Join(err, file.Close())
}

func anyPopulated(dirs []string) bool {
	for _, dir := range dirs {
		if populated(dir) {
			return true
		}
	}
	return false
}

func populated(root string) bool {
	data, err := os.ReadFile(filepath.Join(root, "cgroup.events"))
	return err == nil && strings.Contains(string(data), "populated 1")
}

// removeCgroupTree removes root and every cgroup below it, deepest first, and
// reports whether the tree is gone: only root being absent says so, since what
// could not be listed or stat'ed was not necessarily removed.
func removeCgroupTree(root string) bool {
	var dirs []string
	_ = filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err == nil && entry.IsDir() {
			dirs = append(dirs, path)
		}
		return nil
	})
	sort.Slice(dirs, func(i, j int) bool { return len(dirs[i]) > len(dirs[j]) })
	for _, dir := range dirs {
		_ = os.Remove(dir)
	}
	_, err := os.Lstat(root)
	return errors.Is(err, os.ErrNotExist)
}

// startCgroups counts what start_empty found of the cgroup trees it listed.
type startCgroups struct {
	gone             int   // the directory is no longer there
	killed, unkilled int   // read as populated, after cgroup.kill was written or failed
	killErr          error // the first failure among the unkilled
}

// count adds the tree at root, with gone as removeCgroupTree reported it and
// killErr as killCgroup did. A tree that is left but not read as populated is
// in no count: it is on stderr only.
func (c *startCgroups) count(root string, gone bool, killErr error) {
	switch {
	case gone:
		c.gone++
	case !populated(root):
	case killErr == nil:
		c.killed++
	default:
		c.unkilled++
		if c.killErr == nil {
			c.killErr = killErr
		}
	}
}

// records are the log records of the counts. A count of zero has none.
func (c startCgroups) records() []diag.Record {
	var records []diag.Record
	if c.gone > 0 {
		r := diag.New(diag.LevelInfo, diag.EventCgroupEmptyConfirmed)
		r.Op, r.Result, r.Reason = "start", diag.ResultOK, "start_empty"
		r.Int(diag.FieldCount, int64(c.gone))
		records = append(records, r)
	}
	notEmpty := func(count int) diag.Record {
		r := diag.New(diag.LevelWarn, diag.EventCgroupNotEmpty)
		r.Op, r.Result, r.Reason, r.Scope, r.Next = "start", diag.ResultFailed, "start_empty", diag.ScopeProcess, diag.NextRetry
		r.Int(diag.FieldCount, int64(count))
		return r
	}
	if c.killed > 0 {
		records = append(records, notEmpty(c.killed))
	}
	if c.unkilled > 0 {
		r := notEmpty(c.unkilled)
		r.Str(diag.FieldMethod, "cgroup.kill")
		diag.Classify(c.killErr).Apply(&r)
		records = append(records, r)
	}
	return records
}

func (c startCgroups) emit(log *diaglog.Writer) {
	for _, r := range c.records() {
		log.Emit(r)
	}
}

// retryEmptyCgroups works only on the cgroups listed at start, never on the
// supervisor subtree root.
func retryEmptyCgroups(left []string, log *diaglog.Writer) {
	for delay := time.Second; len(left) > 0; delay = min(2*delay, time.Minute) {
		time.Sleep(delay)
		var still []string
		for _, dir := range left {
			gone, _ := killCgroup(dir) // a failure is on stderr
			if !gone && !removeCgroupTree(dir) {
				still = append(still, dir)
				fmt.Fprintf(os.Stderr, "runv8-manager start_empty: cgroup tree not removed yet: %s\n", dir)
			}
		}
		startCgroups{gone: len(left) - len(still)}.emit(log)
		left = still
	}
}

// dumpOnSignal: on SIGUSR1 the Manager writes, from one dump of one moment,
// group-blockers.list (every closed group and the first condition that keeps
// it closed; once the Manager exists), rows.jsonl (one
// {"name","record"} per line; test driver) and then rows.list (the
// same names, sorted), all atomically in the runtime directory. stop begins no
// further dump; wait, after stop, waits for the one being written, so that
// nothing is written once the runtime directory is given up.
func dumpOnSignal(runtimeDir string, dump func() (map[string][]byte, []string, bool)) (stop func(), wait func(context.Context) error) {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGUSR1)
	stopping, done := make(chan struct{}), make(chan struct{})
	stop = sync.OnceFunc(func() {
		// Stopping first: a dump ending meanwhile must not begin another.
		close(stopping)
		signal.Stop(signals)
	})
	wait = func(ctx context.Context) error {
		// An ended dump is joined even when the time for waiting has run out.
		select {
		case <-done:
			return nil
		default:
		}
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	write := func(name string, lines []string) {
		tmp := filepath.Join(runtimeDir, "."+name+".tmp")
		if os.WriteFile(tmp, []byte(strings.Join(lines, "\n")+"\n"), 0o600) == nil {
			_ = os.Rename(tmp, filepath.Join(runtimeDir, name))
		}
	}
	go func() {
		for {
			select {
			case <-stopping:
			case <-signals:
			}
			// A stop wins over a signal that is already queued.
			select {
			case <-stopping:
				close(done)
				return
			default:
			}
			records, blockers, managed := dump()
			if managed {
				write("group-blockers.list", blockers)
			}
			names := make([]string, 0, len(records))
			var lines []string
			for name, data := range records {
				if line, err := json.Marshal(struct {
					Name   string          `json:"name"`
					Record json.RawMessage `json:"record"`
				}{name, data}); err == nil {
					lines = append(lines, string(line))
					names = append(names, name)
				}
			}
			sort.Strings(names)
			write("rows.jsonl", lines)
			write("rows.list", names)
		}
	}()
	return stop, wait
}
