//go:build linux

package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/runv8/runv8/internal/dedicatedjournal"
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
// logged and never refuses the start.
func startEmpty(options managerOptions, lock *managerRuntimeWriterLock) error {
	own, err := ownCgroupPath()
	if err != nil {
		return fmt.Errorf("start_empty: read own cgroup: %w", err)
	}
	subtree := filepath.Clean(options.supervisorCgroup)
	if own == subtree || strings.HasPrefix(own, subtree+"/") {
		return fmt.Errorf("start_empty: the Manager's cgroup %s is inside the supervisor subtree %s", own, subtree)
	}
	// The wipe keeps top-level names only, so refuse layouts it would break.
	if filepath.Dir(filepath.Clean(options.policyFile)) != filepath.Clean(lock.runtimePath) {
		return fmt.Errorf("start_empty: the policy file must sit directly in the runtime directory")
	}
	// The policy file is kept by name, but the journal's name is only ever
	// kept when it is a directory: a policy file of that name would be removed.
	if dedicatedJournalPathConflict(lock.runtimePath, options.policyFile) {
		return fmt.Errorf("start_empty: the policy file %s collides with the dedicated journal", options.policyFile)
	}
	if path := options.logPath; path != "" && pathWithin(lock.runtimePath, path) {
		return fmt.Errorf("start_empty: %s is inside the runtime directory and would be wiped", path)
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
	for _, target := range targets {
		killCgroup(target)
	}
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline) && anyPopulated(targets); {
		time.Sleep(10 * time.Millisecond)
	}
	var left []string
	for _, target := range targets {
		if !removeCgroupTree(target) {
			left = append(left, target)
		}
	}
	if len(left) > 0 {
		go retryEmptyCgroups(left)
	}
	keep := map[string]bool{managerRuntimeWriterLockName: true, filepath.Base(options.policyFile): true}
	entries, err := os.ReadDir(lock.runtimePath)
	if err != nil {
		return fmt.Errorf("start_empty: read runtime directory: %w", err)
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
		if err := os.RemoveAll(filepath.Join(lock.runtimePath, entry.Name())); err != nil {
			failed++
			fmt.Fprintf(os.Stderr, "runv8-manager start_empty: remove %s: %v\n", entry.Name(), err)
			continue
		}
		removed++
	}
	// Plain stderr lines: the diag schema has no event for this yet.
	fmt.Fprintf(os.Stderr, "runv8-manager start_empty: removed %d runtime entries (%d failed), %d cgroup trees emptied, %d left for background retry\n", removed, failed, len(targets)-len(left), len(left))
	return nil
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

func killCgroup(dir string) {
	if err := os.WriteFile(filepath.Join(dir, "cgroup.kill"), []byte("1"), 0); err != nil && !os.IsNotExist(err) {
		fmt.Fprintf(os.Stderr, "runv8-manager start_empty: cgroup.kill %s: %v\n", dir, err)
	}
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
// reports whether all of them are gone.
func removeCgroupTree(root string) bool {
	var dirs []string
	_ = filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err == nil && entry.IsDir() {
			dirs = append(dirs, path)
		}
		return nil
	})
	sort.Slice(dirs, func(i, j int) bool { return len(dirs[i]) > len(dirs[j]) })
	ok := true
	for _, dir := range dirs {
		if err := os.Remove(dir); err != nil && !os.IsNotExist(err) {
			ok = false
		}
	}
	return ok
}

// retryEmptyCgroups works only on the cgroups listed at start, never on the
// supervisor subtree root.
func retryEmptyCgroups(left []string) {
	for delay := time.Second; len(left) > 0; delay = min(2*delay, time.Minute) {
		time.Sleep(delay)
		var still []string
		for _, dir := range left {
			killCgroup(dir)
			if !removeCgroupTree(dir) {
				still = append(still, dir)
				fmt.Fprintf(os.Stderr, "runv8-manager start_empty: cgroup tree still not empty: %s\n", dir)
			}
		}
		left = still
	}
}

// dumpOnSignal: on SIGUSR1 the Manager writes, from one dump of one moment,
// group-blockers.list (every closed group and the first condition that keeps
// it closed; once the Manager exists), rows.jsonl (one
// {"name","record"} per line; test driver) and then rows.list (the
// same names, sorted), all atomically in the runtime directory.
func dumpOnSignal(runtimeDir string, dump func() (map[string][]byte, []string, bool)) {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGUSR1)
	write := func(name string, lines []string) {
		tmp := filepath.Join(runtimeDir, "."+name+".tmp")
		if os.WriteFile(tmp, []byte(strings.Join(lines, "\n")+"\n"), 0o600) == nil {
			_ = os.Rename(tmp, filepath.Join(runtimeDir, name))
		}
	}
	go func() {
		for range signals {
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
}
