//go:build linux && amd64

package main

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/dedicatedjournal"
	"github.com/runv8/runv8/internal/diag"
)

// startEmptyFixture returns a locked runtime directory and the options of a
// dedicated Manager, which lists no cgroup outside its subtree. The subtree is
// an ordinary directory: a child that holds a file cannot be removed, as a
// cgroup that is still populated cannot.
func startEmptyFixture(t *testing.T) (managerOptions, *managerRuntimeWriterLock) {
	t.Helper()
	runtimeDir := t.TempDir()
	if err := os.Chmod(runtimeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	lock, err := acquireManagerRuntimeWriterLock(ctx, runtimeDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lock.Close() })
	return managerOptions{dedicated: true, supervisorCgroup: t.TempDir(), runtimeDir: runtimeDir,
		policyFile: filepath.Join(runtimeDir, "policy.json")}, lock
}

// The wipe works on the directory the writer lock holds: it does not follow the
// pathname to a directory put there since, nor a symlink out of the directory,
// and it leaves nothing but what it keeps.
func TestStartEmptyWipesOnlyTheLockedDirectory(t *testing.T) {
	options, lock := startEmptyFixture(t)
	path := options.runtimeDir
	moved, outside := filepath.Join(t.TempDir(), "moved"), t.TempDir()
	write := func(name string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(name), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(path, "rows.list"))
	write(filepath.Join(path, "hosts", "one", "control.sock"))
	// More names than one batch of a directory read, and an unreadable
	// directory, which can still be removed while it is empty.
	for i := range 1500 {
		write(filepath.Join(path, "hosts", "many", strconv.Itoa(i)))
	}
	if err := os.Mkdir(filepath.Join(path, "hosts", "unreadable"), 0); err != nil {
		t.Fatal(err)
	}
	write(options.policyFile)
	write(filepath.Join(path, dedicatedjournal.Directory, "record"))
	write(filepath.Join(outside, "kept"))
	for _, link := range []string{filepath.Join(path, "link"), filepath.Join(path, "hosts", "link")} {
		if err := os.Symlink(outside, link); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Rename(path, moved); err != nil {
		t.Fatal(err)
	}
	// Put back for t.TempDir to remove.
	t.Cleanup(func() { _ = os.Rename(moved, filepath.Join(path, "moved")) })
	replacement := filepath.Join(path, "rows.list")
	write(replacement)

	if _, err := startEmpty(options, lock, nil); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(moved)
	if err != nil {
		t.Fatal(err)
	}
	var left []string
	for _, entry := range entries {
		left = append(left, entry.Name())
	}
	want := []string{dedicatedjournal.Directory, managerRuntimeWriterLockName, "policy.json"}
	slices.Sort(want)
	if !slices.Equal(left, want) {
		t.Fatalf("left in the locked directory: %q, want %q", left, want)
	}
	for _, name := range []string{replacement, filepath.Join(outside, "kept"), filepath.Join(moved, dedicatedjournal.Directory, "record")} {
		if _, err := os.Stat(name); err != nil {
			t.Fatalf("removed: %v", err)
		}
	}
}

// populatedChild makes a stand-in for a populated cgroup below subtree, with a
// cgroup.kill to write when killable.
func populatedChild(t *testing.T, subtree, name string, killable bool) {
	t.Helper()
	dir := filepath.Join(subtree, name)
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{"cgroup.events": "populated 1\n"}
	if killable {
		files["cgroup.kill"] = ""
	}
	for file, data := range files {
		if err := os.WriteFile(filepath.Join(dir, file), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestStartEmptyNamesACgroupThatTookTheKillAsEmptying(t *testing.T) {
	options, lock := startEmptyFixture(t)
	populatedChild(t, options.supervisorCgroup, "spawn-stuck", true)
	emptying, err := startEmpty(options, lock, nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"spawn-stuck"}; !slices.Equal(emptying, want) {
		t.Fatalf("emptying = %q, want %q", emptying, want)
	}
}

// A cgroup that did not take the kill may go on running: it is left to the
// check for unknown populated cgroups.
func TestStartEmptyDoesNotNameACgroupThatRefusedTheKill(t *testing.T) {
	options, lock := startEmptyFixture(t)
	populatedChild(t, options.supervisorCgroup, "spawn-unkilled", false)
	emptying, err := startEmpty(options, lock, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(emptying) != 0 {
		t.Fatalf("emptying = %q, want none", emptying)
	}
}

func TestCgroupGoneOnlyWhenItsDirectoryIs(t *testing.T) {
	parent := t.TempDir()
	absent := filepath.Join(parent, "absent")
	if gone, err := killCgroup(absent); !gone || err != nil {
		t.Errorf("kill of an absent cgroup: gone %t, %v", gone, err)
	}
	populatedChild(t, parent, "killed", true)
	if gone, err := killCgroup(filepath.Join(parent, "killed")); gone || err != nil {
		t.Errorf("kill of a cgroup that is there: gone %t, %v", gone, err)
	}
	if !removeCgroupTree(absent) {
		t.Error("an absent tree is not reported gone")
	}
	file := filepath.Join(parent, "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	// Its Lstat fails, but not for absence.
	if removeCgroupTree(filepath.Join(file, "child")) {
		t.Error("a tree that cannot be looked up is reported gone")
	}
}

// The log counts only what was found: trees that are gone, and trees read as
// populated, apart by whether cgroup.kill was written.
func TestStartCgroupRecords(t *testing.T) {
	subtree := t.TempDir()
	populatedChild(t, subtree, "populated", true)
	populated := filepath.Join(subtree, "populated")
	empty, unread := filepath.Join(subtree, "empty"), filepath.Join(subtree, "unread")
	for _, dir := range []string{empty, unread} {
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(empty, "cgroup.events"), []byte("populated 0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	refused := &os.PathError{Op: "open", Path: "cgroup.kill", Err: syscall.EACCES}

	var found startCgroups
	found.count(filepath.Join(subtree, "gone"), true, nil)
	found.count(filepath.Join(subtree, "gone-unkilled"), true, refused)
	found.count(populated, false, nil)
	found.count(populated, false, refused)
	found.count(populated, false, &os.PathError{Op: "write", Path: "cgroup.kill", Err: syscall.EIO})
	found.count(empty, false, nil)
	found.count(unread, false, refused)

	const notEmpty = `"event":"cgroup.not_empty","op":"start","result":"failed","reason":"start_empty","scope":"process","next":"retry"`
	want := [][]string{
		{`"level":"INFO"`, `"event":"cgroup.empty_confirmed","op":"start","result":"ok","reason":"start_empty"`, `"count":2`},
		{`"level":"WARN"`, notEmpty, `"count":1`},
		{`"level":"WARN"`, notEmpty, `"count":2`, `"method":"cgroup.kill"`, `"class":"permission"`, `"errno":"EACCES"`},
	}
	records := found.records()
	if len(records) != len(want) {
		t.Fatalf("%d records, want %d", len(records), len(want))
	}
	for i, record := range records {
		record.Sanitize()
		line := string(diag.Encode(diag.Header{Component: diag.ComponentManager}, &record, diag.Dropped{}))
		for _, part := range want[i] {
			if !strings.Contains(line, part) {
				t.Errorf("record %d lacks %s: %s", i, part, line)
			}
		}
		if i < 2 && strings.Contains(line, `"method"`) {
			t.Errorf("record %d names a method: %s", i, line)
		}
	}
	if records := (startCgroups{}).records(); len(records) != 0 {
		t.Errorf("counts of zero make %d records", len(records))
	}
}
