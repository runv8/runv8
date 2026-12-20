package main

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/runv8/runv8/internal/api"
)

// TestParseArgsDedicated fixes what the Manager of --dedicated accepts: its
// own runtime directory and socket, the systemd cgroup driver and a Host user,
// and no other role beside it.
func TestParseArgsDedicated(t *testing.T) {
	base := []string{
		"--dedicated",
		"--dedicated-host-user=61001:61001",
		"--supervisor-cgroup-subtree=/sys/fs/cgroup/system.slice/runv8-dedicated.service/supervisor",
		"--policy-file=/run/runv8-ded/policy.json",
		"--host-executable=/usr/local/bin/runv8-host",
	}
	with := func(extra ...string) []string { return append(slices.Clone(base), extra...) }
	without := func(prefix string, extra ...string) []string {
		var args []string
		for _, arg := range base {
			if len(arg) < len(prefix) || arg[:len(prefix)] != prefix {
				args = append(args, arg)
			}
		}
		return append(args, extra...)
	}
	cases := []struct {
		name   string
		args   []string
		option string // the refused option; "" accepts
	}{
		{"the Manager of dedicated Pods", base, ""},
		{"its own runtime directory, named", with("--runtime-dir=" + api.DedicatedRuntimeDir), ""},
		{"its own socket, named", with("--manager-socket=" + api.DedicatedRuntimeDir + "/manager.sock"), ""},
		{"the systemd driver, named", with("--cgroup-driver=systemd"), ""},
		{"without a Host user", without("--dedicated-host-user"), "--dedicated-host-user"},
		{"beside --placement", with("--placement"), "--dedicated"},
		{"beside --gateway", with("--gateway"), "--dedicated"},
		{"another runtime directory", with("--runtime-dir=/run/elsewhere"), "--runtime-dir"},
		{"another socket", with("--manager-socket=" + api.DedicatedRuntimeDir + "/other.sock"), "--manager-socket"},
		{"the cgroupfs driver", with("--cgroup-driver=cgroupfs", "--cgroup-root=/kubepods"), "--cgroup-driver"},
		{"a value", without("--dedicated", "--dedicated=1"), "--dedicated"},
		{"twice", with("--dedicated"), "--dedicated"},
		{"a policy file outside the runtime directory", with("--policy-file=/run/runv8/policy.json"), "--policy-file"},
	}
	for _, c := range cases {
		options, err := parseArgs(c.args)
		if c.option == "" {
			if err != nil {
				t.Errorf("%s: %v", c.name, err)
				continue
			}
			if !options.dedicated || options.runtimeDir != api.DedicatedRuntimeDir || options.cgroupDriver != "systemd" || options.dedicatedHostUser == nil {
				t.Errorf("%s: options %+v", c.name, options)
			}
			continue
		}
		var optionError *managerOptionError
		if !errors.As(err, &optionError) || optionError.option != c.option {
			t.Errorf("%s: err = %v, want the option %s refused", c.name, err, c.option)
		}
	}
}

// TestParsePolicy fixes the policy file: version 1 and a group_by that is the
// widest set of Pods that may share a Host. The values that named another way
// of grouping before (the RuntimeClass, the annotation) are no values.
func TestParsePolicy(t *testing.T) {
	cases := []struct {
		name     string
		policy   string
		accepted bool
		groupBy  string // what an accepted policy holds
		option   string // the key a refusal names ("" when the refusal names none)
	}{
		{"version only", `{"version":1}`, true, "", ""},
		{"pod", `{"version":1,"group_by":"pod"}`, true, "pod", ""},
		{"node", `{"version":1,"group_by":"node"}`, true, "node", ""},
		{"namespace", `{"version":1,"group_by":"namespace"}`, true, "namespace", ""},
		{"image", `{"version":1,"group_by":"image"}`, true, "image", ""},
		{"the RuntimeClass is no range", `{"version":1,"group_by":"runtimeclass"}`, false, "", "group_by"},
		{"the annotation is no range", `{"version":1,"group_by":"annotation"}`, false, "", "group_by"},
		{"another value", `{"version":1,"group_by":"cluster"}`, false, "", "group_by"},
		{"not a string", `{"version":1,"group_by":1}`, false, "", "group_by"},
		{"no version", `{"group_by":"node"}`, false, "", "version"},
		{"another version", `{"version":2}`, false, "", "version"},
		{"an unknown key", `{"version":1,"share":"node"}`, false, "", "share"},
		{"a key twice", `{"version":1,"group_by":"node","group_by":"pod"}`, false, "", "group_by"},
		{"trailing data", `{"version":1} {}`, false, "", ""},
	}
	for _, c := range cases {
		policy, err := parsePolicy([]byte(c.policy))
		if c.accepted {
			if err != nil || policy.groupBy != c.groupBy {
				t.Errorf("%s: %+v, %v; want %q", c.name, policy, err, c.groupBy)
			}
			continue
		}
		if err == nil || !errors.Is(err, errInvalidPolicy) {
			t.Errorf("%s: err = %v, want a refusal of the policy", c.name, err)
			continue
		}
		var optionError *managerOptionError
		named := errors.As(err, &optionError)
		if named != (c.option != "") || named && optionError.option != c.option {
			t.Errorf("%s: err = %v, want the key %q named", c.name, err, c.option)
		}
	}
}

// --check-policy=FILE gives the answer parsePolicy gives for the file, however the JSON is
// written; it is the only argument, and a missing file is no policy.
func TestCheckPolicyFile(t *testing.T) {
	dir := t.TempDir()
	for _, c := range []struct {
		name, content string
		ok            bool
	}{
		{"a policy with every value", "{\"version\":1,\"group_by\":\"pod\"}", true},
		{"node", "{\"version\":1,\"group_by\":\"node\"}", true},
		{"namespace", "{\"version\":1,\"group_by\":\"namespace\"}", true},
		{"image", "{\"version\":1,\"group_by\":\"image\"}", true},
		{"no group_by", "{\"version\":1}", true},
		{"a valid value written with a newline and an escape", "{\"version\":1,\"group_by\":\n\"no\\u0064e\"}", true},
		{"annotation", "{\"version\":1,\"group_by\":\"annotation\"}", false},
		{"runtimeclass", "{\"version\":1,\"group_by\":\"runtimeclass\"}", false},
		{"a newline after the colon", "{\"version\":1,\"group_by\":\n\"annotation\"}", false},
		{"an escaped letter", "{\"version\":1,\"group_by\":\"annot\\u0061tion\"}", false},
		{"a duplicate key", "{\"version\":1,\"group_by\":\"node\",\"group_by\":\"pod\"}", false},
		{"broken JSON", "{\"version\":1,\"group_by\":", false},
		{"an empty file", "", false},
		{"an unknown key", "{\"version\":1,\"x\":1}", false},
		{"version 2", "{\"version\":2}", false},
		{"version 1.0", "{\"version\":1.0}", false},
		{"trailing data", "{\"version\":1} {}", false},
		{"not an object", "[]", false},
		{"a byte order mark", "\xef\xbb\xbf{\"version\":1}", false},
	} {
		path := filepath.Join(dir, "policy.json")
		if err := os.WriteFile(path, []byte(c.content), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := checkPolicyFile(path); (err == nil) != c.ok {
			t.Errorf("%s: err = %v, want accepted = %v", c.name, err, c.ok)
		}
	}
	if err := checkPolicyFile(filepath.Join(dir, "absent.json")); err == nil {
		t.Error("a missing file was accepted")
	}
	// The kinds of file the Manager's prestart (install -m 0600) copies or refuses, and the
	// size limit that the check and the start share.
	write := func(name, content string, mode os.FileMode) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), mode); err != nil {
			t.Fatal(err)
		}
		return path
	}
	good := write("good.json", "{\"version\":1,\"group_by\":\"node\"}", 0o600)
	if err := os.Symlink(good, filepath.Join(dir, "link.json")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "gone.json"), filepath.Join(dir, "dangling.json")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "directory.json"), 0o700); err != nil {
		t.Fatal(err)
	}
	pad := func(n int) string { // a valid policy of exactly n bytes
		head, tail := "{\"version\":1,\"group_by\":\"node\"", "}"
		return head + strings.Repeat(" ", n-len(head)-len(tail)) + tail
	}
	for _, c := range []struct {
		name, path string
		ok         bool
	}{
		{"mode 0644 (the prestart makes the copy 0600)", write("world.json", "{\"version\":1}", 0o644), true},
		{"a symlink to a good policy (install follows it)", filepath.Join(dir, "link.json"), true},
		{"a dangling symlink", filepath.Join(dir, "dangling.json"), false},
		{"a directory", filepath.Join(dir, "directory.json"), false},
		{"exactly 64 KiB", write("max.json", pad(maxPolicyBytes), 0o600), true},
		{"64 KiB and one byte", write("over.json", pad(maxPolicyBytes+1), 0o600), false},
		{"version as a string", write("string.json", "{\"version\":\"1\"}", 0o600), false},
		{"no version", write("noversion.json", "{\"group_by\":\"node\"}", 0o600), false},
	} {
		if err := checkPolicyFile(c.path); (err == nil) != c.ok {
			t.Errorf("%s: err = %v, want accepted = %v", c.name, err, c.ok)
		}
	}
	// A FIFO is refused without waiting for a writer and without reading from it, a device is
	// refused, and the start's own read (readPolicyFile) follows the same rule.
	fifo := filepath.Join(dir, "fifo.json")
	if err := unix.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ name, path string }{{"a FIFO", fifo}, {"a character device", "/dev/null"}} {
		done := make(chan error, 1)
		go func() { done <- checkPolicyFile(c.path) }()
		select {
		case err := <-done:
			if err == nil || !errors.Is(err, errInvalidPolicy) || !strings.Contains(err.Error(), "must be a regular file") {
				t.Errorf("%s: err = %v, want a refusal because the file is not a regular file", c.name, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s: the check is waiting", c.name)
		}
	}
	runtimeDir := t.TempDir()
	if err := unix.Mkfifo(filepath.Join(runtimeDir, "policy.json"), 0o600); err != nil {
		t.Fatal(err)
	}
	started := make(chan error, 1)
	go func() { _, err := readPolicyFile(runtimeDir, filepath.Join(runtimeDir, "policy.json")); started <- err }()
	select {
	case err := <-started:
		if err == nil {
			t.Error("the start accepted a FIFO as its policy")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the start is waiting on a FIFO")
	}
	// The start reads the same size limit and content: what the check refuses for them, readPolicyFile refuses.
	if _, err := policyFromReader(strings.NewReader(pad(maxPolicyBytes + 1))); !errors.Is(err, errInvalidPolicy) {
		t.Errorf("the start's reader on an oversize policy: %v, want errInvalidPolicy", err)
	}
	for _, c := range []struct {
		args      []string
		requested bool
		ok        bool
	}{
		{[]string{"--check-policy=/etc/runv8/policy.json"}, true, true},
		{[]string{"--gateway"}, false, true},
		{nil, false, true},
		{[]string{"--check-policy=/x", "--gateway"}, true, false},
		{[]string{"--gateway", "--check-policy=/x"}, true, false},
		{[]string{"--check-policy="}, true, false},
		{[]string{"--check-policy"}, true, false},
	} {
		_, requested, err := checkPolicyArgument(c.args)
		if requested != c.requested || (err == nil) != c.ok {
			t.Errorf("%v: requested = %v, err = %v; want requested %v, ok %v", c.args, requested, err, c.requested, c.ok)
		}
	}
}

// A Gateway starts only with the placement Manager's hand-over directory; no other role cares.
func TestCheckGatewayPlacementRoot(t *testing.T) {
	gateway := managerOptions{gateway: true, runtimeDir: "/run/runv8-gw-0123456789abcdef0123456789abcdef"}
	for _, c := range []struct {
		name    string
		options managerOptions
		root    string
		ok      bool
	}{
		{"gateway with a sibling directory", gateway, "/run/runv8", true},
		{"gateway without the variable", gateway, "", false},
		{"gateway with a relative path", gateway, "run/runv8", false},
		{"gateway with its own runtime directory", gateway, gateway.runtimeDir, false},
		{"gateway with a directory elsewhere", gateway, "/var/lib/runv8", false},
		{"gateway with /", gateway, "/", false},
		{"single Manager without the variable", managerOptions{runtimeDir: "/run/runv8"}, "", true},
		{"placement Manager without the variable", managerOptions{placement: true, runtimeDir: "/run/runv8"}, "", true},
	} {
		if err := checkGatewayPlacementRoot(c.options, c.root); (err == nil) != c.ok {
			t.Errorf("%s: err = %v, want ok = %v", c.name, err, c.ok)
		}
	}
}

// A Gateway reads no policy: it takes no --policy-file, and needs none.
func TestParseArgsGatewayReadsNoPolicy(t *testing.T) {
	gateway := []string{
		"--gateway", "--runtime-dir=/run/runv8-gw-0123456789abcdef0123456789abcdef",
		"--supervisor-cgroup-subtree=/sys/fs/cgroup/system.slice/runv8-gw@x.service/supervisor",
		"--host-executable=/usr/local/bin/runv8-host",
	}
	if options, err := parseArgs(gateway); err != nil || options.policyFile != "" {
		t.Errorf("a Gateway without a policy file: %+v, %v", options, err)
	}
	_, err := parseArgs(append(slices.Clone(gateway), "--policy-file=/run/runv8-gw-0123456789abcdef0123456789abcdef/policy.json"))
	var optionError *managerOptionError
	if !errors.As(err, &optionError) || optionError.option != "--policy-file" {
		t.Errorf("a Gateway with a policy file: err = %v, want --policy-file refused", err)
	}
}
