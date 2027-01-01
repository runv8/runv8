package wiring

import (
	"path/filepath"
	"slices"
	"strings"

	"github.com/runv8/runv8/internal/adapters/records/dedicatedjournal"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"github.com/runv8/runv8/internal/adapters/task/criruntime"
)

// The names the program itself gives what it makes directly in its runtime
// directory. A configured file under one of them could be overwritten, removed or
// taken for something else, by this Manager or by the next one that uses the
// directory, so it is refused (reservedRuntimeName).
const (
	managerRuntimeWriterLockName  = "manager-writer.lock"
	placementSocketStageName      = ".placement-sock"
	placementSocketPinName        = ".placement-socket-pin"
	placementSocketPinStagePrefix = placementSocketPinName + ".tmp-"
	dumpBlockersName              = "group-blockers.list"
	dumpRowsName                  = "rows.jsonl"
	dumpRowNamesName              = "rows.list"
	// prestartPolicyName is where a unit's prestart puts the policy, through
	// prestartStagingName.
	prestartPolicyName  = "policy.json"
	prestartStagingName = ".policy.tmp"
	// configCopyName is where a Manager publishes the copy of the config file it
	// has judged, through configCopyStagingName.
	configCopyName        = "config.json"
	configCopyStagingName = ".config.tmp"
	// installedPolicyPath is the policy the units' prestart copies.
	installedPolicyPath = "/etc/runv8/policy.json"
)

// prestartDirectories are the runtime directories the units' prestart writes in.
var prestartDirectories = []string{defaultRuntimeDir, api.DedicatedRuntimeDir}

// configuredPaths are the configured and the installed paths that no Manager's
// --log may be at, above or below: its own socket, CRI-O's exits directory, the
// config files (the installed one and --config-file) and the policy files, which
// are the installed one, what a unit's prestart puts in its
// runtime directory and the file it stages that as, a Gateway's placement
// Manager's, one beside the socket and the Manager's own.
func configuredPaths(o managerOptions) []string {
	files := []string{o.managerSocket, installedPolicyPath, installedConfigPath}
	if o.configFile != "" {
		files = append(files, o.configFile)
	}
	if o.crioExitsDir != "" {
		files = append(files, o.crioExitsDir)
	}
	if directory := filepath.Dir(o.managerSocket); directory != o.runtimeDir {
		files = append(files, filepath.Join(directory, prestartPolicyName))
	}
	for _, directory := range prestartDirectories {
		files = append(files, filepath.Join(directory, prestartPolicyName), filepath.Join(directory, prestartStagingName))
	}
	if o.placementDir != "" {
		files = append(files, filepath.Join(o.placementDir, prestartPolicyName))
	}
	if !o.gateway && o.policyFile != "" {
		files = append(files, o.policyFile)
	}
	return files
}

// prestartReplaces reports whether a unit's prestart would replace what a
// Manager keeps at path, or fail to for it: the policy at exactly its own name
// is what the prestart puts there.
func prestartReplaces(path string, policy bool) bool {
	for _, directory := range prestartDirectories {
		staged, copied := filepath.Join(directory, prestartStagingName), filepath.Join(directory, prestartPolicyName)
		if path == staged || pathWithin(staged, path) || pathWithin(copied, path) || path == copied && !policy {
			return true
		}
	}
	return false
}

// dumpStagingName is the name a dump is written under before it takes its own.
func dumpStagingName(name string) string { return "." + name + ".tmp" }

// reservedRuntimeNames are the names that some layout, or the support for some
// container runtime, uses in a runtime directory.
var reservedRuntimeNames = []string{
	managerRuntimeWriterLockName,
	placementSocketStageName,
	placementSocketPinName,
	dumpBlockersName, dumpStagingName(dumpBlockersName),
	dumpRowsName, dumpStagingName(dumpRowsName),
	dumpRowNamesName, dumpStagingName(dumpRowNamesName),
	dedicatedjournal.Directory,
	"hosts",
	"task-services",
	"assignments",
	"activation.sock",
	criruntime.MarkerDirectory,
	configCopyName, configCopyStagingName,
}

// clearedDirectories are the directories that a start empties of what an earlier
// Manager left. Together with the journal they are all that runv8 makes in a
// runtime directory; 0.1.0 and 0.1.1 made no others.
var clearedDirectories = []string{"assignments", criruntime.MarkerDirectory, "hosts", "task-services"}

// reservedRuntimeName reports whether runv8 uses name in a runtime directory.
// One layout can follow another in the same directory, so it does not matter
// which of them uses it.
func reservedRuntimeName(name string) bool {
	// A pin is staged under the prefix and 16 random bytes in hex.
	nonce, staged := strings.CutPrefix(name, placementSocketPinStagePrefix)
	return slices.Contains(reservedRuntimeNames, name) ||
		staged && len(nonce) == 32 && strings.Trim(nonce, "0123456789abcdef") == ""
}
