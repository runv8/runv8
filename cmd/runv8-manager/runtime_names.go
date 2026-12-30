package main

import (
	"path/filepath"
	"slices"
	"strings"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/dedicatedjournal"
)

// The names the program itself gives what it makes directly in its runtime
// directory. A configured file under a name its layout uses would be
// overwritten, removed or taken for something else, so parseArgs refuses it.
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
	// installedPolicyPath is the policy the units' prestart copies.
	installedPolicyPath = "/etc/runv8/policy.json"
)

// prestartDirectories are the runtime directories the units' prestart writes in.
var prestartDirectories = []string{defaultRuntimeDir, api.DedicatedRuntimeDir}

// policyFiles are the policy files no Manager's --log may name: the installed
// one, what a unit's prestart puts in its runtime directory and the file it
// stages that as, a Gateway's placement Manager's, and the Manager's own.
func policyFiles(o managerOptions) []string {
	files := []string{installedPolicyPath}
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

// runtimeLayout is how a Manager runs, which decides what it makes in its
// runtime directory.
type runtimeLayout uint8

const (
	layoutSingle runtimeLayout = 1 << iota
	layoutDedicated
	layoutPlacement
	layoutGateway
)

const (
	layoutsRunningHosts = layoutSingle | layoutDedicated | layoutGateway
	layoutsAll          = layoutsRunningHosts | layoutPlacement
)

// reservedRuntimeNames lists, for each name, the layouts that use it.
var reservedRuntimeNames = map[string]runtimeLayout{
	managerRuntimeWriterLockName:      layoutsAll,
	placementSocketStageName:          layoutPlacement,
	placementSocketPinName:            layoutPlacement,
	dumpBlockersName:                  layoutsRunningHosts,
	dumpStagingName(dumpBlockersName): layoutsRunningHosts,
	dumpRowsName:                      layoutsRunningHosts,
	dumpStagingName(dumpRowsName):     layoutsRunningHosts,
	dumpRowNamesName:                  layoutsRunningHosts,
	dumpStagingName(dumpRowNamesName): layoutsRunningHosts,
	dedicatedjournal.Directory:        layoutSingle | layoutDedicated,
	"hosts":                           layoutsRunningHosts,
	// A Gateway's task sockets are made below the placement Manager's directory.
	"task-services":   layoutSingle | layoutDedicated | layoutPlacement,
	"assignments":     layoutPlacement,
	"activation.sock": layoutGateway,
}

func (o managerOptions) layout() runtimeLayout {
	switch {
	case o.placement:
		return layoutPlacement
	case o.gateway:
		return layoutGateway
	case o.dedicated:
		return layoutDedicated
	}
	return layoutSingle
}

// reserves reports whether the Manager of o uses name in its runtime directory:
// a name of its layout, or one it keeps for its container runtime. A Gateway
// keeps none there: what it leaves for the runtime is below the placement
// Manager's directory.
func (o managerOptions) reserves(name string) bool {
	return reservedRuntimeName(name, o.layout()) || !o.gateway && slices.Contains(o.keptNames, name)
}

// reservedRuntimeName reports whether any of the layouts in layout uses name.
func reservedRuntimeName(name string, layout runtimeLayout) bool {
	if reservedRuntimeNames[name]&layout != 0 {
		return true
	}
	// A pin is staged under the prefix and 16 random bytes in hex.
	nonce, staged := strings.CutPrefix(name, placementSocketPinStagePrefix)
	return layout&layoutPlacement != 0 && staged && len(nonce) == 32 && strings.Trim(nonce, "0123456789abcdef") == ""
}
