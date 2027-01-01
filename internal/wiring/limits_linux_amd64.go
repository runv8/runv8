//go:build linux && amd64

package wiring

import (
	"fmt"

	"github.com/runv8/runv8/internal/adapters/roles/manager"
)

// checkHostMemory is the check of the Host memory and the budget these options
// give, for every role. A refusal names one of the values that was set, by
// --host-memory-max-bytes or by file.
func checkHostMemory(options managerOptions, file configFile) error {
	err := manager.CheckHostMemory(options.hostMemoryMaxBytes, budgetLimits(options))
	if err == nil {
		return nil
	}
	var option string
	switch {
	case options.containerHeapBytes == 0:
		option = "container.heap"
	case options.hostOverheadBytes == 0:
		option = "host.overhead"
	case options.rssAdmissionThresholdBytes == 0:
		option = "host.rss_admission_limit"
	case options.containerHeapBytes < manager.LeastTaskHeapBytes:
		option = "container.heap"
	case options.hostMemoryArg != nil:
		option = "--host-memory-max-bytes"
	case file.HostMemory != nil:
		option = "host.memory"
	case file.ContainerHeap != nil:
		option = "container.heap"
	default:
		option = "host.overhead"
	}
	return &managerOptionError{option: option, cause: fmt.Errorf("%s: %w", option, err)}
}

// budgetLimits is the budget of a Host's memory and tasks: the one definition of these
// values (the Manager has no defaults for them).
func budgetLimits(options managerOptions) manager.BudgetLimits {
	return manager.BudgetLimits{
		CommonHostCostBytes:        options.hostOverheadBytes,
		TaskHeapLimitBytes:         options.containerHeapBytes,
		MaxTasksPerHost:            512,
		RSSAdmissionThresholdBytes: options.rssAdmissionThresholdBytes,
	}
}
