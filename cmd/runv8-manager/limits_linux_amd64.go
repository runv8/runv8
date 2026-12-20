//go:build linux && amd64

package main

import (
	"github.com/runv8/runv8/internal/bundle"
	"github.com/runv8/runv8/internal/manager"
)

// budgetLimits is the fixed budget of a Host's memory and tasks: the one definition of these
// values (the Manager has no defaults for them). The Host's cost and the task heap are the
// bundle package's, which the launcher also refuses a too-small dedicated Pod by.
func budgetLimits(options managerOptions) manager.BudgetLimits {
	return manager.BudgetLimits{
		CommonHostCostBytes:        bundle.HostCostBytes,
		TaskReservationBytes:       64 << 20,
		TaskHeapLimitBytes:         bundle.TaskHeapBytes,
		MaxTasksPerHost:            512,
		RSSAdmissionThresholdBytes: options.rssAdmissionThresholdBytes,
	}
}
