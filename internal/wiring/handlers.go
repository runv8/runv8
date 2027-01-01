package wiring

import (
	"github.com/runv8/runv8/internal/adapters/hostlink/hostpool"
	"github.com/runv8/runv8/internal/adapters/roles/manager"
)

// bootstrapHandlers is which runtime handlers' Pods this Manager takes: the one
// place the options and what the process could set up are turned into it.
//
// A Manager takes dedicated Pods when it can start their Hosts:
// --dedicated-host-user, the systemd cgroup driver (a dedicated Host is a
// transient systemd unit in the Pod's cgroup), and a journal to record them
// in. The journal can open after the start, so the Manager asks for it itself
// (manager.Config.DedicatedOpen) and takes the shared handler alone until then.
// The placement role and a Gateway start no Host here, so they take the shared
// handler alone whatever else is configured; a Manager without what a
// dedicated Host needs does the same, and a dedicated Pod is refused at its
// bootstrap by name.
//
// The Manager of --dedicated takes dedicated Pods alone. Its options and its
// journal are checked before it starts (parseArgs, the journal in
// main), so reaching here it has what a dedicated Host needs.
func bootstrapHandlers(options managerOptions) manager.Handlers {
	if options.gateway || options.placement {
		return manager.HandlersShared
	}
	if options.dedicated {
		return manager.HandlersDedicated
	}
	if options.dedicatedHostUser == hostpool.DedicatedDynamic && options.cgroupDriver == "systemd" {
		return manager.HandlersBoth
	}
	return manager.HandlersShared
}
