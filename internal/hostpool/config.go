package hostpool

import (
	"time"

	"context"
	"github.com/runv8/runv8/internal/diag"
	"github.com/runv8/runv8/internal/diaglog"
)

// HostPoolConfig contains trusted process and runtime settings for RoleHost
// startup. None of these values is selected by an RPC caller or task bundle.
type HostPoolConfig struct {
	RuntimeDir     string
	HostExecutable string
	HostUser       *HostUser
	// DedicatedHostUser is the user a dedicated Host (one Pod's own) runs as.
	// It is separate from HostUser, which only the shared Hosts use: setting
	// one never changes the other. Without it no dedicated Host is started.
	DedicatedHostUser  *HostUser
	HostArgs           []string
	HostEnv            []string
	WorkingDirectory   string
	StartupTimeout     time.Duration
	ManagerBootID      string
	HostMemoryMaxBytes uint64
	WorkerCount        uint16
	// MaxTasksPerHost is the most tasks one Host holds: the Manager's own
	// bound, which the Host's matches. Each Host client sizes its buffer of
	// the Host's events from it (hostclient.DialWithLog).
	MaxTasksPerHost uint16
	// Diag receives the DEBUG records of the Host calls; nil records
	// nothing.
	Diag *diaglog.Writer
	// Correlate adds to a Host call's record the keys of the RPC that caused
	// it (CorrelateHostCall).
	Correlate func(context.Context, *diag.Record)
}

// HostUser selects the credentials for managed Hosts; nil keeps the default.
type HostUser struct {
	UID, GID int
}

// MaxHostWorkers bounds a Host's worker threads (the Host refuses more).
const MaxHostWorkers = 64
