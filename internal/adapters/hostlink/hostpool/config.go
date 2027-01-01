package hostpool

import (
	"time"

	"context"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/logs/diaglog"
	"github.com/runv8/runv8/internal/adapters/settings/timing"
)

// HostPoolConfig contains trusted process and runtime settings for RoleHost
// startup. None of these values is selected by an RPC caller or task bundle.
type HostPoolConfig struct {
	RuntimeDir     string
	HostExecutable string
	HostUser       *HostUser
	// DedicatedHostUser is whether dedicated Hosts (one Pod's own each) are
	// started, and as whom. It is apart from HostUser, which only the shared
	// Hosts use: setting one never changes the other.
	DedicatedHostUser DedicatedUser
	HostArgs          []string
	HostEnv           []string
	WorkingDirectory  string
	StartupTimeout    time.Duration
	ManagerBootID     string
	WorkerCount       uint16
	// MaxTasksPerHost is the most tasks one Host holds: the Manager's own
	// bound, which the Host's matches. Each Host client sizes its buffer of
	// the Host's events from it (hostclient.DialWithLog).
	MaxTasksPerHost uint16
	// Times are those in force: each Host client watches its Host by them.
	Times timing.Times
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

// DedicatedUser is one of two states: no dedicated Host, or dedicated Hosts
// that run as dynamic users.
type DedicatedUser uint8

const (
	// DedicatedUnused: no dedicated Host is started.
	DedicatedUnused DedicatedUser = iota
	// DedicatedDynamic: each dedicated Host runs as a user systemd gives its
	// unit (DynamicUser=) and takes back when the unit ends.
	DedicatedDynamic
)

// MaxHostWorkers bounds a Host's worker threads (the Host refuses more).
const MaxHostWorkers = 64
