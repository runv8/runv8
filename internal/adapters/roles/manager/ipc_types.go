package manager

import (
	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"time"
)

type BootstrapEnsureTaskServiceRequest struct {
	SandboxID string `json:"sandbox_id"`
	BundleDir string `json:"bundle_dir"`
	LogLevel  string `json:"log_level,omitempty"`
	// RuntimeHandler is the handler the launcher was started as.
	RuntimeHandler string `json:"runtime_handler,omitempty"`
}

type BootstrapEnsureTaskServiceResponse struct {
	Address  string `json:"address"`
	LogLevel string `json:"log_level,omitempty"`
}

type PublishTaskServiceSocketRequest struct {
	Address string `json:"address"`
	Device  uint64 `json:"device"`
	Inode   uint64 `json:"inode"`
}

type ClearTaskServiceSocketRequest struct {
	ExpectedIdentity rolerun.Identity `json:"expected_identity"`
	Device           uint64           `json:"device"`
	Inode            uint64           `json:"inode"`
}

type TaskServiceSocketRecord struct {
	Identity          rolerun.Identity `json:"identity"`
	Address           string           `json:"address"`
	Device            uint64           `json:"device"`
	Inode             uint64           `json:"inode"`
	Retiring          bool             `json:"retiring"`
	ManagerRetires    bool             `json:"manager_retires,omitempty"` // RPC result only, never kept in the Manager's table.
	DeadlineUnixNanos int64            `json:"deadline_unix_nanos,omitempty"`
	Deadline          time.Time        `json:"-"` // Preserves the accepted monotonic deadline in-process.
}

type TaskKeyRequest struct {
	Key hostproto.TaskKey `json:"key"`
}

type StopTaskRequest struct {
	Key            hostproto.TaskKey `json:"key"`
	Signal         uint32            `json:"signal"`
	DeadlineUnixMS *int64            `json:"deadline_unix_ms,omitempty"`
}

// The management API envelope lives in internal/adapters/task/api. These aliases keep the
// manager's internal callers compiling.
type JSONMessage = api.Message
