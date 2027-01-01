package manager

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strconv"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

const (
	managerCurrentKind   = "manager-current"
	managerOwnerKind     = "manager-owner"
	managerTaskKind      = "manager-task"
	managerTombstoneKind = "manager-tombstone"
)

type taskRow struct {
	SchemaVersion         uint32                     `json:"schema_version"`
	Key                   hostproto.TaskKey          `json:"key"`
	SandboxID             string                     `json:"sandbox_id"`
	SandboxIncarnation    uint64                     `json:"sandbox_incarnation,omitempty"`
	BundleDir             string                     `json:"bundle_dir,omitempty"`
	BundleIdentity        *api.BundleIdentity        `json:"bundle_identity,omitempty"`
	AnnotationFamily      string                     `json:"annotation_family,omitempty"`
	TaskKind              TaskKind                   `json:"task_kind"`
	BundleDigest          string                     `json:"bundle_digest"`
	CodeHash              string                     `json:"code_hash"`
	Fingerprint           string                     `json:"fingerprint"`
	SharingGroup          string                     `json:"sharing_group"`
	HeapBytes             uint64                     `json:"heap_bytes"`
	Stdout                string                     `json:"stdout,omitempty"`
	Stderr                string                     `json:"stderr,omitempty"`
	Terminal              bool                       `json:"terminal"`
	State                 State                      `json:"state"`
	Front                 FrontIdentity              `json:"front,omitempty"`
	Host                  supervisor.ProcessIdentity `json:"host,omitempty"`
	WorkerID              uint16                     `json:"worker_id,omitempty"`
	WorkerAssigned        bool                       `json:"worker_assigned,omitempty"`
	DestroyAck            *hostproto.DestroyAck      `json:"destroy_ack,omitempty"`
	Exit                  *Exit                      `json:"exit,omitempty"`
	PrepareIssued         bool                       `json:"prepare_issued"`
	PrepareReleased       bool                       `json:"prepare_released"`
	InitializeIssued      bool                       `json:"initialize_issued,omitempty"`
	InitializeCompleted   bool                       `json:"initialize_completed,omitempty"`
	StopSignal            uint32                     `json:"stop_signal,omitempty"`
	StopTermRequested     bool                       `json:"stop_term_requested,omitempty"`
	HostWorkerCount       uint16                     `json:"host_worker_count,omitempty"`
	Aborted               bool                       `json:"aborted"`
	Finalized             bool                       `json:"finalized"`
	FrontReleased         bool                       `json:"front_released"`
	FrontAbortDisposition frontAbortDisposition      `json:"front_abort_disposition,omitempty"`
	InvokeHighWater       uint64                     `json:"invoke_high_water"`
	LastInvokeID          string                     `json:"last_invoke_id,omitempty"`
	InvokeStatus          string                     `json:"invoke_status,omitempty"`
	InvokeCorrelations    []invokeCorrelation        `json:"invoke_correlations,omitempty"`
	Reservation           bool                       `json:"reservation"`
	CreatedAt             time.Time                  `json:"created_at"`
	UpdatedAt             time.Time                  `json:"updated_at"`
}

type ownerRow struct {
	SchemaVersion      uint32 `json:"schema_version"`
	Session            string `json:"session"`
	BootID             string `json:"boot_id"`
	SandboxID          string `json:"sandbox_id"`
	PeerUID            uint32 `json:"peer_uid"`
	PeerPID            int    `json:"peer_pid"`
	PeerStartTimeTicks uint64 `json:"peer_start_time_ticks"`
	LastCreateSequence uint64 `json:"last_create_sequence"`
	FinalizedHighWater uint64 `json:"finalized_create_high_water"`
	Expired            bool   `json:"expired"`
	// Group is the sandbox's Host group when group_by computed it from the
	// sandbox config. Nothing reads it back; the dump shows it.
	Group string `json:"group,omitempty"`
}

// currentRow is the dump's shape of the Manager's boot and readiness
// (m.bootID, m.ready); RecoveryComplete always equals Ready.
type currentRow struct {
	SchemaVersion    uint32 `json:"schema_version"`
	BootID           string `json:"boot_id"`
	Ready            bool   `json:"ready"`
	RecoveryComplete bool   `json:"recovery_complete"`
}

type tombstoneRow struct {
	SandboxIncarnation uint64              `json:"sandbox_incarnation,omitempty"`
	BundleDir          string              `json:"bundle_dir,omitempty"`
	BundleIdentity     *api.BundleIdentity `json:"bundle_identity,omitempty"`
	AnnotationFamily   string              `json:"annotation_family,omitempty"`
	Exit               *Exit               `json:"exit,omitempty"`
	SandboxPID         int                 `json:"sandbox_pid,omitempty"`
	SchemaVersion      uint32              `json:"schema_version"`
	SandboxID          string              `json:"sandbox_id"`
	TaskID             string              `json:"task_id"`
	Key                hostproto.TaskKey   `json:"key"`
	TaskKind           TaskKind            `json:"task_kind"`
	// DestroyAck is the app's committed acknowledgment.
	DestroyAck            *hostproto.DestroyAck `json:"destroy_ack,omitempty"`
	FrontAbortDisposition frontAbortDisposition `json:"front_abort_disposition,omitempty"`
	Finalized             bool                  `json:"finalized"`
	FinalizedAt           time.Time             `json:"finalized_at"`
}

const managerHostExitKind = "manager-host-exit"

type hostExitRow struct {
	SchemaVersion uint32                     `json:"schema_version"`
	Identity      supervisor.ProcessIdentity `json:"identity"`
	Tasks         []hostproto.TaskKey        `json:"tasks"`
	Complete      bool                       `json:"complete"`
}

// hostExitLocked returns a copy of the exit summary of spawnID, if any.
func (m *Manager) hostExitLocked(spawnID string) (hostExitRow, bool) {
	batch, ok := m.hostExits[spawnID]
	batch.Tasks = slices.Clone(batch.Tasks)
	return batch, ok
}

// putHostExitLocked stores a copy of batch as its Host's exit summary.
func (m *Manager) putHostExitLocked(batch hostExitRow) {
	if m.hostExits == nil {
		m.hostExits = make(map[string]hostExitRow)
	}
	batch.Tasks = slices.Clone(batch.Tasks)
	m.hostExits[batch.Identity.SpawnID] = batch
}

func taskRowFrom(task *taskRecord) taskRow {
	return taskRow{
		SchemaVersion: diag.RecordSchema, Key: task.Key, SandboxID: task.SandboxID, BundleDir: task.BundleDir,
		SandboxIncarnation: task.SandboxIncarnation,
		BundleIdentity:     cloneBundleIdentity(task.BundleIdentity), AnnotationFamily: task.AnnotationFamily,
		TaskKind: task.Kind, BundleDigest: task.BundleDigest, CodeHash: task.CodeHash, Fingerprint: task.Fingerprint,
		SharingGroup: task.Group, HeapBytes: task.HeapBytes, Stdout: task.Stdout, Stderr: task.Stderr, Terminal: task.Terminal,
		State: task.State, Front: task.Front, Host: task.Host, WorkerID: task.WorkerID, WorkerAssigned: task.WorkerAssigned, DestroyAck: task.DestroyAck, Exit: task.Exit,
		PrepareIssued: task.PrepareIssued, PrepareReleased: task.PrepareReleased,
		InitializeIssued: task.InitializeIssued, InitializeCompleted: task.InitializeCompleted,
		StopSignal: task.StopSignal, StopTermRequested: task.StopTermRequested, HostWorkerCount: task.HostWorkerCount, Aborted: task.Aborted,
		Finalized: task.Finalized, FrontReleased: task.FrontReleased, FrontAbortDisposition: task.FrontAbortDisposition,
		InvokeHighWater: task.InvokeHighWater,
		LastInvokeID:    task.LastInvokeID, InvokeStatus: task.InvokeStatus, InvokeCorrelations: append([]invokeCorrelation(nil), task.InvokeCorrelations...), Reservation: task.Reservation,
		CreatedAt: task.CreatedAt, UpdatedAt: task.UpdatedAt,
	}
}

func sequenceDigest(owner string, sequence uint64) string {
	data := []byte(owner + "\x00" + strconv.FormatUint(sequence, 10))
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}
