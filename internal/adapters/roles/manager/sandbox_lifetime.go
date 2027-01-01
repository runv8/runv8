package manager

import (
	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/task/criruntime"
	"math"
	"time"
)

const (
	managerSandboxKind        = "manager-sandbox"
	managerSandboxCounterKind = "manager-sandbox-counter"
)

// sandboxCounterRow is the dump's shape of m.sandboxHighWater.
type sandboxCounterRow struct {
	SchemaVersion uint32 `json:"schema_version"`
	HighWater     uint64 `json:"high_water"`
}

type sandboxRow struct {
	SchemaVersion     uint32    `json:"schema_version"`
	SandboxID         string    `json:"sandbox_id"`
	Incarnation       uint64    `json:"incarnation"`
	AnnotationFamily  string    `json:"annotation_family"`
	OwnerSession      string    `json:"owner_session,omitempty"`
	TaskServiceLostAt time.Time `json:"task_service_lost_at,omitempty"`
	LastCRIContact    time.Time `json:"last_cri_contact,omitempty"`
	LastAdapterStart  time.Time `json:"last_adapter_start"`
	Retiring          bool      `json:"retiring"`
	Abandoned         bool      `json:"abandoned,omitempty"`
}

type sandboxLifetime struct {
	row           sandboxRow
	changed       chan struct{}
	accepted      uint64
	workerRunning bool
	// infraGone: the sandbox's infra task has been deleted or finalized, or its
	// Delete recorded. Such a lifetime takes no further Create, of the infra task
	// or of an app: the Front's HTTP socket is taken only once and the task's
	// Delete has one saved answer, so a second infra task could use neither. A
	// container runtime makes a failed sandbox again under a new ID. It is never
	// cleared.
	infraGone bool
	// keptIDs: the IDs of the apps that a delete launcher's Delete ended alone.
	// containerd's work for the connection it gave up can still come after a new
	// task of such an ID, and knows the ID alone, so the lifetime takes no
	// further Create of it. It is never cleared.
	keptIDs map[string]bool
}

func (lifetime *sandboxLifetime) keepID(taskID string) {
	if lifetime.keptIDs == nil {
		lifetime.keptIDs = make(map[string]bool)
	}
	lifetime.keptIDs[taskID] = true
}

// idKeptLocked reports that the sandbox's current lifetime keeps taskID.
func (m *Manager) idKeptLocked(sandbox, taskID string) bool {
	lifetime := m.sandboxLifetimes[sandbox]
	return lifetime != nil && lifetime.keptIDs[taskID]
}

// noteInfraGoneLocked sets infraGone on the sandbox's lifetime, if that is still
// the incarnation the infra task was made in.
func (m *Manager) noteInfraGoneLocked(sandbox string, incarnation uint64) {
	if lifetime := m.sandboxLifetimes[sandbox]; lifetime != nil && lifetime.row.Incarnation == incarnation {
		lifetime.infraGone = true
	}
}

// infraGoneLocked reports infraGone of the sandbox's current lifetime.
func (m *Manager) infraGoneLocked(sandbox string) bool {
	lifetime := m.sandboxLifetimes[sandbox]
	return lifetime != nil && lifetime.infraGone
}

// sandboxForCreateLocked answers the lifetime a Create of sandbox with this
// family is recorded in: the present one, or the one it would make. Nothing is
// recorded and no incarnation is spent until recordSandboxLocked, in the same
// hold: a Create which is refused meanwhile leaves no sandbox behind. The
// incarnation high water outlives every sandbox; exhausting it closes this
// writer.
func (m *Manager) sandboxForCreateLocked(sandbox, family string) (*sandboxLifetime, error) {
	if m.poisoned {
		return nil, ErrManagerNotReady
	}
	if !fsguard.ValidID(sandbox) || !criruntime.Known(family) {
		return nil, ErrFailedPrecondition
	}
	if m.sandboxRetirements[sandbox].SandboxID != "" {
		return nil, ErrFailedPrecondition
	}
	if prior := m.sandboxLifetimes[sandbox]; prior != nil {
		if prior.row.Retiring || prior.row.AnnotationFamily != family {
			return nil, ErrFailedPrecondition
		}
		return prior, nil
	}
	if m.sandboxHighWater == math.MaxUint64 {
		m.poisonLocked("resource_exhausted", "reserve", ErrResourceExhausted)
		return nil, ErrResourceExhausted
	}
	now := time.Now().UTC()
	row := sandboxRow{SchemaVersion: diag.RecordSchema, SandboxID: sandbox, Incarnation: m.sandboxHighWater + 1, AnnotationFamily: family, LastAdapterStart: now}
	return &sandboxLifetime{row: row, changed: make(chan struct{})}, nil
}

// recordSandboxLocked records the lifetime sandboxForCreateLocked answered, if it
// is a new one, for the owner session; a present one is that session's already.
func (m *Manager) recordSandboxLocked(lifetime *sandboxLifetime, session string) {
	sandbox := lifetime.row.SandboxID
	if m.sandboxLifetimes[sandbox] == lifetime {
		return
	}
	m.sandboxHighWater = lifetime.row.Incarnation
	m.sandboxLifetimes[sandbox] = lifetime
	lifetime.row.OwnerSession = session
	m.bindTaskServiceContactsLocked(sandbox, lifetime)
}
