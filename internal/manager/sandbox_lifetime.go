package manager

import (
	"github.com/runv8/runv8/internal/diag"
	"github.com/runv8/runv8/internal/fsguard"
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
}

// The incarnation high water outlives every sandbox; exhausting it closes this
// writer.
func (m *Manager) ensureSandboxIncarnationLocked(sandbox, family string) (uint64, error) {
	if m.poisoned {
		return 0, ErrManagerNotReady
	}
	if !fsguard.ValidID(sandbox) || family != "crio" && family != "containerd" {
		return 0, ErrFailedPrecondition
	}
	if m.sandboxRetirements[sandbox].SandboxID != "" {
		return 0, ErrFailedPrecondition
	}
	if prior := m.sandboxLifetimes[sandbox]; prior != nil {
		if prior.row.Retiring || prior.row.AnnotationFamily != family {
			return 0, ErrFailedPrecondition
		}
		return prior.row.Incarnation, nil
	}
	if m.sandboxHighWater == math.MaxUint64 {
		m.poisonLocked("resource_exhausted", "reserve", ErrResourceExhausted)
		return 0, ErrResourceExhausted
	}
	next := m.sandboxHighWater + 1
	m.sandboxHighWater = next
	now := time.Now().UTC()
	row := sandboxRow{SchemaVersion: diag.RecordSchema, SandboxID: sandbox, Incarnation: next, AnnotationFamily: family, LastAdapterStart: now}
	if m.sandboxLifetimes == nil {
		m.sandboxLifetimes = make(map[string]*sandboxLifetime)
	}
	m.sandboxLifetimes[sandbox] = &sandboxLifetime{row: row, changed: make(chan struct{})}
	return next, nil
}
