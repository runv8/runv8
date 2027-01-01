package manager

import (
	"context"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
)

// The bootstrap/retirement caller excludes new sandbox producers. Every
// TaskService run of the sandbox the runner still holds, across the sandbox's
// incarnations, is the writer census until final sandbox retirement forgets
// it: each must have ended. Never stop an additional writer to pass this gate.
func (m *Manager) requireTaskServiceSocketWritersExited(ctx context.Context, sandbox string, expected *rolerun.Ended) error {
	if ctx == nil || !fsguard.ValidID(sandbox) {
		return ErrFailedPrecondition
	}
	if expected != nil && (expected.Identity().Role != rolerun.RoleTaskService || expected.Identity().SubjectID != sandbox || !expected.Matches(expected.Identity())) {
		return fsguard.Refusal(ErrUncertainCleanup, "owner_unproven")
	}
	expectedSeen := expected == nil
	for _, run := range m.deps.Runs.Runs(rolerun.RoleTaskService, sandbox) {
		expectedSeen = expectedSeen || run.Identity == expected.Identity()
		if !run.Ended {
			return fsguard.Refusal(ErrUncertainCleanup, "owner_unproven")
		}
	}
	if !expectedSeen {
		return fsguard.Refusal(ErrUncertainCleanup, "owner_unproven")
	}
	return ctx.Err()
}
