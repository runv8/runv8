package usecase

import "github.com/runv8/runv8/internal/placement/domain"

// ReceiveDecision checks the supplied group and accepts the decision as-is.
// The Gateway does not apply its own policy to a placement decision.
func ReceiveDecision(placed *domain.Decision, validGroup func(string) bool) (domain.Decision, bool) {
	if placed == nil || !validGroup(placed.Group) {
		return domain.Decision{}, false
	}
	return *placed, true
}

// DecideForReservation uses a stored decision when the sandbox is already
// reserved. The caller holds its reservation lock through any new registration.
func DecideForReservation(stored func() (domain.Decision, bool), decide func() (domain.Decision, error)) (domain.Decision, error) {
	if decision, exists := stored(); exists {
		return decision, nil
	}
	return decide()
}
