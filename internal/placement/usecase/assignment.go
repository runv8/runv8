// Package usecase coordinates sandbox assignment and handoff.
package usecase

import (
	"errors"

	"github.com/runv8/runv8/internal/placement/domain"
)

// ErrAssignmentUnavailable means there is no assignment ready to use.
var ErrAssignmentUnavailable = errors.New("sandbox assignment unavailable")

// AssignmentOperations uses opaque assignment, lock, and Gateway handles.
// Load reports absent only when the assignment is known to be missing.
// Transfer sets sent as soon as the Gateway may have received the activation.
type AssignmentOperations[Assignment, Lock, Gateway any] struct {
	Load                 func() (assignment Assignment, absent bool, err error)
	ExistingRoute        func() bool
	Reclaim              func(Assignment) (Lock, error)
	Acquire              func() (lock Lock, contended bool, err error)
	SandboxDirectoryGone func() bool
	ReleaseUnassigned    func(Lock)
	Close                func(Lock)
	Decide               func() (domain.Decision, string, error)
	SelectGateway        func(string) (Gateway, error)
	Transfer             func(Gateway, domain.Decision, Lock, *bool) error
}

// EnsureAssignment reuses a reachable assignment or places a sandbox once it
// holds the sandbox lock. A container of the sandbox can only reuse a route.
func EnsureAssignment[Assignment, Lock, Gateway any](sandbox, hasGatewayIdentity bool, ops AssignmentOperations[Assignment, Lock, Gateway]) error {
	assignment, absent, err := ops.Load()
	if err != nil {
		return ErrAssignmentUnavailable
	}
	var lock Lock
	if !absent {
		if ops.ExistingRoute() {
			return nil
		}
		if hasGatewayIdentity || !sandbox {
			return ErrAssignmentUnavailable
		}
		lock, err = ops.Reclaim(assignment)
		if err != nil {
			return ErrAssignmentUnavailable
		}
	} else {
		if !sandbox {
			// A concurrent placement may have created the route since Load.
			if ops.ExistingRoute() {
				return nil
			}
			return ErrAssignmentUnavailable
		}
		var contended bool
		lock, contended, err = ops.Acquire()
		if err != nil {
			if contended && ops.ExistingRoute() {
				return nil
			}
			return ErrAssignmentUnavailable
		}
		if _, absent, err := ops.Load(); err != nil || !absent || !ops.SandboxDirectoryGone() {
			ops.ReleaseUnassigned(lock)
			ops.Close(lock)
			return ErrAssignmentUnavailable
		}
	}

	// Once the Gateway may have received the assignment, it can own the lock
	// even if the acknowledgement is lost. Close only our own reference.
	sent := false
	defer func() {
		if !sent {
			ops.ReleaseUnassigned(lock)
		}
		ops.Close(lock)
	}()
	decision, instance, err := ops.Decide()
	if err != nil {
		return err
	}
	gateway, err := ops.SelectGateway(instance)
	if err != nil {
		return ErrAssignmentUnavailable
	}
	if err := ops.Transfer(gateway, decision, lock, &sent); err != nil {
		return ErrAssignmentUnavailable
	}
	return nil
}
