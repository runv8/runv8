package usecase

import "errors"

// ReclaimOperations accesses the old assignment under the two locks and checks
// that its Gateway has stopped before removing any remaining resources.
type ReclaimOperations[SandboxLock, PublicationLock any] struct {
	AcquireSandbox     func() (SandboxLock, error)
	CloseSandbox       func(SandboxLock)
	AcquirePublication func() (PublicationLock, error)
	ClosePublication   func(PublicationLock)
	Unchanged          func() bool
	ResourcesAbsent    func() bool
	ConfirmGatewayEnd  func() error
	CheckContext       func() error
	RemoveResources    func(SandboxLock, PublicationLock) error
	RemoveAssignment   func(SandboxLock, PublicationLock) error
}

// ReclaimAssignment returns the held sandbox lock only after the old
// assignment has been removed. The caller may use it to place the sandbox again.
func ReclaimAssignment[SandboxLock, PublicationLock any](ops ReclaimOperations[SandboxLock, PublicationLock]) (SandboxLock, error) {
	var zero SandboxLock
	lock, err := ops.AcquireSandbox()
	if err != nil {
		return zero, err
	}
	keep := false
	defer func() {
		if !keep {
			ops.CloseSandbox(lock)
		}
	}()
	publication, err := ops.AcquirePublication()
	if err != nil {
		return zero, err
	}
	defer ops.ClosePublication(publication)
	if !ops.Unchanged() {
		return zero, errors.New("old sandbox assignment changed")
	}
	if !ops.ResourcesAbsent() {
		if err := ops.ConfirmGatewayEnd(); err != nil {
			return zero, err
		}
		if err := ops.CheckContext(); err != nil {
			return zero, err
		}
		if err := ops.RemoveResources(lock, publication); err != nil {
			return zero, err
		}
		if !ops.ResourcesAbsent() {
			return zero, errors.New("old sandbox resources remain")
		}
	}
	if err := ops.CheckContext(); err != nil {
		return zero, err
	}
	if err := ops.RemoveAssignment(lock, publication); err != nil {
		return zero, err
	}
	keep = true
	return lock, nil
}
