package manager

import (
	"context"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
	"sync"

	"github.com/runv8/runv8/internal/adapters/task/api"
)

type taskServiceContactKey struct {
	session, connection string
}
type taskServiceContact struct {
	sandbox     string
	incarnation uint64 // zero only for the normal task service before its first Create
	owner       *ownerCapability
	process     rolerun.Identity
	connected   bool
	pending     map[uint32]struct{}
}

func validTaskServiceContactRequest(request api.TaskServiceContactRequest) bool {
	if len(request.ConnectionID) != 32 {
		return false
	}
	for _, b := range request.ConnectionID {
		if b < '0' || b > '9' {
			if b < 'a' || b > 'f' {
				return false
			}
		}
	}
	switch request.Phase {
	case "connect", "disconnect":
		return request.StreamID == 0
	case "request", "response":
		return request.StreamID != 0
	default:
		return false
	}
}

// Draining an already accepted stream is allowed after its owner's expiry.
// This deliberately does not relax authorizeLocked for any other operation.
func (m *Manager) taskContactCapabilityLocked(ctx context.Context, drain bool) (*ownerCapability, error) {
	if !drain {
		return m.authorizeLocked(ctx)
	}
	if owner, ok := ctx.Value(ownerContextKey{}).(*ownerCapability); ok && owner != nil && owner.manager == m && m.owners[owner.session] == owner {
		return owner, nil
	}
	return nil, ErrInvalidOwner
}

// Clearing the final pending stream may make the sandbox eligible for
// retirement. Keep its Manager RPC acknowledgement alive through the actual
// response write, just as DeleteDead keeps its own response lease.
func (m *Manager) retainTaskServiceContactReply(ctx context.Context) func() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ctx == nil || ctx.Err() != nil || !m.ready || m.poisoned {
		return func() {}
	}
	owner, err := m.taskContactCapabilityLocked(ctx, true)
	if err != nil {
		return func() {}
	}
	sandbox := owner.sandbox
	if m.sandboxRetirements[sandbox].SandboxID != "" {
		return func() {}
	}
	lifetime := m.sandboxLifetimes[sandbox]
	if lifetime == nil {
		// Without a lifetime, a sandbox whose wait for its first Create is over
		// is retired as an orphan, once its requests have been answered.
		return func() {
			m.mu.Lock()
			server := m.retirementIPC
			due := m.sandboxLifetimes[sandbox] == nil && owner.createWaitOverLocked()
			m.mu.Unlock()
			if due && server != nil {
				server.beginOrphanSandboxRetirement(sandbox)
			}
		}
	}
	lifetime.accepted++
	return sync.OnceFunc(func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		lifetime.accepted--
		m.signalSandboxLocked(lifetime)
		m.scheduleFinalSandboxRetirementLocked(sandbox)
	})
}

func (m *Manager) TaskServiceContact(ctx context.Context, request api.TaskServiceContactRequest) error {
	if ctx == nil {
		return ErrInvalidOwner
	}
	if !validTaskServiceContactRequest(request) {
		return ErrInvalidConfig
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !m.ready || m.poisoned {
		return ErrManagerNotReady
	}
	drain := request.Phase == "response" || request.Phase == "disconnect"
	owner, err := m.taskContactCapabilityLocked(ctx, drain)
	if err != nil {
		return err
	}
	sandbox := owner.sandbox
	key := taskServiceContactKey{session: owner.session, connection: request.ConnectionID}
	lifetime := m.sandboxLifetimes[sandbox]
	if !drain && m.sandboxRetirements[sandbox].SandboxID != "" {
		return ErrUnknownTask
	}
	if !drain && lifetime != nil && (lifetime.row.Retiring || lifetime.row.OwnerSession != "" && lifetime.row.OwnerSession != owner.session) {
		return ErrFailedPrecondition
	}
	contact := m.taskServiceContacts[key]
	if request.Phase == "connect" {
		if contact != nil {
			return ErrFailedPrecondition
		}
		if m.taskServiceContacts == nil {
			m.taskServiceContacts = make(map[taskServiceContactKey]*taskServiceContact)
		}
		contact = &taskServiceContact{sandbox: sandbox, owner: owner, process: owner.process, connected: true, pending: make(map[uint32]struct{})}
		if lifetime != nil {
			contact.incarnation = lifetime.row.Incarnation
		}
		m.taskServiceContacts[key] = contact
	} else {
		if contact == nil {
			if request.Phase == "disconnect" {
				return nil
			} // uncertain connect/close retry
			return ErrFailedPrecondition
		}
		if contact.owner != owner || contact.sandbox != sandbox {
			return ErrInvalidOwner
		}
		switch request.Phase {
		case "request":
			if lifetime == nil && contact.incarnation != 0 {
				return ErrUnknownTask
			}
			if !contact.connected {
				return ErrFailedPrecondition
			}
			if _, exists := contact.pending[request.StreamID]; exists {
				return ErrFailedPrecondition
			}
			if lifetime != nil {
				if contact.incarnation != lifetime.row.Incarnation {
					return ErrFailedPrecondition
				}
			}
			contact.pending[request.StreamID] = struct{}{}
		case "response":
			if _, exists := contact.pending[request.StreamID]; !exists {
				return ErrFailedPrecondition
			}
			delete(contact.pending, request.StreamID)
		case "disconnect":
			// The task service closes the CRI transport before reporting this. Pending
			// calls have ended with an error, rather than an invented response.
			delete(m.taskServiceContacts, key)
		}
	}
	if lifetime != nil {
		m.signalSandboxLocked(lifetime)
	}
	return nil
}

func (m *Manager) bindTaskServiceContactsLocked(sandbox string, lifetime *sandboxLifetime) {
	for key, contact := range m.taskServiceContacts {
		if contact.sandbox == sandbox && key.session == lifetime.row.OwnerSession && contact.incarnation == 0 {
			contact.incarnation = lifetime.row.Incarnation
		}
	}
}

// taskServiceReplyPendingLocked reports a request of the owner's task service
// which has not been answered, on any of its connections.
func (m *Manager) taskServiceReplyPendingLocked(owner *ownerCapability) bool {
	for _, contact := range m.taskServiceContacts {
		if contact.owner == owner && len(contact.pending) != 0 {
			return true
		}
	}
	return false
}

func (m *Manager) taskServiceActivityLocked(sandbox string, lifetime *sandboxLifetime) (pending uint64) {
	if lifetime == nil {
		return 0
	}
	for _, contact := range m.taskServiceContacts {
		if contact.sandbox != sandbox || contact.incarnation != lifetime.row.Incarnation {
			continue
		}
		pending += uint64(len(contact.pending))
	}
	return pending
}

// Losing the Manager RPC is not proof that CRI responses were flushed or
// their socket closed. Keep pending response leases until disconnect or the
// exact TaskService run's ended evidence. Only live-client status is revoked
// here.
func (m *Manager) taskServiceManagerDisconnected(session string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for key, contact := range m.taskServiceContacts {
		if key.session != session {
			continue
		}
		contact.connected = false
		if len(contact.pending) == 0 {
			delete(m.taskServiceContacts, key)
		}
		if lifetime := m.sandboxLifetimes[contact.sandbox]; lifetime != nil {
			m.signalSandboxLocked(lifetime)
		}
	}
}

func (m *Manager) retireTaskServiceContacts(identity rolerun.Identity, proof rolerun.Ended) error {
	if identity.Role != rolerun.RoleTaskService || !proof.Matches(identity) {
		return ErrFailedPrecondition
	}
	m.clearTaskServiceContactsForProcess(identity)
	return nil
}

func (m *Manager) clearTaskServiceContactsForProcess(identity rolerun.Identity) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for key, contact := range m.taskServiceContacts {
		if contact.process != identity {
			continue
		}
		delete(m.taskServiceContacts, key)
		if lifetime := m.sandboxLifetimes[contact.sandbox]; lifetime != nil {
			m.signalSandboxLocked(lifetime)
		}
	}
}
