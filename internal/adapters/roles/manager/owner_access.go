package manager

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/runv8/runv8/internal/adapters/bootstrap/launchsvc"
	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	podcgroup "github.com/runv8/runv8/internal/adapters/linux/cgroup"
	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	bundle "github.com/runv8/runv8/internal/adapters/oci"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"github.com/runv8/runv8/internal/node/domain/access"
	"github.com/runv8/runv8/internal/node/state"
)

type ownerContextKey struct{}

type ownerCapability struct {
	createDeadline time.Time // Protected by Manager.mu; zero for legacy owners.
	manager        *Manager
	session        string
	bootID         string
	sandbox        string
	process        rolerun.Identity
	lease          OwnerLease
	heldAll        func([]api.TaskKey) bool // TaskServiceIdentity.HeldAll; may be nil
	pod            *podcgroup.Target
	dedicated      bool
	// limits are the Pod's declared limits (its sandbox's annotations), a
	// dedicated Pod's memory limit cut down to whole pages
	// (dedicatedPodLimits); a dedicated Host runs with exactly these.
	limits  bundle.PodLimits
	netns   *os.File
	expired bool
	watcher ownerWatcher
}

type ownerSequence struct {
	session  string
	sequence uint64
}

func (m *Manager) registerOwner(ctx context.Context, sandboxID string, taskServiceIdentity TaskServiceIdentity, pod *podcgroup.Target, group string, byImage, dedicated bool, limits bundle.PodLimits, netns *os.File, netnsID podNamespaceIdentity) (Owner, error) {
	if m.deps.PodCgroups != nil && pod == nil {
		return Owner{}, ErrInvalidOwner
	}
	if ctx == nil || !fsguard.ValidID(sandboxID) || taskServiceIdentity.Lease == nil || taskServiceIdentity.Peer.PID <= 0 || taskServiceIdentity.Peer.StartTimeTicks == 0 {
		return Owner{}, ErrInvalidOwner
	}
	if !fsguard.ValidID(group) {
		return Owner{}, ErrInvalidOwner
	}
	if err := verifyPeer(taskServiceIdentity.Peer); err != nil {
		return Owner{}, fmt.Errorf("verify owner peer: %w", err)
	}
	if taskServiceIdentity.Process.Role != "" {
		// The TaskService registers during its own start, as the run the
		// runner is running for this sandbox.
		if err := taskServiceIdentity.Process.Validate(); err != nil || taskServiceIdentity.Process.Role != rolerun.RoleTaskService || taskServiceIdentity.Process.SubjectID != sandboxID ||
			taskServiceIdentity.Process.ManagerBootID != m.bootID || m.deps.Runs.Live(taskServiceIdentity.Process) != nil {
			return Owner{}, ErrInvalidOwner
		}
	}
	if leaseDone(taskServiceIdentity.Lease) {
		return Owner{}, ErrOwnerLeaseExpired
	}
	session, err := fsguard.RandomID()
	if err != nil {
		return Owner{}, err
	}
	if pod != nil {
		copy := *pod
		copy.Identity.Handle = append([]byte(nil), pod.Identity.Handle...)
		pod = &copy
	}
	var ownerNetNS *os.File
	if dedicated {
		if pod == nil {
			return Owner{}, ErrInvalidOwner
		}
		ownerNetNS, err = duplicatePodNetworkNamespace(netns)
		if err != nil {
			return Owner{}, err
		}
		// The Front opens the bundle's own path and checks it against the
		// namespace this owner keeps open: it is never told a descriptor number.
		pod.NetworkNSDevice, pod.NetworkNSInode = netnsID.device, netnsID.inode
	}
	registered := false
	defer func() {
		if !registered && ownerNetNS != nil {
			_ = ownerNetNS.Close()
		}
	}()
	capability := &ownerCapability{manager: m, session: session, bootID: m.bootID, sandbox: sandboxID, process: taskServiceIdentity.Process, lease: taskServiceIdentity.Lease, heldAll: taskServiceIdentity.HeldAll, pod: pod, dedicated: dedicated, limits: limits, netns: ownerNetNS}
	row := &ownerRow{
		SchemaVersion: diag.RecordSchema, Session: session, BootID: m.bootID, SandboxID: sandboxID,
		PeerUID: taskServiceIdentity.Peer.UID, PeerPID: taskServiceIdentity.Peer.PID, PeerStartTimeTicks: taskServiceIdentity.Peer.StartTimeTicks,
	}
	worker, ok := m.reserveManagerWorker()
	if !ok {
		return Owner{}, ErrManagerNotReady
	}
	defer worker.release()
	m.mu.Lock()
	if !m.ready || m.poisoned {
		m.mu.Unlock()
		return Owner{}, ErrManagerNotReady
	}
	if lifetime := m.sandboxLifetimes[sandboxID]; m.sandboxRetirements[sandboxID].SandboxID != "" || lifetime != nil && (lifetime.row.Retiring || lifetime.row.OwnerSession != "") {
		m.mu.Unlock()
		return Owner{}, ErrUnknownTask
	}
	if existing := m.activeOwnerLocked(sandboxID); existing != nil {
		m.mu.Unlock()
		return Owner{}, ErrAlreadyExists
	}
	if assigned := m.assignedGroup(sandboxID); assigned != "" && assigned != group {
		m.mu.Unlock()
		return Owner{}, supervisor.ErrIdentityMismatch
	}
	if group != sandboxID {
		m.assignGroup(sandboxID, group)
		row.Group = group
	}
	if byImage {
		m.noteByImage(sandboxID)
	}
	capability.watcher = newOwnerWatcher(m.lifecycleContext())
	m.owners[session] = capability
	m.ownerRows[session] = row
	m.taskServices[sandboxID] = taskServiceIdentity.Process
	m.observeSandboxLocked(sandboxID, group)
	registered = true
	m.mu.Unlock()
	worker.start(func() { m.watchOwnerLease(capability) })
	return Owner{Session: session, BootID: m.bootID, SandboxID: sandboxID, cap: capability}, nil
}

func (m *Manager) contextWithOwnerLease(parent context.Context, owner *ownerCapability) (context.Context, context.CancelFunc, *managerWorkerTicket, error) {
	ctx, cancel := context.WithCancel(parent)
	if owner == nil || owner.lease == nil {
		cancel()
		return ctx, cancel, nil, nil
	}
	ticket, ok := m.reserveManagerWorker()
	if !ok {
		cancel()
		return ctx, cancel, nil, ErrManagerNotReady
	}
	if !ticket.start(func() {
		select {
		case <-owner.lease.Done():
			cancel()
		case <-ctx.Done():
		case <-m.lifecycleCtx.Done():
			cancel()
		}
	}) {
		ticket.release()
		cancel()
		return ctx, cancel, nil, ErrManagerNotReady
	}
	return ctx, cancel, ticket, nil
}

func (m *Manager) validateRetainedOwnerLocked(ctx context.Context, retained *ownerCapability) error {
	if ctx == nil || retained == nil {
		return ErrInvalidOwner
	}
	current, err := m.authorizeLocked(ctx)
	if err != nil {
		return err
	}
	if current != retained {
		return ErrInvalidOwner
	}
	return ctx.Err()
}

func (m *Manager) authorize(ctx context.Context) (*ownerCapability, error) {
	if ctx == nil {
		return nil, ErrInvalidOwner
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.authorizeLocked(ctx)
}

func (m *Manager) authorizeLocked(ctx context.Context) (*ownerCapability, error) {
	if !m.ready || m.poisoned {
		return nil, ErrManagerNotReady
	}
	if value := ctx.Value(ownerContextKey{}); value != nil {
		capability, ok := value.(*ownerCapability)
		if !ok || capability == nil || capability.manager != m || m.owners[capability.session] != capability {
			return nil, ErrInvalidOwner
		}
		if state.ObserveOwnerExpiry(&capability.expired, func() bool { return leaseDone(capability.lease) }) {
			return nil, ErrOwnerLeaseExpired
		}
		return capability, nil
	}
	return nil, ErrInvalidOwner
}

func (m *Manager) authorizeKeyLocked(ctx context.Context, key hostproto.TaskKey) (*taskRecord, *ownerCapability, error) {
	if err := key.Validate(); err != nil {
		return nil, nil, ErrUnknownTask
	}
	owner, err := m.authorizeLocked(ctx)
	if err != nil {
		return nil, owner, err
	}
	task := m.tasks[key]
	if task == nil {
		if _, ok := m.tombstones[key]; ok {
			return nil, owner, ErrTaskFinalized
		}
		return nil, owner, ErrUnknownTask
	}
	if task.Finalized {
		return nil, owner, ErrTaskFinalized
	}
	scope := access.OwnerScope{SandboxID: owner.sandbox, Session: owner.session, BootID: owner.bootID}
	if !scope.OwnsTask(task.SandboxID, key.Generation.OwnerSession, key.Generation.BootID) {
		return nil, owner, ErrInvalidOwner
	}
	return task, owner, nil
}

func (m *Manager) finalizedHighWaterLocked(owner *ownerRow) (uint64, error) {
	if owner == nil {
		return 0, ErrManagerNotReady
	}
	candidate := owner.LastCreateSequence
	for key, task := range m.byOwnerSequence {
		if key.session != owner.Session || task.Finalized {
			continue
		}
		if key.sequence <= owner.FinalizedHighWater {
			return owner.FinalizedHighWater, ErrCorrupt
		}
		if key.sequence <= candidate {
			candidate = key.sequence - 1
		}
	}
	if candidate < owner.FinalizedHighWater {
		return owner.FinalizedHighWater, ErrCorrupt
	}
	return candidate, nil
}

func (m *Manager) activeOwnerLocked(sandbox string) *ownerCapability {
	for _, owner := range m.owners {
		if owner.sandbox == sandbox && !owner.expired && !leaseDone(owner.lease) {
			return owner
		}
	}
	return nil
}

func (m *Manager) watchOwnerLease(owner *ownerCapability) {
	defer owner.watcher.finish()
	watchCtx := owner.watcher.context(m)
	select {
	case <-owner.lease.Done():
	case <-watchCtx.Done():
		return
	}
	m.mu.Lock()
	if watchCtx.Err() != nil || m.poisoned {
		m.mu.Unlock()
		return
	}
	// The task-service-loss fence holds same-group admission until terminal
	// evidence is available for the lost owner's tasks.
	state.ExpireWatchedOwner(m.owners[owner.session] == owner, &owner.expired,
		func() bool { return m.sandboxSettledLocked(owner.sandbox) },
		func() { m.fenceSandboxLocked(owner.sandbox) },
		func() {
			if row := m.ownerRows[owner.session]; row != nil {
				row.Expired = true
			}
		},
	)
	lifetime, process := m.sandboxLifetimes[owner.sandbox], owner.process
	m.mu.Unlock()
	if lifetime != nil && process.Role == rolerun.RoleTaskService && process.Validate() == nil && m.awaitTaskServiceRetirement(watchCtx, owner.sandbox, process, lifetime) {
		m.finishLostOwner(owner, lifetime, process)
	}
}

func leaseDone(lease OwnerLease) bool {
	if lease == nil || lease.Done() == nil {
		return true
	}
	select {
	case <-lease.Done():
		return true
	default:
		return false
	}
}

func verifyPeer(peer launchsvc.PeerIdentity) error {
	if peer.PID <= 0 || peer.StartTimeTicks == 0 || peer.UID != uint32(os.Geteuid()) {
		return ErrInvalidOwner
	}
	start, uid, err := launchsvc.ProcessIdentityFromProc(peer.PID)
	if err != nil || start != peer.StartTimeTicks || uid != peer.UID {
		return ErrInvalidOwner
	}
	return nil
}
