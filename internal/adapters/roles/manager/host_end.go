package manager

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sort"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostpool"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/node/domain/hosts"
)

// The end of a Host incarnation has one owner.
//
// An incarnation is a spawn ("spawn:" + SpawnID) or, for a failed start that
// made no spawn, the note of its socket directory ("note:" + HostID). Its
// record, hostLife, lives in m.hostLives under m.mu from the Create that
// receives it from the pool until nothing names it any more. Its state only
// moves forward:
//
//   - live: made by the Create that receives the incarnation, a READY Host
//     or a retained failed start (receiveHostLocked), while the pool still
//     holds it. A READY Host's event pump starts at its first receipt
//     (startHostEventPump) and reports a transport failure from then on.
//   - ending: requestHostEndLocked, for an idle Host (hostUsersLocked found
//     no user, at a Create's end or at sandbox retirement) or a doubt (any
//     reader of evidence). The reason only rises, idle to doubt. The same
//     hold closes the Host's call gate, one way, and the groups that name the
//     incarnation, and starts its worker.
//   - gone: only the worker, under hostExit then m.mu, once the exit is
//     proven, the tasks bound to the Host settled by it, the exit
//     acknowledged and the pool entry released. The groups closed for it then
//     reopen by the reopen rule.
//   - dropped: dropHostLifeIfUnnamedLocked, called by whoever removes a name,
//     once it is cleaned (below) and no task, exit batch, RSS observer
//     registration, pool entry or pending receipt names it.
//
// After gone the worker removes what the Host left of its sockets and its
// directory, holding neither hostExit nor m.mu: what cannot be removed keeps
// no group closed and no other Host's end waiting. The record is cleaned
// (hostCleanedLocked) once that is done. Until then it stays, a sandbox
// retirement that waits for the Host goes on waiting, and whether the unused
// receipt is to be forgotten is not decided.
//
// The worker keeps its checkpoints in the record, so a failed step is retried
// from where it stopped, from 1 s doubling to 30 s, with host.exit_failed
// logged when the failure changes. Failing to end a Host never poisons the
// Manager; a step that reads records contradicting each other does. When the
// Manager's lifetime ends first, the next start's recovery fences the Host.

type hostLifeState uint8

const (
	hostLive hostLifeState = iota + 1
	hostEnding
	hostGone
)

type hostEndReason uint8

const (
	hostEndIdle hostEndReason = iota + 1
	hostEndDoubt
)

// hostEndStep is a checkpoint of the worker, in order.
type hostEndStep uint8

const (
	hostStepFenceSent hostEndStep = iota + 1
	hostStepExitProven
	hostStepBatchDecided
	hostStepAcked
	hostStepReleased
	hostStepGone
	hostStepSocketsCleaned
	hostStepReceiptForgotten
)

// hostEndStepNames name the checkpoints; host.exit_failed's stage is the
// checkpoint the failed step was to reach. batch_decided is no_batch when the
// end needed no exit batch.
var hostEndStepNames = map[hostEndStep]string{
	hostStepFenceSent: "fence_sent", hostStepExitProven: "exit_proven", hostStepBatchDecided: "batch_decided",
	hostStepAcked: "acked", hostStepReleased: "released", hostStepGone: "gone",
	hostStepSocketsCleaned: "sockets_cleaned", hostStepReceiptForgotten: "receipt_forgotten",
}

const (
	hostEndRetryFirst = time.Second
	hostEndRetryMax   = 30 * time.Second
)

// hostEndDrainTimeout bounds an idle end's wait for the calls in flight.
var hostEndDrainTimeout = supervisor.MaxCleanupTimeout

type hostLife struct {
	key string
	// identity is complete once known, holds only the SpawnID for a spawn
	// that committed no process, and is empty for a note.
	identity supervisor.ProcessIdentity
	hostID   string           // the socket directory's note of a failed start
	group    string           // the group whose pool entry it is
	backend  hostpool.Backend // nil for a failed start
	state    hostLifeState
	reason   hostEndReason
	cause    string          // the diag reason that began the end or raised it
	groups   map[string]bool // the groups closed for it
	step     hostEndStep     // the last checkpoint reached
	proof    supervisor.ProcessExitedEvidence
	process  bool // a process exit was proven (false: the start left no process)
	batch    bool // an exit batch was written at batch_decided
	receipt  bool // the unused receipt is still to be forgotten
	lost     bool // the event pump reported the Host lost
	fencing  bool // the fence step has begun
	worker   bool
	// callsOut counts the Manager's calls written to this life through
	// Backend.Call: taken in the hold that writes one, with the gate open,
	// and returned in the hold of its applier. callsReturned is closed and
	// replaced each time it falls; the end waits on it for zero before the
	// exit batch.
	callsOut      int
	callsReturned chan struct{}
	// lastFailure is the last failed step and error, logged on change.
	lastFailure string
	doubted     chan struct{} // closed when the reason becomes doubt
	done        chan struct{} // closed at gone
}

func hostSpawnKey(spawnID string) string { return "spawn:" + spawnID }
func hostNoteKey(hostID string) string   { return "note:" + hostID }

// stepName is the name of the last checkpoint reached, "" before the first.
func (l *hostLife) stepName() string {
	if l.step == hostStepBatchDecided && !l.batch {
		return "no_batch"
	}
	return hostEndStepNames[l.step]
}

// takeHostCallLocked counts one call written to life; the caller writes it
// in the same hold, with life live (its gate open).
func (m *Manager) takeHostCallLocked(life *hostLife) {
	life.callsOut++
}

// returnHostCallLocked is the applier's return of a call takeHostCallLocked
// counted.
func (m *Manager) returnHostCallLocked(life *hostLife) {
	if life.callsOut > 0 {
		life.callsOut--
	}
	if life.callsReturned != nil {
		close(life.callsReturned)
		life.callsReturned = nil
	}
}

// awaitHostCallsReturned waits, without m.mu, until every call counted in
// life has been applied. The caller has closed life's gate and its client,
// so the count only falls.
func (m *Manager) awaitHostCallsReturned(ctx context.Context, life *hostLife) error {
	for {
		m.mu.Lock()
		if life.callsOut == 0 {
			m.mu.Unlock()
			return nil
		}
		if life.callsReturned == nil {
			life.callsReturned = make(chan struct{})
		}
		returned := life.callsReturned
		m.mu.Unlock()
		select {
		case <-returned:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// hostLifeOfLocked returns the record of the spawn identity names, or nil.
func (m *Manager) hostLifeOfLocked(identity supervisor.ProcessIdentity) *hostLife {
	if identity.SpawnID == "" {
		return nil
	}
	return m.hostLives[hostSpawnKey(identity.SpawnID)]
}

// hostHeldLocked reports whether the pool still holds identity's spawn.
func (m *Manager) hostHeldLocked(identity supervisor.ProcessIdentity) bool {
	if identity.SpawnID == "" {
		return false
	}
	_, _, _, held := m.deps.Hosts.HostIncarnation(identity.SpawnID)
	return held
}

// hostGoneLocked reports whether identity's incarnation has ended.
func (m *Manager) hostGoneLocked(identity supervisor.ProcessIdentity) bool {
	life := m.hostLifeOfLocked(identity)
	return life != nil && life.state == hostGone
}

// receiveHostLocked makes, or finds, the record of the incarnation a Create
// received from the pool for group: a READY Host (backend set) or a retained
// failed start (backend nil). A start that made no spawn and no note left
// nothing behind and gets no record.
func (m *Manager) receiveHostLocked(group string, identity supervisor.ProcessIdentity, hostID string, backend hostpool.Backend) *hostLife {
	key := ""
	switch {
	case identity.SpawnID != "":
		key = hostSpawnKey(identity.SpawnID)
	case hostID != "":
		key = hostNoteKey(hostID)
	default:
		return nil
	}
	life := m.hostLives[key]
	if life == nil {
		life = &hostLife{key: key, identity: identity, hostID: hostID, group: group, backend: backend, state: hostLive,
			groups: make(map[string]bool), doubted: make(chan struct{}), done: make(chan struct{})}
		if m.hostLives == nil {
			m.hostLives = make(map[string]*hostLife)
		}
		m.hostLives[key] = life
		m.startHostRSSObserverLocked(life)
		return life
	}
	if life.identity.PID == 0 && identity.PID != 0 && life.step < hostStepExitProven {
		life.identity = identity
	}
	if life.hostID == "" {
		life.hostID = hostID
	}
	if life.backend == nil && backend != nil && life.state != hostGone {
		life.backend = backend
		if life.state != hostLive {
			backend.CallGate().Close()
		}
		m.startHostRSSObserverLocked(life)
	}
	return life
}

// adoptGroupHostLocked returns the record of group's published pool entry,
// making it when no Create received that entry (one cancelled while the pool
// started it). A retained failed start is a doubt from the moment it is known.
func (m *Manager) adoptGroupHostLocked(group string) *hostLife {
	if m.hostStartups[group] != nil {
		return nil
	}
	identity, hostID, backend, ok := m.deps.Hosts.GroupIncarnation(group)
	if !ok {
		return nil
	}
	life := m.receiveHostLocked(group, identity, hostID, backend)
	if life != nil && backend == nil {
		m.requestHostEndLocked(life, hostEndDoubt, "create_failed", group)
	}
	return life
}

// hostUsersLocked is the one predicate "is this incarnation used": an
// unfinalized app task is bound to it, or a Create of its group is in flight
// while it is the group's pool entry. Tasks of exceptSandbox do not count
// (sandbox retirement asks about everyone else). A finalized task or a
// tombstone is history, and an infra task uses a Front, not a Host.
func (m *Manager) hostUsersLocked(life *hostLife, exceptSandbox string) bool {
	if spawnID := life.identity.SpawnID; spawnID != "" {
		for _, task := range m.tasks {
			if task.Kind == TaskApp && !task.Finalized && hosts.TaskUses(spawnID, task.Host.SpawnID, task.SandboxID, exceptSandbox) {
				return true
			}
		}
	}
	if m.groupCreates[life.group] != 0 {
		identity, hostID, _, ok := m.deps.Hosts.GroupIncarnation(life.group)
		if ok && hosts.SamePoolEntry(life.identity.SpawnID, life.hostID, identity.SpawnID, hostID) {
			return true
		}
	}
	return false
}

// requestHostEndLocked begins life's end, or raises its reason, idle to
// doubt. cause is the diag reason; group, when set, is closed for it as well
// as the group of its pool entry. A record already gone is not in doubt and
// nothing happens.
func (m *Manager) requestHostEndLocked(life *hostLife, reason hostEndReason, cause, group string) {
	if life == nil || life.state == hostGone {
		return
	}
	if reason > life.reason {
		life.reason, life.cause = reason, cause
		if reason == hostEndDoubt {
			close(life.doubted)
		}
	}
	if life.state == hostLive {
		life.state = hostEnding
		if life.backend != nil {
			// From now on no new call reaches the Host; calls in flight end
			// with it.
			life.backend.CallGate().Close()
		}
		// A Create or Start waiting on a task of this Host looks at its
		// record again (wakeAwaitedLocked): a Start fails now, a preparing
		// Create waits on.
		identity := life.identity
		m.wakeAwaitedLocked(func(task *taskRecord) bool { return task.Host == identity })
		// Observation is the live record's: its end owns the Host now.
		m.stopHostRSSObserverOf(life.group, life.identity)
	}
	scope := closeScopeIdle
	if life.reason == hostEndDoubt {
		scope = closeScopeHost
	}
	for _, g := range []string{life.group, group} {
		if g == "" {
			continue
		}
		m.fenceGroupLocked(g, cause, scope, groupDoubtSubject{host: life.key})
		life.groups[g] = true
	}
	if life.worker {
		return
	}
	ticket, ok := m.reserveManagerWorker()
	if !ok {
		return // closing: the next start's recovery fences every Host of this boot
	}
	life.worker = true
	ticket.start(func() { m.runHostEnd(life) })
}

// closeHostGateLocked closes the gate of the incarnation identity names, which bans the words
// its Host reads. It is for a hold that records something of a doubt before it raises it, and
// raises it in the same hold (requestHostEndLocked, which closes the gate again).
func (m *Manager) closeHostGateLocked(identity supervisor.ProcessIdentity) {
	if life := m.hostLifeOfLocked(identity); life != nil && life.backend != nil {
		life.backend.CallGate().Close()
	}
}

// raiseHostDoubtLocked raises a doubt about the incarnation identity names,
// closing group too when set. It reports whether the incarnation has a
// record; one already gone is not in doubt.
func (m *Manager) raiseHostDoubtLocked(identity supervisor.ProcessIdentity, group, cause string) bool {
	life := m.hostLifeOfLocked(identity)
	if life == nil {
		return false
	}
	m.requestHostEndLocked(life, hostEndDoubt, cause, group)
	return true
}

// raiseHostDoubtForTaskLocked raises a doubt about task's Host; a task with
// no Host leaves the doubt about the task.
func (m *Manager) raiseHostDoubtForTaskLocked(task *taskRecord, cause string) {
	if task.Kind != TaskApp || !m.raiseHostDoubtLocked(task.Host, task.Group, cause) {
		m.closeGroupForTaskLocked(task, cause)
	}
}

// requestIdleEndLocked ends life as idle when no one but exceptSandbox uses
// it, asked in the same hold as the decision.
func (m *Manager) requestIdleEndLocked(life *hostLife, cause, exceptSandbox string) {
	if life == nil || life.state != hostLive || m.hostUsersLocked(life, exceptSandbox) {
		return
	}
	m.requestHostEndLocked(life, hostEndIdle, cause, "")
}

// sandboxInGroupLocked reports whether a Create of sandbox is admitted in
// group: it is the sandbox's own (groupOf) or one its app tasks were created
// in (sandboxGroups), which under group_by image is one per module. The
// admission check reads the group the Create computed, and
// noteSandboxGroupLocked recorded that same value, so the two sides name groups
// alike. Under every other group_by the app's group is the sandbox's own.
func (m *Manager) sandboxInGroupLocked(sandbox, group string) bool {
	if _, ok := m.sandboxGroups[sandbox][group]; ok {
		return true
	}
	return group != "" && m.groupOf(sandbox) == group
}

// sandboxGroupsLocked is every group sandboxInGroupLocked holds for, sorted,
// for the callers that act on each group.
func (m *Manager) sandboxGroupsLocked(sandbox string) []string {
	set := make(map[string]struct{}, len(m.sandboxGroups[sandbox])+1)
	if group := m.groupOf(sandbox); group != "" {
		set[group] = struct{}{}
	}
	for group := range m.sandboxGroups[sandbox] {
		set[group] = struct{}{}
	}
	return slices.Sorted(maps.Keys(set))
}

// noteSandboxGroupLocked records that an app task of sandbox ran in group.
func (m *Manager) noteSandboxGroupLocked(sandbox, group string) {
	if m.sandboxGroups == nil {
		m.sandboxGroups = make(map[string]map[string]struct{})
	}
	if m.sandboxGroups[sandbox] == nil {
		m.sandboxGroups[sandbox] = make(map[string]struct{})
	}
	m.sandboxGroups[sandbox][group] = struct{}{}
}

// sandboxHostLivesLocked is each Host record the sandbox's apps are bound to,
// and each pool entry of the groups they ran in: those task rows may be gone.
func (m *Manager) sandboxHostLivesLocked(sandbox string) map[*hostLife]bool {
	lives := make(map[*hostLife]bool)
	for _, task := range m.tasks {
		if task.SandboxID == sandbox && task.Kind == TaskApp {
			if life := m.hostLifeOfLocked(task.Host); life != nil {
				lives[life] = true
			}
		}
	}
	for _, group := range m.sandboxGroupsLocked(sandbox) {
		if life := m.adoptGroupHostLocked(group); life != nil {
			lives[life] = true
		}
	}
	return lives
}

// endSandboxHostsLocked is sandbox retirement's question: each Host of
// sandboxHostLivesLocked ends as idle when no one but the sandbox uses it.
func (m *Manager) endSandboxHostsLocked(sandbox, cause string) {
	for life := range m.sandboxHostLivesLocked(sandbox) {
		m.requestIdleEndLocked(life, cause, sandbox)
	}
}

// hostCleanedLocked reports whether life's incarnation has ended and what it
// left of its sockets and directory is removed.
func hostCleanedLocked(life *hostLife) bool {
	return life != nil && life.step >= hostStepSocketsCleaned
}

// dropHostLifeIfUnnamedLocked removes a cleaned record that nothing names any
// more: no task row, exit batch, RSS observer registration, pool entry,
// pending receipt or sandbox retirement.
func (m *Manager) dropHostLifeIfUnnamedLocked(life *hostLife) {
	if !hostCleanedLocked(life) || life.receipt || m.hostLives[life.key] != life {
		return
	}
	if spawnID := life.identity.SpawnID; spawnID != "" {
		for _, task := range m.tasks {
			if task.Host.SpawnID == spawnID {
				return
			}
		}
		if _, exited := m.hostExits[spawnID]; exited {
			return
		}
		if m.hostRSSObserverNamesLocked(spawnID) {
			return
		}
		if _, _, _, held := m.deps.Hosts.HostIncarnation(spawnID); held {
			return
		}
		if m.sandboxRetirementNamesHostLocked(life.identity) {
			return
		}
	} else if identity, hostID, _, ok := m.deps.Hosts.GroupIncarnation(life.group); ok && identity.SpawnID == "" && hostID == life.hostID {
		return
	}
	delete(m.hostLives, life.key)
	m.forgetUnusedGroupLocked(life.group)
}

// dropUnnamedHostLivesLocked runs the drop check on every record, after
// names were removed (a sandbox's prune).
func (m *Manager) dropUnnamedHostLivesLocked() {
	for _, life := range m.hostLives {
		m.dropHostLifeIfUnnamedLocked(life)
	}
}

// runHostEnd is the one worker of life's end.
func (m *Manager) runHostEnd(life *hostLife) {
	lifecycle := m.lifecycleContext()
	delay := hostEndRetryFirst
	for {
		stage, err := m.endHostOnce(lifecycle, life)
		if err == nil {
			return
		}
		if lifecycle.Err() != nil {
			return // closing: the next start's recovery fences the Host
		}
		m.mu.Lock()
		if m.poisoned {
			m.mu.Unlock()
			return
		}
		failure := stage + ": " + err.Error()
		changed := failure != life.lastFailure
		life.lastFailure = failure
		identity, group := life.identity, life.group
		m.mu.Unlock()
		if changed {
			m.logHostExitFailed(identity, group, stage, err)
		}
		timer := time.NewTimer(delay)
		select {
		case <-lifecycle.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		delay = min(2*delay, hostEndRetryMax)
	}
}

// endHostOnce is one attempt from the last checkpoint reached; it returns the
// stage of a failed step.
func (m *Manager) endHostOnce(lifecycle context.Context, life *hostLife) (string, error) {
	m.mu.Lock()
	step, reason, backend := life.step, life.reason, life.backend
	m.mu.Unlock()
	if step < hostStepGone {
		if step < hostStepFenceSent {
			if reason == hostEndIdle && backend != nil {
				// An idle end waits a bounded time for the calls in flight and
				// stops waiting at a doubt. It never reopens the gate: a call
				// still in flight when the wait ends meets the kill, and its
				// caller finds the record ending.
				drainCtx, cancel := context.WithTimeout(lifecycle, hostEndDrainTimeout)
				_ = backend.CallGate().WaitIdle(drainCtx, life.doubted)
				cancel()
			}
		}
		lockCtx, cancelLock := context.WithTimeout(lifecycle, supervisor.MaxCleanupTimeout)
		lockErr := m.lockHostExit(lockCtx)
		cancelLock()
		if lockErr != nil {
			return "lock", lockErr
		}
		stage, err := m.endHostLocked(lifecycle, life)
		m.unlockHostExit()
		if err != nil {
			return stage, err
		}
	}
	m.mu.Lock()
	step = life.step
	identity, hostID, process, proof := life.identity, life.hostID, life.process, life.proof
	m.mu.Unlock()
	if step < hostStepSocketsCleaned {
		// The Host is gone: the pool holds no entry for it, so its identity or
		// its directory's HostID alone says what to remove. Neither hostExit
		// nor m.mu is held.
		var err error
		switch {
		case process:
			err = m.deps.Hosts.CleanupExitedHostSockets(identity, proof.Proof())
		case hostID != "":
			// No process: the directory is retired by its note.
			ctx, cancel := context.WithTimeout(lifecycle, supervisor.MaxCleanupTimeout)
			err = m.deps.Hosts.RetireFailedStart(ctx, hostID)
			cancel()
		}
		if err != nil {
			return hostEndStepNames[hostStepSocketsCleaned], err
		}
		m.mu.Lock()
		life.step = hostStepSocketsCleaned
		if process {
			life.receipt = !life.batch && !m.sandboxRetirementNamesHostLocked(identity)
		}
		m.dropHostLifeIfUnnamedLocked(life)
		m.mu.Unlock()
	}
	m.mu.Lock()
	receipt := life.receipt
	m.mu.Unlock()
	if !receipt {
		return "", nil
	}
	ctx, cancel := context.WithTimeout(lifecycle, supervisor.MaxCleanupTimeout)
	defer cancel()
	if err := m.forgetUnusedHostReceipt(ctx, life); err != nil {
		if errors.Is(err, ErrCorrupt) || errors.Is(err, supervisor.ErrIdentityMismatch) {
			// The Supervisor's record contradicts the Manager's: an integrity
			// stop, as for any record contradiction.
			m.mu.Lock()
			m.poisonLocked("record_corrupt", "receipt_forgotten", err)
			m.mu.Unlock()
		}
		return hostEndStepNames[hostStepReceiptForgotten], err
	}
	m.mu.Lock()
	life.receipt = false
	life.step = hostStepReceiptForgotten
	m.dropHostLifeIfUnnamedLocked(life)
	m.mu.Unlock()
	return "", nil
}

// endHostLocked runs the steps up to gone; the caller holds hostExit.
func (m *Manager) endHostLocked(lifecycle context.Context, life *hostLife) (string, error) {
	ctx, cancel := context.WithTimeout(lifecycle, supervisor.MaxCleanupTimeout)
	defer cancel()
	m.mu.Lock()
	step, identity, hostID, group, backend := life.step, life.identity, life.hostID, life.group, life.backend
	m.mu.Unlock()

	if step < hostStepExitProven {
		m.mu.Lock()
		// The fence is under way: a transport failure from now on is expected
		// (hostRetiringOrRetired). fence_sent is recorded once it returned.
		life.fencing = true
		m.mu.Unlock()
		var evidence supervisor.Evidence
		if identity.SpawnID != "" {
			// From the Supervisor's own record: a committed spawn is fenced
			// (its retired record replays its proof), one that committed no
			// process has its cgroup emptied and removed. A retry after a
			// failed attempt sends the kill again to the same cgroup, which
			// the record's handle names: a cgroup whose processes are already
			// killed is unchanged by it.
			var err error
			evidence, err = m.deps.Supervisor.SettleFailedSpawn(ctx, identity.SpawnID)
			if err != nil {
				return hostEndStepNames[hostStepFenceSent], err
			}
		}
		m.mu.Lock()
		life.step = hostStepFenceSent
		if evidence != nil {
			proof, ok := evidence.(supervisor.ProcessExitedEvidence)
			if !ok || proof.Identity().SpawnID != identity.SpawnID || proof.Identity().Role != supervisor.RoleHost ||
				identity.PID != 0 && proof.Identity() != identity {
				m.mu.Unlock()
				return hostEndStepNames[hostStepExitProven], ErrFailedPrecondition
			}
			life.identity, life.proof, life.process = proof.Identity(), proof, true
			identity = life.identity
		}
		life.step = hostStepExitProven
		// Ahead of ReleaseIncarnation, and in the hold that records the proof: from then on no
		// publication names this Host.
		if m.deps.Egress != nil && identity.SpawnID != "" {
			m.deps.Egress.HostExited(identity.SpawnID)
		}
		m.mu.Unlock()
	}

	m.mu.Lock()
	step, process, proof := life.step, life.process, life.proof
	m.mu.Unlock()
	if step < hostStepBatchDecided {
		// The Host's exit is proven: closing its client loses no answer. The
		// batch waits for every call the Manager wrote to it to be applied,
		// so it sees what they changed and nothing changes after it. Close
		// waits for the appliers of the calls its client admitted, not for
		// those of refusals that raced it: the count is what is waited for.
		if backend != nil {
			_ = backend.Close()
		}
		if err := m.awaitHostCallsReturned(ctx, life); err != nil {
			return hostEndStepNames[hostStepBatchDecided], err
		}
		// Whether the end needs an exit batch is decided here, under hostExit
		// and m.mu, from what names the Host now; the batch is written in the
		// same hold.
		m.mu.Lock()
		batch := false
		if process {
			written, err := m.writeHostExitBatchLocked(ctx, identity)
			if err != nil {
				if errors.Is(err, ErrCorrupt) {
					// The records naming the Host contradict each other: an
					// integrity stop.
					m.poisonLocked("record_corrupt", "batch_decided", err)
				}
				m.mu.Unlock()
				return hostEndStepNames[hostStepBatchDecided], err
			}
			batch = written
			if written {
				m.finalizeFailedCreatesLocked(identity)
			}
		}
		life.batch, life.step = batch, hostStepBatchDecided
		m.mu.Unlock()
	}

	m.mu.Lock()
	step, batch := life.step, life.batch
	m.mu.Unlock()
	if step < hostStepAcked {
		if process {
			if err := m.deps.Supervisor.AcknowledgeExit(ctx, identity, proof); err != nil {
				return hostEndStepNames[hostStepAcked], err
			}
		}
		m.mu.Lock()
		life.step = hostStepAcked
		m.mu.Unlock()
	}
	if step < hostStepReleased {
		// A failed start that left no process has its directory removed by its
		// HostID alone, after the release: the identity Spawn gave it, if any,
		// must be of that directory.
		if !process && hostID != "" && identity.SpawnID != "" && identity.SubjectID != hostID {
			return hostEndStepNames[hostStepReleased], ErrFailedPrecondition
		}
		// Its client was closed before the batch.
		m.deps.Hosts.ReleaseIncarnation(group, identity.SpawnID, hostID)
		m.mu.Lock()
		life.step = hostStepReleased
		m.mu.Unlock()
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	life.state, life.step = hostGone, hostStepGone
	life.backend = nil // closed at released; nothing calls a gone Host
	if spawnID := identity.SpawnID; spawnID != "" {
		delete(m.hostUsage, spawnID)
		for _, task := range m.tasks {
			if task.Host.SpawnID == spawnID {
				task.backend = nil
			}
		}
		if cached, ok := m.hostRSS[group]; ok && cached.Identity.SpawnID == spawnID {
			delete(m.hostRSS, group)
		}
	}
	if usage := m.groupUsage[group]; usage.Count == 0 && usage.Bytes == 0 {
		delete(m.groupUsage, group)
	}
	for g := range life.groups {
		if doubt := m.groupDoubts[g]; doubt != nil {
			delete(doubt.hosts, life.key)
		}
	}
	count := 0
	if batch {
		count = len(m.hostExits[identity.SpawnID].Tasks)
	}
	m.logHostRetired(identity, group, count)
	if life.lost {
		r := diag.New(diag.LevelInfo, diag.EventHostLossReleased)
		r.Result = diag.ResultOK
		r.Set(diag.IDGroup, group).SetNum(diag.NumHostPID, int64(identity.PID))
		m.emitLocked(r)
	}
	close(life.done)
	m.reopenSettledGroupsLocked()
	return "", nil
}

// managerHostEndKind is the dump's record of a Host incarnation's end.
const managerHostEndKind = "manager-host-end"

// hostEndRow is a hostLife as the dump shows it.
type hostEndRow struct {
	SchemaVersion uint32   `json:"schema_version"`
	Group         string   `json:"group"`
	SpawnID       string   `json:"spawn_id,omitempty"`
	HostID        string   `json:"host_id,omitempty"`
	PID           int      `json:"pid,omitempty"`
	State         string   `json:"state"`
	Reason        string   `json:"reason,omitempty"`
	Cause         string   `json:"cause,omitempty"`
	Step          string   `json:"step,omitempty"`
	Groups        []string `json:"groups,omitempty"`
	Batch         bool     `json:"batch,omitempty"`
	Receipt       bool     `json:"receipt,omitempty"`
}

func hostEndRowOf(life *hostLife) hostEndRow {
	row := hostEndRow{SchemaVersion: diag.RecordSchema, Group: life.group, SpawnID: life.identity.SpawnID, HostID: life.hostID,
		PID: life.identity.PID, Cause: life.cause, Step: life.stepName(), Batch: life.batch, Receipt: life.receipt}
	row.State = map[hostLifeState]string{hostLive: "live", hostEnding: "ending", hostGone: "gone"}[life.state]
	row.Reason = map[hostEndReason]string{hostEndIdle: "idle", hostEndDoubt: "doubt"}[life.reason]
	for group := range life.groups {
		row.Groups = append(row.Groups, group)
	}
	sort.Strings(row.Groups)
	return row
}

// hostGateOpenLocked is the one test that an app task's Host admits its
// calls, read by Create's publication and by Start: the Host life is live
// (its end not begun) with its exit not proven, and its transport has not
// failed. A failed transport is found here and raises the Host's doubt in
// this hold (raiseIfTransportFailedLocked), which begins its end.
func (m *Manager) hostGateOpenLocked(task *taskRecord, cause string, backend hostpool.Backend) bool {
	m.raiseIfTransportFailedLocked(task, cause, backend)
	return m.hostLiveLocked(task)
}

// hostLiveLocked reports whether the task's Host life is live, its exit not
// proven. It changes nothing.
func (m *Manager) hostLiveLocked(task *taskRecord) bool {
	life := m.hostLifeOfLocked(task.Host)
	return life != nil && life.state == hostLive && life.step < hostStepExitProven
}

// raiseIfTransportFailedLocked reads, when a caller takes m.mu again after a
// call about task, whether the Host's transport failed, whatever the call's
// result: a refusal that sent no frame, the Host's own answer, or success
// (hostpool.StreamFailed answers only for the call's own stream). A live
// incarnation whose transport failed is in doubt. One that is ending or gone
// settles the task by its end.
func (m *Manager) raiseIfTransportFailedLocked(task *taskRecord, cause string, backend hostpool.Backend) {
	if task.Kind != TaskApp {
		return
	}
	life := m.hostLifeOfLocked(task.Host)
	if life == nil || life.state != hostLive || backend == nil {
		return
	}
	if failed := backend.TransportFailure(); failed != nil {
		select {
		case <-failed:
			m.raiseHostDoubtLocked(task.Host, task.Group, cause)
		default:
		}
	}
}
