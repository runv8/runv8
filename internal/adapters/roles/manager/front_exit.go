package manager

import (
	"context"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
)

// The caller holds the sandbox transition while using this evidence to stop or
// release an aborted Front, so a new Create cannot replace the mapping.
func (m *Manager) abortedFrontEvidence(sandbox string, front FrontIdentity) (rolerun.Ended, bool, bool) {
	if retired, ok := m.deps.Sandboxes.RetiredIdentity(sandbox); ok && retired == front {
		if m.deps.Runs != nil {
			if proof, ended := m.deps.Runs.Ended(front); ended {
				return proof, true, false
			}
		}
		return rolerun.Ended{}, false, false
	}
	current, ok := m.deps.Sandboxes.(interface {
		CurrentIdentity(string) (FrontIdentity, bool)
	})
	if !ok {
		return rolerun.Ended{}, false, false
	}
	identity, found := current.CurrentIdentity(sandbox)
	return rolerun.Ended{}, false, found && identity == front
}

// ConfirmExit confirms an infra task's exit once its Front's run ended.
func (m *Manager) ConfirmExit(ctx context.Context, key hostproto.TaskKey, proof rolerun.Ended) error {
	if ctx == nil || key.Validate() != nil {
		return ErrFailedPrecondition
	}
	if _, err := m.authorize(ctx); err != nil {
		return err
	}
	return m.confirmInfraExit(key, proof)
}

// OnFrontEnding is called by a Front's run as it ends, stopped or not, with its
// listener and connections still open. It asks no end of any task and proves
// none: the report of the end comes for that (OnFrontFailure). The run returns
// once the channel returned, unless nil, is closed: no Host has the Front's
// socket then.
func (m *Manager) OnFrontEnding(identity FrontIdentity) <-chan struct{} {
	m.mu.Lock()
	m.endFrontLocked(identity)
	m.mu.Unlock()
	// After the words are taken: the socket is taken back from its Host next.
	if m.deps.Egress == nil {
		return nil
	}
	return m.deps.Egress.FrontEnding(identity.SubjectID, identity.RunID)
}

// endFrontLocked records that identity's run has ended or is about to, and
// takes the words of the app tasks bound to it. From this hold on no request of
// the Pod goes to a task bound to it, neither in a call the Manager writes nor
// by a word a Host reads, whatever changes of the task are recorded later
// (frontTaskLocked). A Create that resolved the Front but has not bound it yet
// is refused in its binding hold.
func (m *Manager) endFrontLocked(identity FrontIdentity) {
	if m.endedFronts == nil {
		m.endedFronts = make(map[string]map[FrontIdentity]bool)
	}
	if m.endedFronts[identity.SubjectID] == nil {
		m.endedFronts[identity.SubjectID] = make(map[FrontIdentity]bool)
	}
	m.endedFronts[identity.SubjectID][identity] = true
	for _, task := range m.sandboxTasks[identity.SubjectID] {
		if task.Kind == TaskApp && task.Front == identity {
			m.revokeFrontLocked(task)
		}
	}
}

// OnFrontFailure takes the report that a Front has ended, whether it was asked to
// or not.
func (m *Manager) OnFrontFailure(ctx context.Context, identity FrontIdentity) error {
	if ctx == nil || identity.Role != rolerun.RoleFront {
		return ErrFailedPrecondition
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	// Ahead of the ends asked below: no Host admits a request of any of the
	// Front's tasks once the first of them is recorded.
	m.endFrontLocked(identity)
	// Only the unsettled app tasks bound to this Front and to a Host: not
	// finalized and with no confirmed exit. A settled task's binding is
	// history; the Host it names may serve other sandboxes. An open app (no
	// Front bound yet) is refused in its binding hold if it resolved this Front
	// (endedFronts), and is left alone if it resolved another. After a Stop there
	// is none, as it waits for their exits. Each is asked of its record for an
	// end (Front lost, kill); its list ends it, and nothing else of its Host. The
	// doubt reaches this sandbox only, so no group is closed: another sandbox's
	// Create in the group goes on.
	for _, task := range m.sandboxTasks[identity.SubjectID] {
		if task.Kind == TaskApp && !task.Finalized && !taskExitConfirmed(task) && task.Front == identity &&
			m.hostLifeOfLocked(task.Host) != nil {
			m.requestTaskEndLocked(task, endCauseFrontLost, endKill)
		}
	}
	m.settleEndedFrontInfraLocked(identity.SubjectID)
	return nil
}

// settleEndedFrontInfraLocked confirms the exit of a sandbox's infra task whose
// Front's run ended, so that the container runtime sees the sandbox's task end:
// after a loss Kubernetes then makes the Pod's sandbox again, and after a Stop
// or a Delete whose caller left before the end nobody else confirms it. The proof
// is the run's Ended evidence; the sandbox's apps must all have a confirmed
// exit first (confirmInfraExitLocked), as for a Stop. It runs at each of the
// three events whose last one makes the conditions true: the Front's end is
// recorded (OnFrontFailure), an app's exit becomes confirmed
// (taskChangedLocked), and the infra task's Create is published (placeInfra:
// its Front may have ended after Ensure and before the commit).
func (m *Manager) settleEndedFrontInfraLocked(sandbox string) {
	reported := m.endedFronts[sandbox]
	if len(reported) == 0 || m.deps.Runs == nil {
		return
	}
	for _, task := range m.sandboxTasks[sandbox] {
		if task.Kind != TaskInfra || task.Finalized || taskExitConfirmed(task) ||
			task.Aborted || task.frontEnsurePending || !createPublished(task) || !reported[task.Front] {
			continue
		}
		if proof, ended := m.deps.Runs.Ended(task.Front); ended {
			_ = m.confirmInfraExitLocked(task, proof)
		}
	}
}

// confirmInfraExit marks an infra task terminal: its Front's run ended and
// every app of the sandbox has a proven exit.
func (m *Manager) confirmInfraExit(key hostproto.TaskKey, proof rolerun.Ended) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	task := m.tasks[key]
	if task == nil {
		if tomb, ok := m.tombstones[key]; ok && tomb.Finalized {
			return nil
		}
		return ErrUnknownTask
	}
	if task.frontEnsurePending {
		return ErrUncertainCleanup
	}
	return m.confirmInfraExitLocked(task, proof)
}

// confirmInfraExitLocked confirms an infra task's exit on the evidence that its
// Front's run ended. The evidence decides the exit, not who brings it: a Stop, a
// Delete and the report of the Front's end each can come with it first.
func (m *Manager) confirmInfraExitLocked(task *taskRecord, proof rolerun.Ended) error {
	if task.Kind != TaskInfra || task.Front.Role != rolerun.RoleFront || !proof.Matches(task.Front) ||
		!childrenTerminalLocked(m, task.SandboxID, task.Key) {
		return ErrFailedPrecondition
	}
	if taskExitConfirmed(task) {
		return nil
	}
	if task.FrontAbortDisposition == frontAbortPending {
		task.FrontAbortDisposition = ""
	}
	code, message := int32(0), "front exited"
	if proof.Failed() && createPublished(task) {
		// Killed (137), as the apps that went with the Front.
		code, message = destroyAckStatus(hostproto.DestroyCauseKill), "front exited unexpectedly"
	}
	m.markTerminalLocked(task, code, message)
	m.taskChangedLocked(task)
	return nil
}
