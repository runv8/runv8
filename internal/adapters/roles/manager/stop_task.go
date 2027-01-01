package manager

import (
	"context"
	"syscall"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"github.com/runv8/runv8/internal/node/domain/instance"
	"github.com/runv8/runv8/internal/node/usecase/stop"
)

func (m *Manager) Stop(ctx context.Context, key hostproto.TaskKey, request StopRequest) error {
	started := time.Now()
	authorized, stage := false, ""
	var release func()
	err := m.stopTask(ctx, key, request, func(*taskRecord) {
		authorized = true
	}, &stage, &release)
	// The sandbox transition's release takes m.mu: it runs only after a normal
	// return, so a panic under m.mu ends the process.
	if release != nil {
		release()
	}
	if authorized {
		m.logStop(ctx, key, request.Signal, stage, err, started)
	}
	if stage == "" {
		stage = "validate"
	}
	m.logOperationDeadline(ctx, api.MethodStop, stage, err)
	return err
}

// stopTask is Stop; stage receives the last stage it reached (the stop intent
// set, the stop dispatched, the exit confirmed) for the task.stop record.
func (m *Manager) stopTask(ctx context.Context, key hostproto.TaskKey, request StopRequest, onAuthorized func(*taskRecord), stage *string, held *func()) error {
	if ctx == nil {
		return ErrInvalidOwner
	}
	if request.Signal != 0 && request.Signal != uint32(syscall.SIGTERM) && request.Signal != uint32(syscall.SIGKILL) {
		return ErrFailedPrecondition
	}
	stopCtx := ctx
	var cancel context.CancelFunc
	if request.DeadlineUnixMS != nil {
		if *request.DeadlineUnixMS <= 0 {
			return ErrFailedPrecondition
		}
		deadline := time.UnixMilli(*request.DeadlineUnixMS)
		if !time.Now().Before(deadline) {
			return context.DeadlineExceeded
		}
		stopCtx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	if err := stopContextError(stopCtx); err != nil {
		return err
	}
	m.lockRPC(ctx)
	if err := stopContextError(stopCtx); err != nil {
		m.unlockRPC()
		return err
	}
	task, _, err := m.authorizeKeyLocked(stopCtx, key)
	if err != nil {
		m.unlockRPC()
		return err
	}
	if onAuthorized != nil {
		onAuthorized(task)
	}
	if request.Signal == 0 {
		// An app is checked only once its Create published (createPublished);
		// an undecided or failed one is refused, as an aborted infra task is.
		unpublished := task.Aborted
		if task.Kind == TaskApp {
			unpublished = !createPublished(task)
		}
		if task.State == StateStopped || task.State == StateDeleted || taskExitConfirmed(task) || task.Finalized || unpublished {
			m.unlockRPC()
			return ErrFailedPrecondition
		}
		host, front := task.Host, task.Front
		kind, prepared := task.Kind, task.PrepareIssued
		if kind == TaskApp {
			if !prepared || front.Validate() != nil || front.Role != rolerun.RoleFront || host.Validate() != nil || host.Role != supervisor.RoleHost {
				m.unlockRPC()
				return ErrFailedPrecondition
			}
		} else if kind == TaskInfra {
			if front.Validate() != nil || front.Role != rolerun.RoleFront {
				m.unlockRPC()
				return ErrFailedPrecondition
			}
		} else {
			m.unlockRPC()
			return ErrFailedPrecondition
		}
		m.unlockRPC()
		if err := stopCtx.Err(); err != nil {
			return err
		}
		if err := m.deps.Runs.Live(front); err != nil {
			return err
		}
		if kind == TaskApp {
			return m.deps.Supervisor.CheckLive(stopCtx, host)
		}
		return nil
	}
	if task.State == StateStopped || task.State == StateDeleted {
		m.unlockRPC()
		return nil
	}
	if !stoppable(task) {
		m.unlockRPC()
		return ErrFailedPrecondition
	}
	if task.Kind == TaskInfra {
		sandbox := task.SandboxID
		m.unlockRPC()
		releaseTransition, err := m.acquireSandboxTransition(stopCtx, sandbox)
		if err != nil {
			return err
		}
		*held = releaseTransition
		m.lockRPC(ctx)
		if err := stopContextError(stopCtx); err != nil {
			m.unlockRPC()
			return err
		}
		task, _, err = m.authorizeKeyLocked(stopCtx, key)
		if err != nil {
			m.unlockRPC()
			return err
		}
		if task.frontEnsurePending {
			m.unlockRPC()
			return ErrUncertainCleanup
		}
		if task.State == StateStopped || task.State == StateDeleted {
			m.unlockRPC()
			return nil
		}
		if !stoppable(task) {
			m.unlockRPC()
			return ErrFailedPrecondition
		}
		// CRI runtimes stop the sandbox after its containers have exited and
		// remove the containers afterwards: every app needs a proven exit here,
		// as confirmInfraExit requires for the Front's ended evidence, not to be
		// finalized. FinalizeTask still requires finalized apps.
		if !childrenTerminalLocked(m, task.SandboxID, task.Key) {
			m.unlockRPC()
			return ErrFailedPrecondition
		}
		if err := stopContextError(stopCtx); err != nil {
			m.unlockRPC()
			return err
		}
		want := instance.StrongerEnd(signalEndMode(task.StopSignal), signalEndMode(request.Signal))
		m.setStopIntentLocked(task, endModeSignal(want))
		*stage = "intent_recorded"
		frontID := task.Front
		aborted := task.Aborted && task.createClosed && task.createErr != nil
		sandbox = task.SandboxID
		m.endSandboxHostsLocked(sandbox, "infra_stop")
		m.unlockRPC()
		ops := stop.SandboxExit[rolerun.Ended]{
			CheckContext: stopContextError,
			StopSandbox: func(ctx context.Context) error {
				return m.deps.Sandboxes.Stop(ctx, sandbox)
			},
			RetiredEvidence: func() (rolerun.Ended, bool) {
				retired, ok := m.deps.Sandboxes.RetiredIdentity(sandbox)
				if !ok || retired != frontID {
					return rolerun.Ended{}, false
				}
				return m.deps.Runs.Ended(frontID)
			},
			StopRun: func(ctx context.Context) (rolerun.Ended, error) {
				return m.deps.Runs.Stop(ctx, frontID)
			},
			Dispatched: func() { *stage = "dispatched" },
			Confirm: func(ctx context.Context, proof rolerun.Ended) error {
				return m.ConfirmExit(ctx, key, proof)
			},
		}
		if aborted {
			ops.AbortedEvidence = func() (rolerun.Ended, bool, bool) {
				return m.abortedFrontEvidence(sandbox, frontID)
			}
		}
		if err := stop.ConfirmSandboxExit(stopCtx, ops, ErrUncertainCleanup); err != nil {
			return err
		}
		*stage = "confirmed"
		return nil
	}
	if task.backend == nil {
		m.unlockRPC()
		return ErrManagerNotReady
	}
	if err := stopContextError(stopCtx); err != nil {
		m.unlockRPC()
		return err
	}
	want := instance.StrongerEnd(signalEndMode(task.StopSignal), signalEndMode(request.Signal))
	effectiveSignal := endModeSignal(want)
	if task.State != StateStopping || task.StopSignal != effectiveSignal || (effectiveSignal == uint32(syscall.SIGTERM) && !task.StopTermRequested) {
		m.setStopIntentLocked(task, effectiveSignal)
	}
	*stage = "intent_recorded"
	// The end is asked of the task's record: its list writes End (a KILL after
	// a TERM raises the end wanted; the list writes End(kill) once the End
	// out has returned), and the exit reaches the caller by Wait. With its
	// Host's gate closed nothing is written: the Host's exit settles the task.
	m.requestTaskEndLocked(task, endCauseStopped, want)
	m.unlockRPC()
	if m.lifecycleContext().Err() != nil {
		// The Manager's lifetime had ended by the release: its list may
		// have written nothing, so the stop is not acknowledged.
		return ErrManagerNotReady
	}
	*stage = "dispatched"
	return nil
}

func signalEndMode(signal uint32) taskEndWant {
	switch signal {
	case uint32(syscall.SIGTERM):
		return endTerm
	case uint32(syscall.SIGKILL):
		return endKill
	default:
		return endNone
	}
}

func endModeSignal(want taskEndWant) uint32 {
	if want == endKill {
		return uint32(syscall.SIGKILL)
	}
	return uint32(syscall.SIGTERM)
}

func (m *Manager) setStopIntentLocked(task *taskRecord, signal uint32) {
	// Before the stop is recorded: no request sent from then on is admitted.
	m.revokeFrontLocked(task)
	m.setTaskLifecycleLocked(task, StateStopping, task.Finalized)
	task.StopSignal = signal
	if signal == uint32(syscall.SIGTERM) {
		task.StopTermRequested = true
	}
	task.UpdatedAt = time.Now().UTC()
	m.logTaskChangeLocked(task, taskRowFrom(task), nil)
}

// stoppable is the one test of the states a Stop with TERM or KILL ends: a
// running, starting or stopping task, whatever its Create (an app's Create
// bound and undecided is STARTING, a failed one may be STOPPING), and a
// CREATED app whose Create published (containerd ends a task whose Start
// failed by killing it before it deletes it). Any other CREATED task, an
// app's whose Create is undecided or failed and an infra task, is refused.
func stoppable(task *taskRecord) bool {
	switch task.State {
	case StateRunning, StateStarting, StateStopping:
		return true
	case StateCreated:
		return task.Kind == TaskApp && createPublished(task)
	}
	return false
}

func stopContextError(ctx context.Context) error {
	if ctx == nil {
		return context.Canceled
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}
