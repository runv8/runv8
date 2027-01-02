package manager

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/runv8/runv8/internal/adapters/bootstrap/launchsvc"
	"github.com/runv8/runv8/internal/adapters/hostlink/hostpool"
	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

// The Manager's observation points. Each
// copies an already settled fact, bounded, to the writer: it only queues, it
// is never a condition of a result, and nothing reads its outcome.

// rpcDiag are the public correlation keys of one RPC: the
// connection, the request's number on it, the client's request ID and the
// peer. Never the owner session, a token or a TaskKey.
type rpcDiag struct {
	conn      uint64
	seq       uint64
	req       string
	method    string
	peerPID   int
	peerStart uint64
}

type rpcDiagKey struct{}

func withRPCDiag(ctx context.Context, d rpcDiag) context.Context {
	return context.WithValue(ctx, rpcDiagKey{}, d)
}

func rpcDiagFrom(ctx context.Context) (rpcDiag, bool) {
	if ctx == nil {
		return rpcDiag{}, false
	}
	d, ok := ctx.Value(rpcDiagKey{}).(rpcDiag)
	return d, ok
}

func (d rpcDiag) apply(r *diag.Record) {
	if r.Op == "" {
		r.Op = d.method
	}
	d.applyKeys(r)
}

// applyKeys sets the RPC's keys only, for a record of a fact the RPC caused.
func (d rpcDiag) applyKeys(r *diag.Record) {
	r.Set(diag.IDReq, d.req).SetNum(diag.NumConn, int64(d.conn)).SetNum(diag.NumSeq, int64(d.seq)).
		SetNum(diag.NumPeerPID, int64(d.peerPID)).SetNum(diag.NumPeerStart, int64(d.peerStart))
}

func (m *Manager) emit(ctx context.Context, r diag.Record) {
	if m == nil || m.cfg.Diag == nil {
		return
	}
	if d, ok := rpcDiagFrom(ctx); ok {
		d.apply(&r)
	}
	m.cfg.Diag.Emit(r)
}

// emitLocked is emit for a caller that holds m.mu: a record written inside
// an RPC's locked section (lockRPC) carries that RPC's keys.
func (m *Manager) emitLocked(r diag.Record) {
	if m == nil || m.cfg.Diag == nil {
		return
	}
	if m.diagRPC != nil {
		m.diagRPC.applyKeys(&r)
	}
	m.cfg.Diag.Emit(r)
}

// lockRPC takes m.mu for the RPC in ctx: until unlockRPC, every record written
// under the mutex carries the RPC's keys, so the facts the RPC causes name it.
// The keys belong to the goroutine that holds the mutex, so a concurrent RPC
// or an asynchronous event never sees them.
func (m *Manager) lockRPC(ctx context.Context) {
	m.mu.Lock()
	if d, ok := rpcDiagFrom(ctx); ok {
		m.diagRPC = &d
	} else {
		m.diagRPC = nil
	}
}

// unlockRPC clears the RPC's keys and releases m.mu.
func (m *Manager) unlockRPC() {
	m.diagRPC = nil
	m.mu.Unlock()
}

func taskFields(r *diag.Record, task *taskRecord) {
	r.Set(diag.IDTask, task.Key.TaskID).SetNum(diag.NumCreateSeq, int64(task.Key.Generation.CreateSequence)).
		Set(diag.IDSandbox, task.SandboxID).Set(diag.IDGroup, task.Group)
}

func hostFields(r *diag.Record, host supervisor.ProcessIdentity) {
	if host.PID > 0 {
		r.SetNum(diag.NumHostPID, int64(host.PID)).SetNum(diag.NumHostStart, int64(host.StartTimeTicks))
	}
}

// logTaskCreated records a committed Create, after the task became CREATED.
func (m *Manager) logTaskCreated(ctx context.Context, task *taskRecord, started time.Time) {
	r := diag.New(diag.LevelInfo, diag.EventTaskCreated)
	r.Op, r.Result = "Create", diag.ResultOK
	taskFields(&r, task)
	hostFields(&r, task.Host)
	r.Dur(time.Since(started))
	m.emit(ctx, r)
}

// The Host's conclusive Initialize refusal, or the client's expiry of an
// Initialize it never wrote, is the evidence for this record.
func (m *Manager) logTaskStartFailedLocked(task *taskRecord) {
	r := diag.New(diag.LevelWarn, diag.EventTaskStartFailed)
	r.Op, r.Result, r.Reason = api.MethodStart, diag.ResultFailed, api.CodeInitializeFailed
	r.Scope, r.Next = diag.ScopeTask, diag.NextOperator
	taskFields(&r, task)
	r.Str(diag.FieldStage, "initialize")
	m.emitLocked(r)
}

// Use the public answer classification so a canceled request or an uncertain
// outcome cannot be mistaken for a conclusive expiry.
func (m *Manager) logOperationDeadline(ctx context.Context, method, stage string, err error) {
	if err == nil || m.cfg.Diag == nil {
		return
	}
	code := launchsvc.ErrorCode(err)
	switch code {
	case api.CodeDeadlineExceeded:
	case api.CodeInitializeDeadlineExceeded:
		stage = "initialize"
	case api.CodeInvokeQueueDeadlineExceeded:
		stage = "queue"
	case api.CodeInvokeDeadlineExceeded:
		stage = "execution"
	case api.CodeInvokeWaitExceeded:
		stage = "wait"
	default:
		return
	}
	r := diag.New(diag.LevelWarn, diag.EventDeadlineExpired)
	r.Op, r.Result, r.Reason, r.Scope, r.Next = method, diag.ResultExpired, code, diag.ScopeTask, diag.NextNone
	r.Str(diag.FieldMethod, method).Str(diag.FieldStage, stage)
	m.emit(ctx, r)
}

// authRefusalReason is the stable code of an authorization refusal.
func authRefusalReason(err error) string {
	for _, c := range []struct {
		err    error
		reason string
	}{
		{ErrUnknownTask, "unknown_task"}, {ErrStaleGeneration, "stale_generation"}, {ErrOwnerLeaseExpired, "owner_lease_expired"},
		{ErrInvalidOwner, "invalid_owner"}, {ErrManagerNotReady, "not_ready"},
		{ErrTaskFinalized, "task_finalized"},
	} {
		if errors.Is(err, c.err) {
			return c.reason
		}
	}
	return "other"
}

// logAuthRefused records a refused task authorization at WARN.
// Successes are not logged; the attempted key is never written.
func (m *Manager) logAuthRefused(ctx context.Context, op string, err error) {
	m.emitAuthRefused(ctx, op, diag.ScopeTask, err)
}

func (m *Manager) emitAuthRefused(ctx context.Context, op, scope string, err error) {
	r := diag.New(diag.LevelWarn, diag.EventAuthRefused)
	r.Op, r.Result, r.Reason, r.Scope, r.Next = op, diag.ResultRefused, authRefusalReason(err), scope, diag.NextNone
	m.emit(ctx, r)
}

func (m *Manager) logRegistrationAuthRefused(ctx context.Context, err error) {
	if errors.Is(err, ErrInvalidOwner) || errors.Is(err, ErrOwnerLeaseExpired) {
		m.emitAuthRefused(ctx, "", diag.ScopeProcess, err)
	}
}

// logRPCAuthRefused observes the final decision so successful retries of
// retained tasks never emit a refusal. Start already logs its authorization
// decision at the source.
func (m *Manager) logRPCAuthRefused(ctx context.Context, method string, err error) {
	if err == nil || method == api.MethodStart {
		return
	}
	switch {
	case errors.Is(err, ErrInvalidOwner), errors.Is(err, ErrOwnerLeaseExpired):
		scope := diag.ScopeTask
		switch method {
		case api.MethodTaskServiceContact, api.MethodPublishTaskServiceSocket,
			api.MethodBeginTaskServiceSocketRetirement, api.MethodClearTaskServiceSocket:
			scope = diag.ScopeSandbox
		}
		m.emitAuthRefused(ctx, method, scope, err)
	case errors.Is(err, ErrStaleGeneration), method == api.MethodCreate && errors.Is(err, ErrTaskFinalized):
		m.logAuthRefused(ctx, method, err)
	case (method == api.MethodPublishTaskServiceSocket || method == api.MethodTaskServiceContact) && errors.Is(err, ErrUnknownTask):
		m.emitAuthRefused(ctx, method, diag.ScopeSandbox, err)
	case errors.Is(err, ErrUnknownTask), errors.Is(err, ErrTaskFinalized):
		// A keyed request can be refused because its generation is unavailable.
		switch method {
		case api.MethodAbortCreate, api.MethodStop, api.MethodState,
			api.MethodWait, api.MethodDelete, api.MethodFinalizeTask, api.MethodReadPodCgroup, api.MethodStats:
			m.logAuthRefused(ctx, method, err)
		}
	}
}

// logStop records Stop of the authorized task, with the last stage reached.
func (m *Manager) logStop(ctx context.Context, key hostproto.TaskKey, signal uint32, stage string, err error, started time.Time) {
	r := diag.New(diag.LevelInfo, diag.EventTaskStop)
	r.Op, r.Result = "Stop", diag.ResultOK
	if err != nil {
		r.Level, r.Result, r.Scope, r.Next = diag.LevelWarn, diag.ResultFailed, diag.ScopeTask, diag.NextRetry
		if errors.Is(err, context.DeadlineExceeded) {
			r.Result = diag.ResultExpired
		}
		diag.Classify(err, managerSentinels...).Apply(&r)
	}
	r.Set(diag.IDTask, key.TaskID).SetNum(diag.NumCreateSeq, int64(key.Generation.CreateSequence))
	if stage != "" {
		r.Str(diag.FieldStage, stage)
	}
	r.Int(diag.FieldSignal, int64(signal))
	r.Dur(time.Since(started))
	m.emit(ctx, r)
}

// Phases a task has reached, as bits.
const (
	phaseCreateIntent uint16 = 1 << iota
	phaseAssigned
	phasePrepareIssued
	phaseStartIssued
	phaseStarted
	phaseStopIntent
	phaseTerminal
	phaseDeleted
	phaseFinalized
)

var phaseNames = []struct {
	bit   uint16
	name  string
	level diag.Level
}{
	{phaseCreateIntent, "create_intent", diag.LevelInfo}, {phaseAssigned, "assigned", diag.LevelInfo},
	{phasePrepareIssued, "prepare_issued", diag.LevelDebug}, {phaseStartIssued, "start_issued", diag.LevelDebug},
	{phaseStarted, "started", diag.LevelInfo}, {phaseStopIntent, "stop_intent", diag.LevelInfo},
	{phaseTerminal, "terminal", diag.LevelInfo}, {phaseDeleted, "deleted", diag.LevelInfo},
	{phaseFinalized, "finalized", diag.LevelInfo},
}

func assigned(row taskRow) bool {
	return row.Host.SpawnID != "" || row.Front.RunID != ""
}

// taskPhases is the set of lifecycle phases a task (in its record form) has reached.
func taskPhases(row taskRow) uint16 {
	var phases uint16
	add := func(bit uint16, ok bool) {
		if ok {
			phases |= bit
		}
	}
	add(phaseCreateIntent, true)
	add(phaseAssigned, assigned(row))
	add(phasePrepareIssued, row.PrepareIssued)
	add(phaseStartIssued, row.InitializeIssued)
	add(phaseStarted, row.InitializeCompleted || row.TaskKind == TaskInfra && row.State == StateRunning && assigned(row))
	add(phaseStopIntent, row.State == StateStopping || row.StopSignal != 0)
	add(phaseTerminal, row.Exit != nil && row.Exit.Confirmed || row.DestroyAck != nil)
	add(phaseDeleted, row.State == StateDeleted)
	add(phaseFinalized, row.Finalized)
	return phases
}

var invokePhases = map[string]struct {
	name  string
	level diag.Level
	next  string
}{
	"sent":              {"invoke_issued", diag.LevelDebug, ""},
	"completed":         {"invoke_completed", diag.LevelDebug, ""},
	"unknown":           {"invoke_unknown", diag.LevelWarn, diag.NextUnknownOutcome},
	"nonterminal_error": {"invoke_nonterminal_error", diag.LevelWarn, diag.NextNone},
}

// invokeDisposition identifies the correlation retired by a task change.
type invokeDisposition struct {
	sequence uint64
	err      error
}

// markLoggedLocked records the phases a task has reached without logging them
// (no diagnostic sink is configured).
func (task *taskRecord) markLoggedLocked(row taskRow) {
	task.diagPhases = taskPhases(row)
	task.diagInvokeSeq, task.diagInvokeStatus = row.InvokeHighWater, row.InvokeStatus
	task.diagExit = row.Exit != nil && row.Exit.Confirmed
}

// logTaskChangeLocked records phases and the settled exit: after a change of a live
// task, one task.phase per newly reached phase, and task.exit_settled once per
// task when the change confirmed its exit.
func (m *Manager) logTaskChangeLocked(task *taskRecord, row taskRow, disposition *invokeDisposition) {
	if m.cfg.Diag == nil {
		task.markLoggedLocked(row)
		return
	}
	phases := taskPhases(row)
	fresh := phases &^ task.diagPhases
	task.diagPhases |= phases
	for _, p := range phaseNames {
		if fresh&p.bit == 0 {
			continue
		}
		r := diag.New(p.level, diag.EventTaskPhase)
		taskFields(&r, task)
		r.Str(diag.FieldPhase, p.name)
		m.emitLocked(r)
	}
	invokePhaseChanged := row.InvokeHighWater != task.diagInvokeSeq || row.InvokeStatus != task.diagInvokeStatus
	if row.InvokeStatus != "" && (disposition != nil || invokePhaseChanged) {
		task.diagInvokeSeq, task.diagInvokeStatus = row.InvokeHighWater, row.InvokeStatus
		if p, ok := invokePhases[row.InvokeStatus]; ok {
			sequence := row.InvokeHighWater
			if disposition != nil {
				// Another in-flight Invoke may have advanced the high-water mark.
				sequence = disposition.sequence
				if disposition.err == ErrInvokeJSException {
					// An ordinary exception is an application result.
					p.level = diag.LevelDebug
				}
			}
			r := diag.New(p.level, diag.EventTaskPhase)
			taskFields(&r, task)
			r.Str(diag.FieldPhase, p.name).Int(diag.FieldInvokeSeq, int64(sequence))
			if p.level >= diag.LevelWarn {
				r.Scope, r.Next = diag.ScopeTask, p.next
			}
			m.emitLocked(r)
		}
	}
	if row.Exit != nil && row.Exit.Confirmed && !task.diagExit {
		task.diagExit = true
		r := diag.New(diag.LevelInfo, diag.EventTaskExitSettled)
		r.Result = diag.ResultOK
		taskFields(&r, task)
		r.Int(diag.FieldExitCode, int64(row.Exit.Code))
		m.emitLocked(r)
	}
}

// logTaskRetired records a finalized task's record removed at its finalization.
func (m *Manager) logTaskRetired(task *taskRecord) {
	r := diag.New(diag.LevelInfo, diag.EventTaskRetired)
	r.Result = diag.ResultOK
	taskFields(&r, task)
	m.emitLocked(r)
}

// The doubt scope of a group close: what the reason leaves in doubt, which
// decides what the close waits for. A task doubt waits for that task to
// settle, a sandbox doubt for that sandbox's app tasks. A Host doubt names a
// Host incarnation and waits for its end (host_end.go): proven gone, its
// tasks settled by its exit, its pool entry released. Idle doubts nothing and
// waits the same way for the end of the Host no task uses any more.
const (
	closeScopeTask    = diag.ScopeTask
	closeScopeSandbox = diag.ScopeSandbox
	closeScopeHost    = diag.ScopeHost
	closeScopeIdle    = diag.ScopeIdle
)

// groupDoubt is what the closes of one group left in doubt: the tasks and
// sandboxes that task and sandbox doubts name, and every doubted subject (a
// scope, with the task or sandbox it names) with each reason that named it, as
// subject(reason).
type groupDoubt struct {
	tasks     map[hostproto.TaskKey]bool
	sandboxes map[string]bool
	subjects  map[string]bool
	// hosts holds the Host incarnations a Host or idle close names until
	// each one's end is gone (host_end.go).
	hosts map[string]bool
}

// groupDoubtSubject names what a task, sandbox or Host doubt is about.
type groupDoubtSubject struct {
	task    hostproto.TaskKey
	sandbox string
	host    string // a Host incarnation's key (hostLife.key)
}

// closeGroupForHostCallLocked closes task's group for a Host call about task
// that failed. Whether the Host answered with an error (a doubt about the
// task) or the connection to the Host failed (a doubt about the Host:
// hostpool.StreamFailed) is decided here, in the same hold of m.mu as the
// close, so no reopen can pass between the two.
func (m *Manager) closeGroupForHostCallLocked(task *taskRecord, reason string, callErr error, backend hostpool.Backend) {
	if errors.Is(callErr, hostpool.ErrHostRefused) {
		// No frame was sent: nothing about the task is in doubt.
		m.raiseIfTransportFailedLocked(task, reason, backend)
		return
	}
	if task.Kind == TaskApp && hostpool.StreamFailed(callErr, backend) {
		m.raiseHostDoubtForTaskLocked(task, reason)
		return
	}
	m.closeGroupForTaskLocked(task, reason)
	// The Host's own answer keeps this a doubt about the task; a transport
	// that failed besides is still evidence about the Host, also where no
	// event pump runs yet to report it.
	m.raiseIfTransportFailedLocked(task, reason, backend)
}

// closeGroupForTaskLocked closes task's group for a doubt about task: an app
// task's own outcome (scope task), or an infra task's Front (scope sandbox,
// the sandbox's app tasks).
func (m *Manager) closeGroupForTaskLocked(task *taskRecord, reason string) {
	if task.Kind == TaskInfra {
		m.closeGroupForSandboxLocked(task.Group, task.SandboxID, reason)
		return
	}
	m.fenceGroupLocked(task.Group, reason, closeScopeTask, groupDoubtSubject{task: task.Key})
	m.reopenSettledGroupsLocked()
}

// closeSandboxGroupsLocked closes every group sandbox is admitted in for a
// doubt about it.
func (m *Manager) closeSandboxGroupsLocked(sandbox, reason string) {
	for _, group := range m.sandboxGroupsLocked(sandbox) {
		m.closeGroupForSandboxLocked(group, sandbox, reason)
	}
}

// closeGroupForSandboxLocked closes group for a doubt about sandbox.
func (m *Manager) closeGroupForSandboxLocked(group, sandbox, reason string) {
	m.fenceGroupLocked(group, reason, closeScopeSandbox, groupDoubtSubject{sandbox: sandbox})
	m.reopenSettledGroupsLocked()
}

// fenceGroupLocked closes admission until the reopen rule opens it, records
// the doubt, and reports each doubted subject once per reason
// (group.fence_set); the group's own reason stays the first. The
// first sighting of a group (observe.go) registers it open through
// setGroupClosedLocked, which fences nothing.
func (m *Manager) fenceGroupLocked(group, reason, scope string, subject groupDoubtSubject) {
	m.abandonHostStartupLocked(group, abandonGroupClosed)
	m.setGroupClosedLocked(group, true)
	if m.diagFenced == nil {
		m.diagFenced = make(map[string]string)
	}
	if _, fenced := m.diagFenced[group]; !fenced {
		m.diagFenced[group] = reason
	}
	if m.groupDoubts == nil {
		m.groupDoubts = make(map[string]*groupDoubt)
	}
	doubt := m.groupDoubts[group]
	if doubt == nil {
		doubt = &groupDoubt{tasks: make(map[hostproto.TaskKey]bool), sandboxes: make(map[string]bool),
			subjects: make(map[string]bool), hosts: make(map[string]bool)}
		m.groupDoubts[group] = doubt
	}
	if subject.task != (hostproto.TaskKey{}) {
		doubt.tasks[subject.task] = true
	}
	if subject.sandbox != "" {
		doubt.sandboxes[subject.sandbox] = true
	}
	if subject.host != "" {
		doubt.hosts[subject.host] = true
	}
	// One fence_set per doubted subject and reason: each task or sandbox a
	// doubt names is announced, also when its scope is already closed for
	// another one.
	label := scope
	switch {
	case subject.task != (hostproto.TaskKey{}):
		// The owner session is part of the label: two sandbox owners sharing
		// a group can reuse a task ID and sequence.
		label = fmt.Sprintf("%s:%s/%s/%d", scope, subject.task.TaskID, subject.task.Generation.OwnerSession, subject.task.Generation.CreateSequence)
	case subject.sandbox != "":
		label = scope + ":" + subject.sandbox
	case subject.host != "":
		label = scope + ":" + subject.host
	}
	line := label + "(" + reason + ")"
	if doubt.subjects[line] {
		return
	}
	doubt.subjects[line] = true
	r := diag.New(diag.LevelWarn, diag.EventGroupFenceSet)
	r.Result, r.Reason, r.Scope, r.Next = diag.ResultRefused, reason, scope, diag.NextOperator
	r.Set(diag.IDGroup, group)
	if subject.sandbox != "" {
		r.Set(diag.IDSandbox, subject.sandbox)
	}
	if subject.task != (hostproto.TaskKey{}) {
		r.Set(diag.IDTask, subject.task.TaskID)
	}
	if life := m.hostLives[subject.host]; subject.host != "" && life != nil {
		hostFields(&r, life.identity)
	}
	m.emitLocked(r)
}

// logAdmissionClosedLocked writes manager.admission_closed (poisonLocked).
func (m *Manager) logAdmissionClosedLocked(reason, stage string, err error) {
	r := diag.New(diag.LevelError, diag.EventManagerAdmissionClosed)
	r.Result, r.Reason, r.Scope, r.Next = diag.ResultRefused, reason, diag.ScopeProcess, diag.NextOperator
	r.Str(diag.FieldStage, stage)
	diag.Classify(err, managerSentinels...).Apply(&r)
	m.emitLocked(r)
}

// groupWaitsForHostLocked reports whether group's close still names a Host
// incarnation whose end is not gone.
func (m *Manager) groupWaitsForHostLocked(group string) bool {
	doubt := m.groupDoubts[group]
	return doubt != nil && len(doubt.hosts) > 0
}

// groupWaitsForTaskLocked reports whether group's close waits for task: an
// app task bound to a Host incarnation the close names, or one its task and
// sandbox doubts name.
func (m *Manager) groupWaitsForTaskLocked(group string, task *taskRecord) bool {
	doubt := m.groupDoubts[group]
	if doubt == nil {
		return false
	}
	if task.Host.SpawnID != "" && doubt.hosts[hostSpawnKey(task.Host.SpawnID)] {
		return true
	}
	return doubt.tasks[task.Key] || doubt.sandboxes[task.SandboxID]
}

// groupScopeListLocked is every subject the closed group's doubts name, as
// scope[:task/sequence or :sandbox](reason), sorted (the dump).
func (m *Manager) groupScopeListLocked(group string) string {
	doubt := m.groupDoubts[group]
	if doubt == nil {
		return ""
	}
	return strings.Join(slices.Sorted(maps.Keys(doubt.subjects)), ",")
}

// reopenSettledGroupsLocked is the single reopen rule. A closed group opens
// again whenever its facts allow it, whatever reason closed it: no Create is
// in flight, every Host incarnation a Host or idle close names has ended
// (gone: proven exited, settled and released), the group's own sandbox (a
// pod's group) is not being retired, and no app task the close waits for (groupWaitsForTaskLocked) lacks terminal
// evidence. Kubernetes restarts the containers; the next Create starts a new
// Host. The exceptions need a person: a poisoned Manager, and a group first
// closed by finalize_failed (records inconsistent). Callers run it wherever one of these facts changes.
func (m *Manager) reopenSettledGroupsLocked() {
	if m.poisoned || len(m.diagFenced) == 0 {
		return
	}
	pool := m.deps.Hosts
	for group := range m.diagFenced {
		if b := m.groupBlockerLocked(group, pool); b.blocker != "" {
			m.logGroupBlockedLocked(b)
			continue
		}
		m.setGroupClosedLocked(group, false)
		delete(m.diagFenced, group)
		delete(m.groupDoubts, group)
		delete(m.hostRSS, group)
		r := diag.New(diag.LevelInfo, diag.EventGroupFenceClear)
		r.Result, r.Reason = diag.ResultOK, "group_settled"
		r.Set(diag.IDGroup, group)
		m.emitLocked(r)
	}
}

// groupBlocker is the first condition of the reopen rule that keeps a closed
// group closed, in the rule's own order; blocker "" means the rule opens it.
type groupBlocker struct {
	group, reason, blocker, sandbox, phase, task string
	creates                                      int
	held                                         bool
}

func (m *Manager) groupBlockerLocked(group string, pool interface{ GroupHostHeld(string) bool }) groupBlocker {
	b := groupBlocker{group: group, reason: m.diagFenced[group], creates: m.groupCreates[group], held: pool.GroupHostHeld(group)}
	// A retiring sandbox holds its own group closed, not a group it shares:
	// its retirement can wait on another sandbox's tasks.
	for sandbox, row := range m.sandboxRetirements {
		if sandbox == group && (b.sandbox == "" || sandbox < b.sandbox) {
			b.sandbox, b.phase = sandbox, row.Phase
		}
	}
	for _, task := range m.tasks {
		if task.Group == group && task.Kind == TaskApp && !taskSettled(task) && m.groupWaitsForTaskLocked(group, task) &&
			(b.task == "" || task.Key.TaskID < b.task) {
			b.task = task.Key.TaskID
		}
	}
	switch {
	case m.poisoned:
		b.blocker = "poisoned"
	case b.reason == "finalize_failed":
		b.blocker = "permanent_reason"
	case b.creates != 0:
		b.blocker = "create_in_flight"
	case m.groupWaitsForHostLocked(group):
		b.blocker = "host_held"
	case b.sandbox != "":
		b.blocker = "sandbox_retiring"
	case b.task != "":
		b.blocker = "app_unsettled"
	}
	return b
}

// admissionBlockerLocked adds what admission checks besides the rule: a
// sandbox fence in the group (groupFencingLocked).
func (m *Manager) admissionBlockerLocked(group string, pool interface{ GroupHostHeld(string) bool }) groupBlocker {
	b := m.groupBlockerLocked(group, pool)
	if b.blocker == "" && m.groupFencingLocked(group) {
		b.blocker = "sandbox_fencing"
	}
	return b
}

// logGroupBlockedLocked says why a closed group stays closed: at most one line
// per group per 5 s, and within the diag rate limit (diaglog).
func (m *Manager) logGroupBlockedLocked(b groupBlocker) {
	now := time.Now()
	if last, ok := m.groupBlockedLogged[b.group]; ok && now.Sub(last) < 5*time.Second {
		return
	}
	if m.groupBlockedLogged == nil {
		m.groupBlockedLogged = make(map[string]time.Time)
	}
	m.groupBlockedLogged[b.group] = now
	r := diag.New(diag.LevelWarn, diag.EventGroupBlocked)
	r.Result, r.Reason = diag.ResultRefused, b.reason
	r.Set(diag.IDGroup, b.group).Set(diag.IDSandbox, b.sandbox).Set(diag.IDTask, b.task)
	r.Str(diag.FieldBlocker, b.blocker).Int(diag.FieldCount, int64(b.creates)).Str(diag.FieldHostHeld, strconv.FormatBool(b.held))
	if b.phase != "" {
		r.Str(diag.FieldRetirementPhase, b.phase)
	}
	m.emitLocked(r)
}

// Dump is the SIGUSR1 dump of one moment. Under one hold of m.mu, and of the
// Host pool's lock inside it, it lists every closed group with its first
// blocker and copies the Manager's live state under its record names
// (kind.id.json, in record form): boot and readiness, the sandbox incarnation
// high water, sandbox lifetimes, delete requests, Host exit summaries, tasks,
// owners, tombstones, TaskService sockets and directory notes; inside the
// pool's lock, the pool's Host directory notes and socket pins, then the
// Registry's Front mappings and retirements. during adds the rest (the
// control socket's owner, the supervisor's table) before any lock is released.
// The copies are converted to JSON after the locks are released, so that no
// request waits for the conversion: a value given to put must share no memory
// that is written later.
func (m *Manager) Dump(during func(put func(kind, id string, value any))) (map[string][]byte, []string) {
	values, blockers := m.dumpValues(during)
	records := make(map[string][]byte, len(values))
	for _, copied := range values {
		if data, err := json.Marshal(copied.value); err == nil {
			records[copied.name] = data
		}
	}
	return records, blockers
}

// dumpValue is a copy of one live value and the record name it goes under.
type dumpValue struct {
	name  string
	value any
}

// dumpValues is the part of Dump under the locks.
func (m *Manager) dumpValues(during func(put func(kind, id string, value any))) ([]dumpValue, []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	values := make([]dumpValue, 0, len(m.tasks)+len(m.ownerRows)+len(m.tombstones))
	put := dumpPut(func(kind, id string, value any) {
		values = append(values, dumpValue{kind + "." + id + ".json", value})
	})
	for key, task := range m.tasks {
		row := taskRowFrom(task)
		row.Exit, row.DestroyAck = copiedExit(row.Exit), copiedPointee(row.DestroyAck)
		put(managerTaskKind, sequenceDigest(key.Generation.OwnerSession, key.Generation.CreateSequence), row)
	}
	for session, owner := range m.ownerRows {
		put(managerOwnerKind, session, *owner)
	}
	for sandbox, socket := range m.taskServiceSockets {
		put(managerTaskServiceSocketKind, sandbox, socket)
	}
	for sandbox, row := range m.taskServiceDirectories {
		put(managerTaskServiceDirectoryKind, sandbox, row)
	}
	for key, tombstone := range m.tombstones {
		tombstone.BundleIdentity = cloneBundleIdentity(tombstone.BundleIdentity)
		tombstone.Exit, tombstone.DestroyAck = copiedExit(tombstone.Exit), copiedPointee(tombstone.DestroyAck)
		put(managerTombstoneKind, sequenceDigest(key.Generation.OwnerSession, key.Generation.CreateSequence), tombstone)
	}
	put(managerCurrentKind, "current", currentRow{SchemaVersion: diag.RecordSchema, BootID: m.bootID, Ready: m.ready, RecoveryComplete: m.ready})
	if m.sandboxHighWater != 0 {
		put(managerSandboxCounterKind, "incarnations", sandboxCounterRow{SchemaVersion: diag.RecordSchema, HighWater: m.sandboxHighWater})
	}
	for sandbox, lifetime := range m.sandboxLifetimes {
		put(managerSandboxKind, sandbox, lifetime.row)
	}
	for key, intent := range m.deleteRequests {
		put(managerDeleteRequestKind, sequenceDigest(key.Generation.OwnerSession, key.Generation.CreateSequence), intent)
	}
	for spawnID, batch := range m.hostExits {
		batch.Tasks = slices.Clone(batch.Tasks)
		put(managerHostExitKind, spawnID, batch)
	}
	for key, life := range m.hostLives {
		put(managerHostEndKind, key, hostEndRowOf(life))
	}
	var blockers []string
	// Each part is read inside the locks of the parts before it (doc.go).
	rest := func() {
		if during != nil {
			during(put)
		}
	}
	fronts := func() {
		if m.deps.Sandboxes == nil {
			rest()
			return
		}
		m.deps.Sandboxes.DumpRecords(put, rest)
	}
	inPool := func(held func(string) bool) {
		blockers = m.groupBlockersLocked(groupHeldFunc(held))
		if m.deps.Hosts == nil {
			fronts()
			return
		}
		m.deps.Hosts.DumpRecords(put, fronts)
	}
	if m.deps.Hosts == nil {
		inPool(func(string) bool { return false })
	} else {
		m.deps.Hosts.WithGroupsHeld(inPool)
	}
	return values, blockers
}

// dumpPut adds a copy of one live value to the dump under its record name.
type dumpPut func(kind, id string, value any)

// copiedPointee is a copy of what p points to, or nil.
func copiedPointee[T any](p *T) *T {
	if p == nil {
		return nil
	}
	value := *p
	return &value
}

func copiedExit(exit *Exit) *Exit {
	exit = copiedPointee(exit)
	if exit != nil {
		exit.LogSeq = copiedPointee(exit.LogSeq)
	}
	return exit
}

// CorrelateHostCall adds to r the keys of the RPC that ctx carries, if any: a
// Host call's record then names the request that caused it.
func CorrelateHostCall(ctx context.Context, r *diag.Record) {
	if d, ok := rpcDiagFrom(ctx); ok {
		d.applyKeys(r)
	}
}

// groupHeldFunc answers GroupHostHeld from a function (the pool's lock is
// already held).
type groupHeldFunc func(string) bool

func (f groupHeldFunc) GroupHostHeld(group string) bool { return f(group) }

func (m *Manager) groupBlockersLocked(pool interface{ GroupHostHeld(string) bool }) []string {
	lines := []string{}
	for group, closed := range m.groupClosed {
		if closed || m.diagFenced[group] != "" || m.groupFencingLocked(group) {
			b := m.admissionBlockerLocked(group, pool)
			lines = append(lines, fmt.Sprintf("group=%s reason=%s scopes=%s blocker=%s creates=%d host_held=%t sandbox=%s phase=%s task=%s", group, b.reason, m.groupScopeListLocked(group), b.blocker, b.creates, b.held, b.sandbox, b.phase, b.task))
		}
	}
	sort.Strings(lines)
	return lines
}

// fenceSandboxLocked and clearSandboxFenceLocked are the non-sticky sandbox
// fence of a lost task service (scope sandbox).
func (m *Manager) fenceSandboxLocked(sandbox string) {
	if m.fencingSandboxes[sandbox] {
		return
	}
	m.abandonSandboxHostStartupsLocked(sandbox)
	m.fencingSandboxes[sandbox] = true
	r := diag.New(diag.LevelWarn, diag.EventGroupFenceSet)
	r.Result, r.Reason, r.Scope, r.Next = diag.ResultRefused, "task_service_lost", diag.ScopeSandbox, diag.NextNone
	r.Set(diag.IDSandbox, sandbox).Set(diag.IDGroup, m.groupOf(sandbox))
	m.emitLocked(r)
}

func (m *Manager) clearSandboxFenceLocked(sandbox string) {
	if !m.fencingSandboxes[sandbox] {
		return
	}
	delete(m.fencingSandboxes, sandbox)
	r := diag.New(diag.LevelInfo, diag.EventGroupFenceClear)
	r.Result, r.Reason, r.Scope = diag.ResultOK, "task_service_lost", diag.ScopeSandbox
	r.Set(diag.IDSandbox, sandbox).Set(diag.IDGroup, m.groupOf(sandbox))
	m.emitLocked(r)
}

// logHostExitRecorded records a Host exit batch once it is complete.
func (m *Manager) logHostExitRecorded(batch hostExitRow) {
	r := diag.New(diag.LevelInfo, diag.EventHostExitRecorded)
	r.Result = diag.ResultOK
	hostFields(&r, batch.Identity)
	r.Set(diag.IDGroup, batch.Identity.SubjectID).Int(diag.FieldCount, int64(len(batch.Tasks)))
	m.emit(nil, r)
}

func (m *Manager) logHostExitFailed(identity supervisor.ProcessIdentity, group, stage string, err error) {
	r := diag.New(diag.LevelWarn, diag.EventHostExitFailed)
	r.Result, r.Scope, r.Next = diag.ResultFailed, diag.ScopeHost, diag.NextUnknownOutcome
	hostFields(&r, identity)
	r.Set(diag.IDGroup, group).Str(diag.FieldStage, stage)
	diag.Classify(err, managerSentinels...).Apply(&r)
	m.emit(nil, r)
}

// managerSentinels are the runtime's own sentinels for error classes.
var managerSentinels = []diag.Sentinel{
	{Err: ErrCorrupt, Class: diag.ClassCorrupt},
	{Err: ErrAnswerUnrecordable, Class: diag.ClassCorrupt},
	{Err: ErrNotFound, Class: diag.ClassNotFound},
	{Err: supervisor.ErrInvalidConfig, Class: diag.ClassInvalidConfig},
	{Err: supervisor.ErrIdentityMismatch, Class: diag.ClassIdentityMismatch},
	{Err: supervisor.ErrUnknownProcess, Class: diag.ClassNotFound},
	{Err: supervisor.ErrUncertainSpawn, Class: diag.ClassUncertain},
	{Err: supervisor.ErrExitUnproven, Class: diag.ClassExitUnproven},
	{Err: supervisor.ErrUnsupported, Class: diag.ClassUnsupported},
	{Err: hostpool.ErrRSSUnavailable, Class: diag.ClassResourceExhausted},
	{Err: errHostBusy, Class: diag.ClassHostBusy},
	// A Host call's transport, most specific first: an overdue answer is
	// also a lost connection.
	{Err: hostpool.ErrCallOverdue, Class: diag.ClassHostOverdue},
	{Err: hostpool.ErrConnectionLost, Class: diag.ClassHostConnectionLost},
	{Err: hostpool.ErrEventBackpressure, Class: diag.ClassHostConnectionLost},
	{Err: hostpool.ErrConnectionClosed, Class: diag.ClassHostConnectionClosed},
	{Err: hostpool.ErrProtocolViolation, Class: diag.ClassProtocol},
	{Err: hostpool.ErrUnknownResponseID, Class: diag.ClassProtocol},
	{Err: hostpool.ErrTooManyPending, Class: diag.ClassHostQueueFull},
	{Err: hostpool.ErrHostRefused, Class: diag.ClassHostRefused},
	{Err: hostpool.ErrNotSent, Class: diag.ClassHostNotSent},
	// An answer or receipt the Host cannot give, and an end overdue.
	{Err: errHostAnswerImpossible, Class: diag.ClassProtocol},
	{Err: errTaskEndOverdue, Class: diag.ClassDeadlineExceeded},
}

// rpcStage records an RPC's stages (Wait's admission, the answer), at DEBUG.
func (m *Manager) rpcStage(ctx context.Context, stage string) {
	r := diag.New(diag.LevelDebug, diag.EventRPCStage)
	r.Str(diag.FieldStage, stage)
	m.emit(ctx, r)
}

// rpcDiag returns the correlation keys of the connection's request, its
// first and only one (seq 1).
func (c *rpcConn) rpcDiag(requestID, method string) rpcDiag {
	if api.CallKindForMethod(method) == 0 {
		method = "unknown"
	}
	return rpcDiag{conn: c.id, seq: 1, req: requestID, method: method, peerPID: c.peer.PID, peerStart: c.peer.StartTimeTicks}
}

// logRPCDone is each RPC's completion at DEBUG, with the API code answered
// (Wait's completion among them).
func (m *Manager) logRPCDone(ctx context.Context, callErr error, started time.Time) {
	if m == nil || !m.cfg.Diag.Debug() {
		return
	}
	r := diag.New(diag.LevelDebug, diag.EventRPCDone)
	r.Result = diag.ResultOK
	code := "OK"
	if callErr != nil {
		r.Result = diag.ResultFailed
		code = launchsvc.ErrorCode(callErr)
	}
	r.Str(diag.FieldCode, code)
	r.Dur(time.Since(started))
	m.emit(ctx, r)
}

// logRPCInternal logs an RPC answered INTERNAL: the client gets
// only the generic answer; the operator gets the request's keys and the
// cause's typed class, never its text, which could carry a secret.
func (m *Manager) logRPCInternal(d rpcDiag, lane api.CallKind, cause error) {
	if m == nil {
		return
	}
	r := diag.New(diag.LevelError, diag.EventRPCInternal)
	r.Result, r.Scope, r.Next = diag.ResultFailed, diag.ScopeProcess, diag.NextUnknownOutcome
	d.apply(&r)
	r.Str(diag.FieldCallKind, callKindName(lane))
	diag.Classify(cause, managerSentinels...).Apply(&r)
	m.emit(nil, r)
}

// logBootstrapRefusal records a bootstrap the Manager refused for a closed
// reason (the Pod's cgroup or limits): once, by the bootstrap that decided it,
// with the fixed reason and stage and nothing of what the reason stands for.
// The launcher records the same refusal as its own start's outcome.
func (m *Manager) logBootstrapRefusal(d rpcDiag, sandbox string, err error) {
	reason, stage := api.RefusalOf(err)
	if m == nil || reason == "" {
		return
	}
	r := diag.New(diag.LevelWarn, diag.EventAdmissionRefused)
	r.Op, r.Result, r.Reason, r.Scope, r.Next = api.MethodBootstrapEnsureTaskService, diag.ResultRefused, reason, diag.ScopeSandbox, diag.NextOperator
	d.apply(&r)
	r.Set(diag.IDSandbox, sandbox)
	if stage != "" {
		r.Str(diag.FieldStage, stage)
	}
	m.emit(nil, r)
}

func callKindName(lane api.CallKind) string {
	switch lane {
	case api.CallWork:
		return "work"
	case api.CallControl:
		return "control"
	case api.CallWait:
		return "wait"
	case api.CallSnapshot:
		return "snapshot"
	}
	return "invalid"
}

// logTaskEnd records that task's end reached stage (asked, end_sent,
// exit_committed, forget_sent, forgotten, finalized), for a task whose end
// was asked or whose receipt came. reason is the cause that asked, or the
// record's first cause when empty.
func (m *Manager) logTaskEnd(task *taskRecord, stage, reason string) {
	end := &task.end
	if end.want == endNone && end.receipt == nil {
		return
	}
	if reason == "" {
		reason = end.cause
	}
	r := diag.New(diag.LevelInfo, diag.EventTaskEnd)
	r.Result, r.Reason, r.Scope = diag.ResultOK, reason, diag.ScopeTask
	taskFields(&r, task)
	r.Str(diag.FieldStage, stage)
	// A task that ended with no end asked (its own exit) has no mode.
	if end.want != endNone {
		r.Str(diag.FieldMode, end.want.String())
	}
	m.emit(nil, r)
}

// logTaskEndFailed records a control call of task's end that changed
// nothing, or an answer the Host cannot give. step is the call's method (its
// stage: end_sent, forget_sent, prepare), or the stage itself (receipt, wait)
// for a receipt that does not fit or an end overdue. again is whether the same
// call was set to be asked again, as decided where that is chosen: next says
// so.
func (m *Manager) logTaskEndFailed(task *taskRecord, step hostproto.Method, err error, again bool) {
	r := diag.New(diag.LevelWarn, diag.EventTaskEndFailed)
	r.Result, r.Reason, r.Scope, r.Next = diag.ResultFailed, task.end.cause, diag.ScopeTask, diag.NextNone
	if again {
		r.Next = diag.NextRetry
	}
	taskFields(&r, task)
	switch step {
	case hostproto.MethodEnd:
		r.Str(diag.FieldMethod, string(step)).Str(diag.FieldStage, "end_sent")
	case hostproto.MethodForget:
		r.Str(diag.FieldMethod, string(step)).Str(diag.FieldStage, "forget_sent")
	case hostproto.MethodPrepare:
		r.Str(diag.FieldMethod, string(step)).Str(diag.FieldStage, "prepare")
	case hostproto.MethodInitialize, hostproto.MethodInvoke:
		// An answer the Host could not have given, found where it was applied.
		r.Str(diag.FieldMethod, string(step)).Str(diag.FieldStage, "received")
	case "wait":
		// The end overdue is its own reason, whatever the task's end's cause.
		r.Reason = "end_overdue"
		r.Str(diag.FieldStage, string(step))
	default:
		r.Str(diag.FieldStage, string(step))
	}
	if err != nil {
		diag.Classify(err, managerSentinels...).Apply(&r)
	}
	// A busy answer names the Host's code (worker_busy, task_busy); a call
	// with no answer names its outcome (not_written, stream_failed), and the
	// class its client error.
	var busy hostBusyAnswer
	if errors.As(err, &busy) {
		r.Str(diag.FieldCode, busy.code)
	}
	var unanswered unansweredCall
	if errors.As(err, &unanswered) {
		r.Str(diag.FieldOutcome, unanswered.outcome)
	}
	m.emit(nil, r)
}

// logTaskEndWaiting records a request answered before task's end completed.
func (m *Manager) logTaskEndWaiting(ctx context.Context, task *taskRecord, op, reason, step string) {
	r := diag.New(diag.LevelWarn, diag.EventTaskEndWaiting)
	r.Op, r.Result, r.Reason, r.Scope, r.Next = op, diag.ResultRefused, reason, diag.ScopeTask, diag.NextRetry
	taskFields(&r, task)
	if step != "" {
		r.Str(diag.FieldStage, step)
	}
	m.emit(ctx, r)
}
