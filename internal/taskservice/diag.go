package taskservice

import (
	"errors"
	"math"
	"runtime"
	"sync"
	"syscall"

	tasktypes "github.com/containerd/containerd/api/types/task"
	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/diag"
	"github.com/runv8/runv8/internal/diaglog"
	"github.com/runv8/runv8/internal/stdio"
)

var taskServiceDiagConnections struct {
	sync.Mutex
	last int64
}

// Both Manager RPC and TaskService records use conn within the Task service's proc.
func nextTaskServiceDiagConnection() int64 {
	taskServiceDiagConnections.Lock()
	defer taskServiceDiagConnections.Unlock()
	if taskServiceDiagConnections.last == math.MaxInt64 {
		return 0
	}
	taskServiceDiagConnections.last++
	return taskServiceDiagConnections.last
}

// Allow the wire facts, handler completions, Manager registration and final
// console counters for an app and its infra task during a short lifecycle.
func managedTaskServiceLogRates() diaglog.Rates {
	rates := diaglog.ChildRates
	rates.Burst = 32
	return rates
}

func (s *Service) logReady() {
	s.logStartup(diag.EventTaskServiceReady)
}

func (s *Service) logStartup(event string) {
	r := diag.New(diag.LevelInfo, event)
	r.Op = "start"
	if event == diag.EventTaskServiceReady {
		r.Result = diag.ResultOK
	}
	r.Set(diag.IDSandbox, s.sandboxID)
	r.Str(diag.FieldMode, "service")
	s.diag.Emit(r)
}

func (s *Service) observeTaskState(key api.TaskKey, state tasktypes.Status) {
	if s.diag == nil || state == tasktypes.Status_UNKNOWN {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// statusForManager projects the forward-only Created, Running and
	// Stopped states in enum order. A delayed reply cannot undo an exit.
	if entry := s.byKey[key]; entry != nil && state > entry.observedState {
		entry.observedState = state
	}
}

func (s *Service) taskServiceSummaryTasksLocked() (summary diag.TaskServiceSummary, queues []*stdio.Sink) {
	if s.diag == nil {
		return
	}
	for _, entry := range s.tasks {
		switch entry.observedState {
		case tasktypes.Status_CREATED:
			summary.Tasks.Created++
		case tasktypes.Status_RUNNING:
			summary.Tasks.Running++
		case tasktypes.Status_STOPPED:
			summary.Tasks.Stopped++
		default:
			summary.Tasks.Unknown++
		}
		if entry.sink != nil {
			queues = append(queues, entry.sink)
		}
	}
	return
}

func (s *Service) reportTaskServiceSummary() {
	if s.diag == nil {
		return
	}
	s.mu.Lock()
	summary, queues := s.taskServiceSummaryTasksLocked()
	s.mu.Unlock()
	s.emitTaskServiceSummary(summary, queues, nil)
}

func (s *Service) emitTaskServiceSummary(summary diag.TaskServiceSummary, queues []*stdio.Sink, final []string) {
	if s.diag == nil {
		return
	}
	// Take each sink's snapshot after releasing Service.mu.
	for _, sink := range queues {
		q := sink.QueueSnapshot()
		st := &summary.Stdio
		st.Sinks++
		if q.Closed {
			st.Closed++
		}
		st.Depth += q.Depth
		st.Capacity += q.Capacity
		st.HighWater += q.HighWater
		st.Accepted += q.Counters.Accepted
		st.Written += q.Counters.Written
		st.RejectedQueue += q.Counters.RejectedQueue
		st.RejectedUnavailable += q.Counters.RejectedUnavailable
		st.DroppedUnavailable += q.Counters.DroppedUnavailable
		st.DroppedWrite += q.Counters.DroppedWrite
		st.DroppedCanceled += q.Counters.DroppedCanceled
		st.Truncated += q.Counters.Truncated
	}
	s.statsMu.Lock()
	summary.Stats = s.statsAnswers
	statsInFlight := s.statsActive > 0
	if final != nil {
		s.statsClosed = true
	}
	s.statsMu.Unlock()
	r := diag.New(diag.LevelInfo, diag.EventTaskServiceSummary)
	r.SetTaskServiceSummary(summary)
	r.Set(diag.IDSandbox, s.sandboxID)
	dropped := s.diag.Stats().Dropped
	var delivered uint64
	if s.manager != nil {
		delivered = s.manager.DeliveredLogEvents()
	}
	r.Int(diag.FieldLogsDelivered, int64(delivered)).
		Int(diag.FieldLogsDropped, int64(s.clientDrops())).
		Int(diag.FieldConnectionFailures, int64(s.managerSummary.connectionsLost.Load())).
		Int(diag.FieldGoroutines, int64(runtime.NumGoroutine())).
		Int(diag.FieldDroppedRate, int64(dropped.Rate)).
		Int(diag.FieldDroppedQueue, int64(dropped.Queue)).
		Int(diag.FieldDroppedWrite, int64(dropped.Write))
	if final != nil {
		r.Op = "stop"
		if len(final) > 0 || statsInFlight {
			r.Str(diag.FieldComplete, "false")
		}
	} else if d := s.logDrops; d != nil {
		// The reporter may outlive the source shutdown budget. Coordinate
		// admission with the existing final report without locking snapshots.
		d.mu.Lock()
		defer d.mu.Unlock()
		if d.final {
			return
		}
	}
	s.diag.Emit(r)
}

// recordCreateRefusal records the TaskService's own decision to refuse a
// Create (admission.refused, component task_service): once for each decision,
// by the call that owns it. It records the causal reason and the stage from
// the closed vocabularies only; never the error behind them. A Create the
// Manager refused is the Manager's record (the Manager decided it); a Create
// joined to a flight, or answered from its retained outcome, decides
// nothing; and a stdio open failure keeps its own causal record
// (stdio.open_failed). sequence is 0 before the Create has a sequence.
func (s *Service) recordCreateRefusal(taskID string, sequence uint64, reason, stage string) {
	if s.diag == nil {
		return
	}
	r := diag.New(diag.LevelWarn, diag.EventAdmissionRefused)
	r.Op, r.Result, r.Reason, r.Scope, r.Next = api.MethodCreate, diag.ResultRefused, reason, diag.ScopeTask, diag.NextNone
	r.Set(diag.IDSandbox, s.sandboxID).Set(diag.IDTask, taskID)
	if sequence != 0 {
		r.SetNum(diag.NumCreateSeq, int64(sequence))
	}
	if stage != "" {
		r.Str(diag.FieldStage, stage)
	}
	s.diag.Emit(r)
}

func (s *Service) warnStdioOpen(taskID string, sequence uint64, result, reason, stream string, err error) {
	r := diag.New(diag.LevelWarn, diag.EventTaskServiceStdioOpenFailed)
	r.Set(diag.IDSandbox, s.sandboxID).Set(diag.IDTask, taskID).SetNum(diag.NumCreateSeq, int64(sequence))
	r.Result, r.Reason, r.Scope, r.Next = result, reason, diag.ScopeTask, diag.NextNone
	if stream != "" {
		r.Str(diag.FieldStream, stream)
	}
	if err != nil {
		classification := diag.Classify(err,
			diag.Sentinel{Err: syscall.EMFILE, Class: diag.ClassResourceExhausted},
			diag.Sentinel{Err: syscall.ENFILE, Class: diag.ClassResourceExhausted},
			diag.Sentinel{Err: syscall.ENOMEM, Class: diag.ClassResourceExhausted},
		)
		// The public FIFO refusal also wraps operational errors. Only path
		// validation failures should be reported as invalid configuration.
		if errors.Is(err, stdio.ErrInvalidPaths) {
			switch classification.Errno {
			case "", "ENOENT", "ENOTDIR", "ELOOP", "ENAMETOOLONG":
				classification.Class, classification.Type = diag.ClassInvalidConfig, ""
			}
		}
		classification.Apply(&r)
	}
	s.diag.Emit(r)
}
