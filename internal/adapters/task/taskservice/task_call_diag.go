package taskservice

import (
	"math"
	"strings"
	"sync"

	taskapi "github.com/containerd/containerd/api/runtime/task/v2"
	tasktypes "github.com/containerd/containerd/api/types/task"
	"github.com/containerd/ttrpc"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Only bounded public scalar metadata survives extraction from one wire frame.
// The transport still accepts the pinned ttrpc limit independently of this bound.
const taskCallObservationBytes = 32 << 10
const taskCallObservationPending = 64

type taskCallPending struct {
	used         bool
	stream       uint32
	seq          uint64
	method, task string
	lifecycle    bool
	exec         bool
	signal       uint32
	entry        *taskEntry // Private INFO throttle guard, never a wire generation.
}

type taskCallObservation struct {
	service                  *Service
	conn, peerPID, peerStart uint64
	mu                       sync.Mutex
	seq                      uint64
	lastStream               uint32
	pending                  [taskCallObservationPending]taskCallPending
	debugPending             []taskCallPending
}

func newTaskCallObservation(service *Service, conn, peerPID, peerStart uint64) *taskCallObservation {
	if service == nil || service.diag == nil {
		return nil
	}
	o := &taskCallObservation{service: service, conn: conn, peerPID: peerPID, peerStart: peerStart}
	if service.diag.Debug() {
		// Additional DEBUG methods cannot consume the lifecycle methods' slots.
		o.debugPending = make([]taskCallPending, taskCallObservationPending)
	}
	return o
}

func (o *taskCallObservation) record(p taskCallPending, stage string) diag.Record {
	level := diag.LevelDebug
	if p.method == "Kill" && p.signal != 0 || p.method == "Delete" {
		level = diag.LevelInfo
	}
	r := diag.New(level, diag.EventTaskServiceCall)
	r.Set(diag.IDSandbox, o.service.sandboxID).Set(diag.IDTask, p.task)
	r.SetNum(diag.NumConn, int64(o.conn)).SetNum(diag.NumSeq, int64(p.seq))
	r.SetNum(diag.NumPeerPID, int64(o.peerPID)).SetNum(diag.NumPeerStart, int64(o.peerStart))
	// A frame that could not be read names no method: the field is left out.
	if p.method != "" {
		r.Str(diag.FieldMethod, p.method)
	}
	r.Str(diag.FieldStage, stage)
	target := "task"
	if p.exec {
		target = "exec"
	}
	r.Str(diag.FieldTarget, target)
	if p.method == "Kill" {
		r.Int(diag.FieldSignal, int64(p.signal))
	}
	return r
}

func (o *taskCallObservation) incomplete(p taskCallPending, stage string) {
	r := o.record(p, stage)
	if p.lifecycle || p.method == "" {
		r.Level = diag.LevelWarn
	}
	r.Result, r.Reason, r.Scope, r.Next = diag.ResultUnknown, "protocol_frame", diag.ScopeService, diag.NextNone
	r.Str(diag.FieldComplete, "false")
	o.service.diag.Emit(r)
}

type taskCallRequest interface {
	proto.Message
	GetID() string
}

// The four lifecycle methods keep their existing lifecycle observation at INFO.
// Decode the remaining registered requests only for DEBUG wire records.
func taskCallRequestMessage(method string, debug bool) (request taskCallRequest, lifecycle bool) {
	switch method {
	case "Kill":
		return &taskapi.KillRequest{}, true
	case "Delete":
		return &taskapi.DeleteRequest{}, true
	case "State":
		return &taskapi.StateRequest{}, true
	case "Wait":
		return &taskapi.WaitRequest{}, true
	}
	if !debug {
		return nil, false
	}
	switch method {
	case "Create":
		return &taskapi.CreateTaskRequest{}, false
	case "Start":
		return &taskapi.StartRequest{}, false
	case "Pids":
		return &taskapi.PidsRequest{}, false
	case "Pause":
		return &taskapi.PauseRequest{}, false
	case "Resume":
		return &taskapi.ResumeRequest{}, false
	case "Checkpoint":
		return &taskapi.CheckpointTaskRequest{}, false
	case "Exec":
		return &taskapi.ExecProcessRequest{}, false
	case "ResizePty":
		return &taskapi.ResizePtyRequest{}, false
	case "CloseIO":
		return &taskapi.CloseIORequest{}, false
	case "Update":
		return &taskapi.UpdateTaskRequest{}, false
	case "Stats":
		return &taskapi.StatsRequest{}, false
	case "Connect":
		return &taskapi.ConnectRequest{}, false
	case "Shutdown":
		return &taskapi.ShutdownRequest{}, false
	}
	return nil, false
}

func (o *taskCallObservation) request(stream uint32, body []byte, complete bool) {
	// The pinned ttrpc server dispatches only increasing odd stream IDs.
	// A reused ID can produce a protocol error response on the same stream
	// as an earlier call. Discard that pending observation as ambiguous.
	if stream%2 != 1 {
		return
	}
	o.mu.Lock()
	if stream <= o.lastStream {
		prior := o.takePendingLocked(stream)
		o.mu.Unlock()
		if prior.used {
			o.incomplete(prior, "received")
		}
		return
	}
	o.lastStream = stream
	o.seq++
	ordinal := o.seq
	o.mu.Unlock()
	p := taskCallPending{seq: ordinal, stream: stream}
	var request ttrpc.Request
	if !complete || proto.Unmarshal(body, &request) != nil {
		o.incomplete(p, "received")
		return
	}
	if request.Service != "containerd.task.v2.Task" {
		return
	}
	message, lifecycle := taskCallRequestMessage(request.Method, o.service.diag.Debug())
	if message == nil {
		return
	}
	p.method, p.lifecycle = request.Method, lifecycle
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(request.Payload, message); err != nil {
		o.incomplete(p, "received")
		return
	}
	if kill, ok := message.(*taskapi.KillRequest); ok {
		p.signal = kill.GetSignal()
	}
	if exec, ok := message.(interface{ GetExecID() string }); ok {
		p.exec = exec.GetExecID() != ""
	}
	id := message.GetID()
	if len(id) <= 128 && api.ValidID(id) {
		p.task = strings.Clone(id)
	} else if lifecycle {
		o.incomplete(p, "received")
		return
	}
	if !p.exec && (p.method == "State" || p.method == "Wait") {
		o.service.mu.Lock()
		p.entry = o.service.tasks[p.task]
		o.service.mu.Unlock()
	}
	if o.conn == 0 || o.conn > math.MaxInt64 || o.peerPID == 0 || o.peerPID > math.MaxInt64 || o.peerStart == 0 || o.peerStart > math.MaxInt64 {
		o.incomplete(p, "received")
		return
	}
	o.mu.Lock()
	pending := o.pending[:]
	if !p.lifecycle {
		pending = o.debugPending
	}
	slot := -1
	for i := range pending {
		if !pending[i].used {
			slot = i
			break
		}
	}
	if slot >= 0 {
		p.used = true
		pending[slot] = p
	}
	o.mu.Unlock()
	if slot < 0 {
		o.incomplete(p, "received")
		return
	}
	o.service.diag.Emit(o.record(p, "received"))
}

func (o *taskCallObservation) takePendingLocked(stream uint32) taskCallPending {
	for _, pending := range [][]taskCallPending{o.pending[:], o.debugPending} {
		for i := range pending {
			if pending[i].used && pending[i].stream == stream {
				p := pending[i]
				pending[i] = taskCallPending{}
				return p
			}
		}
	}
	return taskCallPending{}
}

func (o *taskCallObservation) response(stream uint32, body []byte, complete bool) {
	o.mu.Lock()
	p := o.takePendingLocked(stream)
	o.mu.Unlock()
	if !p.used {
		return
	}
	if !complete {
		o.incomplete(p, "written")
		return
	}
	var response ttrpc.Response
	if proto.Unmarshal(body, &response) != nil {
		o.incomplete(p, "written")
		return
	}
	code := codes.OK
	if response.Status != nil {
		code = codes.Code(response.Status.Code)
	}
	if code > codes.Unauthenticated {
		o.incomplete(p, "written")
		return
	}
	r := o.record(p, "written")
	r.Str(diag.FieldCode, code.String())
	r.Result = diag.ResultOK
	if code != codes.OK {
		r.Result = diag.ResultRefused
		o.service.diag.Emit(r)
		return
	}
	var stamp *timestamppb.Timestamp
	var exit, pid uint32
	hasPID := false
	terminal := false
	switch p.method {
	case "Kill":
		var empty emptypb.Empty
		if proto.Unmarshal(response.Payload, &empty) != nil {
			o.incomplete(p, "written")
			return
		}
	case "Delete":
		var v taskapi.DeleteResponse
		if proto.Unmarshal(response.Payload, &v) != nil {
			o.incomplete(p, "written")
			return
		}
		stamp, exit, pid = v.ExitedAt, v.ExitStatus, v.Pid
		hasPID = true
		terminal = true
	case "Wait":
		var v taskapi.WaitResponse
		if proto.Unmarshal(response.Payload, &v) != nil {
			o.incomplete(p, "written")
			return
		}
		stamp, exit = v.ExitedAt, v.ExitStatus
		terminal = true
	case "State":
		var v taskapi.StateResponse
		if proto.Unmarshal(response.Payload, &v) != nil || v.ID != p.task || !p.exec && v.ExecID != "" || v.Status < tasktypes.Status_UNKNOWN || v.Status > tasktypes.Status_PAUSING {
			o.incomplete(p, "written")
			return
		}
		r.Str(diag.FieldState, v.Status.String())
		pid = v.Pid
		hasPID = true
		if v.Status == tasktypes.Status_STOPPED {
			stamp, exit = v.ExitedAt, v.ExitStatus
			terminal = true
		}
	}
	if hasPID {
		r.SetNum(diag.NumSubjectPID, int64(pid))
	}
	if terminal {
		if stamp != nil && stamp.CheckValid() != nil {
			o.incomplete(p, "written")
			return
		}
		if stamp != nil && !stamp.AsTime().IsZero() {
			r.Int(diag.FieldExitCode, int64(exit)).Int(diag.FieldExitSeconds, stamp.Seconds).Int(diag.FieldExitNanos, int64(stamp.Nanos))
			if !p.exec && o.service.firstTerminalCall(p.task, p.method, p.entry) {
				r.Level = diag.LevelInfo
			}
		}
	}
	o.service.diag.Emit(r)
}

// These flags bound INFO observations using the existing entry lifetime only.
// They do not supply generation identity to a bare public TaskService request.
func (s *Service) firstTerminalCall(task, method string, original *taskEntry) bool {
	if method != "State" && method != "Wait" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := s.tasks[task]
	if entry == nil || entry != original {
		return false
	}
	if method == "State" {
		if entry.diagTerminalState {
			return false
		}
		entry.diagTerminalState = true
		return true
	}
	if entry.diagTerminalWait {
		return false
	}
	entry.diagTerminalWait = true
	return true
}

func (o *taskCallObservation) close() {
	o.mu.Lock()
	defer o.mu.Unlock()
	clear(o.pending[:])
	clear(o.debugPending)
}
