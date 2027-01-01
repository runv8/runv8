package taskservice

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/containerd/containerd/api/runtime/task/v2"
	tasktypes "github.com/containerd/containerd/api/types/task"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/runv8/runv8/internal/adapters/linux/stdio"
	bundle "github.com/runv8/runv8/internal/adapters/oci"
	"github.com/runv8/runv8/internal/adapters/records/placement"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"github.com/runv8/runv8/internal/adapters/task/criruntime"
	"github.com/runv8/runv8/internal/version"

	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/logs/diaglog"
	"github.com/runv8/runv8/internal/adapters/logs/logbuf"
)

const (
	defaultRuntimeDir    = "/run/runv8"
	maxRPCContext        = 30 * time.Second
	cleanupContextBudget = 5 * time.Second

	// A task's outputs are finished after its exit is confirmed. Its records
	// travel apart from the evidence of its end, which carries the number of
	// its last one: the finishing waits for the records still on their way
	// until that number has reached the sink or none has arrived for a while,
	// for outputExitGrace when the number is not known, and ends by
	// outputExitGrace+outputDrainBudget.
	outputExitGrace       = 100 * time.Millisecond
	outputDrainBudget     = 2 * time.Second
	outputBarrierCapacity = 64

	// Creates whose abort's result is unknown are aborted again in passes over
	// all of them (retryAborts). Before a pass the service waits abortRetryFirst,
	// then twice as long each time, up to abortRetryMax: these bound the time
	// between two passes, not how long a pass takes.
	abortRetryFirst = time.Second
	abortRetryMax   = time.Minute
)

type taskEntry struct {
	observedState tasktypes.Status // last observed lifecycle for this generation, under Service.mu

	key         api.TaskKey
	fingerprint string
	pid         int // the task PID the Create answered

	diagTerminalState, diagTerminalWait bool
}

// outputBarrier is a finishing's request to forwardEvents: it is released
// once the task's lines and drop counts held when the forwarder took it have
// been routed.
type outputBarrier struct {
	key      api.TaskKey
	released chan struct{}
}

// createFlight is a pending Create. It outlasts its Create only while the
// result of its abort is unknown, and retryAborts then asks again.
type createFlight struct {
	fingerprint string
	sequence    uint64
	err         error
	uncertain   bool
	infra       bool // the Create of the sandbox's infra task
	entry       *taskEntry
	abortCalls  int64 // under Service.mu, for AbortCreate on the same sequence
}

type taskTransition struct {
	gate chan struct{}
	refs int
	ends int // noteTaskEnd's, under Service.mu
	// arrived numbers the Creates, Deletes and Shutdowns of the ID as they take
	// their reference, and gaveUp is the highest number of a Delete or Shutdown
	// which ended still waiting for its turn. Both under Service.mu.
	arrived, gaveUp int
}

type retirementBeginAttempt struct {
	done   chan struct{}
	record api.TaskServiceSocketRecord
	err    error
}

// Service implements containerd's pinned TaskService interface. Manager
// authorization is the owner capability of its in-process Manager endpoint.
type Service struct {
	socketFiles socketFileOperations
	manager     ManagerClient
	// managerEndpoint is the client under manager's snapshot queue, which
	// records the loss of the Manager session.
	managerEndpoint  *observedManagerClient
	owner            api.OwnerRegistration
	run              rolerun.Identity
	sandboxID        string
	runtimeDir       string
	socketRuntimeDir string
	publicationRoot  string
	dedicated        bool
	// stdioRoots are the trusted roots of stdio FIFOs: the runtime directory
	// and the Manager's --stdio-roots (a container runtime's own root).
	stdioRoots []string
	// rootfsRoots are the trusted roots of rootfs sources: the runtime
	// directory and the Manager's configured roots.
	rootfsRoots   []string
	kubeletRoot   string
	bindingLimits bundle.BindingLimits
	rootfsReader  rootfsSourceReader
	rootfsErr     error
	address       string
	socket        socketIdentity
	socketHandle  *os.File
	gatewayLeases *placement.GatewayLeases
	ctx           context.Context
	cancel        context.CancelFunc
	// logSink and diag are the managed task service's log FIFO sink and writer.
	logSink         *logFIFOSink
	diag            *diaglog.Writer
	handlerSequence atomic.Int64
	managerSummary  managerSummaryCounters
	// A disconnected transport may leave a Stats handler running. Order
	// counting admissions and completions with the final summary.
	statsMu      sync.Mutex
	statsAnswers [codes.Unauthenticated + 1]uint64
	statsActive  int
	statsClosed  bool

	// outputBarriers carries the finishings' barrier requests to
	// forwardEvents, which closes forwardDone when it returns.
	outputBarriers    chan *outputBarrier
	forwardDone       chan struct{}
	outputGrace       time.Duration
	outputDrainBudget time.Duration

	// logDrops counts the dropped log lines and reports them (task_service.log_dropped).
	logDrops    *logDrops
	rootfsMu    sync.Mutex
	rootfsLocks map[string]*rootfsLock

	mu                  sync.Mutex
	retirementBeginGate chan struct{}
	retirementBeginOnce sync.Once
	sequence            uint64 // highest allocated Create sequence
	createSubmitGate    chan struct{}
	lastCreateSubmitted uint64 // highest fresh sequence offered to Manager
	tasks               map[string]*taskEntry
	// outputs holds every task's output by key (taskOutput).
	outputs            map[api.TaskKey]*taskOutput
	creates            map[string]*createFlight
	taskLocks          map[string]*taskTransition
	exitWatches        map[api.TaskKey]*exitWatch
	waits              *clientWaits // the clients' Waits under way; its own lock
	retire             chan struct{}
	retireOnce         sync.Once
	retiring           bool
	retirementDeadline time.Time
	retirementAttempt  *retirementBeginAttempt
	createActive       int
	createChange       chan struct{}
	clientGone         chan struct{}
	closeOnce          sync.Once
	// closed: close has taken the registers; no output and no task is
	// registered from then on.
	closed bool
	// abortRetries is nil unless retryAborts was started and has not ended for
	// want of work; a send on it starts its delays again. The end of ctx, which
	// ends retryAborts too, leaves it as it is.
	abortRetries chan struct{}
	// shutdownOwed: a Shutdown of the sandbox's ID left the retirement of the
	// socket still to be begun. The runtime may not send it again: retryAborts
	// carries it on once no task of the sandbox's ID is registered.
	shutdownOwed bool
	taskContacts *managedTaskContacts
}

var _ task.TaskService = (*Service)(nil)

// newManagedService builds the TaskService of run, which registers with the
// Manager through cfg.Registrar; the trusted startup bundle is given
// explicitly because it shares the Manager's cwd.
func newManagedService(cfg TaskServiceConfig, run rolerun.Identity) (*Service, error) {
	registrar, runtimeDir, sandboxID, debug := cfg.Registrar, cfg.RuntimeDir, cfg.SandboxID, cfg.Debug
	socketRuntimeDir := cfg.SocketRuntimeDir
	if socketRuntimeDir == "" {
		socketRuntimeDir = runtimeDir
	}
	startupDir, err := normalizeBundlePath(cfg.BundleDir)
	if err != nil {
		return nil, managedError("bundle", status.Errorf(codes.FailedPrecondition, "invalid trusted startup bundle: %v", err))
	}
	loadConfig := bundle.LoadConfig
	if cfg.Dedicated {
		loadConfig = bundle.LoadDedicatedConfig
	}
	startupBundle, err := loadConfig(context.Background(), startupDir)
	if err != nil || startupBundle.SandboxID != sandboxID {
		return nil, managedError("bundle", status.Error(codes.FailedPrecondition, "startup bundle sandbox does not match managed task service"))
	}

	lifetime, cancel := context.WithCancel(context.Background())
	// The log FIFO is never a condition of the start: the sink opens it when
	// it writes, and falls back to stderr when the bundle has none.
	logSink := openLogFIFOSink(startupDir, os.Stderr)
	diagWriter := diaglog.New(diaglog.Config{Component: diag.ComponentTaskService, Sink: logSink, Debug: debug, Rates: managedTaskServiceLogRates()})
	closeLog := func() {
		diagWriter.Close(diaglog.CloseBound)
		if logSink != nil {
			_ = logSink.Close()
		}
	}

	service := &Service{
		run:                 run,
		sandboxID:           sandboxID,
		runtimeDir:          runtimeDir,
		dedicated:           cfg.Dedicated,
		socketRuntimeDir:    socketRuntimeDir,
		publicationRoot:     cfg.PublicationRoot,
		gatewayLeases:       cfg.GatewayLeases,
		stdioRoots:          trustedRoots(runtimeDir, cfg.StdioRoots),
		rootfsRoots:         trustedRoots(runtimeDir, cfg.RootfsRoots),
		kubeletRoot:         cfg.KubeletRoot,
		bindingLimits:       cfg.BindingLimits,
		ctx:                 lifetime,
		cancel:              cancel,
		logSink:             logSink,
		diag:                diagWriter,
		tasks:               make(map[string]*taskEntry),
		outputs:             make(map[api.TaskKey]*taskOutput),
		creates:             make(map[string]*createFlight),
		taskLocks:           make(map[string]*taskTransition),
		waits:               newClientWaits(),
		retire:              make(chan struct{}, 1),
		retirementBeginGate: make(chan struct{}, 1),
		createChange:        make(chan struct{}, 1),
		clientGone:          make(chan struct{}),
		outputBarriers:      make(chan *outputBarrier, outputBarrierCapacity),
		forwardDone:         make(chan struct{}),
		logDrops:            newLogDrops(),
		outputGrace:         outputExitGrace,
		outputDrainBudget:   outputDrainBudget,
	}
	service.initRootfs()
	service.logStartup(diag.EventTaskServiceStart)
	var observed ManagerClient
	observed, service.owner, err = registerManaged(lifetime, registrar, managerRPCDiagnostics{
		writer: diagWriter, sandbox: sandboxID, summary: &service.managerSummary,
	}, sandboxID, run, service.waits.heldAll)
	if err != nil {
		closeLog()
		cancel()
		return nil, managedError("register", status.Errorf(codes.Unavailable, "register managed task service with manager: %v", errors.Join(err, service.closeRootfs())))
	}
	service.managerEndpoint = observed.(*observedManagerClient)
	service.manager = queueSnapshotCalls(observed)
	go service.forwardEvents()
	service.startLogDropReporter()
	return service, nil
}

// refuseCreate is a Create this service refuses itself, before any flight
// exists: its one decision is recorded here (recordCreateRefusal) and err,
// whose text is fixed, is the answer.
func (s *Service) refuseCreate(taskID, reason string, err error) error {
	s.recordCreateRefusal(taskID, 0, reason, api.StageAdmission)
	return err
}

// bundleLoadStatus is the answer to a task bundle that could not be loaded:
// the status's code and a fixed text, with the one field or the numbers that
// a refused profile or Pod limits name. The load error's own text (it can
// name paths and what the kernel said) is never part of it.
func bundleLoadStatus(err error) error {
	var declared bundle.PodLimitsDeclared
	var unknown bundle.PodLimitsUnknown
	switch {
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "request canceled")
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "request deadline exceeded")
	case errors.As(err, &declared):
		return status.Error(codes.InvalidArgument, declared.Error())
	case errors.As(err, &unknown):
		return status.Error(codes.FailedPrecondition, unknown.Error())
	}
	if field, ok := bundle.RefusedField(err); ok {
		return status.Error(codes.InvalidArgument, bundle.ErrUnsupportedProfile.Error()+": "+diag.ProfileRefusalText(field))
	}
	switch status.Code(err) {
	case codes.FailedPrecondition:
		return status.Error(codes.FailedPrecondition, "task bundle could not be read")
	case codes.PermissionDenied:
		return status.Error(codes.PermissionDenied, "task bundle belongs to a different sandbox")
	case codes.Unavailable:
		return status.Error(codes.Unavailable, "task bundle could not be read; a retry can succeed")
	}
	return status.Error(codes.InvalidArgument, "task bundle is invalid")
}

func (s *Service) Create(ctx context.Context, request *task.CreateTaskRequest) (*task.CreateTaskResponse, error) {
	if request == nil || request.GetID() == "" {
		return nil, s.refuseCreate("", "invalid_argument", status.Error(codes.InvalidArgument, "task ID is required"))
	}
	if s.rootfsErr != nil {
		return nil, s.refuseCreate(request.GetID(), "internal_error", status.Error(codes.FailedPrecondition, "task rootfs startup probe failed"))
	}
	if err := bundle.ValidateID(request.GetID()); err != nil {
		return nil, s.refuseCreate("", "invalid_argument", status.Error(codes.InvalidArgument, "invalid task ID"))
	}
	if request.GetStdin() != "" {
		return nil, s.refuseCreate(request.GetID(), "invalid_argument", status.Error(codes.Unimplemented, "stdin is not supported"))
	}
	if request.GetTerminal() {
		return nil, s.refuseCreate(request.GetID(), "invalid_argument", status.Error(codes.Unimplemented, "a terminal is not supported"))
	}
	if request.GetCheckpoint() != "" || request.GetParentCheckpoint() != "" || request.GetOptions() != nil {
		return nil, s.refuseCreate(request.GetID(), "invalid_argument", status.Error(codes.Unimplemented, "checkpoints and task options are unsupported"))
	}
	bundleDir, err := normalizeBundlePath(request.GetBundle())
	if err != nil {
		return nil, s.refuseCreate(request.GetID(), "bundle_invalid", status.Error(codes.InvalidArgument, "invalid task bundle path"))
	}
	var (
		loaded         bundle.Bundle
		bundleFD       *os.File
		bundleIdentity bundleDirectoryIdentity
		loadErr        error
	)
	s.withBundle(bundleDir, func() {
		loadCtx, loadCancel := boundedContext(ctx, maxRPCContext)
		defer loadCancel()
		loaded, bundleFD, bundleIdentity, loadErr = s.loadTaskBundle(loadCtx, bundleDir, request.GetRootfs())
	})
	if loadErr != nil {
		answer := bundleLoadStatus(loadErr)
		if ctxErr := status.Code(answer); ctxErr == codes.Canceled || ctxErr == codes.DeadlineExceeded {
			// The caller's own end is its observation, not a refusal.
			return nil, answer
		}
		return nil, s.refuseCreate(request.GetID(), "bundle_invalid", answer)
	}
	defer bundleFD.Close()
	if loaded.SandboxID != s.sandboxID {
		return nil, s.refuseCreate(request.GetID(), "bundle_invalid", status.Error(codes.PermissionDenied, "task bundle belongs to a different sandbox"))
	}
	var kind api.TaskKind
	switch loaded.ContainerType {
	case bundle.ContainerTypeSandbox:
		kind = api.TaskInfra
	case bundle.ContainerTypeContainer:
		kind = api.TaskApp
	default:
		return nil, s.refuseCreate(request.GetID(), "bundle_invalid", status.Error(codes.InvalidArgument, "unsupported container type"))
	}
	stdout, stderr := request.GetStdout(), request.GetStderr()
	if err := validateOutputPath(stdout); err != nil {
		return nil, s.refuseCreate(request.GetID(), "invalid_argument", status.Error(codes.InvalidArgument, "invalid stdout path"))
	}
	if err := validateOutputPath(stderr); err != nil {
		return nil, s.refuseCreate(request.GetID(), "invalid_argument", status.Error(codes.InvalidArgument, "invalid stderr path"))
	}
	// Judged here, not by the bundle's parser: Delete and State go on for a task
	// whose bindings a Create would refuse.
	var bindings *bundle.Bindings
	if kind == api.TaskApp {
		if bindings, err = loaded.Bindings(s.kubeletRoot, s.bindingLimits); err != nil {
			return nil, s.refuseCreate(request.GetID(), "bundle_invalid", status.Error(codes.InvalidArgument, err.Error()))
		}
	}
	fingerprint := createFingerprint(bundleDir, loaded, kind, stdout, stderr, false)
	joinedFlight, transition, arrival, ends, err := s.captureCreateFlight(request.GetID(), fingerprint)
	if err != nil {
		return nil, s.refuseCreate(request.GetID(), "already_exists", serviceError(err))
	}
	unlock, err := s.awaitTaskTransition(ctx, request.GetID(), transition, taskEnder{})
	if err != nil {
		// Only the caller's own end: its observation, not a decision.
		return nil, serviceError(err)
	}
	// The steps that take s.mu again, the end of the admission and the release
	// of the task's transition, run only after a normal return: a panic under
	// s.mu skips them and ends the process.
	admitted := false
	response, createErr := func() (*task.CreateTaskResponse, error) {
		if err := s.beginCreateAdmission(); err != nil {
			return nil, s.refuseCreate(request.GetID(), "stopped", serviceError(err))
		}
		admitted = true
		var entry *taskEntry
		if joinedFlight != nil {
			var failed error
			var ended bool
			func() {
				s.mu.Lock()
				defer s.mu.Unlock()
				if !joinedFlight.uncertain {
					failed = joinedFlight.err
				}
				entry = joinedFlight.entry
				ended = transition.ends != ends
			}()
			switch {
			case failed != nil:
				return nil, serviceError(failed)
			case entry == nil && ended:
				// A Delete or Shutdown of the task came in between: the pending
				// Create this request captured is not sent again.
				return nil, serviceError(api.ErrFailedPrecondition)
			}
			// Else the Create is still to be made: its abort's result is
			// unknown, or whoever confirmed it (retryAborts or another Create)
			// changes nothing about this one.
		}
		if entry == nil {
			entry, err = s.createTask(ctx, request.GetID(), transition, arrival, bundleDir, bundleFD, bundleIdentity, loaded, bindings, kind, stdout, stderr, fingerprint)
		}
		if err != nil {
			return nil, serviceError(err)
		}
		return &task.CreateTaskResponse{Pid: uint32(max(entry.pid, 0))}, nil
	}()
	if admitted {
		s.endCreateAdmission()
	}
	unlock()
	return response, createErr
}

// captureCreateFlight records the pending Create, if there is one, that an exact
// public retry joins before it can wait behind a Delete or Shutdown transition,
// and in the same hold takes its reference to that transition, with the
// Create's arrival number on it, and counts the Deletes and Shutdowns that have
// passed under it. Only a retry that captured a pending Create is kept from
// sending it again by one that passes before its turn: with none left to
// capture, the same Create is a new one, in the ordinary order of a Create that
// comes while a Delete runs and follows it.
func (s *Service) captureCreateFlight(taskID, fingerprint string) (_ *createFlight, _ *taskTransition, arrival, ends int, _ error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	flight := s.creates[taskID]
	if flight != nil && flight.fingerprint != fingerprint {
		return nil, nil, 0, 0, api.ErrAlreadyExists
	}
	transition, arrival := s.arriveTaskTransitionLocked(taskID)
	return flight, transition, arrival, transition.ends, nil
}

// noteTaskEnd counts a Delete or Shutdown that holds the task's transition and
// has confirmed there is no pending Create left: a Create that captured one
// before does not send it again. A Create that captured none is not affected.
func (s *Service) noteTaskEnd(taskID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if transition := s.taskLocks[taskID]; transition != nil {
		transition.ends++
	}
}

func (s *Service) Start(ctx context.Context, request *task.StartRequest) (*task.StartResponse, error) {
	if request == nil || request.GetExecID() != "" {
		return nil, status.Error(codes.InvalidArgument, "exec IDs are unsupported")
	}
	snapshot, err := s.lookup(ctx, request.GetID())
	if err != nil {
		return nil, serviceError(err)
	}
	if err := s.manager.Start(ctx, snapshot.Key); err != nil {
		s.endFailedStartOutput(ctx, snapshot.Key)
		return nil, serviceError(err)
	}
	started, err := s.manager.State(ctx, snapshot.Key)
	if err != nil {
		// The task may have ended since, and another request be finishing its
		// outputs: what it logged has to reach containerd before this failure.
		wait, cancel := context.WithTimeout(ctx, s.outputGrace+s.outputDrainBudget)
		defer cancel()
		s.awaitTaskOutput(wait, snapshot.Key)
		return nil, serviceError(err)
	}
	s.seeSnapshot(started)
	return &task.StartResponse{Pid: uint32(max(started.TaskPID, 0))}, nil
}

// endFailedStartOutput ends the outputs of a task whose failed Start left its
// exit confirmed, and waits for that, or for a finishing another request has
// begun, until ctx ends, and for no longer than outputGrace+outputDrainBudget,
// the State it asks included. containerd closes its ends of the outputs as soon
// as it gets the failure, without reading them to their end, so what the task
// logged has to reach it before the answer.
func (s *Service) endFailedStartOutput(ctx context.Context, key api.TaskKey) {
	ctx, cancel := context.WithTimeout(ctx, s.outputGrace+s.outputDrainBudget)
	defer cancel()
	if snapshot, err := s.manager.State(ctx, key); err == nil {
		s.seeSnapshot(snapshot)
	}
	s.awaitTaskOutput(ctx, key)
}

func (s *Service) State(ctx context.Context, request *task.StateRequest) (*task.StateResponse, error) {
	if request == nil || request.GetExecID() != "" {
		return nil, status.Error(codes.InvalidArgument, "exec IDs are unsupported")
	}
	snapshot, err := s.lookup(ctx, request.GetID())
	if err != nil {
		return nil, serviceError(err)
	}
	return stateResponse(snapshot), nil
}

func (s *Service) Pids(ctx context.Context, request *task.PidsRequest) (*task.PidsResponse, error) {
	if request == nil {
		return nil, status.Error(codes.InvalidArgument, "missing pids request")
	}
	snapshot, err := s.lookup(ctx, request.GetID())
	if err != nil {
		return nil, serviceError(err)
	}
	if snapshot.TaskPID <= 0 || statusForManager(snapshot.State) == tasktypes.Status_STOPPED {
		return &task.PidsResponse{}, nil
	}
	return &task.PidsResponse{Processes: []*tasktypes.ProcessInfo{{Pid: uint32(snapshot.TaskPID)}}}, nil
}

func (s *Service) Kill(ctx context.Context, request *task.KillRequest) (*emptypb.Empty, error) {
	if request == nil || request.GetExecID() != "" {
		return nil, status.Error(codes.InvalidArgument, "exec IDs are unsupported")
	}
	snapshot, err := s.lookup(ctx, request.GetID())
	if err != nil {
		return nil, serviceError(err)
	}
	signal := request.GetSignal()
	if signal != 0 && signal != uint32(syscall.SIGTERM) && signal != uint32(syscall.SIGKILL) {
		return nil, status.Errorf(codes.InvalidArgument, "unsupported signal %d", signal)
	}
	if statusForManager(snapshot.State) == tasktypes.Status_STOPPED && snapshot.Exit != nil && snapshot.Exit.Confirmed && !snapshot.Exit.ExitedAt.IsZero() {
		return &emptypb.Empty{}, nil
	}
	callCtx, cancel := boundedContext(ctx, maxRPCContext)
	defer cancel()
	var deadline *int64
	if value, ok := callCtx.Deadline(); ok {
		unixMS := value.UnixMilli()
		deadline = &unixMS
	}
	if err := s.manager.Stop(callCtx, snapshot.Key, api.StopRequest{Signal: signal, DeadlineUnixMS: deadline}); err != nil {
		return nil, serviceError(err)
	}
	return &emptypb.Empty{}, nil
}

func (s *Service) Wait(ctx context.Context, request *task.WaitRequest) (*task.WaitResponse, error) {
	if request == nil || request.GetExecID() != "" {
		return nil, status.Error(codes.InvalidArgument, "exec IDs are unsupported")
	}
	snapshot, err := s.lookup(ctx, request.GetID())
	if err != nil {
		return nil, serviceError(err)
	}
	exit, err := s.waitExit(ctx, snapshot.Key)
	if err != nil {
		return nil, serviceError(err)
	}
	if !hasConfirmedExit(exit) {
		return nil, status.Error(codes.Unavailable, "manager returned no confirmed terminal evidence")
	}
	// The watch has begun the end of the outputs; Wait does not wait for it.
	return &task.WaitResponse{ExitStatus: uint32(max(int(exit.Code), 0)), ExitedAt: timestamppb.New(exit.ExitedAt)}, nil
}

func (s *Service) Delete(ctx context.Context, request *task.DeleteRequest) (*task.DeleteResponse, error) {
	if request == nil || request.GetExecID() != "" {
		return nil, status.Error(codes.InvalidArgument, "exec IDs are unsupported")
	}
	unlock, err := s.lockTaskTransition(ctx, request.GetID(), false)
	if err != nil {
		return nil, serviceError(err)
	}
	// The release of the task's transition takes s.mu: it runs only after a
	// normal return, so a panic under s.mu ends the process.
	response, err := func() (*task.DeleteResponse, error) {
		aborted, err := s.abortOrIgnorePending(ctx, request.GetID())
		if err != nil {
			return nil, serviceError(err)
		}
		s.noteTaskEnd(request.GetID())
		snapshot, err := s.lookupHeld(ctx, request.GetID())
		if aborted && taskGone(err) {
			return &task.DeleteResponse{}, nil
		}
		if err != nil {
			return nil, serviceError(err)
		}
		key := snapshot.Key
		if err := s.deleteHeld(ctx, snapshot); err != nil {
			return nil, serviceError(err)
		}
		// The exit carries the number of the task's last record, and the outputs
		// are finished only once: it is read before they are.
		exit := snapshot.Exit
		snapshot, err = s.manager.State(ctx, key)
		if err == nil {
			s.seeSnapshot(snapshot)
			exit = snapshot.Exit
		}
		s.closeTaskSink(ctx, key, exit)
		if err != nil {
			return nil, serviceError(err)
		}
		response := &task.DeleteResponse{Pid: uint32(max(snapshot.TaskPID, 0))}
		if snapshot.Exit != nil && snapshot.Exit.Confirmed {
			response.ExitStatus = uint32(max(int(snapshot.Exit.Code), 0))
			response.ExitedAt = timestamppb.New(snapshot.Exit.ExitedAt)
		}
		return response, nil
	}()
	unlock()
	return response, err
}

func (s *Service) Shutdown(ctx context.Context, request *task.ShutdownRequest) (*emptypb.Empty, error) {
	if request == nil {
		return &emptypb.Empty{}, nil
	}
	unlock, err := s.lockTaskTransition(ctx, request.GetID(), true)
	if err != nil {
		return nil, serviceError(err)
	}
	// The release of the task's transition takes s.mu: it runs only after a
	// normal return, so a panic under s.mu ends the process.
	err = s.shutdownHeld(ctx, request.GetID())
	s.mu.Lock()
	s.oweShutdownLocked(request.GetID())
	s.mu.Unlock()
	unlock()
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// shutdownHeld is Shutdown under the task's transition.
func (s *Service) shutdownHeld(ctx context.Context, taskID string) error {
	if _, err := s.abortOrIgnorePending(ctx, taskID); err != nil {
		return serviceError(err)
	}
	s.noteTaskEnd(taskID)
	snapshot, err := s.lookupHeld(ctx, taskID)
	if taskGone(err) {
		// An app which is gone while the sandbox's task is registered begins no
		// retirement: a retirement refuses every Create, of other IDs too, until
		// the Manager has answered it.
		s.mu.Lock()
		beside := taskID != s.sandboxID && s.tasks[s.sandboxID] != nil
		s.mu.Unlock()
		if beside {
			return nil
		}
		if retireErr := s.reconcileOwnSocketRetirement(ctx, taskID == s.sandboxID); retireErr != nil {
			if errors.Is(retireErr, api.ErrFailedPrecondition) || errors.Is(retireErr, api.ErrUnknownTask) {
				return nil
			}
			return serviceError(retireErr)
		}
		return nil
	}
	if err != nil {
		return serviceError(err)
	}
	if err := s.deleteHeld(ctx, snapshot); err != nil {
		return serviceError(err)
	}
	// As in Delete, for the last number; read before the task is finalized.
	exit := snapshot.Exit
	if exit == nil || !exit.Confirmed {
		if deleted, err := s.manager.State(ctx, snapshot.Key); err == nil {
			s.seeSnapshot(deleted)
			exit = deleted.Exit
		}
	}
	// The task is deleted: its outputs end also when it is not finalized.
	err = s.manager.FinalizeTask(ctx, snapshot.Key)
	s.closeTaskSink(ctx, snapshot.Key, exit)
	if err != nil {
		return serviceError(err)
	}
	if snapshot.TaskKind != api.TaskInfra {
		return nil
	}
	if err := s.reconcileOwnSocketRetirement(ctx, false); err != nil {
		return serviceError(err)
	}
	return nil
}

// oweShutdownLocked has retryAborts carry on a Shutdown of the sandbox's ID that
// left the retirement still to be begun. While the sandbox's task is registered
// it is only noted: what ends that task is still to come from the runtime.
func (s *Service) oweShutdownLocked(taskID string) {
	if taskID == s.sandboxID && !s.shutdownOwed && !s.closed && !s.retirementSettledLocked() {
		s.shutdownOwed = true
		if s.shutdownDueLocked() {
			s.startRetriesLocked(true)
		}
	}
}

// shutdownDueLocked reports an owed Shutdown which can be carried on now.
func (s *Service) shutdownDueLocked() bool {
	return s.shutdownOwed && s.tasks[s.sandboxID] == nil
}

// unregisterLocked drops the task's registration; an owed Shutdown which waited
// for the sandbox's task to go is carried on from here.
func (s *Service) unregisterLocked(taskID string) {
	delete(s.tasks, taskID)
	if taskID == s.sandboxID && s.shutdownDueLocked() {
		s.startRetriesLocked(true)
	}
}

// retryShutdown carries on the owed Shutdown. As retryAbort, it takes the
// task's transition only if it is free; while a Create of the sandbox's task is
// pending it leaves the pass to retryAbort, and while a Begin of the retirement
// is unanswered it waits for that answer.
func (s *Service) retryShutdown() {
	s.mu.Lock()
	if !s.shutdownDueLocked() || s.retirementAttempt != nil {
		s.mu.Unlock()
		return
	}
	var release func()
	if s.creates[s.sandboxID] == nil {
		release = s.takeFreeTransitionLocked(s.sandboxID)
	}
	s.mu.Unlock()
	if release == nil {
		return
	}
	ctx, cancel := context.WithTimeout(s.ctx, cleanupContextBudget)
	_ = s.shutdownHeld(ctx, s.sandboxID)
	cancel()
	release()
}

// retirementSettledLocked reports a Begin of the socket's retirement which has
// been answered and whose attempt stays, the answer a success or unknown:
// whoever asks again joins it, so no Shutdown is owed. A definite refusal takes
// its attempt away.
func (s *Service) retirementSettledLocked() bool {
	if s.retirementAttempt == nil {
		return false
	}
	select {
	case <-s.retirementAttempt.done:
		return true
	default:
		return false
	}
}

// sandboxEnding says that the sandbox's own ID is being shut down and its task
// is not registered. A call which joins an unanswered Begin shares what that
// Begin said.
func (s *Service) reconcileOwnSocketRetirement(ctx context.Context, sandboxEnding bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	// The caller's deadline bounds only this call's wait: the Begin attempt
	// below is shared by every Shutdown that joins it, and the retirement
	// deadline is the Manager's, returned in its record.
	deadline := time.Now().Add(cleanupContextBudget)
	if callerDeadline, ok := ctx.Deadline(); ok && callerDeadline.Before(deadline) {
		deadline = callerDeadline
	}
	waitCtx, cancelWait := context.WithDeadline(ctx, deadline)
	defer cancelWait()
	hold, err := s.lockRetirementBegin(waitCtx)
	if err != nil {
		return err
	}
	s.mu.Lock()
	if attempt := s.retirementAttempt; attempt != nil {
		s.mu.Unlock()
		hold.unlock()
		return s.waitRetirementBegin(waitCtx, attempt)
	}
	s.mu.Unlock()
	if err := s.beginRetirement(waitCtx); err != nil {
		s.mu.Lock()
		s.retiring = false
		s.mu.Unlock()
		hold.unlock()
		return err
	}
	// The attempt belongs to the Service, not to the caller that starts it: it
	// ends with the Service or its own budget, so a joined caller never takes
	// the starter's cancellation as the answer.
	lifetime := s.ctx
	if lifetime == nil {
		lifetime = context.Background()
	}
	callCtx, cancel := context.WithTimeout(withTaskHandler(lifetime, ctx), cleanupContextBudget)
	attempt := &retirementBeginAttempt{done: make(chan struct{})}
	s.mu.Lock()
	s.retirementAttempt = attempt
	s.mu.Unlock()
	retained := s.manager.BeginTaskServiceSocketRetirementRetained(callCtx, sandboxEnding)
	go s.observeRetirementBegin(attempt, retained, cancel)
	hold.unlock()
	return s.waitRetirementBegin(waitCtx, attempt)
}

func (s *Service) waitRetirementBegin(ctx context.Context, attempt *retirementBeginAttempt) error {
	if err := requestEnded(ctx); err != nil {
		return err
	}
	select {
	case <-attempt.done:
		if err := requestEnded(ctx); err != nil {
			return err
		}
		if attempt.err == nil {
			if s.ctx == nil || s.ctx.Err() != nil {
				return api.ErrResultUnknown
			}
			select {
			case <-s.clientGone:
				return api.ErrResultUnknown
			default:
			}
			select {
			case <-s.manager.Done():
				return api.ErrResultUnknown
			default:
			}
			if !time.Now().Before(attempt.record.Deadline) {
				return context.DeadlineExceeded
			}
		}
		return attempt.err
	case <-ctx.Done():
		return requestEnded(ctx)
	}
}

// requestEnded is why ctx's request is over, nil while it is not: its deadline
// is read from the clock, as ctx's own timer can fire after it.
func requestEnded(ctx context.Context) error {
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return ctx.Err()
}

func (s *Service) observeRetirementBegin(attempt *retirementBeginAttempt, retained <-chan api.TaskServiceRetirementOutcome, cancel context.CancelFunc) {
	result := <-retained
	cancel()
	s.mu.Lock()
	live := s.ctx != nil && s.ctx.Err() == nil
	select {
	case <-s.clientGone:
		live = false
	default:
	}
	select {
	case <-s.manager.Done():
		live = false
	default:
	}
	if result.Err == nil && (!matchesRetiringTaskServiceSocket(result.Record, s.address, s.sandboxID, s.socket, s.run) || result.Record.Deadline.IsZero() || result.Record.Deadline.UnixNano() != result.Record.DeadlineUnixNanos) {
		result.Err = api.ErrProtocol
		result.Definitive = false
	}
	if result.Err == nil && result.Definitive && live {
		s.retirementDeadline = result.Record.Deadline
		attempt.record = result.Record
	} else if result.Err != nil && result.Definitive && live {
		s.retiring = false
		s.retirementDeadline = time.Time{}
		s.retirementAttempt = nil
	} else if result.Err == nil {
		result.Err = api.ErrResultUnknown
	}
	attempt.err = result.Err
	close(attempt.done)
	if s.retirementSettledLocked() {
		s.shutdownOwed = false
	}
	s.mu.Unlock()
	if result.Err == nil && live {
		s.scheduleRetirement()
	}
}

// beginOwnSocketRetirement uses one absolute deadline across the Manager's
// first successful retirement Begin and every later local retirement step.
// Failed Begin calls do not pin a deadline, so a still-live infra task can
// reject an early attempt without shortening a later legitimate retirement.
func (s *Service) beginOwnSocketRetirement(parent context.Context, bound socketIdentity) (context.Context, context.CancelFunc, api.TaskServiceSocketRecord, error) {
	if parent == nil {
		parent = context.Background()
	}
	if err := parent.Err(); err != nil {
		return nil, nil, api.TaskServiceSocketRecord{}, err
	}
	hold, err := s.lockRetirementBegin(parent)
	if err != nil {
		return nil, nil, api.TaskServiceSocketRecord{}, err
	}
	defer hold.unlock()
	return s.beginOwnSocketRetirementLocked(parent, bound)
}

// retirementHold is the hold on the retirement gate; unlock takes the one token
// this hold's lockRetirementBegin put in, so it does not wait.
type retirementHold struct{ gate chan struct{} }

func (h retirementHold) unlock() { <-h.gate }

// Serialize admission closure and Begin with deadline publication.
func (s *Service) lockRetirementBegin(parent context.Context) (retirementHold, error) {
	s.retirementBeginOnce.Do(func() {
		if s.retirementBeginGate == nil {
			s.retirementBeginGate = make(chan struct{}, 1)
		}
	})
	gate := s.retirementBeginGate
	select {
	case gate <- struct{}{}:
	case <-parent.Done():
		return retirementHold{}, requestEnded(parent)
	}
	if err := requestEnded(parent); err != nil {
		<-gate
		return retirementHold{}, err
	}
	return retirementHold{gate: gate}, nil
}

func (s *Service) beginOwnSocketRetirementLocked(parent context.Context, bound socketIdentity) (context.Context, context.CancelFunc, api.TaskServiceSocketRecord, error) {
	s.mu.Lock()
	deadline := s.retirementDeadline
	s.mu.Unlock()

	var callCtx context.Context
	var cancel context.CancelFunc
	if deadline.IsZero() {
		return nil, nil, api.TaskServiceSocketRecord{}, api.ErrFailedPrecondition
	}
	callCtx, cancel = context.WithDeadline(parent, deadline)
	rpcCtx := callCtx
	if s.diag != nil {
		rpcCtx = context.WithValue(callCtx, managerRPCSocketCheckKey{}, func(record api.TaskServiceSocketRecord) bool {
			return matchesRetiringTaskServiceSocket(record, s.address, s.sandboxID, bound, s.run)
		})
	}
	record, err := s.manager.BeginTaskServiceSocketRetirement(rpcCtx)
	if err != nil {
		cancel()
		return nil, nil, api.TaskServiceSocketRecord{}, err
	}
	// A Manager that took over the retirement answers with a fresh bound of its
	// own; only the retirement it committed must echo the deadline held here.
	if !record.ManagerRetires && record.DeadlineUnixNanos != deadline.UnixNano() {
		cancel()
		return nil, nil, api.TaskServiceSocketRecord{}, api.ErrProtocol
	}
	return callCtx, cancel, record, nil
}

func (s *Service) CloseIO(_ context.Context, request *task.CloseIORequest) (*emptypb.Empty, error) {
	if request == nil || request.GetExecID() != "" || request.GetStdin() {
		return nil, status.Error(codes.Unimplemented, "stdin and exec IO are not supported")
	}
	return &emptypb.Empty{}, nil
}

func (*Service) Pause(context.Context, *task.PauseRequest) (*emptypb.Empty, error) {
	return nil, status.Error(codes.Unimplemented, "Pause is not supported")
}

func (*Service) Resume(context.Context, *task.ResumeRequest) (*emptypb.Empty, error) {
	return nil, status.Error(codes.Unimplemented, "Resume is not supported")
}

func (*Service) Checkpoint(context.Context, *task.CheckpointTaskRequest) (*emptypb.Empty, error) {
	return nil, status.Error(codes.Unimplemented, "Checkpoint is not supported")
}

func (*Service) Exec(context.Context, *task.ExecProcessRequest) (*emptypb.Empty, error) {
	return nil, status.Error(codes.Unimplemented, "Exec is not supported")
}

func (*Service) ResizePty(context.Context, *task.ResizePtyRequest) (*emptypb.Empty, error) {
	return nil, status.Error(codes.Unimplemented, "ResizePty is not supported")
}

func (s *Service) Connect(ctx context.Context, request *task.ConnectRequest) (*task.ConnectResponse, error) {
	if request == nil {
		return nil, status.Error(codes.InvalidArgument, "missing connect request")
	}
	snapshot, err := s.lookup(ctx, request.GetID())
	if err != nil {
		return nil, serviceError(err)
	}
	return &task.ConnectResponse{ShimPid: uint32(os.Getpid()), TaskPid: uint32(max(snapshot.TaskPID, 0)), Version: version.Version}, nil
}

func (s *Service) lookup(ctx context.Context, taskID string) (api.Snapshot, error) {
	if err := bundle.ValidateID(taskID); err != nil {
		return api.Snapshot{}, api.ErrUnknownTask
	}
	snapshot, err := s.manager.LookupTask(ctx, taskID)
	if err == nil {
		s.seeSnapshot(snapshot)
	}
	return snapshot, err
}

func (s *Service) beginCreateAdmission() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.retiring || s.closed {
		return api.ErrFailedPrecondition
	}
	s.createActive++
	return nil
}

// taskGone reports an answer of the Manager that it has no such task any more.
func taskGone(err error) bool {
	return errors.Is(err, api.ErrUnknownTask) || errors.Is(err, api.ErrTaskFinalized)
}

// lookupHeld is lookup under the task's transition, for a Delete or a Shutdown.
// A registered task that the Manager no longer knows is forgotten: no Create
// registered another since. Of an ID the Manager no longer knows the answer
// comes after its outputs have ended: the service can have forgotten the task on
// its own while its output was still ending. A wait that ctx ends first is the
// error instead.
func (s *Service) lookupHeld(ctx context.Context, taskID string) (api.Snapshot, error) {
	snapshot, err := s.lookup(ctx, taskID)
	if taskGone(err) {
		s.mu.Lock()
		entry := s.tasks[taskID]
		s.mu.Unlock()
		if entry != nil {
			s.closeTaskSink(ctx, entry.key, nil)
		}
		if waitErr := s.awaitEarlierOutputs(ctx, taskID); waitErr != nil {
			return snapshot, waitErr
		}
	}
	return snapshot, err
}

// deleteHeld has the Manager delete the task of snapshot, under the task's
// transition. One that is gone since the snapshot is forgotten here too.
func (s *Service) deleteHeld(ctx context.Context, snapshot api.Snapshot) error {
	err := s.manager.Delete(ctx, snapshot.Key)
	if taskGone(err) {
		s.closeTaskSink(ctx, snapshot.Key, snapshot.Exit)
	}
	return err
}

// taskEnder is a Delete or Shutdown that takes a task's transition: its arrival
// number, and whether it is a Shutdown. The zero value is any other request.
type taskEnder struct {
	arrival  int
	shutdown bool
}

func (s *Service) lockTaskTransition(ctx context.Context, taskID string, shutdown bool) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := bundle.ValidateID(taskID); err != nil {
		return func() {}, nil
	}
	s.mu.Lock()
	transition, arrival := s.arriveTaskTransitionLocked(taskID)
	s.mu.Unlock()
	return s.awaitTaskTransition(ctx, taskID, transition, taskEnder{arrival: arrival, shutdown: shutdown})
}

// arriveTaskTransitionLocked takes a request's reference to the task's
// transition and numbers the requests in the order they take it, which need not
// be the order their calls were received in.
func (s *Service) arriveTaskTransitionLocked(taskID string) (*taskTransition, int) {
	transition := s.referTaskTransitionLocked(taskID)
	transition.arrived++
	return transition, transition.arrived
}

// referTaskTransitionLocked takes a reference to the task's transition.
func (s *Service) referTaskTransitionLocked(taskID string) *taskTransition {
	if s.taskLocks == nil {
		s.taskLocks = make(map[string]*taskTransition)
	}
	transition := s.taskLocks[taskID]
	if transition == nil {
		transition = &taskTransition{gate: make(chan struct{}, 1)}
		s.taskLocks[taskID] = transition
	}
	transition.refs++
	return transition
}

// awaitTaskTransition takes the transition the caller has a reference to, until
// ctx ends. It returns its release, which gives up the reference; on an error
// the reference is already given up, and that ender had no turn is recorded.
func (s *Service) awaitTaskTransition(ctx context.Context, taskID string, transition *taskTransition, ender taskEnder) (func(), error) {
	select {
	case transition.gate <- struct{}{}:
	default:
		select {
		case transition.gate <- struct{}{}:
		case <-ctx.Done():
			s.releaseTaskTransition(taskID, transition, ender)
			return nil, requestEnded(ctx)
		}
	}
	if err := requestEnded(ctx); err != nil {
		// Recorded before the gate is free: a Create waiting for it sees it.
		s.releaseTaskTransition(taskID, transition, ender)
		<-transition.gate
		// A clock set back meanwhile can answer nil now, and the gate is given up.
		if ended := requestEnded(ctx); ended != nil {
			err = ended
		}
		return nil, err
	}
	return func() {
		<-transition.gate
		s.releaseTaskTransition(taskID, transition, taskEnder{})
	}, nil
}

// releaseTaskTransition gives up a reference and, in the same hold, records the
// gaveUp that ended without its turn: no Create registers between the two.
func (s *Service) releaseTaskTransition(taskID string, transition *taskTransition, gaveUp taskEnder) {
	s.mu.Lock()
	defer s.mu.Unlock()
	transition.gaveUp = max(transition.gaveUp, gaveUp.arrival)
	if gaveUp.shutdown {
		s.oweShutdownLocked(taskID)
	}
	transition.refs--
	if transition.refs == 0 && s.taskLocks[taskID] == transition {
		delete(s.taskLocks, taskID)
	}
}

func (s *Service) endCreateAdmission() {
	s.mu.Lock()
	s.createActive--
	s.mu.Unlock()
	select {
	case s.createChange <- struct{}{}:
	default:
	}
}

func (s *Service) beginRetirement(ctx context.Context) error {
	s.mu.Lock()
	s.retiring = true
	s.mu.Unlock()

	waitCtx, cancel := boundedContext(ctx, cleanupContextBudget)
	defer cancel()
	for {
		if err := requestEnded(waitCtx); err != nil {
			return err
		}
		s.mu.Lock()
		idle := s.createActive == 0
		s.mu.Unlock()
		if err := requestEnded(waitCtx); err != nil {
			return err
		}
		if idle {
			return nil
		}
		select {
		case <-s.createChange:
		case <-waitCtx.Done():
			return requestEnded(waitCtx)
		}
	}
}

// createTask is called with the task's transition held; arrival is the Create's
// number on it.
func (s *Service) createTask(ctx context.Context, taskID string, transition *taskTransition, arrival int, bundleDir string, bundleFD *os.File, bundleIdentity bundleDirectoryIdentity, loaded bundle.Bundle, bindings *bundle.Bindings, kind api.TaskKind, stdout, stderr, fingerprint string) (*taskEntry, error) {
	s.mu.Lock()
	if existing := s.tasks[taskID]; existing != nil {
		s.mu.Unlock()
		// The Manager can have deleted the task without this service being
		// told: it is asked, and a task it no longer has is forgotten.
		snapshot, err := s.manager.State(ctx, existing.key)
		if err != nil && !taskGone(err) {
			return nil, err
		}
		if err == nil && snapshot.State != api.StateDeleted {
			s.seeSnapshot(snapshot)
			if existing.fingerprint != fingerprint {
				return nil, api.ErrAlreadyExists
			}
			return existing, nil
		}
		s.closeTaskSink(ctx, existing.key, snapshot.Exit)
		s.mu.Lock()
	}
	flight := s.creates[taskID]
	if flight != nil {
		if flight.fingerprint != fingerprint {
			s.mu.Unlock()
			return nil, api.ErrAlreadyExists
		}
		// The caller holds the task's transition, so this flight is one whose
		// abort's result is unknown. A Create whose AbortCreate was sent is
		// never sent again under its sequence: the abort is confirmed first,
		// and the retry is a new Create.
		s.mu.Unlock()
		if _, err := s.abortOrIgnorePending(ctx, taskID); err != nil {
			return nil, err
		}
		s.mu.Lock()
	}
	if err := requestEnded(ctx); err != nil {
		// The request can have ended above. No flight is put there for it: its
		// failure would be the answer of a Create which joins it.
		s.mu.Unlock()
		return nil, err
	}
	if s.closed {
		// close has taken the registers: no flight is put there after it.
		s.mu.Unlock()
		s.recordCreateRefusal(taskID, 0, "stopped", api.StageAdmission)
		return nil, api.ErrFailedPrecondition
	}
	if s.sequence == ^uint64(0) {
		s.mu.Unlock()
		s.recordCreateRefusal(taskID, 0, "resource_exhausted", api.StageAdmission)
		return nil, api.ErrResourceExhausted
	}
	s.sequence++
	flight = &createFlight{fingerprint: fingerprint, sequence: s.sequence, infra: kind == api.TaskInfra}
	s.creates[taskID] = flight
	if s.createSubmitGate == nil {
		s.createSubmitGate = make(chan struct{}, 1)
	}
	submitGate := s.createSubmitGate
	sequence := flight.sequence
	s.mu.Unlock()

	var sink *stdio.Sink
	if stdout != "" || stderr != "" {
		// An earlier task of this ID can have written to the same FIFOs: they
		// are opened again once its output has ended, or two writers would share
		// them.
		if err := s.awaitEarlierOutputs(ctx, taskID); err != nil {
			s.finishCreate(taskID, flight, nil, err, false)
			return nil, err
		}
		var err error
		sink, err = stdio.Open(s.ctx, stdio.Paths{Root: s.stdioRoot(stdout, stderr), Stdout: stdout, Stderr: stderr})
		if err != nil {
			s.warnStdioOpen(taskID, sequence, err)
			s.finishCreate(taskID, flight, nil, err, false)
			return nil, err
		}
	}
	out := newTaskOutput(sink)
	identity := api.BundleIdentity{
		Directory: api.BundleFileIdentity(loaded.Identity.Directory),
		Config:    api.BundleFileIdentity(loaded.Identity.Config), ConfigSHA256: loaded.Identity.ConfigSHA256,
	}
	request := api.CreateRequest{
		OwnerSession:   s.owner.Session,
		TaskID:         taskID,
		SandboxID:      s.sandboxID,
		BundleDir:      bundleDir,
		BundleIdentity: &identity, AnnotationFamily: loaded.AnnotationFamily,
		TaskKind:     kind,
		BundleDigest: loaded.Digest,
		CodeUTF8:     string(loaded.Code()),
		// HeapBytes stays 0: the heap of an app task is the Manager's.
		Stdout:   stdout,
		Stderr:   stderr,
		Terminal: false,
	}
	if kind == api.TaskApp {
		request.Env = loaded.Environment()
		request.Bindings = bindings
	}
	callCtx, cancel := boundedContext(ctx, maxRPCContext)
	var created api.Created
	needsAbort := false
	// localRefusal is the reason of a failure that is this service's own
	// decision, before the Manager was asked (a Manager refusal is the
	// Manager's record).
	localRefusal := ""
	createErr := func() error {
		// The Manager dispatches requests concurrently, so hold the gate
		// through the attempt's result.
		select {
		case submitGate <- struct{}{}:
		case <-callCtx.Done():
			return callCtx.Err()
		}
		defer func() { <-submitGate }()
		if err := callCtx.Err(); err != nil {
			return err
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			localRefusal = "stopped"
			return api.ErrFailedPrecondition
		}
		// Already given up (see the registration below): a task sent now would
		// only be aborted, and an infra task's end takes the sandbox with it.
		if transition.gaveUp > arrival {
			s.mu.Unlock()
			localRefusal = "create_aborted"
			return api.ErrFailedPrecondition
		}
		// Asked in the hold of the gate, which the infra task's Create holds
		// while the Manager decides it.
		if s.infraUnsettledLocked(flight) {
			s.mu.Unlock()
			localRefusal = "not_ready"
			return status.Error(codes.Unavailable, "runv8: the sandbox's task is not registered yet; a retry can succeed")
		}
		if sequence < s.lastCreateSubmitted {
			if s.sequence == ^uint64(0) {
				s.mu.Unlock()
				localRefusal = "resource_exhausted"
				return api.ErrResourceExhausted
			}
			s.sequence++
			sequence = s.sequence
			flight.sequence = sequence
		}
		s.lastCreateSubmitted = sequence
		// From here the task may exist and write records or end: its output is
		// found by the key it will have.
		s.outputs[s.outputKey(taskID, sequence)] = out
		s.mu.Unlock()
		request.CreateSequence = sequence
		var err error
		created, err = s.manager.Create(callCtx, request)
		// Once submitted, a failed Create may have been recorded.
		needsAbort = true
		return err
	}()
	cancel()
	if createErr != nil {
		if !needsAbort {
			if localRefusal != "" {
				s.recordCreateRefusal(taskID, sequence, localRefusal, api.StageDispatch)
			}
			s.finishCreate(taskID, flight, out, createErr, false)
			return nil, createErr
		}
		cleanupCtx, cleanupCancel := context.WithTimeout(withTaskHandler(context.Background(), ctx), cleanupContextBudget)
		cleanupErr := s.abortCreate(cleanupCtx, taskID, flight)
		cleanupCancel()
		if errors.Is(cleanupErr, api.ErrUnknownTask) {
			// The live owner's manager has no record for this sequence: it
			// rejected the Create before recording it, so nothing remains to
			// abort and the rejection itself is the Create result.
			cleanupErr = nil
		}
		if cleanupErr != nil {
			// The Create's own cause (the Manager's refusal) and the abort's
			// outcome stay apart in the joined error; the answer says the
			// cleanup is unresolved.
			joined := errors.Join(createErr, fmt.Errorf("abort original Create sequence %d: %w", sequence, cleanupErr))
			uncertain := api.NewRefusal(api.ReasonCleanupUncertain, api.StageCleanup, joined)
			s.recordCreateRefusal(taskID, sequence, api.ReasonCleanupUncertain, api.StageCleanup)
			s.finishCreate(taskID, flight, out, uncertain, true)
			return nil, uncertain
		}
		s.finishCreate(taskID, flight, out, createErr, false)
		return nil, createErr
	}
	key := api.TaskKey{TaskID: taskID, Generation: created.Generation}
	if key != s.outputKey(taskID, sequence) {
		cleanupCtx, cleanupCancel := context.WithTimeout(withTaskHandler(context.Background(), ctx), cleanupContextBudget)
		cleanupErr := s.abortCreate(cleanupCtx, taskID, flight)
		cleanupCancel()
		// The Manager's answer is not a valid generation: this service's own
		// decision, protocol_error once its cleanup is resolved.
		refused := api.NewRefusal(api.ReasonProtocolError, api.StageCommit, errors.Join(api.ErrProtocol, cleanupErr))
		if cleanupErr != nil {
			refused = api.NewRefusal(api.ReasonCleanupUncertain, api.StageCleanup, refused)
		}
		s.recordCreateRefusal(taskID, sequence, refused.Reason, refused.Stage)
		s.finishCreate(taskID, flight, out, refused, cleanupErr != nil)
		return nil, refused
	}
	entry := &taskEntry{key: key, observedState: tasktypes.Status_CREATED, fingerprint: fingerprint, pid: created.TaskPID}
	err := publishAddressPinned(bundleFD, bundleDir, bundleIdentity, ttrpcAddress(s.address))
	reason := "publish_failed"
	if err == nil {
		// The Service can have closed meanwhile, and the runtime can have given
		// this Create up: both are read in the hold that registers the task.
		s.mu.Lock()
		given := requestEnded(ctx)
		if given == nil && transition.gaveUp > arrival {
			// A Delete or Shutdown which came after this Create ended before its
			// turn: nothing says that the runtime sends it again.
			given = api.ErrFailedPrecondition
		}
		switch {
		case s.closed:
			reason, err = "stopped", api.ErrFailedPrecondition
		case given != nil:
			reason, err = "create_aborted", given
		default:
			// Only an exit seen while the Create was pending has begun its output's end.
			if out.ending {
				entry.observedState = tasktypes.Status_STOPPED
			}
			s.tasks[taskID] = entry
			if taskID == s.sandboxID {
				// What ends this task is still to come from the runtime.
				s.shutdownOwed = false
			}
			// An app is followed from here to the end of its record: the
			// runtime need not call anything for it again.
			if kind == api.TaskApp {
				s.watchLocked(ctx, key).followed = true
			}
			delete(s.creates, taskID)
			flight.entry, flight.err, flight.uncertain = entry, nil, false
			s.mu.Unlock()
			return entry, nil
		}
		s.mu.Unlock()
	}
	cleanupCtx, cleanupCancel := context.WithTimeout(withTaskHandler(context.Background(), ctx), cleanupContextBudget)
	cleanupErr := s.abortCreate(cleanupCtx, taskID, flight)
	cleanupCancel()
	// Only a failed publication is answered as an internal error: a closed
	// Service and a Create given up answer with their own cause.
	var refused error = api.NewRefusal(api.ReasonInternalError, api.StageCommit, errors.Join(err, cleanupErr))
	if reason != "publish_failed" {
		refused = errors.Join(err, cleanupErr)
	}
	stage := api.StageCommit
	if cleanupErr != nil {
		refused = api.NewRefusal(api.ReasonCleanupUncertain, api.StageCleanup, refused)
		reason, stage = api.ReasonCleanupUncertain, api.StageCleanup
	}
	s.recordCreateRefusal(taskID, sequence, reason, stage)
	s.finishCreate(taskID, flight, out, refused, cleanupErr != nil)
	return nil, refused
}

// infraUnsettledLocked reports that the Create of the sandbox's infra task,
// other than flight's own, has neither registered its task nor had its abort
// confirmed. A task created beside it would keep the Manager from retiring the
// infra task, should that Create fail.
func (s *Service) infraUnsettledLocked(flight *createFlight) bool {
	for _, other := range s.creates {
		if other != flight && other.infra {
			return true
		}
	}
	return false
}

// finishCreate ends a Create that registered no task, and releases its output,
// unless the result of its abort is unknown: the task may still run, so the
// flight and the output stay until a later abort is confirmed or the service
// closes. out is nil if the FIFOs did not open.
func (s *Service) finishCreate(taskID string, flight *createFlight, out *taskOutput, err error, uncertain bool) {
	if !uncertain {
		s.releaseOutput(s.outputKey(taskID, flight.sequence), out)
	}
	s.mu.Lock()
	flight.err, flight.uncertain = err, uncertain
	if !uncertain && s.creates[taskID] == flight {
		delete(s.creates, taskID)
	}
	if uncertain && !s.closed {
		// The delays grew for flights that are settled: not this one's.
		s.startRetriesLocked(!s.otherUncertainLocked(flight))
	}
	s.mu.Unlock()
}

// startRetriesLocked starts retryAborts, or, with again, has the running one
// start its delays again.
func (s *Service) startRetriesLocked(again bool) {
	if s.abortRetries == nil {
		s.abortRetries = make(chan struct{}, 1)
		go s.retryAborts(s.abortRetries)
	} else if again {
		select {
		case s.abortRetries <- struct{}{}:
		default:
		}
	}
}

// otherUncertainLocked reports a Create other than flight's whose abort's
// result is unknown.
func (s *Service) otherUncertainLocked(flight *createFlight) bool {
	for _, other := range s.creates {
		if other != flight && other.uncertain {
			return true
		}
	}
	return false
}

// retryAborts aborts again every Create whose abort's result is unknown, and
// then carries on an owed Shutdown, in passes, until there is neither such a
// Create nor a Shutdown that can be carried on now, or the service closes. It
// is one goroutine for the service. The delay before a pass doubles
// (abortRetryFirst, abortRetryMax) and starts again when a send on again asks,
// or once nothing the last pass took is left. A pass waits for no task's
// transition: a task that a request holds is left to a later pass.
func (s *Service) retryAborts(again <-chan struct{}) {
	delay := abortRetryFirst
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-again:
			delay = abortRetryFirst
			continue
		case <-time.After(delay):
		}
		taken := make(map[*createFlight]string)
		s.mu.Lock()
		select {
		case <-again:
			// Asked as the timer fired: that flight waits its delay all the same.
			s.mu.Unlock()
			delay = abortRetryFirst
			continue
		default:
		}
		for taskID, flight := range s.creates {
			if flight.uncertain {
				taken[flight] = taskID
			}
		}
		owed := s.shutdownDueLocked()
		s.mu.Unlock()
		for flight, taskID := range taken {
			if s.ctx.Err() != nil {
				return
			}
			s.retryAbort(taskID, flight)
		}
		s.retryShutdown()
		left, old := false, false
		s.mu.Lock()
		if s.shutdownDueLocked() {
			left, old = true, owed
		}
		for _, flight := range s.creates {
			if flight.uncertain {
				_, was := taken[flight]
				left, old = true, old || was
			}
		}
		if !left {
			s.abortRetries = nil
		}
		s.mu.Unlock()
		if !left {
			return
		}
		delay = min(2*delay, abortRetryMax)
		if !old {
			delay = abortRetryFirst
		}
	}
}

// retryAbort aborts flight again, if it is still the pending Create of its task
// and no request has the task's transition or waits for it.
func (s *Service) retryAbort(taskID string, flight *createFlight) {
	s.mu.Lock()
	if s.creates[taskID] != flight || !flight.uncertain {
		s.mu.Unlock()
		return
	}
	release := s.takeFreeTransitionLocked(taskID)
	s.mu.Unlock()
	if release == nil {
		return
	}
	_, _ = s.abortOrIgnorePending(s.ctx, taskID)
	release()
}

// takeFreeTransitionLocked takes the task's transition if no request has it or
// waits for it, and returns its release, which is called with s.mu released;
// nil otherwise.
func (s *Service) takeFreeTransitionLocked(taskID string) func() {
	if s.taskLocks[taskID] != nil {
		return nil
	}
	transition := s.referTaskTransitionLocked(taskID)
	transition.gate <- struct{}{} // made here, so free
	return func() {
		<-transition.gate
		s.releaseTaskTransition(taskID, transition, taskEnder{})
	}
}

// The abort of a pending Create is asked again on the same flight: by Delete,
// Shutdown, a Create of the same ID and retryAborts.
func (s *Service) abortCreate(ctx context.Context, taskID string, flight *createFlight) error {
	attemptCtx := ctx
	if s.diag != nil {
		s.mu.Lock()
		flight.abortCalls++
		attempt := flight.abortCalls
		s.mu.Unlock()
		attemptCtx = context.WithValue(ctx, managerRPCAttemptKey{}, attempt)
	}
	return s.manager.AbortCreate(attemptCtx, s.owner.Session, flight.sequence, taskID)
}

// The result is true only when this call confirmed AbortCreate for the exact
// pending transaction. A later request for an unknown ID cannot reuse it.
// Confirmed means that the Manager has taken the task over: it has ended it, or
// ends and finalizes it without another request.
func (s *Service) abortOrIgnorePending(ctx context.Context, taskID string) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	// The caller holds the task's transition, as its Create did: a flight
	// found here is one whose abort's result is unknown.
	s.mu.Lock()
	flight := s.creates[taskID]
	s.mu.Unlock()
	if flight == nil {
		return false, nil
	}
	cleanupCtx, cancel := boundedContext(ctx, cleanupContextBudget)
	err := s.abortCreate(cleanupCtx, taskID, flight)
	cancel()
	if errors.Is(err, api.ErrUnknownTask) {
		// The Manager has no record for this sequence, and none is made
		// later: its Create is never sent again.
		err = nil
	}
	s.mu.Lock()
	if err != nil {
		s.mu.Unlock()
		return false, err
	}
	// The flight stays marked uncertain: a Create that captured it goes on as
	// though it had confirmed the abort itself, unless a Delete or Shutdown
	// passes before its turn (noteTaskEnd).
	delete(s.creates, taskID)
	key := s.outputKey(taskID, flight.sequence)
	out := s.outputs[key]
	s.mu.Unlock()
	s.releaseOutput(key, out)
	return true, nil
}

// closeTaskSink finishes the task's outputs, waiting until ctx ends at most,
// and then forgets the task. Only the finishing ends the outputs: one still
// running stays routable and is forgotten when it ends. exit is the task's
// exit, when one is known.
func (s *Service) closeTaskSink(ctx context.Context, key api.TaskKey, exit *api.Exit) {
	if ctx == nil {
		ctx = context.Background()
	}
	done := s.finishTaskOutput(key, exit)
	select {
	case <-done:
	case <-ctx.Done():
	}
	s.mu.Lock()
	s.forgetLocked(key)
	s.mu.Unlock()
}

// awaitForwardedEvents sends one barrier to forwardEvents and waits for its
// release, until the forwarder has returned, the sink has ended or the
// deadline has passed.
func (s *Service) awaitForwardedEvents(key api.TaskKey, sinkDone, expired <-chan struct{}) {
	if s.outputBarriers == nil {
		return
	}
	barrier := &outputBarrier{key: key, released: make(chan struct{})}
	select {
	case s.outputBarriers <- barrier:
	case <-s.forwardDone:
		return
	case <-sinkDone:
		return
	case <-expired:
		return
	}
	select {
	case <-barrier.released:
	case <-s.forwardDone:
	case <-sinkDone:
	case <-expired:
	}
}

// endForwarding is the forwarder's return path: it reports that the
// forwarder has returned.
func (s *Service) endForwarding() {
	if s.forwardDone != nil {
		select {
		case <-s.forwardDone:
		default:
			close(s.forwardDone)
		}
	}
}

func (s *Service) forwardEvents() {
	logs := s.manager.Logs()
	defer s.endForwarding()
	for {
		// A barrier is served before the next line: the finishing task's
		// lines held now are routed at once, in their order.
		for taking := true; taking; {
			select {
			case barrier := <-s.outputBarriers:
				s.serveBarrier(logs, barrier)
			default:
				taking = false
			}
		}
		closed := logs.Closed()
		if item, ok := logs.Next(); ok {
			s.routeLog(item)
			continue
		}
		if closed {
			if s.managerEndpoint != nil {
				s.managerEndpoint.endpointClosed()
			}
			select {
			case <-s.clientGone:
			default:
				close(s.clientGone)
			}
			return
		}
		select {
		case <-s.ctx.Done():
			return
		case barrier := <-s.outputBarriers:
			s.serveBarrier(logs, barrier)
		case <-logs.Wait():
		}
	}
}

func (s *Service) serveBarrier(logs *logbuf.Buffer[api.TaskKey], barrier *outputBarrier) {
	for _, item := range logs.Take(barrier.key) {
		s.routeLog(item)
	}
	close(barrier.released)
}

// routeLog writes a console record to its task's sink, or counts it as
// dropped. The sink reports in the Pod's log the records whose numbers it
// never sees. A Start can overlap its task's Create: the output is there from
// when the Create is sent.
func (s *Service) routeLog(item logbuf.Item[api.TaskKey]) {
	var sink *stdio.Sink
	s.mu.Lock()
	out := s.outputs[item.Key]
	if out != nil {
		sink = out.sink
	}
	s.mu.Unlock()
	switch {
	case out == nil:
		s.countLogDrop(dropNoEntry, nil, 1)
	case sink == nil:
		s.countLogDrop(dropNoSink, &out.drops, 1)
	default:
		// The Host sends one console call without a terminator; the
		// sink appends the LF after its size cut. Other errors
		// (invalid UTF-8 or level) are input rejections, not drops.
		switch err := sink.Write(stdio.LogEvent{Level: level(item.Stderr), Seq: item.Seq, Message: item.Message}); {
		case errors.Is(err, stdio.ErrClosed):
			s.countLogDrop(dropSinkClosed, &out.drops, 1)
		case errors.Is(err, stdio.ErrSequence):
			s.countLogDrop(dropOutOfOrder, &out.drops, 1)
		}
	}
}

func level(stderr bool) api.LogLevel {
	if stderr {
		return api.LogStderr
	}
	return api.LogStdout
}

func (s *Service) scheduleRetirement() {
	s.retireOnce.Do(func() {
		select {
		case s.retire <- struct{}{}:
		default:
		}
	})
}

// close stops the Service in this order: cancel; the task sinks are closed;
// the counter sources (the Manager client, the forwarder, the reporter) are
// stopped against one shared budget; the final drop report is emitted
// (complete=false with the sources still running if the budget ended first);
// then the diagnostic writer and its own output, the log sink, are closed. A
// source still running keeps what it owns, nothing that the last two steps
// release, and close returns an error naming it.
func (s *Service) close() error {
	var closeErr error
	s.closeOnce.Do(func() {
		if s.socketHandle != nil {
			closeErr = errors.Join(closeErr, s.socketHandle.Close())
		}
		if s.cancel != nil {
			s.cancel()
		}
		s.mu.Lock()
		contacts := s.taskContacts
		summary, queues := s.taskServiceSummaryTasksLocked()
		outputs := s.outputs
		s.closed = true
		s.outputs = make(map[api.TaskKey]*taskOutput)
		s.tasks = make(map[string]*taskEntry)
		s.creates = make(map[string]*createFlight)
		s.mu.Unlock()
		if contacts != nil {
			closeErr = errors.Join(closeErr, contacts.close())
		}
		for _, out := range outputs {
			if sink := out.sink; sink != nil {
				closeErr = errors.Join(closeErr, sink.Close())
				// A finishing still running may come to it after the last report.
				s.recordUnwritten(out)
			}
		}
		closeErr = errors.Join(closeErr, s.closeRootfs())
		running, managerErr := s.stopCounterSources()
		closeErr = errors.Join(closeErr, managerErr)
		if running == nil {
			running = []string{}
		}
		s.reportLogDrops(running)
		s.emitTaskServiceSummary(summary, queues, running)
		if s.diag != nil {
			s.diag.Close(diaglog.CloseBound)
		}
		if s.logSink != nil {
			closeErr = errors.Join(closeErr, s.logSink.Close())
		}
		closeErr = errors.Join(closeErr, sourcesStillRunning(running))
	})
	return closeErr
}

func stateResponse(snapshot api.Snapshot) *task.StateResponse {
	response := &task.StateResponse{
		ID:       snapshot.Key.TaskID,
		Bundle:   snapshot.BundleDir,
		Pid:      uint32(max(snapshot.TaskPID, 0)),
		Status:   statusForManager(snapshot.State),
		Stdin:    "",
		Stdout:   snapshot.Stdout,
		Stderr:   snapshot.Stderr,
		Terminal: snapshot.Terminal,
	}
	confirmed := snapshot.Exit != nil && snapshot.Exit.Confirmed
	if !confirmed {
		response.ExitStatus = criruntime.UnendedExitStatus(snapshot.AnnotationFamily)
	}
	if response.Status == tasktypes.Status_STOPPED {
		response.Pid = 0
		if confirmed {
			response.ExitStatus = uint32(max(int(snapshot.Exit.Code), 0))
			if !snapshot.Exit.ExitedAt.IsZero() {
				response.ExitedAt = timestamppb.New(snapshot.Exit.ExitedAt)
			}
		}
	}
	return response
}

func statusForManager(value api.State) tasktypes.Status {
	switch value {
	case api.StateCreated, api.StateStarting:
		return tasktypes.Status_CREATED
	case api.StateRunning, api.StateStopping, api.StateFencing:
		return tasktypes.Status_RUNNING
	case api.StateStopped, api.StateDeleted:
		return tasktypes.Status_STOPPED
	default:
		return tasktypes.Status_UNKNOWN
	}
}

// refusalStatus is the status of a refusal of the closed vocabulary
// (api.Refusal), built from the reason's fixed message and the closed reason
// and stage only: never from the error behind it.
func refusalStatus(reason, stage string) error {
	code := codes.Internal
	switch api.RefusalCode(reason) {
	case api.CodeInvalidArgument:
		code = codes.InvalidArgument
	case api.CodeFailedPrecondition:
		code = codes.FailedPrecondition
	case api.CodeUnavailable:
		code = codes.Unavailable
	case api.CodeResourceExhausted, api.CodeMaxTasksPerHost, api.CodeRSSAdmissionThreshold:
		code = codes.ResourceExhausted
	}
	return status.Error(code, "runv8: "+api.PublicRefusalMessage(reason, stage))
}

// internalStatus is the answer to an error of no known kind: a fixed text and
// the reason internal_error, never the error's own text.
func internalStatus() error {
	return refusalStatus(api.ReasonInternalError, "")
}

func serviceError(err error) error {
	if err == nil {
		return nil
	}
	// A status this service made itself is passed on as it is (its sites use
	// fixed texts); an error that only wraps one is not.
	if _, ok := err.(interface{ GRPCStatus() *status.Status }); ok {
		return err
	}
	// A caller's own end, wherever it joined the error, stays the end; an
	// unresolved cleanup is told as it is, whatever ended the Create.
	ended := errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
	if reason, stage := api.RefusalOf(err); reason != "" && (!ended || reason == api.ReasonCleanupUncertain) {
		return refusalStatus(reason, stage)
	}
	var remote api.RemoteError
	if errors.As(err, &remote) {
		switch remote.Code {
		case api.CodeHostAdmittedNothing, api.CodeTaskEnding:
			return status.Error(codes.Unavailable, "runv8: "+remote.Message)
		case "INVALID_ARGUMENT":
			if strings.HasPrefix(remote.Message, bundle.ErrUnsupportedProfile.Error()+": ") && strings.HasSuffix(remote.Message, " refused") {
				return status.Error(codes.InvalidArgument, remote.Message)
			}
			return status.Error(codes.InvalidArgument, "manager rejected invalid TaskService metadata")
		case "UNAVAILABLE":
			return status.Error(codes.Unavailable, "manager could not confirm the operation")
		case api.CodeHostWorkerBusy:
			return status.Error(codes.Unavailable, "usage is not available now")
		case "CANCELED":
			return status.Error(codes.Canceled, "manager canceled the operation before dispatch")
		case "DEADLINE_EXCEEDED":
			return status.Error(codes.DeadlineExceeded, "manager observation budget expired")
		}
	}
	var refusal api.HostRefusal
	var ending api.TaskEnding
	switch {
	case errors.As(err, &refusal):
		return status.Error(codes.Unavailable, "runv8: "+refusal.Message())
	case errors.As(err, &ending):
		return status.Error(codes.Unavailable, "runv8: "+ending.Message())
	case errors.Is(err, api.ErrMaxTasksPerHost):
		return status.Error(codes.ResourceExhausted, "MAX_TASKS_PER_HOST: sharing group host already holds its maximum task count")
	case errors.Is(err, api.ErrRSSAdmissionThreshold):
		return status.Error(codes.ResourceExhausted, "RSS_ADMISSION_THRESHOLD: host RSS is at or above the admission threshold")
	case errors.Is(err, api.ErrInitializeFailed):
		return status.Error(codes.FailedPrecondition, "task initialization failed")
	case errors.Is(err, api.ErrInitializeDeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "task initialization exceeded its execution deadline")
	case taskGone(err):
		return status.Error(codes.NotFound, "task was not found")
	case errors.Is(err, api.ErrAlreadyExists):
		return status.Error(codes.AlreadyExists, "task ID already has a different Create transaction")
	case errors.Is(err, api.ErrInvalidTaskKind):
		return status.Error(codes.InvalidArgument, "manager rejected an invalid task kind")
	case errors.Is(err, api.ErrResourceExhausted):
		return status.Error(codes.ResourceExhausted, "manager capacity is exhausted")
	case errors.Is(err, api.ErrInvalidOwner), errors.Is(err, api.ErrOwnerLeaseExpired):
		return status.Error(codes.PermissionDenied, "manager owner lease is not authorized")
	case errors.Is(err, api.ErrFailedPrecondition), errors.Is(err, api.ErrStaleGeneration), errors.Is(err, api.ErrTaskNotStopped):
		return status.Error(codes.FailedPrecondition, "task lifecycle precondition failed")
	case errors.Is(err, api.ErrUncertainCleanup), errors.Is(err, api.ErrResultUnknown), errors.Is(err, api.ErrManagerNotReady):
		return status.Error(codes.Unavailable, "manager could not confirm the operation")
	case errors.Is(err, api.ErrStatsBudgetExceeded):
		return status.Error(codes.DeadlineExceeded, "stats observation budget exceeded")
	case errors.Is(err, api.ErrHostStatsBusy), errors.Is(err, api.ErrHostStatsUnavailable):
		return status.Error(codes.Unavailable, "usage is not available now")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "request canceled")
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "request deadline exceeded")
	case errors.Is(err, api.ErrProtocol):
		return refusalStatus(api.ReasonProtocolError, "")
	default:
		return internalStatus()
	}
}

func boundedContext(parent context.Context, maximum time.Duration) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	if deadline, ok := parent.Deadline(); ok && time.Until(deadline) <= maximum {
		return context.WithCancel(parent)
	}
	return context.WithTimeout(parent, maximum)
}

func validateOutputPath(path string) error {
	if path == "" {
		return nil
	}
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || len(path) > 4096 || !utf8.ValidString(path) || strings.ContainsRune(path, 0) {
		return errors.New("invalid output path")
	}
	return nil
}

func createFingerprint(bundleDir string, loaded bundle.Bundle, kind api.TaskKind, stdout, stderr string, terminal bool) string {
	encoded, _ := json.Marshal(struct {
		Directory string          `json:"directory"`
		Digest    string          `json:"digest"`
		Identity  bundle.Identity `json:"identity"`
		Family    string          `json:"family"`
		Kind      api.TaskKind    `json:"kind"`
		Stdout    string          `json:"stdout"`
		Stderr    string          `json:"stderr"`
		Terminal  bool            `json:"terminal"`
	}{bundleDir, loaded.Digest, loaded.Identity, loaded.AnnotationFamily, kind, stdout, stderr, terminal})
	hash := sha256.Sum256(encoded)
	return hex.EncodeToString(hash[:])
}

func normalizeBundlePath(value string) (string, error) {
	if value == "" || !utf8.ValidString(value) || strings.ContainsRune(value, 0) {
		return "", errors.New("empty or invalid path")
	}
	absolute, err := filepath.Abs(value)
	if err != nil {
		return "", err
	}
	real, err := filepath.EvalSymlinks(absolute)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(real)
	if err != nil || !info.IsDir() {
		return "", errors.New("bundle path is not a directory")
	}
	if len(real) > 4096 {
		return "", errors.New("bundle path exceeds metadata limit")
	}
	return filepath.Clean(real), nil
}

func validatePrivateDirectory(path string) error {
	if path == "" || !filepath.IsAbs(path) || filepath.Clean(path) != path || len(path) > 4096 {
		return errors.New("runtime root must be an absolute normalized path")
	}
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm() != 0o700 {
		return errors.New("runtime root must be an existing real 0700 directory")
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || uint32(stat.Uid) != uint32(os.Geteuid()) {
		return errors.New("runtime root must be owned by the task service user")
	}
	return nil
}

func validateManagerSocket(runtimeDir, socket string) error {
	if socket == "" || !filepath.IsAbs(socket) || filepath.Clean(socket) != socket || len(socket) > 4096 || !utf8.ValidString(socket) || strings.ContainsRune(socket, 0) {
		return errors.New("manager socket must be absolute and normalized")
	}
	relative, err := filepath.Rel(runtimeDir, socket)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return errors.New("manager socket escapes runtime root")
	}
	info, err := os.Lstat(socket)
	if err != nil {
		return fmt.Errorf("manager socket must be a real 0600 Unix socket: %w", err)
	}
	if info.Mode()&os.ModeSocket == 0 || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm() != 0o600 {
		return errors.New("manager socket must be a real 0600 Unix socket")
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || uint32(stat.Uid) != uint32(os.Geteuid()) {
		return errors.New("manager socket must be owned by the task service user")
	}
	return nil
}

func validateSandboxID(value string) error { return bundle.ValidateID(value) }

// stdioRoot is the trusted root that holds both FIFO paths, else the runtime
// directory, under which stdio.Open then refuses them.
func (s *Service) stdioRoot(stdout, stderr string) string {
	within := func(root, path string) bool {
		return path == "" || strings.HasPrefix(path, root+string(filepath.Separator))
	}
	for _, root := range s.stdioRoots {
		if within(root, stdout) && within(root, stderr) {
			return root
		}
	}
	return s.runtimeDir
}

// trustedRoots is the runtime directory and the clean absolute paths of the
// Manager's configured roots; anything else is ignored, so only the Manager's
// configuration widens where FIFOs and rootfs sources may be.
func trustedRoots(runtimeDir string, fromManager []string) []string {
	roots := []string{runtimeDir}
	for _, root := range fromManager {
		if root != "" && filepath.IsAbs(root) && filepath.Clean(root) == root {
			roots = append(roots, root)
		}
	}
	return roots
}
