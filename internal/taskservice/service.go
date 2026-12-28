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

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/bundle"
	"github.com/runv8/runv8/internal/placement"
	"github.com/runv8/runv8/internal/rolerun"
	"github.com/runv8/runv8/internal/stdio"
	"github.com/runv8/runv8/internal/version"

	"github.com/runv8/runv8/internal/diag"
	"github.com/runv8/runv8/internal/diaglog"
	"github.com/runv8/runv8/internal/logbuf"
)

const (
	appHeapBytes         = uint64(64 << 20)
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
)

type taskEntry struct {
	observedState tasktypes.Status // last observed lifecycle for this generation, under Service.mu

	key         api.TaskKey
	fingerprint string
	sink        *stdio.Sink // set before the entry is published, never reassigned
	drops       *entryDrops // the entry's own breakdown of its drops
	// unwritten records once what of the task's records no FIFO took.
	unwritten sync.Once
	// outputDone is made, under Service.mu, by the first finishTaskOutput and
	// is closed when the outputs are finished.
	outputDone                          chan struct{}
	diagTerminalState, diagTerminalWait bool
}

// outputBarrier is a finishing's request to forwardEvents: it is released
// once the task's lines and drop counts held when the forwarder took it have
// been routed.
type outputBarrier struct {
	key      api.TaskKey
	released chan struct{}
}

type createFlight struct {
	fingerprint string
	sequence    uint64
	running     bool
	done        chan struct{}
	err         error
	uncertain   bool
	entry       *taskEntry
	sink        *stdio.Sink
	waiters     int
	createCalls int64 // under Service.mu, for this flight
	abortCalls  int64 // under Service.mu, for AbortCreate on the same sequence
}

type taskTransition struct {
	gate chan struct{}
	refs int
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
	byKey               map[api.TaskKey]*taskEntry
	creates             map[string]*createFlight
	taskLocks           map[string]*taskTransition
	exitWatches         map[api.TaskKey]*exitWatch
	retire              chan struct{}
	retireOnce          sync.Once
	retiring            bool
	retirementDeadline  time.Time
	retirementAttempt   *retirementBeginAttempt
	createActive        int
	createChange        chan struct{}
	clientGone          chan struct{}
	closeOnce           sync.Once
	taskContacts        *managedTaskContacts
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
		ctx:                 lifetime,
		cancel:              cancel,
		logSink:             logSink,
		diag:                diagWriter,
		tasks:               make(map[string]*taskEntry),
		byKey:               make(map[api.TaskKey]*taskEntry),
		creates:             make(map[string]*createFlight),
		taskLocks:           make(map[string]*taskTransition),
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
	}, sandboxID, run)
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
	fingerprint := createFingerprint(bundleDir, loaded, kind, stdout, stderr, false)
	joinedFlight, err := s.captureCreateFlight(request.GetID(), fingerprint)
	if err != nil {
		return nil, s.refuseCreate(request.GetID(), "already_exists", serviceError(err))
	}
	unlock, err := s.lockTaskTransition(ctx, request.GetID())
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
			var currentFlight *createFlight
			var joinedErr error
			refused := func() bool {
				s.mu.Lock()
				defer s.mu.Unlock()
				joinedErr = joinedFlight.err
				if joinedFlight.err != nil && !joinedFlight.uncertain {
					return true
				}
				entry = joinedFlight.entry
				currentFlight = s.creates[request.GetID()]
				return false
			}()
			if refused {
				return nil, serviceError(joinedErr)
			}
			if entry != nil && entry.fingerprint != fingerprint {
				return nil, serviceError(api.ErrAlreadyExists)
			}
			if entry == nil && currentFlight != joinedFlight {
				if joinedErr == nil {
					joinedErr = api.ErrFailedPrecondition
				}
				return nil, serviceError(joinedErr)
			}
		}
		if entry == nil {
			entry, err = s.createTask(ctx, request.GetID(), bundleDir, bundleFD, bundleIdentity, loaded, kind, stdout, stderr, fingerprint)
		}
		if err != nil {
			return nil, serviceError(err)
		}
		snapshot, err := s.manager.State(ctx, entry.key)
		if err != nil {
			return nil, serviceError(err)
		}
		s.observeTaskState(snapshot.Key, statusForManager(snapshot.State))
		return &task.CreateTaskResponse{Pid: uint32(max(snapshot.TaskPID, 0))}, nil
	}()
	if admitted {
		s.endCreateAdmission()
	}
	unlock()
	return response, createErr
}

// captureCreateFlight records the transaction an exact public retry joins
// before it can wait behind a Delete or Shutdown transition.
func (s *Service) captureCreateFlight(taskID, fingerprint string) (*createFlight, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	flight := s.creates[taskID]
	if flight == nil {
		return nil, nil
	}
	if flight.fingerprint != fingerprint {
		return nil, api.ErrAlreadyExists
	}
	return flight, nil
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
		return nil, serviceError(err)
	}
	s.observeTaskState(started.Key, statusForManager(started.State))
	return &task.StartResponse{Pid: uint32(max(started.TaskPID, 0))}, nil
}

// endFailedStartOutput ends the outputs of a task whose failed Start left its
// exit confirmed, and waits for that until ctx ends, and for no longer than
// outputGrace+outputDrainBudget, the State it asks included. containerd closes
// its ends of the outputs as soon as it gets the failure, without reading them
// to their end, so what the task logged has to reach it before the answer.
func (s *Service) endFailedStartOutput(ctx context.Context, key api.TaskKey) {
	ctx, cancel := context.WithTimeout(ctx, s.outputGrace+s.outputDrainBudget)
	defer cancel()
	snapshot, err := s.manager.State(ctx, key)
	if err != nil || snapshot.Exit == nil || !snapshot.Exit.Confirmed {
		return
	}
	select {
	case <-s.finishTaskOutput(key, snapshot.Exit):
	case <-ctx.Done():
	}
}

func (s *Service) State(ctx context.Context, request *task.StateRequest) (*task.StateResponse, error) {
	if request == nil || request.GetExecID() != "" {
		return nil, status.Error(codes.InvalidArgument, "exec IDs are unsupported")
	}
	snapshot, err := s.lookup(ctx, request.GetID())
	if err != nil {
		return nil, serviceError(err)
	}
	if statusForManager(snapshot.State) == tasktypes.Status_STOPPED && snapshot.Exit != nil && snapshot.Exit.Confirmed {
		s.finishTaskOutput(snapshot.Key, snapshot.Exit)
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
	// The outputs end after the exit, not at Delete: containerd waits for
	// their EOF before it deletes the task. Wait does not wait for them.
	s.finishTaskOutput(snapshot.Key, &exit)
	return &task.WaitResponse{ExitStatus: uint32(max(int(exit.Code), 0)), ExitedAt: timestamppb.New(exit.ExitedAt)}, nil
}

func (s *Service) Delete(ctx context.Context, request *task.DeleteRequest) (*task.DeleteResponse, error) {
	if request == nil || request.GetExecID() != "" {
		return nil, status.Error(codes.InvalidArgument, "exec IDs are unsupported")
	}
	unlock, err := s.lockTaskTransition(ctx, request.GetID())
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
		snapshot, err := s.lookup(ctx, request.GetID())
		if aborted && (errors.Is(err, api.ErrUnknownTask) || errors.Is(err, api.ErrTaskFinalized)) {
			return &task.DeleteResponse{}, nil
		}
		if err != nil {
			return nil, serviceError(err)
		}
		key := snapshot.Key
		if err := s.manager.Delete(ctx, key); err != nil {
			return nil, serviceError(err)
		}
		// The exit carries the number of the task's last record, and the outputs
		// are finished only once: it is read before they are.
		exit := snapshot.Exit
		snapshot, err = s.manager.State(ctx, key)
		if err == nil {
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
	unlock, err := s.lockTaskTransition(ctx, request.GetID())
	if err != nil {
		return nil, serviceError(err)
	}
	// The release of the task's transition takes s.mu: it runs only after a
	// normal return, so a panic under s.mu ends the process.
	response, err := func() (*emptypb.Empty, error) {
		if _, err := s.abortOrIgnorePending(ctx, request.GetID()); err != nil {
			return nil, serviceError(err)
		}
		snapshot, err := s.lookup(ctx, request.GetID())
		if errors.Is(err, api.ErrUnknownTask) || errors.Is(err, api.ErrTaskFinalized) {
			if retireErr := s.reconcileOwnSocketRetirement(ctx); retireErr != nil {
				if errors.Is(retireErr, api.ErrFailedPrecondition) || errors.Is(retireErr, api.ErrUnknownTask) {
					return &emptypb.Empty{}, nil
				}
				return nil, serviceError(retireErr)
			}
			return &emptypb.Empty{}, nil
		}
		if err != nil {
			return nil, serviceError(err)
		}
		if err := s.manager.Delete(ctx, snapshot.Key); err != nil {
			return nil, serviceError(err)
		}
		// As in Delete, for the last number; read before the task is finalized.
		exit := snapshot.Exit
		if exit == nil || !exit.Confirmed {
			if deleted, err := s.manager.State(ctx, snapshot.Key); err == nil {
				exit = deleted.Exit
			}
		}
		// The task is deleted: its outputs end also when it is not finalized.
		err = s.manager.FinalizeTask(ctx, snapshot.Key)
		s.closeTaskSink(ctx, snapshot.Key, exit)
		if err != nil {
			return nil, serviceError(err)
		}
		if snapshot.TaskKind == api.TaskInfra {
			if err := s.reconcileOwnSocketRetirement(ctx); err != nil {
				return nil, serviceError(err)
			}
		}
		return &emptypb.Empty{}, nil
	}()
	unlock()
	return response, err
}

func (s *Service) reconcileOwnSocketRetirement(ctx context.Context) error {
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
	retained := s.manager.BeginTaskServiceSocketRetirementRetained(callCtx)
	go s.observeRetirementBegin(attempt, retained, cancel)
	hold.unlock()
	return s.waitRetirementBegin(waitCtx, attempt)
}

func (s *Service) waitRetirementBegin(ctx context.Context, attempt *retirementBeginAttempt) error {
	if err := retirementWaitEnded(ctx); err != nil {
		return err
	}
	select {
	case <-attempt.done:
		if err := retirementWaitEnded(ctx); err != nil {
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
		return retirementWaitEnded(ctx)
	}
}

func retirementWaitEnded(ctx context.Context) error {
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
		return retirementHold{}, parent.Err()
	}
	if err := retirementWaitEnded(parent); err != nil {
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
		s.observeTaskState(snapshot.Key, statusForManager(snapshot.State))
	}
	return snapshot, err
}

func (s *Service) beginCreateAdmission() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.retiring {
		return api.ErrFailedPrecondition
	}
	s.createActive++
	return nil
}

func (s *Service) lockTaskTransition(ctx context.Context, taskID string) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := bundle.ValidateID(taskID); err != nil {
		return func() {}, nil
	}
	s.mu.Lock()
	if s.taskLocks == nil {
		s.taskLocks = make(map[string]*taskTransition)
	}
	transition := s.taskLocks[taskID]
	if transition == nil {
		transition = &taskTransition{gate: make(chan struct{}, 1)}
		s.taskLocks[taskID] = transition
	}
	transition.refs++
	s.mu.Unlock()
	select {
	case transition.gate <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-transition.gate
			s.releaseTaskTransition(taskID, transition)
			return nil, err
		}
	default:
		select {
		case transition.gate <- struct{}{}:
			if err := ctx.Err(); err != nil {
				<-transition.gate
				s.releaseTaskTransition(taskID, transition)
				return nil, err
			}
		case <-ctx.Done():
			s.releaseTaskTransition(taskID, transition)
			return nil, ctx.Err()
		}
	}
	return func() {
		<-transition.gate
		s.releaseTaskTransition(taskID, transition)
	}, nil
}

func (s *Service) releaseTaskTransition(taskID string, transition *taskTransition) {
	s.mu.Lock()
	defer s.mu.Unlock()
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
		if err := retirementWaitEnded(waitCtx); err != nil {
			return err
		}
		s.mu.Lock()
		idle := s.createActive == 0
		s.mu.Unlock()
		if err := retirementWaitEnded(waitCtx); err != nil {
			return err
		}
		if idle {
			return nil
		}
		select {
		case <-s.createChange:
		case <-waitCtx.Done():
			return waitCtx.Err()
		}
	}
}

func (s *Service) createTask(ctx context.Context, taskID, bundleDir string, bundleFD *os.File, bundleIdentity bundleDirectoryIdentity, loaded bundle.Bundle, kind api.TaskKind, stdout, stderr, fingerprint string) (*taskEntry, error) {
	s.mu.Lock()
	if existing := s.tasks[taskID]; existing != nil {
		if existing.fingerprint != fingerprint {
			s.mu.Unlock()
			return nil, api.ErrAlreadyExists
		}
		s.mu.Unlock()
		return existing, nil
	}
	flight := s.creates[taskID]
	if flight != nil {
		if flight.fingerprint != fingerprint {
			s.mu.Unlock()
			return nil, api.ErrAlreadyExists
		}
		if flight.running {
			flight.waiters++
			done := flight.done
			s.mu.Unlock()
			select {
			case <-done:
			case <-ctx.Done():
				s.releaseCreateWaiter(flight)
				return nil, ctx.Err()
			}
			s.mu.Lock()
			flight.waiters--
			if entry := s.tasks[taskID]; entry != nil && entry.fingerprint == fingerprint {
				s.mu.Unlock()
				return entry, nil
			}
			flight = s.creates[taskID]
			if flight == nil {
				s.mu.Unlock()
				return nil, api.ErrFailedPrecondition
			}
			if flight.err != nil {
				err := flight.err
				s.mu.Unlock()
				return nil, err
			}
			s.mu.Unlock()
			return nil, api.ErrFailedPrecondition
		}
		if flight.uncertain {
			// A Create whose AbortCreate was sent is never sent again under
			// its sequence: the abort is confirmed first, and the retry is a
			// new Create.
			s.mu.Unlock()
			if _, err := s.abortOrIgnorePending(ctx, taskID); err != nil {
				return nil, err
			}
			s.mu.Lock()
		}
	}
	if s.sequence == ^uint64(0) {
		s.mu.Unlock()
		s.recordCreateRefusal(taskID, 0, "resource_exhausted", api.StageAdmission)
		return nil, api.ErrResourceExhausted
	}
	s.sequence++
	flight = &createFlight{fingerprint: fingerprint, sequence: s.sequence}
	s.creates[taskID] = flight
	flight.running = true
	flight.done = make(chan struct{})
	if s.createSubmitGate == nil {
		s.createSubmitGate = make(chan struct{}, 1)
	}
	submitGate := s.createSubmitGate
	sequence := flight.sequence
	var sink *stdio.Sink
	s.mu.Unlock()

	if stdout != "" || stderr != "" {
		var err error
		sink, err = stdio.Open(s.ctx, stdio.Paths{Root: s.stdioRoot(stdout, stderr), Stdout: stdout, Stderr: stderr})
		if err != nil {
			s.warnStdioOpen(taskID, sequence, err)
			s.finishCreate(taskID, flight, nil, err, false)
			return nil, err
		}
		s.mu.Lock()
		flight.sink = sink
		s.mu.Unlock()
	}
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
		HeapBytes:    0,
		Stdout:       stdout,
		Stderr:       stderr,
		Terminal:     false,
	}
	if kind == api.TaskApp {
		request.HeapBytes = appHeapBytes
		request.Env = loaded.Environment()
	}
	callCtx, cancel := boundedContext(ctx, maxRPCContext)
	var generation api.Generation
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
		s.mu.Unlock()
		request.CreateSequence = sequence
		attemptCtx := callCtx
		if s.diag != nil {
			s.mu.Lock()
			flight.createCalls++
			attempt := flight.createCalls
			s.mu.Unlock()
			attemptCtx = context.WithValue(callCtx, managerRPCAttemptKey{}, attempt)
		}
		var err error
		generation, err = s.manager.Create(attemptCtx, request)
		// Once submitted, a failed Create may have been recorded.
		needsAbort = true
		return err
	}()
	cancel()
	if createErr != nil {
		if !needsAbort {
			if sink != nil {
				s.closeFlightSink(flight)
			}
			if localRefusal != "" {
				s.recordCreateRefusal(taskID, sequence, localRefusal, api.StageDispatch)
			}
			s.finishCreate(taskID, flight, nil, createErr, false)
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
			s.finishCreate(taskID, flight, nil, uncertain, true)
			return nil, uncertain
		}
		if sink != nil {
			s.closeFlightSink(flight)
		}
		s.finishCreate(taskID, flight, nil, createErr, false)
		return nil, createErr
	}
	key := api.TaskKey{TaskID: taskID, Generation: generation}
	if err := key.Validate(); err != nil {
		cleanupCtx, cleanupCancel := context.WithTimeout(withTaskHandler(context.Background(), ctx), cleanupContextBudget)
		cleanupErr := s.abortCreate(cleanupCtx, taskID, flight)
		cleanupCancel()
		if cleanupErr == nil && sink != nil {
			s.closeFlightSink(flight)
		}
		// The Manager's answer is not a valid generation: this service's own
		// decision, protocol_error once its cleanup is resolved.
		refused := api.NewRefusal(api.ReasonProtocolError, api.StageCommit, errors.Join(api.ErrProtocol, cleanupErr))
		if cleanupErr != nil {
			refused = api.NewRefusal(api.ReasonCleanupUncertain, api.StageCleanup, refused)
		}
		s.recordCreateRefusal(taskID, sequence, refused.Reason, refused.Stage)
		s.finishCreate(taskID, flight, nil, refused, cleanupErr != nil)
		return nil, refused
	}
	entry := &taskEntry{key: key, observedState: tasktypes.Status_CREATED, fingerprint: fingerprint, sink: sink, drops: &entryDrops{}}
	if err := publishAddressPinned(bundleFD, bundleDir, bundleIdentity, ttrpcAddress(s.address)); err != nil {
		cleanupCtx, cleanupCancel := context.WithTimeout(withTaskHandler(context.Background(), ctx), cleanupContextBudget)
		cleanupErr := s.abortCreate(cleanupCtx, taskID, flight)
		cleanupCancel()
		if cleanupErr == nil && sink != nil {
			s.closeFlightSink(flight)
		}
		// Publishing the address failed: this service's own decision, a
		// fixed internal answer (the error stays behind it) once the cleanup
		// is resolved.
		refused := api.NewRefusal(api.ReasonInternalError, api.StageCommit, errors.Join(err, cleanupErr))
		reason := "publish_failed"
		if cleanupErr != nil {
			refused = api.NewRefusal(api.ReasonCleanupUncertain, api.StageCleanup, refused)
			reason = api.ReasonCleanupUncertain
		}
		s.recordCreateRefusal(taskID, sequence, reason, refused.Stage)
		s.finishCreate(taskID, flight, nil, refused, cleanupErr != nil)
		return nil, refused
	}
	s.mu.Lock()
	if s.creates[taskID] != flight || !flight.running {
		s.mu.Unlock()
		s.recordCreateRefusal(taskID, sequence, "internal_error", api.StageCommit)
		return nil, api.ErrFailedPrecondition
	}
	flight.sink = nil // ownership moves to taskEntry while holding s.mu
	s.tasks[taskID] = entry
	s.byKey[key] = entry
	delete(s.creates, taskID)
	flight.entry, flight.err, flight.uncertain, flight.running = entry, nil, false, false
	close(flight.done)
	s.mu.Unlock()
	return entry, nil
}

func (s *Service) releaseCreateWaiter(flight *createFlight) {
	s.mu.Lock()
	if flight.waiters > 0 {
		flight.waiters--
	}
	s.mu.Unlock()
}

func (s *Service) finishCreate(taskID string, flight *createFlight, entry *taskEntry, err error, uncertain bool) {
	s.mu.Lock()
	flight.entry, flight.err, flight.uncertain, flight.running = entry, err, uncertain, false
	close(flight.done)
	if !uncertain && s.creates[taskID] == flight {
		delete(s.creates, taskID)
	}
	s.mu.Unlock()
}

// AbortCreate can be retried by Delete or Shutdown on the same flight.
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
// Confirmed does not mean that no task is left: an infra Create the Manager had
// committed keeps its task, which Delete and Shutdown then find by its ID.
func (s *Service) abortOrIgnorePending(ctx context.Context, taskID string) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	flight := s.creates[taskID]
	if flight == nil {
		s.mu.Unlock()
		return false, nil
	}
	if flight.running {
		done := flight.done
		s.mu.Unlock()
		timer := time.NewTimer(cleanupContextBudget)
		defer timer.Stop()
		select {
		case <-done:
			return s.abortOrIgnorePending(ctx, taskID)
		case <-ctx.Done():
			return false, ctx.Err()
		case <-timer.C:
			return false, context.DeadlineExceeded
		}
	}
	if !flight.uncertain {
		delete(s.creates, taskID)
		s.mu.Unlock()
		return false, nil
	}
	flight.running = true
	flight.done = make(chan struct{})
	s.mu.Unlock()
	cleanupCtx, cancel := boundedContext(ctx, cleanupContextBudget)
	err := s.abortCreate(cleanupCtx, taskID, flight)
	cancel()
	if errors.Is(err, api.ErrUnknownTask) {
		// The Manager has no record for this sequence, and none is made
		// later: its Create is never sent again.
		err = nil
	}
	if err != nil {
		s.mu.Lock()
		if s.creates[taskID] == flight {
			flight.err = err
			flight.uncertain = true
			flight.running = false
			close(flight.done)
		}
		s.mu.Unlock()
		return false, err
	}
	s.mu.Lock()
	var sink *stdio.Sink
	aborted := false
	if s.creates[taskID] == flight {
		aborted = true
		sink, flight.sink = flight.sink, nil
		flight.uncertain = false
		// Callers that captured this flight before waiting on the transition
		// gate must observe the aborted transaction after it is removed from the
		// public map. A later independent Create may allocate a new sequence.
		flight.err = api.ErrFailedPrecondition
		flight.running = false
		delete(s.creates, taskID)
		close(flight.done)
	}
	s.mu.Unlock()
	if sink != nil {
		_ = sink.Close()
	}
	return aborted, nil
}

func (s *Service) closeFlightSink(flight *createFlight) {
	s.mu.Lock()
	sink := flight.sink
	flight.sink = nil
	s.mu.Unlock()
	if sink != nil {
		_ = sink.Close()
	}
}

// closeTaskSink finishes the task's outputs, waiting until ctx ends at most,
// and then forgets the task. Only the finishing ends the outputs: one still
// running keeps the entry routable and drops it when it ends. exit is the
// task's exit, when one is known.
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
	if entry := s.byKey[key]; entry != nil {
		if s.tasks[key.TaskID] == entry {
			delete(s.tasks, key.TaskID)
		}
		select {
		case <-done:
			delete(s.byKey, key)
		default:
		}
	}
	s.mu.Unlock()
}

// recordUnwritten records, once the sink has ended and once per task, the
// task's lost records whose report no FIFO took.
func (s *Service) recordUnwritten(entry *taskEntry) {
	select {
	case <-entry.sink.Done():
	default:
		return
	}
	entry.unwritten.Do(func() {
		s.countLogDrop(dropNoLog, entry, entry.sink.Unwritten())
	})
}

var closedOutput = func() chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}()

// finishTaskOutput starts finishing the outputs of the task entry once and
// returns the channel closed when they are finished. It is called when the
// task's exit is confirmed and before the task is forgotten; the first call
// decides, so each passes the exit it knows.
func (s *Service) finishTaskOutput(key api.TaskKey, exit *api.Exit) <-chan struct{} {
	s.mu.Lock()
	entry := s.byKey[key]
	if entry == nil || entry.sink == nil {
		s.mu.Unlock()
		return closedOutput
	}
	if entry.outputDone != nil {
		done := entry.outputDone
		s.mu.Unlock()
		return done
	}
	done := make(chan struct{})
	entry.outputDone = done
	// The deadline counts from this first observation, not from when the
	// goroutine runs.
	start := time.Now()
	graceEnd := start.Add(s.outputGrace)
	deadline := graceEnd.Add(s.outputDrainBudget)
	last, known := uint64(0), exit != nil && exit.LogSeq != nil
	if known {
		last = *exit.LogSeq
		// The records still on their way may arrive until half the budget
		// is left for writing them.
		graceEnd = start.Add((s.outputGrace + s.outputDrainBudget) / 2)
	}
	s.mu.Unlock()
	go s.finishOutput(key, entry, last, known, graceEnd, deadline, done)
	return done
}

// outputArrivalPoll is how often the finishing looks whether the task's last
// record has reached the sink; outputArrivalStall is how long it waits while
// none of the task's records arrives: a last record lost on the way never
// arrives, and the loss is reported at the end all the same.
const (
	outputArrivalPoll  = 5 * time.Millisecond
	outputArrivalStall = 100 * time.Millisecond
)

// finishOutput waits for the task's records that follow its exit - until the
// last one has reached the sink when its number is known, or none has arrived
// for outputArrivalStall, else for the grace window - lets forwardEvents route the task's records it already holds, and
// finishes the sink with the last number, all by one deadline. Whatever ends
// a wait (the deadline, the sink closed elsewhere, the forwarder gone), the
// sink is finished and its end awaited, so its writers are always closed. The
// route of a task forgotten meanwhile is dropped here, at the end.
func (s *Service) finishOutput(key api.TaskKey, entry *taskEntry, last uint64, known bool, graceEnd, deadline time.Time, done chan struct{}) {
	sink := entry.sink
	expiry, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	sinkDone := sink.Done()
	if grace := time.Until(graceEnd); grace > 0 {
		timer := time.NewTimer(grace)
		poll := time.NewTicker(outputArrivalPoll)
		passed, moved := sink.Passed(), time.Now()
	wait:
		for !known || passed < last {
			select {
			case <-timer.C:
				break wait
			case <-sinkDone:
				break wait
			case <-expiry.Done():
				break wait
			case <-poll.C:
				if !known {
					continue
				}
				s.awaitForwardedEvents(key, sinkDone, expiry.Done())
				if now := sink.Passed(); now != passed {
					passed, moved = now, time.Now()
				} else if time.Since(moved) >= outputArrivalStall {
					break wait
				}
			}
		}
		poll.Stop()
		timer.Stop()
	}
	s.awaitForwardedEvents(key, sinkDone, expiry.Done())
	sink.Finish(deadline, last, known)
	<-sinkDone
	s.recordUnwritten(entry)
	// done is closed in the hold that looks whether the task was forgotten:
	// closeTaskSink reads both under s.mu, so one of the two drops the route.
	s.mu.Lock()
	if s.tasks[key.TaskID] != entry {
		delete(s.byKey, key)
	}
	close(done)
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
// never sees. A task whose Create has not published its entry yet (a Start can
// overlap it) has the sink in its flight.
func (s *Service) routeLog(item logbuf.Item[api.TaskKey]) {
	var sink *stdio.Sink
	s.mu.Lock()
	entry := s.byKey[item.Key]
	if entry != nil {
		sink = entry.sink
	} else if flight := s.creates[item.Key.TaskID]; flight != nil &&
		item.Key.Generation.OwnerSession == s.owner.Session && item.Key.Generation.CreateSequence == flight.sequence {
		sink = flight.sink
	}
	s.mu.Unlock()
	switch {
	case sink == nil && entry == nil:
		s.countLogDrop(dropNoEntry, nil, 1)
	case sink == nil:
		s.countLogDrop(dropNoSink, entry, 1)
	default:
		// The Host sends one console call without a terminator; the
		// sink appends the LF after its size cut. Other errors
		// (invalid UTF-8 or level) are input rejections, not drops.
		switch err := sink.Write(stdio.LogEvent{Level: level(item.Stderr), Seq: item.Seq, Message: item.Message}); {
		case errors.Is(err, stdio.ErrClosed):
			s.countLogDrop(dropSinkClosed, entry, 1)
		case errors.Is(err, stdio.ErrSequence):
			s.countLogDrop(dropOutOfOrder, entry, 1)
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
		entries := make([]*taskEntry, 0, len(s.byKey))
		for _, entry := range s.byKey {
			entries = append(entries, entry)
		}
		s.byKey = make(map[api.TaskKey]*taskEntry)
		s.tasks = make(map[string]*taskEntry)
		s.mu.Unlock()
		if contacts != nil {
			closeErr = errors.Join(closeErr, contacts.close())
		}
		for _, entry := range entries {
			if entry.sink != nil {
				closeErr = errors.Join(closeErr, entry.sink.Close())
				// A finishing still running may come to it after the last report.
				s.recordUnwritten(entry)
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
	if response.Status == tasktypes.Status_STOPPED {
		response.Pid = 0
		if snapshot.Exit != nil && snapshot.Exit.Confirmed {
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
	case errors.Is(err, api.ErrUnknownTask), errors.Is(err, api.ErrTaskFinalized):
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
