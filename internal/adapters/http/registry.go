package podfront

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	podcgroup "github.com/runv8/runv8/internal/adapters/linux/cgroup"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	keylock "github.com/runv8/runv8/internal/adapters/locking"
	bundle "github.com/runv8/runv8/internal/adapters/oci"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
	"github.com/runv8/runv8/internal/adapters/settings/timing"
	"golang.org/x/sys/unix"
)

const (
	frontRecordKind        = "front"
	frontRetiredRecordKind = "front-retired"
	frontRecordVersion     = uint32(1)

	frontStateActive           = "active"
	frontStateExpectedStopping = "expected-stopping"
	frontStateFencedUnexpected = "fenced-unexpected"
)

var (
	ErrInvalidRegistryConfig = errors.New("invalid front registry configuration")
	ErrFrontNotFound         = errors.New("front mapping not found")
	ErrFrontFenced           = errors.New("front mapping is fenced")
	ErrFrontUncertain        = errors.New("front lifecycle is uncertain")
	ErrHandlersUnset         = errors.New("front handlers are not installed")
	ErrHandlersSet           = errors.New("front handlers are already installed")
	ErrRegistryStopping      = errors.New("front registry is stopping")
	ErrInvokeUnset           = errors.New("front invoke is not installed")
	ErrInvokeSet             = errors.New("front invoke is already installed")
)

type RegistryConfig struct {
	ManagerBootID  string
	StartupTimeout time.Duration
	// Times are those in force: each Front serves its HTTP requests by them.
	Times timing.Times
}

// RegistryDependencies: Runs holds the sandboxes' Fronts as runs of the
// Manager. The Manager installs the call that answers their requests with
// SetInvoke.
type RegistryDependencies struct {
	Runs            *rolerun.Runner
	LifetimeContext context.Context
	ListenPodHTTP   func(sandboxID, netns string, want NetNSIdentity) (net.Listener, error)
}

type FrontIdentity = rolerun.Identity

// StartEndedError reports a failed start whose Front run has ended.
type StartEndedError struct{ cause error }

func (e *StartEndedError) Error() string    { return e.cause.Error() }
func (e *StartEndedError) Unwrap() error    { return e.cause }
func (e *StartEndedError) FrontStartEnded() {}

// PendingEnsureError retains the joined operation when its caller leaves.
type PendingEnsureError struct {
	cause     error
	registry  *Registry
	operation *ensureOperation
}

func (e *PendingEnsureError) Error() string { return e.cause.Error() }
func (e *PendingEnsureError) Unwrap() error { return e.cause }

// OnFrontCompletion delivers the operation's exact result from its worker.
func (e *PendingEnsureError) OnFrontCompletion(callback func(FrontIdentity, error)) {
	e.registry.mu.Lock()
	select {
	case <-e.operation.done:
		identity, err := e.operation.identity, e.operation.err
		e.registry.mu.Unlock()
		callback(identity, err)
	default:
		e.operation.callbacks = append(e.operation.callbacks, callback)
		e.registry.mu.Unlock()
	}
}

// OnFrontFailure is called once a sandbox's Front has ended, after a Stop too: the
// caller of the Stop may have left before the end.
type OnFrontFailure func(context.Context, FrontIdentity) error

// OnFrontEnding is called by a sandbox's Front run as it ends, stopped or not,
// while its listener and connections are still open. The run returns only once
// the channel it returns, unless nil, is closed; whoever stops the run waits for
// that.
type OnFrontEnding func(FrontIdentity) <-chan struct{}

type Registry struct {
	config        RegistryConfig
	runs          *rolerun.Runner
	invoke        DirectInvoke
	listenPodHTTP func(sandboxID, netns string, want NetNSIdentity) (net.Listener, error)
	lifetime      context.Context
	cancelLife    context.CancelFunc
	stopped       chan struct{}

	mu             sync.Mutex
	workers        sync.WaitGroup
	closing        bool
	failureHandler OnFrontFailure
	handlerSet     bool
	endingHandler  OnFrontEnding
	pendingEnsure  map[string]*ensureOperation
	observers      map[string]*registryObserver
	blockedSpawns  map[string]blockedSpawn
	// Fronts maps each sandbox to its Front; retired holds the latest Front
	// a Release ended, until ForgetRetired. Their writers also hold the
	// sandbox's lock.
	fronts  map[string]frontRecord
	retired map[string]frontRetiredRecord
	// listeners maps each sandbox whose Front serves to its listener, under mu.
	listeners map[string]net.Listener

	// sandboxLocks is one writer lock per sandbox ID, outside mu.
	sandboxLocks keylock.Set
}

type registryObserver struct {
	identity FrontIdentity
	cancel   context.CancelFunc
	done     chan struct{}
}

type ensureOperation struct {
	done      chan struct{}
	pod       *podcgroup.Target
	identity  FrontIdentity
	err       error
	callbacks []func(FrontIdentity, error)
}

type blockedSpawn struct {
	identity FrontIdentity
}

// frontRecord maps a sandbox to its Front run. NetNSPath is the Pod network
// namespace the Front listens in, empty when the sandbox has none.
type frontRecord struct {
	SchemaVersion uint32        `json:"schema_version"`
	SandboxID     string        `json:"sandbox_id"`
	ManagerBootID string        `json:"manager_boot_id"`
	Identity      FrontIdentity `json:"identity"`
	NetNSPath     string        `json:"netns_path,omitempty"`
	// NetNSDevice and NetNSInode are the namespace's identity when the Pod
	// gave one (a dedicated Pod does); both are zero for a Pod trusted by name.
	NetNSDevice uint64 `json:"netns_device,omitempty"`
	NetNSInode  uint64 `json:"netns_inode,omitempty"`
	State       string `json:"state"`
}

type frontRetiredRecord struct {
	SchemaVersion uint32        `json:"schema_version"`
	SandboxID     string        `json:"sandbox_id"`
	ManagerBootID string        `json:"manager_boot_id"`
	Identity      FrontIdentity `json:"identity"`
}

func NewRegistry(config RegistryConfig, dependencies RegistryDependencies) (*Registry, error) {
	if config.ManagerBootID == "" || config.StartupTimeout < 0 || config.Times.Check() != nil || dependencies.Runs == nil || dependencies.LifetimeContext == nil {
		return nil, ErrInvalidRegistryConfig
	}
	lifetime, cancelLifetime := context.WithCancel(dependencies.LifetimeContext)
	return &Registry{
		config:        config,
		runs:          dependencies.Runs,
		listenPodHTTP: dependencies.ListenPodHTTP,
		lifetime:      lifetime,
		cancelLife:    cancelLifetime,
		stopped:       make(chan struct{}),
		pendingEnsure: make(map[string]*ensureOperation),
		observers:     make(map[string]*registryObserver),
		blockedSpawns: make(map[string]blockedSpawn),
		fronts:        make(map[string]frontRecord),
		retired:       make(map[string]frontRetiredRecord),
		listeners:     make(map[string]net.Listener),
	}, nil
}

func (r *Registry) listening(sandboxID string, listener net.Listener) func() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.listeners[sandboxID] = listener
	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.listeners[sandboxID] == listener {
			delete(r.listeners, sandboxID)
		}
	}
}

// FrontSocket is the socket the sandbox's Front of that run listens on, nil when it serves none.
func (r *Registry) FrontSocket(sandboxID, runID string) *Socket {
	r.mu.Lock()
	defer r.mu.Unlock()
	socket, _ := r.listeners[sandboxID].(*Socket)
	if socket == nil || socket.run != runID {
		return nil
	}
	return socket
}

// PodNetNS returns a new descriptor of the network namespace the sandbox's
// Front listens in, taken from its listener: the Manager keeps none of its own
// for a shared Pod. The caller closes it.
func (r *Registry) PodNetNS(sandboxID string) (*os.File, error) {
	r.mu.Lock()
	listener := r.listeners[sandboxID]
	r.mu.Unlock()
	socket, ok := listener.(syscall.Conn)
	if !ok {
		return nil, fmt.Errorf("sandbox %q has no Front listener", sandboxID)
	}
	raw, err := socket.SyscallConn()
	if err != nil {
		return nil, err
	}
	var namespace int
	var failed error
	if err := raw.Control(func(fd uintptr) {
		namespace, failed = unix.IoctlRetInt(int(fd), unix.SIOCGSKNS)
	}); err != nil {
		return nil, err
	}
	if failed != nil {
		return nil, fmt.Errorf("network namespace of the Front listener: %w", failed)
	}
	return os.NewFile(uintptr(namespace), "pod-netns"), nil
}

// SetHandlers installs, once and before the first Ensure, what is called of
// the Fronts: failed once a Front has ended, and ending by each Front's run as
// it is about to return. The parameters are OnFrontFailure's and
// OnFrontEnding's unnamed types, so that the Manager can declare the method
// without this package.
func (r *Registry) SetHandlers(failed func(context.Context, FrontIdentity) error, ending func(FrontIdentity) <-chan struct{}) error {
	if failed == nil || ending == nil {
		return ErrHandlersUnset
	}
	r.mu.Lock()
	installed := r.handlerSet
	if !installed {
		r.failureHandler, r.endingHandler, r.handlerSet = OnFrontFailure(failed), ending, true
	}
	r.mu.Unlock()
	if installed {
		return ErrHandlersSet
	}
	return nil
}

// SetInvoke installs, once and before the first Ensure, the Manager call that
// answers the Fronts' requests. The parameter is DirectInvoke's unnamed type,
// so that the Manager can declare the method without this package.
func (r *Registry) SetInvoke(invoke func(ctx context.Context, sandboxID, requestID, inputJSON string) (output hostproto.InvokeResult, release func(), code, message string)) error {
	if invoke == nil {
		return ErrInvokeUnset
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.invoke != nil {
		return ErrInvokeSet
	}
	r.invoke = invoke
	return nil
}

func (r *Registry) Ensure(ctx context.Context, sandboxID string, pod *podcgroup.Target) (FrontIdentity, error) {
	if ctx == nil {
		return FrontIdentity{}, fmt.Errorf("%w: nil caller context", ErrInvalidRegistryConfig)
	}
	if err := bundle.ValidateID(sandboxID); err != nil {
		return FrontIdentity{}, fmt.Errorf("%w: sandbox ID: %v", bundle.ErrInvalidIdentifier, err)
	}

	r.mu.Lock()
	if r.closing {
		r.mu.Unlock()
		return FrontIdentity{}, ErrRegistryStopping
	}
	if !r.handlerSet {
		r.mu.Unlock()
		return FrontIdentity{}, ErrHandlersUnset
	}
	if r.invoke == nil {
		r.mu.Unlock()
		return FrontIdentity{}, ErrInvokeUnset
	}
	operation := r.pendingEnsure[sandboxID]
	if operation == nil {
		if pod != nil {
			copy := *pod
			copy.Identity.Handle = append([]byte(nil), pod.Identity.Handle...)
			pod = &copy
		}
		operation = &ensureOperation{done: make(chan struct{}), pod: pod}
		r.pendingEnsure[sandboxID] = operation
		r.workers.Add(1)
		go r.runEnsure(sandboxID, operation)
	} else if pod != nil && !sameFrontNetNS(operation.pod, pod) {
		// The same comparison as against a committed Front: the Pod's network
		// namespace (its path and, when the Pod gave one, its identity), the one
		// thing of the Pod a Front uses.
		r.mu.Unlock()
		return FrontIdentity{}, supervisor.ErrIdentityMismatch
	}
	r.mu.Unlock()

	select {
	case <-operation.done:
		return operation.identity, operation.err
	case <-ctx.Done():
		select {
		case <-operation.done:
			return operation.identity, operation.err
		default:
			return FrontIdentity{}, &PendingEnsureError{cause: ctx.Err(), registry: r, operation: operation}
		}
	}
}

func (r *Registry) runEnsure(sandboxID string, operation *ensureOperation) {
	defer r.workers.Done()
	unlock := r.sandboxLocks.Lock(sandboxID)
	identity, err, observe := r.ensureLocked(sandboxID, operation.pod)
	unlock()
	if observe && identity.RunID != "" {
		r.startObserver(identity)
	}

	r.mu.Lock()
	operation.identity = identity
	operation.err = err
	delete(r.pendingEnsure, sandboxID)
	callbacks := operation.callbacks
	operation.callbacks = nil
	close(operation.done)
	r.mu.Unlock()
	for _, callback := range callbacks {
		callback(identity, err)
	}
}

func (r *Registry) ensureLocked(sandboxID string, pod *podcgroup.Target) (FrontIdentity, error, bool) {
	if r.lifetime.Err() != nil {
		return FrontIdentity{}, r.lifetime.Err(), false
	}
	if blocked, ok := r.getBlocked(sandboxID); ok {
		return blocked.identity, fmt.Errorf("%w: unresolved prior spawn", ErrFrontUncertain), false
	}

	if current, found := r.loadFront(sandboxID); found {
		if pod != nil && (current.NetNSPath != pod.NetworkNSPath || current.netNSIdentity() != podNetNSIdentity(pod)) {
			// A request naming another Pod network namespace than the one the
			// Front serves.
			return FrontIdentity{}, supervisor.ErrIdentityMismatch, false
		}
		if current.State != frontStateActive {
			return current.Identity, ErrFrontFenced, false
		}
		if err := r.runs.Live(current.Identity); err != nil {
			if errors.Is(err, rolerun.ErrStopping) {
				// A stop of this Front is under way; that stop settles its
				// state, so the mapping is left as it is.
				return current.Identity, fmt.Errorf("%w: %w", ErrFrontFenced, err), false
			}
			if errors.Is(err, rolerun.ErrNotLive) {
				current.State = frontStateFencedUnexpected
				r.saveFront(current)
				return current.Identity, fmt.Errorf("%w: %w", ErrFrontFenced, err), true
			}
			return FrontIdentity{}, fmt.Errorf("%w: exact front liveness check: %w", ErrFrontFenced, err), false
		}
		return current.Identity, nil, true
	}

	// A start that fails or is canceled does not wait for its run: the run may
	// still be running, so its end is settled below before the failure is
	// reported as an ended Front. The start's contexts derive from the
	// registry's lifetime, so shutdown ends this wait.
	startCtx, cancelStart := r.lifetime, context.CancelFunc(func() {})
	if r.config.StartupTimeout > 0 {
		startCtx, cancelStart = context.WithTimeout(r.lifetime, r.config.StartupTimeout)
	}
	netnsPath := frontNetNS(pod)
	config := FrontConfig{Runner: r.runs, SandboxID: sandboxID, NetNSPath: netnsPath, Invoke: r.invoke, ListenPodHTTP: r.listenPodHTTP,
		Ending: r.endingHandler, Listening: func(listener net.Listener) func() { return r.listening(sandboxID, listener) },
		Times: r.config.Times}
	if pod != nil {
		config.NetNS = NetNSIdentity{Device: pod.NetworkNSDevice, Inode: pod.NetworkNSInode}
	}
	handle, startErr := StartFront(startCtx, config)
	cancelStart()
	if startErr != nil {
		if handle != nil {
			// Nothing was registered; the run is stopping and may be running.
			if _, stopErr := handle.Stop(r.lifetime); stopErr != nil {
				// Its end was not seen: the spawn stays unresolved, and the
				// Runner's shutdown still joins the run.
				r.rememberBlocked(sandboxID, handle.Identity())
				return FrontIdentity{}, errors.Join(ErrFrontUncertain, startErr, stopErr), false
			}
		}
		return FrontIdentity{}, &StartEndedError{cause: startErr}, false
	}
	identity := handle.Identity()
	if identity.ManagerBootID != r.config.ManagerBootID {
		// A runner of another boot than this registry's: end the run.
		_, stopErr := handle.Stop(r.lifetime)
		if stopErr != nil {
			r.rememberBlocked(sandboxID, identity)
		}
		return FrontIdentity{}, errors.Join(ErrFrontUncertain, supervisor.ErrIdentityMismatch, stopErr), false
	}

	r.saveFront(frontRecord{
		SchemaVersion: frontRecordVersion,
		SandboxID:     sandboxID,
		ManagerBootID: r.config.ManagerBootID,
		Identity:      identity,
		NetNSPath:     netnsPath,
		NetNSDevice:   config.NetNS.Device,
		NetNSInode:    config.NetNS.Inode,
		State:         frontStateActive,
	})
	return identity, nil, true
}

func (r *Registry) Resolve(ctx context.Context, sandboxID string) (FrontIdentity, error) {
	if ctx == nil {
		return FrontIdentity{}, fmt.Errorf("%w: nil caller context", ErrInvalidRegistryConfig)
	}
	if err := bundle.ValidateID(sandboxID); err != nil {
		return FrontIdentity{}, fmt.Errorf("%w: sandbox ID: %v", bundle.ErrInvalidIdentifier, err)
	}
	if !r.hasFailureHandler() {
		return FrontIdentity{}, ErrHandlersUnset
	}

	unlock := r.sandboxLocks.Lock(sandboxID)
	if blocked, ok := r.getBlocked(sandboxID); ok {
		unlock()
		return blocked.identity, fmt.Errorf("%w: unresolved prior spawn", ErrFrontUncertain)
	}
	current, found := r.loadFront(sandboxID)
	if !found {
		unlock()
		return FrontIdentity{}, fmt.Errorf("%w: sandbox %q", ErrFrontNotFound, sandboxID)
	}
	if current.State != frontStateActive {
		unlock()
		return FrontIdentity{}, ErrFrontFenced
	}
	if err := ctx.Err(); err != nil {
		unlock()
		return FrontIdentity{}, err
	}
	if err := r.runs.Live(current.Identity); err != nil {
		if errors.Is(err, rolerun.ErrStopping) {
			// A stop of this Front is under way; that stop settles its state.
			unlock()
			return FrontIdentity{}, fmt.Errorf("%w: %w", ErrFrontFenced, err)
		}
		if errors.Is(err, rolerun.ErrNotLive) {
			current.State = frontStateFencedUnexpected
			r.saveFront(current)
			unlock()
			r.startObserver(current.Identity)
			return FrontIdentity{}, fmt.Errorf("%w: %w", ErrFrontFenced, err)
		}
		unlock()
		if ctx.Err() != nil {
			return FrontIdentity{}, ctx.Err()
		}
		return FrontIdentity{}, fmt.Errorf("%w: exact front liveness check: %w", ErrFrontFenced, err)
	}
	unlock()
	r.startObserver(current.Identity)
	return current.Identity, nil
}

func (r *Registry) Stop(ctx context.Context, sandboxID string) error {
	if ctx == nil {
		return fmt.Errorf("%w: nil caller context", ErrInvalidRegistryConfig)
	}
	if err := bundle.ValidateID(sandboxID); err != nil {
		return fmt.Errorf("%w: sandbox ID: %v", bundle.ErrInvalidIdentifier, err)
	}
	if !r.hasFailureHandler() {
		return ErrHandlersUnset
	}

	unlock := r.sandboxLocks.Lock(sandboxID)
	current, found := r.loadFront(sandboxID)
	if !found {
		unlock()
		return fmt.Errorf("%w: sandbox %q", ErrFrontNotFound, sandboxID)
	}
	switch current.State {
	case frontStateFencedUnexpected:
		// The Front exited unexpectedly and its mapping says so.
		// Stop keeps that classification and still fences the exact identity,
		// so the infra's Stop obtains the exit proof and the Manager confirms
		// the infra's exit in this boot.
		unlock()
		if _, err := r.fenceFront(ctx, current.Identity); err != nil {
			return fmt.Errorf("%w: Stop fence of an unexpectedly exited front: %w", ErrFrontUncertain, err)
		}
		return nil
	case frontStateActive:
		// Classify the stop as expected before fencing.
		current.State = frontStateExpectedStopping
		r.saveFront(current)
	}
	unlock()

	if _, err := r.fenceFront(ctx, current.Identity); err != nil {
		return fmt.Errorf("%w: Stop fence: %w", ErrFrontUncertain, err)
	}
	return nil
}

func (r *Registry) Release(ctx context.Context, sandboxID string) error {
	if ctx == nil {
		return fmt.Errorf("%w: nil caller context", ErrInvalidRegistryConfig)
	}
	if err := bundle.ValidateID(sandboxID); err != nil {
		return fmt.Errorf("%w: sandbox ID: %v", bundle.ErrInvalidIdentifier, err)
	}
	unlock := r.sandboxLocks.Lock(sandboxID)
	defer unlock()

	_, retiredFound := r.loadRetired(sandboxID)
	active, activeFound := r.loadFront(sandboxID)
	if retiredFound && !activeFound {
		r.clearBlocked(sandboxID)
		return nil
	}

	identity := FrontIdentity{}
	if activeFound {
		identity = active.Identity
		if active.State == frontStateActive {
			// Classify the stop as expected before fencing.
			active.State = frontStateExpectedStopping
			r.saveFront(active)
		}
	} else if blocked, ok := r.getBlocked(sandboxID); ok {
		identity = blocked.identity
	} else {
		return fmt.Errorf("%w: no front mapping, retirement or unresolved spawn", ErrFrontNotFound)
	}
	if identity.Role != "" && identity.Role != rolerun.RoleFront ||
		identity.SubjectID != "" && identity.SubjectID != sandboxID {
		return fmt.Errorf("%w: cleanup identity does not belong to sandbox", ErrFrontUncertain)
	}

	if _, err := r.fenceFront(ctx, identity); err != nil {
		return fmt.Errorf("%w: end the front's run: %w", ErrFrontUncertain, err)
	}
	r.mu.Lock()
	delete(r.fronts, sandboxID)
	r.retired[sandboxID] = frontRetiredRecord{
		SchemaVersion: frontRecordVersion,
		SandboxID:     sandboxID,
		ManagerBootID: identity.ManagerBootID,
		Identity:      identity,
	}
	r.mu.Unlock()
	r.clearBlocked(sandboxID)
	return nil
}

func (r *Registry) loadFront(sandboxID string) (frontRecord, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	value, found := r.fronts[sandboxID]
	return value, found
}

func (r *Registry) loadRetired(sandboxID string) (frontRetiredRecord, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	value, found := r.retired[sandboxID]
	return value, found
}

func (r *Registry) saveFront(value frontRecord) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.fronts[value.SandboxID] = value
}

// RetiredIdentity returns the latest Front a Release ended for sandboxID and
// that ForgetRetired has not removed yet.
func (r *Registry) RetiredIdentity(sandboxID string) (FrontIdentity, bool) {
	retired, found := r.loadRetired(sandboxID)
	return retired.Identity, found
}

// CurrentIdentity includes a stopped or fenced Front until its release.
func (r *Registry) CurrentIdentity(sandboxID string) (FrontIdentity, bool) {
	current, found := r.loadFront(sandboxID)
	return current.Identity, found
}

// DumpRecords gives the Front mappings and retirements to put, then runs
// during, all under the Registry's lock, so that during reads the rest of a
// dump at the same moment. Neither may call the Registry.
func (r *Registry) DumpRecords(put func(kind, id string, value any), during func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	defer during()
	for sandboxID, value := range r.fronts {
		put(frontRecordKind, sandboxID, value.forDiagnostics())
	}
	for sandboxID, value := range r.retired {
		put(frontRetiredRecordKind, sandboxID, value)
	}
}

// frontNetNS is the network namespace a Front for pod listens in; none
// without a Pod. It is the one thing of the Pod that a Front uses, so two
// requests for the same sandbox are compared by it, whether the first is
// still starting or already committed.
func frontNetNS(pod *podcgroup.Target) string {
	if pod == nil {
		return ""
	}
	return pod.NetworkNSPath
}

func (r *Registry) fenceFront(ctx context.Context, identity FrontIdentity) (rolerun.Ended, error) {
	return r.runs.Stop(ctx, identity)
}

func (r *Registry) startObserver(identity FrontIdentity) {
	r.mu.Lock()
	if r.closing || !r.handlerSet || r.lifetime.Err() != nil {
		r.mu.Unlock()
		return
	}
	if _, exists := r.observers[identity.RunID]; exists {
		r.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(r.lifetime)
	observer := &registryObserver{identity: identity, cancel: cancel, done: make(chan struct{})}
	r.observers[identity.RunID] = observer
	r.workers.Add(1)
	r.mu.Unlock()
	go func() {
		defer r.workers.Done()
		defer close(observer.done)
		defer cancel()
		r.observe(ctx, identity)
	}()
}

func (r *Registry) observe(ctx context.Context, identity FrontIdentity) {
	delay := 20 * time.Millisecond
	for {
		if err := r.runs.Wait(ctx, identity); err != nil {
			if ctx.Err() != nil || errors.Is(err, rolerun.ErrUnknownRun) || !waitRegistryRetry(ctx, delay) {
				return
			}
			delay = nextRegistryRetry(delay)
			continue
		}
		if !r.classifyUnexpectedExit(identity) {
			return
		}
		for {
			handler := r.getFailureHandler()
			if handler == nil {
				return
			}
			if err := handler(ctx, identity); err == nil {
				return
			}
			if !waitRegistryRetry(ctx, delay) {
				return
			}
			delay = nextRegistryRetry(delay)
		}
	}
}

// classifyUnexpectedExit marks an ended Front that no Stop had come for yet. It
// says nothing of why the Front ended: the run's Ended.Failed does. It reports
// whether the Front is still its sandbox's: one released has nobody left who
// waits for its end.
func (r *Registry) classifyUnexpectedExit(identity FrontIdentity) bool {
	unlock := r.sandboxLocks.Lock(identity.SubjectID)
	defer unlock()
	current, found := r.loadFront(identity.SubjectID)
	if !found || current.Identity != identity {
		return false
	}
	if current.State == frontStateActive {
		current.State = frontStateFencedUnexpected
		r.saveFront(current)
	}
	return true
}

func (r *Registry) hasFailureHandler() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.handlerSet
}

func (r *Registry) getFailureHandler() OnFrontFailure {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.failureHandler
}

func (r *Registry) rememberBlocked(sandboxID string, identity FrontIdentity) {
	r.mu.Lock()
	r.blockedSpawns[sandboxID] = blockedSpawn{identity: identity}
	r.mu.Unlock()
}

func (r *Registry) getBlocked(sandboxID string) (blockedSpawn, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	blocked, ok := r.blockedSpawns[sandboxID]
	return blocked, ok
}

func (r *Registry) clearBlocked(sandboxID string) {
	r.mu.Lock()
	delete(r.blockedSpawns, sandboxID)
	r.mu.Unlock()
}

func waitRegistryRetry(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func nextRegistryRetry(delay time.Duration) time.Duration {
	if delay >= 500*time.Millisecond {
		return time.Second
	}
	return delay * 2
}

// podNetNSIdentity is the identity of the Pod's network namespace the Pod gave,
// zero for a Pod trusted by its name.
func podNetNSIdentity(pod *podcgroup.Target) NetNSIdentity {
	if pod == nil {
		return NetNSIdentity{}
	}
	return NetNSIdentity{Device: pod.NetworkNSDevice, Inode: pod.NetworkNSInode}
}

func (f frontRecord) netNSIdentity() NetNSIdentity {
	return NetNSIdentity{Device: f.NetNSDevice, Inode: f.NetNSInode}
}

// sameFrontNetNS compares two Pods by the network namespace a Front uses: its
// path and its identity. A path can name another namespace later (deleted and
// created again), which only the identity tells apart.
func sameFrontNetNS(a, b *podcgroup.Target) bool {
	return frontNetNS(a) == frontNetNS(b) && podNetNSIdentity(a) == podNetNSIdentity(b)
}

// descriptorPath says whether path names an open descriptor of a process
// (/proc/self/fd/7, /proc/123/fd/7): a number that means nothing to a reader of
// a diagnostic record, and nothing at all once the process has closed it.
func descriptorPath(path string) bool {
	rest, ok := strings.CutPrefix(path, "/proc/")
	if !ok {
		return false
	}
	i := strings.LastIndex(rest, "/fd/")
	if i < 0 {
		return false
	}
	number := rest[i+len("/fd/"):]
	if number == "" {
		return false
	}
	for _, c := range number {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// forDiagnostics is the record as a diagnostic dump shows it: the namespace's
// identity when there is one, and its path unless the path is only a descriptor
// number.
func (f frontRecord) forDiagnostics() frontRecord {
	if descriptorPath(f.NetNSPath) {
		f.NetNSPath = ""
	}
	return f
}
