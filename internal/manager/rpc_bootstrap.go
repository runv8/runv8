package manager

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/bundle"
	"github.com/runv8/runv8/internal/fsguard"
	"github.com/runv8/runv8/internal/launchsvc"
	"github.com/runv8/runv8/internal/podcgroup"
	"github.com/runv8/runv8/internal/rolerun"
	"github.com/runv8/runv8/internal/supervisor"
)

func (s *IPCServer) dispatchBootstrap(ctx context.Context, request api.BootstrapEnsureTaskServiceRequest) (api.BootstrapEnsureTaskServiceResponse, error) {
	assignments := s.manager.deps.GatewayAssignments
	if assignments == nil {
		if request.GatewayAssignmentID != "" || request.GatewayGeneration != "" {
			return api.BootstrapEnsureTaskServiceResponse{}, ErrFailedPrecondition
		}
		response, err := s.bootstrapEnsureTaskService(ctx, bootstrapEnsureTaskServiceRequestFromAPI(request))
		return apiBootstrapEnsureTaskServiceResponse(response), err
	}
	matches := func() bool {
		return request.SandboxID != "" && request.GatewayAssignmentID != "" && request.GatewayGeneration != "" &&
			assignments.Matches(request.SandboxID, request.GatewayAssignmentID, request.GatewayGeneration)
	}
	if !matches() {
		return api.BootstrapEnsureTaskServiceResponse{}, ErrManagerNotReady
	}
	if _, err := ValidateBootstrap(ctx, bootstrapEnsureTaskServiceRequestFromAPI(request), s.manager.bundleRoots(), s.manager.cfg.Handlers); err != nil {
		return api.BootstrapEnsureTaskServiceResponse{}, err
	}
	s.mu.Lock()
	state := s.bootstrap[request.SandboxID]
	s.mu.Unlock()
	if state == nil {
		return api.BootstrapEnsureTaskServiceResponse{}, ErrManagerNotReady
	}
	response, err := s.runningSandboxTaskService(ctx, state)
	if err != nil {
		return api.BootstrapEnsureTaskServiceResponse{}, err
	}
	s.mu.Lock()
	if s.stopped() || s.bootstrap[request.SandboxID] != state {
		s.mu.Unlock()
		return api.BootstrapEnsureTaskServiceResponse{}, ErrManagerNotReady
	}
	state.mu.Lock()
	record := state.record
	published := state.published
	if !published || record.Address != response.Address || verifyTaskServiceSocketInode(record.Address, record.Device, record.Inode) != nil || !matches() {
		state.mu.Unlock()
		s.mu.Unlock()
		return api.BootstrapEnsureTaskServiceResponse{}, ErrManagerNotReady
	}
	m := s.manager
	m.mu.Lock()
	owner := m.owners[state.ownerSession]
	lifetime := m.sandboxLifetimes[request.SandboxID]
	valid := ctx.Err() == nil && m.ready && !m.poisoned && state.uncertain == nil && state.registered && !record.Retiring &&
		state.identity == state.registeredIdentity && record.Identity == state.identity &&
		state.ownerLease != nil && !rpcLeaseClosed(state.ownerLease) && owner != nil && !owner.expired &&
		owner.manager == m && owner.session == state.ownerSession && owner.sandbox == request.SandboxID &&
		owner.bootID == m.bootID && owner.process == state.identity && owner.lease == state.ownerLease &&
		m.taskServices[request.SandboxID] == state.identity && m.taskServiceSockets[request.SandboxID] == record &&
		m.sandboxRetirements[request.SandboxID].SandboxID == "" &&
		(lifetime == nil || !lifetime.row.Retiring && (lifetime.row.OwnerSession == "" || lifetime.row.OwnerSession == state.ownerSession)) && matches()
	m.mu.Unlock()
	state.mu.Unlock()
	s.mu.Unlock()
	if !valid {
		return api.BootstrapEnsureTaskServiceResponse{}, ErrManagerNotReady
	}
	return api.BootstrapEnsureTaskServiceResponse{Address: response.Address, LogLevel: response.LogLevel, SocketDev: record.Device, SocketIno: record.Inode}, nil
}

func (s *IPCServer) bootstrapEnsureTaskService(ctx context.Context, request BootstrapEnsureTaskServiceRequest) (BootstrapEnsureTaskServiceResponse, error) {
	return s.ensureTaskService(ctx, request, nil, nil, nil, nil)
}

// ActivateAssignedSandbox transfers ownership at reservation, even if startup
// later fails. placed is the placement Manager's Decision for the sandbox: the
// Gateway uses it and decides nothing. commit must be nonblocking and must not
// reenter the Manager.
func (s *IPCServer) ActivateAssignedSandbox(ctx context.Context, request api.BootstrapEnsureTaskServiceRequest, placed Decision, validate func(bundle.Bundle) error, commit func()) error {
	assignments := s.manager.deps.GatewayAssignments
	matches := func() bool {
		return assignments != nil && request.SandboxID != "" && request.GatewayAssignmentID != "" && request.GatewayGeneration != "" &&
			assignments.Matches(request.SandboxID, request.GatewayAssignmentID, request.GatewayGeneration)
	}
	if commit == nil || validate == nil || !matches() {
		return ErrManagerNotReady
	}
	_, err := s.ensureTaskService(ctx, bootstrapEnsureTaskServiceRequestFromAPI(request), &placed, matches, validate, commit)
	return err
}

// decide is the Decision of a shared Pod: the one this Manager's policy gives,
// or, behind a Gateway (gateway), the one the placement Manager decided and
// handed over, which this Manager does not compute again. A Gateway takes no
// Pod without one, and a Manager that decides takes none handed to it.
func (m *Manager) decide(request BootstrapEnsureTaskServiceRequest, loaded bundle.Bundle, placed *Decision, gateway bool) (Decision, error) {
	if gateway != (placed != nil) {
		return Decision{}, ErrFailedPrecondition
	}
	if placed == nil {
		return Decide(m.cfg.GroupBy, request.SandboxID, loaded)
	}
	if !fsguard.ValidID(placed.Group) {
		return Decision{}, ErrFailedPrecondition
	}
	return *placed, nil
}

// decisionLocked is the Decision of a sandbox that a Manager decides by its own policy: the one
// stored with its reservation when it has one, and otherwise the one decide makes. The caller
// holds s.mu from here until it registers the reservation or gives up, so one sandbox is decided
// once, whatever the number of requests that arrive for it.
func (s *IPCServer) decisionLocked(sandbox string, decide func() (Decision, error)) (Decision, error) {
	if existing := s.bootstrap[sandbox]; existing != nil {
		existing.mu.Lock()
		defer existing.mu.Unlock()
		return Decision{Group: existing.group, ByImage: existing.byImage}, nil
	}
	return decide()
}

func (s *IPCServer) ensureTaskService(ctx context.Context, request BootstrapEnsureTaskServiceRequest, placed *Decision, matches func() bool, validate func(bundle.Bundle) error, commit func()) (BootstrapEnsureTaskServiceResponse, error) {
	// The role decides which handlers it takes, here and nowhere else.
	dedicated, err := s.manager.handlers().Admit(request.RuntimeHandler)
	if err != nil {
		return BootstrapEnsureTaskServiceResponse{}, err
	}
	loaded, err := validateBootstrap(ctx, request, s.manager.bundleRoots(), dedicated)
	if err != nil {
		return BootstrapEnsureTaskServiceResponse{}, err
	}
	limits := loaded.PodLimits
	if dedicated && loaded.ContainerType == bundle.ContainerTypeSandbox {
		if limits, err = s.manager.dedicatedPodLimits(limits); err != nil {
			return BootstrapEnsureTaskServiceResponse{}, err
		}
	}
	if validate != nil {
		if err := validate(loaded); err != nil {
			return BootstrapEnsureTaskServiceResponse{}, err
		}
	}
	attemptCtx, attemptCancel := context.WithCancel(ctx)
	defer attemptCancel()
	ctx = attemptCtx
	group, byImage := request.SandboxID, false
	if matches != nil && loaded.ContainerType != bundle.ContainerTypeSandbox {
		return BootstrapEnsureTaskServiceResponse{}, ErrFailedPrecondition
	}
	// A Pod is decided on its limits (in validateBootstrap) before anything is assigned,
	// started or placed for it. Its group is decided once. Behind a Gateway it is the
	// Decision the placement Manager handed over, checked here and used as it is. A
	// Manager that decides does it where the reservation is taken, in the same hold of
	// s.mu that looks for an existing reservation and registers the new one, so a retransmit
	// or a concurrent request never decides again (deciding).
	deciding := loaded.ContainerType == bundle.ContainerTypeSandbox && !dedicated && matches == nil
	if loaded.ContainerType == bundle.ContainerTypeSandbox && !dedicated && !deciding {
		decision, err := s.manager.decide(request, loaded, placed, true)
		if err != nil {
			return BootstrapEnsureTaskServiceResponse{}, err
		}
		group, byImage = decision.Group, decision.ByImage
	}
	s.mu.Lock()
	if s.stopped() {
		s.mu.Unlock()
		return BootstrapEnsureTaskServiceResponse{}, ErrManagerNotReady
	}
	if existing := s.bootstrap[request.SandboxID]; existing != nil && existing.dedicated != dedicated {
		s.mu.Unlock()
		return BootstrapEnsureTaskServiceResponse{}, ErrFailedPrecondition
	}
	if dedicated && s.manager.assignedGroup(request.SandboxID) != "" {
		s.mu.Unlock()
		return BootstrapEnsureTaskServiceResponse{}, ErrFailedPrecondition
	}
	if _, ok := s.manager.sandboxGroup(request.SandboxID); !ok {
		s.mu.Unlock()
		return BootstrapEnsureTaskServiceResponse{}, ErrInvalidOwner
	}
	if loaded.ContainerType == bundle.ContainerTypeContainer {
		// A container runtime starts the launcher once per container (shim v2).
		// A container of the sandbox gets the address of the sandbox's running
		// task service; it never starts one.
		state := s.bootstrap[request.SandboxID]
		s.mu.Unlock()
		if state == nil {
			return BootstrapEnsureTaskServiceResponse{}, ErrFailedPrecondition
		}
		return s.runningSandboxTaskService(ctx, state)
	}
	s.mu.Unlock()
	s.manager.readNodeLimits(ctx)
	s.manager.keepCpuset(ctx, loaded.CgroupsPath, loaded.CgroupParent)
	var pod *podcgroup.Target
	var netns *os.File
	var netnsID podNamespaceIdentity
	defer func() {
		if netns != nil {
			_ = netns.Close()
		}
	}()
	// Bootstrap resolves the Pod (its cgroup and network namespace) before it
	// returns or starts a TaskService.
	if s.manager.deps.PodCgroups != nil {
		target, err := s.manager.deps.PodCgroups.Resolve(ctx, loaded.CgroupsPath, loaded.CgroupParent)
		if err != nil {
			return BootstrapEnsureTaskServiceResponse{}, podCgroupRefusal(err)
		}
		target.NetworkNSPath = loaded.NetworkNSPath
		pod = &target
	}
	if dedicated {
		if pod == nil {
			return BootstrapEnsureTaskServiceResponse{}, ErrFailedPrecondition
		}
		netns, netnsID, err = openPodNetworkNamespace(pod.NetworkNSPath)
		if err != nil {
			return BootstrapEnsureTaskServiceResponse{}, err
		}
	}
	address, err := taskServiceTaskSocketAddress(s.manager.cfg.TaskServiceRuntimeDir, request.SandboxID)
	if err != nil {
		return BootstrapEnsureTaskServiceResponse{}, err
	}
	s.mu.Lock()
	if s.stopped() {
		s.mu.Unlock()
		return BootstrapEnsureTaskServiceResponse{}, ErrManagerNotReady
	}
	if existing := s.bootstrap[request.SandboxID]; existing != nil && existing.dedicated != dedicated {
		s.mu.Unlock()
		return BootstrapEnsureTaskServiceResponse{}, ErrFailedPrecondition
	}
	if dedicated && s.manager.assignedGroup(request.SandboxID) != "" {
		s.mu.Unlock()
		return BootstrapEnsureTaskServiceResponse{}, ErrFailedPrecondition
	}
	s.manager.mu.Lock()
	retiring := s.manager.sandboxRetirements[request.SandboxID].SandboxID != ""
	if lifetime := s.manager.sandboxLifetimes[request.SandboxID]; lifetime != nil {
		retiring = retiring || lifetime.row.Retiring || lifetime.row.OwnerSession != "" && s.bootstrap[request.SandboxID] == nil
	}
	s.manager.mu.Unlock()
	if retiring {
		s.mu.Unlock()
		return BootstrapEnsureTaskServiceResponse{}, ErrResourceExhausted
	}
	if deciding {
		// s.mu stays held from here to the registration of the reservation (or the refusal).
		decision, err := s.decisionLocked(request.SandboxID, func() (Decision, error) { return s.manager.decide(request, loaded, nil, false) })
		if err != nil {
			s.mu.Unlock()
			return BootstrapEnsureTaskServiceResponse{}, err
		}
		group, byImage = decision.Group, decision.ByImage
	}
	if cached := s.bootstrap[request.SandboxID]; cached != nil {
		s.mu.Unlock()
		cached.mu.Lock()
		// For a Manager that decides the Decision is the stored one, so a retransmit decides
		// nothing; behind a Gateway the Decision handed over again must be that same one.
		samePod := reflect.DeepEqual(cached.pod, pod) && cached.group == group && cached.byImage == byImage && (!dedicated || cached.netnsID == netnsID && cached.netns != nil)
		cached.mu.Unlock()
		if !samePod {
			return BootstrapEnsureTaskServiceResponse{}, supervisor.ErrIdentityMismatch
		}
		response, lost, cacheErr := s.cachedBootstrapResult(ctx, cached, address)
		if cacheErr != nil {
			return BootstrapEnsureTaskServiceResponse{}, cacheErr
		}
		if lost {
			// The sandbox's task service is gone. The runtime cleans it up with a
			// delete; no second task service starts for the same sandbox.
			return BootstrapEnsureTaskServiceResponse{}, ErrFailedPrecondition
		}
		return response, nil
	}
	s.manager.mu.Lock()
	if matches != nil {
		retiring = s.manager.sandboxRetirements[request.SandboxID].SandboxID != ""
		if lifetime := s.manager.sandboxLifetimes[request.SandboxID]; lifetime != nil {
			retiring = retiring || lifetime.row.Retiring
		}
	}
	if matches != nil && (stopContextError(ctx) != nil || !s.manager.ready || s.manager.poisoned || retiring || !matches()) {
		s.manager.mu.Unlock()
		s.mu.Unlock()
		return BootstrapEnsureTaskServiceResponse{}, ErrManagerNotReady
	}
	state := newTaskServiceBootstrapState(request.SandboxID)
	state.bodyCancel, state.bodyDone = attemptCancel, make(chan struct{})
	state.pod = pod
	state.group = group
	state.byImage = byImage
	state.dedicated = dedicated
	state.limits = limits
	state.netns, state.netnsID = netns, netnsID
	netns = nil
	s.bootstrap[request.SandboxID] = state
	if commit != nil {
		commit()
	}
	s.manager.mu.Unlock()
	s.mu.Unlock()

	defer close(state.bodyDone)
	fail := func(err error) (BootstrapEnsureTaskServiceResponse, error) {
		state.mu.Lock()
		if state.uncertain == nil {
			state.uncertain = err
		}
		lease, ownerSession := state.ownerLease, state.ownerSession
		state.doneOnce.Do(func() { close(state.done) })
		state.mu.Unlock()
		if lease != nil {
			lease.close()
		}
		if ownerSession != "" {
			s.mu.Lock()
			ownerConn := s.ownerConns[ownerSession]
			s.mu.Unlock()
			if ownerConn != nil {
				ownerConn.close()
			}
		}
		return BootstrapEnsureTaskServiceResponse{}, err
	}

	if _, published := s.manager.taskServiceSocket(request.SandboxID); published {
		// A published socket with no bootstrap behind it belongs to a task service
		// this server no longer tracks; a second task service never starts beside it.
		return fail(ErrAlreadyExists)
	}
	if _, statErr := os.Lstat(address); statErr == nil {
		return fail(ErrAlreadyExists)
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return fail(statErr)
	}
	if err := s.manager.requireTaskServiceSocketWritersExited(ctx, request.SandboxID, nil); err != nil {
		return fail(err)
	}

	var releasePublication Hold = noHold{}
	if matches != nil {
		var lockErr error
		releasePublication, lockErr = s.manager.acquireGatewayPublication(ctx, request.SandboxID)
		if lockErr != nil {
			return fail(lockErr)
		}
	}
	s.manager.mu.Lock()
	_, retiring = s.manager.sandboxRetirements[request.SandboxID]
	lifetime := s.manager.sandboxLifetimes[request.SandboxID]
	if retiring || lifetime != nil && (lifetime.row.Retiring || lifetime.row.OwnerSession != "") || matches != nil && (ctx.Err() != nil || !matches()) {
		s.manager.mu.Unlock()
		releasePublication.Release()
		return fail(ErrFailedPrecondition)
	}
	var directoryErr error
	if matches != nil {
		directoryErr = s.manager.publishGatewayTaskServiceDirectory(request.SandboxID)
	} else {
		_, directoryErr = s.manager.ensureTaskServiceDirectory(request.SandboxID)
	}
	s.manager.mu.Unlock()
	releasePublication.Release()
	if directoryErr != nil {
		return fail(directoryErr)
	}
	starter := s.manager.deps.TaskServices
	if starter == nil {
		return fail(ErrInvalidConfig)
	}
	startupTimeout := s.manager.cfg.StartupTimeout
	if startupTimeout == 0 {
		startupTimeout = supervisor.MaxStartupTimeout
	}
	if startupTimeout <= 0 || startupTimeout > supervisor.MaxStartupTimeout {
		return fail(ErrInvalidConfig)
	}
	startCtx, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()
	debug := request.LogLevel == "debug"
	if debug {
		// DEBUG reaches this sandbox's TaskService only: not the Manager,
		// the Hosts or another sandbox's TaskService.
		state.mu.Lock()
		state.logLevel = "debug"
		state.mu.Unlock()
	}
	handle, startErr := starter.StartTaskService(startCtx, TaskServiceStart{SandboxID: request.SandboxID, BundleDir: request.BundleDir, SocketRuntimeDir: s.manager.cfg.TaskServiceRuntimeDir, Debug: debug, Dedicated: dedicated})
	if startErr != nil {
		// The start's run may still be running: it is stopping, so the
		// registration gate (Live) refuses it, and fail marks the attempt
		// uncertain before anything of it registers. Its end belongs to the
		// Runner's table (retirement stops it, shutdown joins it).
		return fail(fmt.Errorf("start task service: %w", startErr))
	}
	identity := handle.Identity()
	if identity.Validate() != nil || identity.Role != rolerun.RoleTaskService || identity.SubjectID != request.SandboxID || identity.ManagerBootID != s.manager.bootID {
		return fail(ErrFailedPrecondition)
	}
	s.mu.Lock()
	state.mu.Lock()
	if state.registeredIdentity != identity || !state.registered || !state.published || state.record.Identity != identity || state.record.Address != address {
		state.identity = identity
		state.mu.Unlock()
		s.mu.Unlock()
		cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), supervisor.MaxCleanupTimeout)
		proof, stopErr := handle.Stop(cleanupCtx)
		cancelCleanup()
		if stopErr == nil && proof.Matches(identity) {
			_ = s.manager.retireTaskServiceContacts(identity, proof)
		}
		return fail(ErrFailedPrecondition)
	}
	state.identity = identity
	m := s.manager
	m.mu.Lock()
	owner := m.owners[state.ownerSession]
	lifetime = m.sandboxLifetimes[request.SandboxID]
	endpoint := s.bootstrapEndpointAcceptingLocked(state.ownerSession, state.ownerLease)
	// Live refuses an address whose TaskService is ending: a stop of its run is
	// under way, or it has ended, and its endpoint may not be closed yet.
	valid := !s.stopped() && s.bootstrap[request.SandboxID] == state && state.sandboxID == request.SandboxID && endpoint != nil &&
		m.deps.Runs.Live(identity) == nil &&
		state.uncertain == nil && state.registered && state.published && state.registeredIdentity == identity &&
		state.record.Identity == identity && !state.record.Retiring && m.ready && !m.poisoned &&
		state.ownerLease != nil && !rpcLeaseClosed(state.ownerLease) && owner != nil && !owner.expired &&
		owner.manager == m && owner.session == state.ownerSession && owner.sandbox == request.SandboxID &&
		owner.bootID == m.bootID && owner.process == identity && owner.lease == state.ownerLease &&
		m.taskServices[request.SandboxID] == identity && m.taskServiceSockets[request.SandboxID] == state.record &&
		m.sandboxRetirements[request.SandboxID].SandboxID == "" &&
		(lifetime == nil || !lifetime.row.Retiring && (lifetime.row.OwnerSession == "" || lifetime.row.OwnerSession == state.ownerSession))
	if !valid {
		if endpoint != nil {
			endpoint.mu.Unlock()
		}
		m.mu.Unlock()
		state.mu.Unlock()
		s.mu.Unlock()
		return fail(ErrManagerNotReady)
	}
	if owner.createDeadline.IsZero() && m.orphanSandboxHistoryAbsentLocked(request.SandboxID) {
		after := m.cfg.AbandonedSandboxAfter
		if after <= 0 {
			after = defaultAbandonedSandboxAfter
		}
		owner.createDeadline = time.Now().Add(after)
	}
	state.doneOnce.Do(func() { close(state.done) })
	logLevel := state.logLevel
	endpoint.mu.Unlock()
	m.mu.Unlock()
	state.mu.Unlock()
	s.mu.Unlock()
	return BootstrapEnsureTaskServiceResponse{Address: address, LogLevel: logLevel}, nil
}

func newTaskServiceBootstrapState(sandboxID string) *taskServiceBootstrapState {
	return &taskServiceBootstrapState{
		sandboxID: sandboxID, done: make(chan struct{}),
	}
}

func (s *IPCServer) cachedBootstrapResult(ctx context.Context, state *taskServiceBootstrapState, address string) (BootstrapEnsureTaskServiceResponse, bool, error) {
	if ctx == nil || state == nil {
		return BootstrapEnsureTaskServiceResponse{}, false, ErrInvalidConfig
	}
	select {
	case <-state.done:
	case <-ctx.Done():
		return BootstrapEnsureTaskServiceResponse{}, false, ctx.Err()
	}
	state.mu.Lock()
	if state.uncertain != nil {
		err := state.uncertain
		state.mu.Unlock()
		return BootstrapEnsureTaskServiceResponse{}, false, err
	}
	identity, registeredIdentity := state.identity, state.registeredIdentity
	recordValue, ownerLease, ownerSession := state.record, state.ownerLease, state.ownerSession
	if !state.registered || !state.published || identity.Validate() != nil || identity.Role != rolerun.RoleTaskService ||
		identity.SubjectID != state.sandboxID || identity.ManagerBootID != s.manager.bootID || registeredIdentity != identity ||
		recordValue.Identity != identity || recordValue.Address != address || recordValue.Device == 0 || recordValue.Inode == 0 ||
		ownerLease == nil || ownerSession == "" {
		state.mu.Unlock()
		return BootstrapEnsureTaskServiceResponse{}, false, retainBootstrapUncertainty(state, ErrManagerNotReady)
	}
	state.mu.Unlock()
	liveErr := s.manager.deps.Runs.Live(identity)
	if err := ctx.Err(); err != nil {
		return BootstrapEnsureTaskServiceResponse{}, false, err
	}
	// A run that is no longer live decides the answer by itself, however far its
	// deregistration has come, and nothing is remembered. While a stop of it is
	// under way there is no evidence of its end: it is refused for now, without
	// waiting. An ended run is the loss of the TaskService.
	notLive := func(err error) (BootstrapEnsureTaskServiceResponse, bool, error) {
		if errors.Is(err, rolerun.ErrStopping) {
			return BootstrapEnsureTaskServiceResponse{}, false, ErrManagerNotReady
		}
		return BootstrapEnsureTaskServiceResponse{}, true, nil
	}
	if errors.Is(liveErr, rolerun.ErrNotLive) {
		return notLive(liveErr)
	}
	// A mismatch seen as the run ends is that deregistration, not an
	// uncertainty to remember.
	mismatch := func(err error) (BootstrapEnsureTaskServiceResponse, bool, error) {
		if now := s.manager.deps.Runs.Live(identity); errors.Is(now, rolerun.ErrNotLive) {
			return notLive(now)
		}
		return BootstrapEnsureTaskServiceResponse{}, false, retainBootstrapUncertainty(state, err)
	}
	if !bootstrapOwnerBindingMatches(s.manager, state, identity) {
		return mismatch(ErrManagerNotReady)
	}
	if published, ok := s.manager.taskServiceSocket(state.sandboxID); !ok {
		return mismatch(ErrNotFound)
	} else if published != recordValue {
		return mismatch(ErrFailedPrecondition)
	}
	if liveErr != nil {
		return mismatch(liveErr)
	}
	if rpcLeaseClosed(ownerLease) {
		return BootstrapEnsureTaskServiceResponse{}, true, nil
	}
	s.mu.Lock()
	state.mu.Lock()
	m := s.manager
	m.mu.Lock()
	owner := m.owners[ownerSession]
	lifetime := m.sandboxLifetimes[state.sandboxID]
	endpoint := s.bootstrapEndpointAcceptingLocked(ownerSession, ownerLease)
	valid := !s.stopped() && s.bootstrap[state.sandboxID] == state && ctx.Err() == nil && m.ready && !m.poisoned && endpoint != nil &&
		state.uncertain == nil && state.registered && state.published && state.identity == identity &&
		state.registeredIdentity == identity && state.record == recordValue && !recordValue.Retiring &&
		state.ownerSession == ownerSession && state.ownerLease == ownerLease && !rpcLeaseClosed(ownerLease) &&
		owner != nil && !owner.expired && owner.manager == m && owner.session == ownerSession &&
		owner.sandbox == state.sandboxID && owner.bootID == m.bootID && owner.process == identity && owner.lease == ownerLease &&
		m.taskServices[state.sandboxID] == identity && m.taskServiceSockets[state.sandboxID] == recordValue &&
		m.sandboxRetirements[state.sandboxID].SandboxID == "" &&
		(lifetime == nil || !lifetime.row.Retiring && (lifetime.row.OwnerSession == "" || lifetime.row.OwnerSession == ownerSession))
	if valid {
		valid = m.refreshCreateDeadlineLocked(owner, state.sandboxID)
	}
	logLevel := state.logLevel
	if endpoint != nil {
		endpoint.mu.Unlock()
	}
	m.mu.Unlock()
	state.mu.Unlock()
	s.mu.Unlock()
	if !valid {
		return BootstrapEnsureTaskServiceResponse{}, false, ErrManagerNotReady
	}
	return BootstrapEnsureTaskServiceResponse{Address: address, LogLevel: logLevel}, false, nil
}

func (s *IPCServer) bootstrapEndpointAcceptingLocked(session string, lease *rpcLease) *DirectOwner {
	h, ok := s.ownerConns[session].(*DirectOwner)
	if !ok || h == nil || lease == nil {
		return nil
	}
	h.mu.Lock()
	if h.closed || h.ctx.Err() != nil || h.server != s || h.lease != lease || h.owner == nil || h.owner.Session != session {
		h.mu.Unlock()
		return nil
	}
	return h
}

func (m *Manager) refreshCreateDeadlineLocked(owner *ownerCapability, sandboxID string) bool {
	if owner.createDeadline.IsZero() {
		return true
	}
	now := time.Now()
	if !now.Before(owner.createDeadline) {
		return false
	}
	if m.orphanSandboxHistoryAbsentLocked(sandboxID) {
		after := m.cfg.AbandonedSandboxAfter
		if after <= 0 {
			after = defaultAbandonedSandboxAfter
		}
		owner.createDeadline = now.Add(after)
	}
	return true
}

func bootstrapOwnerBindingMatches(manager *Manager, state *taskServiceBootstrapState, identity rolerun.Identity) bool {
	if manager == nil || state == nil {
		return false
	}
	state.mu.Lock()
	sandboxID, ownerSession, ownerLease := state.sandboxID, state.ownerSession, state.ownerLease
	state.mu.Unlock()
	if ownerSession == "" || ownerLease == nil {
		return false
	}
	manager.mu.Lock()
	owner := manager.owners[ownerSession]
	matches := owner != nil && owner.sandbox == sandboxID && owner.bootID == manager.bootID &&
		owner.process == identity && owner.lease == ownerLease && manager.taskServices[sandboxID] == identity
	manager.mu.Unlock()
	return matches
}

func rpcLeaseClosed(lease *rpcLease) bool {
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

func retainBootstrapUncertainty(state *taskServiceBootstrapState, err error) error {
	if err == nil {
		err = ErrManagerNotReady
	}
	state.mu.Lock()
	if state.uncertain == nil {
		state.uncertain = err
	}
	err = state.uncertain
	state.mu.Unlock()
	return err
}

// dedicatedPodLimits takes a dedicated Pod's declared limits, both of them
// present (validateBootstrap), and cuts the memory limit down to whole pages,
// as the kernel keeps memory.max. This is the one place that does it: the
// result is what every memory admission of the Pod reads and what its Host's
// unit is given. A result too small for the Host and one task is refused, with
// the declared limits.
func (m *Manager) dedicatedPodLimits(declared bundle.PodLimits) (bundle.PodLimits, error) {
	limits := declared
	limits.MemoryBytes -= limits.MemoryBytes % int64(os.Getpagesize())
	host, heap := m.cfg.Limits.CommonHostCostBytes, m.cfg.Limits.TaskHeapLimitBytes
	if limits.MemoryBytes <= 0 || uint64(limits.MemoryBytes) < host || uint64(limits.MemoryBytes)-host < heap {
		return bundle.PodLimits{}, api.NewRefusal(api.ReasonPodLimitsRequired, "", bundle.PodLimitsRequired{
			MemoryBytes: declared.MemoryBytes, CPUQuota: declared.CPUQuota, CPUPeriod: declared.CPUPeriod,
			// The configuration keeps the sum within a Host's memory.
			NeededBytes: LeastHostMemory(m.cfg.Limits),
		})
	}
	return limits, nil
}

// ValidateBootstrap applies the startup checks shared by the roles that
// bootstrap Pods: the role (handlers) must take the Pod's handler, and the
// Pod's bundle and limits must be ones it can run. It does not ask how much
// memory a dedicated Pod needs: the Manager that starts its Host does
// (dedicatedPodLimits).
func ValidateBootstrap(ctx context.Context, request BootstrapEnsureTaskServiceRequest, roots []string, handlers Handlers) (bundle.Bundle, error) {
	dedicated, err := handlers.Admit(request.RuntimeHandler)
	if err != nil {
		return bundle.Bundle{}, err
	}
	return validateBootstrap(ctx, request, roots, dedicated)
}

func validateBootstrap(ctx context.Context, request BootstrapEnsureTaskServiceRequest, roots []string, dedicated bool) (bundle.Bundle, error) {
	if ctx == nil || !fsguard.ValidID(request.SandboxID) || request.BundleDir == "" || !filepath.IsAbs(request.BundleDir) ||
		filepath.Clean(request.BundleDir) != request.BundleDir || !utf8.ValidString(request.BundleDir) ||
		len(request.BundleDir) > fsguard.MaxPathBytes || strings.IndexByte(request.BundleDir, 0) >= 0 ||
		(request.LogLevel != "" && request.LogLevel != "debug") {
		return bundle.Bundle{}, ErrFailedPrecondition
	}
	loaded, err := validateStartupBundlePolicy(ctx, request.SandboxID, roots, request.BundleDir, dedicated)
	if err != nil {
		return bundle.Bundle{}, err
	}
	if err := ctx.Err(); err != nil {
		return bundle.Bundle{}, err
	}
	if loaded.ContainerType == bundle.ContainerTypeSandbox {
		if err := loaded.PodLimits.RefusalFor(dedicated); err != nil {
			return bundle.Bundle{}, err
		}
	}
	return loaded, nil
}

func validateStartupBundle(ctx context.Context, sandboxID string, roots []string, path string) (bundle.Bundle, error) {
	return validateStartupBundlePolicy(ctx, sandboxID, roots, path, false)
}

func validateStartupBundlePolicy(ctx context.Context, sandboxID string, roots []string, path string, dedicated bool) (bundle.Bundle, error) {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil || resolved != path {
		return bundle.Bundle{}, ErrFailedPrecondition
	}
	if !bundleUnderTrustedRoot(roots, path) {
		return bundle.Bundle{}, ErrFailedPrecondition
	}
	config, err := os.Lstat(filepath.Join(path, "config.json"))
	if err != nil || !config.Mode().IsRegular() || config.Mode().Perm()&0o022 != 0 {
		return bundle.Bundle{}, ErrFailedPrecondition
	}
	if stat, ok := config.Sys().(*syscall.Stat_t); !ok || uint32(stat.Uid) != uint32(os.Geteuid()) {
		return bundle.Bundle{}, ErrFailedPrecondition
	}
	loadConfig := bundle.LoadConfig
	if dedicated {
		loadConfig = bundle.LoadDedicatedConfig
	}
	loaded, err := loadConfig(ctx, path)
	if errors.Is(err, bundle.ErrUnsupportedProfile) {
		return bundle.Bundle{}, err
	}
	if err != nil || loaded.SandboxID != sandboxID {
		return bundle.Bundle{}, ErrFailedPrecondition
	}
	if loaded.ContainerType != bundle.ContainerTypeSandbox && loaded.ContainerType != bundle.ContainerTypeContainer {
		return bundle.Bundle{}, ErrFailedPrecondition
	}
	return loaded, nil
}

// bundleUnderTrustedRoot reports whether path is a directory below one of the
// trusted roots, with the root and every directory down to path owned by the
// Manager's effective UID, not group- or world-writable and not a symlink, so
// no other user can replace any part of the path.
func bundleUnderTrustedRoot(roots []string, path string) bool {
	for _, root := range roots {
		canonical, err := filepath.EvalSymlinks(root)
		if err != nil || canonical != root {
			continue
		}
		relative, err := filepath.Rel(root, path)
		if err != nil || relative == "." || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) || filepath.IsAbs(relative) {
			continue
		}
		current := root
		trusted := trustedDirectory(current)
		for _, component := range strings.Split(relative, string(filepath.Separator)) {
			if !trusted {
				break
			}
			current = filepath.Join(current, component)
			trusted = trustedDirectory(current)
		}
		if trusted {
			return true
		}
	}
	return false
}

func trustedDirectory(path string) bool {
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0o022 != 0 {
		return false
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	return ok && uint32(stat.Uid) == uint32(os.Geteuid())
}

// bundleRoots are the trusted roots of startup bundles: the runtime directory
// and the configured container runtime storage roots.
func (m *Manager) bundleRoots() []string {
	return append([]string{m.cfg.RuntimeDir}, m.cfg.BundleRoots...)
}

// runningSandboxTaskService returns the address of the sandbox's task service when its
// bootstrap completed and the task service is still live.
func (s *IPCServer) runningSandboxTaskService(ctx context.Context, state *taskServiceBootstrapState) (BootstrapEnsureTaskServiceResponse, error) {
	address, err := taskServiceTaskSocketAddress(s.manager.cfg.TaskServiceRuntimeDir, state.sandboxID)
	if err != nil {
		return BootstrapEnsureTaskServiceResponse{}, err
	}
	if s.stopped() {
		return BootstrapEnsureTaskServiceResponse{}, ErrManagerNotReady
	}
	response, lost, err := s.cachedBootstrapResult(ctx, state, address)
	if err != nil {
		return BootstrapEnsureTaskServiceResponse{}, err
	}
	if lost {
		return BootstrapEnsureTaskServiceResponse{}, ErrFailedPrecondition
	}
	return response, nil
}

// registerOwner registers the TaskService run identity, which the runner is
// running for sandboxID, as the sandbox's owner.
func (s *IPCServer) registerOwner(ctx context.Context, peer launchsvc.PeerIdentity, lease *rpcLease, sandboxID string, identity rolerun.Identity, heldAll func([]api.TaskKey) bool) (Owner, error) {
	state := s.bootstrapState(sandboxID)
	if state == nil || lease == nil {
		return Owner{}, ErrInvalidOwner
	}
	if identity.Validate() != nil || identity.Role != rolerun.RoleTaskService || identity.SubjectID != sandboxID || identity.ManagerBootID != s.manager.bootID ||
		s.manager.deps.Runs.Live(identity) != nil {
		return Owner{}, ErrInvalidOwner
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.uncertain != nil || state.registered || state.identity != (rolerun.Identity{}) && state.identity != identity {
		return Owner{}, ErrInvalidOwner
	}
	owner, err := s.manager.registerOwner(ctx, sandboxID, TaskServiceIdentity{Peer: peer, Lease: lease, Process: identity, HeldAll: heldAll}, state.pod, state.group, state.byImage, state.dedicated, state.limits, state.netns, state.netnsID)
	if err != nil {
		return Owner{}, err
	}
	state.registered = true
	state.registeredIdentity = identity
	state.ownerSession = owner.Session
	state.ownerLease = lease
	return owner, nil
}
