package hostpool

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/grant"
	"github.com/runv8/runv8/internal/adapters/hostlink/hostclient"
	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/logs/logbuf"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

// MaxUnappliedOutputBytes is the Host client's budget for unapplied Invoke output.
const MaxUnappliedOutputBytes = hostclient.MaxUnappliedOutputBytes

// Pool is the Host pool. Its lock contract with its user: the
// pool's mu and socketPinMu are taken after any lock of the caller's (the
// Manager calls pool methods holding the Host-exit slot or its own mutex).
// The pool holds no reference to its user; only two methods run a function
// the caller passes in, and they run it under the pool's locks: WithGroupsHeld
// runs f with mu held, and DumpRecords runs put and inner with socketPinMu
// held for reading (the dump calls it inside WithGroupsHeld, so mu is held
// too). Such a function must not take Manager.mu, which its caller already
// holds, nor call a pool method that takes mu or socketPinMu. The dump nests
// mu, then socketPinMu (read), then the locks inner takes; no other holder of
// socketPinMu takes mu.
type Pool struct {
	socketFiles fsguard.Operations
	config      HostPoolConfig
	spawn       Processes

	// socketPinMu guards hostDirectories and socketPins, and serializes the
	// full-pin scan with exact pin deletion. It is taken after mu. Only the
	// dump takes other locks while holding it (for reading): the Front
	// Registry's, the control socket owner's and the supervisor's table lock,
	// in the order of the package doc; every other holder takes nothing.
	socketPinMu sync.RWMutex
	// hostDirectories holds each Host directory's allocation note by HostID;
	// socketPins holds each READY Host's socket pins by SpawnID.
	hostDirectories map[string]hostDirectoryRow
	socketPins      map[string]hostSocketPinRow
	mu              sync.RWMutex
	groups          map[string]*hostStartup
	events          *EventPumps
	// Both describe the entries in groups and are updated under mu.

	// leftDirectories, under mu, are the HostIDs whose directories
	// CleanupLeftDirectories has still to remove; cleaningLeft is set while a
	// call of it is at that.
	leftDirectories []string
	cleaningLeft    bool
}

func (p *Pool) HostEvents() *EventPumps {
	if p == nil {
		return nil
	}
	return p.events
}

type hostStartup struct {
	done     chan struct{}
	workers  uint16
	hostID   string // the Host's socket directory, once its allocation note exists
	identity supervisor.ProcessIdentity
	backend  Backend
	err      error
}

// Processes is what the pool needs of the process supervisor: spawning a
// Host, and retiring the processes of a Host directory.
type Processes interface {
	Spawn(context.Context, supervisor.ProcessConfig) (supervisor.ProcessIdentity, error)
	SpawnDedicated(context.Context, supervisor.ProcessConfig, supervisor.DedicatedPod) (supervisor.ProcessIdentity, error)
	Fence(ctx context.Context, identity supervisor.ProcessIdentity) (supervisor.Evidence, error)
	AcknowledgeExit(ctx context.Context, identity supervisor.ProcessIdentity, evidence supervisor.ProcessExitedEvidence) error
	ConfirmFailedRetired(ctx context.Context, process supervisor.ProcessRecord) (supervisor.FailedStartRetiredEvidence, error)
	ForgetFailedRetired(ctx context.Context, process supervisor.ProcessRecord) error
	Process(spawnID string) (supervisor.ProcessRecord, error)
	Processes(role supervisor.Role, subject string) ([]supervisor.ProcessRecord, error)
}

// NewHostPool validates trusted host startup configuration. A zero startup
// timeout and worker count select the bounds of five seconds and two
// workers respectively.
func NewHostPool(config HostPoolConfig, processes Processes) (*Pool, error) {
	if config.HostUser != nil {
		user := *config.HostUser
		if user.UID <= 0 || user.GID <= 0 || uint64(user.UID) >= 1<<32-1 || uint64(user.GID) >= 1<<32-1 ||
			supervisor.IsDynamicID(user.UID) || supervisor.IsDynamicID(user.GID) {
			return nil, api.ErrInvalidConfig
		}
		config.HostUser = &user
	}
	if config.DedicatedHostUser != DedicatedUnused && config.DedicatedHostUser != DedicatedDynamic {
		return nil, api.ErrInvalidConfig
	}
	if processes == nil || config.ManagerBootID == "" || !fsguard.ValidID(config.ManagerBootID) {
		return nil, api.ErrInvalidConfig
	}
	if config.RuntimeDir == "" || !filepath.IsAbs(config.RuntimeDir) || filepath.Clean(config.RuntimeDir) != config.RuntimeDir ||
		fsguard.ContainsNUL(config.RuntimeDir) || len(config.RuntimeDir) > fsguard.MaxPathBytes {
		return nil, api.ErrInvalidConfig
	}
	if err := fsguard.ValidatePrivateDirectory(config.RuntimeDir); err != nil {
		return nil, fmt.Errorf("validate HostPool runtime directory: %w", err)
	}
	if config.HostExecutable == "" || !filepath.IsAbs(config.HostExecutable) || filepath.Clean(config.HostExecutable) != config.HostExecutable || fsguard.ContainsNUL(config.HostExecutable) {
		return nil, api.ErrInvalidConfig
	}
	if config.WorkingDirectory == "" {
		config.WorkingDirectory = filepath.Dir(config.HostExecutable)
	}
	if !filepath.IsAbs(config.WorkingDirectory) || filepath.Clean(config.WorkingDirectory) != config.WorkingDirectory || fsguard.ContainsNUL(config.WorkingDirectory) {
		return nil, api.ErrInvalidConfig
	}
	if config.StartupTimeout < 0 || config.StartupTimeout > supervisor.MaxStartupTimeout {
		return nil, api.ErrInvalidConfig
	}
	if config.StartupTimeout == 0 {
		config.StartupTimeout = supervisor.MaxStartupTimeout
	}
	if config.WorkerCount == 0 {
		config.WorkerCount = 2
	}
	if config.WorkerCount > MaxHostWorkers || config.MaxTasksPerHost == 0 || config.Times.Check() != nil {
		return nil, api.ErrInvalidConfig
	}
	for _, value := range config.HostArgs {
		if strings.IndexByte(value, 0) >= 0 || reservedHostArgument(value) {
			return nil, api.ErrInvalidConfig
		}
	}
	for _, value := range config.HostEnv {
		if strings.IndexByte(value, 0) >= 0 || !strings.Contains(value, "=") {
			return nil, api.ErrInvalidConfig
		}
	}
	// AF_UNIX sun_path includes the terminating NUL. Keep the complete paths
	// below the platform limit before generating any process identity.
	if len(filepath.Join(config.RuntimeDir, "hosts", strings.Repeat("a", 32), "control.sock")) >= 108 ||
		len(filepath.Join(config.RuntimeDir, "hosts", strings.Repeat("a", 32), "invoke.sock")) >= 108 {
		return nil, api.ErrInvalidConfig
	}
	config.HostArgs = append([]string(nil), config.HostArgs...)
	config.HostEnv = append([]string(nil), config.HostEnv...)
	return &Pool{config: config, spawn: processes, groups: make(map[string]*hostStartup), events: newHostEventPumps()}, nil
}

func reservedHostArgument(value string) bool {
	for _, name := range []string{"--control-socket", "--invoke-socket", "--invoke-response-bytes", "--managed-ready-fd", "--managed-listeners", "--worker-count", "--room-bytes", "--fetch-limits", "--binding-limits", "--times", "--log-level"} {
		if value == name || strings.HasPrefix(value, name+"=") {
			return true
		}
	}
	return false
}

// GroupHost is how the Manager wants one group's Host started.
type GroupHost struct {
	// SingleSandbox: the group holds one sandbox only (its ID is the group), so
	// its Host runs one worker; a shared Host runs the configured count.
	SingleSandbox bool
	// Pod, when set, makes the Host a dedicated one: a transient unit in the
	// Pod's own cgroup with the Pod's limits and network namespace, run as a
	// dynamic user, with one worker. Where DedicatedHostUser is DedicatedUnused
	// the start refuses with ErrInvalidConfig.
	Pod *supervisor.DedicatedPod
	// RoomBytes is the sizes of the Host's four rooms, which every Host is
	// started with: the input of the calls, the answers, the connections that
	// wait and fetch().
	RoomBytes [4]uint64
	// Fetch holds the fetch and timer limits passed to every Host.
	Fetch FetchLimits
	// Bindings holds the binding read limits passed to every Host.
	Bindings BindingLimits
}

// BindingLimits holds the Manager's effective limits for the Host's reads.
type BindingLimits struct {
	FileBytes, ReadOverhead                                uint64
	NameBytes, KeyBytes, ConcurrentReads, RoadRequestBytes uint32
}

// FetchLimits holds the fetch and timer limits of a Workers call.
type FetchLimits struct {
	// ResponseBodyBytes is the most a response's body may have.
	ResponseBodyBytes uint64
	// RequestsPerCall is the most requests a call may make.
	RequestsPerCall uint32
	// ConcurrentRequestsPerCall limits how many requests can await headers or a file.
	ConcurrentRequestsPerCall uint32
	// MaxTimers is the most timers a call may have at once.
	MaxTimers uint32
}

// workers is the Host's worker count: one for a Host that serves one sandbox
// (a dedicated Host always does), the configured count otherwise.
func (h GroupHost) workers(configured uint16) uint16 {
	if h.SingleSandbox || h.Pod != nil {
		return 1
	}
	return configured
}

// ReadyForGroup coalesces concurrent startup for one manager-selected group.
// An uncertain spawn or a committed process whose sockets fail to become
// available remains cached so a later request cannot create a duplicate. A
// dedicated Host's start that failed and was proven over leaves no entry in the
// pool; one that could not be ended is retained as a failed start with the
// partial identity the Supervisor returned (the error wraps
// supervisor.ErrUncertainSpawn): the Manager ends it by its SpawnID, and the
// Pod stays closed to a new start until that generation is gone.
func (p *Pool) ReadyForGroup(ctx context.Context, sharingGroup string, host GroupHost) (supervisor.ProcessIdentity, Backend, error) {
	if p == nil || ctx == nil || !fsguard.ValidID(sharingGroup) || host.Pod != nil && p.config.DedicatedHostUser != DedicatedDynamic {
		return supervisor.ProcessIdentity{}, nil, api.ErrInvalidConfig
	}
	if err := ctx.Err(); err != nil {
		return supervisor.ProcessIdentity{}, nil, err
	}
	p.mu.Lock()
	if existing := p.groups[sharingGroup]; existing != nil {
		p.mu.Unlock()
		return waitForHostStartup(ctx, existing)
	}
	startup := &hostStartup{done: make(chan struct{}), workers: host.workers(p.config.WorkerCount)}
	p.groups[sharingGroup] = startup
	p.mu.Unlock()

	p.startGroup(ctx, sharingGroup, startup, host)
	return startup.identity, startup.backend, startup.err
}

func waitForHostStartup(ctx context.Context, startup *hostStartup) (supervisor.ProcessIdentity, Backend, error) {
	select {
	case <-startup.done:
		return startup.identity, startup.backend, startup.err
	case <-ctx.Done():
		return supervisor.ProcessIdentity{}, nil, ctx.Err()
	}
}

func (p *Pool) startGroup(ctx context.Context, group string, startup *hostStartup, host GroupHost) {
	dedicated, rooms := host.Pod, host.RoomBytes
	startupCtx, cancel := context.WithTimeout(ctx, p.config.StartupTimeout)
	defer cancel()
	startupDeadline, hasStartupDeadline := startupCtx.Deadline()

	hostID, hostDir, err := p.allocateHostSocketDirectory(group)
	startup.hostID = hostID
	if err != nil {
		p.finishGroup(group, startup, supervisor.ProcessIdentity{}, nil, err, errors.Is(err, supervisor.ErrUncertainSpawn))
		return
	}
	socketDirectoryPin, err := pinHostSocketDirectory(filepath.Join(p.config.RuntimeDir, "hosts"), hostDir)
	if err != nil {
		cleanupErr := p.cleanupHostStartupFailure(hostID)
		failure := errors.Join(fmt.Errorf("pin Host socket directory: %w", err), cleanupErr)
		if cleanupErr != nil {
			failure = errors.Join(supervisor.ErrUncertainSpawn, failure)
		}
		p.finishGroup(group, startup, supervisor.ProcessIdentity{}, nil, failure, cleanupErr != nil)
		return
	}
	controlPath := filepath.Join(hostDir, "control.sock")
	invokePath := filepath.Join(hostDir, "invoke.sock")
	args := append([]string(nil), p.config.HostArgs...)
	bindings := host.Bindings
	args = append(args,
		"--control-socket", controlPath,
		"--invoke-socket", invokePath,
		"--invoke-response-bytes",
		"--managed-ready-fd=3",
		"--worker-count", strconv.Itoa(int(startup.workers)),
		"--room-bytes", fmt.Sprintf("%d,%d,%d,%d", rooms[0], rooms[1], rooms[2], rooms[3]),
		"--fetch-limits", fmt.Sprintf("%d,%d,%d,%d", host.Fetch.ResponseBodyBytes, host.Fetch.RequestsPerCall, host.Fetch.ConcurrentRequestsPerCall, host.Fetch.MaxTimers),
		"--binding-limits", fmt.Sprintf("%d,%d,%d,%d,%d,%d",
			bindings.FileBytes, bindings.NameBytes, bindings.KeyBytes, bindings.ConcurrentReads, bindings.ReadOverhead, bindings.RoadRequestBytes),
		"--times", p.config.Times.HostArgument(),
	)
	if p.config.Diag.Debug() {
		args = append(args, "--log-level", "debug")
	}
	process := supervisor.ProcessConfig{
		Role: supervisor.RoleHost, SubjectID: hostID,
		Executable: p.config.HostExecutable, Args: args,
		Env: append([]string(nil), p.config.HostEnv...), WorkingDir: p.config.WorkingDirectory,
		StartupTimeout: p.config.StartupTimeout,
	}
	// A dedicated Host takes no HostIdentity: systemd gives its unit the user.
	if dedicated != nil {
		process.DedicatedSockets = supervisor.HostSockets{Control: controlPath, Invoke: invokePath}
	} else if user := p.config.HostUser; user != nil {
		process.HostIdentity = &supervisor.HostIdentity{UID: user.UID, GID: user.GID, ControlSocket: controlPath, InvokeSocket: invokePath}
	}
	var identity supervisor.ProcessIdentity
	var spawnErr error
	if dedicated != nil {
		identity, spawnErr = p.spawn.SpawnDedicated(startupCtx, process, *dedicated)
		if spawnErr != nil && !HasProcessIdentity(identity) {
			// No identity names a generation: nothing was started, or the
			// Supervisor proved the start over (an uncertain start always comes
			// with an identity and is retained below). The Host's directory only
			// holds the sockets the Manager bound and nothing serves them: they
			// are removed, by CleanupLeftDirectories if that fails now: the Pod's
			// next start has a directory of its own.
			if cleanupErr := p.cleanupDedicatedStartupFailure(hostID); cleanupErr != nil {
				spawnErr = errors.Join(supervisor.ErrUncertainSpawn, spawnErr, cleanupErr)
				p.mu.Lock()
				p.leftDirectories = append(p.leftDirectories, hostID)
				p.mu.Unlock()
			}
			p.finishGroup(group, startup, supervisor.ProcessIdentity{}, nil, spawnErr, false)
			return
		}
	} else {
		identity, spawnErr = p.spawn.Spawn(startupCtx, process)
	}
	if spawnErr != nil {
		if HasProcessIdentity(identity) || errors.Is(spawnErr, supervisor.ErrUncertainSpawn) {
			uncertainErr := errors.Join(supervisor.ErrUncertainSpawn, spawnErr)
			p.finishGroup(group, startup, identity, nil, uncertainErr, true)
			return
		}
		cleanupErr := p.cleanupHostStartupFailure(hostID)
		if cleanupErr != nil {
			spawnErr = errors.Join(supervisor.ErrUncertainSpawn, spawnErr, cleanupErr)
		}
		p.finishGroup(group, startup, supervisor.ProcessIdentity{}, nil, spawnErr, cleanupErr != nil)
		return
	}
	if err := validateHostPoolIdentity(identity, p.config.ManagerBootID, hostID); err != nil {
		identityErr := errors.Join(supervisor.ErrUncertainSpawn, err)
		p.finishGroup(group, startup, identity, nil, identityErr, true)
		return
	}
	if err := startupCtx.Err(); err != nil {
		p.finishGroup(group, startup, identity, nil, err, true)
		return
	}
	socketCleanup, captureErr := captureHostSocketCleanup(identity, socketDirectoryPin, controlPath, invokePath)
	if captureErr != nil {
		p.finishGroup(group, startup, identity, nil, fmt.Errorf("capture READY Host socket identities: %w", captureErr), true)
		return
	}
	if err := p.pinHostSockets(socketCleanup); err != nil {
		p.finishGroup(group, startup, identity, nil, err, true)
		return
	}
	hostCalls := hostclient.HostCallLog{Writer: p.config.Diag, HostPID: identity.PID, HostStart: identity.StartTimeTicks,
		Correlate: p.config.Correlate}
	client, dialErr := hostclient.DialWithLog(startupCtx, controlPath, invokePath, hostCalls, int(p.config.MaxTasksPerHost), p.config.Times)
	if dialErr != nil {
		p.finishGroup(group, startup, identity, nil, fmt.Errorf("connect READY host sockets: %w", dialErr), true)
		return
	}
	if err := verifyHostSocketCleanupRecord(socketCleanup); err != nil {
		closeErr := client.Close()
		p.finishGroup(group, startup, identity, nil, errors.Join(err, closeErr), true)
		return
	}
	if err := hostPoolStartupBudgetError(startupCtx, startupDeadline, hasStartupDeadline); err != nil {
		closeErr := client.Close()
		p.finishGroup(group, startup, identity, nil, errors.Join(err, closeErr), true)
		return
	}
	backend := &hostBackend{client: client, workerCount: startup.workers}
	backend.gate.failed = client.TransportFailure()
	backend.gate.closing = client.Ban
	p.finishGroup(group, startup, identity, backend, nil, true)
}

func hostPoolStartupBudgetError(ctx context.Context, deadline time.Time, hasDeadline bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !hasDeadline || !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

func (p *Pool) finishGroup(group string, startup *hostStartup, identity supervisor.ProcessIdentity, backend Backend, err error, retain bool) {
	startup.identity, startup.backend, startup.err = identity, backend, err
	p.mu.Lock()
	if p.groups[group] == startup && !retain {
		delete(p.groups, group)
	}
	close(startup.done)
	p.mu.Unlock()
}

func HasProcessIdentity(identity supervisor.ProcessIdentity) bool {
	return identity.SpawnID != "" || identity.Role != "" || identity.SubjectID != "" || identity.PID != 0 ||
		identity.StartTimeTicks != 0 || identity.ManagerBootID != "" || identity.CgroupPath != "" ||
		identity.CgroupDevice != 0 || identity.CgroupInode != 0
}

func validateHostPoolIdentity(identity supervisor.ProcessIdentity, bootID, hostID string) error {
	if err := identity.Validate(); err != nil {
		return fmt.Errorf("Supervisor returned incomplete READY host identity: %w", err)
	}
	if identity.Role != supervisor.RoleHost || identity.SubjectID != hostID || identity.ManagerBootID != bootID {
		return fmt.Errorf("Supervisor returned host identity outside the requested role, HostID, or manager boot: %w", supervisor.ErrIdentityMismatch)
	}
	return nil
}

type hostBackend struct {
	client      *hostclient.Client
	workerCount uint16
	// gate counts the wire calls in flight and refuses new ones once the
	// Host's end has begun (the Manager's host_end.go).
	gate CallGate
}

func (b *hostBackend) CallGate() *CallGate { return &b.gate }

func (b *hostBackend) Events() <-chan hostproto.Event { return b.client.Events() }
func (b *hostBackend) Logs() *logbuf.Buffer[hostproto.TaskKey] {
	return b.client.Logs()
}
func (b *hostBackend) SetLogAdmit(admit func(hostproto.TaskKey) (bool, error)) {
	b.client.SetLogAdmit(admit)
}
func (b *hostBackend) OpenRoad() (*os.File, error)   { return b.client.OpenRoad() }
func (b *hostBackend) RoadLost(cause error)          { b.client.RoadLost(cause) }
func (b *hostBackend) Grants() (*grant.Table, error) { return b.client.Grants() }
func (b *hostBackend) Banned() <-chan struct{}       { return b.client.Banned() }
func (b *hostBackend) WorkerCount() uint16           { return b.workerCount }
func (b *hostBackend) Close() error                  { return b.client.Close() }
func (b *hostBackend) TransportFailure() <-chan struct{} {
	return b.client.TransportFailure()
}

// Call sends one call through the gate and hands its result to apply,
// exactly once, on the client's apply goroutine (never the caller's). A call
// the gate admitted counts in it until apply has returned, also when its
// caller stopped waiting and when its request could not be built
// (NotWritten with that error). A call the gate refuses (the Host's end
// began, or a stream of this client failed) is NotWritten with
// ErrHostRefused and never counts.
func (b *hostBackend) Call(ctx context.Context, key hostproto.TaskKey, method hostproto.Method, payload any, apply CallApplier) {
	if !b.gate.enter() {
		b.client.Refuse(func(result hostclient.Result) { apply(callResultOf(result)) }, ErrHostRefused)
		return
	}
	leave := func(result hostclient.Result) {
		apply(callResultOf(result))
		b.gate.leave()
	}
	if init, ok := payload.(hostproto.InitializePayload); method == hostproto.MethodInitialize && ok && init.DeadlineUnixMS > 0 {
		request, err := hostproto.BuildInitialize(key, init)
		if err != nil {
			b.client.Refuse(leave, err)
			return
		}
		b.client.CallBuilt(ctx, request, leave)
		return
	}
	request, err := hostproto.NewRequest(method, key, payload)
	if err != nil {
		b.client.Refuse(leave, err)
		return
	}
	b.client.Call(ctx, request, leave)
}

// CallBuilt is Call for a request built once: through the gate as Call.
func (b *hostBackend) CallBuilt(ctx context.Context, request *hostproto.BuiltRequest, apply CallApplier) {
	if !b.gate.enter() {
		b.client.Refuse(func(result hostclient.Result) { apply(callResultOf(result)) }, ErrHostRefused)
		return
	}
	b.client.CallBuilt(ctx, request, func(result hostclient.Result) {
		apply(callResultOf(result))
		b.gate.leave()
	})
}

var _ Backend = (*hostBackend)(nil)
