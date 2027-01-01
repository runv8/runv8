//go:build linux && amd64

package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/bundle"
	"github.com/runv8/runv8/internal/criruntime"
	"github.com/runv8/runv8/internal/keylock"
	"github.com/runv8/runv8/internal/launchsvc"
	"github.com/runv8/runv8/internal/manager"
	"github.com/runv8/runv8/internal/placement"
	"github.com/runv8/runv8/internal/privatedir"
	"github.com/runv8/runv8/internal/supervisor"
	"golang.org/x/sys/unix"
)

// placementHandlers is which handlers' Pods the placement role takes: it routes
// Pods to Gateways and starts no Host itself, so the shared handler alone (the
// one value to change if it ever takes another).
const placementHandlers = manager.HandlersShared

type placementHandler struct {
	mu                         sync.Mutex
	stopped                    bool
	connections                map[*launchsvc.Conn]struct{}
	unitLocks                  keylock.Set // one lock per Gateway instance
	stopWaits                  stopWaits   // who waits for a stop to be recorded
	sweepNow                   chan struct{}
	ctx                        context.Context
	roots, bundleRoots         []string
	scope, groupBy             string
	runtimeDir, assignmentsDir string
	// endedRuns tells the exits left in the markers below runtimeDir and exitsDir
	// is the directory the container runtime reads them from; nil where it is
	// told of no exit. The sweep alone uses endedRuns.
	endedRuns *criruntime.EndedRuns
	exitsDir  string
}

func (h *placementHandler) Open(c *launchsvc.Conn) (launchsvc.Call, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stopped || c.Peer.UID != 0 {
		c.Stop(func() {})
		return nil, false
	}
	h.connections[c] = struct{}{}
	return &placementCall{handler: h, conn: c}, true
}

type placementCall struct {
	handler *placementHandler
	conn    *launchsvc.Conn
}

type gatewayIdentity struct {
	Unit         string
	PID          uint32
	Cgroup       string
	InvocationID [16]byte
}

// decide is the one decision about where a sandbox runs: its Decision, and the
// Gateway instance that takes it. The Gateway is handed the Decision and
// decides nothing, and reads no policy, so a changed policy needs no change in
// a Gateway: a sandbox decided under it goes to the Gateway of its scope.
func (h *placementHandler) decide(request api.BootstrapEnsureTaskServiceRequest, loaded bundle.Bundle) (manager.Decision, string, error) {
	decision, err := manager.Decide(h.groupBy, request.SandboxID, loaded)
	if err != nil {
		return manager.Decision{}, "", err
	}
	return decision, manager.GatewayInstance(h.scope != "group", decision), nil
}

// gatewayLock is the hold on one Gateway instance's lock; unlock gives it back.
type gatewayLock func()

func (l gatewayLock) unlock() { l() }

// lockGateway waits for the lock of one Gateway instance until ctx ends. A
// closed stop ends the wait too, with neither a lock nor an error while ctx has
// not ended; a nil stop is never closed.
func (h *placementHandler) lockGateway(ctx context.Context, id string, stop <-chan struct{}) (gatewayLock, error) {
	unlock, locked := h.unitLocks.LockUnless(id, ctx.Done(), stop)
	if !locked {
		return nil, ctx.Err()
	}
	// The deadline can have passed before its timer closed Done.
	if err := checkManagerContext(ctx); err != nil {
		unlock()
		return nil, err
	}
	return unlock, nil
}

// stopWaits is who waits for a gateway stop to be recorded, by what the record
// is of. The zero value is ready to use, and nothing is kept for a record nobody
// waits for.
type stopWaits struct {
	mu    sync.Mutex // a leaf: held only for a map update, never while waiting
	named map[stopKey]*stopWait
}

// stopKey is one invocation of a gateway instance. Its stop has a record of its
// own.
type stopKey struct {
	instance   string
	invocation [16]byte
}

// stopWait is shared by those waiting for one record.
type stopWait struct {
	woken chan struct{} // closed once the record may stand
	users int           // under stopWaits.mu
}

// join lists the caller as waiting for the record of key; it leaves once.
func (s *stopWaits) join(key stopKey) *stopWait {
	s.mu.Lock()
	defer s.mu.Unlock()
	w := s.named[key]
	if w == nil {
		w = &stopWait{woken: make(chan struct{})}
		if s.named == nil {
			s.named = make(map[stopKey]*stopWait)
		}
		s.named[key] = w
	}
	w.users++
	return w
}

// leave ends one join; the last user removes what no wake has removed.
func (s *stopWaits) leave(key stopKey, w *stopWait) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w.users--
	if w.users == 0 && s.named[key] == w {
		delete(s.named, key)
	}
}

// wake wakes those waiting for the record of key, to look for it again.
func (s *stopWaits) wake(key stopKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if w := s.named[key]; w != nil {
		close(w.woken)
		delete(s.named, key)
	}
}

// gatewayUnits is what selecting a Gateway asks of systemd.
type gatewayUnits interface {
	read(ctx context.Context, id string) (placement.GatewayUnitObservation, error)
	start(ctx context.Context, id string) error
	stop(ctx context.Context, id string, invocation [16]byte) error
}

// systemdGatewayUnits asks systemd, over a connection of its own for each thing
// asked.
type systemdGatewayUnits struct{}

func (systemdGatewayUnits) read(ctx context.Context, id string) (placement.GatewayUnitObservation, error) {
	return placement.ReadGatewayUnit(ctx, id)
}

func (systemdGatewayUnits) start(ctx context.Context, id string) error {
	return placement.StartGatewayUnit(ctx, id)
}

func (systemdGatewayUnits) stop(ctx context.Context, id string, invocation [16]byte) error {
	return placement.StopGatewayUnit(ctx, id, invocation)
}

func (h *placementHandler) selectGateway(ctx context.Context, id string) (gatewayIdentity, error) {
	return h.selectGatewayUnit(ctx, systemdGatewayUnits{}, id)
}

// selectGatewayUnit is selectGateway over units. The caller holds lockGateway of
// the instance.
func (h *placementHandler) selectGatewayUnit(ctx context.Context, units gatewayUnits, id string) (gatewayIdentity, error) {
	previous, err := placement.LoadGatewayReady(h.assignmentsDir, h.runtimeDir, id)
	if err != nil && !errors.Is(err, unix.ENOENT) {
		return gatewayIdentity{}, err
	}
	hasPrevious := err == nil
	observation, err := units.read(ctx, id)
	if err != nil {
		return gatewayIdentity{}, err
	}
	if hasPrevious {
		observation, err = h.stopUnrecorded(ctx, units, id, previous, previous, observation)
		if err != nil {
			return gatewayIdentity{}, err
		}
	}
	if !observation.Running {
		if observation.ActiveState != "inactive" && observation.ActiveState != "failed" {
			return gatewayIdentity{}, fmt.Errorf("gateway unit state is uncertain")
		}
		if err := placement.ConfirmGatewayUnitStopped(observation); err != nil {
			return gatewayIdentity{}, err
		}
		if hasPrevious {
			if err := h.confirmGatewayStopped(ctx, id, previous, previous, observation); err != nil {
				return gatewayIdentity{}, err
			}
		}
		if err := checkManagerContext(ctx); err != nil {
			return gatewayIdentity{}, err
		}
		if err := units.start(ctx, id); err != nil {
			return gatewayIdentity{}, err
		}
		observation, err = units.read(ctx, id)
		if err != nil || !observation.Running {
			return gatewayIdentity{}, fmt.Errorf("gateway running observation unavailable: %v", err)
		}
	}
	if err := checkManagerContext(ctx); err != nil {
		return gatewayIdentity{}, err
	}
	if err := placement.StoreGatewayReady(h.assignmentsDir, h.runtimeDir, id, observation.InvocationID, observation); err != nil {
		return gatewayIdentity{}, err
	}
	if err := ctx.Err(); err != nil {
		return gatewayIdentity{}, err
	}
	return gatewayIdentity{observation.Name, observation.MainPID, observation.ControlGroup, observation.InvocationID}, nil
}

// gatewayTakesFromHere shows that the running invocation of a gateway unit takes
// its sandboxes from the assignments directory of this Manager. A unit's name is
// the same for every placement Manager; that directory holds both the ready
// record, written before an invocation is given its first sandbox, and the
// assignments, without which a Gateway takes none. The environment read is the
// main process's own, which stands for that run even after the unit file
// changed; INVOCATION_ID in the same read shows that the process is of the
// observed invocation. The directory is compared as the process sees it: in
// another mount namespace the same path can be another directory.
func (h *placementHandler) gatewayTakesFromHere(observation placement.GatewayUnitObservation) error {
	process := filepath.Join("/proc", strconv.FormatUint(uint64(observation.MainPID), 10))
	data, err := os.ReadFile(filepath.Join(process, "environ"))
	if err != nil {
		return fmt.Errorf("read gateway environment: %w", err)
	}
	var invocation, directory []string
	for _, entry := range strings.Split(string(data), "\x00") {
		switch name, value, _ := strings.Cut(entry, "="); name {
		case "INVOCATION_ID":
			invocation = append(invocation, value)
		case "RUNV8_GATEWAY_PLACEMENT_DIR":
			directory = append(directory, value)
		}
	}
	if !slices.Equal(invocation, []string{hex.EncodeToString(observation.InvocationID[:])}) {
		return errors.New("gateway process is not shown to be of the observed invocation")
	}
	if len(directory) != 1 || !filepath.IsAbs(directory[0]) {
		return errors.New("gateway does not show where it takes its sandboxes from")
	}
	theirs, err := os.Stat(filepath.Join(process, "root", directory[0], "assignments"))
	if err != nil {
		return fmt.Errorf("read gateway assignments directory: %w", err)
	}
	ours, err := os.Stat(h.assignmentsDir)
	if err != nil {
		return err
	}
	if !os.SameFile(theirs, ours) {
		return errors.New("gateway takes its sandboxes from another placement Manager")
	}
	return nil
}

// stopUnrecorded makes the end of invocation old of a gateway instance one that
// can be shown while another invocation of its unit runs, as after `systemctl
// restart`: the cgroup of the running one hides whether anything of old is left.
// ready is the invocation recorded as ready, zero with no record, which old
// never is. The running one is stopped only when all of this holds: it is not
// ready, so that no sandbox of these records is its own; old is ready, so that
// the stopped unit does show the end of old; no proof of old's end is recorded;
// and it takes sandboxes from these records only (gatewayTakesFromHere). Only
// the invocation shown so is stopped, not one that has taken its place since,
// and nothing is started here. The observation to go on with is returned: the
// given one when nothing was to be stopped, else the stopped unit's. The caller
// holds lockGateway of the instance and has read ready and the unit under it.
func (h *placementHandler) stopUnrecorded(ctx context.Context, units gatewayUnits, instance string, old, ready [16]byte, observation placement.GatewayUnitObservation) (placement.GatewayUnitObservation, error) {
	if !observation.Running || observation.InvocationID == ready || old != ready {
		return observation, nil
	}
	err := placement.LoadGatewayStopEvidence(h.assignmentsDir, h.runtimeDir, instance, old)
	if !errors.Is(err, unix.ENOENT) {
		return observation, err
	}
	if err := h.gatewayTakesFromHere(observation); err != nil {
		return observation, err
	}
	if err := checkManagerContext(ctx); err != nil {
		return observation, err
	}
	if err := units.stop(ctx, instance, observation.InvocationID); err != nil {
		return observation, err
	}
	observation, err = units.read(ctx, instance)
	if err != nil {
		return observation, err
	}
	if observation.Running {
		return observation, errors.New("gateway unit was started again")
	}
	return observation, nil
}

// confirmGatewayStopped is the one place a gateway invocation's end is proven.
// The recorded proof of invocation old stands when there is one; without it the
// unit as observed now must be stopped, and then the proof is recorded. Those
// waiting for it (lockUnlessRecorded) are woken unless storing it failed and no
// record is found: a record can stand although storing it failed, and with none
// they keep their places for lockGateway. ready is the last recorded running
// invocation, zero with no record; a stopped unit that systemd has cleared of its
// invocation ID stands for it. The caller holds lockGateway of the instance, so
// that nothing starts it between the observation and the record. The record is
// not begun once ctx's time has passed.
func (h *placementHandler) confirmGatewayStopped(ctx context.Context, instance string, old, ready [16]byte, observation placement.GatewayUnitObservation) error {
	err := placement.LoadGatewayStopEvidence(h.assignmentsDir, h.runtimeDir, instance, old)
	if !errors.Is(err, unix.ENOENT) {
		return err
	}
	if observation.Running {
		return errors.New("gateway invocation is still running")
	}
	// Storing the proof checks that the unit is stopped, and takes a unit that
	// reports another invocation than old only when old is the recorded one.
	if observation.InvocationID == [16]byte{} && ready != old {
		return fmt.Errorf("gateway stop of the old invocation is not shown: %w", err)
	}
	if err := checkManagerContext(ctx); err != nil {
		return err
	}
	err = placement.StoreGatewayStopEvidence(h.assignmentsDir, h.runtimeDir, instance, old, observation)
	if err == nil || !errors.Is(placement.LoadGatewayStopEvidence(h.assignmentsDir, h.runtimeDir, instance, old), unix.ENOENT) {
		h.stopWaits.wake(stopKey{instance, old})
	}
	return err
}

// gatewayStopped shows that the gateway invocation behind route has ended.
func (h *placementHandler) gatewayStopped(ctx context.Context, route placement.SandboxAssignment) error {
	instance, old, err := route.Gateway(h.runtimeDir)
	if err != nil {
		return err
	}
	return h.invocationStopped(ctx, instance, old)
}

// lockUnlessRecorded waits, within ctx, for lockGateway of instance or for the
// recorded proof that invocation old has ended, whichever comes first; a nil
// lock with no error is the proof. It joins stopWaits before each look for the
// record, so that one stored after the look wakes it.
func (h *placementHandler) lockUnlessRecorded(ctx context.Context, instance string, old [16]byte) (gatewayLock, error) {
	key := stopKey{instance, old}
	for {
		wait := h.stopWaits.join(key)
		err := placement.LoadGatewayStopEvidence(h.assignmentsDir, h.runtimeDir, instance, old)
		if !errors.Is(err, unix.ENOENT) {
			h.stopWaits.leave(key, wait)
			return nil, err
		}
		hold, err := h.lockGateway(ctx, instance, wait.woken)
		h.stopWaits.leave(key, wait)
		if hold != nil || err != nil {
			return hold, err
		}
	}
}

// invocationStopped shows that the invocation old of a gateway instance has
// ended. A recorded proof is read without any lock, also one recorded while
// lockGateway of the instance is waited for. Only without one is that lock taken
// and the unit observed, and an invocation that was given no sandbox is stopped
// where it hides old's end (stopUnrecorded). The stop is waited for within ctx,
// under that lock.
func (h *placementHandler) invocationStopped(ctx context.Context, instance string, old [16]byte) error {
	hold, err := h.lockUnlessRecorded(ctx, instance, old)
	if err != nil || hold == nil {
		return err
	}
	defer hold.unlock()
	ready, readyErr := placement.LoadGatewayReady(h.assignmentsDir, h.runtimeDir, instance)
	if readyErr != nil && !errors.Is(readyErr, unix.ENOENT) {
		return readyErr
	}
	units := systemdGatewayUnits{}
	observation, err := units.read(ctx, instance)
	if err != nil {
		return err
	}
	observation, err = h.stopUnrecorded(ctx, units, instance, old, ready, observation)
	if err != nil {
		return err
	}
	return h.confirmGatewayStopped(ctx, instance, old, ready, observation)
}

func (h *placementHandler) existingRoute(ctx context.Context, id string) (bool, error) {
	route, err := placement.LoadSandboxAssignment(h.assignmentsDir, h.runtimeDir, id)
	if errors.Is(err, unix.ENOENT) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var st unix.Stat_t
	if err := unix.Lstat(route.SocketPath, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFSOCK || st.Mode&07777 != 0600 || st.Uid != 0 || uint64(st.Dev) != route.SocketDev || st.Ino != route.SocketIno {
		return false, api.ErrManagerNotReady
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", route.SocketPath)
	if err != nil {
		return false, err
	}
	_ = conn.Close()
	if err := unix.Lstat(route.SocketPath, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFSOCK || st.Mode&07777 != 0600 || st.Uid != 0 || uint64(st.Dev) != route.SocketDev || st.Ino != route.SocketIno {
		return false, api.ErrManagerNotReady
	}
	return true, nil
}

// sandboxDirectoryAbsent only accepts proven absent names beneath the private runtime.
func (h *placementHandler) sandboxDirectoryAbsent(names ...string) bool {
	root, err := privatedir.Open(h.runtimeDir, h.runtimeDir)
	if err != nil {
		return false
	}
	defer unix.Close(root)
	var st unix.Stat_t
	err = unix.Fstatat(root, "task-services", &st, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return true
	}
	if err != nil {
		return false
	}
	parent, err := privatedir.Open(filepath.Join(h.runtimeDir, "task-services"), h.runtimeDir)
	if err != nil {
		return false
	}
	defer unix.Close(parent)
	for _, name := range names {
		if err := unix.Fstatat(parent, name, &st, unix.AT_SYMLINK_NOFOLLOW); !errors.Is(err, unix.ENOENT) {
			return false
		}
	}
	return true
}

// reclaimAssignment is the one decision about an assignment whose owner may be
// gone; the sweep and a Create for the same sandbox both make it. The owner is
// the holder of the sandbox lock file, so a lock that cannot be taken at once
// means an owner (a Gateway's lease, or a placement still in progress) and
// leaves everything as it is; only with the lock taken is the publication lock
// asked for. With both taken and nothing of the old assignment's task directory
// left, no owner exists. Resources left behind are reclaimed only once the
// gateway invocation's end is shown. On success the assignment is removed and
// the sandbox lock is returned, held, for the caller to give up or to place the
// sandbox anew.
func (h *placementHandler) reclaimAssignment(ctx context.Context, route placement.SandboxAssignment) (int, error) {
	instance, _, err := route.Gateway(h.runtimeDir)
	if err != nil {
		return -1, err
	}
	lockFD, err := placement.AcquireExistingSandboxLock(h.assignmentsDir, h.runtimeDir, route.SandboxID)
	if err != nil {
		return -1, err
	}
	keep := false
	defer func() {
		if !keep {
			_ = unix.Close(lockFD)
		}
	}()
	publication, err := placement.AcquireSandboxPublicationLock(ctx, h.assignmentsDir, h.runtimeDir, route.SandboxID)
	if err != nil {
		return -1, err
	}
	defer publication.Close()
	current, err := placement.LoadSandboxAssignment(h.assignmentsDir, h.runtimeDir, route.SandboxID)
	if err != nil || current != route {
		return -1, errors.New("old sandbox assignment changed")
	}
	absent := func() bool {
		return h.sandboxDirectoryAbsent(route.SandboxID, ".sandbox-"+route.AssignmentID) &&
			placement.SandboxTaskRecordsAbsent(h.assignmentsDir, h.runtimeDir, route.SandboxID) == nil
	}
	if !absent() {
		if err := h.gatewayStopped(ctx, route); err != nil {
			return -1, err
		}
		if err := checkManagerContext(ctx); err != nil {
			return -1, err
		}
		if err := placement.ReclaimStoppedGatewayTaskResources(h.assignmentsDir, h.runtimeDir, instance, publication, lockFD, route); err != nil {
			return -1, err
		}
		if !absent() {
			return -1, errors.New("old sandbox resources remain")
		}
	}
	if err := checkManagerContext(ctx); err != nil {
		return -1, err
	}
	if err := placement.RemoveReclaimedSandboxAssignment(ctx, h.assignmentsDir, h.runtimeDir, lockFD, publication, route); err != nil {
		return -1, err
	}
	keep = true
	return lockFD, nil
}

func (c *placementCall) Answer(message api.Message) (any, error) {
	switch message.Method {
	case api.MethodBootstrapEnsureTaskService:
		return c.ensureTaskService(message)
	case api.MethodDeleteDead:
		return c.handler.deleteDead(message)
	}
	return nil, api.ErrManagerNotReady
}

func (c *placementCall) ensureTaskService(message api.Message) (any, error) {
	var request api.BootstrapEnsureTaskServiceRequest
	if err := api.DecodeServerPayload(message.Payload, &request); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(c.handler.ctx, supervisor.MaxStartupTimeout)
	defer cancel()
	h := c.handler
	loaded, err := manager.ValidateBootstrap(ctx, manager.BootstrapEnsureTaskServiceRequest{SandboxID: request.SandboxID, BundleDir: request.BundleDir, LogLevel: request.LogLevel, RuntimeHandler: request.RuntimeHandler}, h.roots, placementHandlers)
	if err != nil {
		return nil, err
	}
	route, err := placement.LoadSandboxAssignment(h.assignmentsDir, h.runtimeDir, request.SandboxID)
	if err != nil && !errors.Is(err, unix.ENOENT) {
		return nil, api.ErrManagerNotReady
	}
	var lockFD int
	if err == nil {
		if exists, routeErr := h.existingRoute(ctx, request.SandboxID); routeErr == nil && exists {
			return api.BootstrapEnsureTaskServiceResponse{Placed: true}, nil
		}
		// Only a sandbox is placed: no other container takes a lock, or takes an
		// assignment away, before it is known to be one.
		if request.GatewayAssignmentID != "" || request.GatewayGeneration != "" || loaded.ContainerType != bundle.ContainerTypeSandbox {
			return nil, api.ErrManagerNotReady
		}
		lockFD, err = h.reclaimAssignment(ctx, route)
		if err != nil {
			return nil, api.ErrManagerNotReady
		}
	} else {
		if loaded.ContainerType != bundle.ContainerTypeSandbox {
			// An application container of a sandbox without an assignment, such
			// as a start arriving after the sandbox was retired, never creates
			// the sandbox's lock file. An assignment made meanwhile is answered.
			if exists, routeErr := h.existingRoute(ctx, request.SandboxID); routeErr == nil && exists {
				return api.BootstrapEnsureTaskServiceResponse{Placed: true}, nil
			}
			return nil, api.ErrManagerNotReady
		}
		lockFD, err = placement.AcquireSandboxLock(ctx, h.assignmentsDir, h.runtimeDir, request.SandboxID)
		if err != nil {
			if errors.Is(err, unix.EWOULDBLOCK) {
				if exists, routeErr := h.existingRoute(ctx, request.SandboxID); routeErr == nil && exists {
					return api.BootstrapEnsureTaskServiceResponse{Placed: true}, nil
				}
			}
			return nil, api.ErrManagerNotReady
		}
		if _, err := placement.LoadSandboxAssignment(h.assignmentsDir, h.runtimeDir, request.SandboxID); !errors.Is(err, unix.ENOENT) || !h.sandboxDirectoryAbsent(request.SandboxID) {
			_ = placement.ReleaseUnassignedSandboxLock(h.assignmentsDir, h.runtimeDir, request.SandboxID, lockFD)
			_ = unix.Close(lockFD)
			return nil, api.ErrManagerNotReady
		}
	}
	// Until the activation may have reached the Gateway the sandbox has no
	// assignment of its own: a failure leaves no lock file behind.
	sent := false
	defer func() {
		if !sent {
			_ = placement.ReleaseUnassignedSandboxLock(h.assignmentsDir, h.runtimeDir, request.SandboxID, lockFD)
		}
		_ = unix.Close(lockFD)
	}()
	decision, gatewayID, err := h.decide(request, loaded)
	if err != nil {
		return nil, err
	}
	unlockGateway, err := h.lockGateway(ctx, gatewayID, nil)
	if err != nil {
		return nil, api.ErrManagerNotReady
	}
	identity, err := h.selectGateway(ctx, gatewayID)
	unlockGateway.unlock()
	if err != nil {
		return nil, api.ErrManagerNotReady
	}
	id := strings.TrimSuffix(strings.TrimPrefix(identity.Unit, "runv8-gw@"), ".service")
	dir := filepath.Join("/run", "runv8-gw-"+id)
	if err := transferPlacement(ctx, h.runtimeDir, h.assignmentsDir, dir, filepath.Join(dir, "manager.sock"), filepath.Join(dir, "activation.sock"), identity, request, decision, loaded.NetworkNSPath, loaded.Identity.ConfigSHA256, lockFD, &sent); err != nil {
		return nil, api.ErrManagerNotReady
	}
	return api.BootstrapEnsureTaskServiceResponse{Placed: true}, nil
}
func (c *placementCall) Answered(api.Message, error)            {}
func (c *placementCall) Encoded(error)                          {}
func (c *placementCall) Written(api.Message, any, error, error) {}
func (c *placementCall) Close() {
	c.handler.mu.Lock()
	delete(c.handler.connections, c.conn)
	c.handler.mu.Unlock()
	c.conn.Stop(func() {})
}

func runPlacement(ctx, startup context.Context, options managerOptions, policy managerPolicy, lock *managerRuntimeWriterLock, cleanup *managerRunCleanup, logs *managerLog, ready func() error) error {
	// The runtime directory is the one the writer lock holds, not one opened by
	// its pathname again.
	logs.stage = "start_empty"
	if err := checkManagerContext(startup); err != nil {
		return err
	}
	if err := unix.Mkdirat(lock.runtimeDirFD, "assignments", 0700); err != nil && !errors.Is(err, unix.EEXIST) {
		return err
	}
	assignmentsDir := filepath.Join(options.runtimeDir, "assignments")
	assignmentsFD, err := privatedir.Open(assignmentsDir, options.runtimeDir)
	if err != nil {
		return err
	}
	unix.Close(assignmentsFD)
	var exits *criruntime.ExitMarkers
	if options.crioExitsDir != "" {
		logs.stage = "recovery"
		if exits, err = criruntime.OpenExitMarkers(lock.runtimeDirFD); err != nil {
			return err
		}
	}
	logs.stage = "boot_id"
	id, err := newManagerBootID()
	if err != nil {
		return err
	}
	logs.stage = "socket_owner"
	owner, err := newPlacementControlSocketOwner(startup, lock, options.runtimeDir, options.managerSocket, id)
	if err != nil {
		return err
	}
	cleanup.closeOwner = owner.Close
	if err := owner.Reconcile(startup); err != nil {
		return err
	}
	logs.stage = "ipc_bind"
	adapter := managerControlSocketIPCAdapter{owner: owner}
	listener, identity, err := adapter.Listen(startup, options.managerSocket)
	if err != nil {
		return err
	}
	h := &placementHandler{connections: make(map[*launchsvc.Conn]struct{}), sweepNow: make(chan struct{}, 1), ctx: ctx, roots: append([]string{options.runtimeDir}, options.bundleRoots...), bundleRoots: options.bundleRoots, scope: options.gatewayScope, groupBy: policy.groupBy, runtimeDir: options.runtimeDir, assignmentsDir: assignmentsDir,
		exitsDir: options.crioExitsDir}
	if exits != nil {
		h.endedRuns = exits.EndedRuns("", func(err error, count int) { logs.writer.Emit(manager.ExitNoticeFailed(err, count)) })
	}
	server := launchsvc.NewServer(h, &h.mu, func() bool { return h.stopped }, listener, nil, int(options.maxLaunchConnections))
	server.AdoptSocketOwner(adapter, identity)
	sweepCtx, stopSweep := context.WithCancel(ctx)
	cleanup.stopServer = func() error {
		stopSweep()
		h.mu.Lock()
		h.stopped = true
		for c := range h.connections {
			c.Stop(func() {})
		}
		h.mu.Unlock()
		return server.CloseListener()
	}
	swept := make(chan struct{})
	cleanup.waitServer = func(ctx context.Context) error {
		done := make(chan struct{})
		go func() { server.Wait(); <-swept; close(done) }()
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	cleanup.cleanupOwnedSocket = server.CleanupOwnedSocket
	// What a single Manager recorded of its dedicated Hosts stays below this
	// runtime directory when the node is switched to this layout.
	otherLayout := recoverOtherLayout(cleanup, options, lock, id, nil, nil)
	logs.stage = "serve"
	if err := ready(); err != nil {
		stopSweep()
		close(swept)
		return err
	}
	otherLayout.Start()
	go func() { defer close(swept); h.sweepLoop(sweepCtx) }()
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = cleanup.stopServer()
		case <-done:
		}
	}()
	err = server.Serve(ctx)
	close(done)
	return err
}
