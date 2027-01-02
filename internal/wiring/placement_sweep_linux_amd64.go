//go:build linux && amd64

package wiring

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	bundle "github.com/runv8/runv8/internal/adapters/oci"
	"github.com/runv8/runv8/internal/adapters/records/placement"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"golang.org/x/sys/unix"
)

const (
	// sweepPeriod separates two passes of the sweep; a Delete that shows a Gateway
	// to have stopped asks for one sooner.
	sweepPeriod = 30 * time.Second
	// sweepStepTimeout bounds the wait for the locks of one sandbox, or of one
	// task's records, in a pass, so that a lock held for a start does not hold up
	// the others.
	sweepStepTimeout = 5 * time.Second
	// deleteDeadBudget is the time containerd's delete launcher leaves an answer.
	deleteDeadBudget = 4500 * time.Millisecond
)

// deleteDead answers a delete launcher that came to manager.sock: to the
// placement Manager the task has no Gateway to ask. It has two answers: 255
// "exited now" with nothing stored, or not-ready, on which the launcher asks
// again. The owner of the task is the assignment its claim names, else the
// sandbox's current assignment, else nobody: the tasks of an earlier assignment
// have ended before another is made, and a claim which is not a record names
// none. 255 is the answer when the owner's Gateway is shown to have stopped, and
// also when there is nobody, which shows nothing of the task itself. Showing it
// may stop an invocation of the Gateway that was given no sandbox
// (invocationStopped). It reclaims nothing: a Gateway shown to have stopped has
// it ask for an early sweep.
func (h *placementHandler) deleteDead(message api.Message) (any, error) {
	var request api.DeleteDeadRequest
	if err := api.DecodeServerPayload(message.Payload, &request); err != nil {
		return nil, err
	}
	if !api.ValidID(request.SandboxID) || !api.ValidID(request.TaskID) || request.GatewayAssignmentID != "" || request.GatewayGeneration != "" ||
		request.BundleDir == "" || !filepath.IsAbs(request.BundleDir) || filepath.Clean(request.BundleDir) != request.BundleDir ||
		len(request.BundleDir) > 4096 || !utf8.ValidString(request.BundleDir) || strings.IndexByte(request.BundleDir, 0) >= 0 {
		return nil, api.ErrFailedPrecondition
	}
	ctx, cancel := context.WithTimeout(h.ctx, deleteDeadBudget)
	defer cancel()
	key := placement.TaskClaimKey{SandboxID: request.SandboxID, TaskID: request.TaskID, BundleDir: request.BundleDir, Bundle: bundle.Identity{
		Directory:    bundle.FileIdentity(request.BundleIdentity.Directory),
		Config:       bundle.FileIdentity(request.BundleIdentity.Config),
		ConfigSHA256: request.BundleIdentity.ConfigSHA256,
	}}
	var owner placement.SandboxAssignment
	claim, err := placement.LoadTaskClaim(h.assignmentsDir, h.runtimeDir, key)
	switch {
	case err == nil:
		owner = claim.Assignment
	case placement.NotTaskRecord(err):
		owner, err = placement.LoadSandboxAssignment(h.assignmentsDir, h.runtimeDir, request.SandboxID)
		if errors.Is(err, unix.ENOENT) {
			return exitedNow()
		}
		if err != nil {
			return nil, api.ErrManagerNotReady
		}
	default:
		// The claim cannot be read now.
		return nil, api.ErrManagerNotReady
	}
	if err := h.gatewayStopped(ctx, owner); err != nil {
		return nil, api.ErrManagerNotReady
	}
	h.signalSweep()
	return exitedNow()
}

// exitedNow is the answer 255 "exited now" of a Delete.
func exitedNow() (any, error) {
	return api.DeleteDeadResponse{Exit: api.Exit{Code: 255, ExitedAt: time.Now(), Confirmed: true}}, nil
}

// sweepExits tells the container runtime of the exits left by runs that have
// ended.
func (h *placementHandler) sweepExits(ctx context.Context) {
	if h.endedRuns != nil {
		h.endedRuns.Pass(ctx, h.exitsDir)
	}
}

func (h *placementHandler) signalSweep() {
	select {
	case h.sweepNow <- struct{}{}:
	default:
	}
}

// sweepLoop runs a pass at once, then every sweepPeriod or when asked, until
// ctx ends.
func (h *placementHandler) sweepLoop(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-h.sweepNow:
		case <-timer.C:
		}
		h.sweep(ctx)
		timer.Reset(sweepPeriod)
	}
}

// sweep is one pass of three independent loops. The first looks at every
// sandbox's assignment and lock file and gives up what has no owner (see
// reclaimAssignment). The second looks at every task's claim and result and
// removes those of a task whose bundle is gone. The third tells CRI-O of the
// exits that runs which have ended left (criruntime.EndedRuns). Whatever it
// cannot tell it leaves for the next pass. A sandbox's own lock and a run's are
// only tried; the shorter holds of a publication lock and of a claim are waited
// for.
func (h *placementHandler) sweep(ctx context.Context) {
	h.sweepAssignments(ctx)
	h.sweepTaskRecords(ctx)
	h.sweepExits(ctx)
}

func (h *placementHandler) sweepAssignments(ctx context.Context) {
	ids, err := placement.ListSandboxIDs(h.assignmentsDir, h.runtimeDir)
	if err != nil {
		return
	}
	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		func() {
			step, cancel := context.WithTimeout(ctx, sweepStepTimeout)
			defer cancel()
			h.sweepAssignment(step, id)
		}()
	}
}

func (h *placementHandler) sweepAssignment(ctx context.Context, id string) {
	var lockFD int
	route, err := placement.LoadSandboxAssignment(h.assignmentsDir, h.runtimeDir, id)
	switch {
	case err == nil:
		lockFD, err = h.reclaimAssignment(ctx, route)
	case errors.Is(err, unix.ENOENT):
		// A lock file with no assignment: nobody holds it, or its holder is
		// still placing the sandbox and the lock is not obtained.
		lockFD, err = placement.AcquireExistingSandboxLock(h.assignmentsDir, h.runtimeDir, id)
	}
	if err != nil || lockFD < 0 {
		return
	}
	// A step whose time has ended removes nothing more; a later pass does.
	if checkManagerContext(ctx) == nil {
		_ = placement.ReleaseUnassignedSandboxLock(h.assignmentsDir, h.runtimeDir, id, lockFD)
	}
	_ = unix.Close(lockFD)
}

func (h *placementHandler) sweepTaskRecords(ctx context.Context) {
	keys, err := placement.ListTaskRecords(h.assignmentsDir, h.runtimeDir)
	if err != nil {
		return
	}
	// The sandboxes whose publication lock could not be taken. Their other tasks
	// need it too, and wait for the next pass.
	busy := make(map[string]bool)
	for _, key := range keys {
		if ctx.Err() != nil {
			return
		}
		gone := func() bool { return h.bundleGone(key) }
		// No lock is taken for a task whose bundle is there; under the locks it
		// is looked at again.
		if busy[key.SandboxID] || !gone() {
			continue
		}
		step, cancel := context.WithTimeout(ctx, sweepStepTimeout)
		err := placement.RemoveTaskRecords(step, h.assignmentsDir, h.runtimeDir, key, gone)
		cancel()
		if errors.Is(err, placement.ErrPublicationLock) {
			busy[key.SandboxID] = true
		}
	}
}

// bundleGone reports that the task's bundle is no longer there (bundle.Gone,
// the rule the Manager's own records share).
func (h *placementHandler) bundleGone(key placement.TaskClaimKey) bool {
	return bundle.Gone(h.bundleRoots, key.BundleDir, key.Bundle)
}
