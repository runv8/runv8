//go:build linux && amd64

package main

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/bundle"
	"github.com/runv8/runv8/internal/placement"
	"golang.org/x/sys/unix"
)

const (
	// sweepPeriod separates two passes of the sweep; a Delete asks for one sooner.
	sweepPeriod = 30 * time.Second
	// sweepStepTimeout bounds one sandbox's turn in a pass, so a gateway's
	// lifecycle exclusion held for a start does not hold up the others.
	sweepStepTimeout = 5 * time.Second
	// deleteDeadBudget is the time containerd's delete launcher leaves an answer.
	deleteDeadBudget = 4500 * time.Millisecond
)

// deleteDead answers a delete launcher that came to manager.sock: to the
// placement Manager the task has no Gateway to ask. It has two answers. The task
// is known to be dead, which is 255 "exited now" and nothing stored, or it is
// not (yet) shown to be, which is not-ready and the launcher asks again. The
// owner of the task is the assignment its claim names, else the sandbox's
// current assignment, else nobody. It reclaims nothing: it only asks the sweep
// to pass soon.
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
	case errors.Is(err, unix.ENOENT):
		owner, err = placement.LoadSandboxAssignment(h.assignmentsDir, h.runtimeDir, request.SandboxID)
		if errors.Is(err, unix.ENOENT) {
			return exitedNow(), nil
		}
		if err != nil {
			return nil, api.ErrManagerNotReady
		}
	default:
		// A claim that cannot be read says nothing about whose task it is.
		return nil, api.ErrManagerNotReady
	}
	observer := &unitObserver{ctx: ctx}
	defer observer.close()
	if err := h.gatewayStopped(ctx, owner, observer); err != nil {
		return nil, api.ErrManagerNotReady
	}
	h.signalSweep()
	return exitedNow(), nil
}

func exitedNow() api.DeleteDeadResponse {
	return api.DeleteDeadResponse{Exit: api.Exit{Code: 255, ExitedAt: time.Now(), Confirmed: true}}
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

// sweep is one pass of two independent loops. The first looks at every
// sandbox's assignment and lock file and gives up what has no owner (see
// reclaimAssignment). The second looks at every task's claim and result and
// removes those of a task whose bundle is gone. Whatever it cannot tell it
// leaves for the next pass. Every lock is only tried.
func (h *placementHandler) sweep(ctx context.Context) {
	h.sweepAssignments(ctx)
	h.sweepTaskRecords(ctx)
}

func (h *placementHandler) sweepAssignments(ctx context.Context) {
	ids, err := placement.ListSandboxIDs(h.assignmentsDir, h.runtimeDir)
	if err != nil {
		return
	}
	observer := &unitObserver{ctx: ctx}
	defer observer.close()
	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		func() {
			step, cancel := context.WithTimeout(ctx, sweepStepTimeout)
			defer cancel()
			h.sweepAssignment(step, id, observer)
		}()
	}
}

func (h *placementHandler) sweepAssignment(ctx context.Context, id string, observer *unitObserver) {
	var lockFD int
	route, err := placement.LoadSandboxAssignment(h.assignmentsDir, h.runtimeDir, id)
	switch {
	case err == nil:
		lockFD, err = h.reclaimAssignment(ctx, route, observer)
	case errors.Is(err, unix.ENOENT):
		// A lock file with no assignment: nobody holds it, or its holder is
		// still placing the sandbox and the lock is not obtained.
		lockFD, err = placement.AcquireExistingSandboxLock(h.assignmentsDir, h.runtimeDir, id)
	}
	if err != nil || lockFD < 0 {
		return
	}
	_ = placement.ReleaseUnassignedSandboxLock(h.assignmentsDir, h.runtimeDir, id, lockFD)
	_ = unix.Close(lockFD)
}

func (h *placementHandler) sweepTaskRecords(ctx context.Context) {
	records, err := placement.ListTaskRecords(h.assignmentsDir, h.runtimeDir)
	if err != nil {
		return
	}
	done := map[placement.TaskClaimKey]bool{}
	for _, record := range records {
		if ctx.Err() != nil {
			return
		}
		if done[record.Key] {
			continue
		}
		done[record.Key] = true
		if h.bundleGone(record.Key) {
			_ = placement.RemoveTaskRecords(h.assignmentsDir, h.runtimeDir, record.Key)
		}
	}
}

// bundleGone reports that the task's bundle is no longer there (bundle.Gone,
// the rule the Manager's own records share).
func (h *placementHandler) bundleGone(key placement.TaskClaimKey) bool {
	return bundle.Gone(h.bundleRoots, key.BundleDir, key.Bundle)
}
