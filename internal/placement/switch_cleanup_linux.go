package placement

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"golang.org/x/sys/unix"
)

type switchCleanup struct {
	ctx        context.Context
	dir        int
	root       string
	remove     func(string) bool
	report     func(string, error)
	failed     bool
	unfinished map[string]unfinishedSandbox
	claimsLeft []string
}

type unfinishedSandbox struct {
	assignment bool
	handoff    *switchHandoff
}

// ClearSingleAssignments clears the opened assignments directory. The caller
// holds both the runtime writer lock and the exclusive common directory flock.
// remove handles the ordinary names relative to directory and reports errors.
func ClearSingleAssignments(ctx context.Context, directory *os.File, root string, remove func(string) bool, report func(string, error)) bool {
	wipe := switchCleanup{
		ctx: ctx, dir: int(directory.Fd()), root: root, remove: remove, report: report,
		unfinished: make(map[string]unfinishedSandbox),
	}
	var names [removeGatewayStop + 1][]string
	seen := make(map[string]bool)
	hasAssignment := false
	err := readRecordNames(ctx, directory, func(name string) error {
		if seen[name] {
			return nil
		}
		seen[name] = true
		rank, id := classifyRemoval(name)
		hasAssignment = hasAssignment || rank == removeAssignment && id != ""
		names[rank] = append(names[rank], name)
		return nil
	})
	if err != nil {
		report("", err)
		for _, name := range names[removeOther] {
			if contextEnded(ctx) != nil {
				break
			}
			if id, _ := taskRecordOwner(name); id != "" {
				remove(name)
			}
		}
		return false
	}
	for rank := removePin; rank <= removeAssignment; rank++ {
		for _, name := range names[rank] {
			if contextEnded(ctx) != nil {
				return false
			}
			wipe.removeEarly(rank, name)
		}
	}
	if hasAssignment {
		err = wipe.listAfterPublication(&names, seen)
		if err != nil {
			report("", err)
			wipe.failed = true
		}
	}
	for _, name := range names[removeLock] {
		if contextEnded(ctx) != nil {
			return false
		}
		_, id := classifyRemoval(name)
		if _, unfinished := wipe.unfinished[id]; !unfinished && !remove(name) {
			wipe.failed = true
		}
	}
	for _, name := range names[removeOther] {
		if contextEnded(ctx) != nil {
			return false
		}
		if !remove(name) {
			wipe.failed = true
			if id, result := taskRecordOwner(name); id != "" {
				if state, ok := wipe.unfinished[id]; ok {
					state.handoff = nil
					wipe.unfinished[id] = state
				}
				if !result {
					wipe.claimsLeft = append(wipe.claimsLeft, name)
				}
			}
		}
	}
	if err != nil {
		return false
	}
	for id, state := range wipe.unfinished {
		if contextEnded(ctx) != nil {
			return false
		}
		if state.handoff != nil {
			if err := wipe.saveHandoff(id, *state.handoff); err != nil {
				report(id+".lock", fmt.Errorf("store publication handoff: %w", err))
			}
		}
	}
	return wipe.removeGatewayRecords(names[removeGatewayReady], names[removeGatewayStop])
}

func (w *switchCleanup) removeEarly(rank removalRank, name string) {
	_, id := classifyRemoval(name)
	state, unfinished := w.unfinished[id]
	switch {
	case unfinished:
	case rank == removeAssignment && id != "":
		handoff, err := w.removeAssignment(name, id)
		if err == nil {
			return
		}
		w.report(name, err)
		state.handoff = handoff
	case w.remove(name):
		return
	}
	w.failed = true
	if id != "" {
		state.assignment = state.assignment || rank == removeAssignment
		w.unfinished[id] = state
	}
}

func (w *switchCleanup) listAfterPublication(names *[removeGatewayStop + 1][]string, seen map[string]bool) error {
	listing, err := openRecordListing(w.dir)
	if err != nil {
		return err
	}
	defer listing.Close()
	return readRecordNames(w.ctx, listing, func(name string) error {
		rank, id := classifyRemoval(name)
		if rank <= removeAssignment {
			w.failed = true
			if id != "" {
				state := w.unfinished[id]
				if rank == removeAssignment {
					state.assignment = true
				} else {
					state.handoff = nil
				}
				w.unfinished[id] = state
			}
		} else if !seen[name] {
			names[rank] = append(names[rank], name)
			seen[name] = true
		}
		return nil
	})
}

func (w *switchCleanup) gatewayReferences() (map[string]map[[16]byte]bool, bool) {
	references := make(map[string]map[[16]byte]bool)
	add := func(route SandboxAssignment) bool {
		instance, invocation, err := route.Gateway(w.root)
		if err != nil {
			return false
		}
		if references[instance] == nil {
			references[instance] = make(map[[16]byte]bool)
		}
		references[instance][invocation] = true
		return true
	}
	for sandboxID, state := range w.unfinished {
		if !state.assignment {
			continue
		}
		if contextEnded(w.ctx) != nil {
			return nil, false
		}
		route, err := loadSandboxAssignment(w.dir, sandboxID, nil, nil)
		if errors.Is(err, unix.ENOENT) {
			continue
		}
		if err != nil || !add(route) {
			return nil, false
		}
	}
	for _, name := range w.claimsLeft {
		if contextEnded(w.ctx) != nil {
			return nil, false
		}
		claim, err := readRecordedClaim(w.dir, name)
		if err != nil || claim.validate(w.root) != nil || !add(claim.Assignment) {
			return nil, false
		}
	}
	return references, true
}

type switchHandoff struct {
	route      SandboxAssignment
	assignment unix.Stat_t
	lock       unix.Stat_t
}

// openSwitchLock makes one nonblocking attempt. Only single startup can use
// the absent-lock case, to finish a cleanup interrupted by an older Manager.
func openSwitchLock(dir int, name string, flags int) (int, error) {
	fd, err := openRecord(dir, name, unix.O_RDWR|flags)
	if err != nil {
		return -1, err
	}
	if err := checkSandboxLock(dir, name, fd); err != nil {
		unix.Close(fd)
		// Callers must distinguish a missing entry at open from a name that
		// disappeared after we opened it.
		if errors.Is(err, unix.ENOENT) {
			err = unix.ESTALE
		}
		return -1, err
	}
	return fd, nil
}

func (w *switchCleanup) removeAssignment(name, sandboxID string) (*switchHandoff, error) {
	lockName := sandboxID + ".lock"
	lockFD, err := openSwitchLock(w.dir, lockName, 0)
	switch {
	case err == nil:
		defer unix.Close(lockFD)
	case errors.Is(err, unix.ENOENT):
		var named unix.Stat_t
		switch err := unix.Fstatat(w.dir, lockName, &named, unix.AT_SYMLINK_NOFOLLOW); {
		case errors.Is(err, unix.ENOENT):
		case err == nil:
			return nil, unix.ESTALE
		default:
			return nil, err
		}
	default:
		return nil, fmt.Errorf("take sandbox lock: %w", err)
	}
	if err := contextEnded(w.ctx); err != nil {
		return nil, err
	}
	fd, err := openRecord(w.dir, name, unix.O_RDONLY)
	if errors.Is(err, unix.ENOENT) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	publication := os.NewFile(uintptr(fd), name)
	defer publication.Close()
	publicationErr := checkSandboxLock(w.dir, name, fd)
	if publicationErr != nil && !errors.Is(publicationErr, unix.EAGAIN) {
		return nil, publicationErr
	}
	route, st, err := readSandboxAssignment(publication, sandboxID)
	if err != nil {
		return nil, err
	}
	if publicationErr == nil {
		return nil, unlinkSwitchAssignment(w.ctx, w.dir, w.root, lockFD, route, st)
	}
	if err := checkRecordName(w.dir, name, st); err != nil {
		return nil, err
	}
	if _, _, err := route.Gateway(w.root); err != nil {
		return nil, err
	}
	if lockFD < 0 {
		if err := contextEnded(w.ctx); err != nil {
			return nil, err
		}
		lockFD, err = openSwitchLock(w.dir, lockName, unix.O_CREAT|unix.O_EXCL)
		if err != nil {
			return nil, fmt.Errorf("restore sandbox lock: %w", err)
		}
		defer unix.Close(lockFD)
		if err := checkRecordName(w.dir, name, st); err != nil {
			return nil, err
		}
	}
	lock, err := sandboxLockStat(lockFD)
	if err != nil {
		return nil, err
	}
	return &switchHandoff{route: route, assignment: st, lock: lock}, fmt.Errorf("take publication lock: %w", publicationErr)
}

func (w *switchCleanup) saveHandoff(sandboxID string, handoff switchHandoff) error {
	lockName := sandboxID + ".lock"
	lockFD, err := openSwitchLock(w.dir, lockName, 0)
	if err != nil {
		return err
	}
	defer unix.Close(lockFD)
	if err := checkRecordName(w.dir, lockName, handoff.lock); err != nil {
		return err
	}
	var assignment unix.Stat_t
	var publication *os.File
	route, err := loadSandboxAssignment(w.dir, sandboxID, &assignment, &publication)
	if err != nil {
		return err
	}
	defer publication.Close()
	name := sandboxID + ".assignment"
	if route != handoff.route || assignment.Dev != handoff.assignment.Dev || assignment.Ino != handoff.assignment.Ino {
		return unix.ESTALE
	}
	if err := checkRecordName(w.dir, name, assignment); err != nil {
		return err
	}
	lock, err := sandboxLockStat(lockFD)
	if err != nil {
		return err
	}
	return writeHandoff(w.ctx, w.dir, lockFD, lock, route)
}

func (w *switchCleanup) removeGatewayRecords(ready, stop []string) bool {
	references, known := w.gatewayReferences()
	for _, name := range ready {
		if contextEnded(w.ctx) != nil {
			return false
		}
		instance := strings.TrimPrefix(name, gatewayReadyPrefix)
		if !w.keepReady(name, instance, references[instance], known) && !w.remove(name) {
			w.failed = true
		}
	}
	if w.failed || !known {
		return false
	}
	for _, name := range stop {
		if contextEnded(w.ctx) != nil {
			return false
		}
		if !w.remove(name) {
			w.failed = true
		}
	}
	return !w.failed
}

func (w *switchCleanup) keepReady(name, instance string, invocations map[[16]byte]bool, referencesKnown bool) bool {
	if referencesKnown && len(invocations) == 0 {
		return false
	}
	_, id, err := gatewayReadyName(instance)
	if err != nil {
		return true
	}
	invocation, err := loadGatewayReady(w.dir, name, id, false)
	if err != nil {
		return true
	}
	if referencesKnown && !invocations[invocation] {
		return false
	}
	stop, _, err := gatewayStopEvidenceName(instance, invocation)
	if err != nil {
		return true
	}
	fd, err := openRecord(w.dir, stop, unix.O_PATH)
	if err == nil {
		unix.Close(fd)
	}
	// EXDEV here identifies a mount on this one name. Until it is removed,
	// that mount prevents using the stop record irrespective of ready.
	return !errors.Is(err, unix.EXDEV)
}

func openRecordListing(dir int) (*os.File, error) {
	fd, err := openRecord(dir, ".", unix.O_RDONLY|unix.O_DIRECTORY)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), "assignments"), nil
}

func readRecordNames(ctx context.Context, listing *os.File, visit func(string) error) error {
	for {
		if err := contextEnded(ctx); err != nil {
			return err
		}
		names, readErr := listing.Readdirnames(taskRecordBatch)
		for _, name := range names {
			if err := contextEnded(ctx); err != nil {
				return err
			}
			if err := visit(name); err != nil {
				return err
			}
		}
		if errors.Is(readErr, io.EOF) {
			return contextEnded(ctx)
		}
		if readErr != nil {
			return readErr
		}
	}
}
