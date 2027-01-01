package manager

import (
	"context"
	"syscall"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	bundle "github.com/runv8/runv8/internal/adapters/oci"
)

// A container runtime which crashed can remove the directories of its
// containers once it runs again and send no Delete. The Manager records one
// itself for a task whose bundle directory two passes in a row found gone, if
// the task has ended (its exit is confirmed), or was never started (CREATED,
// its Create published) and no request of the runtime to the sandbox's task
// service is unanswered. A running task is left alone, and the infra task
// waits until no app task of its sandbox is left.

// goneBundleTask is a task whose Delete a gone bundle would record.
type goneBundleTask struct {
	target    deleteTarget
	unstarted bool
}

// goneBundleTaskLocked is the condition of the records for recording the Delete
// of key: of its task, or of the finalized tombstone which is all that is left
// of an infra task.
func (m *Manager) goneBundleTaskLocked(key hostproto.TaskKey) (goneBundleTask, bool) {
	var no, found goneBundleTask
	if _, requested := m.deleteRequests[key]; requested {
		return no, false
	}
	task := m.tasks[key]
	if task != nil {
		found.unstarted = !taskExitConfirmed(task)
		if unsettledDeleteCreate(task) || found.unstarted && (task.State != StateCreated || !createPublished(task)) {
			return no, false
		}
		found.target = deleteTargetForTask(task)
	} else {
		row, ok := m.tombstones[key]
		if !ok || row.TaskKind != TaskInfra || !row.Finalized || !m.validDeletedBundleTombstone(row) {
			return no, false
		}
		found.target = deleteTargetForTombstone(row)
	}
	sandbox := found.target.sandbox
	lifetime := m.sandboxLifetimes[sandbox]
	if found.target.identity == nil || found.target.directory == "" ||
		lifetime == nil || lifetime.row.Incarnation != found.target.incarnation || lifetime.row.Retiring || lifetime.row.Abandoned ||
		!lifetime.row.TaskServiceLostAt.IsZero() || lifetime.accepted != 0 ||
		m.sandboxRetirements[sandbox].SandboxID != "" || m.taskServiceRetirements[sandbox] != nil {
		return no, false
	}
	// The infra task's ID is the sandbox's (checkRequest).
	if key.TaskID == sandbox && m.hasUnsettledChildrenLocked(sandbox, key) {
		return no, false
	}
	return found, true
}

// sweepGoneBundleTasks is one pass. seen holds the tasks whose bundle the pass
// before found gone; it returns those of this one. The bundles are looked at
// outside m.mu, and a task is taken only if it still qualifies afterwards.
func (m *Manager) sweepGoneBundleTasks(seen map[hostproto.TaskKey]bool) map[hostproto.TaskKey]bool {
	m.mu.Lock()
	if !m.ready || m.poisoned {
		m.mu.Unlock()
		return nil
	}
	roots := m.bundleRoots()
	var candidates []goneBundleTask
	for key := range m.tasks {
		if c, ok := m.goneBundleTaskLocked(key); ok {
			candidates = append(candidates, c)
		}
	}
	for key := range m.tombstones {
		if m.tasks[key] != nil {
			continue
		}
		if c, ok := m.goneBundleTaskLocked(key); ok {
			candidates = append(candidates, c)
		}
	}
	m.mu.Unlock()
	found := make(map[hostproto.TaskKey]bool)
	var due []hostproto.TaskKey
	for _, c := range candidates {
		if !bundle.DirectoryGone(roots, c.target.directory) {
			continue
		}
		found[c.target.key] = true
		if seen[c.target.key] {
			due = append(due, c.target.key)
		}
	}
	if len(due) != 0 {
		m.mu.Lock()
		defer m.mu.Unlock()
		for _, key := range due {
			c, ok := m.goneBundleTaskLocked(key)
			if !ok || m.lifecycleContext().Err() != nil {
				continue
			}
			// A runtime with a request open for the sandbox sends its Delete
			// itself. Counted only here: it walks every connection.
			if c.unstarted && m.taskServiceActivityLocked(c.target.sandbox, m.sandboxLifetimes[c.target.sandbox]) != 0 {
				continue
			}
			m.deleteGoneBundleTaskLocked(c)
		}
	}
	return found
}

// deleteGoneBundleTaskLocked records the Delete and does of it what a request's
// Delete would before it waits; the sandbox's deletion worker does the rest.
func (m *Manager) deleteGoneBundleTaskLocked(c goneBundleTask) {
	intent, err := m.recordDeleteAndWakeLocked(c.target, deleteSourceBundleGone)
	if err != nil {
		return
	}
	m.logDeleteRequested(context.Background(), c.target, intent)
	task := m.tasks[c.target.key]
	switch {
	case task == nil:
	case task.Kind == TaskApp:
		// Late work for the ID must not find a new task of it.
		m.sandboxLifetimes[c.target.sandbox].keepID(c.target.key.TaskID)
		if c.unstarted {
			m.askAppKillLocked(task, endCauseDeleted)
		}
	case c.unstarted:
		// Reserve the stop, as Delete does: no Start crosses it.
		m.setStopIntentLocked(task, uint32(syscall.SIGKILL))
	}
}
