package manager

import (
	"github.com/runv8/runv8/internal/bundle"
	"github.com/runv8/runv8/internal/hostproto"
)

// setGroupUsageLocked records a group's reservations, including when a
// release is rolled back. Host usage tracks assigned tasks separately from
// these group reservations.
func (m *Manager) setGroupUsageLocked(group string, usage hostUsage) {
	if usage.count == 0 && usage.bytes == 0 {
		delete(m.groupUsage, group)
		return
	}
	m.groupUsage[group] = usage
}

func (m *Manager) retainTaskLocked(task *taskRecord) {
	m.unindexTaskLocked(task.Key)
	m.tasks[task.Key] = task
	if m.sandboxTasks == nil {
		m.sandboxTasks = make(map[string]map[hostproto.TaskKey]*taskRecord)
	}
	if m.sandboxTasks[task.SandboxID] == nil {
		m.sandboxTasks[task.SandboxID] = make(map[hostproto.TaskKey]*taskRecord)
	}
	m.sandboxTasks[task.SandboxID][task.Key] = task
	m.markFrontLocked(task.SandboxID)
}

func (m *Manager) removeTaskLocked(key hostproto.TaskKey) {
	m.endFetchesLocked(m.tasks[key])
	m.unindexTaskLocked(key)
}

// endFetchesLocked closes what is left of a task's requests of fetch().
func (m *Manager) endFetchesLocked(task *taskRecord) {
	if task != nil && task.fetches && m.deps.Egress != nil {
		m.deps.Egress.TaskEnded(task.Key)
	}
}

// EgressTask tells what the requests of a task's calls go through: the sandbox
// it is of, its bundle and its bindings (not to be changed). host is the Host
// that asks: only of a task it runs, whose Start published and whose module may
// make requests, and only until that module runs no more.
func (m *Manager) EgressTask(host any, key hostproto.TaskKey) (sandboxID, bundleDir string, bindings *bundle.Bindings, ok bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	task := m.tasks[key]
	if task == nil || any(task.backend) != host || !startPublished(task) || !task.fetches || fetchesOver(task) {
		return "", "", nil, false
	}
	return task.SandboxID, task.BundleDir, task.bindings, true
}

// fetchesOver reports whether a task's module runs no more: what its requests
// left open, idle connections included, is closed then.
func fetchesOver(task *taskRecord) bool {
	return task.Finalized || task.State == StateStopped || task.State == StateDeleted
}

func (m *Manager) unindexTaskLocked(key hostproto.TaskKey) {
	task := m.tasks[key]
	if task == nil {
		return
	}
	m.markFrontLocked(task.SandboxID)
	delete(m.tasks, key)
	delete(m.sandboxTasks[task.SandboxID], key)
	if len(m.sandboxTasks[task.SandboxID]) == 0 {
		delete(m.sandboxTasks, task.SandboxID)
	}
}

// setTaskLifecycleLocked updates the sandbox-task index only for the record
// currently held by the Manager. A detached copy can be retained across an
// unlock.
func (m *Manager) setTaskLifecycleLocked(task *taskRecord, state State, finalized bool) {
	if task.State == state && task.Finalized == finalized {
		return
	}
	if m.tasks[task.Key] == task {
		if task.Finalized != finalized {
			key := sandboxTaskKey(task.SandboxID, task.Key.TaskID)
			latest := m.latestBySandboxTask[key]
			if finalized && latest == task {
				delete(m.latestBySandboxTask, key)
			} else if !finalized && latest == nil && m.latestBySandboxTask != nil {
				// A failed finalization can restore the live row under this
				// same lock. An index entry for a newer generation wins.
				m.latestBySandboxTask[key] = task
			}
		}
	}
	task.State, task.Finalized = state, finalized
	m.markFrontLocked(task.SandboxID)
	if fetchesOver(task) {
		m.endFetchesLocked(task)
	}
	if task.Kind == TaskInfra && (state == StateDeleted || finalized) {
		m.noteInfraGoneLocked(task.SandboxID, task.SandboxIncarnation)
	}
}
