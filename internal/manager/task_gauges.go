package manager

import (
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
	m.removeTaskLocked(task.Key)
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
	if task.Kind == TaskInfra && (state == StateDeleted || finalized) {
		m.noteInfraGoneLocked(task.SandboxID, task.SandboxIncarnation)
	}
}
