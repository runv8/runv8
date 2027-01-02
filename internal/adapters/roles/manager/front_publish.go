package manager

// The Host of a Pod's app task accepts the Pod's requests itself. Which task's requests a Host
// may run is said in words that Host reads (internal/adapters/hostlink/grant): what FrontInvoke would answer. A word
// comes to name a task only as m.mu is released, so no Host is let in by a state within a hold.
// What takes leave away is written where it is decided, ahead of the first record that tells of
// it: a 0 over a task's word, and a ban, which never goes back. A request is admitted at the
// moment its Host reads the words; one admitted before may run after.

import (
	"sync"
	"sync/atomic"

	"github.com/runv8/runv8/internal/adapters/hostlink/grant"
	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/node/domain/routing"
)

// hostInvokeSequence marks the sequence of a call a Host admitted for a connection it accepted
// itself. The Manager keeps no record of such a call, and takes the receipt that names one only
// for a task whose Pod's word has named it. The Manager's own sequences stop below it.
const hostInvokeSequence = uint64(1) << 63

// managerMutex is Manager.mu. With publish set, Unlock runs it before it releases the lock.
type managerMutex struct {
	sync.Mutex
	publish func()
}

func (l *managerMutex) Unlock() {
	if l.publish != nil {
		l.publish()
	}
	l.Mutex.Unlock()
}

// frontPublication is what the Manager has told its Hosts.
type frontPublication struct {
	// dirty is the sandboxes whose answer may have changed in this hold, written the word each
	// sandbox's task is named in. Both under m.mu.
	dirty   map[string]struct{}
	written map[string]frontWord
	hosts   hostTables
}

type frontWord struct {
	table *grant.Table
	slot  int
	task  *taskRecord
}

// hostTables is the tables a ban of every Host has to reach. Its lock is apart from m.mu: the
// Manager's close takes no m.mu.
type hostTables struct {
	mu     sync.Mutex
	tables map[*grant.Table]struct{}
	banned atomic.Bool
}

// add lists a table before a word of it is written. It reads the ban after listing, and banAll
// lists after marking the ban, so one of the two bans the table.
func (h *hostTables) add(table *grant.Table) {
	h.mu.Lock()
	if _, listed := h.tables[table]; !listed {
		for other := range h.tables {
			if other.Banned() {
				delete(h.tables, other)
			}
		}
		if h.tables == nil {
			h.tables = make(map[*grant.Table]struct{})
		}
		h.tables[table] = struct{}{}
	}
	h.mu.Unlock()
	if h.banned.Load() {
		table.Ban()
	}
}

// banAll bans every Host's table, those made later too.
func (h *hostTables) banAll() {
	h.banned.Store(true)
	h.mu.Lock()
	defer h.mu.Unlock()
	for table := range h.tables {
		table.Ban()
	}
}

// markFrontLocked notes a change of one of a sandbox's tasks: its word is computed again as
// m.mu is released.
func (m *Manager) markFrontLocked(sandboxID string) {
	if m.mu.publish == nil {
		return
	}
	if m.front.dirty == nil {
		m.front.dirty = make(map[string]struct{})
		m.front.written = make(map[string]frontWord)
	}
	m.front.dirty[sandboxID] = struct{}{}
}

// revokeFrontLocked writes 0 at once over a word that names task; a word that names another task
// is left. The hold that decides to stop or end task calls it before it tells of the decision.
// What the word is to be is still computed as m.mu is released.
func (m *Manager) revokeFrontLocked(task *taskRecord) {
	m.markFrontLocked(task.SandboxID)
	if word, found := m.front.written[task.SandboxID]; found && word.task == task {
		word.table.Store(word.slot, 0)
	}
}

// publishFrontLocked is Manager.mu's publish. What it calls marks nothing and releases nothing.
func (m *Manager) publishFrontLocked() {
	if len(m.front.dirty) == 0 {
		return
	}
	for sandboxID := range m.front.dirty {
		delete(m.front.dirty, sandboxID)
		m.publishSandboxLocked(sandboxID)
	}
}

// frontGrantLocked is the task whose Host may run the sandbox's requests now, or nil: the task
// FrontInvoke would choose, when an Invoke of it would be written.
func (m *Manager) frontGrantLocked(sandboxID string) *taskRecord {
	if m.lifecycleContext().Err() != nil {
		return nil
	}
	task, err := m.frontTaskLocked(sandboxID)
	if err != nil || !m.invokeAdmitsLocked(task) || task.backend == nil || !m.hostLiveLocked(task) {
		return nil
	}
	return task
}

// frontAppLocked is the app task whose Host the sandbox's socket is for, or nil: the sandbox's one
// app task that a Host has prepared or runs, with a Front that has not ended. Its word may still
// name no task: a task is named once its Start published. Under group_by image the apps of a Pod
// may be on several Hosts, so such a Pod's socket stays with the Manager.
func (m *Manager) frontAppLocked(sandboxID string) *taskRecord {
	if !routing.SocketHandoff(m.ready, m.poisoned,
		func() bool { return m.lifecycleContext().Err() != nil },
		func() bool { return m.byImage(sandboxID) }) {
		return nil
	}
	var candidate routing.Selection[taskRecord]
	for _, task := range m.sandboxTasks[sandboxID] {
		if !routing.SocketCandidate(task.Kind == TaskApp, task.Finalized, task.settle == settlePrepared || task.settle == settleLive) ||
			taskExitConfirmed(task) || m.endedFronts[sandboxID][task.Front] || task.backend == nil || !m.hostLiveLocked(task) {
			continue
		}
		if !candidate.Add(task) {
			return nil
		}
	}
	return candidate.Target
}

// frontSlot is the word of a Host's table for the tasks of task's Pod and owner: a word of its own
// for each owner of the sandbox, as CreateSequence says which task only within one.
func frontSlot(table *grant.Table, task *taskRecord) (int, bool) {
	return table.Slot(task.SandboxID + "/" + task.Key.Generation.OwnerSession)
}

// tellFrontLocked tells the egress which Host the sandbox's socket is for.
func (m *Manager) tellFrontLocked(sandboxID string) {
	if app := m.frontAppLocked(sandboxID); app != nil {
		if table, err := app.backend.Grants(); err == nil {
			if slot, ok := frontSlot(table, app); ok {
				m.deps.Egress.Front(sandboxID, app.Front.RunID, app.Host.SpawnID, app.Key, app.backend, slot)
				return
			}
		}
	}
	m.deps.Egress.Front(sandboxID, "", "", hostproto.TaskKey{}, nil, 0)
}

// publishSandboxLocked writes the sandbox's word and tells the egress which Host the sandbox's
// socket is for.
func (m *Manager) publishSandboxLocked(sandboxID string) {
	var now frontWord
	task := m.frontGrantLocked(sandboxID)
	if task != nil {
		if table, err := task.backend.Grants(); err == nil {
			if slot, ok := frontSlot(table, task); ok {
				m.front.hosts.add(table)
				now = frontWord{table: table, slot: slot, task: task}
			}
		}
	}
	// A word left behind is cleared before another is written.
	if old, found := m.front.written[sandboxID]; found && (old.table != now.table || old.slot != now.slot) {
		old.table.Store(old.slot, 0)
		delete(m.front.written, sandboxID)
	}
	if now.table != nil {
		// Before the word is written: a receipt of a call it lets in is taken from now on.
		task.frontGranted = true
		now.table.Store(now.slot, task.Key.Generation.CreateSequence)
		m.front.written[sandboxID] = now
	}
	m.tellFrontLocked(sandboxID)
}
