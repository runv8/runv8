package manager

import (
	"errors"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/logs/logbuf"
)

// errHostLogNotOwned is a Host's console record for a task the Manager did
// not place on that Host.
var errHostLogNotOwned = errors.New("console record for a task not on this Host")

func (h hostEventSink) AdmitHostLog(identity supervisor.ProcessIdentity, key hostproto.TaskKey) (bool, error) {
	return h.m.admitHostLog(identity, key)
}

func (h hostEventSink) LiveHostLogKeys(identity supervisor.ProcessIdentity, keys []hostproto.TaskKey) map[hostproto.TaskKey]bool {
	return h.m.liveHostLogKeys(identity, keys)
}

func (h hostEventSink) DeliverHostLogs(identity supervisor.ProcessIdentity, items []logbuf.Item[hostproto.TaskKey]) {
	h.m.deliverHostLogs(identity, items)
}

// admitHostLog holds a task's console records only while the Manager has the
// task on this Host: the Host client's buffer is then the Host's tasks times
// its bound. A task gone or finalized has its late records let go; one the
// Manager placed elsewhere is the Host's violation.
func (m *Manager) admitHostLog(identity supervisor.ProcessIdentity, key hostproto.TaskKey) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	task := m.tasks[key]
	switch {
	case task == nil || task.Finalized:
		return false, nil
	case task.Kind != TaskApp || task.Host != identity:
		return false, errHostLogNotOwned
	}
	return true, nil
}

func (m *Manager) liveHostLogKeys(identity supervisor.ProcessIdentity, keys []hostproto.TaskKey) map[hostproto.TaskKey]bool {
	live := make(map[hostproto.TaskKey]bool, len(keys))
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, key := range keys {
		task := m.tasks[key]
		live[key] = task != nil && !task.Finalized && task.Kind == TaskApp && task.Host == identity
	}
	return live
}

// deliverHostLogs hands the records of the Host's live app tasks to their
// owner sessions, in order; the records of a task no longer live are let go.
func (m *Manager) deliverHostLogs(identity supervisor.ProcessIdentity, items []logbuf.Item[hostproto.TaskKey]) {
	var sessions []string
	bySession := make(map[string][]logbuf.Item[hostproto.TaskKey])
	live := make(map[hostproto.TaskKey]bool)
	m.mu.Lock()
	for _, item := range items {
		ok, seen := live[item.Key]
		if !seen {
			task := m.tasks[item.Key]
			ok = task != nil && task.Kind == TaskApp && task.Host == identity && !task.Finalized
			live[item.Key] = ok
		}
		if !ok {
			continue
		}
		session := item.Key.Generation.OwnerSession
		if _, ok := bySession[session]; !ok {
			sessions = append(sessions, session)
		}
		bySession[session] = append(bySession[session], item)
	}
	var sink hostLogSink = m.retirementIPC
	m.mu.Unlock()
	if sink == nil {
		return
	}
	for _, session := range sessions {
		sink.deliverTaskLogs(session, bySession[session])
	}
}
