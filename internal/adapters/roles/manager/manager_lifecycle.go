package manager

import "sync"

// managerWorkerTicket reserves one lifecycle worker before a manager mutation
// publishes state that the worker may later act on. Starting and releasing a
// reservation share the same once so shutdown cannot observe an early Done
// followed by an untracked goroutine.
type managerWorkerTicket struct {
	manager *Manager
	once    sync.Once
}

func (m *Manager) reserveManagerWorker() (*managerWorkerTicket, bool) {
	if m == nil {
		return nil, false
	}
	m.workerMu.Lock()
	defer m.workerMu.Unlock()
	if m.workerGateClosed {
		return nil, false
	}
	m.workerWG.Add(1)
	return &managerWorkerTicket{manager: m}, true
}

func (ticket *managerWorkerTicket) start(run func()) bool {
	if ticket == nil || ticket.manager == nil || run == nil {
		return false
	}
	started := false
	ticket.once.Do(func() {
		started = true
		go func() {
			defer ticket.manager.workerWG.Done()
			run()
		}()
	})
	return started
}

func (ticket *managerWorkerTicket) release() {
	if ticket == nil || ticket.manager == nil {
		return
	}
	ticket.once.Do(func() { ticket.manager.workerWG.Done() })
}

// closeManagerWorkers closes only the worker registration gate. BeginClose
// cancels the shared lifetime after it has also closed RSS admission.
func (m *Manager) closeManagerWorkers() {
	if m == nil {
		return
	}
	m.workerMu.Lock()
	m.workerGateClosed = true
	m.workerMu.Unlock()
}

// joinManagerWorkers must run after admission is closed so WaitGroup.Add
// cannot race with Wait. It deliberately holds no manager or lifecycle lock
// while joining.
func (m *Manager) joinManagerWorkers() {
	if m == nil {
		return
	}
	m.workerMu.Lock()
	closed := m.workerGateClosed
	m.workerMu.Unlock()
	if !closed {
		panic("manager workers joined before the registration gate was closed")
	}
	m.workerWG.Wait()
}
