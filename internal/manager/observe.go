package manager

// observeSandboxLocked records that sandbox is known and that its group has
// an admission entry, open unless something closed it.
func (m *Manager) observeSandboxLocked(sandbox, group string) {
	if group == "" {
		return
	}
	if m.observedSandboxes == nil {
		m.observedSandboxes = make(map[string]struct{})
	}
	m.observedSandboxes[sandbox] = struct{}{}
	if _, exists := m.groupClosed[group]; !exists {
		m.setGroupClosedLocked(group, false)
	}
}

func (m *Manager) forgetObservedSandboxLocked(sandbox string) {
	if _, known := m.observedSandboxes[sandbox]; !known {
		return
	}
	delete(m.observedSandboxes, sandbox)
	// A group of its own has the sandbox's name.
	m.forgetUnusedGroupLocked(sandbox)
}

// forgetUnusedGroupLocked removes group's admission entry once no sandbox of
// that name is known and nothing keeps it: a closure, a reservation, an RSS
// sample, a Host record, a startup or a Create in flight, or a sandbox that
// has it as its group or whose apps ran in it, which can still close it. The
// last such sandbox forgets it at the end of its retirement. An entry it
// removes is made again, open, by the next Create.
func (m *Manager) forgetUnusedGroupLocked(group string) {
	if m.groupCreates[group] != 0 || m.hostStartups[group] != nil {
		return
	}
	if _, known := m.observedSandboxes[group]; known {
		return
	}
	assigned := false
	m.dynamicGroups.Range(func(_, value any) bool {
		if value == group {
			assigned = true
			return false
		}
		return true
	})
	if assigned || m.groupFencingLocked(group) {
		return
	}
	for _, groups := range m.sandboxGroups {
		if _, ran := groups[group]; ran {
			return
		}
	}
	_, usage := m.groupUsage[group]
	_, rss := m.hostRSS[group]
	for _, life := range m.hostLives {
		if life.group == group {
			return
		}
	}
	if !m.groupClosed[group] && !usage && !rss && m.groupCreates[group] == 0 {
		delete(m.groupClosed, group)
		delete(m.groupBlockedLogged, group)
	}
}

func (m *Manager) setGroupClosedLocked(group string, closed bool) {
	prior, exists := m.groupClosed[group]
	if exists && prior == closed {
		return
	}
	if m.groupClosed == nil {
		m.groupClosed = make(map[string]bool)
	}
	m.groupClosed[group] = closed
}
