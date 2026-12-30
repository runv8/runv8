package manager

import (
	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/bundle"
	"github.com/runv8/runv8/internal/hostproto"
)

// A finalized app task leaves its tombstone and its delete request: the
// answer to a Delete or a State that comes again for the same bundle. The pair
// is dropped once the bundle is seen gone and not before, and the sandbox's
// final retirement drops what is left. A bundle only moved away for a while is
// seen gone too: on a Gateway it is the lease, not these records, that still
// refuses a Create of a bundle whose Delete was recorded. The task's row goes
// at finalization, and the owner's LastCreateSequence remembers that its
// sequence was used. No pair is dropped while an older tombstone of its task ID
// stays: the delete launcher is answered for the newest generation there is,
// and would be given the older one's answer. Nor is a pair dropped before the
// answer of its recorded Delete is stored, where one would be: that of the
// latest task made from a bundle, while the bundle's claim is there. A bundle
// which comes back is answered from there for as long as both files are there and
// can be read.

// sweepRetainedRecords drops the tombstone and the delete request, as one
// unit, of each finalized app task of an ordinary sandbox whose bundle is
// gone. The bundle is read, and the answer of a recorded Delete stored,
// outside m.mu; a pair is dropped only when it is still there afterwards.
func (m *Manager) sweepRetainedRecords() {
	type candidate struct {
		target deleteTarget
		// deleted: a Delete is recorded, and answer is what it is given.
		deleted bool
		answer  api.DeleteDeadResponse
	}
	m.mu.Lock()
	if !m.ready || m.poisoned {
		m.mu.Unlock()
		return
	}
	roots := m.bundleRoots()
	named := m.hostExitNamesLocked()
	var candidates []candidate
	for key := range m.tombstones {
		if m.retainedPairSweepableLocked(key, named) {
			c := candidate{target: deleteTargetForTombstone(m.tombstones[key])}
			if _, c.deleted = m.deleteRequests[key]; c.deleted {
				c.answer, _ = m.deleteAnswerLocked(key)
			}
			candidates = append(candidates, c)
		}
	}
	m.mu.Unlock()
	// The pairs to drop, each with whether it has a Delete, whose answer is then
	// confirmed.
	drop := make(map[hostproto.TaskKey]bool)
	for _, c := range candidates {
		if !bundle.Gone(roots, c.target.directory, bundleIdentityOf(*c.target.identity)) {
			continue
		}
		if c.deleted {
			if _, unrecorded, err := m.confirmDeleteAnswer(c.target, c.answer); err != nil || unrecorded {
				continue // the next pass tries again
			}
		}
		drop[c.target.key] = c.deleted
	}
	if len(drop) == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.poisoned {
		return
	}
	named = m.hostExitNamesLocked()
	for key, confirmed := range drop {
		// A Delete recorded since the pass looked has its answer still to be
		// confirmed.
		if _, deleted := m.deleteRequests[key]; deleted && !confirmed || !m.retainedPairSweepableLocked(key, named) {
			delete(drop, key)
		}
	}
	// The lowest sequence which stays, for each task ID of a sandbox under an
	// owner session: the generations currentDeleteTargetLocked compares.
	type generations struct{ sandbox, task, session string }
	of := func(key hostproto.TaskKey) generations {
		return generations{m.tombstones[key].SandboxID, key.TaskID, key.Generation.OwnerSession}
	}
	stays := make(map[generations]uint64)
	for key := range m.tombstones {
		if _, dropped := drop[key]; !dropped {
			id := of(key)
			if lowest, ok := stays[id]; !ok || key.Generation.CreateSequence < lowest {
				stays[id] = key.Generation.CreateSequence
			}
		}
	}
	for key := range drop {
		if lowest, ok := stays[of(key)]; ok && lowest < key.Generation.CreateSequence {
			continue
		}
		delete(m.tombstones, key)
		delete(m.deleteRequests, key)
	}
}

// retainedPairSweepableLocked is the one condition for dropping the pair of
// key: its tombstone is there, finalized, of an app task and with the identity
// of the bundle it was answered for; no sealed Host exit batch names the key;
// and its sandbox is an ordinary one, in the lifetime the tombstone was made
// in, that nothing retires, abandons, has lost its Task service, or has an
// accepted Delete or a deletion worker running for.
func (m *Manager) retainedPairSweepableLocked(key hostproto.TaskKey, named map[hostproto.TaskKey]bool) bool {
	tomb, ok := m.tombstones[key]
	if !ok || !tomb.Finalized || tomb.TaskKind != TaskApp || tomb.BundleIdentity == nil || tomb.BundleDir == "" || named[key] {
		return false
	}
	if intent, requested := m.deleteRequests[key]; requested && intent.TaskServiceLoss {
		return false
	}
	lifetime := m.sandboxLifetimes[tomb.SandboxID]
	return lifetime != nil && lifetime.row.Incarnation == tomb.SandboxIncarnation && !lifetime.row.Retiring && !lifetime.row.Abandoned &&
		lifetime.row.TaskServiceLostAt.IsZero() && lifetime.accepted == 0 && !lifetime.workerRunning &&
		m.sandboxRetirements[tomb.SandboxID].SandboxID == ""
}

// hostExitNamesLocked is every task key a sealed Host exit batch lists.
func (m *Manager) hostExitNamesLocked() map[hostproto.TaskKey]bool {
	named := make(map[hostproto.TaskKey]bool)
	for _, batch := range m.hostExits {
		for _, key := range batch.Tasks {
			named[key] = true
		}
	}
	return named
}

func bundleIdentityOf(identity api.BundleIdentity) bundle.Identity {
	return bundle.Identity{
		Directory:    bundle.FileIdentity(identity.Directory),
		Config:       bundle.FileIdentity(identity.Config),
		ConfigSHA256: identity.ConfigSHA256,
	}
}
