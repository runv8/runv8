package manager

import (
	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/bundle"
	"github.com/runv8/runv8/internal/hostproto"
)

// A finalized app task leaves its tombstone and its delete request: the
// answer to a Delete or a State that comes again for the same bundle. Nothing
// asks once the bundle is gone, so the pair is dropped then and not before
// the sandbox's final retirement, which drops what is left. The task's row
// goes at finalization, and the owner's LastCreateSequence remembers that its
// sequence was used.

// sweepRetainedRecords drops the tombstone and the delete request, as one
// unit, of each finalized app task of an ordinary sandbox whose bundle is
// gone. The bundle is read outside m.mu; a pair is dropped only when it is
// still there afterwards.
func (m *Manager) sweepRetainedRecords() {
	type candidate struct {
		key      hostproto.TaskKey
		dir      string
		identity bundle.Identity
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
			tomb := m.tombstones[key]
			candidates = append(candidates, candidate{key: key, dir: tomb.BundleDir, identity: bundleIdentityOf(*tomb.BundleIdentity)})
		}
	}
	m.mu.Unlock()
	var gone []hostproto.TaskKey
	for _, c := range candidates {
		if bundle.Gone(roots, c.dir, c.identity) {
			gone = append(gone, c.key)
		}
	}
	if len(gone) == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.poisoned {
		return
	}
	named = m.hostExitNamesLocked()
	for _, key := range gone {
		if m.retainedPairSweepableLocked(key, named) {
			delete(m.tombstones, key)
			delete(m.deleteRequests, key)
		}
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
