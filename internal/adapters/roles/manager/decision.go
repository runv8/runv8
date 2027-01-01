package manager

import (
	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	bundle "github.com/runv8/runv8/internal/adapters/oci"
	"github.com/runv8/runv8/internal/placement/domain"
)

// Which Pods share a Host (policy group_by).
//
// The administrator's policy names the widest set of Pods that may share a Host:
// one Pod, the Pods of one namespace, or every Pod of the node. A Pod can only
// narrow that: the annotation runv8.dev/host-group splits a range into smaller
// groups, and the dedicated handler takes a Host of its own. Decide is the one
// place that turns the policy and a Pod's inputs into the Pod's place, once, as
// the sandbox is placed: a Gateway is handed the result and never decides again.
//
// What a Pod's input can make is only a group, which a Host serves and which is
// gone when the Host is idle. A Gateway, a process of root, is named by the range
// alone (Decision.Scope), never by the annotation.

// The values of group_by. GroupByImage is for a cluster whose workloads trust one
// another: the apps of a sandbox are grouped by their module, across sandboxes.
const (
	GroupByPod       = domain.GroupByPod
	GroupByNode      = domain.GroupByNode
	GroupByNamespace = domain.GroupByNamespace
	GroupByImage     = domain.GroupByImage
)

// ValidGroupBy says whether mode is a value of group_by.
func ValidGroupBy(mode string) bool {
	return domain.ValidGroupBy(mode)
}

// Decision is where a sandbox runs.
type Decision struct {
	// Scope names the range the sandbox is in: what a Gateway is made for. It
	// comes from the policy and the Pod's namespace only: the node, a namespace,
	// or the sandbox itself.
	Scope string
	// Group is the sandbox's group inside its Gateway: sandboxes with the same
	// group share a Host. The Pod's annotation narrows it.
	Group string
	// ByImage says the sandbox's apps are grouped by module (see imageGroup).
	ByImage bool
}

// Decide computes the Decision of a shared Pod (the role admitted its handler,
// Handlers.Admit) from the policy mode and the sandbox's validated
// configuration. A Pod the policy does not place with others, or one whose
// namespace is unknown under a namespace range, is alone: its scope and its
// group are its sandbox ID.
func Decide(mode, sandboxID string, loaded bundle.Bundle) (Decision, error) {
	decision, ok := domain.Decide(mode, sandboxID, loaded.Namespace, loaded.HostGroup)
	if !ok {
		return Decision{}, ErrInvalidConfig
	}
	return Decision(decision), nil
}

// GatewayInstance names the Gateway that takes a sandbox with the Decision d:
// 32 hex digits of its scope, or of the node's when one Gateway takes the whole
// node (nodeWide). Nothing a Pod writes but its namespace reaches the name.
func GatewayInstance(nodeWide bool, d Decision) string {
	return domain.GatewayInstance(nodeWide, d.Scope)
}

// imageGroup is the group of an app task under group_by image: the tasks of
// one group (the sandbox's) whose module (the image's /runv8/module.js) has
// the same SHA-256 share a Host.
func imageGroup(group, digest string) string {
	return domain.ImageGroup(group, digest)
}

// assignGroup records a sandbox's decided group; the first assignment wins.
func (m *Manager) assignGroup(sandboxID, group string) {
	if group == "" || group == sandboxID || !fsguard.ValidID(group) {
		return
	}
	m.dynamicGroups.LoadOrStore(sandboxID, group)
}

func (m *Manager) assignedGroup(sandboxID string) string {
	if value, ok := m.dynamicGroups.Load(sandboxID); ok {
		return value.(string)
	}
	return ""
}

// noteByImage records that the apps of a sandbox are grouped by module.
func (m *Manager) noteByImage(sandboxID string) {
	m.imageSandboxes.Store(sandboxID, struct{}{})
}

func (m *Manager) byImage(sandboxID string) bool {
	_, ok := m.imageSandboxes.Load(sandboxID)
	return ok
}
