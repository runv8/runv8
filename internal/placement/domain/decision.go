// Package domain defines the sharing rules for sandbox placement.
package domain

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
)

const (
	GroupByPod       = "pod"
	GroupByNode      = "node"
	GroupByNamespace = "namespace"
	GroupByImage     = "image"
)

// ValidGroupBy reports whether mode is an explicit group_by setting.
func ValidGroupBy(mode string) bool {
	switch mode {
	case GroupByPod, GroupByNode, GroupByNamespace, GroupByImage:
		return true
	}
	return false
}

// Decision gives the Gateway scope, the Host group within it, and whether apps
// within that group are further grouped by module.
type Decision struct {
	Scope   string
	Group   string
	ByImage bool
}

// nodeScope is the scope, and the group when nothing narrows it, of every Pod of the node.
const nodeScope = "node"

// Decide places a shared sandbox whose namespace and Host group were already
// validated. An empty mode places the sandbox alone. The bool reports whether
// the mode can be used to place the sandbox.
func Decide(mode, sandboxID, namespace, hostGroup string) (Decision, bool) {
	alone := Decision{Scope: sandboxID, Group: sandboxID}
	switch mode {
	case "", GroupByPod:
		return alone, true
	case GroupByNode, GroupByImage:
		group := nodeScope
		if hostGroup != "" {
			group = groupHash(GroupByNode, "", hostGroup)
		}
		return Decision{Scope: nodeScope, Group: group, ByImage: mode == GroupByImage}, true
	case GroupByNamespace:
		if namespace == "" {
			return alone, true
		}
		return Decision{
			Scope: groupHash("scope", GroupByNamespace, namespace),
			Group: groupHash(GroupByNamespace, namespace, hostGroup),
		}, true
	}
	return Decision{}, false
}

// groupHash encodes field boundaries with big-endian uint64 lengths before
// hashing. Group names use the first 48 hex digits of the digest.
func groupHash(fields ...string) string {
	hash := sha256.New()
	for _, field := range fields {
		var length [8]byte
		binary.BigEndian.PutUint64(length[:], uint64(len(field)))
		hash.Write(length[:])
		hash.Write([]byte(field))
	}
	return "g-" + hex.EncodeToString(hash.Sum(nil))[:48]
}

// GatewayInstance names a Gateway using the first 32 hex digits of the scope
// digest. A node-wide Gateway uses the node scope for all sandboxes.
func GatewayInstance(nodeWide bool, scope string) string {
	if nodeWide {
		scope = nodeScope
	}
	sum := sha256.Sum256([]byte(scope))
	return hex.EncodeToString(sum[:16])
}

// ImageGroup narrows a Host group by the module's SHA-256 digest.
func ImageGroup(group, digest string) string {
	return groupHash("image", group, digest)
}
