// Package access defines which external resources a running module may use.
package access

import (
	"strings"
	"unicode/utf8"
)

// AllowsModuleRequests checks the state of a task belonging to the requesting
// Host. Each predicate reads the current task under the caller's lock. A module
// may still make requests while it is stopping.
func AllowsModuleRequests(startPublished, enabled, ended func() bool) bool {
	return startPublished() && enabled() && !ended()
}

// BindingVolume finds the declared volume for a valid key. Keys are relative
// paths whose components are neither empty, ".", nor names beginning with "..",
// which the kubelet reserves for itself.
func BindingVolume(volumes map[string]string, name, key string, keyBytes int) (string, bool) {
	volume, declared := volumes[name]
	if !declared || len(key) > keyBytes || !utf8.ValidString(key) || strings.ContainsRune(key, 0) {
		return "", false
	}
	for _, component := range strings.Split(key, "/") {
		if component == "" || component == "." || strings.HasPrefix(component, "..") {
			return "", false
		}
	}
	return volume, true
}
