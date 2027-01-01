// Package access coordinates access to resources outside a running module.
package access

import (
	"errors"

	"github.com/runv8/runv8/internal/node/domain/access"
)

// ResolveTask looks up the requesting task, retains its request state, then
// checks its authority again. The task may have ended during retention. On
// failure of the second lookup, withdraw releases the retained request state.
func ResolveTask[Scope, Task any](lookup func() (Scope, bool), retain func(Scope) Task, withdraw func()) (Task, bool) {
	var none Task
	scope, ok := lookup()
	if !ok {
		return none, false
	}
	task := retain(scope)
	if _, ok := lookup(); !ok {
		withdraw()
		return none, false
	}
	return task, true
}

// ErrBindingDenied indicates that the binding was undeclared or the key invalid.
var ErrBindingDenied = errors.New("the requested binding or key is not allowed")

// ReadBinding checks that the request is live before resolving the binding and
// again after reading. The caller retains ownership of any returned copy, even
// when the final check fails.
func ReadBinding[Copy any](check func() error, volumes map[string]string, name, key string, keyBytes int, read func(volume string) (Copy, error)) (Copy, error) {
	var none Copy
	if err := check(); err != nil {
		return none, err
	}
	volume, ok := access.BindingVolume(volumes, name, key, keyBytes)
	if !ok {
		return none, ErrBindingDenied
	}
	copied, err := read(volume)
	if err != nil {
		return copied, err
	}
	return copied, check()
}
