package manager

import "github.com/runv8/runv8/internal/adapters/task/api"

// Handlers says which runtime handlers' Pods a role takes at bootstrap. It is
// the only place that decides it: every role that bootstraps a Pod (a Manager,
// the placement role) asks Admit.
type Handlers uint8

const (
	// HandlersShared takes the Pods of api.SharedRuntimeHandler alone. The zero
	// value: a role that starts no dedicated Host (a placement role, a Manager
	// behind a Gateway, a Manager without what dedicated Hosts need) is this.
	HandlersShared Handlers = iota
	// HandlersDedicated takes the Pods of api.DedicatedRuntimeHandler alone.
	HandlersDedicated
	// HandlersBoth takes both.
	HandlersBoth
)

// handlers is what the Manager takes now: what its role takes, without the
// dedicated handler while the record of dedicated Hosts is not open.
func (m *Manager) handlers() Handlers {
	if m.cfg.Handlers == HandlersBoth && m.cfg.DedicatedOpen != nil && !m.cfg.DedicatedOpen() {
		return HandlersShared
	}
	return m.cfg.Handlers
}

// Admit says whether the role takes a Pod of runtimeHandler, and whether that
// Pod is a dedicated one. A refusal is the named reason ReasonHandlerNotServed:
// a handler that is neither of the two is refused by every role, not guessed
// to be a shared one.
func (h Handlers) Admit(runtimeHandler string) (dedicated bool, err error) {
	dedicated = runtimeHandler == api.DedicatedRuntimeHandler
	shared := runtimeHandler == api.SharedRuntimeHandler
	if !dedicated && !shared || dedicated && h == HandlersShared || shared && h == HandlersDedicated {
		return dedicated, api.NewRefusal(api.ReasonHandlerNotServed, api.StageBootstrap, ErrFailedPrecondition)
	}
	return dedicated, nil
}
