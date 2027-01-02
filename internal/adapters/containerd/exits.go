package containerd

import (
	"context"

	"github.com/runv8/runv8/internal/adapters/task/criruntime/contract"
)

// NoExitNotices relies on containerd's own Wait for every container exit.
type NoExitNotices struct{}

func (NoExitNotices) Prepare(contract.Container) error      { return nil }
func (NoExitNotices) Ended(contract.Container)              {}
func (NoExitNotices) TellNow(contract.Container) error      { return nil }
func (NoExitNotices) Forget(contract.Container) error       { return nil }
func (NoExitNotices) Run(context.Context, func(error, int)) {}
