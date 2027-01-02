package stop

import "context"

// SandboxExit supplies the operations needed to prove the exit of the exact
// Front run selected under the caller's sandbox transition.
type SandboxExit[Proof any] struct {
	CheckContext    func(context.Context) error
	AbortedEvidence func() (proof Proof, retired, current bool)
	StopSandbox     func(context.Context) error
	RetiredEvidence func() (proof Proof, ended bool)
	StopRun         func(context.Context) (Proof, error)
	Dispatched      func()
	Confirm         func(context.Context, Proof) error
}

func ConfirmSandboxExit[Proof any](ctx context.Context, ops SandboxExit[Proof], uncertain error) error {
	if err := ops.CheckContext(ctx); err != nil {
		return err
	}
	var proof Proof
	retired := false
	if ops.AbortedEvidence != nil {
		var current bool
		proof, retired, current = ops.AbortedEvidence()
		if !retired && !current {
			return uncertain
		}
	}
	if !retired {
		if stopErr := ops.StopSandbox(ctx); stopErr != nil {
			var ended bool
			proof, ended = ops.RetiredEvidence()
			if !ended {
				return stopErr
			}
		} else {
			if err := ops.CheckContext(ctx); err != nil {
				return err
			}
			var err error
			proof, err = ops.StopRun(ctx)
			if err != nil {
				return err
			}
		}
	}
	if err := ops.CheckContext(ctx); err != nil {
		return err
	}
	ops.Dispatched()
	return ops.Confirm(ctx, proof)
}
