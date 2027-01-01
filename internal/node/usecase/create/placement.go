package create

// AppPlacement connects the Create's placement to its Front and Host. A step
// can end placement with a decided outcome. Sampling success holds the state
// lock for the final checks and Prepare.
type AppPlacement struct {
	ResolveFront         func() (done bool, err error)
	StartHost            func() (done bool, err error)
	ReceiveHost          func() (done bool, err error)
	BuildPrepare         func() (done bool, err error)
	CheckHostNoSwap      func() (done bool, err error)
	SampleHostRSSAndLock func() (done bool, err error)
	BindAndPrepareLocked func() (done bool, err error)
}

// PlaceApp prepares a task only after its Front and Host have been resolved,
// the request can be sent, and admission has been rechecked at binding.
func PlaceApp(o AppPlacement) (bool, error) {
	if done, err := o.ResolveFront(); done {
		return true, err
	}
	if done, err := o.StartHost(); done {
		return true, err
	}
	if done, err := o.ReceiveHost(); done {
		return true, err
	}
	if done, err := o.BuildPrepare(); done {
		return true, err
	}
	// Keep the NoSwap check immediately before the RSS sample.
	if done, err := o.CheckHostNoSwap(); done {
		return true, err
	}
	if done, err := o.SampleHostRSSAndLock(); done {
		return true, err
	}
	return o.BindAndPrepareLocked()
}
