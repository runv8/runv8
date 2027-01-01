package routing

// FrontAvailable reports whether the Manager is serving Pod requests.
func FrontAvailable(ready, poisoned bool) bool {
	return ready && !poisoned
}

// SocketHandoff permits direct acceptance when management is available and
// the Pod's apps are not grouped by image, where they may be on separate Hosts.
func SocketHandoff(ready, poisoned bool, closing, groupedByImage func() bool) bool {
	return FrontAvailable(ready, poisoned) && !closing() && !groupedByImage()
}

// RequestCandidate checks the lifecycle requirements for the Pod request
// target. Check that its Front has not ended before adding the candidate.
func RequestCandidate(app, finalized bool, started, live func() bool) bool {
	return app && !finalized && started() && live()
}

// SocketCandidate reports whether an app's lifecycle permits its Host to take
// the Pod's socket. The caller must still check its exit, Front and Host.
func SocketCandidate(app, finalized, preparedOrLive bool) bool {
	return app && !finalized && preparedOrLive
}

// InvokeCandidate reports whether an app's lifecycle permits a new Invoke.
// The caller also checks that this is the current record and its Host can run it.
func InvokeCandidate(app, started, live, initializing, ending, receiptHeld, finalized bool) bool {
	return app && started && live && !initializing && !ending && !receiptHeld && !finalized
}

// Selection finds a unique target without depending on its representation or
// the order in which candidates are visited. Stop scanning when Add rejects a
// second candidate.
type Selection[T any] struct {
	Target *T
}

func (s *Selection[T]) Add(candidate *T) bool {
	if s.Target != nil {
		s.Target = nil
		return false
	}
	s.Target = candidate
	return true
}
