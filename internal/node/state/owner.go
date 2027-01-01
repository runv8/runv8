package state

// ObserveOwnerExpiry checks the live lease only while expiry has not been
// recorded. It updates the capability under the caller's state lock.
func ObserveOwnerExpiry(expired *bool, leaseDone func() bool) bool {
	if *expired || leaseDone() {
		*expired = true
		return true
	}
	return false
}

// ExpireWatchedOwner updates the current capability, fences admission while
// its sandbox still needs terminal evidence, and marks the owner record in the
// same state lock. The watcher makes this update even if an authorization
// already recorded expiry on the capability.
func ExpireWatchedOwner(current bool, expired *bool, sandboxSettled func() bool, fenceSandbox, expireRecord func()) {
	if !current {
		return
	}
	*expired = true
	if !sandboxSettled() {
		fenceSandbox()
	}
	expireRecord()
}
