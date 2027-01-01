package stop

import "time"

// Settle runs under the hold that owns the instance. Events raised by a step
// rejoin this run. The timer uses the time sampled for the final row check.
func Settle(listing *bool, clock func() time.Time, step func(time.Time) bool, arm func(time.Time)) {
	*listing = true
	now := clock()
	for step(now) {
		now = clock()
	}
	*listing = false
	arm(now)
}
