package hosts

import "time"

// RSSSample is the measured resident memory and its time. The reader compares
// the sampled incarnation to the requested one using its full identity.
type RSSSample struct {
	Matches    bool
	RSSBytes   uint64
	ObservedAt time.Time
}

// ValidBetween verifies the sample belongs to the requested Host and was
// taken during the read.
func (s RSSSample) ValidBetween(started, completed time.Time) bool {
	return s.Matches && s.RSSBytes != 0 && !s.ObservedAt.IsZero() &&
		!s.ObservedAt.Before(started) && !s.ObservedAt.After(completed)
}
