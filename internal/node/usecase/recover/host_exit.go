package recover

import "sort"

// HostExitBatch records the inventory of one proven Host exit and settles it
// under the caller's existing hold. The keys identify whole task generations.
type HostExitBatch[K comparable] struct {
	Started     bool
	Previous    []K
	Assignments func(add func(K))
	Less        func(a, b K) bool
	Check       func() error
	Record      func(keys []K, complete bool)
	Settle      func(K) error
}

func CommitHostExit[K comparable](batch HostExitBatch[K]) (bool, error) {
	keys := make(map[K]struct{}, len(batch.Previous))
	for _, key := range batch.Previous {
		keys[key] = struct{}{}
	}
	assigned := batch.Started
	batch.Assignments(func(key K) {
		assigned = true
		keys[key] = struct{}{}
	})
	if !assigned {
		return false, nil
	}
	ordered := make([]K, 0, len(keys))
	for key := range keys {
		ordered = append(ordered, key)
	}
	sort.Slice(ordered, func(i, j int) bool { return batch.Less(ordered[i], ordered[j]) })
	// Write the entire inventory before settling any task so a retry can
	// recover assignments whose records have since been replaced.
	batch.Record(ordered, false)
	for _, key := range ordered {
		if err := batch.Check(); err != nil {
			return false, err
		}
		if err := batch.Settle(key); err != nil {
			return false, err
		}
	}
	if err := batch.Check(); err != nil {
		return false, err
	}
	batch.Record(ordered, true)
	return true, nil
}
