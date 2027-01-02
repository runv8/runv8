package state

// RetainedTask identifies the task whose generations can answer a repeated Delete.
type RetainedTask struct {
	Sandbox      string
	TaskID       string
	OwnerSession string
}

// PruneRetainedRecords rechecks the candidates and drops their tombstones and
// Delete requests together under the caller's state lock. Each candidate's
// value reports whether its recorded Delete answer was confirmed. Retaining
// an older generation blocks the removal of newer ones of the same task.
func PruneRetainedRecords[Key comparable, Tombstone, DeleteRequest any](
	tombstones map[Key]Tombstone, deleteRequests map[Key]DeleteRequest, drop map[Key]bool,
	sweepable func(Key) bool, generation func(Key) (RetainedTask, uint64),
) {
	for key, confirmed := range drop {
		// A Delete recorded since the sweep first looked still needs confirmation.
		if _, deleted := deleteRequests[key]; deleted && !confirmed || !sweepable(key) {
			delete(drop, key)
		}
	}
	stays := make(map[RetainedTask]uint64)
	for key := range tombstones {
		if _, dropped := drop[key]; !dropped {
			task, sequence := generation(key)
			if lowest, ok := stays[task]; !ok || sequence < lowest {
				stays[task] = sequence
			}
		}
	}
	for key := range drop {
		task, sequence := generation(key)
		if lowest, ok := stays[task]; ok && lowest < sequence {
			continue
		}
		delete(tombstones, key)
		delete(deleteRequests, key)
	}
}
