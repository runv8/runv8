package state

// ReservationUsage counts reserved tasks and their combined heap bytes.
type ReservationUsage struct {
	Count uint16
	Bytes uint64
}

func (usage ReservationUsage) release(heapBytes uint64) ReservationUsage {
	usage.Count -= min(usage.Count, 1)
	usage.Bytes -= min(usage.Bytes, heapBytes)
	return usage
}

// SetGroupUsage records the group's reservations, removing an empty entry.
// The caller holds the state lock.
func SetGroupUsage(groups map[string]ReservationUsage, group string, usage ReservationUsage) {
	if usage.Count == 0 && usage.Bytes == 0 {
		delete(groups, group)
		return
	}
	groups[group] = usage
}

// ReleaseReservation clears the task's reservation, then debits its group
// and any assigned Host within the caller's state lock. The Host's usage
// entry is kept until Host retirement, even when its counters reach zero.
func ReleaseReservation(reserved *bool, group, spawnID string, heapBytes uint64, groups, hosts map[string]ReservationUsage) {
	if !*reserved {
		return
	}
	*reserved = false
	SetGroupUsage(groups, group, groups[group].release(heapBytes))
	if spawnID != "" {
		hosts[spawnID] = hosts[spawnID].release(heapBytes)
	}
}
