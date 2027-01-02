package placement

import (
	"path/filepath"
	"strings"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
)

type removalRank int

const (
	removePin removalRank = iota
	removeReservation
	removeAssignment
	removeLock
	removeOther
	removeGatewayReady
	removeGatewayStop
)

// RemovalRank orders the names in an assignments directory for a removal of all
// of them, one at a time, which may end part way: a name of a lower rank goes
// first. It is for sandboxes whose task directories are gone already, and leaves
// no record without one that a Gateway needs beside it: the pins of a directory
// are refused without its reservation, the reservation and the pins without
// their assignment, and an assignment is not reclaimed without its lock file.
// The records of the Gateways go last, as a Delete yet to be answered needs them
// to show that its owner's Gateway ended.
func RemovalRank(name string) int {
	rank, _ := classifyRemoval(name)
	if rank == removeGatewayStop {
		rank = removeGatewayReady
	}
	return int(rank)
}

func classifyRemoval(name string) (rank removalRank, sandboxID string) {
	// A sandbox ID has no dot, so the suffix of its record is the whole of it.
	ext := filepath.Ext(name)
	switch ext {
	case ".task-socket-pin", ".task-directory-pins":
		rank = removePin
	case ".task-directory-reservation":
		rank = removeReservation
	case ".assignment":
		rank = removeAssignment
	case ".lock":
		rank = removeLock
	default:
		if ext == "" {
			switch {
			case strings.HasPrefix(name, gatewayReadyPrefix):
				return removeGatewayReady, ""
			case strings.HasPrefix(name, gatewayStopPrefix):
				return removeGatewayStop, ""
			}
		}
		return removeOther, ""
	}
	id := strings.TrimSuffix(name, ext)
	if fsguard.ValidID(id) {
		return rank, id
	}
	return rank, ""
}

func taskRecordOwner(name string) (sandboxID string, result bool) {
	id, _, _ := strings.Cut(name, taskRecordInfix)
	if fsguard.ValidID(id) {
		if _, result, ok := sandboxTaskRecordName(id, name); ok {
			return id, result
		}
	}
	return "", false
}
