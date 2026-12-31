package placement

import (
	"path/filepath"
	"strings"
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
	// A sandbox ID has no dot, so the suffix of its record is the whole of it.
	switch filepath.Ext(name) {
	case ".task-socket-pin", ".task-directory-pins":
		return 0
	case ".task-directory-reservation":
		return 1
	case ".assignment":
		return 2
	case ".lock":
		return 3
	}
	if !strings.Contains(name, ".") && (strings.HasPrefix(name, "gateway-stop-") || strings.HasPrefix(name, "gateway-ready-")) {
		return 5
	}
	// Claims, results, unfinished writes and whatever else is there.
	return 4
}
