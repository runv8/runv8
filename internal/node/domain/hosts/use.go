package hosts

// TaskUses reports whether an unfinalized app task uses the Host incarnation.
// The retiring sandbox, when supplied, is excluded from the census.
func TaskUses(spawnID, taskSpawnID, taskSandbox, exceptSandbox string) bool {
	return taskSpawnID == spawnID && (exceptSandbox == "" || taskSandbox != exceptSandbox)
}

// SamePoolEntry matches the incarnation a reservation is for with the group's
// published pool entry. Failed starts that made no spawn use their note ID.
func SamePoolEntry(spawnID, hostID, currentSpawnID, currentHostID string) bool {
	if spawnID != "" {
		return currentSpawnID == spawnID
	}
	return currentSpawnID == "" && currentHostID == hostID
}
