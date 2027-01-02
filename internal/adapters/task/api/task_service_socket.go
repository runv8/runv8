package api

import "path/filepath"

// TaskServiceSocketPathMaxBytes is the longest path of a Unix socket: a socket
// address holds 108 bytes, the terminating zero included.
const TaskServiceSocketPathMaxBytes = 107

// TaskServiceSocketPath is the path of sandboxID's task service socket below
// runtimeDir.
func TaskServiceSocketPath(runtimeDir, sandboxID string) string {
	return filepath.Join(runtimeDir, "task-services", sandboxID, "task.sock")
}
