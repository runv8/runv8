//go:build linux && amd64

package supervisor

import (
	"os"
	"sync"
	"time"

	keylock "github.com/runv8/runv8/internal/adapters/locking"
)

type supervisorState struct {
	kernelBootID   string
	cfg            Config
	root           *os.File
	rootDev        uint64
	rootIno        uint64
	mount          *os.File
	mountDevice    uint64
	handleKernel   cgroupHandleKernel
	cleanupTimeout time.Duration
	// locks orders the lifecycle calls of one spawn, by spawn ID.
	locks keylock.Set
	// observations serializes liveness checks for a spawn. Lifecycle calls
	// never take this lock, so a census cannot delay their work.
	observations keylock.Set

	mu     sync.Mutex
	closed bool
	active map[string]*managedProcess
	// records is the table of every process this supervisor holds, by spawn
	// ID. Only this package reads it; answers are copies.
	records map[string]ProcessRecord
}

type managedProcess struct {
	identity ProcessIdentity
	pidfd    int
	ready    bool
	exitLog  *childExitLog
}
