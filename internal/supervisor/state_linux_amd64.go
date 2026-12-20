//go:build linux && amd64

package supervisor

import (
	"os"
	"sync"
	"time"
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

	mu     sync.Mutex
	closed bool
	active map[string]*managedProcess
	locks  map[string]*sync.Mutex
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
