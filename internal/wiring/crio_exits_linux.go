//go:build linux && amd64

package wiring

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/runv8/runv8/internal/adapters/linux/files/privatedir"
	"github.com/runv8/runv8/internal/adapters/task/criruntime"
)

// leaveCrioExitsWithin bounds the attempts of leaveCrioExits.
const leaveCrioExitsWithin = 3 * time.Second

// gatewayPlacementDirEnv names the directory a Gateway takes its sandboxes
// from, the placement Manager's runtime directory. A Gateway's markers of CRI-O
// exits are kept there too: its own runtime directory is removed with it.
const gatewayPlacementDirEnv = "RUNV8_GATEWAY_PLACEMENT_DIR"

// gatewayExitRun is the run, as markers name it, of the invocation of the
// Gateway whose runtime directory is /run/runv8-gw-<instance>.
func gatewayExitRun(runtimeDir, invocation string) (string, error) {
	instance, named := strings.CutPrefix(filepath.Base(runtimeDir), "runv8-gw-")
	run := criruntime.GatewayRun(instance, invocation)
	if _, _, ok := criruntime.SplitGatewayRun(run); !named || !ok {
		return "", errors.New("a Gateway on CRI-O needs a runtime directory runv8-gw-<instance> and a systemd INVOCATION_ID")
	}
	return run, nil
}

// openExitMarkersBelow opens the markers below a Manager's runtime directory.
func openExitMarkersBelow(dir string) (*criruntime.ExitMarkers, error) {
	fd, err := privatedir.Open(dir, dir)
	if err != nil {
		return nil, err
	}
	defer unix.Close(fd)
	return criruntime.OpenExitMarkers(fd)
}

// openExitNotices is the ExitNotices of a Manager that runs Hosts, the run
// bootID. A Gateway keeps its markers in placementDir and looks after its own
// run alone, the placement Manager after those of the Gateways that ended. Any
// other Manager keeps them in its runtime directory, and also looks after the
// runs there that ended.
func openExitNotices(options managerOptions, lock *managerRuntimeWriterLock, placementDir, bootID string) (criruntime.ExitNotices, error) {
	if options.gateway {
		run, err := gatewayExitRun(options.runtimeDir, bootID)
		if err != nil {
			return nil, err
		}
		markers, err := openExitMarkersBelow(placementDir)
		if err != nil {
			return nil, err
		}
		return criruntime.OpenCRIOExitNotices(markers, run, options.crioExitsDir, false)
	}
	markers, err := criruntime.OpenExitMarkers(lock.runtimeDirFD)
	if err != nil {
		return nil, err
	}
	return criruntime.OpenCRIOExitNotices(markers, bootID, options.crioExitsDir, true)
}

// LeaveCrioExits tells CRI-O, through exitsDir, of the containers whose markers
// the runs that have ended left, in the directory the Manager of runtimeDir
// keeps them in: a Gateway's is the placement Manager's. A run that is going
// holds its lock and is left alone. It tries again for a few seconds those it
// could not tell, and does nothing where runtimeDir is not there, unless it is a
// Gateway's: the placement Manager's directory has to be there.
func LeaveCrioExits(runtimeDir, exitsDir string) error {
	if err := criruntime.CheckExitsDir(exitsDir); err != nil {
		return err
	}
	dir := os.Getenv(gatewayPlacementDirEnv)
	if dir == "" {
		dir = runtimeDir
	}
	markers, err := openExitMarkersBelow(dir)
	if errors.Is(err, fs.ErrNotExist) && dir == runtimeDir {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open the markers in %s: %w", dir, err)
	}
	defer markers.Close()
	return markers.TellWithin(exitsDir, leaveCrioExitsWithin)
}
