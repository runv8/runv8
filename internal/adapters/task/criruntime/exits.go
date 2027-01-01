package criruntime

import (
	"github.com/runv8/runv8/internal/adapters/containerd"
	"github.com/runv8/runv8/internal/adapters/crio"
	"github.com/runv8/runv8/internal/adapters/task/criruntime/contract"
)

// Container identifies one Create of a container.
type Container = contract.Container

// ExitNotices reports exits to a container runtime.
type ExitNotices = contract.ExitNotices

// NoExitNotices relies on the runtime's own Wait for each exit.
type NoExitNotices = containerd.NoExitNotices

// MarkerDirectory is the name of the directory for CRI-O's exit markers.
const MarkerDirectory = crio.MarkerDirectory

// ErrNotMarker identifies a run-directory entry that is not an exit marker.
var ErrNotMarker = crio.ErrNotMarker

// ExitMarkers is an open directory of CRI-O exit markers.
type ExitMarkers = crio.ExitMarkers

// EndedRuns reports exits left by runs that have ended.
type EndedRuns = crio.EndedRuns

// RepeatedExit is the warning that a container's exit file was exchanged repeatedly.
type RepeatedExit = crio.RepeatedExit

// GatewayRun names the run of one invocation of a Gateway instance.
func GatewayRun(instance, invocation string) string {
	return crio.GatewayRun(instance, invocation)
}

// SplitGatewayRun reports whether run is a Gateway's, and names its instance and invocation.
func SplitGatewayRun(run string) (instance, invocation string, ok bool) {
	return crio.SplitGatewayRun(run)
}

// OpenExitMarkers opens the CRI-O exit markers below rootFD, creating the directory when absent.
func OpenExitMarkers(rootFD int) (*ExitMarkers, error) {
	return crio.OpenExitMarkers(rootFD)
}

// OpenCRIOExitNotices opens the notices for this process and locks its run directory.
// With others, Run also reports exits from other runs that ended.
func OpenCRIOExitNotices(markers *ExitMarkers, run, exitsDir string, others bool) (ExitNotices, error) {
	return crio.OpenExitNotices(markers, run, exitsDir, others)
}

// CheckExitsDir validates the spelling of the path to CRI-O's exits directory.
func CheckExitsDir(dir string) error {
	return crio.CheckExitsDir(dir)
}
