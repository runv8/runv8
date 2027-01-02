package taskservice

import (
	"os"
	"path/filepath"

	"github.com/runv8/runv8/internal/adapters/task/api"
)

// launcherRoute says which Manager takes this launcher's Pod: the runtime
// directory it serves from, its control socket, and whether the Pod goes
// through placement (assignments and Gateways) before it reaches a Manager.
type launcherRoute struct {
	runtimeDir, managerSocket string
	placement                 bool
}

// currentRoute is the route of this launcher process: its environment and the
// runtime handler it was started as.
func currentRoute() launcherRoute {
	return routeFor(os.Getenv, runtimeHandler())
}

// routeFor is the one place that selects the Manager a handler's Pods go to,
// and the only reader of RUNV8_PLACEMENT. Under placement (RUNV8_PLACEMENT=1) a
// dedicated Pod is not placed behind a Gateway: it goes straight to the
// Manager of dedicated Pods, which starts the Pod's Host itself. Everywhere
// else (one Manager that runs every Host, which also serves dedicated Pods)
// every handler goes to the one configured Manager.
func routeFor(getenv func(string) string, handler string) launcherRoute {
	route := launcherRoute{placement: getenv("RUNV8_PLACEMENT") == "1"}
	if route.placement && handler == api.DedicatedRuntimeHandler {
		route.placement = false
		route.runtimeDir = api.DedicatedRuntimeDir
		route.managerSocket = filepath.Join(route.runtimeDir, "manager.sock")
		return route
	}
	route.runtimeDir = getenv("RUNV8_RUNTIME_DIR")
	if route.runtimeDir == "" {
		route.runtimeDir = defaultRuntimeDir
	}
	route.managerSocket = getenv("RUNV8_MANAGER_SOCKET")
	if route.managerSocket == "" {
		route.managerSocket = filepath.Join(route.runtimeDir, "manager.sock")
	}
	return route
}
