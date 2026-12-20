package taskservice

import (
	"testing"

	"github.com/runv8/runv8/internal/api"
)

func TestRouteFor(t *testing.T) {
	const dedicated = api.DedicatedRuntimeHandler
	const dedicatedDir = api.DedicatedRuntimeDir
	cases := []struct {
		name    string
		env     map[string]string
		handler string
		want    launcherRoute
	}{
		{
			name: "one Manager, shared handler", handler: "runv8",
			want: launcherRoute{runtimeDir: defaultRuntimeDir, managerSocket: defaultRuntimeDir + "/manager.sock"},
		},
		{
			name: "one Manager, dedicated handler goes to the same Manager", handler: dedicated,
			want: launcherRoute{runtimeDir: defaultRuntimeDir, managerSocket: defaultRuntimeDir + "/manager.sock"},
		},
		{
			name: "runtime directory and socket from the environment", handler: "runv8",
			env:  map[string]string{"RUNV8_RUNTIME_DIR": "/run/other", "RUNV8_MANAGER_SOCKET": "/run/other/m.sock"},
			want: launcherRoute{runtimeDir: "/run/other", managerSocket: "/run/other/m.sock"},
		},
		{
			name: "runtime directory alone moves the socket with it", handler: "runv8",
			env:  map[string]string{"RUNV8_RUNTIME_DIR": "/run/other"},
			want: launcherRoute{runtimeDir: "/run/other", managerSocket: "/run/other/manager.sock"},
		},
		{
			name: "placement, shared handler goes through placement", handler: "runv8",
			env:  map[string]string{"RUNV8_PLACEMENT": "1"},
			want: launcherRoute{runtimeDir: defaultRuntimeDir, managerSocket: defaultRuntimeDir + "/manager.sock", placement: true},
		},
		{
			name: "placement, dedicated handler goes straight to the dedicated Manager", handler: dedicated,
			env:  map[string]string{"RUNV8_PLACEMENT": "1"},
			want: launcherRoute{runtimeDir: dedicatedDir, managerSocket: dedicatedDir + "/manager.sock"},
		},
		{
			name: "placement, dedicated handler ignores the shared directory settings", handler: dedicated,
			env:  map[string]string{"RUNV8_PLACEMENT": "1", "RUNV8_RUNTIME_DIR": "/run/other", "RUNV8_MANAGER_SOCKET": "/run/other/m.sock"},
			want: launcherRoute{runtimeDir: dedicatedDir, managerSocket: dedicatedDir + "/manager.sock"},
		},
		{
			name: "only the value 1 turns placement on", handler: "runv8",
			env:  map[string]string{"RUNV8_PLACEMENT": "true"},
			want: launcherRoute{runtimeDir: defaultRuntimeDir, managerSocket: defaultRuntimeDir + "/manager.sock"},
		},
	}
	for _, c := range cases {
		got := routeFor(func(key string) string { return c.env[key] }, c.handler)
		if got != c.want {
			t.Errorf("%s: %+v, want %+v", c.name, got, c.want)
		}
	}
}
