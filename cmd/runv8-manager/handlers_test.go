package main

import (
	"testing"

	"github.com/runv8/runv8/internal/hostpool"
	"github.com/runv8/runv8/internal/manager"
)

func TestBootstrapHandlers(t *testing.T) {
	user := &hostpool.HostUser{UID: 61001, GID: 61001}
	cases := []struct {
		name    string
		options managerOptions
		journal bool
		want    manager.Handlers
	}{
		{"everything a dedicated Host needs", managerOptions{dedicatedHostUser: user, cgroupDriver: "systemd"}, true, manager.HandlersBoth},
		{"no dedicated Host user", managerOptions{cgroupDriver: "systemd"}, true, manager.HandlersShared},
		{"no journal", managerOptions{dedicatedHostUser: user, cgroupDriver: "systemd"}, false, manager.HandlersShared},
		{"the cgroupfs driver", managerOptions{dedicatedHostUser: user, cgroupDriver: "cgroupfs"}, true, manager.HandlersShared},
		{"behind a Gateway", managerOptions{dedicatedHostUser: user, cgroupDriver: "systemd", gateway: true}, true, manager.HandlersShared},
		{"the placement role", managerOptions{dedicatedHostUser: user, cgroupDriver: "systemd", placement: true}, true, manager.HandlersShared},
		{"nothing configured", managerOptions{}, false, manager.HandlersShared},
		{"the Manager of --dedicated", managerOptions{dedicated: true, dedicatedHostUser: user, cgroupDriver: "systemd"}, true, manager.HandlersDedicated},
	}
	for _, c := range cases {
		if got := bootstrapHandlers(c.options, c.journal); got != c.want {
			t.Errorf("%s: %d, want %d", c.name, got, c.want)
		}
	}
}
