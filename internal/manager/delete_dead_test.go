package manager

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/runv8/runv8/internal/api"
)

// A DeleteDead whose bundle identity is malformed is refused, also for a
// sandbox with no lifetime, which would otherwise be answered "exited now".
func TestDeleteDeadWithoutLifetimeChecksIdentity(t *testing.T) {
	valid := api.BundleIdentity{
		Directory:    api.BundleFileIdentity{Inode: 1},
		Config:       api.BundleFileIdentity{Inode: 2},
		ConfigSHA256: strings.Repeat("a", 64),
	}
	edited := func(edit func(*api.BundleIdentity)) api.BundleIdentity {
		identity := valid
		edit(&identity)
		return identity
	}
	identities := []struct {
		name     string
		identity api.BundleIdentity
		valid    bool
	}{
		{"valid", valid, true},
		{"empty", api.BundleIdentity{}, false},
		{"no directory inode", edited(func(i *api.BundleIdentity) { i.Directory.Inode = 0 }), false},
		{"config birth time out of range", edited(func(i *api.BundleIdentity) { i.Config.BirthNanos = 1_000_000_000 }), false},
		{"short config hash", edited(func(i *api.BundleIdentity) { i.ConfigSHA256 = "ab" }), false},
		{"upper case config hash", edited(func(i *api.BundleIdentity) { i.ConfigSHA256 = strings.Repeat("A", 64) }), false},
	}
	sandboxes := []struct {
		name       string
		forgetting bool
	}{
		{"unknown sandbox", false},
		{"sandbox being forgotten", true},
	}
	for _, sandbox := range sandboxes {
		for _, test := range identities {
			t.Run(sandbox.name+"/"+test.name, func(t *testing.T) {
				m := retainedTestManager()
				if sandbox.forgetting {
					m.sandboxRetirements["sb"] = sandboxRetirement{SandboxID: "sb", Incarnation: 1, Phase: sandboxRetirementForgetting}
				}
				server := &IPCServer{manager: m}
				request := api.DeleteDeadRequest{SandboxID: "sb", TaskID: "app", BundleIdentity: test.identity}
				call, answer, err := m.beginDeleteDead(context.Background(), request, server.lockDeadDelete("sb"))
				if call != nil {
					t.Fatal("a sandbox with no lifetime took a reply lease")
				}
				if !test.valid {
					if answer != nil || !errors.Is(err, ErrFailedPrecondition) {
						t.Fatalf("answer = %v, err = %v, want %v", answer, err, ErrFailedPrecondition)
					}
					return
				}
				if err != nil || answer == nil || answer.Exit.Code != 255 || !answer.Exit.Confirmed {
					t.Fatalf("answer = %v, err = %v, want a confirmed exit 255", answer, err)
				}
			})
		}
	}
}
