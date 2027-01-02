package manager

import (
	"github.com/runv8/runv8/internal/adapters/task/api"
	"github.com/runv8/runv8/internal/adapters/task/criruntime"
)

func cloneBundleIdentity(identity *api.BundleIdentity) *api.BundleIdentity {
	if identity == nil {
		return nil
	}
	copy := *identity
	return &copy
}

func validBundleMetadata(identity *api.BundleIdentity, family string) bool {
	if !criruntime.Known(family) {
		return false
	}
	return validBundleIdentity(identity)
}

func validBundleIdentity(identity *api.BundleIdentity) bool {
	if identity == nil {
		return false
	}
	for _, file := range []api.BundleFileIdentity{identity.Directory, identity.Config} {
		if file.Inode == 0 || file.BirthNanos >= 1_000_000_000 {
			return false
		}
	}
	if len(identity.ConfigSHA256) != 64 {
		return false
	}
	for _, c := range identity.ConfigSHA256 {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}
