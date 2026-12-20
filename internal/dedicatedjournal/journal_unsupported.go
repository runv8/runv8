//go:build !linux

package dedicatedjournal

// Journal is unavailable on systems without Linux cgroup and flock support.
type Journal struct{}
