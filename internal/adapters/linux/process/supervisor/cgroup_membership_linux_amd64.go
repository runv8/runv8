//go:build linux && amd64

package supervisor

import (
	"fmt"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

func procCgroupPath(membership []byte) (string, error) {
	rows, complete := strings.CutSuffix(string(membership), "\n")
	if !complete {
		return "", fmt.Errorf("%w: incomplete proc cgroup file", ErrLivenessUnknown)
	}
	var member string
	for row := range strings.SplitSeq(rows, "\n") {
		hierarchy, fields, _ := strings.Cut(row, ":")
		controllers, candidate, hasPath := strings.Cut(fields, ":")
		id, err := strconv.Atoi(hierarchy)
		if err != nil || id < 0 || strconv.Itoa(id) != hierarchy || !hasPath || !filepath.IsAbs(candidate) {
			return "", fmt.Errorf("%w: malformed proc cgroup row", ErrLivenessUnknown)
		}
		if id != 0 {
			continue
		}
		if member != "" || controllers != "" {
			return "", fmt.Errorf("%w: ambiguous unified cgroup row", ErrLivenessUnknown)
		}
		member = candidate
	}
	if member == "" {
		return "", fmt.Errorf("%w: no unified cgroup row", ErrLivenessUnknown)
	}
	// Linux proc_cgroup_show uses a PATH_MAX buffer. kernfs can silently
	// truncate the rendered path at PATH_MAX minus the terminating NUL.
	if len(member) >= unix.PathMax-1 || strings.ContainsRune(member, 0) {
		return "", fmt.Errorf("%w: unusable unified cgroup path", ErrLivenessUnknown)
	}
	// Linux emits leading /.. components for cgroups outside the reader's
	// cgroup namespace root. Validate the suffix and keep the original bytes.
	suffix := member
	for strings.HasPrefix(suffix, "/../") {
		suffix = strings.TrimPrefix(suffix, "/..")
	}
	if suffix != "/.." && filepath.Clean(suffix) != suffix || suffix == "/" && member != "/" {
		return "", fmt.Errorf("%w: malformed unified cgroup path", ErrLivenessUnknown)
	}
	return member, nil
}

func checkCgroupPath(membership []byte, expected string) error {
	if strings.ContainsRune(expected, '\n') {
		return fmt.Errorf("%w: recorded cgroup path contains a proc row delimiter", ErrLivenessUnknown)
	}
	observed, err := procCgroupPath(membership)
	if err != nil {
		return err
	}
	if observed != expected {
		return ErrIdentityMismatch
	}
	return nil
}
