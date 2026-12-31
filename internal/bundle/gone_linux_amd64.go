//go:build linux && amd64

package bundle

import (
	"errors"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

// Gone reports that the bundle directory dir is no longer there: the root that
// holds it opens, and beneath it the directory, or its config.json, is absent
// or is another file than the one identity was taken from. A directory outside
// every root, a root that does not open and any other failure leave the answer
// "not known to be gone" (false). The walk never follows a symbolic link or
// leaves the root, and it only reads.
func Gone(roots []string, dir string, identity Identity) bool {
	return gone(roots, dir, func(dirFD int) bool {
		directory, err := FileIdentityAt(dirFD, "", unix.AT_EMPTY_PATH)
		if err != nil {
			return false
		}
		if directory != identity.Directory {
			return true
		}
		config, err := FileIdentityAt(dirFD, "config.json", unix.AT_SYMLINK_NOFOLLOW)
		if errors.Is(err, unix.ENOENT) {
			return true
		}
		if err != nil {
			return false
		}
		return config != identity.Config
	})
}

// DirectoryGone is Gone for the directory alone: it is true only when nothing
// is at dir, whatever became of the files of a directory which is there.
func DirectoryGone(roots []string, dir string) bool {
	return gone(roots, dir, func(int) bool { return false })
}

// gone walks to dir beneath the root that holds it: true when it is absent,
// else what there answers for the open directory.
func gone(roots []string, dir string, there func(dirFD int) bool) bool {
	for _, root := range roots {
		relative, err := filepath.Rel(root, dir)
		if err != nil || relative == "." || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) || filepath.IsAbs(relative) {
			continue
		}
		rootFD, err := unix.Open(root, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
		if err != nil {
			return false
		}
		defer unix.Close(rootFD)
		how := &unix.OpenHow{Flags: unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS}
		dirFD, err := unix.Openat2(rootFD, relative, how)
		if errors.Is(err, unix.ENOENT) {
			return true
		}
		if err != nil {
			return false
		}
		defer unix.Close(dirFD)
		return there(dirFD)
	}
	return false
}
