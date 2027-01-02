//go:build linux && amd64

package wiring

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
)

// maxFollowedLinks bounds the symbolic links walkPath follows, as the kernel
// bounds those it follows itself.
const maxFollowedLinks = 40

// place tells where a name leads: the filesystem, by its device in the mount
// table, and the path in it. All the names that mounts give a file or a
// directory lead to one place. Another hard link of a file is another place.
type place struct{ device, path string }

// mountPoint is a line of the mount table: the place that is mounted, and the
// path it is mounted on.
type mountPoint struct {
	id    uint64
	place place
	path  string
}

type mountTable []mountPoint

func readMountTable() (mountTable, error) {
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return nil, err
	}
	var table mountTable
	for line := range strings.Lines(string(data)) {
		// The fields: mount ID, parent ID, device, root, mount point and more.
		fields := strings.Split(line, " ")
		if len(fields) < 5 {
			return nil, errors.New("the mount table cannot be read")
		}
		id, err := strconv.ParseUint(fields[0], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("the mount table cannot be read: %w", err)
		}
		table = append(table, mountPoint{id: id, path: supervisor.UnescapeMountField(fields[4]),
			place: place{device: fields[2], path: supervisor.UnescapeMountField(fields[3])}})
	}
	return table, nil
}

// placeOf answers the place of the file or directory open as fd, and its
// pathname.
func (table mountTable) placeOf(fd int) (place, string, error) {
	path, err := os.Readlink(fmt.Sprintf("/proc/self/fd/%d", fd))
	if err != nil {
		return place{}, "", err
	}
	var st unix.Statx_t
	if err := unix.Statx(fd, "", unix.AT_EMPTY_PATH, unix.STATX_MNT_ID, &st); err != nil {
		return place{}, "", &os.PathError{Op: "statx", Path: path, Err: err}
	}
	for _, mount := range table {
		if st.Mask&unix.STATX_MNT_ID == 0 || mount.id != st.Mnt_id {
			continue
		}
		if strings.HasSuffix(mount.place.path, "//deleted") {
			return place{}, "", fmt.Errorf("what is mounted on %s has no name any more", mount.path)
		}
		if inside, ok := relativeWithin(mount.path, path); ok {
			return place{mount.place.device, filepath.Join(mount.place.path, inside)}, path, nil
		}
	}
	return place{}, "", fmt.Errorf("the mount that %s is on cannot be found", path)
}

// find answers the place path leads to and its pathname without symbolic links,
// as they would be if the names not yet there were made as ordinary directories
// and files.
func (table mountTable) find(path string) (place, string, error) {
	fd, absent, err := walkPath(path)
	if err != nil {
		return place{}, "", &os.PathError{Op: "open", Path: path, Err: err}
	}
	at, path, err := table.placeOf(fd)
	_ = unix.Close(fd)
	return place{at.device, filepath.Join(at.path, absent)}, filepath.Join(path, absent), err
}

// namesBelow answers the names, relative to directory, that lead to at, one for
// each mount that makes one: "." is directory itself. mounts are the names where
// the filesystem of at is mounted there, "." if directory is in it: a file below
// one of them can be another hard link of the file at.
func (table mountTable) namesBelow(directory string, at place) (names, mounts []string, err error) {
	top, directory, err := table.find(directory)
	if err != nil {
		return nil, nil, err
	}
	for _, mount := range append(mountTable{{place: top, path: directory}}, table...) {
		if mount.place.device != at.device {
			continue
		}
		point, below := relativeWithin(directory, mount.path)
		if !below {
			continue
		}
		mounts = append(mounts, point)
		if inside, ok := relativeWithin(mount.place.path, at.path); ok {
			names = append(names, filepath.Join(point, inside))
		}
	}
	return names, mounts, nil
}

// relativeWithin answers path relative to root, "." for root itself, when it is
// at root or below it.
func relativeWithin(root, path string) (string, bool) {
	relative, err := filepath.Rel(root, path)
	return relative, err == nil && (relative == "." || pathWithin(root, path))
}

// walkPath walks an absolute path by hand, name by name, to where the names not
// yet there would be if they were made as ordinary directories. It returns,
// open, what is there of it (O_PATH) and the names below that are not.
func walkPath(path string) (int, string, error) {
	at, err := unix.Open("/", unix.O_PATH|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, "", err
	}
	absent, err := walkNames(&at, strings.Split(path, "/"))
	if err != nil {
		_ = unix.Close(at)
		return -1, "", err
	}
	return at, filepath.Join(absent...), nil
}

// walkNames replaces what is open as at by what names lead to, as far as it is
// there, and returns the names that are not. ".." takes back the last of those,
// or else leads to the parent of the directory reached. A symbolic link is
// followed where it is met, by the path it holds, at most maxFollowedLinks of
// them (ELOOP, as the kernel).
func walkNames(at *int, names []string) (absent []string, err error) {
	for links := 0; len(names) > 0; {
		name := names[0]
		names = names[1:]
		if name == "" || name == "." {
			continue
		}
		if len(absent) > 0 {
			if name == ".." {
				absent = absent[:len(absent)-1]
			} else {
				absent = append(absent, name)
			}
			continue
		}
		next, err := unix.Openat(*at, name, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if name != ".." && (errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENOTDIR)) {
			absent = append(absent, name)
			continue
		} else if err != nil {
			return nil, err
		}
		target, link, err := linkTarget(next)
		if err != nil {
			_ = unix.Close(next)
			return nil, err
		}
		if link {
			_ = unix.Close(next)
			if links++; links > maxFollowedLinks {
				return nil, unix.ELOOP
			}
			names = append(strings.Split(target, "/"), names...)
			if !filepath.IsAbs(target) {
				continue
			}
			if next, err = unix.Open("/", unix.O_PATH|unix.O_CLOEXEC, 0); err != nil {
				return nil, err
			}
		}
		_ = unix.Close(*at)
		*at = next
	}
	return absent, nil
}

// linkTarget answers the path that the symbolic link open as fd holds; link is
// false for anything else.
func linkTarget(fd int) (target string, link bool, err error) {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFLNK {
		return "", false, err
	}
	held := make([]byte, unix.PathMax)
	n, err := unix.Readlinkat(fd, "", held)
	if err != nil {
		return "", false, err
	}
	return string(held[:n]), true, nil
}

// runtimeDirectories are the runtime directories that this Manager knows of: those
// of own that are given, and those the units give.
func runtimeDirectories(own ...string) []string {
	var directories []string
	for _, directory := range append(own, prestartDirectories...) {
		if directory != "" && !slices.Contains(directories, directory) {
			directories = append(directories, directory)
		}
	}
	return directories
}
