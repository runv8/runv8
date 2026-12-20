//go:build linux && amd64

package rootfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/containerd/containerd/api/types"
	"golang.org/x/sys/unix"
)

const pathDirectory = unix.O_PATH | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC
const readDirectory = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC
const detachedAttrs = unix.MOUNT_ATTR_RDONLY | unix.MOUNT_ATTR_NOSUID | unix.MOUNT_ATTR_NODEV | unix.MOUNT_ATTR_NOEXEC

type rootPin struct {
	path string
	fd   int
}

// Reader owns the trusted source root FDs and the result of the kernel probe.
// Read borrows the bundle FD and owns every descriptor acquired for the read.
type Reader struct {
	mu           sync.RWMutex
	roots        []rootPin
	ops          kernelOps
	lowerdirPlus bool
	closed       bool
}

// New pins the configured roots and temporarily pins runtimeDir to prove the
// detached overlay view on this kernel before returning.
func New(ctx context.Context, runtimeDir string, roots []string) (*Reader, error) {
	return newReader(ctx, runtimeDir, roots, linuxOps{})
}

func newReader(ctx context.Context, runtimeDir string, roots []string, ops kernelOps) (*Reader, error) {
	if ctx == nil || ops == nil {
		return nil, errors.New("rootfs context or filesystem is missing")
	}
	r := &Reader{ops: ops}
	seen := make(map[string]bool)
	probeOnly := false
	for i, name := range append(append([]string{}, roots...), runtimeDir) {
		if err := ctx.Err(); err != nil {
			return nil, errors.Join(err, r.Close())
		}
		if !cleanAbsolute(name) {
			return nil, errors.Join(fmt.Errorf("rootfs root %q refused", name), r.Close())
		}
		if seen[name] {
			continue
		}
		probeOnly = i == len(roots)
		seen[name] = true
		fd, err := r.openRoot(name)
		if err != nil {
			return nil, errors.Join(fmt.Errorf("rootfs root %s refused: %w", name, err), r.Close())
		}
		r.roots = append(r.roots, rootPin{name, fd})
	}
	if err := r.probe(ctx, runtimeDir); err != nil {
		return nil, errors.Join(err, r.Close())
	}
	if probeOnly {
		last := len(r.roots) - 1
		fd := r.roots[last].fd
		r.roots = r.roots[:last]
		if err := r.ops.close(fd); err != nil {
			return nil, errors.Join(err, ctx.Err(), r.Close())
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, r.Close())
	}
	return r, nil
}

func (r *Reader) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	var err error
	for _, root := range r.roots {
		err = errors.Join(err, r.ops.close(root.fd))
	}
	r.roots = nil
	return err
}

func (r *Reader) trusted(fd int) error {
	var st unix.Stat_t
	if err := r.ops.fstat(fd, &st); err != nil {
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Uid != uint32(os.Geteuid()) || st.Mode&0o022 != 0 {
		return errors.New("rootfs directory owner, mode or type refused")
	}
	return nil
}

// Ancestors of a configured root are walked without following symlinks. The
// root itself, and every descendant source directory, must pass trusted().
func (r *Reader) openRoot(name string) (int, error) {
	fd, err := r.ops.open("/", pathDirectory)
	if err != nil {
		return -1, err
	}
	for _, component := range strings.Split(strings.TrimPrefix(name, "/"), "/") {
		if component == "" {
			continue
		}
		next, err := r.ops.openat(fd, component, pathDirectory)
		closeErr := r.ops.close(fd)
		if err != nil || closeErr != nil {
			if next >= 0 {
				closeErr = errors.Join(closeErr, r.ops.close(next))
			}
			return -1, errors.Join(err, closeErr)
		}
		fd = next
	}
	if err := r.trusted(fd); err != nil {
		return -1, errors.Join(err, r.ops.close(fd))
	}
	return fd, nil
}

func (r *Reader) walk(parent int, relative string) (int, error) {
	fd, err := r.ops.openat(parent, ".", pathDirectory)
	if err != nil {
		return -1, err
	}
	if err := r.trusted(fd); err != nil {
		return -1, errors.Join(err, r.ops.close(fd))
	}
	if relative == "." {
		return fd, nil
	}
	for _, component := range strings.Split(relative, "/") {
		next, err := r.ops.openat(fd, component, pathDirectory)
		closeErr := r.ops.close(fd)
		if err != nil || closeErr != nil {
			if next >= 0 {
				closeErr = errors.Join(closeErr, r.ops.close(next))
			}
			return -1, errors.Join(err, closeErr)
		}
		fd = next
		if err := r.trusted(fd); err != nil {
			return -1, errors.Join(err, r.ops.close(fd))
		}
	}
	return fd, nil
}

func (r *Reader) pin(name string) (int, error) {
	// Prefer the most specific configured root. No checked pathname is used
	// again after this FD walk returns.
	var chosen *rootPin
	for i := range r.roots {
		root := &r.roots[i]
		if belowRoot(name, []string{root.path}) && (chosen == nil || len(root.path) > len(chosen.path)) {
			chosen = root
		}
	}
	if chosen == nil {
		return -1, errors.New("rootfs source outside trusted roots refused")
	}
	relative, err := filepath.Rel(chosen.path, name)
	if err != nil {
		return -1, err
	}
	return r.walk(chosen.fd, relative)
}

func (r *Reader) empty(fd int) error {
	readFD, err := r.ops.openat(fd, ".", readDirectory)
	if err != nil {
		return err
	}
	dir := os.NewFile(uintptr(readFD), "rootfs directory")
	entries, readErr := dir.ReadDir(1)
	closeErr := dir.Close()
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return errors.Join(readErr, closeErr)
	}
	if len(entries) != 0 {
		return errors.Join(errors.New("rootfs directory is not empty"), closeErr)
	}
	return closeErr
}

// Read selects the defined CRI-O/mount branch, pins its sources, reads through
// a read-only root FD, then closes that FD before returning on every path.
func (r *Reader) Read(ctx context.Context, bundleFD int, target string, mounts []*types.Mount, load func(int) error) (err error) {
	if ctx == nil || r == nil || load == nil {
		return errors.New("rootfs reader or context is missing")
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return errors.New("rootfs reader is closed")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var roots []string
	for _, root := range r.roots {
		roots = append(roots, root.path)
	}
	plan, err := parseInput(target, mounts, roots)
	if err != nil {
		return err
	}
	if len(mounts) != 0 {
		fd, err := r.walk(bundleFD, target)
		if err != nil {
			return fmt.Errorf("rootfs target refused: %w", err)
		}
		err = errors.Join(r.empty(fd), r.ops.close(fd))
		if err != nil {
			return fmt.Errorf("rootfs target refused: %w", err)
		}
	}
	var pins []int
	defer func() {
		for _, fd := range pins {
			err = errors.Join(err, r.ops.close(fd))
		}
	}()
	pin := func(name string) (int, error) {
		if err := ctx.Err(); err != nil {
			return -1, err
		}
		fd, err := r.pin(name)
		if err == nil {
			pins = append(pins, fd)
		}
		return fd, err
	}
	if plan.upper != "" {
		fd, err := pin(plan.upper)
		if err != nil {
			return err
		}
		if err := r.empty(fd); err != nil {
			return fmt.Errorf("rootfs upperdir refused: %w", err)
		}
	}
	var rootFD int
	if plan.direct != "" {
		fd, pinErr := pin(plan.direct)
		if pinErr != nil {
			return pinErr
		}
		rootFD, err = r.ops.openat(fd, ".", readDirectory)
	} else {
		var lowers []int
		for _, name := range plan.lowers {
			fd, err := pin(name)
			if err != nil {
				return err
			}
			lowers = append(lowers, fd)
		}
		if len(lowers) == 1 {
			rootFD, err = r.ops.openat(lowers[0], ".", readDirectory)
		} else {
			rootFD, err = r.mountLowers(ctx, lowers)
		}
	}
	if err != nil {
		return fmt.Errorf("rootfs read root refused: %w", err)
	}
	defer func() { err = errors.Join(err, r.ops.close(rootFD)) }()
	if err := ctx.Err(); err != nil {
		return err
	}
	return load(rootFD)
}

func (r *Reader) mountLowers(ctx context.Context, lowers []int) (rootFD int, err error) {
	var paths []string
	for _, fd := range lowers {
		paths = append(paths, fmt.Sprintf("/proc/self/fd/%d", fd))
	}
	value := strings.Join(paths, ":")
	if !r.lowerdirPlus && len(value) > 255 {
		return -1, fmt.Errorf("rootfs lowerdir for %d layers refused: value exceeds 255 bytes", len(lowers))
	}
	fsFD, err := r.ops.fsopen("overlay", unix.FSOPEN_CLOEXEC)
	if err != nil {
		return -1, err
	}
	defer func() {
		err = errors.Join(err, r.ops.close(fsFD))
		if err != nil && rootFD >= 0 {
			err = errors.Join(err, r.ops.close(rootFD))
			rootFD = -1
		}
	}()
	if r.lowerdirPlus {
		for _, name := range paths {
			if err := ctx.Err(); err != nil {
				return -1, err
			}
			if err := r.ops.fsconfig(fsFD, "lowerdir+", name); err != nil {
				return -1, err
			}
		}
	} else if err := r.ops.fsconfig(fsFD, "lowerdir", value); err != nil {
		return -1, err
	}
	if err := r.ops.fscreate(fsFD); err != nil {
		return -1, err
	}
	rootFD, err = r.ops.fsmount(fsFD, unix.FSMOUNT_CLOEXEC, detachedAttrs)
	if err != nil {
		return -1, err
	}
	return rootFD, nil
}
