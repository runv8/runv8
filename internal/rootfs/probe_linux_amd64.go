//go:build linux && amd64

package rootfs

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"

	"github.com/containerd/containerd/api/types"
	"golang.org/x/sys/unix"
)

type rootView int

func (root rootView) Open(name string) (fs.File, error) {
	if name != "." && !fs.ValidPath(name) {
		return nil, fs.ErrInvalid
	}
	fd, err := unix.Openat2(int(root), name, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), name), nil
}

func (r *Reader) detectLowerdirPlus(fd int) (supported bool, err error) {
	fsFD, err := r.ops.fsopen("overlay", unix.FSOPEN_CLOEXEC)
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, r.ops.close(fsFD)) }()
	err = r.ops.fsconfig(fsFD, "lowerdir+", fmt.Sprintf("/proc/self/fd/%d", fd))
	// ENOPARAM is the kernel filesystem parser's unsupported-parameter errno.
	const kernelENOPARAM = syscall.Errno(519)
	if errors.Is(err, unix.EINVAL) || errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, kernelENOPARAM) {
		return false, nil
	}
	return err == nil, err
}

func (r *Reader) probe(ctx context.Context, runtimeDir string) (err error) {
	dir, err := os.MkdirTemp(runtimeDir, ".rootfs-probe-")
	if err != nil {
		return fmt.Errorf("rootfs probe: %w", err)
	}
	defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()
	for _, name := range []string{"top", "middle/opaque", "bottom/opaque", "bundle/rootfs"} {
		if err := os.MkdirAll(filepath.Join(dir, name), 0o700); err != nil {
			return err
		}
	}
	for name, value := range map[string]string{
		"top/top-only": "top", "top/override": "top",
		"middle/middle-only": "middle", "middle/override": "middle", "middle/opaque/middle": "middle",
		"bottom/bottom-only": "bottom", "bottom/override": "bottom", "bottom/deleted": "bottom", "bottom/opaque/bottom": "bottom",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(value), 0o600); err != nil {
			return err
		}
	}
	// A 0/0 character whiteout is the form used by CRI image layers. The
	// VFS exempts this exact form from CAP_MKNOD (namei.c vfs_mknod);
	// all other device creation remains outside the adapter contract.
	if err := r.ops.mknod(filepath.Join(dir, "middle/deleted"), unix.S_IFCHR|0o600, 0); err != nil {
		return fmt.Errorf("rootfs probe whiteout: %w", err)
	}
	if err := r.ops.setxattr(filepath.Join(dir, "middle/opaque"), "trusted.overlay.opaque", []byte("y"), 0); err != nil {
		return fmt.Errorf("rootfs probe opaque: %w", err)
	}
	lower, err := r.pin(filepath.Join(dir, "top"))
	if err != nil {
		return err
	}
	r.lowerdirPlus, err = r.detectLowerdirPlus(lower)
	err = errors.Join(err, r.ops.close(lower))
	if err != nil {
		return fmt.Errorf("rootfs probe lowerdir+: %w", err)
	}
	bundleFD, err := r.ops.open(filepath.Join(dir, "bundle"), readDirectory)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, r.ops.close(bundleFD)) }()
	options := []string{"lowerdir=" + filepath.Join(dir, "top") + ":" + filepath.Join(dir, "middle") + ":" + filepath.Join(dir, "bottom")}
	err = r.Read(ctx, bundleFD, "rootfs", []*types.Mount{{Type: "overlay", Source: "overlay", Options: options}}, func(fd int) error {
		return validateProbeView(rootView(fd))
	})
	if err != nil {
		return fmt.Errorf("rootfs probe: %w", err)
	}
	return nil
}
