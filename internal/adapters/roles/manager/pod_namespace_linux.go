package manager

import (
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

type podNamespaceIdentity struct {
	device uint64
	inode  uint64
}

// openPodNetworkNamespace keeps the namespace named by the trusted sandbox
// bundle alive. The descriptor must identify an actual network namespace.
func openPodNetworkNamespace(path string) (*os.File, podNamespaceIdentity, error) {
	if path == "" {
		return nil, podNamespaceIdentity{}, fmt.Errorf("%w: Pod network namespace is required", ErrFailedPrecondition)
	}
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, podNamespaceIdentity{}, ErrFailedPrecondition
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, podNamespaceIdentity{}, fmt.Errorf("open Pod network namespace: %w", err)
	}
	var stat unix.Stat_t
	if err := unix.Fstat(int(file.Fd()), &stat); err != nil {
		file.Close()
		return nil, podNamespaceIdentity{}, err
	}
	kind, err := unix.IoctlRetInt(int(file.Fd()), unix.NS_GET_NSTYPE)
	if err != nil || kind != unix.CLONE_NEWNET {
		file.Close()
		return nil, podNamespaceIdentity{}, ErrFailedPrecondition
	}
	return file, podNamespaceIdentity{device: uint64(stat.Dev), inode: stat.Ino}, nil
}

func duplicatePodNetworkNamespace(file *os.File) (*os.File, error) {
	if file == nil {
		return nil, ErrFailedPrecondition
	}
	fd, err := unix.FcntlInt(file.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), "pod-network-namespace"), nil
}
