//go:build linux && amd64

package bundle

import (
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"syscall"
	"unsafe"
)

const (
	sysOpenat2       = 437 // Linux amd64 __NR_openat2.
	resolveNoMagic   = 0x02
	resolveBeneath   = 0x08
	secureResolveSet = resolveBeneath | resolveNoMagic
)

type openHow struct {
	flags   uint64
	mode    uint64
	resolve uint64
}

func closeRootFS(rootFD int) error {
	return syscall.Close(rootFD)
}

func readRootFile(rootFD int, relativePath string, maxBytes int64) ([]byte, error) {
	if err := validateRootRelativePath(relativePath); err != nil {
		return nil, err
	}
	if maxBytes < 0 {
		return nil, fmt.Errorf("%w: negative read limit", ErrInvalidBundle)
	}

	fd, err := secureOpenAt2(rootFD, relativePath, syscall.O_RDONLY|syscall.O_NONBLOCK|syscall.O_CLOEXEC)
	if err != nil {
		return nil, mapSecurePathError(err)
	}
	file := os.NewFile(uintptr(fd), relativePath)
	defer file.Close()

	var stat syscall.Stat_t
	if err := syscall.Fstat(fd, &stat); err != nil {
		return nil, err
	}
	if stat.Mode&syscall.S_IFMT != syscall.S_IFREG {
		return nil, fmt.Errorf("%w: %s", ErrNotRegularFile, relativePath)
	}

	data, err := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, ErrFileTooLarge
	}
	return data, nil
}

func secureOpenAt2(dirFD int, name string, flags int) (int, error) {
	if name == "" {
		name = "."
	}
	pathPointer, err := syscall.BytePtrFromString(name)
	if err != nil {
		return -1, err
	}
	how := openHow{
		flags:   uint64(flags),
		resolve: secureResolveSet,
	}
	result, _, errno := syscall.Syscall6(
		sysOpenat2,
		uintptr(dirFD),
		uintptr(unsafe.Pointer(pathPointer)),
		uintptr(unsafe.Pointer(&how)),
		unsafe.Sizeof(how),
		0,
		0,
	)
	runtime.KeepAlive(pathPointer)
	runtime.KeepAlive(&how)
	if errno != 0 {
		return -1, errno
	}
	return int(result), nil
}

func mapSecurePathError(err error) error {
	if errors.Is(err, syscall.EXDEV) || errors.Is(err, syscall.ELOOP) {
		return fmt.Errorf("%w: %v", ErrPathEscape, err)
	}
	if errors.Is(err, syscall.ENOSYS) || errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.E2BIG) {
		return fmt.Errorf("%w: openat2 unavailable or incompatible: %v", ErrSecurePathUnsupported, err)
	}
	return err
}
