package fsguard

import (
	"fmt"

	"golang.org/x/sys/unix"
)

// CheckKernelDataFile verifies the descriptor before reading a known procfs
// or cgroup control file. A metadata error gives no evidence of disappearance.
func CheckKernelDataFile(fd int, filesystem int64) error {
	var stat unix.Stat_t
	if err := unix.Fstat(fd, &stat); err != nil {
		return fmt.Errorf("stat kernel data file: %v", err)
	}
	if stat.Mode&unix.S_IFMT != unix.S_IFREG {
		return fmt.Errorf("kernel data file is not a regular file")
	}
	var fs unix.Statfs_t
	if err := unix.Fstatfs(fd, &fs); err != nil {
		return fmt.Errorf("stat kernel data filesystem: %v", err)
	}
	if int64(fs.Type) != filesystem {
		return fmt.Errorf("kernel data file is on an unexpected filesystem")
	}
	return nil
}
