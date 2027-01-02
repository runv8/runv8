package manager

import (
	"errors"
	"os"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"golang.org/x/sys/unix"
)

// Called only for the reserved task.sock in a pinned private directory,
// after ALL possible task service writers have confirmed inactive resources. A socket
// bound before chmod/pin can still have owner execute bits.
func unlinkUnpinnedTaskServiceTaskSocket(parent int, files fsguard.Operations) error {
	var st unix.Stat_t
	if err := files.Fstatat(parent, "task.sock", &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil
		}
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFSOCK || st.Uid != uint32(os.Geteuid()) {
		return ErrUncertainCleanup
	}
	return files.Unlinkat(parent, "task.sock", 0)
}
