package taskservice

import (
	"context"
	"os"
	"path/filepath"

	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/records/placement"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"golang.org/x/sys/unix"
)

// publicationHold is the hold on the sandbox's publication lock, a descriptor
// that release closes; it holds nothing when the Service publishes nowhere.
type publicationHold struct{ file *os.File }

func (h publicationHold) release() {
	if h.file != nil {
		_ = h.file.Close()
	}
}

func (s *Service) acquirePublication(ctx context.Context) (publicationHold, error) {
	if s.publicationRoot == "" {
		return publicationHold{}, nil
	}
	lock, err := placement.AcquireSandboxPublicationLock(ctx, filepath.Join(s.publicationRoot, "assignments"), s.publicationRoot, s.sandboxID)
	if err != nil {
		return publicationHold{}, err
	}
	return publicationHold{file: lock}, nil
}

// Ordinary stat/unlink dependency. The caller's Manager authorization and
// the real private-directory FD walk are checked before these operations.
type socketFileOperations interface {
	Fstatat(int, string, *unix.Stat_t, int) error
	Unlinkat(int, string, int) error
}
type realSocketFiles struct{}

func (realSocketFiles) Fstatat(fd int, name string, stat *unix.Stat_t, flags int) error {
	return unix.Fstatat(fd, name, stat, flags)
}
func (realSocketFiles) Unlinkat(fd int, name string, flags int) error {
	return unix.Unlinkat(fd, name, flags)
}
func socketOperations(files socketFileOperations) socketFileOperations {
	if files == nil {
		return realSocketFiles{}
	}
	return files
}

func (s *Service) removeSocketIfSame(path string, expected socketIdentity) error {
	ctx, cancel := context.WithTimeout(context.Background(), cleanupContextBudget)
	defer cancel()
	hold, err := s.acquirePublication(ctx)
	if err != nil {
		return err
	}
	defer hold.release()
	_, err = removeSocketIfSameWithFiles(s.socketRuntimeDir, path, expected, socketOperations(s.socketFiles))
	return err
}

func (s *Service) unlinkRetiringSocket(record api.TaskServiceSocketRecord) error {
	pin := socketIdentity{device: record.Device, inode: record.Inode}
	removed, err := removeSocketIfSameWithFiles(s.socketRuntimeDir, record.Address, pin, socketOperations(s.socketFiles))
	if removed && s.diag != nil {
		id := record.Identity
		r := diag.New(diag.LevelInfo, diag.EventSocketRetired)
		r.Op, r.Result = "retire", diag.ResultOK
		r.Set(diag.IDSandbox, id.SubjectID).
			Str(diag.FieldRole, string(id.Role)).Str(diag.FieldSource, "task_service").Str(diag.FieldResource, "task_service_socket")
		s.diag.Emit(r)
	}
	return err
}
