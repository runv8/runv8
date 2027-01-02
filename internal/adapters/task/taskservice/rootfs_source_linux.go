package taskservice

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/containerd/containerd/api/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/runv8/runv8/internal/adapters/linux/rootfs"
	bundle "github.com/runv8/runv8/internal/adapters/oci"
)

type rootfsSourceReader interface {
	Read(context.Context, int, string, []*types.Mount, func(int) error) error
	Close() error
}

func (s *Service) initRootfs() {
	// The Manager records this exclusive scratch parent before starting us.
	// rootfsRoots keeps the global runtime root in the source allow-list.
	roots := s.rootfsRoots
	probeParent := filepath.Join(s.socketRuntimeDir, "task-services", s.sandboxID, "rootfs-probe")
	s.rootfsReader, s.rootfsErr = rootfs.New(s.ctx, probeParent, roots)
}

func (s *Service) closeRootfs() error {
	if s.rootfsReader == nil {
		return nil
	}
	return s.rootfsReader.Close()
}

// The bundle stays pinned through Create. Every container's module is copied
// through a source FD; sandbox config never reads or mounts its rootfs.
func (s *Service) loadTaskBundle(ctx context.Context, directory string, mounts []*types.Mount) (bundle.Bundle, *os.File, bundleDirectoryIdentity, error) {
	return loadPinnedBundleFD(ctx, directory, func(ctx context.Context, bundleFD int) (bundle.Bundle, error) {
		pinned := fmt.Sprintf("/proc/self/fd/%d", bundleFD)
		loadConfig, loadRoot := bundle.LoadConfig, bundle.LoadRoot
		if s.dedicated {
			loadConfig, loadRoot = bundle.LoadDedicatedConfig, bundle.LoadDedicatedRoot
		}
		config, err := loadConfig(ctx, pinned)
		if err != nil || config.ContainerType == bundle.ContainerTypeSandbox {
			return config, err
		}
		if s.rootfsReader == nil {
			return bundle.Bundle{}, status.Error(codes.FailedPrecondition, "rootfs reader is not initialized")
		}
		var loaded bundle.Bundle
		var moduleErr error
		err = s.rootfsReader.Read(ctx, bundleFD, config.RootPath, mounts, func(rootFD int) error {
			loaded, moduleErr = loadRoot(ctx, pinned, rootFD)
			return moduleErr
		})
		if err != nil {
			if moduleErr != nil {
				return bundle.Bundle{}, err
			}
			return bundle.Bundle{}, status.Errorf(codes.FailedPrecondition, "read task rootfs: %v", err)
		}
		if loaded.RootPath != config.RootPath || loaded.ContainerType != config.ContainerType {
			return bundle.Bundle{}, errors.New("bundle root configuration changed during read")
		}
		return loaded, nil
	})
}
