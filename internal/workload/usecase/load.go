package usecase

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	"github.com/runv8/runv8/internal/workload/domain"
)

// ConfigSource reads one pinned config and decodes it into the caller's
// configuration type. The successful read supplies a release for the pin.
type ConfigSource[C, I any] struct {
	Read   func(string) (data []byte, identity I, release func(), err error)
	Decode func([]byte) (config C, containerType string, err error)
}

// ModuleSource is the borrowed root from which to read an application's files.
type ModuleSource struct {
	CheckRoot    func() error
	ReadManifest func() (domain.Manifest, error)
	ReadModule   func(relativePath string) ([]byte, error)
}

type Loaded[C, I any] struct {
	Config   C
	Identity I
	Code     []byte
	Digest   string
}

// Load validates the configuration and, when a root was supplied for an app,
// pins the module bytes and their digest.
func Load[C, I any](ctx context.Context, directory string, source ConfigSource[C, I], root *ModuleSource) (Loaded[C, I], error) {
	var loaded Loaded[C, I]
	config, identity, containerType, err := loadConfig(ctx, directory, source)
	if err != nil {
		return loaded, err
	}
	if root == nil || containerType == domain.ContainerTypeSandbox {
		return Loaded[C, I]{Config: config, Identity: identity}, nil
	}
	if err := root.CheckRoot(); err != nil {
		return loaded, err
	}
	module, err := loadModule(ctx, root)
	if err != nil {
		return loaded, err
	}
	digest := sha256.Sum256(module)
	return Loaded[C, I]{Config: config, Identity: identity, Code: bytes.Clone(module), Digest: hex.EncodeToString(digest[:])}, nil
}

func loadConfig[C, I any](ctx context.Context, directory string, source ConfigSource[C, I]) (C, I, string, error) {
	var config C
	var identity I
	if ctx == nil {
		return config, identity, "", fmt.Errorf("%w: nil context", domain.ErrInvalidBundle)
	}
	if err := ctx.Err(); err != nil {
		return config, identity, "", err
	}
	if directory == "" {
		return config, identity, "", fmt.Errorf("%w: empty bundle path", domain.ErrInvalidBundle)
	}

	data, identity, release, err := source.Read(directory)
	if err != nil {
		return config, identity, "", err
	}
	defer release()
	config, containerType, err := source.Decode(data)
	return config, identity, containerType, err
}

func loadModule(ctx context.Context, root *ModuleSource) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	manifest, err := root.ReadManifest()
	if err != nil {
		return nil, err
	}
	if err := manifest.Validate(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	entrypoint, err := manifest.RelativeEntrypoint()
	if err != nil {
		return nil, err
	}
	return root.ReadModule(entrypoint)
}
