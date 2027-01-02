package domain

import (
	"errors"
	"fmt"
	"path"
	"strings"
)

const (
	EngineAPI              = "runv8-json-v1"
	ContainerTypeSandbox   = "sandbox"
	ContainerTypeContainer = "container"
)

var (
	ErrInvalidBundle              = errors.New("invalid OCI bundle")
	ErrInvalidManifest            = errors.New("invalid runv8 manifest")
	ErrUnsupportedManifestAPI     = errors.New("unsupported runv8 manifest engine API")
	ErrUnsupportedManifestVersion = errors.New("unsupported runv8 manifest format version")
	ErrPathEscape                 = errors.New("bundle path escapes its root")
)

// Manifest identifies the single module supported by the workload.
type Manifest struct {
	FormatVersion int
	Entrypoint    string
	EngineAPI     string
}

func (m Manifest) Validate() error {
	if m.FormatVersion != 1 {
		return ErrUnsupportedManifestVersion
	}
	if m.EngineAPI != EngineAPI {
		return ErrUnsupportedManifestAPI
	}
	_, err := m.RelativeEntrypoint()
	return err
}

func (m Manifest) RelativeEntrypoint() (string, error) {
	entrypoint := m.Entrypoint
	if entrypoint == "" || strings.IndexByte(entrypoint, 0) >= 0 {
		return "", fmt.Errorf("%w: empty or invalid entrypoint", ErrInvalidManifest)
	}
	for _, component := range strings.Split(entrypoint, "/") {
		if component == ".." {
			return "", ErrPathEscape
		}
	}
	if !path.IsAbs(entrypoint) || path.Clean(entrypoint) != entrypoint {
		return "", fmt.Errorf("%w: entrypoint must be a clean absolute path", ErrInvalidManifest)
	}
	if entrypoint != "/runv8/module.js" {
		return "", fmt.Errorf("%w: unsupported entrypoint", ErrInvalidManifest)
	}
	return strings.TrimPrefix(entrypoint, "/"), nil
}
