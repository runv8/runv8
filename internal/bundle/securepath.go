package bundle

import (
	"fmt"
	"path"
	"strings"
)

func validateEntryPoint(entrypoint string) (string, error) {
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

func validateRootPath(rootPath string) error {
	if rootPath == "" || strings.IndexByte(rootPath, 0) >= 0 {
		return fmt.Errorf("%w: empty or invalid root path", ErrInvalidBundle)
	}
	for _, component := range strings.Split(rootPath, "/") {
		if component == ".." {
			return ErrPathEscape
		}
	}
	if path.Clean(rootPath) != rootPath {
		return fmt.Errorf("%w: root path is not clean", ErrInvalidBundle)
	}
	return nil
}

func validateRootRelativePath(relativePath string) error {
	if relativePath == "" || strings.IndexByte(relativePath, 0) >= 0 || path.IsAbs(relativePath) {
		return ErrPathEscape
	}
	for _, component := range strings.Split(relativePath, "/") {
		if component == ".." {
			return ErrPathEscape
		}
	}
	if path.Clean(relativePath) != relativePath || relativePath == "." {
		return ErrPathEscape
	}
	return nil
}
