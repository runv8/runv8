package bundle

import (
	"fmt"
	"path"
	"strings"
)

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
