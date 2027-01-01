package settings

import (
	"path/filepath"
	"strings"
)

// ValidPath reports whether path is absolute, clean and usable by a syscall.
func ValidPath(path string) bool {
	return filepath.IsAbs(path) && filepath.Clean(path) == path && strings.IndexByte(path, 0) < 0
}

// PathWithin reports whether path is a strict descendant of root.
func PathWithin(root, path string) bool {
	relative, err := filepath.Rel(root, path)
	return err == nil && relative != "." && relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator))
}
