package rootfs

import (
	"fmt"
	"io/fs"
	"slices"
)

func validateProbeView(view fs.FS) error {
	for name, want := range map[string]string{
		"top-only": "top", "middle-only": "middle", "bottom-only": "bottom",
		"override": "top", "opaque/middle": "middle",
	} {
		data, err := fs.ReadFile(view, name)
		if err != nil {
			return fmt.Errorf("overlay_view: read %s: %w", name, err)
		}
		if string(data) != want {
			return fmt.Errorf("overlay_view: %s differs", name)
		}
	}
	for name, want := range map[string][]string{
		".":      {"bottom-only", "middle-only", "opaque", "override", "top-only"},
		"opaque": {"middle"},
	} {
		entries, err := fs.ReadDir(view, name)
		if err != nil {
			return fmt.Errorf("overlay_view: list %s: %w", name, err)
		}
		var names []string
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		if !slices.Equal(names, want) {
			return fmt.Errorf("overlay_view: entries in %s differ: %v", name, names)
		}
	}
	return nil
}
