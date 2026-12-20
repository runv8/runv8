// Package rootfs pins trusted image sources and reads a root directory without
// attaching a mount to a namespace. It has no runtime lifecycle responsibilities.
package rootfs

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/containerd/containerd/api/types"
)

type input struct {
	direct string
	lowers []string
	upper  string
}

func cleanAbsolute(name string) bool {
	return name != "" && filepath.IsAbs(name) && filepath.Clean(name) == name && !strings.ContainsAny(name, "\x00,:\\")
}

func belowRoot(name string, roots []string) bool {
	if !cleanAbsolute(name) {
		return false
	}
	for _, root := range roots {
		if !cleanAbsolute(root) {
			continue
		}
		rel, err := filepath.Rel(root, name)
		if err == nil && rel != ".." && !strings.HasPrefix(rel, "../") {
			return true
		}
	}
	return false
}

func parseInput(target string, mounts []*types.Mount, roots []string) (input, error) {
	refuse := func(item string) (input, error) { return input{}, fmt.Errorf("rootfs %s refused", item) }
	if len(mounts) == 0 {
		if !belowRoot(target, roots) {
			return refuse("root.path")
		}
		return input{direct: target}, nil
	}
	if len(mounts) != 1 || mounts[0] == nil {
		return refuse("mount count")
	}
	if target == "" || filepath.IsAbs(target) || filepath.Clean(target) != target || target == "." || target == ".." || strings.HasPrefix(target, "../") || strings.IndexByte(target, 0) >= 0 {
		return refuse("root.path")
	}
	m := mounts[0]
	var result input
	switch m.Type {
	case "bind":
		if !belowRoot(m.Source, roots) {
			return refuse("bind source")
		}
		for _, option := range m.Options {
			switch option {
			case "bind", "rbind", "ro", "rw":
			default:
				return refuse("option " + option)
			}
		}
		return input{direct: m.Source}, nil
	case "overlay":
		if m.Source != "" && m.Source != "overlay" {
			return refuse("overlay source")
		}
		seen := make(map[string]bool)
		for _, option := range m.Options {
			if option == "ro" || option == "rw" || option == "index=off" {
				continue
			}
			key, value, found := strings.Cut(option, "=")
			if !found || seen[key] {
				return refuse("option " + key)
			}
			seen[key] = true
			switch key {
			case "lowerdir":
				result.lowers = strings.Split(value, ":")
				for _, source := range result.lowers {
					if !belowRoot(source, roots) {
						return refuse("lowerdir")
					}
				}
			case "context":
				// A pinned containerd passes its target mount label. It has
				// no effect on our private detached module read.
				if len(value) < 3 || value[0] != '"' || value[len(value)-1] != '"' || strings.ContainsAny(value[1:len(value)-1], "\"\\\x00\r\n") {
					return refuse("context")
				}
			case "upperdir", "workdir":
				if !belowRoot(value, roots) {
					return refuse(key)
				}
				if key == "upperdir" {
					result.upper = value
				}
			default:
				return refuse("option " + key)
			}
		}
		if len(result.lowers) == 0 {
			return refuse("lowerdir")
		}
		return result, nil
	default:
		return input{}, errors.New("rootfs mount type " + m.Type + " refused")
	}
}
