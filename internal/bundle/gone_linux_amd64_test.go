//go:build linux && amd64

package bundle

import (
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func goneIdentity(t *testing.T, dir string) Identity {
	t.Helper()
	fd, err := unix.Open(dir, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)
	directory, err := FileIdentityAt(fd, "", unix.AT_EMPTY_PATH)
	if err != nil {
		t.Skipf("no file identity here: %v", err)
	}
	config, err := FileIdentityAt(fd, "config.json", unix.AT_SYMLINK_NOFOLLOW)
	if err != nil {
		t.Fatal(err)
	}
	return Identity{Directory: directory, Config: config}
}

func TestGone(t *testing.T) {
	root := t.TempDir()
	newBundle := func(name string) (string, Identity) {
		dir := filepath.Join(root, name)
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
		return dir, goneIdentity(t, dir)
	}
	for _, test := range []struct {
		name string
		do   func() (roots []string, dir string, identity Identity)
		want bool
	}{
		{"present", func() ([]string, string, Identity) {
			dir, id := newBundle("present")
			return []string{root}, dir, id
		}, false},
		{"directory removed", func() ([]string, string, Identity) {
			dir, id := newBundle("removed")
			os.RemoveAll(dir)
			return []string{root}, dir, id
		}, true},
		{"config removed", func() ([]string, string, Identity) {
			dir, id := newBundle("no-config")
			os.Remove(filepath.Join(dir, "config.json"))
			return []string{root}, dir, id
		}, true},
		{"config replaced", func() ([]string, string, Identity) {
			dir, id := newBundle("new-config")
			os.Remove(filepath.Join(dir, "config.json"))
			os.WriteFile(filepath.Join(dir, "config.json"), []byte("{}"), 0o600)
			return []string{root}, dir, id
		}, true},
		{"directory replaced", func() ([]string, string, Identity) {
			dir, id := newBundle("new-dir")
			os.RemoveAll(dir)
			os.Mkdir(dir, 0o700)
			os.WriteFile(filepath.Join(dir, "config.json"), []byte("{}"), 0o600)
			return []string{root}, dir, id
		}, true},
		{"outside every root", func() ([]string, string, Identity) {
			dir, id := newBundle("outside")
			os.RemoveAll(dir)
			return []string{filepath.Join(root, "other")}, dir, id
		}, false},
		{"the root itself", func() ([]string, string, Identity) {
			return []string{root}, root, Identity{}
		}, false},
		{"root does not open", func() ([]string, string, Identity) {
			missing := filepath.Join(root, "no-root")
			return []string{missing}, filepath.Join(missing, "b"), Identity{}
		}, false},
		{"a symbolic link on the way", func() ([]string, string, Identity) {
			real := filepath.Join(root, "real")
			os.Mkdir(real, 0o700)
			os.Symlink(real, filepath.Join(root, "link"))
			_, id := newBundle("via-link")
			return []string{root}, filepath.Join(root, "link", "via-link"), id
		}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			roots, dir, identity := test.do()
			if got := Gone(roots, dir, identity); got != test.want {
				t.Fatalf("Gone = %v, want %v", got, test.want)
			}
		})
	}
}
