//go:build !linux || !amd64

package bundle

// Gone is "not known to be gone" where the secure walk is unavailable.
func Gone([]string, string, Identity) bool { return false }

// DirectoryGone is "not known to be gone" likewise.
func DirectoryGone([]string, string) bool { return false }
