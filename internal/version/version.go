// Package version holds the product's version: one value for every binary.
package version

// make stamps these (-ldflags -X) with the values it also gives the Host: Version from its
// VERSION variable, Revision the source revision (git's full hash) and Dirty "1" when the tree
// had changes. A build that does not stamp them is "dev" with no revision.
var (
	// Version is the product's version.
	Version = "dev"
	// Revision is the source revision, or empty.
	Revision string
	// Dirty is "1" when the source tree had changes.
	Dirty string
)

// Build is the build field of every record, in the shape the Host writes too: Version, then
// the revision's first 12 hex digits and "+dirty" when the tree had changes. A version that is
// not 1 to 40 characters of A-Z a-z 0-9 . _ - gives "unknown"; a revision that is not 40 or 64
// hex digits is left out.
func Build() string {
	if !validVersion(Version) {
		return "unknown"
	}
	if !validRevision(Revision) {
		return Version
	}
	if Dirty == "1" {
		return Version + "+" + Revision[:12] + "+dirty"
	}
	return Version + "+" + Revision[:12]
}

func validVersion(value string) bool {
	if len(value) == 0 || len(value) > 40 {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

func validRevision(value string) bool {
	if len(value) != 40 && len(value) != 64 {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F') {
			return false
		}
	}
	return true
}
