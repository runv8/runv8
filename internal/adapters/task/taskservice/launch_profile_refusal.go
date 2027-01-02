package taskservice

import bundle "github.com/runv8/runv8/internal/adapters/oci"

// StartupProfileRefusalField extracts structural metadata from a local typed
// refusal. It does not parse remote messages or return the surrounding error,
// filesystem path or resource value. Config member and map-key names are public
// field metadata under the profile-refusal contract, not configuration values.
// The diagnostic encoder separately bounds and validates the public path.
func StartupProfileRefusalField(err error) (string, bool) {
	return bundle.RefusedField(err)
}
