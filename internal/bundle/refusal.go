package bundle

import "errors"

// RefuseField keeps the rejected OCI field separate from any
// internal context wrapped around the error. It grants no new capability.
func RefuseField(field string) error { return fieldRefusal{field: field} }

type fieldRefusal struct{ field string }

func (e fieldRefusal) Error() string {
	return ErrUnsupportedProfile.Error() + ": " + e.field + " refused"
}
func (e fieldRefusal) Unwrap() error { return ErrUnsupportedProfile }

// RefusedField extracts a validated field refusal through wrapping.
func RefusedField(err error) (string, bool) {
	var refusal fieldRefusal
	if !errors.As(err, &refusal) {
		return "", false
	}
	return refusal.field, true
}
