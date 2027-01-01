package settings

// OptionError names the setting whose value was refused.
type OptionError struct {
	Option string
	Cause  error
}

func (e *OptionError) Error() string { return e.Cause.Error() }
func (e *OptionError) Unwrap() error { return e.Cause }
