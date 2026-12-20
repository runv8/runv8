package api

import (
	"errors"
	"fmt"
)

// ErrInvalidRequest is the validators' error; its message text is not part
// of the contract.
var ErrInvalidRequest = errors.New("invalid protocol request")

// Validate requires non-empty identifiers of at most 128 bytes of
// [A-Za-z0-9_-] and a non-zero create sequence.
func (g Generation) Validate() error {
	if !validIdentifier(g.BootID) || !validIdentifier(g.OwnerSession) || g.CreateSequence == 0 {
		return fmt.Errorf("%w: invalid generation", ErrInvalidRequest)
	}
	return nil
}

// Validate checks the task ID and the generation.
func (k TaskKey) Validate() error {
	if !validIdentifier(k.TaskID) {
		return fmt.Errorf("%w: invalid task_id", ErrInvalidRequest)
	}
	return k.Generation.Validate()
}

func validIdentifier(value string) bool {
	if len(value) < 1 || len(value) > 128 {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-') {
			return false
		}
	}
	return true
}
