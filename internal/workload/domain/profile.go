package domain

import (
	"errors"
	"fmt"
	"strings"
)

var (
	ErrInvalidIdentifier     = errors.New("invalid runtime identifier")
	ErrUnsupportedStopSignal = errors.New("unsupported stop signal")
)

// Environment converts a process environment to the app's names and values.
func Environment(entries []string) (map[string]string, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	env := make(map[string]string, len(entries))
	for _, entry := range entries {
		name, value, found := strings.Cut(entry, "=")
		if !found || name == "" || strings.ContainsRune(entry, 0) {
			return env, fmt.Errorf("%w: invalid process environment", ErrInvalidBundle)
		}
		env[name] = value
	}
	return env, nil
}

func ValidateStopSignal(imageSignal string, hasImageSignal bool, runtimeSignal string, hasRuntimeSignal bool) error {
	stopSignal := "SIGTERM"
	if hasImageSignal && hasRuntimeSignal && imageSignal != runtimeSignal {
		return fmt.Errorf("%w: conflicting stop signal annotations", ErrUnsupportedStopSignal)
	}
	if hasImageSignal {
		stopSignal = imageSignal
	} else if hasRuntimeSignal {
		stopSignal = runtimeSignal
	}
	switch stopSignal {
	case "SIGTERM", "15", "SIGKILL", "9":
		return nil
	default:
		return fmt.Errorf("%w: %q", ErrUnsupportedStopSignal, stopSignal)
	}
}

func ValidImageDigest(digest string) bool {
	const prefix = "sha256:"
	if len(digest) != len(prefix)+64 || digest[:len(prefix)] != prefix {
		return false
	}
	for i := len(prefix); i < len(digest); i++ {
		c := digest[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// ValidateID checks the ASCII identifier format used for task and sandbox IDs.
func ValidateID(id string) error {
	if len(id) < 1 || len(id) > 128 {
		return ErrInvalidIdentifier
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			continue
		}
		return ErrInvalidIdentifier
	}
	return nil
}
