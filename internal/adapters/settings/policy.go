package settings

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/placement/domain"
)

const maxPolicyBytes = 64 << 10

// ErrInvalidPolicy marks every refusal of the policy file's contents.
var ErrInvalidPolicy = errors.New("invalid policy")

func parsePolicy(data []byte) (string, error) {
	// Every refusal is an invalid configuration; one about a key names it as
	// the diag option, so the start failure says which key to fix.
	refuse := func(key string, cause error) (string, error) {
		cause = fmt.Errorf("%w: %w", ErrInvalidPolicy, cause)
		if key == "" {
			return "", cause
		}
		return "", &OptionError{Option: key, Cause: cause}
	}
	// refuseKey names a key the file itself holds. A key that is not a lower-case
	// letter followed by up to 63 lower-case letters, digits or "_" (the empty key,
	// "GroupBy", "group-by", "--debug") is named "invalid".
	refuseKey := func(key string, cause error) (string, error) {
		if !diag.ValidPolicyKey(key) {
			key = "invalid"
		}
		return refuse(key, cause)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var versionOne bool
	var groupBy string
	err := readJSONObject(decoder, func(key string) error {
		switch key {
		case "version":
			if err := readVersion(decoder); err != nil {
				return err
			}
			versionOne = true
		case "group_by":
			value, err := decoder.Token()
			text, isString := value.(string)
			if err != nil || !isString {
				return errors.New("group_by must be a string")
			}
			if !domain.ValidGroupBy(text) {
				return fmt.Errorf("unknown group_by %q", text)
			}
			groupBy = text
		default:
			return fmt.Errorf("unknown key %q", key)
		}
		return nil
	})
	var atKey *jsonKeyError
	if errors.As(err, &atKey) {
		return refuseKey(atKey.key, atKey.cause)
	}
	if err != nil {
		return refuse("", err)
	}
	if !versionOne {
		return refuse("version", errors.New("version 1 is required"))
	}
	if token, err := decoder.Token(); err != io.EOF || token != nil {
		return refuse("", errors.New("trailing data after the policy"))
	}
	return groupBy, nil
}

// ReadPolicy validates the policy's size and content and returns its group_by value.
func ReadPolicy(r io.Reader) (string, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxPolicyBytes+1))
	if err != nil {
		return "", fmt.Errorf("read policy: %w", err)
	}
	if len(data) > maxPolicyBytes {
		return "", fmt.Errorf("%w: policy exceeds 64 KiB", ErrInvalidPolicy)
	}
	policy, err := parsePolicy(data)
	if err != nil {
		return "", fmt.Errorf("parse policy: %w", err)
	}
	return policy, nil
}
