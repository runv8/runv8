package settings

import (
	"encoding/json"
	"errors"
	"fmt"
)

// jsonKeyError is a refusal about one key of an object.
type jsonKeyError struct {
	key   string
	cause error
}

func (e *jsonKeyError) Error() string { return e.cause.Error() }
func (e *jsonKeyError) Unwrap() error { return e.cause }

// readJSONObject reads the object that comes next in decoder and calls field for
// each of its keys, which reads the key's value. A key written twice is refused.
// A refusal about a key is a *jsonKeyError.
func readJSONObject(decoder *json.Decoder, field func(key string) error) error {
	if err := expectJSONDelimiter(decoder, '{'); err != nil {
		return err
	}
	seen := make(map[string]bool)
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return fmt.Errorf("read key: %w", err)
		}
		key, ok := token.(string)
		if !ok {
			return errors.New("malformed key")
		}
		if seen[key] {
			return &jsonKeyError{key: key, cause: fmt.Errorf("duplicate key %q", key)}
		}
		seen[key] = true
		if err := field(key); err != nil {
			return &jsonKeyError{key: key, cause: err}
		}
	}
	return expectJSONDelimiter(decoder, '}')
}

// readVersion reads the value of "version", which is 1 in every file.
func readVersion(decoder *json.Decoder) error {
	value, err := decoder.Token()
	number, isNumber := value.(json.Number)
	if err != nil || !isNumber || number.String() != "1" {
		return errors.New("version must be integer 1")
	}
	return nil
}

func expectJSONDelimiter(decoder *json.Decoder, want json.Delim) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	if delimiter, ok := token.(json.Delim); !ok || delimiter != want {
		return fmt.Errorf("expected JSON delimiter %q", want)
	}
	return nil
}
