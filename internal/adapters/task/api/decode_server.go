package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"unicode/utf8"
)

// DecodeServerMessage decodes and validates a request frame body: UTF-8, JSON,
// recursive duplicate keys, envelope shape and field set, version and the
// request's rules. Server side; any failure closes the connection.
func DecodeServerMessage(body []byte) (Message, error) {
	if !utf8.Valid(body) || !json.Valid(body) || rejectDuplicateRPCKeys(body) != nil {
		return Message{}, ErrProtocol
	}
	var message Message
	if err := validateRPCJSONDestination(body, &message); err != nil {
		return Message{}, fmt.Errorf("validate manager RPC envelope shape: %w", ErrProtocol)
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&message); err != nil {
		return Message{}, fmt.Errorf("decode manager RPC envelope: %w", ErrProtocol)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return Message{}, ErrProtocol
	}
	if validateRPCEnvelopeFieldSet(body, message.Kind) != nil {
		return Message{}, ErrProtocol
	}
	if message.Kind != MessageRequest || validateRPCMessage(message) != nil {
		return Message{}, ErrProtocol
	}
	return message, nil
}

// DecodeServerPayload decodes a request payload into destination with the
// server's strict shape rules. Server side; a failure becomes an error
// response.
func DecodeServerPayload(raw json.RawMessage, destination any) error {
	trimmed := strings.TrimSpace(string(raw))
	encoded := []byte(trimmed)
	if len(encoded) == 0 || encoded[0] != '{' || !json.Valid(encoded) || rejectDuplicateRPCKeys(encoded) != nil ||
		validateRPCJSONDestination(encoded, destination) != nil {
		return ErrProtocol
	}
	decoder := json.NewDecoder(strings.NewReader(trimmed))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(destination); err != nil {
		return ErrProtocol
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return ErrProtocol
	}
	return nil
}

func validateRPCMessage(message Message) error {
	if message.Version != ProtocolVersion || !ValidID(message.RequestID) {
		return ErrProtocol
	}
	noMethod := message.Method == ""
	noPayload := len(message.Payload) == 0
	noResult := len(message.Result) == 0
	noError := message.Error == nil
	switch message.Kind {
	case MessageRequest:
		if noMethod || noPayload || !noResult || !noError {
			return ErrProtocol
		}
		if rpcJSONIsNull(message.Payload) || !jsonObjectOrValue(message.Payload) {
			return ErrProtocol
		}
	case MessageResponse:
		if !noMethod || !noPayload || (noResult == noError) {
			return ErrProtocol
		}
	default:
		return ErrProtocol
	}
	return nil
}

func rejectDuplicateRPCKeys(body []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	if err := scanRPCJSONValue(decoder); err != nil {
		return err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return ErrProtocol
	}
	return nil
}

func scanRPCJSONValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delimiter, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	switch delimiter {
	case '{':
		seen := make(map[string]struct{})
		for decoder.More() {
			keyToken, err := decoder.Token()
			if err != nil {
				return err
			}
			key, ok := keyToken.(string)
			if !ok {
				return ErrProtocol
			}
			if _, exists := seen[key]; exists {
				return ErrProtocol
			}
			seen[key] = struct{}{}
			if err := scanRPCJSONValue(decoder); err != nil {
				return err
			}
		}
		closing, err := decoder.Token()
		if err != nil || closing != json.Delim('}') {
			return ErrProtocol
		}
	case '[':
		for decoder.More() {
			if err := scanRPCJSONValue(decoder); err != nil {
				return err
			}
		}
		closing, err := decoder.Token()
		if err != nil || closing != json.Delim(']') {
			return ErrProtocol
		}
	default:
		return ErrProtocol
	}
	return nil
}

func jsonObjectOrValue(value json.RawMessage) bool {
	trimmed := bytes.TrimSpace(value)
	return len(trimmed) > 0 && json.Valid(trimmed)
}

func rpcJSONIsNull(value json.RawMessage) bool {
	return bytes.Equal(bytes.TrimSpace(value), []byte("null"))
}

var rpcRawMessageType = reflect.TypeOf(json.RawMessage{})

type rpcJSONField struct {
	typeOf   reflect.Type
	required bool
}

func validateRPCJSONDestination(raw []byte, destination any) error {
	destinationType := reflect.TypeOf(destination)
	if destinationType == nil || destinationType.Kind() != reflect.Pointer {
		return errors.New("JSON destination must be a pointer")
	}
	return validateRPCJSONShape(raw, destinationType.Elem())
}

func validateRPCEnvelopeFieldSet(raw []byte, kind MessageKind) error {
	var members map[string]json.RawMessage
	if err := json.Unmarshal(raw, &members); err != nil {
		return err
	}
	var allowed map[string]struct{}
	switch kind {
	case MessageRequest:
		allowed = rpcEnvelopeFields("version", "kind", "request_id", "method", "payload")
	case MessageResponse:
		allowed = rpcEnvelopeFields("version", "kind", "request_id", "result", "error")
	default:
		return errors.New("unknown RPC message kind")
	}
	for name := range members {
		if _, ok := allowed[name]; !ok {
			return fmt.Errorf("field %q is not allowed for %q", name, kind)
		}
	}
	return nil
}

func rpcEnvelopeFields(names ...string) map[string]struct{} {
	fields := make(map[string]struct{}, len(names))
	for _, name := range names {
		fields[name] = struct{}{}
	}
	return fields
}

// validateRPCJSONShape checks exact json-tag spelling, required members, and
// non-null values before encoding/json's case-insensitive struct matching can
// erase those distinctions. RawMessage values stay opaque here; their callers
// validate the containing protocol payload without interpreting user JSON.
func validateRPCJSONShape(raw []byte, expected reflect.Type) error {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return errors.New("empty JSON value")
	}
	if expected == rpcRawMessageType {
		if !json.Valid(raw) {
			return errors.New("invalid opaque JSON value")
		}
		return nil
	}
	if bytes.Equal(raw, []byte("null")) {
		return errors.New("null JSON value")
	}
	for expected.Kind() == reflect.Pointer {
		expected = expected.Elem()
	}
	switch expected.Kind() {
	case reflect.Struct:
		if raw[0] != '{' {
			return errors.New("expected JSON object")
		}
		var values map[string]json.RawMessage
		if err := json.Unmarshal(raw, &values); err != nil {
			return err
		}
		fields := rpcJSONFields(expected)
		for name := range values {
			if _, ok := fields[name]; !ok {
				return fmt.Errorf("unknown or incorrectly-cased field %q", name)
			}
		}
		for name, field := range fields {
			value, present := values[name]
			if !present {
				if field.required {
					return fmt.Errorf("missing required field %q", name)
				}
				continue
			}
			if err := validateRPCJSONShape(value, field.typeOf); err != nil {
				return fmt.Errorf("field %q: %w", name, err)
			}
		}
		return nil
	case reflect.Slice, reflect.Array:
		if expected.Elem().Kind() == reflect.Uint8 {
			var value any
			return json.Unmarshal(raw, &value)
		}
		var values []json.RawMessage
		if err := json.Unmarshal(raw, &values); err != nil {
			return err
		}
		if expected.Kind() == reflect.Array && len(values) != expected.Len() {
			return fmt.Errorf("expected array length %d", expected.Len())
		}
		for index, value := range values {
			if err := validateRPCJSONShape(value, expected.Elem()); err != nil {
				return fmt.Errorf("array item %d: %w", index, err)
			}
		}
		return nil
	case reflect.Map:
		if expected.Key().Kind() != reflect.String {
			return errors.New("unsupported non-string JSON map key")
		}
		var values map[string]json.RawMessage
		if err := json.Unmarshal(raw, &values); err != nil {
			return err
		}
		for key, value := range values {
			if err := validateRPCJSONShape(value, expected.Elem()); err != nil {
				return fmt.Errorf("map value %q: %w", key, err)
			}
		}
		return nil
	default:
		return json.Unmarshal(raw, reflect.New(expected).Interface())
	}
}

func rpcJSONFields(expected reflect.Type) map[string]rpcJSONField {
	fields := make(map[string]rpcJSONField)
	var collect func(reflect.Type)
	collect = func(current reflect.Type) {
		for current.Kind() == reflect.Pointer {
			current = current.Elem()
		}
		for index := 0; index < current.NumField(); index++ {
			field := current.Field(index)
			if field.PkgPath != "" {
				continue
			}
			tag := field.Tag.Get("json")
			parts := strings.Split(tag, ",")
			name := parts[0]
			if name == "-" {
				continue
			}
			if field.Anonymous && name == "" {
				embedded := field.Type
				for embedded.Kind() == reflect.Pointer {
					embedded = embedded.Elem()
				}
				if embedded.Kind() == reflect.Struct {
					collect(embedded)
					continue
				}
			}
			if name == "" {
				name = field.Name
			}
			optional := false
			for _, option := range parts[1:] {
				if option == "omitempty" {
					optional = true
					break
				}
			}
			fields[name] = rpcJSONField{typeOf: field.Type, required: !optional}
		}
	}
	collect(expected)
	return fields
}
