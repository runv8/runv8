package api

import (
	"bytes"
	"encoding/json"
	"io"
	"unicode/utf8"
)

// DecodeClientMessage decodes and validates a reply frame body (a response
// envelope). The result stays opaque: it is validated as JSON but not
// tokenized. Client side.
func DecodeClientMessage(body []byte) (Message, error) {
	if !utf8.Valid(body) || !json.Valid(body) {
		return Message{}, ErrProtocol
	}
	// The result is opaque until the correlated method is known. Validate the
	// envelope and error metadata without tokenizing the result.
	if err := rejectTopLevelDuplicateKeysExcept(body, "result"); err != nil {
		return Message{}, err
	}
	var message Message
	if err := decodeJSONNoDuplicateScan(body, &message); err != nil {
		return message, err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return message, err
	}
	if message.Version != ProtocolVersion {
		return message, ErrProtocol
	}
	switch message.Kind {
	case MessageResponse:
		if _, ok := fields["request_id"]; !ok || message.RequestID == "" {
			return message, ErrProtocol
		}
		_, hasResult := fields["result"]
		_, hasError := fields["error"]
		if hasResult == hasError || hasResult && (len(message.Result) == 0 || !json.Valid(message.Result)) || hasError && (message.Error == nil || message.Error.Code == "") {
			return message, ErrProtocol
		}
		if hasError {
			var rpcError RPCError
			if err := DecodeClientResult(fields["error"], &rpcError); err != nil {
				return message, ErrProtocol
			}
			message.Error = &rpcError
		}
		for key := range fields {
			if key != "version" && key != "kind" && key != "request_id" && key != "result" && key != "error" {
				return message, ErrProtocol
			}
		}
	default:
		return message, ErrProtocol
	}
	return message, nil
}

// DecodeClientResult strictly decodes a reply result (or error member) into
// destination: valid UTF-8 JSON, no duplicate keys, no unknown fields, one
// value. A *json.RawMessage destination receives a copy of the bytes without
// further interpretation. Client side.
func DecodeClientResult(data []byte, destination any) error {
	if !utf8.Valid(data) || !json.Valid(data) {
		return ErrProtocol
	}
	if raw, ok := destination.(*json.RawMessage); ok {
		*raw = bytes.Clone(data)
		return nil
	}
	if err := rejectDuplicateKeys(data); err != nil {
		return err
	}
	return decodeJSONNoDuplicateScan(data, destination)
}

func decodeJSONNoDuplicateScan(data []byte, destination any) error {
	if !utf8.Valid(data) || !json.Valid(data) {
		return ErrProtocol
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(destination); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return ErrProtocol
		}
		return err
	}
	return nil
}

func rejectDuplicateKeys(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := walkJSON(decoder); err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return ErrProtocol
	}
	return nil
}

func rejectTopLevelDuplicateKeysExcept(data []byte, opaqueTopLevelFields ...string) error {
	if !utf8.Valid(data) || !json.Valid(data) {
		return ErrProtocol
	}
	opaque := make(map[string]struct{}, len(opaqueTopLevelFields))
	for _, field := range opaqueTopLevelFields {
		opaque[field] = struct{}{}
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	opening, err := decoder.Token()
	if err != nil || opening != json.Delim('{') {
		return ErrProtocol
	}
	seen := make(map[string]struct{})
	for decoder.More() {
		keyToken, err := decoder.Token()
		if err != nil {
			return ErrProtocol
		}
		key, ok := keyToken.(string)
		if !ok {
			return ErrProtocol
		}
		if _, exists := seen[key]; exists {
			return ErrProtocol
		}
		seen[key] = struct{}{}
		if _, skip := opaque[key]; skip {
			var raw json.RawMessage
			if err := decoder.Decode(&raw); err != nil || len(raw) == 0 || !json.Valid(raw) {
				return ErrProtocol
			}
			continue
		}
		if err := walkJSON(decoder); err != nil {
			return err
		}
	}
	closing, err := decoder.Token()
	if err != nil || closing != json.Delim('}') {
		return ErrProtocol
	}
	if _, err := decoder.Token(); err != io.EOF {
		return ErrProtocol
	}
	return nil
}

func walkJSON(decoder *json.Decoder) error {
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
			if err := walkJSON(decoder); err != nil {
				return err
			}
		}
		end, err := decoder.Token()
		if err != nil || end != json.Delim('}') {
			return ErrProtocol
		}
	case '[':
		for decoder.More() {
			if err := walkJSON(decoder); err != nil {
				return err
			}
		}
		end, err := decoder.Token()
		if err != nil || end != json.Delim(']') {
			return ErrProtocol
		}
	default:
		return ErrProtocol
	}
	return nil
}
