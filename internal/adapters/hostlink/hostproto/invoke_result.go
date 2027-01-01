package hostproto

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"
)

// InvokeResult is an Invoke's output ready for application. A non-nil Body,
// including an empty slice, carries the HTTP body and leaves only its metadata
// in OutputJSON. With a nil Body, OutputJSON is the entire output.
type InvokeResult struct {
	OutputJSON string `json:"output_json"`
	Body       []byte `json:"-"`
}

// EncodedInvokeResult is a validated byte response still in its wire form.
// Its caller must reserve OutputSize bytes before asking for the raw body.
type EncodedInvokeResult struct {
	metadata   string
	bodyBase64 string
	bodySize   int
}

func (r EncodedInvokeResult) OutputSize() int {
	return len(r.metadata) + r.bodySize
}

func (r EncodedInvokeResult) DecodeBody() (InvokeResult, error) {
	body := make([]byte, r.bodySize)
	decoder := base64.NewDecoder(base64.StdEncoding.Strict(), strings.NewReader(r.bodyBase64))
	if _, err := io.ReadFull(decoder, body); err != nil {
		return InvokeResult{}, fmt.Errorf("%w: invalid body_base64: %v", ErrInvalidResult, err)
	}
	return InvokeResult{OutputJSON: r.metadata, Body: body}, nil
}

func decodeInvokeResult(raw json.RawMessage) (any, error) {
	wire, err := decodePayload[struct {
		OutputJSON string  `json:"output_json"`
		BodyBase64 *string `json:"body_base64,omitempty"`
	}](raw, "output_json")
	if err != nil {
		return nil, err
	}
	if len(wire.OutputJSON) > MaxJSONBytes || !utf8.ValidString(wire.OutputJSON) {
		return nil, fmt.Errorf("%w: invalid output_json", ErrInvalidResult)
	}
	if wire.BodyBase64 == nil {
		if !json.Valid([]byte(wire.OutputJSON)) {
			return nil, fmt.Errorf("%w: invalid output_json", ErrInvalidResult)
		}
		return InvokeResult{OutputJSON: wire.OutputJSON}, nil
	}
	if !validInvokeMetadata([]byte(wire.OutputJSON)) {
		return nil, fmt.Errorf("%w: invalid HTTP response metadata", ErrInvalidResult)
	}
	bodySize, valid := base64BodySize(*wire.BodyBase64)
	if !valid || bodySize > MaxJSONBytes-len(wire.OutputJSON) {
		return nil, fmt.Errorf("%w: invalid body_base64", ErrInvalidResult)
	}
	return EncodedInvokeResult{metadata: wire.OutputJSON, bodyBase64: *wire.BodyBase64, bodySize: bodySize}, nil
}

func validInvokeMetadata(raw []byte) bool {
	metadata, err := decodePayload[struct {
		Status  int                        `json:"status"`
		Headers map[string]json.RawMessage `json:"headers"`
	}](raw, "status", "headers")
	if err != nil {
		return false
	}
	for _, value := range metadata.Headers {
		var text *string
		if json.Unmarshal(value, &text) == nil && text != nil {
			continue
		}
		var values []*string
		if json.Unmarshal(value, &values) != nil || values == nil {
			return false
		}
		for _, item := range values {
			if item == nil {
				return false
			}
		}
	}
	return true
}

// base64BodySize validates RFC 4648 standard base64 without allocating the
// decoded body. The partial final quantum must use padding and zero pad bits.
func base64BodySize(encoded string) (int, bool) {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
	if len(encoded)%4 != 0 {
		return 0, false
	}
	digits := strings.TrimRight(encoded, "=")
	padding := len(encoded) - len(digits)
	if padding > 2 {
		return 0, false
	}
	for i := 0; i < len(digits); i++ {
		c := digits[i]
		if !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '+' || c == '/') {
			return 0, false
		}
	}
	if padding != 0 {
		last := strings.IndexByte(alphabet, digits[len(digits)-1])
		if last&((1<<(2*padding))-1) != 0 {
			return 0, false
		}
	}
	return base64.StdEncoding.DecodedLen(len(encoded)) - padding, true
}
