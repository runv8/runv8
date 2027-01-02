package api

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"unicode/utf8"
)

// CallKind is the concurrency class a call takes in the Manager's in-process
// handle (CallKindForMethod).
type CallKind uint8

const (
	CallWork     CallKind = 1
	CallWait     CallKind = 2
	CallControl  CallKind = 3
	CallSnapshot CallKind = 4
)

// ValidID reports whether value is a valid request ID: 1 to IDMaxBytes bytes
// of [A-Za-z0-9._:-].
func ValidID(value string) bool {
	if len(value) == 0 || len(value) > IDMaxBytes {
		return false
	}
	for i := 0; i < len(value); i++ {
		character := value[i]
		if !(character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z' || character >= '0' && character <= '9' ||
			character == '.' || character == '_' || character == ':' || character == '-') {
			return false
		}
	}
	return true
}

// readFrame reads one frame's body: a 4-byte big-endian length of at least 2
// and at most maximum, then that many bytes of valid UTF-8.
func readFrame(reader io.Reader, maximum int) ([]byte, error) {
	var lengthBytes [4]byte
	if _, err := io.ReadFull(reader, lengthBytes[:]); err != nil {
		return nil, err
	}
	length := binary.BigEndian.Uint32(lengthBytes[:])
	if length < 2 || length > uint32(maximum) {
		return nil, fmt.Errorf("frame length %d: %w", length, ErrProtocol)
	}
	body := make([]byte, int(length))
	if _, err := io.ReadFull(reader, body); err != nil {
		return nil, err
	}
	if !utf8.Valid(body) {
		return nil, ErrProtocol
	}
	return body, nil
}

func encodeFrame(body []byte, maximum int) ([]byte, error) {
	if !utf8.Valid(body) {
		return nil, ErrProtocol
	}
	if len(body) > maximum {
		return nil, ErrResourceExhausted
	}
	frame := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(body)))
	copy(frame[4:], body)
	return frame, nil
}

// ReadRequestFrame reads the request frame of a connection. Server side.
func ReadRequestFrame(reader io.Reader) ([]byte, error) {
	return readFrame(reader, RequestMaxBytes)
}

// EncodeServerFrame encodes a response after the server's send-time
// validation.
func EncodeServerFrame(message Message) ([]byte, error) {
	if err := validateRPCMessage(message); err != nil || message.Kind != MessageResponse {
		return nil, ErrProtocol
	}
	body, err := json.Marshal(message)
	if err != nil {
		return nil, fmt.Errorf("marshal manager RPC message: %w", err)
	}
	return encodeFrame(body, ReplyMaxBytes)
}

// EncodeClientFrame encodes a request after the client's send-time
// validation.
func EncodeClientFrame(message Message) ([]byte, error) {
	if message.Version != ProtocolVersion || message.Kind != MessageRequest || !ValidID(message.RequestID) || message.Method == "" ||
		len(message.Payload) == 0 || !json.Valid(message.Payload) || len(message.Result) != 0 || message.Error != nil {
		return nil, ErrProtocol
	}
	encoded, err := json.Marshal(message)
	if err != nil {
		return nil, err
	}
	return encodeFrame(encoded, RequestMaxBytes)
}

// ReadReplyFrame reads the reply frame of a connection. Client side: a body
// that is not a valid reply is rejected later by DecodeClientMessage.
func ReadReplyFrame(reader io.Reader) ([]byte, error) {
	return readFrame(reader, ReplyMaxBytes)
}
