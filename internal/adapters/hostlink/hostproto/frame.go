package hostproto

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"unicode/utf8"
)

const MaxFrameSize uint32 = 4 * 1024 * 1024

var (
	ErrFrameTooLarge = errors.New("protocol frame exceeds 4 MiB")
	ErrEmptyFrame    = errors.New("protocol frame is empty")
)

func ReadFrame(reader io.Reader) ([]byte, error) {
	var prefix [4]byte
	if _, err := io.ReadFull(reader, prefix[:]); err != nil {
		return nil, err
	}
	length := binary.BigEndian.Uint32(prefix[:])
	if length == 0 {
		return nil, ErrEmptyFrame
	}
	if length > MaxFrameSize {
		return nil, ErrFrameTooLarge
	}
	body := make([]byte, int(length))
	if _, err := io.ReadFull(reader, body); err != nil {
		return nil, err
	}
	if !utf8.Valid(body) {
		return nil, ErrInvalidUTF8
	}
	if !json.Valid(body) {
		return nil, ErrInvalidJSON
	}
	return body, nil
}

// Frame is body, checked, behind its length: the buffers of one frame, to be
// written as one.
func Frame(body []byte) (net.Buffers, error) {
	if len(body) == 0 {
		return nil, ErrEmptyFrame
	}
	if uint64(len(body)) > uint64(MaxFrameSize) {
		return nil, ErrFrameTooLarge
	}
	if !utf8.Valid(body) {
		return nil, ErrInvalidUTF8
	}
	if !json.Valid(body) {
		return nil, ErrInvalidJSON
	}
	var prefix [4]byte
	binary.BigEndian.PutUint32(prefix[:], uint32(len(body)))
	return net.Buffers{prefix[:], body}, nil
}
