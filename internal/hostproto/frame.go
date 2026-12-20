package hostproto

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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

func WriteFrame(writer io.Writer, body []byte) error {
	if len(body) == 0 {
		return ErrEmptyFrame
	}
	if uint64(len(body)) > uint64(MaxFrameSize) {
		return ErrFrameTooLarge
	}
	if !utf8.Valid(body) {
		return ErrInvalidUTF8
	}
	if !json.Valid(body) {
		return ErrInvalidJSON
	}
	var prefix [4]byte
	binary.BigEndian.PutUint32(prefix[:], uint32(len(body)))
	if err := writeFull(writer, prefix[:]); err != nil {
		return err
	}
	return writeFull(writer, body)
}

func writeFull(writer io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := writer.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return fmt.Errorf("write protocol frame: %w", io.ErrShortWrite)
		}
		data = data[n:]
	}
	return nil
}
