//go:build linux

package stdio

import "unicode/utf8"

// encodeLine converts one event message into the bytes the sink queues: the
// message, cut to maxMessageBytes at a UTF-8 rune boundary when it is longer,
// followed by one LF. The LF is always added, after the cut, so every event
// ends a line of the reader even at the size limit; newlines inside the
// message are kept. truncated reports whether content was cut.
func encodeLine(message string) (line []byte, truncated bool) {
	if len(message) > maxMessageBytes {
		end := maxMessageBytes
		for end > 0 && !utf8.RuneStart(message[end]) {
			end--
		}
		message = message[:end]
		truncated = true
	}
	line = make([]byte, len(message)+1)
	copy(line, message)
	line[len(message)] = '\n'
	return line, truncated
}
