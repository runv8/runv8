// Package jsontext checks properties of JSON text before decoding its strings.
package jsontext

import (
	"strconv"
	"unicode/utf8"
)

// ValidUnicode reports whether the strings in a JSON value contain valid UTF-8
// and paired UTF-16 surrogate escapes. The caller also validates JSON syntax.
func ValidUnicode(data []byte) bool {
	if !utf8.Valid(data) {
		return false
	}
	inString := false
	for i := 0; i < len(data); {
		if !inString {
			if data[i] == '"' {
				inString = true
			}
			i++
			continue
		}
		if data[i] == '"' {
			inString = false
			i++
			continue
		}
		if data[i] != '\\' {
			i++
			continue
		}
		if i+1 >= len(data) {
			return false
		}
		if data[i+1] != 'u' {
			i += 2
			continue
		}
		if i+6 > len(data) {
			return false
		}
		value, err := strconv.ParseUint(string(data[i+2:i+6]), 16, 16)
		if err != nil {
			return false
		}
		i += 6
		if value >= 0xdc00 && value <= 0xdfff {
			return false
		}
		if value < 0xd800 || value > 0xdbff {
			continue
		}
		if i+6 > len(data) || data[i] != '\\' || data[i+1] != 'u' {
			return false
		}
		low, err := strconv.ParseUint(string(data[i+2:i+6]), 16, 16)
		if err != nil || low < 0xdc00 || low > 0xdfff {
			return false
		}
		i += 6
	}
	return !inString
}
