package util

import (
	"encoding/base64"
	"strings"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
)

// TruncateUTF8Bytes returns the longest prefix of s whose UTF-8 byte length is <= maxBytes
// without splitting a multi-byte UTF-8 rune.
func TruncateUTF8Bytes(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) == 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}

// TruncateUTF8Codepoints returns the first maxChars Unicode scalar values of s.
func TruncateUTF8Codepoints(s string, maxChars int) string {
	if maxChars <= 0 || len(s) == 0 {
		return ""
	}
	count := 0
	for i := range s {
		if count == maxChars {
			return s[:i]
		}
		count++
	}
	return s
}

// StrictBase64Decode decodes standard RFC 4648 padded Base64 after stripping ASCII whitespace
// (space, \t, \r, \n), rejecting empty inputs, unpadded lengths, invalid alphabet characters,
// and non-canonical trailing padding bits.
func StrictBase64Decode(s string) ([]byte, error) {
	var b strings.Builder
	b.Grow(len(s))
	for i := range len(s) {
		switch s[i] {
		case ' ', '\t', '\r', '\n':
			continue
		default:
			b.WriteByte(s[i])
		}
	}
	cleaned := b.String()
	if len(cleaned) == 0 || len(cleaned)%4 != 0 {
		return nil, errors.NewService("invalid-base64", 400, "", nil)
	}
	out, err := base64.StdEncoding.Strict().DecodeString(cleaned)
	if err != nil {
		return nil, errors.NewService("invalid-base64", 400, "", nil).WithCause(err)
	}
	return out, nil
}
