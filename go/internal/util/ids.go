package util

import (
	"strings"

	"github.com/google/uuid"
)

// NewUUID generates a fresh lowercase RFC 4122 v4 UUID string.
func NewUUID() string {
	return uuid.NewString()
}

// NewID generates a fresh prefixed unique identifier.
func NewID(prefix string) string {
	if prefix == "" {
		return NewUUID()
	}
	last := prefix[len(prefix)-1]
	if last == '-' || last == '_' || last == ':' {
		return prefix + NewUUID()
	}
	return prefix + "-" + NewUUID()
}

func isASCIIAlphaNum(b byte) bool {
	return (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9')
}

func isASCIILower(b byte) bool {
	return b >= 'a' && b <= 'z'
}

func isASCIIDigit(b byte) bool {
	return b >= '0' && b <= '9'
}

func isLowerHex(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f')
}

// IsValidProfileID validates `^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`.
func IsValidProfileID(s string) bool {
	if len(s) == 0 || len(s) > 64 || !isASCIIAlphaNum(s[0]) {
		return false
	}
	for i := 1; i < len(s); i++ {
		b := s[i]
		if !isASCIIAlphaNum(b) && b != '_' && b != '.' && b != '-' {
			return false
		}
	}
	return true
}

// IsValidConversationID validates `^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`.
func IsValidConversationID(s string) bool {
	if len(s) == 0 || len(s) > 128 || !isASCIIAlphaNum(s[0]) {
		return false
	}
	for i := 1; i < len(s); i++ {
		b := s[i]
		if !isASCIIAlphaNum(b) && b != '_' && b != '.' && b != '-' {
			return false
		}
	}
	return true
}

// IsValidSessionID validates `^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`.
func IsValidSessionID(s string) bool {
	return IsValidConversationID(s)
}

// IsValidRequestID validates cross-language requestId/operationId `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`.
func IsValidRequestID(s string) bool {
	if len(s) == 0 || len(s) > 128 || !isASCIIAlphaNum(s[0]) {
		return false
	}
	for i := 1; i < len(s); i++ {
		b := s[i]
		if !isASCIIAlphaNum(b) && b != '_' && b != '.' && b != ':' && b != '-' {
			return false
		}
	}
	return true
}

// IsValidToolName validates `^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`.
func IsValidToolName(s string) bool {
	if len(s) == 0 || len(s) > 64 || !isASCIIAlphaNum(s[0]) {
		return false
	}
	for i := 1; i < len(s); i++ {
		b := s[i]
		if !isASCIIAlphaNum(b) && b != '_' && b != '-' {
			return false
		}
	}
	return true
}

// IsValidToolKind validates `^[a-z][a-z0-9_.-]{0,63}$`.
func IsValidToolKind(s string) bool {
	if len(s) == 0 || len(s) > 64 || !isASCIILower(s[0]) {
		return false
	}
	for i := 1; i < len(s); i++ {
		b := s[i]
		if !isASCIILower(b) && !isASCIIDigit(b) && b != '_' && b != '.' && b != '-' {
			return false
		}
	}
	return true
}

// IsValidToolGroup validates `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`.
func IsValidToolGroup(s string) bool {
	return IsValidRequestID(s)
}

// IsValidChangeID validates journal change key syntax `^[A-Za-z0-9][A-Za-z0-9_.:-]*$` (unbounded length).
func IsValidChangeID(s string) bool {
	if len(s) == 0 || !isASCIIAlphaNum(s[0]) {
		return false
	}
	for i := 1; i < len(s); i++ {
		b := s[i]
		if !isASCIIAlphaNum(b) && b != '_' && b != '.' && b != ':' && b != '-' {
			return false
		}
	}
	return true
}

// IsValidArtifactRef validates a 64-character lowercase hexadecimal CAS artifact reference.
func IsValidArtifactRef(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := range len(s) {
		if !isLowerHex(s[i]) {
			return false
		}
	}
	return true
}

// IsValidContinuationRef validates a `p1.<64-lower-hex>` continuation artifact reference.
func IsValidContinuationRef(s string) bool {
	rest, ok := strings.CutPrefix(s, "p1.")
	return ok && IsValidArtifactRef(rest)
}

// IsValidUUID validates a lowercase 36-character UUID (`xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`).
func IsValidUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := range len(s) {
		switch i {
		case 8, 13, 18, 23:
			if s[i] != '-' {
				return false
			}
		default:
			if !isLowerHex(s[i]) {
				return false
			}
		}
	}
	return true
}

// IsValidUnitID validates a selective compaction context unit ID `^[uc]_[1-9][0-9]*$`.
func IsValidUnitID(s string) bool {
	if len(s) < 3 {
		return false
	}
	if (s[0] != 'u' && s[0] != 'c') || s[1] != '_' {
		return false
	}
	if s[2] < '1' || s[2] > '9' {
		return false
	}
	for i := 3; i < len(s); i++ {
		if !isASCIIDigit(s[i]) {
			return false
		}
	}
	return true
}

// IsWindowsReservedName reports whether a path segment resolves to a Windows reserved DOS device name
// (CON, PRN, AUX, NUL, COM1-COM9, LPT1-LPT9), ignoring case, trailing spaces, and trailing dots/extensions.
func IsWindowsReservedName(segment string) bool {
	cleaned := strings.TrimRight(segment, " \t\r\n")
	cleaned = strings.TrimRight(cleaned, ".")
	stem, _, _ := strings.Cut(cleaned, ".")
	stem = strings.TrimRight(stem, " \t\r\n")
	switch strings.ToUpper(stem) {
	case "CON", "PRN", "AUX", "NUL",
		"COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",
		"LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9":
		return true
	default:
		return false
	}
}
