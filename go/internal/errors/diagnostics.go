package errors

import (
	"encoding/json"
	"math"
	"math/big"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	// MaxDiagnosticElapsedMS caps elapsed milliseconds reported in bounded diagnostics (24h).
	MaxDiagnosticElapsedMS uint64 = 86_400_000
	// MaxDiagnosticBytes caps raw counted bytes reported in bounded diagnostics (64 MiB).
	MaxDiagnosticBytes uint64 = 67_108_864
	// MaxRetryAfterMS caps parsed HTTP Retry-After hints (5 min).
	MaxRetryAfterMS uint64 = 300_000
	// MaxUpstreamMessageBytes caps trimmed upstream error messages in bounded diagnostics (4 KiB).
	MaxUpstreamMessageBytes = 4096
	// MaxRawErrorBodyBytes caps raw upstream error response or SSE frame body bytes on UpstreamRawError (64 KiB).
	MaxRawErrorBodyBytes = 65_536
	// MaxRawErrorHeaderBytes caps bounded upstream response header values on UpstreamRawError (256 B).
	MaxRawErrorHeaderBytes = 256
	// MaxRawErrorCauseBytes caps underlying transport/stream error cause text on UpstreamRawError (4 KiB).
	MaxRawErrorCauseBytes = 4096

	maxSafeDiagnosticInt uint64 = 9_007_199_254_740_991 // 2^53 - 1
)

// SafeASCIITokenRE matches prose-free ASCII diagnostic tokens (`1..=64` chars).
var SafeASCIITokenRE = regexp.MustCompile(`^[A-Za-z0-9._:/-]{1,64}$`)

// RetryableModelCodes is the closed 4-code set eligible for automatic in-step model retries.
var RetryableModelCodes = []string{
	"transport",
	"rate-limit",
	"incomplete-stream",
	"stream-idle-timeout",
}

// NonRetryableModelCodes is the closed 11-code set of non-retryable model failures.
var NonRetryableModelCodes = []string{
	"context-overflow",
	"context-budget",
	"model-auth",
	"invalid-request",
	"invalid-stream",
	"invalid-usage",
	"unsupported-finish-reason",
	"protocol-closed",
	"model-error",
	"model-output-too-large",
	"model-stream-too-large",
}

// TransportSources is the closed 7-value attribution enum for `transport` model failures.
var TransportSources = []string{
	"send-exception",
	"http-response-5xx",
	"sse-error-token",
	"sse-embedded-status",
	"non-sse-error-token",
	"non-sse-embedded-status",
	"stream-read-exception",
}

// StatusSources is the closed 3-value subset of TransportSources allowed to carry an HTTP 5xx status.
var StatusSources = []string{
	"http-response-5xx",
	"sse-embedded-status",
	"non-sse-embedded-status",
}

// InvalidStreamReasons is the closed 16-value prose-free attribution enum for `invalid-stream`.
var InvalidStreamReasons = []string{
	"malformed-json",
	"non-object-frame",
	"invalid-choices",
	"invalid-delta",
	"invalid-tool-call",
	"conflicting-tool-identity",
	"incomplete-tool-call",
	"duplicate-tool-id",
	"tool-call-limit",
	"disallowed-tool-call",
	"legacy-function-call",
	"invalid-content-block",
	"unexpected-post-terminal-output",
	"empty-tool-stop",
	"invalid-result-shape",
	"missing-response-body",
}

// ModelRetryable looks up code in the closed 15-code model failure table.
// It returns (retryable, true) for known codes and (false, false) for unknown codes.
func ModelRetryable(code string) (retryable bool, known bool) {
	if slices.Contains(RetryableModelCodes, code) {
		return true, true
	}
	if slices.Contains(NonRetryableModelCodes, code) {
		return false, true
	}
	return false, false
}

// InvalidStreamError builds a non-retryable `invalid-stream` ModelError carrying a closed reason.
// Message is left empty so Error() strictly returns "invalid-stream".
func InvalidStreamError(reason string) *ModelError {
	if slices.Contains(InvalidStreamReasons, reason) {
		return NewModel("invalid-stream", false, "", map[string]any{"reason": reason})
	}
	return NewModel("invalid-stream", false, "", nil)
}

// IsSafeASCIIToken reports whether s matches SafeASCIITokenRE (`^[A-Za-z0-9._:/-]{1,64}$`).
func IsSafeASCIIToken(s string) bool {
	return SafeASCIITokenRE.MatchString(s)
}

// TruncateUpstreamMessage trims leading/trailing whitespace, returns "" if empty,
// and truncates safely at a valid UTF-8 rune boundary to at most maxBytes UTF-8 bytes.
// It performs zero SDK-side content redaction or rewriting.
func TruncateUpstreamMessage(raw string, maxBytes int) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || maxBytes <= 0 {
		return ""
	}
	if !utf8.ValidString(trimmed) {
		trimmed = strings.ToValidUTF8(trimmed, "\uFFFD")
	}
	if len(trimmed) <= maxBytes {
		return trimmed
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(trimmed[end]) {
		end--
	}
	return trimmed[:end]
}

func sanitizeUpstream(raw any) map[string]any {
	m, ok := raw.(map[string]any)
	if !ok || m == nil {
		return nil
	}
	out := make(map[string]any, 3)
	if typ, ok := m["type"].(string); ok && SafeASCIITokenRE.MatchString(typ) {
		out["type"] = typ
	}
	if c, ok := m["code"].(string); ok && SafeASCIITokenRE.MatchString(c) {
		out["code"] = c
	}
	if msg, ok := m["message"].(string); ok {
		if bounded := TruncateUpstreamMessage(msg, MaxUpstreamMessageBytes); bounded != "" {
			out["message"] = bounded
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// PublicDiagnostics applies the strict per-code bounded diagnostic allowlist to model error details.
// Unknown keys, mismatched-code fields, and out-of-range numbers are always stripped; bounded
// upstream diagnostics (`upstream.{type, code, message}` with `message <= MaxUpstreamMessageBytes`
// UTF-8 bytes and zero SDK-side redaction) are preserved where allowed by code.
// Returns nil when nothing valid remains.
func PublicDiagnostics(code string, details map[string]any) map[string]any {
	if details == nil {
		return nil
	}

	switch code {
	case "transport":
		raw, ok := details["transport"].(map[string]any)
		if !ok || raw == nil {
			return nil
		}
		source, ok := raw["source"].(string)
		if !ok || !slices.Contains(TransportSources, source) {
			return nil
		}
		elapsedMS, ok := boundedUint64(raw["elapsedMs"], 0, MaxDiagnosticElapsedMS)
		if !ok {
			return nil
		}
		out := map[string]any{
			"source":    source,
			"elapsedMs": elapsedMS,
		}
		if b, ok := boundedUint64(raw["bytes"], 0, MaxDiagnosticBytes); ok {
			out["bytes"] = b
		}
		if slices.Contains(StatusSources, source) {
			if status, ok := boundedUint64(raw["status"], 500, 599); ok {
				out["status"] = status
			}
		}
		res := map[string]any{"transport": out}
		if up := sanitizeUpstream(details["upstream"]); up != nil {
			res["upstream"] = up
		}
		return res

	case "incomplete-stream":
		elapsedMS, ok := boundedUint64(details["elapsedMs"], 0, MaxDiagnosticElapsedMS)
		if !ok {
			return nil
		}
		out := map[string]any{"elapsedMs": elapsedMS}
		if b, ok := boundedUint64(details["bytes"], 0, MaxDiagnosticBytes); ok {
			out["bytes"] = b
		}
		return out

	case "stream-idle-timeout":
		limit, ok := boundedUint64(details["limit"], 1, MaxDiagnosticElapsedMS)
		if !ok {
			return nil
		}
		elapsedMS, ok := boundedUint64(details["elapsedMs"], 0, MaxDiagnosticElapsedMS)
		if !ok {
			return nil
		}
		return map[string]any{
			"limit":     limit,
			"elapsedMs": elapsedMS,
		}

	case "rate-limit":
		out := make(map[string]any, 3)
		if status, ok := boundedUint64(details["status"], 429, 429); ok {
			out["status"] = status
		}
		if ra, ok := boundedUint64(details["retryAfterMs"], 0, MaxRetryAfterMS); ok {
			out["retryAfterMs"] = ra
		}
		if up := sanitizeUpstream(details["upstream"]); up != nil {
			out["upstream"] = up
		}
		if len(out) == 0 {
			return nil
		}
		return out

	case "model-error":
		out := make(map[string]any, 2)
		if status, ok := boundedUint64(details["status"], 200, 599); ok {
			out["status"] = status
		}
		if up := sanitizeUpstream(details["upstream"]); up != nil {
			out["upstream"] = up
		}
		if len(out) == 0 {
			return nil
		}
		return out

	case "invalid-request":
		out := make(map[string]any, 2)
		if status, ok := boundedUint64(details["status"], 400, 499); ok {
			out["status"] = status
		}
		if up := sanitizeUpstream(details["upstream"]); up != nil {
			out["upstream"] = up
		}
		if len(out) == 0 {
			return nil
		}
		return out

	case "model-auth":
		out := make(map[string]any, 2)
		if status, ok := boundedUint64(details["status"], 401, 403); ok && (status == 401 || status == 403) {
			out["status"] = status
		}
		if up := sanitizeUpstream(details["upstream"]); up != nil {
			out["upstream"] = up
		}
		if len(out) == 0 {
			return nil
		}
		return out

	case "context-overflow":
		out := make(map[string]any, 2)
		if status, ok := boundedUint64(details["status"], 400, 413); ok && (status == 400 || status == 413) {
			out["status"] = status
		}
		if up := sanitizeUpstream(details["upstream"]); up != nil {
			out["upstream"] = up
		}
		if len(out) == 0 {
			return nil
		}
		return out

	case "invalid-stream":
		// Mutually exclusive: 2xx non-SSE `{status, code?, upstream?}` takes precedence over `{reason}`.
		if status, ok := boundedUint64(details["status"], 200, 299); ok {
			out := map[string]any{"status": status}
			if c, ok := details["code"].(string); ok && SafeASCIITokenRE.MatchString(c) {
				out["code"] = c
			}
			if up := sanitizeUpstream(details["upstream"]); up != nil {
				out["upstream"] = up
			}
			return out
		}
		if reason, ok := details["reason"].(string); ok && slices.Contains(InvalidStreamReasons, reason) {
			return map[string]any{"reason": reason}
		}
		return nil

	default:
		return nil
	}
}

func boundedUint64(v any, lo, hi uint64) (uint64, bool) {
	if v == nil {
		return 0, false
	}
	var n uint64
	switch x := v.(type) {
	case int:
		if x < 0 {
			return 0, false
		}
		n = uint64(x)
	case int8:
		if x < 0 {
			return 0, false
		}
		n = uint64(x)
	case int16:
		if x < 0 {
			return 0, false
		}
		n = uint64(x)
	case int32:
		if x < 0 {
			return 0, false
		}
		n = uint64(x)
	case int64:
		if x < 0 {
			return 0, false
		}
		n = uint64(x)
	case uint:
		n = uint64(x)
	case uint8:
		n = uint64(x)
	case uint16:
		n = uint64(x)
	case uint32:
		n = uint64(x)
	case uint64:
		n = x
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) || x < 0 || x != math.Trunc(x) || x > float64(maxSafeDiagnosticInt) {
			return 0, false
		}
		n = uint64(x)
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) || f < 0 || f != math.Trunc(f) || f > float64(maxSafeDiagnosticInt) {
			return 0, false
		}
		n = uint64(f)
	case json.Number:
		s := string(x)
		if !isSimpleJSONNumber(s) {
			return 0, false
		}
		if u, err := strconv.ParseUint(s, 10, 64); err == nil {
			n = u
		} else {
			// Guard against huge exponents before invoking big.Rat.
			if len(s) > 64 {
				return 0, false
			}
			r, ok := new(big.Rat).SetString(s)
			if !ok || r.Sign() < 0 || !r.IsInt() {
				return 0, false
			}
			num := r.Num()
			if !num.IsUint64() {
				return 0, false
			}
			n = num.Uint64()
		}
	default:
		return 0, false
	}
	if n > maxSafeDiagnosticInt || n < lo || n > hi {
		return 0, false
	}
	return n, true
}

func isSimpleJSONNumber(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	i := 0
	if s[i] == '-' {
		i++
		if i == len(s) {
			return false
		}
	}
	if s[i] == '0' {
		i++
	} else if s[i] >= '1' && s[i] <= '9' {
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
	} else {
		return false
	}
	if i < len(s) && s[i] == '.' {
		i++
		start := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i == start {
			return false
		}
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		start := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i == start {
			return false
		}
		// Reject huge exponents (> 3 digits) to prevent big.Rat OOM.
		if i-start > 3 {
			return false
		}
	}
	return i == len(s)
}
