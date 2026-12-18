// Package util provides deterministic canonical JSON encoding, strict JSON/integer parsing,
// injectable UTC clock primitives, canonical identifier validators, and UTF-8/Base64 helpers (Layer 0).
package util

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"maps"
	"math"
	"math/big"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
)

// MaxSafeInt is the cross-language IEEE-754 safe integer ceiling (2^53 - 1).
const MaxSafeInt uint64 = 9_007_199_254_740_991

const hexLower = "0123456789abcdef"

// EncodeJSONString appends s encoded as an RFC 8259 JSON string to dst, matching serde_json
// and JSON.stringify: no HTML (<, >, &) escaping, no U+2028/U+2029 escaping, minimal control
// escaping, and invalid UTF-8 bytes replaced with U+FFFD.
func EncodeJSONString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); {
		b := s[i]
		if b < utf8.RuneSelf {
			if b >= 0x20 && b != '"' && b != '\\' {
				i++
				continue
			}
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			switch b {
			case '"':
				dst = append(dst, '\\', '"')
			case '\\':
				dst = append(dst, '\\', '\\')
			case '\b':
				dst = append(dst, '\\', 'b')
			case '\f':
				dst = append(dst, '\\', 'f')
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			default:
				dst = append(dst, '\\', 'u', '0', '0', hexLower[b>>4], hexLower[b&0x0f])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			dst = utf8.AppendRune(dst, utf8.RuneError)
			i++
			start = i
			continue
		}
		i += size
	}
	if start < len(s) {
		dst = append(dst, s[start:]...)
	}
	dst = append(dst, '"')
	return dst
}

// SerializedInnerJSONBytes returns the UTF-8 byte length of EncodeJSONString(nil, s) minus its
// two surrounding quote bytes.
func SerializedInnerJSONBytes(s string) int {
	return len(EncodeJSONString(nil, s)) - 2
}

// CanonicalJSONBytes serializes v as compact deterministic UTF-8 JSON with recursively sorted
// object keys (UTF-8 lexicographical order), zero HTML or U+2028/U+2029 escaping, no trailing
// newline, -0.0 normalized to 0, and NaN/±Inf rejected.
func CanonicalJSONBytes(v any) ([]byte, error) {
	var out []byte
	out, err := appendCanonicalJSON(out, v)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func appendCanonicalJSON(dst []byte, v any) ([]byte, error) {
	if v == nil {
		return append(dst, "null"...), nil
	}
	switch x := v.(type) {
	case bool:
		if x {
			return append(dst, "true"...), nil
		}
		return append(dst, "false"...), nil
	case string:
		return EncodeJSONString(dst, x), nil
	case int:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case int8:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case int16:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case int32:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case int64:
		return strconv.AppendInt(dst, x, 10), nil
	case uint:
		return strconv.AppendUint(dst, uint64(x), 10), nil
	case uint8:
		return strconv.AppendUint(dst, uint64(x), 10), nil
	case uint16:
		return strconv.AppendUint(dst, uint64(x), 10), nil
	case uint32:
		return strconv.AppendUint(dst, uint64(x), 10), nil
	case uint64:
		return strconv.AppendUint(dst, x, 10), nil
	case float64:
		return appendCanonicalFloat(dst, x)
	case float32:
		return appendCanonicalFloat(dst, float64(x))
	case json.Number:
		return appendCanonicalJSONNumber(dst, x)
	case json.RawMessage:
		if len(x) == 0 {
			return append(dst, "null"...), nil
		}
		decoded, err := DecodeStrictJSON(x)
		if err != nil {
			return nil, err
		}
		return appendCanonicalJSON(dst, decoded)
	case []any:
		if x == nil {
			return append(dst, "null"...), nil
		}
		dst = append(dst, '[')
		for i, item := range x {
			if i > 0 {
				dst = append(dst, ',')
			}
			var err error
			dst, err = appendCanonicalJSON(dst, item)
			if err != nil {
				return nil, err
			}
		}
		return append(dst, ']'), nil
	case []string:
		if x == nil {
			return append(dst, "null"...), nil
		}
		dst = append(dst, '[')
		for i, item := range x {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = EncodeJSONString(dst, item)
		}
		return append(dst, ']'), nil
	case map[string]any:
		if x == nil {
			return append(dst, "null"...), nil
		}
		keys := slices.Sorted(maps.Keys(x))
		dst = append(dst, '{')
		for i, k := range keys {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = EncodeJSONString(dst, k)
			dst = append(dst, ':')
			var err error
			dst, err = appendCanonicalJSON(dst, x[k])
			if err != nil {
				return nil, err
			}
		}
		return append(dst, '}'), nil
	case map[string]string:
		if x == nil {
			return append(dst, "null"...), nil
		}
		keys := slices.Sorted(maps.Keys(x))
		dst = append(dst, '{')
		for i, k := range keys {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = EncodeJSONString(dst, k)
			dst = append(dst, ':')
			dst = EncodeJSONString(dst, x[k])
		}
		return append(dst, '}'), nil
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			return nil, errors.NewService("invalid-json", 400, "", nil).WithCause(err)
		}
		decoded, err := DecodeStrictJSON(raw)
		if err != nil {
			return nil, err
		}
		return appendCanonicalJSON(dst, decoded)
	}
}

func appendCanonicalFloat(dst []byte, f float64) ([]byte, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return nil, errors.NewService("invalid-json", 400, "non-finite number", nil)
	}
	if f == 0 {
		return append(dst, '0'), nil
	}
	abs := math.Abs(f)
	fmtByte := byte('f')
	if abs < 1e-6 || abs >= 1e21 {
		fmtByte = 'e'
	}
	start := len(dst)
	dst = strconv.AppendFloat(dst, f, fmtByte, -1, 64)
	if fmtByte == 'e' {
		// Normalize 2-digit negative exponent padding e-07 -> e-7 matching JS / encoding/json.
		n := len(dst)
		if n-start >= 4 && dst[n-4] == 'e' && dst[n-3] == '-' && dst[n-2] == '0' {
			dst[n-2] = dst[n-1]
			dst = dst[:n-1]
		}
	}
	return dst, nil
}

func appendCanonicalJSONNumber(dst []byte, num json.Number) ([]byte, error) {
	s := string(num)
	if !isStrictJSONNumberSyntax(s) {
		return nil, errors.NewService("invalid-json", 400, "invalid json number", nil)
	}
	if s == "-0" {
		return append(dst, '0'), nil
	}
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		return strconv.AppendInt(dst, i, 10), nil
	}
	if u, err := strconv.ParseUint(s, 10, 64); err == nil {
		return strconv.AppendUint(dst, u, 10), nil
	}
	// Exact integer normalization within safe range (e.g. "1.0", "1e0", "-0.0") without OOM on huge exponents.
	if iVal, ok := parseExactSafeSignedInt(s); ok {
		return strconv.AppendInt(dst, iVal, 10), nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return nil, errors.NewService("invalid-json", 400, "non-finite json number", nil)
	}
	return appendCanonicalFloat(dst, f)
}

// MarshalNoEscape marshals v into compact UTF-8 JSON without HTML (<, >, &) or U+2028/U+2029
// escaping and without a trailing newline.
func MarshalNoEscape(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, errors.NewService("invalid-json", 400, "", nil).WithCause(err)
	}
	raw := bytes.TrimSuffix(buf.Bytes(), []byte{'\n'})
	if !bytes.Contains(raw, []byte(`\u202`)) {
		return bytes.Clone(raw), nil
	}
	return unescapeLineSeparators(raw), nil
}

func unescapeLineSeparators(raw []byte) []byte {
	out := make([]byte, 0, len(raw))
	inString := false
	for i := 0; i < len(raw); {
		b := raw[i]
		if !inString {
			if b == '"' {
				inString = true
			}
			out = append(out, b)
			i++
			continue
		}
		if b == '"' {
			inString = false
			out = append(out, b)
			i++
			continue
		}
		if b == '\\' && i+1 < len(raw) {
			if i+6 <= len(raw) && raw[i+1] == 'u' && raw[i+2] == '2' && raw[i+3] == '0' && raw[i+4] == '2' {
				if raw[i+5] == '8' {
					out = append(out, 0xe2, 0x80, 0xa8)
					i += 6
					continue
				}
				if raw[i+5] == '9' {
					out = append(out, 0xe2, 0x80, 0xa9)
					i += 6
					continue
				}
			}
			out = append(out, raw[i], raw[i+1])
			i += 2
			continue
		}
		out = append(out, b)
		i++
	}
	return out
}

// DecodeStrictJSON decodes a single JSON value using json.Decoder with UseNumber()
// and asserts that no trailing tokens follow (second Decode must return io.EOF).
func DecodeStrictJSON(data []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, errors.NewService("invalid-json", 400, "", nil).WithCause(err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, errors.NewService("invalid-json", 400, "trailing json data", nil)
	}
	return v, nil
}

// ParseSafeNonNegInt strictly extracts a non-negative integer in [0, MaxSafeInt].
// Accepts Go integers, finite integral floats, and json.Number values (including exact
// decimal/exponent spellings such as "1.0" and "1e0" verified via math/big.Rat).
// Rejects booleans, strings, nil, negatives, non-integers (e.g. "9007199254740991.4",
// "9007199254740990.5"), and values > MaxSafeInt.
func ParseSafeNonNegInt(v any) (uint64, bool) {
	if v == nil {
		return 0, false
	}
	switch x := v.(type) {
	case int:
		if x < 0 || uint64(x) > MaxSafeInt {
			return 0, false
		}
		return uint64(x), true
	case int8:
		if x < 0 {
			return 0, false
		}
		return uint64(x), true
	case int16:
		if x < 0 {
			return 0, false
		}
		return uint64(x), true
	case int32:
		if x < 0 {
			return 0, false
		}
		return uint64(x), true
	case int64:
		if x < 0 || uint64(x) > MaxSafeInt {
			return 0, false
		}
		return uint64(x), true
	case uint:
		if uint64(x) > MaxSafeInt {
			return 0, false
		}
		return uint64(x), true
	case uint8:
		return uint64(x), true
	case uint16:
		return uint64(x), true
	case uint32:
		return uint64(x), true
	case uint64:
		if x > MaxSafeInt {
			return 0, false
		}
		return x, true
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) || x < 0 || x != math.Trunc(x) || x > float64(MaxSafeInt) {
			return 0, false
		}
		return uint64(x), true
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) || f < 0 || f != math.Trunc(f) || f > float64(MaxSafeInt) {
			return 0, false
		}
		return uint64(f), true
	case json.Number:
		return parseSafeNonNegIntNumber(string(x))
	default:
		return 0, false
	}
}

func parseSafeNonNegIntNumber(s string) (uint64, bool) {
	if !isStrictJSONNumberSyntax(s) {
		return 0, false
	}
	// Fast path: pure ASCII digits without sign/decimal/exponent.
	if u, err := strconv.ParseUint(s, 10, 64); err == nil {
		if u > MaxSafeInt {
			return 0, false
		}
		return u, true
	}
	iVal, ok := parseExactSafeSignedInt(s)
	if !ok || iVal < 0 {
		return 0, false
	}
	return uint64(iVal), true
}

// isStrictJSONNumberSyntax validates RFC 8259 JSON number grammar without regexp overhead.
func isStrictJSONNumberSyntax(s string) bool {
	if len(s) == 0 {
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
		fracStart := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i == fracStart {
			return false
		}
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		expStart := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i == expStart {
			return false
		}
	}
	return i == len(s)
}

// parseExactSafeSignedInt parses a validated JSON number string into an exact integer in
// [-MaxSafeInt, +MaxSafeInt] using math/big.Rat while bounding exponent magnitude first
// so adversarial inputs like "1e100000000" return false in O(len(s)) without allocation.
func parseExactSafeSignedInt(s string) (int64, bool) {
	// Pre-check decimal order of magnitude before invoking big.Rat.
	mantissa := s
	expVal := int64(0)
	if idx := strings.IndexAny(s, "eE"); idx >= 0 {
		mantissa = s[:idx]
		expStr := s[idx+1:]
		ev, err := strconv.ParseInt(expStr, 10, 64)
		if err != nil {
			// Still check if mantissa is identically zero (e.g. 0e99999999999999999999).
			if isAllZeroMantissa(mantissa) {
				return 0, true
			}
			return 0, false
		}
		expVal = ev
	}
	if isAllZeroMantissa(mantissa) {
		return 0, true
	}
	// Compute decimal position of the most-significant non-zero digit.
	m := strings.TrimPrefix(mantissa, "-")
	dot := strings.IndexByte(m, '.')
	var intPart, fracPart string
	if dot >= 0 {
		intPart = m[:dot]
		fracPart = m[dot+1:]
	} else {
		intPart = m
	}
	var msdPos int64
	found := false
	for i := range len(intPart) {
		if intPart[i] != '0' {
			msdPos = int64(len(intPart) - 1 - i)
			found = true
			break
		}
	}
	if !found {
		for i := range len(fracPart) {
			if fracPart[i] != '0' {
				msdPos = -int64(i + 1)
				found = true
				break
			}
		}
	}
	if !found {
		return 0, true
	}
	// Effective base-10 order of magnitude: value is in [10^order, 10^(order+1)).
	// MaxSafeInt = 9,007,199,254,740,991 < 10^16, so order > 15 definitely exceeds MaxSafeInt,
	// and order < 0 is strictly in (0, 1), never an integer.
	if expVal > 1000 || expVal < -1000 {
		order := msdPos + expVal
		if order > 15 || order < 0 {
			return 0, false
		}
	}
	order := msdPos + expVal
	if order > 15 || order < 0 {
		return 0, false
	}

	r, ok := new(big.Rat).SetString(s)
	if !ok || !r.IsInt() {
		return 0, false
	}
	num := r.Num()
	if !num.IsInt64() {
		return 0, false
	}
	v := num.Int64()
	if v > int64(MaxSafeInt) || v < -int64(MaxSafeInt) {
		return 0, false
	}
	return v, true
}

func isAllZeroMantissa(m string) bool {
	for i := range len(m) {
		c := m[i]
		if c >= '1' && c <= '9' {
			return false
		}
	}
	return true
}

// CheckedAddSafeInt adds two safe non-negative integers, returning `503 usage-overflow`
// if either operand or their sum exceeds MaxSafeInt (or overflows uint64).
func CheckedAddSafeInt(a, b uint64) (uint64, error) {
	if a > MaxSafeInt || b > MaxSafeInt || a > MaxSafeInt-b {
		return 0, errors.NewService("usage-overflow", 503, "", nil)
	}
	return a + b, nil
}

// OnlyKeys strictly checks that every key in obj appears in allowed (case-sensitive).
// On any unknown key it returns a 400 ServiceError with errCode.
func OnlyKeys(obj map[string]any, allowed []string, errCode string) error {
	for k := range obj {
		if !slices.Contains(allowed, k) {
			return errors.NewService(errCode, 400, "", nil)
		}
	}
	return nil
}

// DeepCloneJSON returns an independent deep copy of a JSON-shaped Go value tree,
// covering untyped maps/slices (`map[string]any`, `[]any`) as well as typed JSON-compatible
// slices/maps (`[]map[string]any`, `[]string`, `[]byte`, `map[string]string`, and arbitrary
// typed slices/maps/arrays via reflect fallback).
func DeepCloneJSON(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case map[string]any:
		if x == nil {
			return nil
		}
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = DeepCloneJSON(val)
		}
		return out
	case []any:
		if x == nil {
			return nil
		}
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = DeepCloneJSON(item)
		}
		return out
	case []map[string]any:
		if x == nil {
			return nil
		}
		out := make([]map[string]any, len(x))
		for i, item := range x {
			if item == nil {
				continue
			}
			m := make(map[string]any, len(item))
			for k, val := range item {
				m[k] = DeepCloneJSON(val)
			}
			out[i] = m
		}
		return out
	case []string:
		return slices.Clone(x)
	case []byte:
		return bytes.Clone(x)
	case map[string]string:
		return maps.Clone(x)
	case string, bool,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		float32, float64, json.Number:
		return v
	default:
		rv := reflect.ValueOf(v)
		if !rv.IsValid() {
			return nil
		}
		return deepCloneReflectValue(rv).Interface()
	}
}

func deepCloneReflectValue(rv reflect.Value) reflect.Value {
	if !rv.IsValid() {
		return rv
	}
	switch rv.Kind() {
	case reflect.Interface:
		if rv.IsNil() {
			return reflect.Zero(rv.Type())
		}
		cloned := deepCloneReflectValue(rv.Elem())
		out := reflect.New(rv.Type()).Elem()
		out.Set(cloned)
		return out
	case reflect.Slice:
		if rv.IsNil() {
			return rv
		}
		out := reflect.MakeSlice(rv.Type(), rv.Len(), rv.Len())
		for i := range rv.Len() {
			out.Index(i).Set(deepCloneReflectValue(rv.Index(i)))
		}
		return out
	case reflect.Map:
		if rv.IsNil() {
			return rv
		}
		out := reflect.MakeMapWithSize(rv.Type(), rv.Len())
		for iter := rv.MapRange(); iter.Next(); {
			out.SetMapIndex(iter.Key(), deepCloneReflectValue(iter.Value()))
		}
		return out
	case reflect.Array:
		out := reflect.New(rv.Type()).Elem()
		for i := range rv.Len() {
			out.Index(i).Set(deepCloneReflectValue(rv.Index(i)))
		}
		return out
	default:
		return rv
	}
}

// SHA256Hex returns the lowercase 64-character hexadecimal SHA-256 digest of b.
func SHA256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
