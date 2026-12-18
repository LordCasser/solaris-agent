// Package tools implements Solaris Go SDK's L4.0 runtime tool infrastructure:
// cached JSON Schema validation (santhosh-tekuri/jsonschema/v6), tool argument persistence
// and BatchAdmit Commit 1 budget selection, content-addressed evidence & p1 continuation
// paging, validated multimodal image artifacts, adaptive tool output projection, bounded
// error receipts, all 17 built-in system tool declarations, and pre-dispatch rechecks.
package tools

import (
	"encoding/json"
	stderrors "errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const (
	maxCachedSchemas   = 4096
	maxNumberExponent  = 1000
	schemaBaseURLProto = "https://solaris.local/schema/"
)

// SchemaViolation describes a single JSON Schema constraint violation with a `$`-rooted JSON path.
type SchemaViolation struct {
	Field   string
	Message string
}

type schemaCache struct {
	mu      sync.RWMutex
	entries map[string]*jsonschema.Schema
}

var compiledSchemas = schemaCache{
	entries: make(map[string]*jsonschema.Schema),
}

// CompileSchema compiles schema against JSON Schema Draft 2020-12 (or the schema's declared
// `$schema` metaschema) with external URL/file loading disabled, caching the compiled *Schema
// by canonical JSON SHA-256 so repeated tool calls incur zero re-compilation overhead.
func CompileSchema(schema map[string]any) (*jsonschema.Schema, error) {
	if schema == nil {
		return nil, errors.NewService("invalid-schema", 400, "schema must be a JSON object", nil)
	}
	canonical, err := util.CanonicalJSONBytes(schema)
	if err != nil {
		return nil, errors.NewService("invalid-schema", 400, "schema is not valid JSON", nil).WithCause(err)
	}
	key := util.SHA256Hex(canonical)

	compiledSchemas.mu.RLock()
	if cached, ok := compiledSchemas.entries[key]; ok {
		compiledSchemas.mu.RUnlock()
		return cached, nil
	}
	compiledSchemas.mu.RUnlock()

	doc, err := util.DecodeStrictJSON(canonical)
	if err != nil {
		return nil, errors.NewService("invalid-schema", 400, "schema is not valid JSON", nil).WithCause(err)
	}

	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft2020)
	// Disable external filesystem/network $ref loading so untrusted schemas cannot touch disk.
	compiler.UseLoader(nil)

	resourceURL := schemaBaseURLProto + key + ".json"
	if err := compiler.AddResource(resourceURL, doc); err != nil {
		return nil, errors.NewService("invalid-schema", 400, err.Error(), nil).WithCause(err)
	}
	compiled, err := compiler.Compile(resourceURL)
	if err != nil {
		return nil, errors.NewService("invalid-schema", 400, err.Error(), nil).WithCause(err)
	}

	compiledSchemas.mu.Lock()
	defer compiledSchemas.mu.Unlock()
	if existing, ok := compiledSchemas.entries[key]; ok {
		return existing, nil
	}
	if len(compiledSchemas.entries) >= maxCachedSchemas {
		clear(compiledSchemas.entries)
	}
	compiledSchemas.entries[key] = compiled
	return compiled, nil
}

// ValidateSchemaDefinition verifies that schema is a valid JSON Schema document
// (metaschema-checked, no external $ref loading).
func ValidateSchemaDefinition(schema map[string]any) error {
	_, err := CompileSchema(schema)
	return err
}

// ValidateAgainstSchema validates value against schema using the cached compiled JSON Schema,
// preserving json.Number fidelity so exact integer vs fractional numbers (e.g. 9007199254740991.4
// or 9007199254740993) are checked without float64 rounding loss.
func ValidateAgainstSchema(schema map[string]any, value any) error {
	compiled, err := CompileSchema(schema)
	if err != nil {
		return err
	}
	normalized, err := normalizeValueForSchema(value)
	if err != nil {
		return err
	}
	if err := compiled.Validate(normalized); err != nil {
		violation := extractSchemaViolation(err)
		return errors.NewService(
			"invalid-arguments",
			400,
			fmt.Sprintf("%s: %s", violation.Field, violation.Message),
			map[string]any{"field": violation.Field},
		).WithCause(err)
	}
	return nil
}

// ArgumentViolation validates value against schema and returns the first structured
// SchemaViolation (or nil when valid). Returns an error if schema itself is invalid.
func ArgumentViolation(schema map[string]any, value any) (*SchemaViolation, error) {
	compiled, err := CompileSchema(schema)
	if err != nil {
		return nil, err
	}
	normalized, err := normalizeValueForSchema(value)
	if err != nil {
		return &SchemaViolation{Field: "$", Message: err.Error()}, nil
	}
	if verr := compiled.Validate(normalized); verr != nil {
		v := extractSchemaViolation(verr)
		return &v, nil
	}
	return nil, nil
}

// normalizeValueForSchema converts Go values into jsonschema/v6-compatible JSON values
// while strictly preserving json.Number without float64 conversion and rejecting NaN/Inf
// or malformed/extreme-exponent json.Number values.
func normalizeValueForSchema(v any) (any, error) {
	switch x := v.(type) {
	case nil, bool, string,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64:
		return x, nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil, errors.NewService("invalid-arguments", 400, "non-finite number", map[string]any{"field": "$"})
		}
		return x, nil
	case float32:
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return nil, errors.NewService("invalid-arguments", 400, "non-finite number", map[string]any{"field": "$"})
		}
		return x, nil
	case json.Number:
		if !isSafeJSONNumberForSchema(string(x)) {
			return nil, errors.NewService("invalid-arguments", 400, "invalid JSON number", map[string]any{"field": "$"})
		}
		return x, nil
	case json.RawMessage:
		if len(x) == 0 {
			return nil, nil
		}
		decoded, err := util.DecodeStrictJSON(x)
		if err != nil {
			return nil, errors.NewService("invalid-arguments", 400, "invalid JSON", map[string]any{"field": "$"}).WithCause(err)
		}
		return normalizeValueForSchema(decoded)
	case map[string]any:
		if x == nil {
			return nil, nil
		}
		out := make(map[string]any, len(x))
		for k, val := range x {
			nv, err := normalizeValueForSchema(val)
			if err != nil {
				return nil, err
			}
			out[k] = nv
		}
		return out, nil
	case map[string]string:
		if x == nil {
			return nil, nil
		}
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = val
		}
		return out, nil
	case []any:
		if x == nil {
			return nil, nil
		}
		out := make([]any, len(x))
		for i, item := range x {
			nv, err := normalizeValueForSchema(item)
			if err != nil {
				return nil, err
			}
			out[i] = nv
		}
		return out, nil
	case []string:
		if x == nil {
			return nil, nil
		}
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = item
		}
		return out, nil
	default:
		raw, err := util.MarshalNoEscape(v)
		if err != nil {
			return nil, errors.NewService("invalid-arguments", 400, "value is not JSON-serializable", map[string]any{"field": "$"}).WithCause(err)
		}
		decoded, err := util.DecodeStrictJSON(raw)
		if err != nil {
			return nil, errors.NewService("invalid-arguments", 400, "value is not valid JSON", map[string]any{"field": "$"}).WithCause(err)
		}
		return normalizeValueForSchema(decoded)
	}
}

// isSafeJSONNumberForSchema validates RFC 8259 JSON number grammar and bounds decimal
// exponent magnitude so big.Rat inside jsonschema/v6 cannot OOM on adversarial inputs.
func isSafeJSONNumberForSchema(s string) bool {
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
		expSignStart := i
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
		ev, err := strconv.ParseInt(s[expSignStart:i], 10, 64)
		if err != nil || ev > maxNumberExponent || ev < -maxNumberExponent {
			return false
		}
	}
	return i == len(s)
}

func extractSchemaViolation(err error) SchemaViolation {
	var verr *jsonschema.ValidationError
	if !stderrors.As(err, &verr) {
		return SchemaViolation{Field: "$", Message: err.Error()}
	}
	leaf := firstLeafValidationError(verr)
	field := formatInstanceLocation(leaf.InstanceLocation)
	rawMsg := leaf.Error()
	msg := rawMsg
	if _, after, ok := strings.Cut(rawMsg, ": "); ok && after != "" {
		msg = after
	}
	return SchemaViolation{
		Field:   field,
		Message: msg,
	}
}

func firstLeafValidationError(ve *jsonschema.ValidationError) *jsonschema.ValidationError {
	cur := ve
	for len(cur.Causes) > 0 {
		cur = cur.Causes[0]
	}
	return cur
}

func formatInstanceLocation(loc []string) string {
	if len(loc) == 0 {
		return "$"
	}
	var b strings.Builder
	b.WriteByte('$')
	for _, seg := range loc {
		if isDigits(seg) {
			b.WriteByte('[')
			b.WriteString(seg)
			b.WriteByte(']')
		} else if isSimpleIdent(seg) {
			b.WriteByte('.')
			b.WriteString(seg)
		} else {
			b.WriteByte('[')
			b.Write(util.EncodeJSONString(nil, seg))
			b.WriteByte(']')
		}
	}
	return b.String()
}

func isDigits(s string) bool {
	if len(s) == 0 {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isSimpleIdent(s string) bool {
	if len(s) == 0 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if i == 0 {
			if !((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_') {
				return false
			}
		} else if !((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_') {
			return false
		}
	}
	return true
}
