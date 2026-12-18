package wire

import (
	"encoding/json"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/projection"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// Shared wire transport & semantic limits across all 3 built-in streaming protocols.
const (
	StreamChunk         = 8_192
	MaxToolCalls        = 64
	NonSSELimit         = 65_536
	NonOKErrorBodyLimit = 65_536
	MaxStreamBytes      = 67_108_864

	mib            uint64 = 1024 * 1024
	SemanticFloor  uint64 = mib
	SemanticCap    uint64 = 8 * mib
	TransportFloor uint64 = 4 * mib
	TransportCap   uint64 = 64 * mib
)

// TokenClass maps a closed list of upstream error code/type tokens to a Solaris ModelError class.
type TokenClass struct {
	Tokens    []string
	Code      string
	Retryable bool
}

var (
	contextOverflowCodes = []string{
		"context_length_exceeded",
		"context_overflow",
		"model_context_window_exceeded",
	}

	genericOverflowErrorTypes = []string{
		"invalid_request_error",
		"invalid_request",
		"request_too_large",
		"bad_request",
		"api_error",
	}

	highConfidenceOverflowPhrases = []string{
		"context length exceeded",
		"maximum context length",
		"prompt is too long",
		"exceeds the context window",
		"exceeds context limit",
		"exceed context limit",
		"context window exceeded",
		"input is too long",
	}

	guardedOverflowPhrases = []string{
		"too many tokens",
		"token limit exceeded",
		"request too large",
	}

	sizeGuardedOverflowPhrases = []string{
		"request exceeds the maximum size",
		"request size exceeds",
	}

	contextEvidenceWords = []string{
		"token",
		"context",
		"prompt",
	}

	// OverflowExclusionTokens are checked FIRST before any context-overflow phrase match
	// to prevent rate-limit, quota, and max-output-token errors from misclassifying.
	OverflowExclusionTokens = []string{
		"per minute",
		"tpm",
		"rpm",
		"daily",
		"quota",
		"max_tokens",
		"max_output_tokens",
		"max_completion_tokens",
	}

	// TokenClasses is the ordered wire error token classification table:
	// context-overflow (3), auth (6), rate-limit/concurrency (11), retryable transport (10),
	// and ambiguous non-retryable `api_error` -> `model-error` (1).
	// Explicitly excludes Google/Gemini gRPC status tokens.
	TokenClasses = []TokenClass{
		{
			Tokens:    contextOverflowCodes,
			Code:      "context-overflow",
			Retryable: false,
		},
		{
			Tokens: []string{
				"authentication_error",
				"permission_error",
				"invalid_api_key",
				"invalid_authentication",
				"permission_denied",
				"access_denied",
			},
			Code:      "model-auth",
			Retryable: false,
		},
		{
			Tokens: []string{
				"rate_limit_exceeded",
				"rate_limit_error",
				"rate_limit",
				"too_many_requests",
				"insufficient_quota",
				"concurrency_limit",
				"concurrency_limit_exceeded",
				"concurrency_exceeded",
				"too_many_concurrent_requests",
				"concurrent_requests",
				"request_concurrency_exceeded",
			},
			Code:      "rate-limit",
			Retryable: true,
		},
		{
			Tokens: []string{
				"server_error",
				"internal_error",
				"internal_server_error",
				"bad_gateway",
				"service_unavailable",
				"gateway_timeout",
				"upstream_error",
				"overloaded",
				"overloaded_error",
				"engine_overloaded",
			},
			Code:      "transport",
			Retryable: true,
		},
		{
			Tokens:    []string{"api_error"},
			Code:      "model-error",
			Retryable: false,
		},
	}
)

// IsContextOverflow classifies upstream error message prose in memory.
// Checks OverflowExclusionTokens FIRST before high-confidence, guarded, or size-guarded phrases.
func IsContextOverflow(msg string) bool {
	if msg == "" {
		return false
	}
	lower := strings.ToLower(msg)
	for _, guard := range OverflowExclusionTokens {
		if strings.Contains(lower, guard) {
			return false
		}
	}
	for _, phrase := range highConfidenceOverflowPhrases {
		if strings.Contains(lower, phrase) {
			return true
		}
	}
	if strings.Contains(lower, " tokens >") && (strings.Contains(lower, "maximum") || strings.Contains(lower, "limit")) {
		return true
	}
	for _, phrase := range guardedOverflowPhrases {
		if strings.Contains(lower, phrase) {
			return true
		}
	}
	for _, phrase := range sizeGuardedOverflowPhrases {
		if strings.Contains(lower, phrase) {
			for _, word := range contextEvidenceWords {
				if strings.Contains(lower, word) {
					return true
				}
			}
		}
	}
	return false
}

func declaredPositiveInt(v any) (uint64, bool) {
	n, ok := util.ParseSafeNonNegInt(v)
	return n, ok && n >= 1
}

// StreamLimits computes (semanticLimit, transportLimit) from the selected catalog model entry
// and requested maxOutputTokens.
func StreamLimits(entry map[string]any, maxOutputTokens uint64) (semanticLimit, transportLimit uint64) {
	var maxOut uint64
	var hasMaxOut bool
	if entry != nil {
		if n, ok := declaredPositiveInt(entry["maxOutputTokens"]); ok {
			maxOut = n
			hasMaxOut = true
		}
	}
	if !hasMaxOut && maxOutputTokens >= 1 && maxOutputTokens <= util.MaxSafeInt {
		maxOut = maxOutputTokens
		hasMaxOut = true
	}
	var ctxTok uint64
	var hasCtx bool
	if entry != nil {
		if n, ok := declaredPositiveInt(entry["contextTokens"]); ok {
			ctxTok = n
			hasCtx = true
		}
	}
	var tokens uint64
	switch {
	case hasMaxOut && hasCtx:
		tokens = min(maxOut, ctxTok)
	case hasMaxOut:
		tokens = maxOut
	case hasCtx:
		tokens = ctxTok
	}
	scaled := saturatingMulUint64(tokens, 4)
	semanticLimit = min(SemanticCap, max(SemanticFloor, scaled))

	if entry != nil {
		if explicit, ok := declaredPositiveInt(entry["streamByteLimit"]); ok {
			return semanticLimit, explicit
		}
	}
	transportLimit = min(TransportCap, max(TransportFloor, saturatingMulUint64(semanticLimit, 8)))
	return semanticLimit, transportLimit
}

func saturatingMulUint64(a, b uint64) uint64 {
	if a == 0 || b == 0 {
		return 0
	}
	if a > ^uint64(0)/b {
		return ^uint64(0)
	}
	return a * b
}

// AddSemantic increments semantic output byte count and fails with non-retryable
// `model-output-too-large` once limit is exceeded.
func AddSemantic(total uint64, value string, limit uint64) (uint64, error) {
	next := saturatingAddUint64(total, uint64(len(value)))
	if next > limit {
		return 0, errors.NewModel("model-output-too-large", false, "", nil)
	}
	return next, nil
}

// UniqueWireModel resolves a unique catalog model entry from provider["models"] matching wireModel
// by `wireModelId` (falling back to `id`). Returns `400 invalid-model` when multiple catalog
// entries share the same wireModelId.
func UniqueWireModel(provider map[string]any, wireModel string) (map[string]any, error) {
	if provider == nil || wireModel == "" {
		return nil, nil
	}
	models := projection.MapSlice(provider["models"])
	var found map[string]any
	for _, entry := range models {
		name := projection.StringField(entry, "wireModelId")
		if name == "" {
			name = projection.StringField(entry, "id")
		}
		if name == wireModel {
			if found != nil {
				return nil, errors.NewService("invalid-model", 400, "", nil)
			}
			found = entry
		}
	}
	return found, nil
}

// ParseJSONObjectFrame parses an SSE event data payload strictly as a finite RFC 8259 JSON object.
func ParseJSONObjectFrame(data string) (map[string]any, error) {
	if !utf8.ValidString(data) {
		body, trunc := boundRawBodyString(data, errors.MaxRawErrorBodyBytes)
		return nil, errors.InvalidStreamError("malformed-json").WithRaw(&errors.UpstreamRawError{
			Body:      body,
			Truncated: trunc,
		})
	}
	parsed, err := util.DecodeStrictJSON([]byte(data))
	if err != nil || !hasOnlyFiniteJSONNumbers(parsed) {
		body, trunc := boundRawBodyString(data, errors.MaxRawErrorBodyBytes)
		return nil, errors.InvalidStreamError("malformed-json").WithRaw(&errors.UpstreamRawError{
			Body:      body,
			Truncated: trunc,
		})
	}
	obj, ok := parsed.(map[string]any)
	if !ok || obj == nil {
		body, trunc := boundRawBodyString(data, errors.MaxRawErrorBodyBytes)
		var rawJSON any
		if !trunc {
			rawJSON = parsed
		}
		return nil, errors.InvalidStreamError("non-object-frame").WithRaw(&errors.UpstreamRawError{
			Body:      body,
			Truncated: trunc,
			JSON:      rawJSON,
		})
	}
	return obj, nil
}

func hasOnlyFiniteJSONNumbers(v any) bool {
	switch x := v.(type) {
	case nil, bool, string, int, int64, uint64:
		return true
	case float64:
		return !math.IsNaN(x) && !math.IsInf(x, 0)
	case json.Number:
		f, err := strconv.ParseFloat(string(x), 64)
		return err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	case []any:
		for _, item := range x {
			if !hasOnlyFiniteJSONNumbers(item) {
				return false
			}
		}
		return true
	case map[string]any:
		for _, val := range x {
			if !hasOnlyFiniteJSONNumbers(val) {
				return false
			}
		}
		return true
	default:
		return true
	}
}

// MergeToolIdentity idempotently merges a tool call identity field (`id`, `itemId`, `callId`, `name`).
// Empty incoming values are no-ops; repeated identical values are no-ops; conflicting non-empty
// values fail with `invalid-stream` (`conflicting-tool-identity`).
func MergeToolIdentity(existing *string, incoming string) error {
	if incoming == "" {
		return nil
	}
	if *existing == "" {
		*existing = incoming
		return nil
	}
	if *existing == incoming {
		return nil
	}
	return errors.InvalidStreamError("conflicting-tool-identity")
}

// ==================== Unified Error Envelope Extraction & Classification ====================

// ExtractErrorObject extracts an error object from a JSON object body (never accepts top-level arrays).
// Precedence:
//  1. `body.error` is an object -> isFlatEnvelope=false
//  2. `body.error` is a non-empty array whose first item is an object -> isFlatEnvelope=false
//  3. `body.errors` is a non-empty array whose first item is an object -> isFlatEnvelope=false
//  4. `body.type == "error"` -> isFlatEnvelope=true
//  5. Only when allowFlatFallback==true (non-2xx HTTP): body itself -> isFlatEnvelope=false
func ExtractErrorObject(body any, allowFlatFallback bool) (obj map[string]any, isFlatEnvelope bool, ok bool) {
	m, isObj := body.(map[string]any)
	if !isObj || m == nil {
		return nil, false, false
	}
	if errObj, isMap := m["error"].(map[string]any); isMap && errObj != nil {
		return errObj, false, true
	}
	if arr := projection.MapSlice(m["error"]); len(arr) > 0 {
		// Only match when raw element 0 is actually an object.
		if firstIsObject(m["error"]) {
			return arr[0], false, true
		}
	}
	if arr := projection.MapSlice(m["errors"]); len(arr) > 0 {
		if firstIsObject(m["errors"]) {
			return arr[0], false, true
		}
	}
	if projection.StringField(m, "type") == "error" {
		return m, true, true
	}
	if allowFlatFallback {
		return m, false, true
	}
	return nil, false, false
}

func firstIsObject(v any) bool {
	switch a := v.(type) {
	case []map[string]any:
		return len(a) > 0 && a[0] != nil
	case []any:
		if len(a) == 0 {
			return false
		}
		m, ok := a[0].(map[string]any)
		return ok && m != nil
	default:
		return false
	}
}

func truthyJSON(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case bool:
		return x
	case string:
		return x != ""
	case int:
		return x != 0
	case int64:
		return x != 0
	case uint64:
		return x != 0
	case float64:
		return x != 0 && !math.IsNaN(x)
	case json.Number:
		f, err := strconv.ParseFloat(string(x), 64)
		return err == nil && f != 0 && !math.IsNaN(f)
	default:
		return true
	}
}

// DetectSSEErrorFrame reports whether an SSE JSON object frame is a wire error frame.
// Matches any structured error envelope OR any truthy non-null `raw["error"]`.
func DetectSSEErrorFrame(raw map[string]any) bool {
	if _, _, ok := ExtractErrorObject(raw, false); ok {
		return true
	}
	if raw == nil {
		return false
	}
	errVal, exists := raw["error"]
	return exists && truthyJSON(errVal)
}

func statusNumber(v any) (int, bool) {
	if v == nil {
		return 0, false
	}
	var n uint64
	switch x := v.(type) {
	case string:
		if !isAllASCIIDigits(x) {
			return 0, false
		}
		u, err := strconv.ParseUint(x, 10, 16)
		if err != nil {
			return 0, false
		}
		n = u
	default:
		u, ok := util.ParseSafeNonNegInt(v)
		if !ok {
			return 0, false
		}
		n = u
	}
	if n < 100 || n > 599 {
		return 0, false
	}
	return int(n), true
}

func isNumericJSONCode(v any) bool {
	switch v.(type) {
	case json.Number, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		return true
	default:
		return false
	}
}

func isOverflowEligibleErrorObject(errObj map[string]any, isFlatEnvelope bool) bool {
	if st, ok := statusNumber(errObj["code"]); ok && (st == 401 || st == 403 || st == 429 || st >= 500) {
		return false
	}
	if isNumericJSONCode(errObj["code"]) {
		u, ok := util.ParseSafeNonNegInt(errObj["code"])
		if !ok || (u != 400 && u != 413) {
			return false
		}
	}
	candidates := [3]string{
		projection.StringField(errObj, "code"),
		projection.StringField(errObj, "error_type"),
		projection.StringField(errObj, "type"),
	}
	if isFlatEnvelope && candidates[2] == "error" {
		candidates[2] = ""
	}
	for _, cand := range candidates {
		if cand == "" || cand == "400" || cand == "413" {
			continue
		}
		if !slices.Contains(genericOverflowErrorTypes, strings.ToLower(cand)) {
			return false
		}
	}
	return IsContextOverflow(projection.StringField(errObj, "message"))
}

// ClassifyResponseError maps an HTTP non-OK status and optional context overflow code to a ModelError.
// HTTP 407 always fast-returns non-retryable `invalid-request` with zero details.
func ClassifyResponseError(status int, code string) *errors.ModelError {
	if status == 407 {
		return errors.NewModel("invalid-request", false, "", nil)
	}
	if code != "" && slices.Contains(contextOverflowCodes, code) {
		return errors.NewModel("context-overflow", false, "", nil)
	}
	switch {
	case status == 401 || status == 403:
		return errors.NewModel("model-auth", false, "", nil)
	case status == 429:
		return errors.NewModel("rate-limit", true, "", nil)
	case status >= 500:
		return errors.NewModel("transport", true, "", nil)
	default:
		return errors.NewModel("invalid-request", false, "", nil)
	}
}

func lookupTokenClass(errObj map[string]any, isFlatEnvelope bool) (code string, retryable bool, ok bool) {
	candidates := [3]string{
		projection.StringField(errObj, "code"),
		projection.StringField(errObj, "error_type"),
		projection.StringField(errObj, "type"),
	}
	if isFlatEnvelope && candidates[2] == "error" {
		candidates[2] = ""
	}
	for _, tc := range TokenClasses {
		for _, cand := range candidates {
			if cand != "" && slices.Contains(tc.Tokens, cand) {
				return tc.Code, tc.Retryable, true
			}
		}
	}
	return "", false, false
}

// tokenShaped validates `^[A-Za-z0-9_.:-]{1,64}$` (NO `/`).
func tokenShaped(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	for i := range len(s) {
		b := s[i]
		if (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') ||
			b == '_' || b == '.' || b == ':' || b == '-' {
			continue
		}
		return false
	}
	return true
}

func extractErrorMessage(errObj map[string]any) string {
	if msg := errors.TruncateUpstreamMessage(projection.StringField(errObj, "message"), errors.MaxUpstreamMessageBytes); msg != "" {
		return msg
	}
	return errors.TruncateUpstreamMessage(projection.StringField(errObj, "detail"), errors.MaxUpstreamMessageBytes)
}

func extractUpstream(errObj map[string]any, isFlatEnvelope bool) map[string]any {
	if errObj == nil {
		return nil
	}
	up := make(map[string]any, 3)

	var typ string
	if isFlatEnvelope {
		if et := projection.StringField(errObj, "error_type"); tokenShaped(et) {
			typ = et
		} else if c := projection.StringField(errObj, "code"); !isAllASCIIDigits(c) && tokenShaped(c) {
			typ = c
		}
	} else {
		if t := projection.StringField(errObj, "type"); tokenShaped(t) {
			typ = t
		} else if et := projection.StringField(errObj, "error_type"); tokenShaped(et) {
			typ = et
		}
	}
	if typ != "" {
		up["type"] = typ
	}
	if c := projection.StringField(errObj, "code"); c != "" && !isAllASCIIDigits(c) && tokenShaped(c) && c != typ {
		up["code"] = c
	}
	if msg := extractErrorMessage(errObj); msg != "" {
		up["message"] = msg
	}
	if len(up) == 0 {
		return nil
	}
	return up
}

func modelErrorWithDetails(code string, retryable bool, status *int, upstream map[string]any) *errors.ModelError {
	var raw map[string]any
	if status != nil || len(upstream) > 0 {
		raw = make(map[string]any, 2)
		if status != nil {
			raw["status"] = uint64(*status)
		}
		if len(upstream) > 0 {
			raw["upstream"] = upstream
		}
	}
	return errors.NewModel(code, retryable, "", errors.PublicDiagnostics(code, raw))
}

func classifyNonSSEErrorObject(status int, errObj map[string]any, isFlatEnvelope bool, started time.Time, countedBytes uint64) *errors.ModelError {
	upstream := extractUpstream(errObj, isFlatEnvelope)
	code, retryable, exactOK := lookupTokenClass(errObj, isFlatEnvelope)
	if exactOK && code != "model-error" {
		if code == "transport" {
			return attachTransportError("non-sse-error-token", started, &countedBytes, nil, upstream)
		}
		return modelErrorWithDetails(code, retryable, nil, upstream)
	}
	if isOverflowEligibleErrorObject(errObj, isFlatEnvelope) {
		return modelErrorWithDetails("context-overflow", false, nil, upstream)
	}
	if exactOK {
		return modelErrorWithDetails(code, retryable, nil, upstream)
	}
	if embedded, ok := statusNumber(errObj["code"]); ok && (embedded == 401 || embedded == 403 || embedded == 429 || embedded >= 500) {
		failure := ClassifyResponseError(embedded, "")
		if failure.Code == "transport" {
			return attachTransportError("non-sse-embedded-status", started, &countedBytes, &embedded, upstream)
		}
		return modelErrorWithDetails(failure.Code, failure.Retryable, &embedded, upstream)
	}
	failure := ClassifyResponseError(status, "")
	return modelErrorWithDetails(failure.Code, failure.Retryable, nil, upstream)
}

func hasExactStructuredToken(errObj map[string]any, isFlatEnvelope bool, target string) bool {
	if errObj == nil {
		return false
	}
	typeCandidate := projection.StringField(errObj, "type")
	if isFlatEnvelope && typeCandidate == "error" {
		typeCandidate = ""
	}
	candidates := [3]string{
		projection.StringField(errObj, "code"),
		projection.StringField(errObj, "error_type"),
		typeCandidate,
	}
	return slices.Contains(candidates[:], target)
}

func classifyStreamErrorObject(errObj map[string]any, isFlatEnvelope bool, started time.Time, countedBytes uint64) *errors.ModelError {
	upstream := extractUpstream(errObj, isFlatEnvelope)
	code, retryable, exactOK := lookupTokenClass(errObj, isFlatEnvelope)
	if exactOK && code != "model-error" {
		if code == "transport" {
			return attachTransportError("sse-error-token", started, &countedBytes, nil, upstream)
		}
		return modelErrorWithDetails(code, retryable, nil, upstream)
	}
	if isOverflowEligibleErrorObject(errObj, isFlatEnvelope) {
		return modelErrorWithDetails("context-overflow", false, nil, upstream)
	}
	if !exactOK {
		if embedded, ok := statusNumber(errObj["code"]); ok && (embedded == 401 || embedded == 403 || embedded == 429 || embedded >= 500) {
			failure := ClassifyResponseError(embedded, "")
			if failure.Code == "transport" {
				return attachTransportError("sse-embedded-status", started, &countedBytes, &embedded, upstream)
			}
			return modelErrorWithDetails(failure.Code, failure.Retryable, &embedded, upstream)
		}
		if hasExactStructuredToken(errObj, isFlatEnvelope, "provider_protocol_error") {
			return attachTransportError("sse-error-token", started, &countedBytes, nil, upstream)
		}
		code = "model-error"
		retryable = false
	}
	return modelErrorWithDetails(code, retryable, nil, upstream)
}

// ClassifySSEErrorFrame classifies a full SSE JSON error frame using unified envelope extraction.
func ClassifySSEErrorFrame(raw map[string]any, started time.Time, countedBytes uint64) *errors.ModelError {
	var failure *errors.ModelError
	if errObj, isFlat, ok := ExtractErrorObject(raw, false); ok {
		failure = classifyStreamErrorObject(errObj, isFlat, started, countedBytes)
	} else if raw != nil {
		if v, exists := raw["error"]; exists && truthyJSON(v) {
			failure = errors.NewModel("model-error", false, "", nil)
		} else {
			failure = classifyStreamErrorObject(raw, true, started, countedBytes)
		}
	} else {
		failure = errors.NewModel("model-error", false, "", nil)
	}
	if raw != nil {
		if encoded, err := util.MarshalNoEscape(raw); err == nil {
			if len(encoded) <= errors.MaxRawErrorBodyBytes {
				failure.WithRaw(&errors.UpstreamRawError{JSON: raw})
			} else {
				body, trunc := boundRawBodyBytes(encoded, errors.MaxRawErrorBodyBytes, false)
				failure.WithRaw(&errors.UpstreamRawError{
					Body:      body,
					Truncated: trunc,
				})
			}
		}
	}
	return failure
}

func boundedText(sample []byte, limit int, truncated bool) (string, bool) {
	if len(sample) > limit {
		sample = sample[:limit]
	}
	if utf8.Valid(sample) {
		return string(sample), true
	}
	if truncated {
		// Trim up to 3 trailing incomplete UTF-8 bytes caused by cap truncation.
		for trim := 1; trim <= 3 && trim <= len(sample); trim++ {
			cand := sample[:len(sample)-trim]
			if utf8.Valid(cand) && isValidUTF8Prefix(sample[len(sample)-trim:]) {
				return string(cand), true
			}
		}
	}
	return "", false
}

// firstJSONObject strictly requires byte 0 == '{' (no leading whitespace stripping, no Gemini '[' array).
func firstJSONObject(text string) (map[string]any, bool) {
	if len(text) == 0 || text[0] != '{' {
		return nil, false
	}
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, false
	}
	obj, ok := v.(map[string]any)
	return obj, ok && obj != nil
}

func invalidStreamSeen(status int, parsed map[string]any) *errors.ModelError {
	details := map[string]any{"status": uint64(status)}
	if parsed != nil {
		if tok := projection.StringField(parsed, "error"); tokenShaped(tok) {
			details["code"] = tok
		} else if tok := projection.StringField(parsed, "code"); tokenShaped(tok) {
			details["code"] = tok
		}
	}
	return errors.NewModel("invalid-stream", false, "", details)
}

// ClassifyNonSSEError classifies a 2xx non-SSE response body (bounded to NonSSELimit, strict byte-0 '{').
func ClassifyNonSSEError(status int, sample []byte, truncated bool, started time.Time, countedBytes uint64) *errors.ModelError {
	var parsed map[string]any
	if txt, ok := boundedText(sample, NonSSELimit, truncated); ok {
		if obj, ok := firstJSONObject(txt); ok {
			parsed = obj
		}
	}
	var failure *errors.ModelError
	if parsed != nil {
		if errObj, isFlat, ok := ExtractErrorObject(parsed, false); ok {
			failure = classifyNonSSEErrorObject(status, errObj, isFlat, started, countedBytes)
		}
	}
	if failure == nil {
		failure = invalidStreamSeen(status, parsed)
	}
	rawBody, isTrunc := boundRawBodyBytes(sample, errors.MaxRawErrorBodyBytes, truncated)
	failure.WithRaw(&errors.UpstreamRawError{
		HTTPStatus: intPtr(status),
		Body:       rawBody,
		Truncated:  isTrunc,
		JSON:       decodeRawJSON(rawBody, isTrunc),
	})
	return failure
}

func hasASCIIFoldPrefix(s, lowerPrefix string) bool {
	if len(s) < len(lowerPrefix) {
		return false
	}
	for i := range len(lowerPrefix) {
		b := s[i]
		if b >= 'A' && b <= 'Z' {
			b += 'a' - 'A'
		}
		if b != lowerPrefix[i] {
			return false
		}
	}
	return true
}

func isHTMLPrefix(trimmed string) bool {
	return hasASCIIFoldPrefix(trimmed, "<!doctype") || hasASCIIFoldPrefix(trimmed, "<html")
}

// IsJSONContentType reports whether raw Content-Type has media essence `application/json`
// or ends with `+json` (ASCII case-insensitive, before `;`).
func IsJSONContentType(raw string) bool {
	essence, _, _ := strings.Cut(raw, ";")
	essence = strings.ToLower(strings.TrimSpace(essence))
	return essence == "application/json" || strings.HasSuffix(essence, "+json")
}

// InspectNon2xxBody inspects up to NonOKErrorBodyLimit (64 KiB) bytes of a non-2xx HTTP error body
// (excluding HTTP 407) to extract any context-overflow code and bounded upstream diagnostics.
// Truncated or malformed JSON-like responses NEVER fall back to plain-text overflow matching or
// `upstream.message`; only genuine non-JSON, non-HTML plain text falls back.
func InspectNon2xxBody(status int, contentType string, bodyBuf []byte) (contextCode string, upstream map[string]any) {
	if status == 407 || len(bodyBuf) == 0 {
		return "", nil
	}
	if len(bodyBuf) <= NonOKErrorBodyLimit && utf8.Valid(bodyBuf) {
		if parsed, err := util.DecodeStrictJSON(bodyBuf); err == nil {
			errObj, isFlat, ok := ExtractErrorObject(parsed, true)
			if !ok {
				return "", nil
			}
			upstream = extractUpstream(errObj, isFlat)
			candidates := [3]string{
				projection.StringField(errObj, "code"),
				projection.StringField(errObj, "error_type"),
				projection.StringField(errObj, "type"),
			}
			if isFlat && candidates[2] == "error" {
				candidates[2] = ""
			}
			for _, cand := range candidates {
				if cand != "" && slices.Contains(contextOverflowCodes, cand) {
					return cand, upstream
				}
			}
			if status == 400 || status == 413 {
				code, _, exactOK := lookupTokenClass(errObj, isFlat)
				isSpecificNonOverflow := exactOK && code != "model-error"
				if !isSpecificNonOverflow && isOverflowEligibleErrorObject(errObj, isFlat) {
					return "context_overflow", upstream
				}
			}
			return "", upstream
		}
	}
	// Never treat truncated or malformed JSON-like responses as plain text.
	if IsJSONContentType(contentType) {
		return "", nil
	}
	truncated := len(bodyBuf) > NonOKErrorBodyLimit
	txt, ok := boundedText(bodyBuf, NonOKErrorBodyLimit, truncated)
	if !ok {
		return "", nil
	}
	trimmed := strings.TrimSpace(strings.TrimPrefix(txt, "\uFEFF"))
	if trimmed == "" || trimmed[0] == '{' || trimmed[0] == '[' || isHTMLPrefix(trimmed) {
		return "", nil
	}
	// Genuine non-JSON, non-HTML plain-text fallback.
	if (status == 400 || status == 413) && IsContextOverflow(trimmed) {
		contextCode = "context_overflow"
	}
	if msg := errors.TruncateUpstreamMessage(trimmed, errors.MaxUpstreamMessageBytes); msg != "" {
		upstream = map[string]any{"message": msg}
	}
	return contextCode, upstream
}

// ExtractNon2xxContextCode inspects up to NonOKErrorBodyLimit bytes of a non-2xx HTTP error body
// for a context-overflow code or eligible overflow message (incl. genuine plain-text 400/413 fallback).
func ExtractNon2xxContextCode(status int, bodyBuf []byte) string {
	code, _ := InspectNon2xxBody(status, "", bodyBuf)
	return code
}

// IsSSEContentType reports whether raw Content-Type has media essence `text/event-stream` before `;`.
func IsSSEContentType(raw string) bool {
	essence, _, _ := strings.Cut(raw, ";")
	return strings.EqualFold(strings.TrimSpace(essence), "text/event-stream")
}

// ==================== Pure Decoder Contract ====================

// DecoderErrorKind classifies synchronous protocol decoder failures translated by RunSSEStream.
type DecoderErrorKind uint8

const (
	DecoderErrInvalid DecoderErrorKind = iota + 1
	DecoderErrIncompleteStream
	DecoderErrStreamError
)

// DecoderError is returned by pure synchronous protocol decoders (zero clocks/sinks).
type DecoderError struct {
	Kind DecoderErrorKind
	Err  error          // set for DecoderErrInvalid
	Raw  map[string]any // set for DecoderErrStreamError
}

func (e *DecoderError) Error() string {
	if e == nil {
		return ""
	}
	if e.Err != nil {
		return e.Err.Error()
	}
	switch e.Kind {
	case DecoderErrIncompleteStream:
		return "incomplete-stream"
	case DecoderErrStreamError:
		return "model-error"
	default:
		return "invalid-stream"
	}
}

// NewDecoderInvalid wraps a concrete ModelError/ServiceError as a DecoderError.
func NewDecoderInvalid(err error) *DecoderError {
	return &DecoderError{Kind: DecoderErrInvalid, Err: err}
}

// NewDecoderIncomplete constructs an incomplete-stream DecoderError.
func NewDecoderIncomplete() *DecoderError {
	return &DecoderError{Kind: DecoderErrIncompleteStream}
}

// NewDecoderStreamError wraps a wire error JSON frame for unified SSE error classification.
func NewDecoderStreamError(raw map[string]any) *DecoderError {
	return &DecoderError{Kind: DecoderErrStreamError, Raw: raw}
}

// SSEStreamDecoder is the pure synchronous protocol state machine implemented by
// chat, responses, and anthropic adapters.
//
// Decoders MUST append only delta and usage events during Push and defer terminal
// tool_call and done events until Finish at clean EOF.
type SSEStreamDecoder interface {
	Push(ev SSEEvent, out *[]ModelEvent) *DecoderError
	Finish(out *[]ModelEvent) *DecoderError
}

func translateDecoderError(derr *DecoderError, started time.Time, totalBytes uint64) error {
	if derr == nil {
		return nil
	}
	switch derr.Kind {
	case DecoderErrInvalid:
		if derr.Err != nil {
			return derr.Err
		}
		return errors.NewModel("invalid-stream", false, "", nil)
	case DecoderErrIncompleteStream:
		return IncompleteStreamError(started, &totalBytes)
	case DecoderErrStreamError:
		return ClassifySSEErrorFrame(derr.Raw, started, totalBytes)
	default:
		return errors.NewModel("invalid-stream", false, "", nil)
	}
}
