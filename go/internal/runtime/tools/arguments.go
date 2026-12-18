package tools

import (
	"cmp"
	"encoding/json"
	"maps"
	"math"
	"slices"
	"strconv"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// Tool argument durability, pre-dispatch rejection, BatchAdmit Commit 1 budget, and
// Tier-1 / Tier-2 deterministic summary constants (cross-language parity with Rust/TS/Python).
const (
	InlineArgumentBytes              = records.InlineArgumentBytes // 65,536 (64 KiB)
	MaxArgumentBytes                 = 1_048_576                   // 1 MiB
	MessageToolArgumentsInlineBytes  = 262_144                     // 256 KiB
	BatchMessageArgumentsBudgetBytes = 393_216                     // 384 KiB
	BatchAdmitRowCapBytes            = 917_504                     // 896 KiB
	MaxSummaryBytes                  = 8_192                       // 8 KiB
	MaxOmittedFieldsBytes            = 2_048                       // 2 KiB
	MaxOmittedFieldKeyBytes          = 128
	MaxOmittedFieldKeys              = 64
	MaxPreviewBytes                  = 1_024     // 1 KiB
	HardOversizedRawBytes            = 2_097_152 // 2 MiB

	argSummaryMaxFieldBytes   = 512
	argSummaryMaxEntryBytes   = 640
	argSummaryMaxScalarsBytes = 4_096
)

var reservedSummaryKeys = []string{
	"_argumentsTruncated",
	"_argumentsOversized",
	"_invalidJsonArguments",
	"_totalBytes",
	"_omittedFields",
	"_omittedFieldCount",
	"_artifactRef",
	"_nonObject",
	"_preview",
}

// IncomingToolCall carries one tool call's raw argument payload and pre-classified
// oversized/offloaded metadata for BatchAdmit Commit 1 argument budget selection.
type IncomingToolCall struct {
	RawArguments string
	IsOversized  bool
	ArtifactRef  string
}

// IsOversizedRawArguments reports whether raw exceeds MaxArgumentBytes (1 MiB).
func IsOversizedRawArguments(raw string) bool {
	return len(raw) > MaxArgumentBytes
}

// SerializedPrefix returns the longest UTF-8 rune-boundary prefix p of s whose
// util.SerializedInnerJSONBytes(p) <= maxSerializedInnerBytes.
func SerializedPrefix(s string, maxSerializedInnerBytes int) string {
	if maxSerializedInnerBytes <= 0 || len(s) == 0 {
		return ""
	}
	if util.SerializedInnerJSONBytes(s) <= maxSerializedInnerBytes {
		return s
	}
	// SerializedInnerJSONBytes(p) >= len(p) always holds, so no rune boundary past
	// maxSerializedInnerBytes can ever fit.
	boundaries := make([]int, 1, min(len(s), maxSerializedInnerBytes)+1)
	boundaries[0] = 0
	for i := 0; i < len(s); {
		_, size := utf8.DecodeRuneInString(s[i:])
		end := i + size
		if end > maxSerializedInnerBytes {
			break
		}
		boundaries = append(boundaries, end)
		i = end
	}
	lo, hi := 0, len(boundaries)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if util.SerializedInnerJSONBytes(s[:boundaries[mid]]) <= maxSerializedInnerBytes {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		return ""
	}
	return s[:boundaries[lo-1]]
}

func canonicalCompactJSON(v any) string {
	raw, err := util.CanonicalJSONBytes(v)
	if err == nil {
		return string(raw)
	}
	raw, err = util.MarshalNoEscape(v)
	if err == nil {
		return string(raw)
	}
	return "{}"
}

// MinimalArgumentSummary builds the Tier-2 ultra-compact deterministic valid JSON summary
// (<= ~160 bytes) used when Tier-1 summaries exceed the remaining Commit 1 row budget or
// when raw arguments exceed HardOversizedRawBytes (2 MiB).
func MinimalArgumentSummary(totalBytes int, isOversized bool, artifactRef string) string {
	out := map[string]any{
		"_totalBytes": totalBytes,
	}
	if isOversized {
		out["_argumentsOversized"] = true
	} else {
		out["_argumentsTruncated"] = true
		if artifactRef != "" {
			out["_artifactRef"] = artifactRef
		}
	}
	return canonicalCompactJSON(out)
}

func decodeStrictFiniteJSON(raw []byte) (any, error) {
	decoded, err := util.DecodeStrictJSON(raw)
	if err != nil {
		return nil, err
	}
	if !hasOnlyFiniteJSONNumbers(decoded) {
		return nil, errors.NewService("invalid-json", 400, "non-finite json number", nil)
	}
	return decoded, nil
}

func hasOnlyFiniteJSONNumbers(v any) bool {
	switch x := v.(type) {
	case json.Number:
		return isFiniteJSONNumber(x)
	case float64:
		return !math.IsNaN(x) && !math.IsInf(x, 0)
	case float32:
		return !math.IsNaN(float64(x)) && !math.IsInf(float64(x), 0)
	case []any:
		for _, item := range x {
			if !hasOnlyFiniteJSONNumbers(item) {
				return false
			}
		}
		return true
	case map[string]any:
		for _, item := range x {
			if !hasOnlyFiniteJSONNumbers(item) {
				return false
			}
		}
		return true
	default:
		return true
	}
}

func isFiniteJSONNumber(num json.Number) bool {
	s := string(num)
	if s == "" {
		return false
	}
	if _, err := strconv.ParseInt(s, 10, 64); err == nil {
		return true
	}
	if _, err := strconv.ParseUint(s, 10, 64); err == nil {
		return true
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		// Underflow to 0.0 is finite in IEEE-754 / JS JSON.parse; only overflow/NaN is non-finite.
		if f == 0 && !math.IsNaN(f) && !math.IsInf(f, 0) {
			_, canonErr := util.CanonicalJSONBytes(num)
			return canonErr == nil
		}
		return false
	}
	return !math.IsNaN(f) && !math.IsInf(f, 0)
}

// SummarizeToolArguments builds a deterministic Tier-1 valid JSON summary strictly bounded by
// util.SerializedInnerJSONBytes(summary) <= MaxSummaryBytes (8,192 B), preserving top-level
// short scalar fields in UTF-8 lexicographical order, recording omitted keys up to
// MaxOmittedFieldKeys / MaxOmittedFieldsBytes, handling non-object/invalid JSON safely, and
// degrading uniformly to MinimalArgumentSummary above HardOversizedRawBytes (2 MiB).
func SummarizeToolArguments(rawArguments string, isOversized bool, artifactRef string) string {
	totalBytes := len(rawArguments)
	if totalBytes > HardOversizedRawBytes {
		return MinimalArgumentSummary(totalBytes, isOversized, artifactRef)
	}

	parsed, err := decodeStrictFiniteJSON([]byte(rawArguments))
	if err != nil {
		preview := SerializedPrefix(rawArguments, MaxPreviewBytes)
		out := map[string]any{
			"_invalidJsonArguments": true,
			"_totalBytes":           totalBytes,
			"_preview":              preview,
		}
		if isOversized {
			out["_argumentsOversized"] = true
		} else if artifactRef != "" {
			out["_artifactRef"] = artifactRef
		}
		res := canonicalCompactJSON(out)
		if util.SerializedInnerJSONBytes(res) > MaxSummaryBytes {
			return MinimalArgumentSummary(totalBytes, isOversized, artifactRef)
		}
		return res
	}

	obj, isObj := parsed.(map[string]any)
	if !isObj || obj == nil {
		out := map[string]any{
			"_totalBytes": totalBytes,
			"_nonObject":  true,
		}
		if isOversized {
			out["_argumentsOversized"] = true
		} else {
			out["_argumentsTruncated"] = true
			if artifactRef != "" {
				out["_artifactRef"] = artifactRef
			}
		}
		return canonicalCompactJSON(out)
	}

	out := make(map[string]any)
	preservedBytes := 0
	var omittedAll []string

	for _, key := range slices.Sorted(maps.Keys(obj)) {
		if slices.Contains(reservedSummaryKeys, key) {
			omittedAll = append(omittedAll, key)
			continue
		}
		val := obj[key]
		if valBytes, ok := shortScalarSerializedLen(val); ok {
			keyBytes := len(util.EncodeJSONString(nil, key))
			entryBytes := keyBytes + valBytes + 2
			if entryBytes <= argSummaryMaxEntryBytes && preservedBytes+entryBytes <= argSummaryMaxScalarsBytes {
				out[key] = val
				preservedBytes += entryBytes
				continue
			}
		}
		omittedAll = append(omittedAll, key)
	}

	if isOversized {
		out["_argumentsOversized"] = true
	} else {
		out["_argumentsTruncated"] = true
		if artifactRef != "" {
			out["_artifactRef"] = artifactRef
		}
	}
	out["_totalBytes"] = totalBytes

	if len(omittedAll) > 0 {
		listed := make([]string, 0, min(len(omittedAll), MaxOmittedFieldKeys))
		omittedBytes := 2 // `[]`
		for _, k := range omittedAll[:min(len(omittedAll), MaxOmittedFieldKeys)] {
			safeK := SerializedPrefix(k, MaxOmittedFieldKeyBytes)
			itemBytes := util.SerializedInnerJSONBytes(safeK) + 3 // `""` + `,`
			if omittedBytes+itemBytes > MaxOmittedFieldsBytes {
				break
			}
			listed = append(listed, safeK)
			omittedBytes += itemBytes
		}
		if len(listed) > 0 {
			out["_omittedFields"] = listed
		}
		if len(listed) < len(omittedAll) {
			out["_omittedFieldCount"] = len(omittedAll)
		}
	}

	res := canonicalCompactJSON(out)
	if util.SerializedInnerJSONBytes(res) > MaxSummaryBytes {
		return MinimalArgumentSummary(totalBytes, isOversized, artifactRef)
	}
	return res
}

func shortScalarSerializedLen(val any) (int, bool) {
	switch x := val.(type) {
	case nil:
		return 4, true
	case bool:
		if x {
			return 4, true
		}
		return 5, true
	case string:
		if util.SerializedInnerJSONBytes(x) > argSummaryMaxFieldBytes {
			return 0, false
		}
		return len(util.EncodeJSONString(nil, x)), true
	case json.Number:
		b, err := util.CanonicalJSONBytes(x)
		if err != nil {
			return 0, false
		}
		return len(b), true
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return 0, false
		}
		b, err := util.CanonicalJSONBytes(x)
		if err != nil {
			return 0, false
		}
		return len(b), true
	case float32:
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return 0, false
		}
		b, err := util.CanonicalJSONBytes(x)
		if err != nil {
			return 0, false
		}
		return len(b), true
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		b, err := util.CanonicalJSONBytes(x)
		if err != nil {
			return 0, false
		}
		return len(b), true
	default:
		return 0, false
	}
}

// SelectMessageToolArguments chooses verbatim vs Tier-1/Tier-2 summarized tool call argument
// strings for a BatchAdmit Commit 1 assistant message row, subtracting fixedOverheadBytes from
// BatchAdmitRowCapBytes (896 KiB) and capping at BatchMessageArgumentsBudgetBytes (384 KiB).
// Non-oversized calls <= 256 KiB serialized are preserved 100% verbatim while the batch fits;
// overflow calls degrade deterministically to Tier-1 (<= 8 KiB) or Tier-2 minimal skeletons,
// preserving smaller calls verbatim first.
func SelectMessageToolArguments(calls []IncomingToolCall, fixedOverheadBytes int) []string {
	n := len(calls)
	if n == 0 {
		return []string{}
	}

	remainingBudget := min(max(0, BatchAdmitRowCapBytes-fixedOverheadBytes), BatchMessageArgumentsBudgetBytes)

	rawSer := make([]int, n)
	var forced []int
	var eligible []int
	for i, c := range calls {
		rawSer[i] = util.SerializedInnerJSONBytes(c.RawArguments)
		if !c.IsOversized && rawSer[i] <= MessageToolArgumentsInlineBytes {
			eligible = append(eligible, i)
		} else {
			forced = append(forced, i)
		}
	}

	out := make([]string, n)

	if len(forced) > 0 {
		t1 := make([]string, len(forced))
		forcedT1Total := 0
		for pos, idx := range forced {
			s := SummarizeToolArguments(calls[idx].RawArguments, calls[idx].IsOversized, calls[idx].ArtifactRef)
			t1[pos] = s
			forcedT1Total += util.SerializedInnerJSONBytes(s)
		}
		if forcedT1Total <= remainingBudget {
			for pos, idx := range forced {
				out[idx] = t1[pos]
			}
			remainingBudget -= forcedT1Total
		} else {
			forcedT2Total := 0
			for _, idx := range forced {
				s := MinimalArgumentSummary(len(calls[idx].RawArguments), calls[idx].IsOversized, calls[idx].ArtifactRef)
				forcedT2Total += util.SerializedInnerJSONBytes(s)
				out[idx] = s
			}
			remainingBudget = max(0, remainingBudget-forcedT2Total)
		}
	}

	eligibleRawTotal := 0
	for _, idx := range eligible {
		eligibleRawTotal += rawSer[idx]
	}
	if eligibleRawTotal <= remainingBudget {
		for _, idx := range eligible {
			out[idx] = calls[idx].RawArguments
		}
		return out
	}

	t1Elig := make([]string, len(eligible))
	t1EligTotal := 0
	for pos, idx := range eligible {
		s := SummarizeToolArguments(calls[idx].RawArguments, calls[idx].IsOversized, calls[idx].ArtifactRef)
		t1Elig[pos] = s
		t1EligTotal += util.SerializedInnerJSONBytes(s)
	}

	fallback := t1Elig
	if t1EligTotal > remainingBudget {
		fallback = make([]string, len(eligible))
		for pos, idx := range eligible {
			fallback[pos] = MinimalArgumentSummary(len(calls[idx].RawArguments), calls[idx].IsOversized, calls[idx].ArtifactRef)
		}
	}

	fallbackSer := make([]int, len(eligible))
	baseFallbackTotal := 0
	for pos, s := range fallback {
		ser := util.SerializedInnerJSONBytes(s)
		fallbackSer[pos] = ser
		baseFallbackTotal += ser
	}
	extraBudget := max(0, remainingBudget-baseFallbackTotal)

	type eligOrder struct {
		pos     int
		origIdx int
	}
	order := make([]eligOrder, len(eligible))
	for pos, origIdx := range eligible {
		order[pos] = eligOrder{pos: pos, origIdx: origIdx}
	}
	slices.SortFunc(order, func(a, b eligOrder) int {
		if c := cmp.Compare(rawSer[a.origIdx], rawSer[b.origIdx]); c != 0 {
			return c
		}
		return cmp.Compare(a.origIdx, b.origIdx)
	})

	for _, item := range order {
		delta := max(0, rawSer[item.origIdx]-fallbackSer[item.pos])
		if delta <= extraBudget {
			out[item.origIdx] = calls[item.origIdx].RawArguments
			extraBudget -= delta
		} else {
			out[item.origIdx] = fallback[item.pos]
		}
	}
	return out
}

// PersistRawArguments checks raw against MaxArgumentBytes (1 MiB) and against
// len(MarshalNoEscape({"raw": raw})) > InlineArgumentBytes (65,536 B, capturing 6x `\u0000`
// escape blowup). Non-oversized payloads above 64 KiB are written atomically to
// `<artifactsDir>/<sha256>.json` and returned as the exact 2-key offload stub
// `{"artifactRef": sha, "bytes": N}` (`N > 65,536`).
func PersistRawArguments(artifactsDir, raw string) (stored any, rawBytes int, artifactRef string, oversized bool, err error) {
	rawBytes = len(raw)
	if rawBytes > MaxArgumentBytes {
		return nil, rawBytes, "", true, nil
	}
	encoded, encErr := util.MarshalNoEscape(map[string]any{"raw": raw})
	if encErr != nil {
		return nil, rawBytes, "", false, encErr
	}
	if len(encoded) <= InlineArgumentBytes {
		return raw, rawBytes, "", false, nil
	}
	sha, writeErr := storage.WriteVerifiedArtifact(artifactsDir, ".json", encoded)
	if writeErr != nil {
		return nil, rawBytes, "", false, writeErr
	}
	stub := map[string]any{
		"artifactRef": sha,
		"bytes":       len(encoded),
	}
	return stub, rawBytes, sha, false, nil
}

// PersistPreparedArguments persists a prepared JSON argument snapshot inline when its
// canonical JSON encoding is <= InlineArgumentBytes, or offloads it to `<sha256>.json`
// returning the exact 2-key `{"artifactRef": sha, "bytes": N}` stub.
func PersistPreparedArguments(artifactsDir string, prepared any) (any, error) {
	encoded, err := util.CanonicalJSONBytes(prepared)
	if err != nil {
		return nil, err
	}
	if len(encoded) <= InlineArgumentBytes {
		return util.DeepCloneJSON(prepared), nil
	}
	sha, err := storage.WriteVerifiedArtifact(artifactsDir, ".json", encoded)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"artifactRef": sha,
		"bytes":       len(encoded),
	}, nil
}

// ResolvePreparedReference restores a prepared value inline or from its offloaded CAS stub.
// Genuine inline business objects (e.g. bytes <= 64 KiB, extra keys, or non-hex artifactRef)
// never touch disk.
func ResolvePreparedReference(artifactsDir string, value any) (any, error) {
	aref, expectedBytes, ok := records.ParseOffloadStub(value)
	if !ok {
		return util.DeepCloneJSON(value), nil
	}
	raw, err := storage.ReadVerifiedArtifact(artifactsDir, aref, ".json")
	if err != nil {
		return nil, err
	}
	if uint64(len(raw)) != expectedBytes {
		return nil, errors.NewService("artifact-unavailable", 503, "", map[string]any{"artifactRef": aref})
	}
	decoded, err := util.DecodeStrictJSON(raw)
	if err != nil {
		return nil, errors.NewService("artifact-unavailable", 503, "", map[string]any{"artifactRef": aref}).WithCause(err)
	}
	return decoded, nil
}

// ReadVerifiedArgumentsArtifact reads and strictly verifies `<artifactsDir>/<artifactRef>.json`
// via storage.ReadVerifiedArtifact (rejecting symlinks, non-regular files, and SHA-256 mismatch
// with 503 artifact-unavailable), extracting the persisted raw argument string.
func ReadVerifiedArgumentsArtifact(artifactsDir, artifactRef string) (string, error) {
	rawBytes, err := storage.ReadVerifiedArtifact(artifactsDir, artifactRef, ".json")
	if err != nil {
		return "", err
	}
	decoded, err := util.DecodeStrictJSON(rawBytes)
	if err != nil {
		return "", errors.NewService("artifact-unavailable", 503, "", map[string]any{"artifactRef": artifactRef}).WithCause(err)
	}
	switch v := decoded.(type) {
	case map[string]any:
		if len(v) == 1 {
			if rawStr, ok := v["raw"].(string); ok {
				return rawStr, nil
			}
		}
	case string:
		return v, nil
	}
	return "", errors.NewService("artifact-unavailable", 503, "", map[string]any{"artifactRef": artifactRef})
}

// PrepareToolArguments decodes rawArguments strictly (preserving json.Number), validates
// against tool.Parameters, invokes optional tool.Parse (passing through host ServiceErrors
// unmodified), re-validates the parsed snapshot against tool.Parameters, and checks JSON
// persistability.
func PrepareToolArguments(tool *definitions.ToolDefinition, rawArguments string) (any, error) {
	if tool == nil {
		return nil, errors.NewService("invalid-tool", 400, "", nil)
	}
	if IsOversizedRawArguments(rawArguments) {
		return nil, errors.NewService("tool-arguments-too-large", 400, "tool arguments exceed maximum byte limit", map[string]any{
			"maxBytes": MaxArgumentBytes,
			"bytes":    len(rawArguments),
		})
	}
	decoded, err := decodeStrictFiniteJSON([]byte(rawArguments))
	if err != nil {
		return nil, errors.NewService("invalid-arguments", 400, "arguments: expected valid JSON", map[string]any{"field": "$"}).WithCause(err)
	}
	if err := ValidateAgainstSchema(tool.Parameters, decoded); err != nil {
		return nil, err
	}
	if tool.Parse == nil {
		return util.DeepCloneJSON(decoded), nil
	}
	parsed, err := tool.Parse(util.DeepCloneJSON(decoded))
	if err != nil {
		if _, isSvc := errors.AsServiceError(err); isSvc {
			return nil, err
		}
		return nil, errors.NewService("invalid-arguments", 400, err.Error(), map[string]any{"field": "$"}).WithCause(err)
	}
	if err := ValidateAgainstSchema(tool.Parameters, parsed); err != nil {
		return nil, err
	}
	canon, err := util.CanonicalJSONBytes(parsed)
	if err != nil {
		return nil, errors.NewService("invalid-arguments", 400, "prepared arguments are not persistable JSON", map[string]any{"field": "$"}).WithCause(err)
	}
	if len(canon) > MaxArgumentBytes {
		return nil, errors.NewService("tool-arguments-too-large", 400, "prepared arguments exceed maximum byte limit", map[string]any{
			"maxBytes": MaxArgumentBytes,
			"bytes":    len(canon),
		})
	}
	snapshot, err := util.DecodeStrictJSON(canon)
	if err != nil {
		return nil, errors.NewService("invalid-arguments", 400, "prepared arguments are not valid JSON", map[string]any{"field": "$"}).WithCause(err)
	}
	return snapshot, nil
}
