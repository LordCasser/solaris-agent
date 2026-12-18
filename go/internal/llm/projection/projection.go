// Package projection provides pure Layer 2 outbound wire projection helpers shared across
// the Chat Completions, OpenAI Responses, and Anthropic Messages protocol adapters.
//
// Zero I/O, zero unsafe, zero cross-protocol dependencies: imports only stdlib,
// internal/util, and internal/definitions.
package projection

import (
	"cmp"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// WireRawArgumentsFallbackBytes is the maximum UTF-8 byte budget for malformed/truncated
// historical tool call arguments wrapped in `{"_raw": ...}` on outbound wire requests.
const WireRawArgumentsFallbackBytes = 8_192

// StripTrailingLayer7Notices unconditionally strips all consecutive trailing transient
// Layer 7 `role == "event"` messages whose `event` is listed in definitions.Layer7NoticeNames
// (`task_board_notice`, `tool_changes_notice`).
//
// Returns the durable message prefix and the stripped notice messages in original chronological order.
func StripTrailingLayer7Notices(messages []map[string]any) (stripped []map[string]any, notices []map[string]any) {
	end := len(messages)
	for end > 0 {
		tail := messages[end-1]
		if StringField(tail, "role") == "event" && slices.Contains(definitions.Layer7NoticeNames, StringField(tail, "event")) {
			end--
		} else {
			break
		}
	}
	stripped = messages[:end]
	if end < len(messages) {
		notices = make([]map[string]any, len(messages)-end)
		copy(notices, messages[end:])
	}
	return stripped, notices
}

// NoticeTexts extracts non-empty `content` strings from stripped Layer 7 notice messages
// in their original chronological order.
func NoticeTexts(notices []map[string]any) []string {
	if len(notices) == 0 {
		return nil
	}
	out := make([]string, 0, len(notices))
	for _, n := range notices {
		if txt := StringField(n, "content"); txt != "" {
			out = append(out, txt)
		}
	}
	return out
}

// EventName returns the canonical non-empty event name of a `role == "event"` message,
// defaulting to `"runtime_event"` when empty or absent.
func EventName(msg map[string]any) string {
	return cmp.Or(StringField(msg, "event"), "runtime_event")
}

// IsCompactedContextAnchor reports whether msg is a `compacted_context_anchor` runtime event.
func IsCompactedContextAnchor(msg map[string]any) bool {
	return EventName(msg) == "compacted_context_anchor"
}

// ProjectRuntimeEventText renders a `role == "event"` message's wire text strictly from
// `event` and `content` (`meta` is NEVER read or serialized on wire).
//
// `compacted_context_anchor` passes `content` verbatim; all other runtime events wrap as
// `<runtime_event name="...">{content}</runtime_event>`.
func ProjectRuntimeEventText(msg map[string]any) string {
	content := StringField(msg, "content")
	name := EventName(msg)
	if name == "compacted_context_anchor" {
		return content
	}
	return `<runtime_event name="` + name + `">` + content + `</runtime_event>`
}

// LiveImagePart validates a single multimodal content part, requiring `type == "image"`,
// non-empty `mediaType`, and non-empty `data`.
func LiveImagePart(part map[string]any) (mediaType, data string, ok bool) {
	if part == nil || StringField(part, "type") != "image" {
		return "", "", false
	}
	mediaType = StringField(part, "mediaType")
	data = StringField(part, "data")
	if mediaType == "" || data == "" {
		return "", "", false
	}
	return mediaType, data, true
}

// HasLiveImagePart reports whether msg's `parts` slice contains at least one valid live image part.
func HasLiveImagePart(msg map[string]any) bool {
	for _, part := range ExtractParts(msg) {
		if _, _, ok := LiveImagePart(part); ok {
			return true
		}
	}
	return false
}

// EstimableImagePart validates a single estimable image content part, requiring
// `type == "image"`, non-empty `mediaType`, and either non-empty inline `data`
// or non-empty offloaded `artifactRef` (mirroring dispatch modality hydration without I/O).
func EstimableImagePart(part map[string]any) (mediaType string, ok bool) {
	if part == nil || StringField(part, "type") != "image" {
		return "", false
	}
	mediaType = StringField(part, "mediaType")
	if mediaType == "" {
		return "", false
	}
	if StringField(part, "data") == "" && StringField(part, "artifactRef") == "" {
		return "", false
	}
	return mediaType, true
}

// HasEstimableImagePart reports whether msg's `parts` slice contains at least one estimable
// image part (`type == "image"`, non-empty `mediaType`, and non-empty `data` or `artifactRef`).
func HasEstimableImagePart(msg map[string]any) bool {
	for _, part := range ExtractParts(msg) {
		if _, ok := EstimableImagePart(part); ok {
			return true
		}
	}
	return false
}

// ExtractParts returns a slice of map entries from `msg["parts"]`, accepting both
// `[]map[string]any` and `[]any` representations without mutating msg.
func ExtractParts(msg map[string]any) []map[string]any {
	if msg == nil {
		return nil
	}
	return MapSlice(msg["parts"])
}

// ExtractAssistantText extracts plain assistant text by concatenating non-empty `text` blocks
// from `msg["blocks"]`, falling back to top-level `msg["content"]` whenever no non-empty
// text block was found (an empty `{"type":"text","text":""}` block never suppresses fallback).
func ExtractAssistantText(msg map[string]any) string {
	if msg == nil {
		return ""
	}
	var b strings.Builder
	for _, block := range MapSlice(msg["blocks"]) {
		if StringField(block, "type") == "text" {
			if t := StringField(block, "text"); t != "" {
				b.WriteString(t)
			}
		}
	}
	if b.Len() > 0 {
		return b.String()
	}
	return StringField(msg, "content")
}

// ActiveModelKey derives the canonical `<providerId>/<modelId>` model key for L2 same-origin gating.
// Prefers explicitActiveKey when non-empty; otherwise derives `<provider.id>/<entry.id ?? wireModel>`.
func ActiveModelKey(provider, entry map[string]any, explicitActiveKey, wireModel string) string {
	if explicitActiveKey != "" {
		return explicitActiveKey
	}
	pid := StringField(provider, "id")
	if pid == "" {
		return ""
	}
	mid := cmp.Or(StringField(entry, "id"), wireModel)
	if mid == "" {
		return ""
	}
	return pid + "/" + mid
}

// IsSameOriginModel enforces the 3-argument same-origin model and route binding gate across all
// three built-in wire protocols:
//   - Returns false if activeModelKey or msg["model"] is empty or unequal.
//   - When both msg["modelBindingHash"] and activeModelBindingHash are non-empty, requires exact equality.
//   - Otherwise falls back to msg["model"] == activeModelKey.
func IsSameOriginModel(msg map[string]any, activeModelKey, activeModelBindingHash string) bool {
	if activeModelKey == "" || msg == nil {
		return false
	}
	origin := StringField(msg, "model")
	if origin == "" || origin != activeModelKey {
		return false
	}
	msgHash := StringField(msg, "modelBindingHash")
	if msgHash != "" && activeModelBindingHash != "" {
		return msgHash == activeModelBindingHash
	}
	return true
}

// IsValidProtocolToolID reports whether id satisfies the outbound wire constraint for protocol:
//   - `anthropic-messages`: `^[A-Za-z0-9_-]{1,64}$`
//   - `chat-completions`: non-empty and `<= 40` Unicode codepoints
//   - `openai-responses` (and default): non-empty and `<= 64` Unicode codepoints
func IsValidProtocolToolID(id, protocol string) bool {
	if id == "" {
		return false
	}
	switch protocol {
	case "anthropic-messages":
		if len(id) > 64 {
			return false
		}
		for i := range len(id) {
			b := id[i]
			if (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '_' || b == '-' {
				continue
			}
			return false
		}
		return true
	case "chat-completions":
		return utf8.RuneCountInString(id) <= 40
	default:
		return utf8.RuneCountInString(id) <= 64
	}
}

// BuildProtocolToolIDMap builds a deterministic outbound remapping table for real tool call IDs
// (`assistant.toolCalls[].id` and `role == "tool"` `callId`) in durable messages.
//
// Compliant fast path: returns an empty map (zero mutation) when every scanned real ID already
// satisfies protocol. Non-compliant IDs are mapped in encounter order to `"tc_" + sha256Hex(id)[:24]`,
// resolving collisions against `reserved ∪ allocated` with `_1`, `_2`, ...
func BuildProtocolToolIDMap(messages []map[string]any, protocol string) map[string]string {
	var ordered []string
	reserved := make(map[string]struct{})
	hasInvalid := false

	record := func(id string) {
		if id == "" {
			return
		}
		if _, exists := reserved[id]; exists {
			return
		}
		reserved[id] = struct{}{}
		ordered = append(ordered, id)
		if !IsValidProtocolToolID(id, protocol) {
			hasInvalid = true
		}
	}

	for _, msg := range messages {
		switch StringField(msg, "role") {
		case "assistant":
			for _, tc := range MapSlice(msg["toolCalls"]) {
				record(StringField(tc, "id"))
			}
		case "tool":
			record(StringField(msg, "callId"))
		}
	}

	if !hasInvalid {
		return map[string]string{}
	}

	mapping := make(map[string]string)
	allocated := make(map[string]struct{})
	for _, id := range ordered {
		if IsValidProtocolToolID(id, protocol) {
			continue
		}
		base := "tc_" + util.SHA256Hex([]byte(id))[:24]
		cand := base
		for suffix := uint64(1); ; suffix++ {
			_, inReserved := reserved[cand]
			_, inAllocated := allocated[cand]
			if !inReserved && !inAllocated {
				break
			}
			cand = base + "_" + strconv.FormatUint(suffix, 10)
		}
		allocated[cand] = struct{}{}
		mapping[id] = cand
	}
	return mapping
}

// MapWireToolID resolves rawID through toolIDMap, returning rawID verbatim when unmapped.
func MapWireToolID(rawID string, toolIDMap map[string]string) string {
	if mapped, ok := toolIDMap[rawID]; ok {
		return mapped
	}
	return rawID
}

func wrapRawToolArguments(text string) (map[string]any, string) {
	safeRaw := util.TruncateUTF8Bytes(strings.ToValidUTF8(text, "\uFFFD"), WireRawArgumentsFallbackBytes)
	wrapped := map[string]any{"_raw": safeRaw}
	enc, _ := util.MarshalNoEscape(wrapped)
	return wrapped, string(enc)
}

func rawTextForToolArguments(v any) string {
	if b, err := json.Marshal(v); err == nil {
		return string(b)
	}
	return fmt.Sprint(v)
}

// SanitizeWireToolArguments non-destructively sanitizes a raw tool call arguments string for
// strict outbound wire transmission:
//   - Empty/whitespace -> `({}, "{}")`
//   - Valid strict finite RFC 8259 JSON object -> `(parsedObj, raw)` (verbatim passthrough)
//   - Valid strict finite non-object JSON -> `({"_value": parsed}, encoded)`
//   - Invalid/truncated/non-finite JSON -> `({"_raw": TruncateUTF8Bytes(validUTF8, 8192)}, encoded)`
//
// Invalid non-empty JSON NEVER silently degrades to `{}`.
func SanitizeWireToolArguments(raw string) (obj map[string]any, encoded string) {
	if strings.TrimSpace(raw) == "" {
		return map[string]any{}, "{}"
	}
	if utf8.ValidString(raw) {
		if parsed, err := util.DecodeStrictJSON([]byte(raw)); err == nil && hasOnlyFiniteNumbers(parsed) {
			if m, ok := parsed.(map[string]any); ok {
				return m, raw
			}
			wrapped := map[string]any{"_value": parsed}
			if b, err := util.MarshalNoEscape(wrapped); err == nil {
				return wrapped, string(b)
			}
		}
	}
	return wrapRawToolArguments(raw)
}

// SanitizeWireToolArgumentsAny normalizes an arbitrary JSON-typed `toolCalls[].arguments` field
// (nil, string, map[string]any, or other JSON value) into both a strict JSON object and encoded string.
func SanitizeWireToolArgumentsAny(raw any) (obj map[string]any, encoded string) {
	switch v := raw.(type) {
	case nil:
		return map[string]any{}, "{}"
	case string:
		return SanitizeWireToolArguments(v)
	case map[string]any:
		if v == nil {
			return map[string]any{}, "{}"
		}
		if hasOnlyFiniteNumbers(v) {
			cloned, _ := util.DeepCloneJSON(v).(map[string]any)
			if b, err := util.MarshalNoEscape(cloned); err == nil {
				return cloned, string(b)
			}
		}
		return wrapRawToolArguments(rawTextForToolArguments(v))
	default:
		if hasOnlyFiniteNumbers(v) {
			wrapped := map[string]any{"_value": util.DeepCloneJSON(v)}
			if b, err := util.MarshalNoEscape(wrapped); err == nil {
				return wrapped, string(b)
			}
		}
		return wrapRawToolArguments(rawTextForToolArguments(v))
	}
}

func hasOnlyFiniteNumbers(v any) bool {
	switch x := v.(type) {
	case nil, bool, string, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return true
	case float64:
		return !math.IsNaN(x) && !math.IsInf(x, 0)
	case float32:
		f := float64(x)
		return !math.IsNaN(f) && !math.IsInf(f, 0)
	case json.Number:
		f, err := strconv.ParseFloat(string(x), 64)
		return err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	case []any:
		for _, item := range x {
			if !hasOnlyFiniteNumbers(item) {
				return false
			}
		}
		return true
	case map[string]any:
		for _, val := range x {
			if !hasOnlyFiniteNumbers(val) {
				return false
			}
		}
		return true
	default:
		return true
	}
}

// StringField returns the string value at m[key], or "" if missing or not a string.
func StringField(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	s, _ := m[key].(string)
	return s
}

// BoolField returns the bool value at m[key] and whether it was present as a bool.
func BoolField(m map[string]any, key string) (bool, bool) {
	if m == nil {
		return false, false
	}
	b, ok := m[key].(bool)
	return b, ok
}

// MapField returns m[key] as map[string]any when present and non-nil.
func MapField(m map[string]any, key string) (map[string]any, bool) {
	if m == nil {
		return nil, false
	}
	v, ok := m[key].(map[string]any)
	return v, ok && v != nil
}

// MapSlice coerces []map[string]any or []any (filtering non-map elements) into []map[string]any.
func MapSlice(raw any) []map[string]any {
	switch s := raw.(type) {
	case []map[string]any:
		return s
	case []any:
		if len(s) == 0 {
			return nil
		}
		out := make([]map[string]any, 0, len(s))
		for _, item := range s {
			if m, ok := item.(map[string]any); ok && m != nil {
				out = append(out, m)
			}
		}
		return out
	default:
		return nil
	}
}
