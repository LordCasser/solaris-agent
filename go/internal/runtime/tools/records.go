package tools

import (
	"cmp"
	"fmt"
	"maps"
	"strings"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// MaxErrorCodeSerializedBytes is the hard serialized inner UTF-8 byte cap on error.code,
// enforced unconditionally even on the fast path.
const MaxErrorCodeSerializedBytes = 256

// BoundedErrorOutcome holds a synchronized bounded tool error receipt JSON string and
// its matching CallRecord.error JSON map, both guaranteed <= maxBytes serialized inner bytes.
type BoundedErrorOutcome struct {
	Content string
	Error   map[string]any
}

// NewCallRef generates a fresh lowercase RFC 4122 UUID call reference.
func NewCallRef() string {
	return util.NewUUID()
}

// CallKey returns the canonical journal key `call:<callRef>`.
func CallKey(callRef string) string {
	return records.CallKey(callRef)
}

// CallChange wraps a raw call record map into an atomic storage.Change keyed by `call:<callRef>`.
func CallChange(record map[string]any) storage.Change {
	callRef, _ := record["callRef"].(string)
	return storage.Change{
		ID:    records.CallKey(callRef),
		Value: record,
	}
}

// CallRecordChange wraps a typed records.CallRecord into an atomic storage.Change.
func CallRecordChange(rec records.CallRecord) storage.Change {
	return storage.Change{
		ID:    records.CallKey(rec.CallRef),
		Value: rec,
	}
}

func boundErrorCode(code string) string {
	if util.SerializedInnerJSONBytes(code) <= MaxErrorCodeSerializedBytes {
		return code
	}
	return SerializedPrefix(code, MaxErrorCodeSerializedBytes)
}

func encodeErrorEnvelope(code, message string, details map[string]any) (string, map[string]any, error) {
	errObj := map[string]any{
		"code": code,
	}
	if message != "" {
		errObj["message"] = message
	}
	if details != nil {
		errObj["details"] = details
	}
	raw, err := util.MarshalNoEscape(map[string]any{"error": errObj})
	if err != nil {
		return "", nil, err
	}
	return string(raw), errObj, nil
}

func sanitizeDetailsMap(details map[string]any) map[string]any {
	if details == nil {
		return nil
	}
	raw, err := util.CanonicalJSONBytes(details)
	if err != nil {
		return nil
	}
	decoded, err := util.DecodeStrictJSON(raw)
	if err != nil {
		return nil
	}
	obj, ok := decoded.(map[string]any)
	if !ok {
		return nil
	}
	return obj
}

// truncateMessageForEnvelope binary-searches the longest UTF-8 rune-boundary prefix of
// message (suffixed with "...") such that the complete serialized error envelope fits within
// maxBytes serialized inner JSON bytes. Returns ("", "", nil, false) if even "..." cannot fit.
func truncateMessageForEnvelope(
	safeCode string,
	message string,
	details map[string]any,
	maxBytes int,
) (content string, errObj map[string]any, ok bool) {
	boundaries := make([]int, 1, min(len(message), maxBytes)+1)
	boundaries[0] = 0
	for i := 0; i < len(message); {
		_, size := utf8.DecodeRuneInString(message[i:])
		end := i + size
		if end > maxBytes {
			break
		}
		boundaries = append(boundaries, end)
		i = end
	}

	lo, hi := 0, len(boundaries)
	for lo < hi {
		mid := lo + (hi-lo)/2
		end := boundaries[mid]
		candMsg := message[:end] + "..."
		encoded, _, err := encodeErrorEnvelope(safeCode, candMsg, details)
		if err == nil && util.SerializedInnerJSONBytes(encoded) <= maxBytes {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		return "", nil, false
	}
	bestMsg := message[:boundaries[lo-1]] + "..."
	encoded, obj, err := encodeErrorEnvelope(safeCode, bestMsg, details)
	if err != nil || util.SerializedInnerJSONBytes(encoded) > maxBytes {
		return "", nil, false
	}
	return encoded, obj, true
}

// ErrorContent builds a bounded structured error receipt JSON string strictly bounded by
// definitions.ErrorContentMaxBytes (8,192 serialized inner UTF-8 bytes).
func ErrorContent(code, message string, details map[string]any) string {
	return BoundedErrorReceiptAndRecord(code, message, details, definitions.ErrorContentMaxBytes).Content
}

// BoundedErrorReceiptAndRecord builds a synchronized bounded tool error receipt JSON string
// and its matching CallRecord.error map, enforcing:
//   - code <= 256 serialized inner UTF-8 bytes even on the fast path;
//   - util.SerializedInnerJSONBytes(content) <= maxBytes (default 8,192);
//   - on overflow, truncates message via UTF-8 rune-boundary binary search BEFORE degrading
//     details; drops details ONLY when `{"error":{"code":safeCode,"details":details}}` itself
//     exceeds maxBytes.
func BoundedErrorReceiptAndRecord(code, message string, details map[string]any, maxBytes int) BoundedErrorOutcome {
	if maxBytes <= 0 {
		maxBytes = definitions.ErrorContentMaxBytes
	}
	safeCode := boundErrorCode(code)
	safeDetails := sanitizeDetailsMap(details)

	if safeDetails != nil {
		if encoded, obj, err := encodeErrorEnvelope(safeCode, message, safeDetails); err == nil &&
			util.SerializedInnerJSONBytes(encoded) <= maxBytes {
			return BoundedErrorOutcome{Content: encoded, Error: obj}
		}
		// Check whether details alone fits when message is omitted.
		if detailsOnlyEncoded, detailsOnlyObj, err := encodeErrorEnvelope(safeCode, "", safeDetails); err == nil &&
			util.SerializedInnerJSONBytes(detailsOnlyEncoded) <= maxBytes {
			if message != "" {
				if truncEncoded, truncObj, ok := truncateMessageForEnvelope(safeCode, message, safeDetails, maxBytes); ok {
					return BoundedErrorOutcome{Content: truncEncoded, Error: truncObj}
				}
			}
			return BoundedErrorOutcome{Content: detailsOnlyEncoded, Error: detailsOnlyObj}
		}
	}

	// Without details: fast path then message binary search.
	if encoded, obj, err := encodeErrorEnvelope(safeCode, message, nil); err == nil &&
		util.SerializedInnerJSONBytes(encoded) <= maxBytes {
		return BoundedErrorOutcome{Content: encoded, Error: obj}
	}
	if message != "" {
		if truncEncoded, truncObj, ok := truncateMessageForEnvelope(safeCode, message, nil, maxBytes); ok {
			return BoundedErrorOutcome{Content: truncEncoded, Error: truncObj}
		}
	}

	// Final fallback: code-only envelope (shrinking code further only if custom maxBytes is tiny).
	if encoded, obj, err := encodeErrorEnvelope(safeCode, "", nil); err == nil &&
		util.SerializedInnerJSONBytes(encoded) <= maxBytes {
		return BoundedErrorOutcome{Content: encoded, Error: obj}
	}
	overhead := util.SerializedInnerJSONBytes(`{"error":{"code":""}}`)
	shrunkCode := SerializedPrefix(safeCode, max(0, maxBytes-overhead))
	encoded, obj, err := encodeErrorEnvelope(shrunkCode, "", nil)
	if err != nil {
		return BoundedErrorOutcome{
			Content: `{"error":{"code":""}}`,
			Error:   map[string]any{"code": ""},
		}
	}
	return BoundedErrorOutcome{Content: encoded, Error: obj}
}

// sanitizeTargetClosedDetails enforces the strict target-closed structured details allowlist:
// `{ conversationId, retention, canAsk: true, closedAt? }` — NEVER carrying `details.hint`
// or extraneous fields.
func sanitizeTargetClosedDetails(details map[string]any) map[string]any {
	out := map[string]any{
		"canAsk": true,
	}
	if details == nil {
		return out
	}
	if cid, ok := details["conversationId"].(string); ok && cid != "" {
		out["conversationId"] = cid
	}
	if ret, ok := details["retention"].(string); ok && ret != "" {
		out["retention"] = ret
	}
	if closedAt, ok := details["closedAt"].(string); ok && closedAt != "" {
		out["closedAt"] = closedAt
	}
	return out
}

// CollaborationErrorReceipt constructs a capability-aware, bounded collaboration error receipt
// and CallRecord.error map:
//   - `target-closed` carries strictly `{ conversationId, retention, canAsk: true, closedAt? }`
//     with zero `details.hint`;
//   - when `!canSpawn`, the generated message NEVER recommends `conversation_spawn`;
//   - `max-open-children` directs the model to `conversation_terminate`;
//   - strictly bounded by definitions.ErrorContentMaxBytes (8,192 serialized inner bytes).
func CollaborationErrorReceipt(code, message string, details map[string]any, canSpawn bool) BoundedErrorOutcome {
	return collaborationErrorReceiptForTool(code, message, details, "", canSpawn)
}

func collaborationErrorReceiptForTool(code, message string, details map[string]any, toolName string, canSpawn bool) BoundedErrorOutcome {
	switch code {
	case "target-closed":
		strictDetails := sanitizeTargetClosedDetails(details)
		targetID, _ := strictDetails["conversationId"].(string)
		if targetID == "" {
			targetID = "target"
		}
		isEphemeral := strictDetails["retention"] == "ephemeral"
		var msg string
		switch {
		case toolName == "conversation_configure":
			if canSpawn {
				msg = fmt.Sprintf(
					"Target conversation '%s' is closed and cannot be configured. Use conversation_ask for read-only questions or conversation_spawn to start a new child conversation.",
					targetID,
				)
			} else {
				msg = fmt.Sprintf(
					"Target conversation '%s' is closed and cannot be configured. Use conversation_ask for read-only questions.",
					targetID,
				)
			}
		case isEphemeral && canSpawn:
			msg = fmt.Sprintf(
				"Conversation '%s' used ephemeral retention and permanently closed; use conversation_ask for read-only questions or conversation_spawn (with retention=\"persistent\" for follow-ups) for new work.",
				targetID,
			)
		case isEphemeral && !canSpawn:
			msg = fmt.Sprintf(
				"Conversation '%s' used ephemeral retention and permanently closed; use conversation_ask for read-only questions against its closed context.",
				targetID,
			)
		case !isEphemeral && canSpawn:
			msg = fmt.Sprintf(
				"Conversation '%s' is permanently closed; use conversation_ask for read-only questions or conversation_spawn for new work.",
				targetID,
			)
		default:
			msg = fmt.Sprintf(
				"Conversation '%s' is permanently closed; use conversation_ask for read-only questions against its closed context.",
				targetID,
			)
		}
		return BoundedErrorReceiptAndRecord(code, msg, strictDetails, definitions.ErrorContentMaxBytes)

	case "max-open-children":
		msg := "Open child conversation limit reached. Terminate finished persistent child conversations with conversation_terminate to free a slot."
		var cleanDetails map[string]any
		if details != nil {
			cleanDetails = maps.Clone(details)
			delete(cleanDetails, "hint")
			if len(cleanDetails) == 0 {
				cleanDetails = nil
			}
		}
		return BoundedErrorReceiptAndRecord(code, msg, cleanDetails, definitions.ErrorContentMaxBytes)

	case "target-paused":
		var cleanDetails map[string]any
		if details != nil {
			cleanDetails = maps.Clone(details)
			delete(cleanDetails, "hint")
		}
		msg := message
		if msg == "" || (!canSpawn && strings.Contains(msg, "conversation_spawn")) {
			pauseReason, _ := cleanDetails["pauseReason"].(string)
			if pauseReason != "" {
				msg = fmt.Sprintf("Target conversation is paused (%s) and cannot accept this operation until resumed by the host.", pauseReason)
			} else {
				msg = "Target conversation is paused and cannot accept this operation until resumed by the host."
			}
		}
		return BoundedErrorReceiptAndRecord(code, msg, cleanDetails, definitions.ErrorContentMaxBytes)

	default:
		msg := message
		if !canSpawn && strings.Contains(msg, "conversation_spawn") {
			if toolName != "" {
				msg = fmt.Sprintf("%s failed (%s).", toolName, code)
			} else {
				msg = cmp.Or(code, "tool-error")
			}
		}
		return BoundedErrorReceiptAndRecord(code, msg, details, definitions.ErrorContentMaxBytes)
	}
}

// CollaborationErrorReceiptFromError projects a Go error (*errors.ModelError sanitized via
// errors.PublicDiagnostics, *errors.ServiceError, or arbitrary error) into a capability-aware
// bounded collaboration error receipt.
func CollaborationErrorReceiptFromError(err error, toolName string, canSpawn bool) BoundedErrorOutcome {
	code := "tool-error"
	var details map[string]any
	label := strings.TrimSpace(toolName)
	if label == "" {
		label = "collaboration tool"
	}
	msg := label + " failed"

	if me, ok := errors.AsModelError(err); ok {
		code = me.Code
		details = errors.PublicDiagnostics(me.Code, me.Details)
		msg = cmp.Or(me.Message, fmt.Sprintf("%s model call failed (%s).", label, code))
	} else if se, ok := errors.AsServiceError(err); ok {
		code = se.Code
		if se.IsModelError {
			details = errors.PublicDiagnostics(se.Code, se.Details)
		} else if se.Details != nil {
			details = maps.Clone(se.Details)
		}
		msg = cmp.Or(se.Message, fmt.Sprintf("%s failed (%s).", label, code))
	} else if err != nil && err.Error() != "" {
		msg = err.Error()
	}

	return collaborationErrorReceiptForTool(code, msg, details, toolName, canSpawn)
}
