package records

import (
	"slices"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// Canonical runtime event kind string constants (Schema v7).
const (
	EventConversationConsulted     = "conversation_consulted"
	EventConversationInboxDelivery = "conversation_inbox_delivery"
	EventDelegationAssigned        = "delegation_assigned"
	EventDelegationSettled         = "delegation_settled"
	EventRouteHandoff              = "route_handoff"
	EventToolSchedulingResults     = "tool_scheduling_results"
	EventStrictModeNudge           = "strict_mode_nudge"
	EventTaskBoardSettleReminder   = "task_board_settle_reminder"
	EventCompletionSettleFeedback  = "completion_settle_feedback"
	EventCompactedContextAnchor    = "compacted_context_anchor"
	EventTaskBoardNotice           = "task_board_notice"
	EventToolChangesNotice         = "tool_changes_notice"

	// RouteHandoffMessage is the neutral English guidance persisted once on a cross-model/cross-binding switch.
	RouteHandoffMessage = "Model route changed during an active tool-calling step. Previous reasoning traces are omitted; review the tool calls and results above and continue the task directly."
)

// PersistentRuntimeEventKinds is the closed 9-kind set permitted in durable history and SidebandCommit.RecordEvent.
var PersistentRuntimeEventKinds = []string{
	EventConversationConsulted,
	EventConversationInboxDelivery,
	EventDelegationAssigned,
	EventDelegationSettled,
	EventRouteHandoff,
	EventToolSchedulingResults,
	EventStrictModeNudge,
	EventTaskBoardSettleReminder,
	EventCompletionSettleFeedback,
}

// TransientRuntimeEventKinds is the closed 3-kind set restricted strictly to transient outbound ModelPayload projection.
var TransientRuntimeEventKinds = []string{
	EventCompactedContextAnchor,
	EventTaskBoardNotice,
	EventToolChangesNotice,
}

// RuntimeEventKinds is the closed 12-kind canonical runtime event table (9 persistent + 3 transient-only).
var RuntimeEventKinds = []string{
	EventConversationConsulted,
	EventConversationInboxDelivery,
	EventDelegationAssigned,
	EventDelegationSettled,
	EventRouteHandoff,
	EventToolSchedulingResults,
	EventStrictModeNudge,
	EventTaskBoardSettleReminder,
	EventCompletionSettleFeedback,
	EventCompactedContextAnchor,
	EventTaskBoardNotice,
	EventToolChangesNotice,
}

// ValidMessageRoles lists all valid message roles accepted by messageSummaries/messagesPage filters and replay.
var ValidMessageRoles = []string{
	"user",
	"assistant",
	"tool",
	"event",
	"system",
}

// IsPersistentRuntimeEventKind reports whether kind is one of the 9 durable runtime event kinds.
func IsPersistentRuntimeEventKind(kind string) bool {
	return slices.Contains(PersistentRuntimeEventKinds, kind)
}

// IsTransientRuntimeEventKind reports whether kind is one of the 3 transient-only runtime event kinds.
func IsTransientRuntimeEventKind(kind string) bool {
	return slices.Contains(TransientRuntimeEventKinds, kind)
}

// IsRuntimeEventKind reports whether kind belongs to the closed 12-kind runtime event catalog.
func IsRuntimeEventKind(kind string) bool {
	return slices.Contains(RuntimeEventKinds, kind)
}

// IsValidMessageRole reports whether role is a valid Schema v7 message role (`user | assistant | tool | event | system`).
func IsValidMessageRole(role string) bool {
	return slices.Contains(ValidMessageRoles, role)
}

// RuntimeEventSpec is the validated descriptor accepted by SidebandCommit.RecordEvent.
type RuntimeEventSpec struct {
	Event   string              `json:"event"`
	Content string              `json:"content"`
	Meta    map[string]any      `json:"meta,omitempty"`
	Parts   []StoredMessagePart `json:"parts,omitempty"`
}

// RuntimeEventRecord is a persisted staged runtime event stored in `ConversationRecord.StagedEvents`
// while active or paused, and materialized into `role: "event"` messages on BoundaryCommit / idle.
type RuntimeEventRecord struct {
	Event     string              `json:"event"`
	Content   string              `json:"content"`
	Meta      map[string]any      `json:"meta,omitempty"`
	Parts     []StoredMessagePart `json:"parts,omitempty"`
	CreatedAt string              `json:"createdAt"`
}

// ValidatePersistentRuntimeEvent strictly validates spec against the 9 persistent runtime event kinds.
// Transient-only and unknown kinds are rejected with 400 invalid-input.
func ValidatePersistentRuntimeEvent(spec RuntimeEventSpec) (RuntimeEventSpec, error) {
	if !IsPersistentRuntimeEventKind(spec.Event) {
		return RuntimeEventSpec{}, errors.NewService("invalid-input", 400, "", map[string]any{
			"field": "event",
			"event": spec.Event,
		})
	}
	var cleanMeta map[string]any
	if len(spec.Meta) > 0 {
		if _, err := util.CanonicalJSONBytes(spec.Meta); err != nil {
			return RuntimeEventSpec{}, errors.NewService("invalid-input", 400, "", map[string]any{"field": "meta"})
		}
		cleanMeta, _ = util.DeepCloneJSON(spec.Meta).(map[string]any)
	}
	var cleanParts []StoredMessagePart
	if len(spec.Parts) > 0 {
		cleanParts = slices.Clone(spec.Parts)
	}
	return RuntimeEventSpec{
		Event:   spec.Event,
		Content: spec.Content,
		Meta:    cleanMeta,
		Parts:   cleanParts,
	}, nil
}

// ValidatePersistentRuntimeEventMap strictly validates an untrusted JSON object against the 9 persistent event kinds.
func ValidatePersistentRuntimeEventMap(raw map[string]any) (map[string]any, error) {
	if raw == nil {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "event"})
	}
	if err := util.OnlyKeys(raw, []string{"event", "content", "meta", "parts"}, "invalid-input"); err != nil {
		return nil, err
	}
	ev, ok := raw["event"].(string)
	if !ok || !IsPersistentRuntimeEventKind(ev) {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{
			"field": "event",
			"event": ev,
		})
	}
	content, ok := raw["content"].(string)
	if !ok {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "content"})
	}
	clean := map[string]any{
		"event":   ev,
		"content": content,
	}
	if rawMeta, exists := raw["meta"]; exists && rawMeta != nil {
		m, ok := rawMeta.(map[string]any)
		if !ok {
			return nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "meta"})
		}
		if len(m) > 0 {
			if _, err := util.CanonicalJSONBytes(m); err != nil {
				return nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "meta"})
			}
			clean["meta"] = util.DeepCloneJSON(m)
		}
	}
	if rawParts, exists := raw["parts"]; exists && rawParts != nil {
		arr, ok := rawParts.([]any)
		if !ok {
			return nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "parts"})
		}
		if len(arr) > 0 {
			if _, err := util.CanonicalJSONBytes(arr); err != nil {
				return nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "parts"})
			}
			clean["parts"] = util.DeepCloneJSON(arr)
		}
	}
	return clean, nil
}
