// Package records defines Schema v8 orthogonal journal key spaces, durable record DTOs,
// pure validation/projection helpers, and usage-statistics@1.0.0 aggregation (Layer 1).
//
// Layer 1 strictly forbids OS, network, process, or syscall I/O imports.
package records

import (
	"slices"
	"strconv"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const (
	// SessionSchemaVersion is the persisted journal schema version (Schema v8).
	SessionSchemaVersion uint64 = 8
	// RootConversationID is the canonical root conversation identifier.
	RootConversationID = "main"
	// MaxConversationMetadataBytes caps serialized conversation metadata (16 KiB).
	MaxConversationMetadataBytes = 16 * 1024

	// Orthogonal journal record keys and prefixes.
	SessionPrefix         = "session:"
	SessionMetaKey        = "session:meta"
	SessionOverridesKey   = "session:overrides"
	BindingKey            = "binding"
	ConversationPrefix    = "conversation:"
	ConvPrefix            = "conv:"
	DirectivePrefix       = "directive:"
	SidebandPrefix        = "sideband:"
	SubtreeClosePrefix    = "subtree-close:"
	SubtreeReparentPrefix = "subtree-reparent:"
)

// ConversationLifecycle is the durable lifecycle state of one conversation.
type ConversationLifecycle string

const (
	LifecycleIdle   ConversationLifecycle = "idle"
	LifecycleActive ConversationLifecycle = "active"
	LifecyclePaused ConversationLifecycle = "paused"
	LifecycleClosed ConversationLifecycle = "closed"
)

// IsValid reports whether l is a valid ConversationLifecycle.
func (l ConversationLifecycle) IsValid() bool {
	switch l {
	case LifecycleIdle, LifecycleActive, LifecyclePaused, LifecycleClosed:
		return true
	default:
		return false
	}
}

// ReActPhase is the 11-phase execution state machine of a conversation turn driver.
type ReActPhase string

const (
	PhaseIdle            ReActPhase = "Idle"
	PhaseBoundaryCommit  ReActPhase = "BoundaryCommit"
	PhaseBlockingCompact ReActPhase = "BlockingCompact"
	PhaseSampling        ReActPhase = "Sampling"
	PhaseBatchAdmit      ReActPhase = "BatchAdmit"
	PhaseCoalescing      ReActPhase = "Coalescing"
	PhaseSuspendedWait   ReActPhase = "SuspendedWait"
	PhasePairReceipts    ReActPhase = "PairReceipts"
	PhaseCompletionGate  ReActPhase = "CompletionGate"
	PhasePaused          ReActPhase = "Paused"
	PhaseClosed          ReActPhase = "Closed"
)

// PauseReason classifies why a conversation is in LifecyclePaused.
type PauseReason string

const (
	PauseReasonUserInterrupt       PauseReason = "user_interrupt"
	PauseReasonQuotaPaused         PauseReason = "quota_paused"
	PauseReasonHostPause           PauseReason = "host_pause"
	PauseReasonImplementationDrift PauseReason = "implementation-drift"
)

// IsValid reports whether r is a valid PauseReason.
func (r PauseReason) IsValid() bool {
	switch r {
	case PauseReasonUserInterrupt, PauseReasonQuotaPaused, PauseReasonHostPause, PauseReasonImplementationDrift:
		return true
	default:
		return false
	}
}

// ConversationCreator records whether a conversation was created by the host or via delegation.
type ConversationCreator struct {
	Kind     string `json:"kind"` // "host" | "delegation"
	CallerID string `json:"callerId,omitempty"`
	TurnID   string `json:"turnId,omitempty"`
	CallRef  string `json:"callRef,omitempty"`
}

// ActiveBinding is the persisted active model, effort, preset, skill, and duration binding on a conversation.
type ActiveBinding struct {
	Model             string   `json:"model"`
	Effort            *string  `json:"effort,omitempty"`
	MaxOutputTokens   *uint64  `json:"maxOutputTokens,omitempty"`
	InstructionPreset string   `json:"instructionPreset,omitempty"`
	SettlePreset      *string  `json:"settlePreset,omitempty"`
	Tools             []string `json:"tools,omitempty"`
	AllowAskUser      bool     `json:"allowAskUser"`
	LoadedSkills      []string `json:"loadedSkills"`
	TurnDurationMS    *uint64  `json:"turnDurationMs,omitempty"`
}

// ConversationToolPool is the neutral per-conversation tool pool boundary persisted on ConversationRecord.
type ConversationToolPool struct {
	Mode          string   `json:"mode"` // "locked" | "dynamic"
	Tools         []string `json:"tools,omitempty"`
	AllowedTools  []string `json:"allowedTools,omitempty"`
	AllowedGroups []string `json:"allowedGroups,omitempty"`
}

// ParseConversationToolPool validates a decoded JSON object into a ConversationToolPool.
func ParseConversationToolPool(v any) (*ConversationToolPool, error) {
	corrupt := func() error { return errors.NewService("corrupt-session", 503, "", nil) }
	obj, ok := v.(map[string]any)
	if !ok || obj == nil {
		return nil, corrupt()
	}
	mode, _ := obj["mode"].(string)
	switch mode {
	case "locked":
		for k := range obj {
			if k != "mode" && k != "tools" {
				return nil, corrupt()
			}
		}
		tools, ok := strictNonEmptyStringSlice(obj["tools"])
		if !ok {
			return nil, corrupt()
		}
		return &ConversationToolPool{Mode: "locked", Tools: tools}, nil
	case "dynamic":
		for k := range obj {
			if k != "mode" && k != "allowedTools" && k != "allowedGroups" {
				return nil, corrupt()
			}
		}
		var allowedTools []string
		if raw, exists := obj["allowedTools"]; exists && raw != nil {
			var ok bool
			allowedTools, ok = strictNonEmptyStringSlice(raw)
			if !ok {
				return nil, corrupt()
			}
		}
		var allowedGroups []string
		if raw, exists := obj["allowedGroups"]; exists && raw != nil {
			var ok bool
			allowedGroups, ok = strictNonEmptyStringSlice(raw)
			if !ok {
				return nil, corrupt()
			}
			for _, pat := range allowedGroups {
				if !definitions.IsValidGroupPattern(pat) {
					return nil, corrupt()
				}
			}
		}
		return &ConversationToolPool{
			Mode:          "dynamic",
			AllowedTools:  allowedTools,
			AllowedGroups: allowedGroups,
		}, nil
	default:
		return nil, corrupt()
	}
}

// ConversationRecord is the durable `conversation:<cid>` record in Schema v8.
type ConversationRecord struct {
	ConversationID  string                    `json:"conversationId"`
	ParentID        *string                   `json:"parentId"`
	Depth           uint32                    `json:"depth"`
	RemainingDepth  uint32                    `json:"remainingDepth"`
	MaxDepthCeiling uint32                    `json:"maxDepthCeiling"`
	ProfileKey      string                    `json:"profileKey"`
	CreatedBy       ConversationCreator       `json:"createdBy"`
	ToolPool        ConversationToolPool      `json:"toolPool"`
	Retention       string                    `json:"retention"`
	ActiveBinding   ActiveBinding             `json:"activeBinding"`
	Lifecycle       ConversationLifecycle     `json:"lifecycle"`
	PauseReason     PauseReason               `json:"pauseReason,omitempty"`
	PauseNote       string                    `json:"pauseNote,omitempty"`
	ActiveTurnID    *string                   `json:"activeTurnId"`
	ActiveBranchID  string                    `json:"activeBranchId"`
	MessageCount    uint64                    `json:"messageCount"`
	StagedEvents    []RuntimeEventRecord      `json:"stagedEvents"`
	Metadata        map[string]any            `json:"metadata,omitempty"`
	Meta            map[string]map[string]any `json:"meta,omitempty"`
	CreatedAt       string                    `json:"createdAt"`
	ClosedAt        string                    `json:"closedAt,omitempty"`
}

// SessionMetaRecord is the durable `session:meta` record in Schema v8.
type SessionMetaRecord struct {
	SessionID                string         `json:"sessionId"`
	SchemaVersion            uint64         `json:"schemaVersion"`
	RootConversationID       string         `json:"rootConversationId"`
	RootProfileID            string         `json:"rootProfileId,omitempty"`
	ForegroundConversationID string         `json:"foregroundConversationId"`
	Metadata                 map[string]any `json:"metadata,omitempty"`
	LimitOverrides           map[string]any `json:"limitOverrides,omitempty"`
	MaxSessionTokens         *uint64        `json:"maxSessionTokens,omitempty"`
	WorkspaceInstructions    string         `json:"workspaceInstructions,omitempty"`
	CreatedAt                string         `json:"createdAt"`
	UpdatedAt                string         `json:"updatedAt,omitempty"`
}

// BindingRecord is the durable `binding` record tracking accepted host implementation hashes.
type BindingRecord struct {
	BoundHash     string `json:"boundHash"`
	AvailableHash string `json:"availableHash"`
	BoundAt       string `json:"boundAt"`
}

// SessionOverridesLayer holds materialized tool and tool-group override states for one layer.
type SessionOverridesLayer struct {
	ToolGroups map[string]string `json:"toolGroups"`
	Tools      map[string]string `json:"tools"`
}

// SessionOverridesRecord is the durable `session:overrides` record persisted for session-scoped overrides.
type SessionOverridesRecord struct {
	ToolGroups map[string]string `json:"toolGroups"`
	Tools      map[string]string `json:"tools"`
	UpdatedAt  string            `json:"updatedAt"`
}

// PendingDirectiveStatus is the lifecycle state of a durable queued directive.
type PendingDirectiveStatus string

const (
	PendingDirectiveQueued    PendingDirectiveStatus = "queued"
	PendingDirectiveIncluded  PendingDirectiveStatus = "included"
	PendingDirectiveReclaimed PendingDirectiveStatus = "reclaimed"
	PendingDirectiveCancelled PendingDirectiveStatus = "cancelled"
)

// PendingDelegationPayload embeds a queued delegation inside a PendingDirectiveRecord.
type PendingDelegationPayload struct {
	DelegationRef      string   `json:"delegationRef"`
	FromConversationID string   `json:"fromConversationId"`
	FromTurnID         string   `json:"fromTurnId"`
	Prompt             string   `json:"prompt,omitempty"`
	ArtifactRefs       []string `json:"artifactRefs,omitempty"`
}

// PendingDirectiveRecord is the durable `conv:<cid>:pending-directive:<requestId>` record.
type PendingDirectiveRecord struct {
	RequestID               string                    `json:"requestId"`
	ConversationID          string                    `json:"conversationId"`
	Control                 string                    `json:"control"` // "followUp" | "steer" | "interrupt"
	Reduced                 map[string]any            `json:"reduced,omitempty"`
	NextBinding             *ActiveBinding            `json:"nextBinding,omitempty"`
	NextMaxSessionTokens    *uint64                   `json:"nextMaxSessionTokens,omitempty"`
	ReclaimQueuedInputs     *bool                     `json:"reclaimQueuedInputs,omitempty"`
	CancelRunningTools      *bool                     `json:"cancelRunningTools,omitempty"`
	DiscardUncommittedDraft *bool                     `json:"discardUncommittedDraft,omitempty"`
	Delegation              *PendingDelegationPayload `json:"delegation,omitempty"`
	DelegationRef           string                    `json:"delegationRef,omitempty"`
	Status                  PendingDirectiveStatus    `json:"status"`
	Order                   uint64                    `json:"order,omitzero"`
	Sequence                uint64                    `json:"sequence,omitzero"`
	Fingerprint             string                    `json:"fingerprint,omitempty"`
	PayloadHash             string                    `json:"payloadHash,omitempty"`
	CreatedAt               string                    `json:"createdAt"`
	SettledAt               string                    `json:"settledAt,omitempty"`
	CancelledAt             string                    `json:"cancelledAt,omitempty"`
	CancelReason            string                    `json:"cancelReason,omitempty"`
}

// PostToInboxWakeMode controls whether posting to a conversation's inbox wakes an idle conversation.
type PostToInboxWakeMode string

const (
	PostToInboxWakeAlways   PostToInboxWakeMode = "always"
	PostToInboxWakeIfActive PostToInboxWakeMode = "if_active"
	PostToInboxWakeNever    PostToInboxWakeMode = "never"
)

// IsValid reports whether w is a valid PostToInboxWakeMode.
func (w PostToInboxWakeMode) IsValid() bool {
	return w == PostToInboxWakeAlways || w == PostToInboxWakeIfActive || w == PostToInboxWakeNever
}

// InboxRecord is the durable `conv:<cid>:inbox:<messageId>` record.
type InboxRecord struct {
	MessageID          string              `json:"messageId"`
	FromConversationID string              `json:"fromConversationId,omitempty"`
	Source             string              `json:"source,omitempty"`
	ToConversationID   string              `json:"toConversationId"`
	SenderCallRef      string              `json:"senderCallRef,omitempty"`
	Content            string              `json:"content,omitempty"`
	Data               map[string]any      `json:"data,omitempty"`
	ArtifactRefs       []string            `json:"artifactRefs,omitempty"`
	ProducerCallRef    string              `json:"producerCallRef,omitempty"`
	ProducerCallRefs   map[string]string   `json:"producerCallRefs,omitempty"`
	CoalesceKey        string              `json:"coalesceKey,omitempty"`
	CoalesceCount      int                 `json:"coalesceCount,omitzero"`
	Wake               PostToInboxWakeMode `json:"wake,omitempty"`
	RequestID          string              `json:"requestId,omitempty"`
	Status             string              `json:"status"` // "queued" | "delivered" | "cancelled"
	CreatedAt          string              `json:"createdAt"`
	UpdatedAt          string              `json:"updatedAt,omitempty"`
	DeliveredAt        string              `json:"deliveredAt,omitempty"`
	CancelledAt        string              `json:"cancelledAt,omitempty"`
}

// Key builders & parsers.
func ConversationKey(cid string) string { return ConversationPrefix + cid }
func MessageKey(cid string, index uint64) string {
	return ConvPrefix + cid + ":msg:" + strconv.FormatUint(index, 10)
}
func MessagePrefixFor(cid string) string          { return ConvPrefix + cid + ":msg:" }
func TurnKey(cid, turnID string) string           { return ConvPrefix + cid + ":turn:" + turnID }
func CompactionKey(cid string) string             { return ConvPrefix + cid + ":compaction" }
func CompactionViewKey(cid, viewID string) string { return ConvPrefix + cid + ":compaction:" + viewID }
func CompactionViewPrefixFor(cid string) string   { return ConvPrefix + cid + ":compaction:" }
func InboxKey(cid, msgID string) string           { return ConvPrefix + cid + ":inbox:" + msgID }
func PendingDirectiveKey(cid, reqID string) string {
	return ConvPrefix + cid + ":pending-directive:" + reqID
}
func DirectiveKey(cid, reqID string) string { return DirectivePrefix + cid + ":" + reqID }
func SidebandKey(cid, runID string) string  { return SidebandPrefix + cid + ":" + runID }

// ParseMessageKey parses `conv:<cid>:msg:<index>`.
func ParseMessageKey(key string) (cid string, index uint64, ok bool) {
	rest, found := strings.CutPrefix(key, ConvPrefix)
	if !found {
		return "", 0, false
	}
	c, idxStr, found := strings.Cut(rest, ":msg:")
	if !found || c == "" || strings.Contains(c, ":") || idxStr == "" {
		return "", 0, false
	}
	if len(idxStr) > 1 && idxStr[0] == '0' {
		return "", 0, false
	}
	idx, err := strconv.ParseUint(idxStr, 10, 64)
	if err != nil || idx > util.MaxSafeInt {
		return "", 0, false
	}
	return c, idx, true
}

// ParseTurnKey parses `conv:<cid>:turn:<turnId>`.
func ParseTurnKey(key string) (cid, turnID string, ok bool) {
	rest, found := strings.CutPrefix(key, ConvPrefix)
	if !found {
		return "", "", false
	}
	c, tid, found := strings.Cut(rest, ":turn:")
	if !found || c == "" || tid == "" || strings.Contains(c, ":") || strings.Contains(tid, ":") {
		return "", "", false
	}
	return c, tid, true
}

// ParseInboxKey parses `conv:<cid>:inbox:<msgId>`.
func ParseInboxKey(key string) (cid, msgID string, ok bool) {
	rest, found := strings.CutPrefix(key, ConvPrefix)
	if !found {
		return "", "", false
	}
	c, mid, found := strings.Cut(rest, ":inbox:")
	if !found || c == "" || mid == "" || strings.Contains(c, ":") || strings.Contains(mid, ":") {
		return "", "", false
	}
	return c, mid, true
}

// ParseCompactionKey parses `conv:<cid>:compaction` or `conv:<cid>:compaction:<viewId>`.
func ParseCompactionKey(key string) (cid string, ok bool) {
	rest, found := strings.CutPrefix(key, ConvPrefix)
	if !found {
		return "", false
	}
	if c, hasSuffix := strings.CutSuffix(rest, ":compaction"); hasSuffix {
		if c == "" || strings.Contains(c, ":") {
			return "", false
		}
		return c, true
	}
	c, viewID, found := strings.Cut(rest, ":compaction:")
	if !found || c == "" || viewID == "" || strings.Contains(c, ":") {
		return "", false
	}
	return c, true
}

// ParsePendingDirectiveKey parses `conv:<cid>:pending-directive:<reqId>`.
func ParsePendingDirectiveKey(key string) (cid, reqID string, ok bool) {
	rest, found := strings.CutPrefix(key, ConvPrefix)
	if !found {
		return "", "", false
	}
	c, rid, found := strings.Cut(rest, ":pending-directive:")
	if !found || c == "" || rid == "" || strings.Contains(c, ":") {
		return "", "", false
	}
	return c, rid, true
}

// ValidateSessionSchemaVersion validates `session:meta.schemaVersion == SessionSchemaVersion` (8)
// strictly BEFORE parsing any conversation record.
func ValidateSessionSchemaVersion(meta map[string]any) error {
	if meta == nil {
		return errors.NewService("corrupt-session", 503, "", nil)
	}
	raw, exists := meta["schemaVersion"]
	if !exists {
		return errors.NewService("session-schema-unsupported", 409, "", map[string]any{
			"found":     nil,
			"supported": SessionSchemaVersion,
		})
	}
	ver, ok := util.ParseSafeNonNegInt(raw)
	if !ok || ver != SessionSchemaVersion {
		return errors.NewService("session-schema-unsupported", 409, "", map[string]any{
			"found":     raw,
			"supported": SessionSchemaVersion,
		})
	}
	return nil
}

// RootConversationIDFromMeta extracts `rootConversationId` defaulting to RootConversationID ("main").
func RootConversationIDFromMeta(meta map[string]any) string {
	if meta != nil {
		if s, ok := meta["rootConversationId"].(string); ok && s != "" {
			return s
		}
	}
	return RootConversationID
}

// ForegroundConversationIDFromMeta extracts `foregroundConversationId`, falling back to RootConversationIDFromMeta.
func ForegroundConversationIDFromMeta(meta map[string]any) string {
	if meta != nil {
		if s, ok := meta["foregroundConversationId"].(string); ok && s != "" {
			return s
		}
	}
	return RootConversationIDFromMeta(meta)
}

// CompactCancelledInbox produces a zero-payload-copy cancellation tombstone for a queued inbox record.
func CompactCancelledInbox(rec InboxRecord, cancelledAt string) InboxRecord {
	return InboxRecord{
		MessageID:          rec.MessageID,
		FromConversationID: rec.FromConversationID,
		Source:             rec.Source,
		ToConversationID:   rec.ToConversationID,
		SenderCallRef:      rec.SenderCallRef,
		CoalesceKey:        rec.CoalesceKey,
		RequestID:          rec.RequestID,
		Status:             "cancelled",
		CreatedAt:          rec.CreatedAt,
		CancelledAt:        cancelledAt,
	}
}

// CompactCancelledPendingDirective produces a compact tombstone stripping large directive payloads.
func CompactCancelledPendingDirective(rec PendingDirectiveRecord, cancelledAt, cancelReason string) PendingDirectiveRecord {
	var del *PendingDelegationPayload
	if rec.Delegation != nil {
		del = &PendingDelegationPayload{
			DelegationRef:      rec.Delegation.DelegationRef,
			FromConversationID: rec.Delegation.FromConversationID,
			FromTurnID:         rec.Delegation.FromTurnID,
		}
	}
	return PendingDirectiveRecord{
		RequestID:      rec.RequestID,
		ConversationID: rec.ConversationID,
		Control:        rec.Control,
		Delegation:     del,
		DelegationRef:  rec.DelegationRef,
		Status:         PendingDirectiveCancelled,
		Order:          rec.Order,
		Sequence:       rec.Sequence,
		Fingerprint:    rec.Fingerprint,
		PayloadHash:    rec.PayloadHash,
		CreatedAt:      rec.CreatedAt,
		CancelledAt:    cancelledAt,
		CancelReason:   cancelReason,
	}
}

func strictNonEmptyStringSlice(raw any) ([]string, bool) {
	switch list := raw.(type) {
	case []string:
		for _, s := range list {
			if s == "" {
				return nil, false
			}
		}
		return slices.Clone(list), true
	case []any:
		out := make([]string, len(list))
		for i, item := range list {
			s, ok := item.(string)
			if !ok || s == "" {
				return nil, false
			}
			out[i] = s
		}
		return out, true
	default:
		return nil, false
	}
}
