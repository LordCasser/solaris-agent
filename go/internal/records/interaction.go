package records

const (
	// InteractionPrefix is the journal key prefix for persistent HITL interaction records.
	InteractionPrefix = "interaction:"
)

// InteractionKind classifies a persistent HITL interaction request.
type InteractionKind string

const (
	InteractionKindAskUser      InteractionKind = "ask_user"
	InteractionKindToolApproval InteractionKind = "tool_approval"
)

// IsValid reports whether k is a valid InteractionKind.
func (k InteractionKind) IsValid() bool {
	return k == InteractionKindAskUser || k == InteractionKindToolApproval
}

// InteractionStatus is the lifecycle state of a persistent HITL interaction.
type InteractionStatus string

const (
	InteractionStatusPending   InteractionStatus = "pending"
	InteractionStatusResolved  InteractionStatus = "resolved"
	InteractionStatusExpired   InteractionStatus = "expired"
	InteractionStatusCancelled InteractionStatus = "cancelled"
)

// IsValid reports whether s is a valid InteractionStatus.
func (s InteractionStatus) IsValid() bool {
	switch s {
	case InteractionStatusPending, InteractionStatusResolved, InteractionStatusExpired, InteractionStatusCancelled:
		return true
	default:
		return false
	}
}

// IsTerminal reports whether the interaction is no longer pending.
func (s InteractionStatus) IsTerminal() bool {
	return s != InteractionStatusPending
}

// InteractionTimeoutBehavior defines what happens when a pending interaction expires.
type InteractionTimeoutBehavior string

const (
	InteractionTimeoutReturnNotice InteractionTimeoutBehavior = "return_timeout_notice"
	InteractionTimeoutFailTool     InteractionTimeoutBehavior = "fail_tool"
	InteractionTimeoutDenyAndFail  InteractionTimeoutBehavior = "deny_and_fail"
)

// IsValid reports whether b is a valid InteractionTimeoutBehavior.
func (b InteractionTimeoutBehavior) IsValid() bool {
	switch b {
	case InteractionTimeoutReturnNotice, InteractionTimeoutFailTool, InteractionTimeoutDenyAndFail:
		return true
	default:
		return false
	}
}

// InteractionResolution carries the structured human/host resolution payload for an interaction.
type InteractionResolution map[string]any

// InteractionRecord is the durable `interaction:<interactionId>` record.
type InteractionRecord struct {
	InteractionID   string                     `json:"interactionId"`
	SessionID       string                     `json:"sessionId"`
	ConversationID  string                     `json:"conversationId"`
	TurnID          string                     `json:"turnId"`
	CallRef         string                     `json:"callRef"`
	Kind            InteractionKind            `json:"kind"`
	Payload         map[string]any             `json:"payload"`
	CreatedAt       string                     `json:"createdAt"`
	ExpiresAt       string                     `json:"expiresAt"`
	TimeoutBehavior InteractionTimeoutBehavior `json:"timeoutBehavior"`
	Status          InteractionStatus          `json:"status"`
	Resolution      InteractionResolution      `json:"resolution,omitempty"`
	SettledAt       string                     `json:"settledAt,omitempty"`
	CancelReason    string                     `json:"cancelReason,omitempty"`
}

// InteractionKey returns the canonical journal key `interaction:<id>`.
func InteractionKey(id string) string {
	return InteractionPrefix + id
}
