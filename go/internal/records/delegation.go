package records

import (
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const (
	// DelegationPrefix is the journal key prefix for branch-scoped delegation records.
	DelegationPrefix = "delegation:"
	// MaxDelegationSummaryBytes bounds completed plain-text delegation summaries (4 KiB).
	MaxDelegationSummaryBytes = 4_096
	// MaxDelegationOutputBytes bounds completed structured contract delegation outputs (8 KiB).
	MaxDelegationOutputBytes = 8_192
	// MaxDelegationErrorMessageBytes bounds delegation failure error messages (1 KiB).
	MaxDelegationErrorMessageBytes = 1_024
)

// DelegationKind identifies how a delegation was initiated.
type DelegationKind string

const (
	DelegationKindSpawn    DelegationKind = "spawn"
	DelegationKindDelegate DelegationKind = "delegate"
)

// DelegationStatus is the lifecycle status of a `delegation:<callRef>` record.
type DelegationStatus string

const (
	DelegationStatusQueued    DelegationStatus = "queued"
	DelegationStatusRunning   DelegationStatus = "running"
	DelegationStatusCompleted DelegationStatus = "completed"
	DelegationStatusFailed    DelegationStatus = "failed"
	DelegationStatusCancelled DelegationStatus = "cancelled"
	DelegationStatusClosed    DelegationStatus = "closed"
	DelegationStatusPaused    DelegationStatus = "paused"
)

// IsDelegationUnsettled reports whether status is queued or running.
func IsDelegationUnsettled(status DelegationStatus) bool {
	return status == DelegationStatusQueued || status == DelegationStatusRunning
}

// IsDelegationAbnormalOrPaused reports whether status is failed, cancelled, closed, or paused.
func IsDelegationAbnormalOrPaused(status DelegationStatus) bool {
	switch status {
	case DelegationStatusFailed, DelegationStatusCancelled, DelegationStatusClosed, DelegationStatusPaused:
		return true
	default:
		return false
	}
}

// DelegationError is the bounded error summary stored on a failed delegation outcome.
type DelegationError struct {
	Code    string `json:"code"`
	Message string `json:"message,omitempty"`
}

// DelegationOutcome is the bounded settled outcome attached to a `delegation:<callRef>` record.
type DelegationOutcome struct {
	Status      DelegationStatus `json:"status"`
	Summary     string           `json:"summary,omitempty"`
	Output      any              `json:"output,omitempty"`
	Error       *DelegationError `json:"error,omitempty"`
	PauseReason string           `json:"pauseReason,omitempty"`
}

// DelegationRecord is the durable `delegation:<callRef>` record decoupling parent/child turns.
type DelegationRecord struct {
	DelegationRef           string             `json:"delegationRef"`
	Kind                    DelegationKind     `json:"kind"`
	DelegatorConversationID string             `json:"delegatorConversationId"`
	DelegatorTurnID         string             `json:"delegatorTurnId"`
	TargetConversationID    string             `json:"targetConversationId"`
	TargetTurnID            *string            `json:"targetTurnId"`
	Status                  DelegationStatus   `json:"status"`
	CreatedAt               string             `json:"createdAt"`
	SettledAt               *string            `json:"settledAt"`
	PauseReason             *string            `json:"pauseReason"`
	Outcome                 *DelegationOutcome `json:"outcome"`
	DeliveredToDelegator    bool               `json:"deliveredToDelegator"`
	ObservedByDelegator     bool               `json:"observedByDelegator"`
	ArtifactRefs            []string           `json:"artifactRefs,omitempty"`
	ProducerCallRefs        map[string]string  `json:"producerCallRefs,omitempty"`
}

// DelegationKey returns the canonical journal key `delegation:<callRef>`.
func DelegationKey(callRef string) string {
	return DelegationPrefix + callRef
}

// BuildCompletedDelegationOutcome builds a bounded completed outcome:
//   - Plain reply: `Summary <= 4096 B` (UTF-8 safe), omits `Output`.
//   - Structured contract: `Output <= 8192 B` (degrading to `{"_truncated": true, "bytes": N}`),
//     plus optional `Summary <= 4096 B` when non-blank reply text exists.
func BuildCompletedDelegationOutcome(outputKind, replyText string, contractOutput any) DelegationOutcome {
	out := DelegationOutcome{Status: DelegationStatusCompleted}
	if outputKind == "contract" && contractOutput != nil {
		raw, err := util.MarshalNoEscape(contractOutput)
		if err == nil && len(raw) <= MaxDelegationOutputBytes {
			out.Output = util.DeepCloneJSON(contractOutput)
		} else {
			out.Output = map[string]any{
				"_truncated": true,
				"bytes":      len(raw),
			}
		}
		if hasNonWhitespace(replyText) {
			out.Summary = util.TruncateUTF8Bytes(replyText, MaxDelegationSummaryBytes)
		}
		return out
	}
	out.Summary = util.TruncateUTF8Bytes(replyText, MaxDelegationSummaryBytes)
	return out
}

// BuildTerminalDelegationOutcome builds a bounded terminal outcome for failed/cancelled/closed/paused.
func BuildTerminalDelegationOutcome(status DelegationStatus, errCode, errMsg, pauseReason string) DelegationOutcome {
	out := DelegationOutcome{
		Status:      status,
		PauseReason: pauseReason,
	}
	if errCode != "" || errMsg != "" {
		out.Error = &DelegationError{
			Code:    errCode,
			Message: util.TruncateUTF8Bytes(errMsg, MaxDelegationErrorMessageBytes),
		}
	}
	return out
}

func hasNonWhitespace(s string) bool {
	for i := range len(s) {
		switch s[i] {
		case ' ', '\t', '\n', '\r':
			continue
		default:
			return true
		}
	}
	return false
}
