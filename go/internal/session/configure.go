package session

import (
	"context"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/collaboration"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
)

// ConfigureConversationPatch is the host-owned safe-boundary configuration patch
// (`model`, tri-state `effort`, tri-state `maxOutputTokens`).
type ConfigureConversationPatch = definitions.ConversationConfigurePatch

// ConfigureConversationResult is the structured receipt returned by Configure across
// `active` (`applied: "queued"`), `paused` (`applied: "immediate"`, non-waking), and
// `idle` (`applied: "immediate"` or `"queued"` behind pending work).
type ConfigureConversationResult struct {
	ConversationID  string         `json:"conversationId"`
	Lifecycle       string         `json:"lifecycle"`
	Applied         string         `json:"applied"` // "immediate" | "queued"
	Model           string         `json:"model"`
	Effort          string         `json:"effort,omitempty"`
	MaxOutputTokens *uint64        `json:"maxOutputTokens,omitempty"`
	Conversation    map[string]any `json:"conversation,omitempty"`
}

// ToMap converts ConfigureConversationResult into its canonical JSON map representation.
func (r ConfigureConversationResult) ToMap() map[string]any {
	out := map[string]any{
		"conversationId": r.ConversationID,
		"lifecycle":      r.Lifecycle,
		"applied":        r.Applied,
		"model":          r.Model,
	}
	if r.Effort != "" {
		out["effort"] = r.Effort
	}
	if r.MaxOutputTokens != nil {
		out["maxOutputTokens"] = *r.MaxOutputTokens
	}
	if r.Conversation != nil {
		out["conversation"] = cloneMap(r.Conversation)
	}
	return out
}

// TerminateConversationResult is the canonical structured receipt returned by
// `ConversationHandle.Terminate` and `ConversationRegistry.Terminate`.
type TerminateConversationResult = collaboration.TerminateResult

// ConfigureConversation applies a non-waking safe-boundary `(model, effort, maxOutputTokens)`
// patch to conversationID (empty defaults to current foreground conversation):
//   - `active`: dual-validates against turn-pinned and live surfaces, queues non-interruptive
//     config-only `steer` (`applied: "queued"`);
//   - `paused`: updates `activeBinding` in-place preserving `lifecycle: "paused"` and
//     `pauseReason`/`pauseNote` without waking (`applied: "immediate"`);
//   - `idle`: replays persisted FIFO pending directives; queues behind message/delegation backlog
//     (`applied: "queued"`) or folds atomically with safe point (`applied: "immediate"`).
func (s *Session) ConfigureConversation(
	ctx context.Context,
	conversationID string,
	patch ConfigureConversationPatch,
) (*ConfigureConversationResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cid := conversationID
	if cid == "" {
		if err := s.core.WithState(ctx, func(st *host.SessionState) error {
			cid = s.core.ForegroundConversationIDLocked(st)
			return nil
		}); err != nil {
			return nil, err
		}
	}

	res, err := collaboration.ExecuteConfigure(
		ctx,
		s.core,
		s.BuildCollaborationHost(),
		cid,
		patch,
		"",
	)
	if err != nil {
		return nil, err
	}
	s.OnIdleChange()

	return &ConfigureConversationResult{
		ConversationID:  res.ConversationID,
		Lifecycle:       res.Lifecycle,
		Applied:         res.Applied,
		Model:           res.Model,
		Effort:          res.Effort,
		MaxOutputTokens: cloneUint64Ptr(res.MaxOutputTokens),
		Conversation:    cloneMap(res.Conversation),
	}, nil
}
