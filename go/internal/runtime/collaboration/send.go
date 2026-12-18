package collaboration

import (
	"context"
	"maps"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

var sendArgumentKeys = []string{
	"targetId",
	"content",
	"autoWake",
	"artifactRefs",
}

// SendArgs holds strictly validated arguments for the built-in `conversation_send` tool.
type SendArgs struct {
	TargetID     string
	Content      string
	AutoWake     bool
	ArtifactRefs []string
}

// SendResult is the canonical structured JSON result returned by `conversation_send`.
type SendResult struct {
	MessageID       string   `json:"messageId"`
	TargetID        string   `json:"targetId"`
	TargetLifecycle string   `json:"targetLifecycle"`
	Status          string   `json:"status"` // "queued"
	Woke            bool     `json:"woke"`
	ArtifactRefs    []string `json:"artifactRefs,omitempty"`
}

// PreparedSend captures the committed send receipt plus unlocked peer wake routing flags.
type PreparedSend struct {
	Result       SendResult
	WokeIdle     bool
	NotifyActive bool
}

// ParseSendArgs strictly validates `conversation_send` arguments:
//   - `additionalProperties: false` (keys strictly `targetId`, `content`, `autoWake`, `artifactRefs`;
//     explicitly rejects `wakeMode` with `400 invalid-arguments`);
//   - `targetId` non-whitespace string (trimmed);
//   - `content` non-whitespace string (preserved verbatim);
//   - `autoWake` optional boolean defaulting to `true` (`false` maps to `wake: "if_active"`, `true` -> `"always"`);
//   - `artifactRefs` optional array of valid `p1.<64-hex>` or `<64-hex>` refs (`400 invalid-input` on malformed ref).
func ParseSendArgs(raw any) (SendArgs, error) {
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return SendArgs{}, errors.NewService("invalid-arguments", 400, "", nil)
	}
	if err := util.OnlyKeys(obj, sendArgumentKeys, "invalid-arguments"); err != nil {
		return SendArgs{}, err
	}

	rawTarget, ok := obj["targetId"].(string)
	if !ok || strings.TrimSpace(rawTarget) == "" {
		return SendArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "targetId"})
	}
	content, ok := obj["content"].(string)
	if !ok || strings.TrimSpace(content) == "" {
		return SendArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "content"})
	}

	autoWake := true
	if rawWake, exists := obj["autoWake"]; exists {
		b, ok := rawWake.(bool)
		if !ok {
			return SendArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "autoWake"})
		}
		autoWake = b
	}

	var refs []string
	if rawRefs, exists := obj["artifactRefs"]; exists {
		var items []any
		switch arr := rawRefs.(type) {
		case []string:
			items = make([]any, len(arr))
			for i, s := range arr {
				items[i] = s
			}
		case []any:
			items = arr
		default:
			return SendArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "artifactRefs"})
		}
		seen := make(map[string]struct{}, len(items))
		refs = make([]string, 0, len(items))
		for _, item := range items {
			rawRef, ok := item.(string)
			if !ok {
				return SendArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "artifactRefs"})
			}
			trimmed := strings.TrimSpace(rawRef)
			if !tools.IsValidArtifactOrContinuationRef(trimmed) {
				return SendArgs{}, errors.NewService("invalid-input", 400, "", map[string]any{
					"field":       "artifactRefs",
					"artifactRef": rawRef,
				})
			}
			if _, dup := seen[trimmed]; dup {
				continue
			}
			seen[trimmed] = struct{}{}
			refs = append(refs, trimmed)
		}
		if len(refs) == 0 {
			refs = nil
		}
	}

	return SendArgs{
		TargetID:     strings.TrimSpace(rawTarget),
		Content:      content,
		AutoWake:     autoWake,
		ArtifactRefs: refs,
	}, nil
}

// PrepareSendLocked executes the durable commit phase of 4-state OTP cast `conversation_send`
// under `SessionCore.mu` (NEVER creates `delegation:*` or wait edges):
//  1. Rejects self-target (`400 self-target-forbidden`), missing target (`404 conversation-not-found`),
//     and closed/closing targets (`409 target-closed` with pure `{conversationId, retention, canAsk: true, closedAt?}`);
//  2. Validates every `artifactRef` ownership/provenance via `ResolveSessionArtifactProducer` (`404 artifact-not-found`),
//     preserving multi-hop `producerCallRefs` & `artifactOrigins`;
//  3. Maps `autoWake == false -> wake: "if_active"` else `"always"` and commits `conv:<target>:inbox:<msgId>`;
//  4. Protects `paused`, `idle` with `autoWake == false`, and targets with pending `ask_user` from unintended wake.
func PrepareSendLocked(
	core *host.SessionCore,
	st *host.SessionState,
	callerID string,
	callRef string,
	args SendArgs,
) (PreparedSend, error) {
	if core == nil || st == nil || st.Journal == nil {
		return PreparedSend{}, errors.NewService("session-closed", 503, "", nil)
	}
	if err := core.EnsureCompatibleLocked(st); err != nil {
		return PreparedSend{}, err
	}

	if args.TargetID == callerID {
		return PreparedSend{}, errors.NewService("self-target-forbidden", 400, "", map[string]any{
			"conversationId": args.TargetID,
		})
	}

	targetConv := st.GetConversation(args.TargetID)
	if targetConv == nil {
		return PreparedSend{}, errors.NewService("conversation-not-found", 404, "", map[string]any{
			"conversationId": args.TargetID,
		})
	}

	if err := core.IsTargetBlockedLocked(st, args.TargetID); err != nil {
		return PreparedSend{}, err
	}

	var producerCallRefs map[string]string
	var artifactOrigins map[string]string
	var firstProducer string
	if len(args.ArtifactRefs) > 0 {
		producerCallRefs = make(map[string]string, len(args.ArtifactRefs))
		artifactOrigins = make(map[string]string, len(args.ArtifactRefs))
		for _, ref := range args.ArtifactRefs {
			rec, err := ResolveSessionArtifactProducer(st.Journal, ref, callerID)
			if err != nil {
				return PreparedSend{}, err
			}
			if rec.ProducerCallRef != "" {
				producerCallRefs[ref] = rec.ProducerCallRef
				artifactOrigins[ref] = rec.ProducerCallRef
				if firstProducer == "" {
					firstProducer = rec.ProducerCallRef
				}
			}
		}
		if len(producerCallRefs) == 0 {
			producerCallRefs = nil
			artifactOrigins = nil
		}
	}

	wakeMode := records.PostToInboxWakeAlways
	if !args.AutoWake {
		wakeMode = records.PostToInboxWakeIfActive
	}

	msgID := "msg_" + util.NewUUID()[:12]
	stamp := util.NowISO()
	inboxRec := map[string]any{
		"messageId":          msgID,
		"fromConversationId": callerID,
		"toConversationId":   args.TargetID,
		"content":            args.Content,
		"wake":               string(wakeMode),
		"status":             "queued",
		"createdAt":          stamp,
		"updatedAt":          stamp,
	}
	if callRef != "" {
		inboxRec["senderCallRef"] = callRef
	}
	if len(args.ArtifactRefs) > 0 {
		inboxRec["artifactRefs"] = slices.Clone(args.ArtifactRefs)
	}
	if firstProducer != "" {
		inboxRec["producerCallRef"] = firstProducer
	}
	if len(producerCallRefs) > 0 {
		inboxRec["producerCallRefs"] = maps.Clone(producerCallRefs)
	}
	if len(artifactOrigins) > 0 {
		inboxRec["artifactOrigins"] = maps.Clone(artifactOrigins)
	}

	ws := st.Journal.WorkingSet()
	targetLifecycle := records.ConversationLifecycle(strField(targetConv, "lifecycle"))
	hasAskUser := HasPendingAskUser(ws, args.TargetID)

	if _, err := core.CommitWithTimelineLocked(st, []storage.Change{{
		ID:    records.InboxKey(args.TargetID, msgID),
		Value: inboxRec,
	}}, host.CommitOptions{}); err != nil {
		return PreparedSend{}, err
	}

	wokeIdle := targetLifecycle == records.LifecycleIdle && args.AutoWake && !hasAskUser
	notifyActive := targetLifecycle == records.LifecycleActive && !hasAskUser

	return PreparedSend{
		Result: SendResult{
			MessageID:       msgID,
			TargetID:        args.TargetID,
			TargetLifecycle: string(targetLifecycle),
			Status:          "queued",
			Woke:            wokeIdle,
			ArtifactRefs:    slices.Clone(args.ArtifactRefs),
		},
		WokeIdle:     wokeIdle,
		NotifyActive: notifyActive,
	}, nil
}

// ExecuteSend runs `conversation_send` under short commit lock and dispatches peer wake/boundary
// notification strictly outside `SessionCore.mu`, respecting `autoWake: false` (`if_active`),
// `paused`, and pending `ask_user` protections.
func ExecuteSend(
	ctx context.Context,
	core *host.SessionCore,
	hostHooks *CollaborationHost,
	callerID string,
	callRef string,
	args SendArgs,
) (SendResult, error) {
	if core == nil {
		return SendResult{}, errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var prep PreparedSend
	err := core.WithState(ctx, func(st *host.SessionState) error {
		p, err := PrepareSendLocked(core, st, callerID, callRef, args)
		if err != nil {
			return err
		}
		prep = p
		return nil
	})
	if err != nil {
		return SendResult{}, err
	}

	if hostHooks != nil {
		if prep.WokeIdle {
			if hostHooks.WakePeer != nil {
				hostHooks.WakePeer(args.TargetID, WakeModeAutoWake)
			} else if hostHooks.ScheduleDrain != nil {
				hostHooks.ScheduleDrain(args.TargetID)
			}
		} else if prep.NotifyActive {
			if hostHooks.WakePeer != nil {
				hostHooks.WakePeer(args.TargetID, WakeModeNotify)
			} else if hostHooks.NotifyBoundary != nil {
				hostHooks.NotifyBoundary(args.TargetID)
			}
		}
	}

	return prep.Result, nil
}
