package collaboration

import (
	"context"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

var delegateArgumentKeys = []string{
	"targetId",
	"prompt",
	"artifactRefs",
}

// DelegateArgs holds validated arguments for the built-in `conversation_delegate` tool.
type DelegateArgs struct {
	TargetID     string
	Prompt       string
	ArtifactRefs []string
}

// DelegateResult is the canonical structured JSON result returned by `conversation_delegate`.
type DelegateResult struct {
	DelegationRef        string `json:"delegationRef"`
	TargetConversationID string `json:"targetConversationId"`
	Status               string `json:"status"` // "running" | "queued"
	TurnID               string `json:"turnId,omitempty"`
}

// DelegateCommitOutcome captures both the public DelegateResult and unlocked post-commit launch/wake directives.
type DelegateCommitOutcome struct {
	Result         DelegateResult
	StartTurnID    string
	StartRequestID string
	NotifyActive   bool
	ScheduleDrain  bool
}

// ParseDelegateArgs strictly validates `conversation_delegate` arguments:
//   - `additionalProperties: false` (keys strictly `targetId`, `prompt`, `artifactRefs`);
//   - `targetId` non-whitespace string (preserved verbatim);
//   - `prompt` non-whitespace string (preserved verbatim);
//   - `artifactRefs` optional JSON array of strings (ONLY JSON shape checked here; syntax and
//     ownership validation run strictly AFTER `409 target-paused` inside PrepareAndCommitDelegationLocked!).
func ParseDelegateArgs(raw any) (DelegateArgs, error) {
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return DelegateArgs{}, errors.NewService("invalid-arguments", 400, "", nil)
	}
	if err := util.OnlyKeys(obj, delegateArgumentKeys, "invalid-arguments"); err != nil {
		return DelegateArgs{}, err
	}

	targetID, ok := obj["targetId"].(string)
	if !ok || strings.TrimSpace(targetID) == "" {
		return DelegateArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "targetId"})
	}
	prompt, ok := obj["prompt"].(string)
	if !ok || strings.TrimSpace(prompt) == "" {
		return DelegateArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "prompt"})
	}

	var refs []string
	if rawRefs, exists := obj["artifactRefs"]; exists {
		switch arr := rawRefs.(type) {
		case []string:
			refs = make([]string, 0, len(arr))
			for _, s := range arr {
				if !slices.Contains(refs, s) {
					refs = append(refs, s)
				}
			}
		case []any:
			refs = make([]string, 0, len(arr))
			for _, item := range arr {
				s, ok := item.(string)
				if !ok {
					return DelegateArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "artifactRefs"})
				}
				if !slices.Contains(refs, s) {
					refs = append(refs, s)
				}
			}
		default:
			return DelegateArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "artifactRefs"})
		}
		if len(refs) == 0 {
			refs = nil
		}
	}

	return DelegateArgs{
		TargetID:     targetID,
		Prompt:       prompt,
		ArtifactRefs: refs,
	}, nil
}

// PrepareAndCommitDelegationLocked validates and commits a formal `1 delegation = 1 dedicated Turn`
// task assignment atomically under `SessionCore.mu`, enforcing cross-language validation order:
//  1. Caller active on `callerTurnID` (`409 conversation-closed` / `499 cancelled`);
//  2. Self-target (`400 self-target-forbidden`);
//  3. Target exists (`404 conversation-not-found`);
//  4. Target closed or inside closing barrier (`409 target-closed` with strict details);
//  5. Target paused (`409 target-paused { conversationId, pauseReason? }`);
//  6. `artifactRefs` format (`400 invalid-input`) & producer reachability (`404 artifact-not-found`)
//     — STRICTLY AFTER `409 target-paused`!;
//  7. `waitGraph.TryInsertDelegationEdge` cycle check over `explicit ∪ activeDelegation`
//     (`409 deadlock-detected`, rolled back if journal commit fails).
//
// Target scheduling (`1 delegation = 1 dedicated Turn`, NEVER `inbox:*`):
//   - Idle target with no running driver, no queued directives, and no pending `ask_user`:
//     commits `conversation(active)` + `msg:<cursor>` (`role:"event"`, `delegation_assigned`) +
//     `turn(running)` + `delegation:<callRef>(running)` in ONE atomic batch -> `status: "running"`.
//   - Otherwise: commits FIFO `conv:<target>:pending-directive:<reqId>` (`control:"followUp"`,
//     `delegation:{...}`, `delegationRef: callRef`) + `delegation:<callRef>(queued)` -> `status: "queued"`.
func PrepareAndCommitDelegationLocked(
	core *host.SessionCore,
	st *host.SessionState,
	wg *DependencyWaitGraph,
	hostHooks *CollaborationHost,
	callerID string,
	callerTurnID string,
	callRef string,
	args DelegateArgs,
) (DelegateCommitOutcome, error) {
	if core == nil || st == nil || st.Journal == nil {
		return DelegateCommitOutcome{}, errors.NewService("session-closed", 503, "", nil)
	}
	if err := core.EnsureCompatibleLocked(st); err != nil {
		return DelegateCommitOutcome{}, err
	}

	// 1. Verify caller is still active on callerTurnID.
	callerConv := st.GetConversation(callerID)
	if callerConv == nil {
		return DelegateCommitOutcome{}, errors.NewService("conversation-not-found", 404, "", map[string]any{
			"conversationId": callerID,
		})
	}
	if st.IsConvRecordClosedOrClosing(callerID, callerConv) {
		return DelegateCommitOutcome{}, errors.NewService("conversation-closed", 409, "", map[string]any{
			"conversationId": callerID,
		})
	}
	if strField(callerConv, "lifecycle") != string(records.LifecycleActive) || strField(callerConv, "activeTurnId") != callerTurnID {
		return DelegateCommitOutcome{}, errors.NewService("cancelled", 499, "", nil)
	}

	// 2. Self-target forbidden.
	if args.TargetID == callerID {
		return DelegateCommitOutcome{}, errors.NewService("self-target-forbidden", 400, "", map[string]any{
			"conversationId": callerID,
		})
	}

	// 3. Target existence.
	targetConv := st.GetConversation(args.TargetID)
	if targetConv == nil {
		return DelegateCommitOutcome{}, errors.NewService("conversation-not-found", 404, "", map[string]any{
			"conversationId": args.TargetID,
		})
	}

	// 4. Target closed or inside active closing barrier.
	if err := core.IsTargetBlockedLocked(st, args.TargetID); err != nil {
		return DelegateCommitOutcome{}, err
	}

	// 5. Target paused check (MUST precede artifactRefs format/ownership validation!).
	targetLifecycle := records.ConversationLifecycle(strField(targetConv, "lifecycle"))
	if targetLifecycle == records.LifecyclePaused {
		details := map[string]any{
			"conversationId": args.TargetID,
		}
		if pr := strField(targetConv, "pauseReason"); pr != "" {
			details["pauseReason"] = pr
		}
		return DelegateCommitOutcome{}, errors.NewService("target-paused", 409, "", details)
	}

	// 6. Validate artifactRefs syntax (`400 invalid-input`) and sender accessibility (`404 artifact-not-found`).
	var cleanRefs []string
	var producerCallRefs map[string]string
	if len(args.ArtifactRefs) > 0 {
		seen := make(map[string]struct{}, len(args.ArtifactRefs))
		cleanRefs = make([]string, 0, len(args.ArtifactRefs))
		producerCallRefs = make(map[string]string, len(args.ArtifactRefs))
		for _, rawRef := range args.ArtifactRefs {
			ref := strings.TrimSpace(rawRef)
			if !tools.IsValidArtifactOrContinuationRef(ref) {
				return DelegateCommitOutcome{}, errors.NewService("invalid-input", 400, "", map[string]any{
					"field":       "artifactRefs",
					"artifactRef": rawRef,
				})
			}
			if _, dup := seen[ref]; dup {
				continue
			}
			seen[ref] = struct{}{}
			rec, err := ResolveSessionArtifactProducer(st.Journal, ref, callerID)
			if err != nil {
				return DelegateCommitOutcome{}, err
			}
			cleanRefs = append(cleanRefs, ref)
			if rec.ProducerCallRef != "" {
				producerCallRefs[ref] = rec.ProducerCallRef
			}
		}
		if len(producerCallRefs) == 0 {
			producerCallRefs = nil
		}
	}

	// 7. Cycle detection & pre-insertion on `explicit ∪ activeDelegation` under SessionCore.mu -> WaitGraph.mu.
	if wg != nil {
		if err := wg.TryInsertDelegationEdge(callerID, args.TargetID, callRef); err != nil {
			return DelegateCommitOutcome{}, err
		}
	}

	ws := st.Journal.WorkingSet()
	stamp := util.NowISO()
	driverRunning := hostHooks.isDriverRunningLocked(st, args.TargetID)
	queuedDirectives := LoadQueuedPendingDirectives(ws, args.TargetID)
	hasAskUser := HasPendingAskUser(ws, args.TargetID)

	if targetLifecycle == records.LifecycleIdle && !driverRunning && len(queuedDirectives) == 0 && !hasAskUser {
		// Immediate path: start dedicated delegated turn in ONE atomic batch.
		targetTurnID := util.NewUUID()
		reqID := util.NewUUID()
		cursor, _ := util.ParseSafeNonNegInt(targetConv["messageCount"])

		assignedMsg := BuildDelegationAssignedEventMessage(
			cursor,
			callRef,
			callerID,
			callerTurnID,
			args.Prompt,
			cleanRefs,
			targetTurnID,
			reqID,
			stamp,
		)
		turnRec := records.TurnRecord{
			TurnID:         targetTurnID,
			ConversationID: args.TargetID,
			RequestID:      reqID,
			BranchID:       strField(targetConv, "activeBranchId"),
			Status:         "running",
			StartedAt:      stamp,
			CreatedAt:      stamp,
		}
		delegRec := records.DelegationRecord{
			DelegationRef:           callRef,
			Kind:                    records.DelegationKindDelegate,
			DelegatorConversationID: callerID,
			DelegatorTurnID:         callerTurnID,
			TargetConversationID:    args.TargetID,
			TargetTurnID:            &targetTurnID,
			Status:                  records.DelegationStatusRunning,
			CreatedAt:               stamp,
			DeliveredToDelegator:    false,
			ObservedByDelegator:     false,
			ArtifactRefs:            cleanRefs,
			ProducerCallRefs:        producerCallRefs,
		}
		updatedTarget := cloneMap(targetConv)
		updatedTarget["lifecycle"] = string(records.LifecycleActive)
		updatedTarget["activeTurnId"] = targetTurnID
		updatedTarget["messageCount"] = cursor + 1
		updatedTarget["updatedAt"] = stamp

		changes := []storage.Change{
			{ID: records.MessageKey(args.TargetID, cursor), Value: assignedMsg},
			{ID: records.TurnKey(args.TargetID, targetTurnID), Value: turnRec},
			{ID: records.DelegationKey(callRef), Value: delegRec},
			{ID: records.ConversationKey(args.TargetID), Value: updatedTarget},
		}
		if _, err := core.CommitWithTimelineLocked(st, changes, host.CommitOptions{}); err != nil {
			if wg != nil {
				wg.RemoveDelegationEdge(callRef)
			}
			return DelegateCommitOutcome{}, err
		}
		return DelegateCommitOutcome{
			Result: DelegateResult{
				DelegationRef:        callRef,
				TargetConversationID: args.TargetID,
				Status:               string(records.DelegationStatusRunning),
				TurnID:               targetTurnID,
			},
			StartTurnID:    targetTurnID,
			StartRequestID: reqID,
		}, nil
	}

	// Queued path: enqueue FIFO `pending-directive` (`control: "followUp"`, NEVER `inbox:*`) + `delegation:<callRef>(queued)`.
	reqID := util.NewUUID()
	st.PendingDirectiveSeq++
	seq := st.PendingDirectiveSeq
	pendingRec := records.PendingDirectiveRecord{
		RequestID:      reqID,
		ConversationID: args.TargetID,
		Control:        "followUp",
		Reduced: map[string]any{
			"hasMessage": true,
		},
		Delegation: &records.PendingDelegationPayload{
			DelegationRef:      callRef,
			FromConversationID: callerID,
			FromTurnID:         callerTurnID,
			Prompt:             args.Prompt,
			ArtifactRefs:       slices.Clone(cleanRefs),
		},
		DelegationRef: callRef,
		Status:        records.PendingDirectiveQueued,
		Order:         seq,
		Sequence:      seq,
		CreatedAt:     stamp,
	}
	delegRec := records.DelegationRecord{
		DelegationRef:           callRef,
		Kind:                    records.DelegationKindDelegate,
		DelegatorConversationID: callerID,
		DelegatorTurnID:         callerTurnID,
		TargetConversationID:    args.TargetID,
		TargetTurnID:            nil,
		Status:                  records.DelegationStatusQueued,
		CreatedAt:               stamp,
		DeliveredToDelegator:    false,
		ObservedByDelegator:     false,
		ArtifactRefs:            cleanRefs,
		ProducerCallRefs:        producerCallRefs,
	}

	changes := []storage.Change{
		{ID: records.PendingDirectiveKey(args.TargetID, reqID), Value: pendingRec},
		{ID: records.DelegationKey(callRef), Value: delegRec},
	}
	if _, err := core.CommitWithTimelineLocked(st, changes, host.CommitOptions{}); err != nil {
		if wg != nil {
			wg.RemoveDelegationEdge(callRef)
		}
		return DelegateCommitOutcome{}, err
	}
	if hostHooks != nil && hostHooks.AdoptQueuedDelegationLocked != nil {
		hostHooks.AdoptQueuedDelegationLocked(args.TargetID, pendingRec)
	}

	return DelegateCommitOutcome{
		Result: DelegateResult{
			DelegationRef:        callRef,
			TargetConversationID: args.TargetID,
			Status:               string(records.DelegationStatusQueued),
		},
		NotifyActive:  (targetLifecycle == records.LifecycleActive || driverRunning) && !hasAskUser,
		ScheduleDrain: targetLifecycle == records.LifecycleIdle && !driverRunning && !hasAskUser,
	}, nil
}

// ExecuteDelegate runs `conversation_delegate` under short commit lock and dispatches the
// resulting target turn launch or wake callback strictly outside `SessionCore.mu`.
func ExecuteDelegate(
	ctx context.Context,
	core *host.SessionCore,
	wg *DependencyWaitGraph,
	hostHooks *CollaborationHost,
	callerID string,
	callerTurnID string,
	callRef string,
	args DelegateArgs,
) (DelegateResult, error) {
	if core == nil {
		return DelegateResult{}, errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var outcome DelegateCommitOutcome
	err := core.WithState(ctx, func(st *host.SessionState) error {
		out, err := PrepareAndCommitDelegationLocked(core, st, wg, hostHooks, callerID, callerTurnID, callRef, args)
		if err != nil {
			return err
		}
		outcome = out
		return nil
	})
	if err != nil {
		return DelegateResult{}, err
	}

	if hostHooks != nil {
		switch {
		case outcome.StartTurnID != "" && hostHooks.StartTurn != nil:
			hostHooks.StartTurn(args.TargetID, outcome.StartTurnID, outcome.StartRequestID)
		case outcome.NotifyActive && hostHooks.NotifyBoundary != nil:
			hostHooks.NotifyBoundary(args.TargetID)
		case outcome.ScheduleDrain && hostHooks.ScheduleDrain != nil:
			hostHooks.ScheduleDrain(args.TargetID)
		}
	}
	return outcome.Result, nil
}
