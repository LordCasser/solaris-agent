package execution

import (
	"cmp"
	"context"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/collaboration"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// DrainFollowUpsResult captures the outcome of one idle FIFO drain cycle under SessionCore.mu.
type DrainFollowUpsResult struct {
	StartedTurnID string
	StartedReqID  string
	AbsorbedCount int
	Launch        func()
}

// DrainFollowUpsLocked drains queued directives and wakeable inbox items on an idle conversation
// in strict persisted FIFO order under SessionCore.mu:
//  1. Guard: requires `lifecycle == "idle"`, not closed/closing, no active driver, compatible session,
//     and NO pending `ask_user` interaction.
//  2. Merges any consecutive leading binding-only (non-message, non-delegation) pending-directives
//     without launching a ghost turn; emits a safe point if ONLY binding-only directives were absorbed.
//  3. Opens AT MOST ONE turn for the first queued message directive, queued formal delegation
//     (transitioning `delegation:<ref>` from `queued` -> `running` with `targetTurnId`), OR queued
//     `wake == "always"` (default) inbox item (launching a turn whose BoundaryCommit drains inbox).
func (d *ConversationTurnDriver) DrainFollowUpsLocked(st *host.SessionState) (DrainFollowUpsResult, error) {
	if st == nil || st.Journal == nil {
		return DrainFollowUpsResult{}, nil
	}
	if !st.Compatible {
		return DrainFollowUpsResult{}, nil
	}
	conv := st.GetConversation(d.cid)
	if conv == nil || st.IsConvRecordClosedOrClosing(d.cid, conv) {
		return DrainFollowUpsResult{}, nil
	}
	if strField(conv, "lifecycle") != string(records.LifecycleIdle) {
		return DrainFollowUpsResult{}, nil
	}
	if d.IsRunning() || st.IsDriverActive(d.cid) {
		return DrainFollowUpsResult{}, nil
	}

	ws := st.Journal.WorkingSet()
	if collaboration.HasPendingAskUser(ws, d.cid) {
		return DrainFollowUpsResult{}, nil
	}

	queued := collaboration.LoadQueuedPendingDirectives(ws, d.cid)
	hasAlwaysInbox := collaboration.HasAlwaysWakeInbox(ws, d.cid)
	if len(queued) == 0 && !hasAlwaysInbox {
		return DrainFollowUpsResult{}, nil
	}

	profile, err := d.core.GetProfileLocked(st, strField(conv, "profileKey"))
	if err != nil {
		return DrainFollowUpsResult{}, err
	}
	effSurface := surface.SingleEffectiveSurface(st.Surface)
	stamp := util.NowISO()

	origModel := strField(mapField(conv, "activeBinding"), "model")
	var (
		changes         []storage.Change
		absorbedIDs     = make(map[string]struct{})
		fallbackReason  *surface.BindingFallbackReason
		turnDirective   map[string]any
		turnDelegation  map[string]any
		turnMessageText *string
		turnMessagePart []records.StoredMessagePart
	)

	// Walk strict persisted FIFO order: absorb leading binding-only directives, skip stale
	// terminal/missing delegations without starting ghost turns, and stop at the first live
	// directive carrying a user message or an unsettled formal delegation.
	for _, pd := range queued {
		reqID := strField(pd, "requestId")
		delRef := collaboration.PendingDirectiveDelegationRef(pd)
		if delRef != "" {
			rawDel, _ := ws[records.DelegationKey(delRef)].(map[string]any)
			if rawDel == nil || !records.IsDelegationUnsettled(records.DelegationStatus(strField(rawDel, "status"))) {
				// Stale delegation (already cancelled/failed/completed or missing): drop tombstone
				// without applying binding changes or opening a ghost turn.
				tombstone := collaboration.CompactCancelledPendingDirectiveMap(pd, stamp, "stale-delegation")
				changes = append(changes, storage.Change{
					ID:    records.PendingDirectiveKey(d.cid, reqID),
					Value: tombstone,
				})
				absorbedIDs[reqID] = struct{}{}
				continue
			}
		}

		behaviors := extractPendingDirectiveBehaviors(pd)
		red := ReducedBehaviorSetFromBehaviors(behaviors)

		// Replay delta behaviors sequentially onto current conv["activeBinding"] + bindingFallback
		// (falling back to pd["nextBinding"] only when a legacy record carries no behaviors).
		if len(behaviors) > 0 {
			nextAB, pErr := projectDirectiveBindingLocked(st, effSurface, conv, profile, behaviors)
			if pErr != nil {
				return DrainFollowUpsResult{}, pErr
			}
			res, fbErr := surface.ResolveBindingWithFallback(
				st.Surface,
				st.BindingFallback,
				surface.PhaseExecution,
				st.SessionID,
				d.cid,
				profile,
				nextAB,
			)
			if fbErr != nil {
				return DrainFollowUpsResult{}, fbErr
			}
			if res.UpdatedActiveBinding != nil {
				conv["activeBinding"] = res.UpdatedActiveBinding
			} else {
				conv["activeBinding"] = nextAB
			}
			if res.FallbackReason != nil {
				r := *res.FallbackReason
				fallbackReason = &r
			}
		} else if nb := mapField(pd, "nextBinding"); nb != nil {
			candidate := cloneMap(nb)
			res, fbErr := surface.ResolveBindingWithFallback(
				st.Surface,
				st.BindingFallback,
				surface.PhaseExecution,
				st.SessionID,
				d.cid,
				profile,
				candidate,
			)
			if fbErr != nil {
				return DrainFollowUpsResult{}, fbErr
			}
			if res.UpdatedActiveBinding != nil {
				conv["activeBinding"] = res.UpdatedActiveBinding
			} else {
				conv["activeBinding"] = candidate
			}
			if res.FallbackReason != nil {
				r := *res.FallbackReason
				fallbackReason = &r
			}
		}
		if red.MaxSessionTokens.State() != definitions.OverrideUnspecified {
			applyMaxSessionTokensOverrideLocked(st, red.MaxSessionTokens, &changes)
		} else if rawMax, exists := pd["nextMaxSessionTokens"]; exists {
			var ov definitions.Override[uint64]
			if rawMax == nil {
				ov = definitions.Clear[uint64]()
			} else if n, ok := util.ParseSafeNonNegInt(rawMax); ok {
				ov = definitions.Set(n)
			}
			if ov.State() != definitions.OverrideUnspecified {
				applyMaxSessionTokensOverrideLocked(st, ov, &changes)
			}
		}

		// Mark pending-directive included.
		updPD := cloneMap(pd)
		updPD["status"] = string(records.PendingDirectiveIncluded)
		updPD["settledAt"] = stamp
		changes = append(changes, pendingDirectiveChange(d.cid, reqID, updPD))
		absorbedIDs[reqID] = struct{}{}

		if delRef != "" {
			turnDirective = pd
			turnDelegation = mapField(pd, "delegation")
			break
		}
		if red.HasMessage() {
			turnDirective = pd
			turnMessageText = red.Message
			turnMessagePart = red.MessageParts
			break
		}
	}

	var fbMap map[string]string
	if fallbackReason != nil {
		fbMap = map[string]string{d.cid: string(*fallbackReason)}
	}
	if strField(mapField(conv, "activeBinding"), "model") != origModel {
		d.core.AppendReconciledBindingIfNeededLocked(st, &changes, stamp)
	}

	// Case A: Only leading binding-only / stale directives and NO wakeable always-inbox -> commit without ghost turn!
	if turnDirective == nil && !hasAlwaysInbox {
		if len(changes) == 0 {
			return DrainFollowUpsResult{}, nil
		}
		conv["updatedAt"] = stamp
		changes = append(changes, conversationChange(conv))
		if _, err := d.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{
			EmitSafePoint:   true,
			PointReason:     records.PointKindConversationTurn,
			FallbackReasons: fbMap,
		}); err != nil {
			return DrainFollowUpsResult{}, err
		}
		d.PruneAbsorbedLocked(absorbedIDs)
		return DrainFollowUpsResult{AbsorbedCount: len(absorbedIDs)}, nil
	}

	// Case B: Open ONE dedicated turn (for delegation, user message directive, or always-wake inbox).
	turnID := util.NewUUID()
	reqID := util.NewUUID()
	if turnDirective != nil {
		reqID = cmp.Or(strField(turnDirective, "requestId"), reqID)
	}
	cursor, _ := u64Field(conv, "messageCount")

	if turnDirective != nil && collaboration.PendingDirectiveDelegationRef(turnDirective) != "" {
		delRef := collaboration.PendingDirectiveDelegationRef(turnDirective)
		fromCID := strField(turnDelegation, "fromConversationId")
		fromTurnID := strField(turnDelegation, "fromTurnId")
		prompt := strField(turnDelegation, "prompt")
		artifactRefs := stringSliceField(turnDelegation["artifactRefs"])

		// Transition `delegation:<ref>` from `queued` -> `running` bound to targetTurnId.
		if rawDel, ok := ws[records.DelegationKey(delRef)].(map[string]any); ok && rawDel != nil {
			if fromCID == "" {
				fromCID = strField(rawDel, "delegatorConversationId")
			}
			if fromTurnID == "" {
				fromTurnID = strField(rawDel, "delegatorTurnId")
			}
			if prompt == "" {
				prompt = strField(rawDel, "prompt")
			}
			if len(artifactRefs) == 0 {
				artifactRefs = stringSliceField(rawDel["artifactRefs"])
			}
			updDel := cloneMap(rawDel)
			updDel["status"] = string(records.DelegationStatusRunning)
			updDel["targetTurnId"] = turnID
			updDel["startedAt"] = stamp
			changes = append(changes, storage.Change{
				ID:    records.DelegationKey(delRef),
				Value: updDel,
			})
		}

		assignedMsg := collaboration.BuildDelegationAssignedEventMessage(
			cursor,
			delRef,
			fromCID,
			fromTurnID,
			prompt,
			artifactRefs,
			turnID,
			reqID,
			stamp,
		)
		changes = append(changes, messageChange(d.cid, assignedMsg))
		cursor++
	} else if turnDirective != nil && (turnMessageText != nil || len(turnMessagePart) > 0) {
		userMsg := map[string]any{
			"index":     cursor,
			"role":      "user",
			"content":   derefStr(turnMessageText),
			"turnId":    turnID,
			"requestId": reqID,
			"createdAt": stamp,
		}
		if len(turnMessagePart) > 0 {
			userMsg["parts"] = storedPartsToAnySlice(turnMessagePart)
		}
		changes = append(changes, messageChange(d.cid, userMsg))
		cursor++
	}
	// Note: when woken solely by `hasAlwaysInbox`, BoundaryCommit drains `inbox:*` into a single
	// native `role: "event"` `conversation_inbox_delivery` message on Step 1!

	turnRec := map[string]any{
		"turnId":         turnID,
		"conversationId": d.cid,
		"requestId":      reqID,
		"status":         "running",
		"createdAt":      stamp,
	}
	conv["lifecycle"] = string(records.LifecycleActive)
	conv["activeTurnId"] = turnID
	delete(conv, "pauseReason")
	delete(conv, "pauseNote")
	conv["messageCount"] = cursor
	conv["updatedAt"] = stamp

	changes = append(changes, turnChange(d.cid, turnID, turnRec))
	changes = append(changes, conversationChange(conv))

	if _, err := d.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{
		FallbackReasons: fbMap,
	}); err != nil {
		return DrainFollowUpsResult{}, err
	}

	d.PruneAbsorbedLocked(absorbedIDs)

	// Reserve driver active synchronously under SessionCore.mu (linearizable close-vs-start!).
	gen, reserved := d.ReserveRunLocked(st)
	pinnedSnap := st.Surface

	var launch func()
	if reserved {
		launch = func() {
			d.launchCommittedTurn(gen, turnID, reqID, pinnedSnap, false)
		}
	}
	return DrainFollowUpsResult{
		StartedTurnID: turnID,
		StartedReqID:  reqID,
		AbsorbedCount: len(absorbedIDs),
		Launch:        launch,
	}, nil
}

// ScheduleDrain triggers a coalescing asynchronous drain loop on this conversation so queued
// followUps, queued delegations, and `always`-wake inbox items start promptly after a turn settles
// or an inbox arrives. Tracked by `IsDraining()` for zero-polling `WhenIdle()`.
func (d *ConversationTurnDriver) ScheduleDrain() {
	d.mu.Lock()
	if d.drainRunning {
		d.drainNeedsRescan = true
		d.mu.Unlock()
		return
	}
	d.drainRunning = true
	d.drainNeedsRescan = false
	d.drainDone = make(chan struct{})
	d.mu.Unlock()

	go func() {
		// Panic-safety cleanup: normal exit clears drainRunning/drainDone atomically below.
		defer func() {
			d.mu.Lock()
			if d.drainRunning {
				d.drainRunning = false
				d.drainNeedsRescan = false
				ch := d.drainDone
				d.drainDone = nil
				d.mu.Unlock()
				if ch != nil {
					close(ch)
				}
				d.core.NotifyStateChange()
				d.host.OnIdleChange()
				return
			}
			d.mu.Unlock()
		}()

		for {
			var launch func()
			err := d.core.WithState(context.Background(), func(st *host.SessionState) error {
				res, dErr := d.DrainFollowUpsLocked(st)
				if dErr != nil {
					return dErr
				}
				launch = res.Launch
				return nil
			})
			if err == nil && launch != nil {
				launch()
			}

			d.mu.Lock()
			if !d.drainNeedsRescan {
				d.drainRunning = false
				ch := d.drainDone
				d.drainDone = nil
				d.mu.Unlock()
				if ch != nil {
					close(ch)
				}
				d.core.NotifyStateChange()
				d.host.OnIdleChange()
				return
			}
			d.drainNeedsRescan = false
			d.mu.Unlock()
		}
	}()
}

// DrainOneFollowUp executes a single synchronous drain pass (called by ExecutionHost.DrainOneFollowUp).
func (d *ConversationTurnDriver) DrainOneFollowUp(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var launch func()
	err := d.core.WithState(ctx, func(st *host.SessionState) error {
		res, dErr := d.DrainFollowUpsLocked(st)
		if dErr != nil {
			return dErr
		}
		launch = res.Launch
		return nil
	})
	if err != nil {
		return err
	}
	if launch != nil {
		launch()
	}
	return nil
}

// WakeForPendingWork coordinates waking this conversation for newly committed work:
//   - If active/running: notifies the live boundary broadcaster (`PhaseCoalescing` / `PhaseSuspendedWait` / `PhaseCompletionGate`);
//   - If idle: schedules an asynchronous coalescing drain (`ScheduleDrain`).
func (d *ConversationTurnDriver) WakeForPendingWork(reason string) {
	if d.IsRunning() {
		d.NotifyBoundary()
		return
	}
	switch reason {
	case "inbox", "resume", "queued", "auto-wake", "always":
		d.ScheduleDrain()
	default:
		d.NotifyBoundary()
	}
}

// SyncPendingDirectivesFromWorkingSetLocked synchronizes in-memory followUp/steer/interrupt queues
// with durable queued `conv:<cid>:pending-directive:*` records (used after cold open / recovery / rewind).
func (d *ConversationTurnDriver) SyncPendingDirectivesFromWorkingSetLocked(ws map[string]any) {
	queued := collaboration.LoadQueuedPendingDirectives(ws, d.cid)
	var (
		followUps  []PendingDirectiveItem
		steers     []PendingDirectiveItem
		interrupts []PendingDirectiveItem
		maxOrder   uint64
	)
	for _, pd := range queued {
		if ord, ok := u64Field(pd, "sequence"); ok && ord > maxOrder {
			maxOrder = ord
		}
		if ord, ok := u64Field(pd, "order"); ok && ord > maxOrder {
			maxOrder = ord
		}
		ctrl := DirectiveControl(cmp.Or(strField(pd, "control"), string(DirectiveFollowUp)))
		behaviors := extractPendingDirectiveBehaviors(pd)
		item := PendingDirectiveItem{
			RequestID:               strField(pd, "requestId"),
			Control:                 ctrl,
			Behaviors:               behaviors,
			Reduced:                 ReducedBehaviorSetFromBehaviors(behaviors),
			NextBinding:             cloneMap(mapField(pd, "nextBinding")),
			ReclaimQueuedInputs:     boolField(pd, "reclaimQueuedInputs"),
			CancelRunningTools:      boolField(pd, "cancelRunningTools"),
			DiscardUncommittedDraft: boolField(pd, "discardUncommittedDraft"),
		}
		if rawMax, exists := pd["nextMaxSessionTokens"]; exists {
			if rawMax == nil {
				item.NextMaxSessionTokens = definitions.Clear[uint64]()
			} else if n, ok := util.ParseSafeNonNegInt(rawMax); ok {
				item.NextMaxSessionTokens = definitions.Set(n)
			}
		}
		if delMap := mapField(pd, "delegation"); delMap != nil {
			item.Delegation = &records.PendingDelegationPayload{
				DelegationRef:      cmp.Or(strField(delMap, "delegationRef"), strField(pd, "delegationRef")),
				FromConversationID: strField(delMap, "fromConversationId"),
				FromTurnID:         strField(delMap, "fromTurnId"),
				Prompt:             strField(delMap, "prompt"),
				ArtifactRefs:       stringSliceField(delMap["artifactRefs"]),
			}
		}
		switch ctrl {
		case DirectiveInterrupt:
			interrupts = append(interrupts, item)
		case DirectiveSteer:
			steers = append(steers, item)
		default:
			followUps = append(followUps, item)
		}
	}

	d.mu.Lock()
	d.followUpQueue = followUps
	d.steerQueue = steers
	d.interruptQueue = interrupts
	if maxOrder > d.nextDirectiveOrder {
		d.nextDirectiveOrder = maxOrder
	}
	if len(interrupts) > 0 {
		d.closeInterruptChLocked()
	} else {
		d.resetInterruptSignalLocked()
	}
	d.mu.Unlock()
}

// extractPendingDirectiveBehaviors reads directive behaviors from both top-level `pd["behaviors"]`
// and nested `pd["reduced"]["behaviors"]` so records written by either execution or session/collaboration
// replay identically.
func extractPendingDirectiveBehaviors(pd map[string]any) []map[string]any {
	if pd == nil {
		return nil
	}
	if top := sliceOfMaps(pd["behaviors"]); len(top) > 0 {
		return top
	}
	if red := mapField(pd, "reduced"); red != nil {
		return sliceOfMaps(red["behaviors"])
	}
	return nil
}
