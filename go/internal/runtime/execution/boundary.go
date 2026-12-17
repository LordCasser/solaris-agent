package execution

import (
	"context"
	"maps"
	"slices"

	"github.com/LordCasser/solaris-agent/go/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/internal/errors"
	"github.com/LordCasser/solaris-agent/go/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/internal/records"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/collaboration"
	rtcontext "github.com/LordCasser/solaris-agent/go/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/internal/storage"
	"github.com/LordCasser/solaris-agent/go/internal/surface"
	"github.com/LordCasser/solaris-agent/go/internal/util"
)

// BoundaryAction classifies the outcome of Phase 1 BoundaryCommit.
type BoundaryAction int

const (
	BoundaryContinue BoundaryAction = iota
	BoundaryPause
	BoundaryCancelled
)

// BoundaryResult holds the outcome and latest committed conversation map from BoundaryCommit.
type BoundaryResult struct {
	Action     BoundaryAction
	RequestID  string
	Conv       map[string]any
	Profile    *definitions.ProfileDefinition
	HasNewWork bool
}

// FrozenStepPayload holds the fully assembled outbound model request, calibrated context budget,
// active domain tool index, announced tool pool, declaration fingerprints, and Layer 7 notices
// for one reasoning step.
type FrozenStepPayload struct {
	WireRequest                 wire.ModelRequest
	Budget                      rtcontext.ContextBudgetProjection
	ByName                      map[string]*definitions.ToolDefinition
	ToolEval                    surface.ToolPoolEvalResult
	AnnouncedToolPool           surface.AnnouncedToolPool
	ToolFingerprints            map[string]string
	Layer7Notices               []rtcontext.Layer7Notice
	ModelKey                    string
	ModelBindingHash            string
	ProviderID                  string
	Provider                    map[string]any
	ModelEntry                  map[string]any
	CredentialRef               string
	MaxOutputTokens             uint64
	Effort                      *string
	CompactionCoveredThroughSeq uint64
	ArtifactsDir                string
}

// EffectiveSurfaceForLocked builds the conversation's effective surface combining its turn-pinned
// core surface with the live dynamic toolGroups snapshot.
func (d *ConversationTurnDriver) effectiveSurfaceForLocked(
	st *host.SessionState,
	pinnedCore *surface.HostSurfaceSnapshot,
) *surface.EffectiveSurface {
	live := st.Surface
	if pinnedCore == nil || pinnedCore == live {
		return surface.SingleEffectiveSurface(live)
	}
	return surface.PinnedEffectiveSurface(pinnedCore, live)
}

// BuildRouteHandoffEventMessage constructs a canonical durable `role: "event"` `route_handoff`
// message emitted atomically at BoundaryCommit when the effective route changes mid-tool-loop.
func BuildRouteHandoffEventMessage(
	index uint64,
	fromModel string,
	toModel string,
	turnID string,
	requestID string,
	stamp string,
) map[string]any {
	if stamp == "" {
		stamp = util.NowISO()
	}
	content := "Execution route changed from `" + fromModel + "` to `" + toModel + "`; continue the current task seamlessly."
	msg := map[string]any{
		"index":   index,
		"role":    "event",
		"event":   records.EventRouteHandoff,
		"content": content,
		"meta": map[string]any{
			"fromModel": fromModel,
			"toModel":   toModel,
		},
		"createdAt": stamp,
	}
	if turnID != "" {
		msg["turnId"] = turnID
	}
	if requestID != "" {
		msg["requestId"] = requestID
	}
	return msg
}

// applyMaxSessionTokensBehaviorLocked stages any `maxSessionTokens` behavior delta onto the
// pending `session:meta` change in *changes WITHOUT mutating in-memory `st.LimitOverrides`
// (which is synced strictly after journal append succeeds inside CommitWithTimelineLocked).
// Returns the staged Override so callers evaluating quotas prior to commit observe the delta.
func applyMaxSessionTokensBehaviorLocked(
	st *host.SessionState,
	behaviors []map[string]any,
	changes *[]storage.Change,
) definitions.Override[uint64] {
	if st == nil || st.Journal == nil {
		return definitions.Override[uint64]{}
	}
	var (
		hasOverride bool
		nextVal     any
	)
	for _, b := range behaviors {
		if bt := strField(b, "type"); bt == "maxSessionTokens" || bt == "sessionQuota" {
			if raw, exists := b["maxSessionTokens"]; exists {
				hasOverride = true
				nextVal = raw
			}
		}
	}
	if !hasOverride {
		return definitions.Override[uint64]{}
	}

	var meta map[string]any
	for _, ch := range *changes {
		if ch.ID == records.SessionMetaKey {
			if m, ok := ch.Value.(map[string]any); ok {
				meta = cloneMap(m)
			}
		}
	}
	if meta == nil {
		if raw, ok := st.Journal.WorkingSet()[records.SessionMetaKey].(map[string]any); ok && raw != nil {
			meta = cloneMap(raw)
		} else {
			meta = map[string]any{}
		}
	}
	overrides := cloneMap(mapField(meta, "limitOverrides"))
	if overrides == nil {
		overrides = map[string]any{}
	}

	var staged definitions.Override[uint64]
	if nextVal == nil {
		meta["maxSessionTokens"] = nil
		overrides["maxSessionTokens"] = nil
		staged = definitions.Clear[uint64]()
	} else if n, ok := util.ParseSafeNonNegInt(nextVal); ok {
		meta["maxSessionTokens"] = n
		overrides["maxSessionTokens"] = n
		staged = definitions.Set(n)
	} else {
		return definitions.Override[uint64]{}
	}
	meta["limitOverrides"] = overrides

	upsertChange(changes, storage.Change{
		ID:    records.SessionMetaKey,
		Value: meta,
	})
	return staged
}

func upsertChange(changes *[]storage.Change, ch storage.Change) {
	for i := range *changes {
		if (*changes)[i].ID == ch.ID {
			(*changes)[i] = ch
			return
		}
	}
	*changes = append(*changes, ch)
}

// executeBoundaryCommit runs Phase 1 BoundaryCommit as the single durable funnel before every
// model step:
//  1. Guards `closed || closing` and `cancelCh`.
//  2. Applies active preemption (`interrupt > steer`, NEVER draining `followUp` mid-turn):
//     - Empty `interrupt([])` triggers POSIX `WUNTRACED` pause (`Paused(user_interrupt)`),
//     settling open target delegations, selectively reclaiming delegation-only queued
//     directives while preserving host `followUp`, and removing `waitGraph` mirror edges.
//     - Non-empty `interrupt` and queued `steer` apply sequential binding deltas + live
//     `bindingFallback(PhaseExecution)` + user message / `maxSessionTokens` updates.
//  3. Materializes `stagedEvents`, drains `inbox:*` -> `conversation_inbox_delivery`, delivers
//     QNX-isolated unseen settled `delegation_settled` owned by `(cid, turnID)`, and materializes
//     undelivered late scheduling results -> `tool_scheduling_results`.
//  4. Clears cached settle candidates (`acceptedContractOutput`, `pendingSettleCandidate`) if new
//     messages were appended during this boundary.
//  5. Checks Tier 3 `maxSessionTokens` confirmed lower bound -> `Paused(quota_paused)` (`WUNTRACED`).
//  6. Emits a single atomic `route_handoff` `role: "event"` if continuing after real tool receipts
//     when the effective route (`model` or `modelBindingHash`) changed from the preceding assistant.
func (d *ConversationTurnDriver) executeBoundaryCommit(
	ctx context.Context,
	turnID string,
	currentRequestID string,
	pinnedCore *surface.HostSurfaceSnapshot,
) (BoundaryResult, error) {
	var (
		result        BoundaryResult
		pausedNotify  bool
		affectedDels  map[string]struct{}
		deliveredLate []string
	)

	err := d.core.WithState(ctx, func(st *host.SessionState) error {
		if d.isCancelled() {
			result = BoundaryResult{Action: BoundaryCancelled, RequestID: currentRequestID}
			return nil
		}
		conv := st.GetConversation(d.cid)
		if conv == nil || st.IsConvRecordClosedOrClosing(d.cid, conv) {
			result = BoundaryResult{Action: BoundaryCancelled, RequestID: currentRequestID}
			return nil
		}

		pk := strField(conv, "profileKey")
		profile, ok := pinnedCore.ProfileMap[pk]
		if !ok || profile == nil {
			var err error
			profile, err = d.core.GetProfileLocked(st, pk)
			if err != nil {
				return err
			}
		}

		origBinding := cloneMap(mapField(conv, "activeBinding"))
		origModel := strField(origBinding, "model")
		updated := cloneMap(conv)
		if updated["activeBinding"] == nil {
			updated["activeBinding"] = map[string]any{"model": profile.Models.Default}
		}

		var (
			changes        []storage.Change
			fallbackReason *surface.BindingFallbackReason
			nextRequestID  = currentRequestID
			stamp          = util.NowISO()
		)
		initialCursor, _ := u64Field(updated, "messageCount")
		cursor := initialCursor

		resolveBindingInBoundary := func() error {
			ab := mapField(updated, "activeBinding")
			res, err := surface.ResolveBindingWithFallback(
				pinnedCore,
				st.BindingFallback,
				surface.PhaseExecution,
				st.SessionID,
				d.cid,
				profile,
				ab,
			)
			if err != nil {
				return err
			}
			if res.UpdatedActiveBinding != nil {
				updated["activeBinding"] = res.UpdatedActiveBinding
			}
			if res.FallbackReason != nil {
				r := *res.FallbackReason
				fallbackReason = &r
			}
			return nil
		}

		// Step 1: Drain interruptQueue (highest priority) -> steerQueue (NEVER drain followUp mid-turn!)
		// BEFORE resolving activeBinding under bindingFallback, so a steer/interrupt carrying
		// `{type: "model", model: "valid"}` recovers a conversation whose old model was retired
		// under `bindingFallback: "strict"`.
		d.mu.Lock()
		pendingInts := d.interruptQueue
		d.interruptQueue = nil
		if len(pendingInts) > 0 {
			d.resetInterruptSignalLocked()
		}
		hasEmptyInt := len(pendingInts) > 0 && pendingInts[len(pendingInts)-1].IsEmptyBehaviorSet()
		var pendingSteers []PendingDirectiveItem
		if !hasEmptyInt {
			pendingSteers = d.steerQueue
			d.steerQueue = nil
		}
		d.mu.Unlock()

		shouldPauseInterrupt := false
		var appliedBehaviors [][]map[string]any
		applyDirectiveItem := func(item PendingDirectiveItem) error {
			pdKey := records.PendingDirectiveKey(d.cid, item.RequestID)
			pdRaw, err := st.Journal.GetRecord(pdKey)
			if err != nil {
				return err
			}
			pdRec := asMap(pdRaw)
			// Skip if already absorbed (e.g., by an earlier turn transition drain).
			if pdRec != nil && strField(pdRec, "status") != string(records.PendingDirectiveQueued) {
				return nil
			}

			behaviors := item.EffectiveBehaviors()
			if len(behaviors) == 0 && item.Control == DirectiveInterrupt {
				shouldPauseInterrupt = true
			} else {
				shouldPauseInterrupt = false
				nextRequestID = item.RequestID
				ab := mapField(updated, "activeBinding")
				updated["activeBinding"] = collaboration.ApplyBindingBehaviors(
					ab,
					behaviors,
					profile,
					pinnedCore.ProviderMap,
				)
				appliedBehaviors = append(appliedBehaviors, behaviors)
				for _, b := range behaviors {
					if strField(b, "type") != "message" {
						continue
					}
					msg := map[string]any{
						"index":     cursor,
						"role":      "user",
						"content":   strField(b, "content"),
						"turnId":    turnID,
						"requestId": item.RequestID,
						"createdAt": stamp,
					}
					if rawParts, exists := b["parts"]; exists && rawParts != nil {
						msg["parts"] = util.DeepCloneJSON(rawParts)
					}
					changes = append(changes, messageChange(d.cid, msg))
					cursor++
				}
			}

			if pdRec != nil {
				updPD := cloneMap(pdRec)
				updPD["status"] = string(records.PendingDirectiveIncluded)
				updPD["settledAt"] = stamp
				updPD["absorbedAt"] = stamp
				changes = append(changes, pendingDirectiveChange(d.cid, item.RequestID, updPD))
			}
			return nil
		}

		for _, item := range pendingInts {
			if err := applyDirectiveItem(item); err != nil {
				return err
			}
		}

		if !shouldPauseInterrupt {
			for _, item := range pendingSteers {
				if err := applyDirectiveItem(item); err != nil {
					return err
				}
			}
			// Step 1a: Resolve effective activeBinding under live bindingFallback AFTER applying
			// interrupt/steer binding deltas.
			if err := resolveBindingInBoundary(); err != nil {
				return err
			}
		}
		var stagedMaxTokens definitions.Override[uint64]
		for _, bs := range appliedBehaviors {
			if ov := applyMaxSessionTokensBehaviorLocked(st, bs, &changes); ov.State() != definitions.OverrideUnspecified {
				stagedMaxTokens = ov
			}
		}

		// Step 1b: Handle empty `interrupt([])` -> POSIX WUNTRACED pause (`Paused(user_interrupt)`).
		if shouldPauseInterrupt {
			d.ClearCancelledPartialOutput()
			ws := st.Journal.WorkingSet()
			pausedDels := collaboration.SettleTargetPausedDelegationsChanges(
				ws,
				d.cid,
				records.PauseReasonUserInterrupt,
				stamp,
			)
			ownedOpenRefs := st.Journal.CollectOutboundUnsettledDelegationRefs(d.cid, turnID)

			updated["messageCount"] = cursor
			updated["lifecycle"] = string(records.LifecyclePaused)
			updated["pauseReason"] = string(records.PauseReasonUserInterrupt)
			delete(updated, "pauseNote")
			updated["updatedAt"] = stamp

			if rawTurn, ok := ws[records.TurnKey(d.cid, turnID)].(map[string]any); ok && rawTurn != nil &&
				strField(rawTurn, "status") == "running" {
				updTurn := cloneMap(rawTurn)
				updTurn["activeComputeMs"] = d.quotaTracker.ElapsedComputeMS()
				changes = append(changes, turnChange(d.cid, turnID, updTurn))
			}

			changes = append(changes, pausedDels.AllChanges()...)
			changes = append(changes, conversationChange(updated))
			if strField(mapField(updated, "activeBinding"), "model") != origModel {
				d.core.AppendReconciledBindingIfNeededLocked(st, &changes, stamp)
			}
			var fbMap map[string]string
			if fallbackReason != nil {
				fbMap = map[string]string{d.cid: string(*fallbackReason)}
			}
			if _, err := d.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{
				EmitSafePoint:   false,
				FallbackReasons: fbMap,
			}); err != nil {
				return err
			}
			removedRefs := append(slices.Clone(pausedDels.SettledCallRefs), ownedOpenRefs...)
			d.host.WaitGraph().RemoveDelegationEdges(removedRefs)
			d.pruneFollowUpIDs(pausedDels.ReclaimedDirectiveIDs)
			affectedDels = pausedDels.AffectedDelegators
			pausedNotify = true
			result = BoundaryResult{
				Action:    BoundaryPause,
				RequestID: nextRequestID,
				Conv:      updated,
			}
			return nil
		}

		// Step 2: Materialize stagedEvents -> inbox -> QNX-isolated delegation_settled -> late scheduling results.
		updated["messageCount"] = cursor
		if matCount := collaboration.MaterializeStagedEventsIntoChanges(d.cid, updated, turnID, nextRequestID, stamp, &changes); matCount > 0 {
			cursor, _ = u64Field(updated, "messageCount")
		}

		ws := st.Journal.WorkingSet()

		// 2a. Drain queued inbox messages into a single native `conversation_inbox_delivery` event.
		drainedInbox := collaboration.DrainInboxToEventChanges(ws, d.cid, cursor, turnID, nextRequestID, stamp)
		if drainedInbox.EventMessageChange != nil {
			changes = append(changes, drainedInbox.InboxChanges...)
			changes = append(changes, *drainedInbox.EventMessageChange)
			cursor = drainedInbox.NextMsgIndex
		}

		// 2b. QNX-isolated delivery of unseen settled delegations owned by `(d.cid, turnID)` ONLY!
		delMsgChanges, delChanges, nextAfterDel, err := collaboration.BuildDelegationSettledDeliveries(
			st.Journal,
			d.cid,
			turnID,
			cursor,
			nextRequestID,
			stamp,
		)
		if err != nil {
			return err
		}
		if len(delMsgChanges) > 0 {
			changes = append(changes, delMsgChanges...)
			changes = append(changes, delChanges...)
			cursor = nextAfterDel
		}

		// 2c. Materialize undelivered late-settled scheduled tool results into a single `tool_scheduling_results` event.
		lateCandidates := rtcontext.CollectUndeliveredLateSettled(ws, d.cid, turnID)
		if len(lateCandidates) > 0 {
			selected := rtcontext.SelectBoundedLateSettled(lateCandidates, 4096)
			if len(selected) > 0 {
				lateEvent := rtcontext.MaterializeLateSchedulingResults(selected)
				lateMsg := map[string]any{
					"index":     cursor,
					"role":      "event",
					"event":     lateEvent.Event,
					"content":   lateEvent.Content,
					"turnId":    turnID,
					"requestId": nextRequestID,
					"createdAt": stamp,
				}
				if len(lateEvent.Meta) > 0 {
					lateMsg["meta"] = util.DeepCloneJSON(lateEvent.Meta)
				}
				if len(lateEvent.Parts) > 0 {
					lateMsg["parts"] = storedPartsToAnySlice(lateEvent.Parts)
				}
				changes = append(changes, messageChange(d.cid, lateMsg))
				cursor++
				for _, cand := range selected {
					deliveredLate = append(deliveredLate, cand.CallRef)
					if cand.CallRecord != nil {
						updCall := cloneMap(cand.CallRecord)
						sched := cloneMap(mapField(updCall, "schedule"))
						if sched == nil {
							sched = map[string]any{}
						}
						sched["delivered"] = true
						updCall["schedule"] = sched
						changes = append(changes, tools.CallChange(updCall))
					}
				}
			}
		}

		// Invalidate cached settle candidates whenever new messages arrived at this boundary.
		if cursor > initialCursor {
			d.clearCachedSettleCandidate()
		}

		// Step 3: Tier 3 cumulative `maxSessionTokens` confirmed lower bound -> `Paused(quota_paused)` (WUNTRACED).
		quotaReached, _, _, quotaErr := CheckSessionTokenQuotaWithOverrideLocked(st, profile, stagedMaxTokens)
		if quotaErr != nil {
			return quotaErr
		}
		if quotaReached {
			d.ClearCancelledPartialOutput()
			pausedDels := collaboration.SettleTargetPausedDelegationsChanges(
				ws,
				d.cid,
				records.PauseReasonQuotaPaused,
				stamp,
			)
			ownedOpenRefs := st.Journal.CollectOutboundUnsettledDelegationRefs(d.cid, turnID)

			updated["messageCount"] = cursor
			updated["lifecycle"] = string(records.LifecyclePaused)
			updated["pauseReason"] = string(records.PauseReasonQuotaPaused)
			delete(updated, "pauseNote")
			updated["updatedAt"] = stamp

			if rawTurn, ok := ws[records.TurnKey(d.cid, turnID)].(map[string]any); ok && rawTurn != nil &&
				strField(rawTurn, "status") == "running" {
				updTurn := cloneMap(rawTurn)
				updTurn["activeComputeMs"] = d.quotaTracker.ElapsedComputeMS()
				changes = append(changes, turnChange(d.cid, turnID, updTurn))
			}

			changes = append(changes, pausedDels.AllChanges()...)
			changes = append(changes, conversationChange(updated))
			if strField(mapField(updated, "activeBinding"), "model") != origModel {
				d.core.AppendReconciledBindingIfNeededLocked(st, &changes, stamp)
			}
			var fbMap map[string]string
			if fallbackReason != nil {
				fbMap = map[string]string{d.cid: string(*fallbackReason)}
			}
			if _, err := d.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{
				EmitSafePoint:   false,
				FallbackReasons: fbMap,
			}); err != nil {
				return err
			}
			removedRefs := append(slices.Clone(pausedDels.SettledCallRefs), ownedOpenRefs...)
			d.host.WaitGraph().RemoveDelegationEdges(removedRefs)
			d.pruneFollowUpIDs(pausedDels.ReclaimedDirectiveIDs)
			affectedDels = pausedDels.AffectedDelegators
			pausedNotify = true
			result = BoundaryResult{
				Action:    BoundaryPause,
				RequestID: nextRequestID,
				Conv:      updated,
			}
			return nil
		}

		// Step 4: Single atomic native `route_handoff` event when continuing after real tool receipts
		// and the effective route (`model` key or `modelBindingHash`) changed from the preceding assistant.
		if cursor == initialCursor && !d.hasCachedSettleCandidate() {
			if handoffFrom, activeModel, changed, err := detectMidToolLoopRouteHandoffLocked(st, d.cid, updated, profile, pinnedCore); err != nil {
				return err
			} else if changed {
				handoffMsg := BuildRouteHandoffEventMessage(cursor, handoffFrom, activeModel, turnID, nextRequestID, stamp)
				changes = append(changes, messageChange(d.cid, handoffMsg))
				cursor++
			}
		}

		bindingChanged := !jsonDeepEqual(origBinding, mapField(updated, "activeBinding"))
		if len(changes) > 0 || bindingChanged || fallbackReason != nil {
			updated["messageCount"] = cursor
			updated["updatedAt"] = stamp
			changes = append(changes, conversationChange(updated))
			if strField(mapField(updated, "activeBinding"), "model") != origModel {
				d.core.AppendReconciledBindingIfNeededLocked(st, &changes, stamp)
			}
			var fbMap map[string]string
			if fallbackReason != nil {
				fbMap = map[string]string{d.cid: string(*fallbackReason)}
			}
			if _, err := d.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{
				EmitSafePoint:   false,
				FallbackReasons: fbMap,
			}); err != nil {
				return err
			}
		}

		result = BoundaryResult{
			Action:     BoundaryContinue,
			RequestID:  nextRequestID,
			Conv:       updated,
			Profile:    profile,
			HasNewWork: cursor > initialCursor,
		}
		return nil
	})
	if err != nil {
		return BoundaryResult{}, err
	}

	if len(deliveredLate) > 0 {
		d.mu.Lock()
		sturn := d.schedulingTurn
		d.mu.Unlock()
		if sturn != nil {
			sturn.MarkDelivered(deliveredLate...)
		}
	}
	if len(affectedDels) > 0 {
		d.notifyDelegatorsUnlocked(affectedDels)
	}
	if pausedNotify {
		d.core.NotifyStateChange()
	}
	return result, nil
}

// detectMidToolLoopRouteHandoffLocked checks whether the active window ends with a real `role: "tool"`
// receipt preceded by an `assistant(toolCalls)` whose frozen `model` or `modelBindingHash` differs
// from the conversation's effective active route.
func detectMidToolLoopRouteHandoffLocked(
	st *host.SessionState,
	cid string,
	conv map[string]any,
	profile *definitions.ProfileDefinition,
	pinnedCore *surface.HostSurfaceSnapshot,
) (fromModel string, toModel string, changed bool, err error) {
	slots := st.Journal.ActiveConversationMessagesMeta(cid)
	if len(slots) == 0 {
		return "", "", false, nil
	}
	compView := loadActiveCompactionView(st.Journal.WorkingSet(), cid)
	isCompacted := func(idx uint64) bool {
		if compView == nil {
			return false
		}
		for _, e := range compView.Entries {
			if e.Action == "compact" && idx >= e.StartMsgIndex && idx <= e.EndMsgIndex {
				return true
			}
		}
		return false
	}

	// Find tail slot in active window.
	last := slots[len(slots)-1]
	if isCompacted(last.Meta.Index) || last.Meta.Role != "tool" {
		return "", "", false, nil
	}

	// Walk backward across contiguous tool receipts to the owning assistant(toolCalls) message.
	var asstSlot *storage.MsgSlot
	for i := len(slots) - 2; i >= 0; i-- {
		s := slots[i]
		if isCompacted(s.Meta.Index) {
			break
		}
		if s.Meta.Role == "tool" {
			continue
		}
		if s.Meta.Role == "assistant" && s.Meta.HasToolCalls {
			cp := s
			asstSlot = &cp
		}
		break
	}
	if asstSlot == nil {
		return "", "", false, nil
	}

	asstMsg, err := st.Journal.ReadMessageAtSeq(cid, asstSlot.Meta.Index, asstSlot.Seq)
	if err != nil || asstMsg == nil {
		return "", "", false, err
	}
	fromModel = strField(asstMsg, "model")
	fromHash := strField(asstMsg, "modelBindingHash")

	activeModel := strField(mapField(conv, "activeBinding"), "model")
	if activeModel == "" && profile != nil {
		activeModel = profile.Models.Default
	}
	var activeHash string
	if prov, entry, lookupErr := definitions.LookupCatalogModel(pinnedCore.ProviderMap, activeModel); lookupErr == nil {
		activeHash, _ = definitions.ModelBindingHash(activeModel, prov, entry)
	}

	modelChanged := fromModel != "" && fromModel != activeModel
	hashChanged := fromHash != "" && activeHash != "" && fromHash != activeHash
	if modelChanged || hashChanged {
		return fromModel, activeModel, true, nil
	}
	return "", "", false, nil
}

// buildStepPayload constructs the complete FrozenStepPayload for the current step under short commit lock.
func (d *ConversationTurnDriver) buildStepPayload(
	ctx context.Context,
	turnID string,
	schedulingEnabled bool,
	pinnedCore *surface.HostSurfaceSnapshot,
	profile *definitions.ProfileDefinition,
) (*FrozenStepPayload, error) {
	var built *FrozenStepPayload
	err := d.core.WithState(ctx, func(st *host.SessionState) error {
		convMap := st.GetConversation(d.cid)
		if convMap == nil {
			return errors.NewService("conversation-not-found", 404, "", map[string]any{"conversationId": d.cid})
		}
		if st.IsConvRecordClosedOrClosing(d.cid, convMap) {
			return errors.NewService("conversation-closed", 409, "", map[string]any{"conversationId": d.cid})
		}

		effBind, err := d.core.ResolveActiveBindingWithFallbackLocked(st, d.cid, surface.PhaseExecution, false)
		if err != nil {
			return err
		}
		modelKey := effBind.Model
		rawProv, rawEntry, err := definitions.LookupCatalogModel(pinnedCore.ProviderMap, modelKey)
		if err != nil {
			return err
		}
		bindingHash, err := definitions.ModelBindingHash(modelKey, rawProv, rawEntry)
		if err != nil {
			return err
		}
		effProvider := definitions.ResolveEffectiveProvider(rawProv, rawEntry)
		strippedEntry := definitions.StripModelTransportOverrides(rawEntry)

		ws := st.Journal.WorkingSet()
		compView := loadActiveCompactionView(ws, d.cid)
		var compCoveredSeq uint64
		hasCompact := false
		if compView != nil {
			compCoveredSeq = compView.CoveredThroughSeq
			for _, e := range compView.Entries {
				if e.Action == "compact" {
					hasCompact = true
					break
				}
			}
		}

		effSurface := d.effectiveSurfaceForLocked(st, pinnedCore)
		convRec := conversationRecordFromMap(convMap)
		if convRec == nil {
			return errors.NewService("corrupt-session", 503, "", nil)
		}
		// Ensure assembled request sees fallback-resolved active binding.
		convRec.ActiveBinding.Model = effBind.Model
		convRec.ActiveBinding.Effort = effBind.Effort
		convRec.ActiveBinding.MaxOutputTokens = effBind.StoredMaxOutputTokens

		hasBG := st.Background != nil && st.Background.HasActiveForConversation(d.cid)
		toolEval := tools.ResolveEffectiveTools(tools.ResolveToolsInput{
			Surface:           effSurface,
			Profile:           profile,
			Conversation:      convRec,
			SessionOverrides:  st.SessionOverridesLayer(),
			MemoryOverrides:   *st.MemoryOverrides,
			Journal:           st.Journal,
			HasCompactionView: hasCompact,
			HasActiveBGTask:   hasBG,
		})

		rawMsgs, err := st.Journal.LoadConversationActiveWindowMessages(d.cid, compactionViewToMap(compView))
		if err != nil {
			return err
		}

		var schedMsgs []map[string]any
		if schedulingEnabled {
			if sm, ok := rtcontext.BuildSchedulingDeliveryMessage(ws, d.cid, turnID); ok && sm != nil {
				schedMsgs = []map[string]any{sm}
			}
		}

		layer7Notices, err := rtcontext.BuildLayer7Notices(
			st.Journal,
			d.cid,
			profile,
			compView,
			toolEval.AnnouncedToolPool,
			toolEval.HasSearchTools,
		)
		if err != nil {
			return err
		}

		var customInst string
		if ab := mapField(convMap, "activeBinding"); ab != nil {
			customInst = strField(ab, "instructions")
		}
		limits := st.EffectiveLimits(profile)
		var idleTimeoutMS uint64
		if limits.StreamIdleTimeoutMS != nil {
			idleTimeoutMS = *limits.StreamIdleTimeoutMS
		}
		maxOut := effBind.EffectiveMaxOutputTokens
		wireReq, budget, err := rtcontext.AssembleModelRequest(rtcontext.AssembleRequestInput{
			Surface:             effSurface,
			Profile:             profile,
			Conversation:        convRec,
			Provider:            effProvider,
			ModelEntry:          strippedEntry,
			ModelKey:            modelKey,
			ModelBindingHash:    bindingHash,
			Effort:              effBind.Effort,
			MaxOutputTokens:     &maxOut,
			ToolEval:            &toolEval,
			ToolsMode:           definitions.SidebandToolsInherit,
			StreamIdleTimeoutMS: idleTimeoutMS,
			RawMessages:         rawMsgs,
			CompactionView:      compView,
			StagedEvents:        convRec.StagedEvents,
			SchedulingMessages:  schedMsgs,
			Layer7Notices:       layer7Notices,
			CustomInstructions:  customInst,
			ArtifactsDir:        st.ArtifactsDir,
			Journal:             st.Journal,
			BranchID:            convRec.ActiveBranchID,
			SkipImageHydration:  true,
		})
		if err != nil {
			return err
		}

		byName := make(map[string]*definitions.ToolDefinition, len(toolEval.Tools))
		for _, td := range toolEval.Tools {
			if td != nil {
				byName[td.Name] = td
			}
		}
		credRef := ""
		if auth := mapField(effProvider, "auth"); auth != nil {
			credRef = strField(auth, "credentialRef")
		}

		built = &FrozenStepPayload{
			WireRequest:                 wireReq,
			Budget:                      budget,
			ByName:                      byName,
			ToolEval:                    toolEval,
			AnnouncedToolPool:           toolEval.AnnouncedToolPool,
			ToolFingerprints:            maps.Clone(toolEval.ToolFingerprints),
			Layer7Notices:               layer7Notices,
			ModelKey:                    modelKey,
			ModelBindingHash:            bindingHash,
			ProviderID:                  strField(effProvider, "id"),
			Provider:                    effProvider,
			ModelEntry:                  strippedEntry,
			CredentialRef:               credRef,
			MaxOutputTokens:             maxOut,
			Effort:                      effBind.Effort,
			CompactionCoveredThroughSeq: compCoveredSeq,
			ArtifactsDir:                st.ArtifactsDir,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return built, nil
}

// ComputeContextBudget projects the conversation's live context budget snapshot (used by
// `Conversation.ContextBudget()`).
func (d *ConversationTurnDriver) ComputeContextBudget(ctx context.Context) (rtcontext.ContextBudgetProjection, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	pinned := d.ActivePinnedCore()
	if pinned == nil {
		pinned = d.core.SurfaceSnapshot()
	}
	var profile *definitions.ProfileDefinition
	err := d.core.WithState(ctx, func(st *host.SessionState) error {
		conv := st.GetConversation(d.cid)
		if conv == nil {
			return errors.NewService("conversation-not-found", 404, "", map[string]any{"conversationId": d.cid})
		}
		p, err := d.core.GetProfileLocked(st, strField(conv, "profileKey"))
		if err != nil {
			return err
		}
		profile = p
		return nil
	})
	if err != nil {
		return rtcontext.ContextBudgetProjection{}, err
	}
	payload, err := d.buildStepPayload(ctx, "", false, pinned, profile)
	if err != nil {
		return rtcontext.ContextBudgetProjection{}, err
	}
	return payload.Budget, nil
}

func jsonDeepEqual(a, b any) bool {
	ba, errA := util.CanonicalJSONBytes(a)
	bb, errB := util.CanonicalJSONBytes(b)
	if errA != nil || errB != nil {
		return false
	}
	return slices.Equal(ba, bb)
}
