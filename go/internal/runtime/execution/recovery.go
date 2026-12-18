package execution

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/collaboration"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/interaction"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// RecoverSessionState performs deterministic, zero-full-history-pread two-phase crash recovery
// across all active-branch conversations:
//
// Phase 1 (locked):
//   - Converges incomplete `subtree-close:<targetId>` barriers via BFS (STRICTLY preserving
//     `persistent` children of an auto-closed `ephemeral` parent, while converging explicit
//     `subtree-close:<targetId>` subtrees!).
//   - Converges incomplete `subtree-reparent:<targetId>` barriers via idempotent BFS semilattice
//     tightening (`newDepth = parentDepth + 1`, `newRem = min(oldRem, parentRem - 1, ownMax)`),
//     skipping already-matching nodes and tombstoning the barrier strictly in the final batch.
//   - Partitions pending `interaction:*` records: closed -> cancelled, overdue -> expired, alive -> preserved.
//   - Classifies orphan running `call:*` records (3-state):
//   - `!dispatchStarted` -> `not-executed` (`not-executed`);
//   - persisted `replay == "safe"` (or legacy built-in system tool) -> `failed` (`interrupted-by-crash`);
//   - persisted `replay != "safe"` post-dispatch -> `failed` (`interrupted-unknown` + `effectUncertain: true`).
//   - Settles orphan pending `attempt:*` -> `failed(interrupted-by-crash)` and orphan running
//     `sideband:*` -> `failed`.
//
// Phase 2 (locked):
//   - Pairs unpaired `assistant.toolCalls` receipts per conversation (`PairedReceiptGroup` keeping
//     receipts + `messageCount` atomic inside `<= 512 KiB` chunks).
//   - Parks active conversations with surviving pending HITL into `paused(implementation-drift)`
//     when `!compatible`, or restores them to `active` when compatibility returns.
//   - Cleans up closed-node residuals (running turns, queued directives/inbox, stagedEvents,
//     displaced foreground reset).
//   - Materializes `stagedEvents` on every conversation returning to `idle` (`idle => stagedEvents == []`).
//   - Settles all 4 delegation recovery classes via `collaboration.RecoverOrphanedDelegationsChanges`.
//   - Commits bounded `<= 512 KiB` chunks via `core.CommitBoundedSettlementLocked` with
//     `subtree-close:<root>` completion in `FinalOnlyChanges`.
//   - Resyncs `DependencyWaitGraph`, re-arms surviving HITL expiration timers (`ArmPendingTimers`),
//     launches drivers for surviving pending HITL calls (when compatible), and drains idle
//     conversations with queued directives / wakeable inbox.
func RecoverSessionState(ctx context.Context, h ExecutionHost) (RecoverResult, error) {
	if h == nil || h.Core() == nil {
		return RecoverResult{}, errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	core := h.Core()
	interactions := h.Interactions()
	wg := h.WaitGraph()

	type pendingLaunch struct {
		drv       *ConversationTurnDriver
		gen       uint64
		cid       string
		turnID    string
		requestID string
		pinned    *surface.HostSurfaceSnapshot
		calls     []RecoveredPendingCall
	}

	var (
		result          RecoverResult
		launches        []pendingLaunch
		drainCIDs       []string
		compatibleAfter bool
	)

	err := core.WithState(ctx, func(st *host.SessionState) error {
		if st == nil || st.Journal == nil {
			return errors.NewService("session-closed", 503, "", nil)
		}

		// Snapshot live running drivers INSIDE SessionCore.mu, unioned with st.ActiveDrivers,
		// so concurrent starts reserving st.ActiveDrivers are never clobbered by recovery.
		liveRunning := make(map[string]struct{}, len(st.ActiveDrivers))
		for cid := range h.LiveRunningCIDs() {
			liveRunning[cid] = struct{}{}
		}
		for cid := range st.ActiveDrivers {
			liveRunning[cid] = struct{}{}
		}

		// Refresh implementation compatibility status first.
		implStatus, err := core.RefreshImplementationInfoLocked(st)
		if err != nil {
			return err
		}
		compatible := implStatus.Compatible
		compatibleAfter = compatible

		ws := st.Journal.WorkingSet()
		stamp := util.NowISO()
		rootID := core.RootConversationIDLocked(st)

		// ==================== Phase 1: Subtree-close BFS, HITL partition, orphan records ====================

		// 1a. Discover incomplete durable `subtree-close:<targetId>` barriers.
		activeSubtreeRoots := records.ActiveSubtreeCloseRoots(ws)
		subtreeCloseTargetSet := make(map[string]struct{})
		lingeringIntents := make(map[string]map[string]any, len(activeSubtreeRoots))
		for _, intentRoot := range activeSubtreeRoots {
			if raw, ok := ws[records.SubtreeCloseKey(intentRoot)].(map[string]any); ok && raw != nil {
				lingeringIntents[intentRoot] = cloneMap(raw)
			}
			// Explicit `subtree-close:<targetId>` closes all descendants in that subtree.
			for _, id := range collaboration.SubtreeIDsInRecords(ws, intentRoot, true) {
				if id != rootID {
					subtreeCloseTargetSet[id] = struct{}{}
				}
			}
		}

		// Also gather already-closed conversations.
		allClosedOrClosing := make(map[string]struct{}, len(subtreeCloseTargetSet))
		for id := range subtreeCloseTargetSet {
			allClosedOrClosing[id] = struct{}{}
		}
		for key, raw := range ws {
			if !strings.HasPrefix(key, records.ConversationPrefix) {
				continue
			}
			if obj, ok := raw.(map[string]any); ok && obj != nil &&
				strField(obj, "lifecycle") == string(records.LifecycleClosed) {
				cid := cmp.Or(strField(obj, "conversationId"), strings.TrimPrefix(key, records.ConversationPrefix))
				if cid != "" {
					allClosedOrClosing[cid] = struct{}{}
				}
			}
		}

		// 1a.5. Discover incomplete durable `subtree-reparent:<targetId>` barriers (`status == "reparenting"`)
		// left by a crash after Batch 1 before Final Batch, running 100% idempotent BFS semilattice
		// tightening (`newDepth = parentDepth + 1`, `newRem = min(oldRem, parentRem - 1, ownMax)`),
		// skipping any node whose depth/remainingDepth/maxDepthCeiling already match.
		type reparentPatch struct {
			newParentID string
			hasParent   bool
			newDepth    uint64
			newRem      uint64
			newCeiling  uint64
		}
		activeReparents := records.ActiveSubtreeReparents(ws)
		incompleteReparentIDs := make([]string, 0, len(activeReparents))
		reparentUpdates := make(map[string]reparentPatch)
		var reparentBFSOrder []string
		if len(activeReparents) > 0 {
			type repBFSItem struct {
				cid           string
				parentRem     uint64
				parentDepth   uint64
				parentCeiling uint64
			}
			effectiveRem := make(map[string]uint64)
			effectiveCeiling := make(map[string]uint64)
			for _, entry := range activeReparents {
				targetID := entry.TargetID
				incompleteReparentIDs = append(incompleteReparentIDs, targetID)
				targetRec := st.GetConversation(targetID)
				if targetRec == nil {
					continue
				}
				newParentID := strField(entry.Record, "newParentId")
				targetDepth, okDepth := u64Field(entry.Record, "newDepth")
				if !okDepth {
					targetDepth, _ = u64Field(targetRec, "depth")
				}
				targetRem, okRem := u64Field(entry.Record, "newRemainingDepth")
				if !okRem {
					targetRem, _ = u64Field(targetRec, "remainingDepth")
				}
				targetCeiling, okCeiling := u64Field(entry.Record, "maxDepthCeiling")
				if !okCeiling {
					// Fallback for legacy barriers lacking persisted maxDepthCeiling:
					// compute min(newParentCeiling, targetDepth + targetRem).
					targetCeiling = targetDepth + targetRem
					if newParentID != "" {
						if ec, hasEff := effectiveCeiling[newParentID]; hasEff {
							targetCeiling = min(ec, targetCeiling)
						} else if npRec := st.GetConversation(newParentID); npRec != nil {
							npCeil, hasNPCeil := u64Field(npRec, "maxDepthCeiling")
							if !hasNPCeil {
								npDepth, _ := u64Field(npRec, "depth")
								npRem, _ := u64Field(npRec, "remainingDepth")
								npCeil = npDepth + npRem
							}
							targetCeiling = min(npCeil, targetCeiling)
						}
					}
				}
				effectiveRem[targetID] = targetRem
				effectiveCeiling[targetID] = targetCeiling

				curParent := strField(targetRec, "parentId")
				curDepth, _ := u64Field(targetRec, "depth")
				curRem, _ := u64Field(targetRec, "remainingDepth")
				curCeiling, hasCurCeiling := u64Field(targetRec, "maxDepthCeiling")
				if (newParentID != "" && curParent != newParentID) ||
					curDepth != targetDepth ||
					curRem != targetRem ||
					!hasCurCeiling ||
					curCeiling != targetCeiling {
					if _, existed := reparentUpdates[targetID]; !existed {
						reparentBFSOrder = append(reparentBFSOrder, targetID)
					}
					reparentUpdates[targetID] = reparentPatch{
						newParentID: newParentID,
						hasParent:   newParentID != "",
						newDepth:    targetDepth,
						newRem:      targetRem,
						newCeiling:  targetCeiling,
					}
				}

				queue := []repBFSItem{{
					cid:           targetID,
					parentRem:     targetRem,
					parentDepth:   targetDepth,
					parentCeiling: targetCeiling,
				}}
				seenRep := map[string]struct{}{targetID: {}}
				for len(queue) > 0 {
					cur := queue[0]
					queue = queue[1:]
					for _, child := range collaboration.ChildrenOfInRecords(ws, cur.cid, true) {
						chID := strField(child, "conversationId")
						if chID == "" {
							continue
						}
						if _, dup := seenRep[chID]; dup {
							continue
						}
						seenRep[chID] = struct{}{}

						newDepth := cur.parentDepth + 1
						oldRem, hasEff := effectiveRem[chID]
						if !hasEff {
							oldRem, _ = u64Field(child, "remainingDepth")
						}
						var parentBudget uint64
						if cur.parentRem > 0 {
							parentBudget = cur.parentRem - 1
						}
						newRem := min(oldRem, parentBudget)
						if st.Surface != nil {
							if prof := st.Surface.ProfileMap[strField(child, "profileKey")]; prof != nil {
								var ownMax uint64
								if prof.Delegation != nil {
									ownMax = uint64(prof.Delegation.MaxDepth)
								}
								newRem = min(newRem, ownMax)
							}
						}
						newCeiling := min(cur.parentCeiling, newDepth+newRem)
						effectiveRem[chID] = newRem
						effectiveCeiling[chID] = newCeiling

						chDepth, _ := u64Field(child, "depth")
						chRem, _ := u64Field(child, "remainingDepth")
						chCeiling, hasChCeiling := u64Field(child, "maxDepthCeiling")
						if chDepth != newDepth || chRem != newRem || !hasChCeiling || chCeiling != newCeiling {
							prev, existed := reparentUpdates[chID]
							if !existed {
								reparentBFSOrder = append(reparentBFSOrder, chID)
							}
							reparentUpdates[chID] = reparentPatch{
								newParentID: prev.newParentID,
								hasParent:   prev.hasParent,
								newDepth:    newDepth,
								newRem:      newRem,
								newCeiling:  newCeiling,
							}
						}
						queue = append(queue, repBFSItem{
							cid:           chID,
							parentRem:     newRem,
							parentDepth:   newDepth,
							parentCeiling: newCeiling,
						})
					}
				}
			}
		}

		// 1b. Partition pending HITL interactions (closed -> cancelled, expired -> expired, alive -> preserved).
		var (
			phase1CloseSeals      []storage.Change
			phase2ReceiptGroups   []host.PairedReceiptGroup
			phase3Settlements     []storage.Change
			finalOnlyChanges      []storage.Change
			expiredInteractionIDs []string
			resumedInteractionIDs []string
			recoveredConvSet      = make(map[string]struct{})
			settledCallsCount     int
			settledAttemptsCount  int
		)

		survivingPendingByCallRef := make(map[string]records.InteractionRecord)
		settledInteractionByID := make(map[string]records.InteractionRecord)
		survivingPendingByCID := make(map[string][]records.InteractionRecord)

		for _, key := range slices.Sorted(maps.Keys(ws)) {
			if !strings.HasPrefix(key, records.InteractionPrefix) {
				continue
			}
			rawInter, ok := ws[key].(map[string]any)
			if !ok || rawInter == nil {
				continue
			}
			iid := strings.TrimPrefix(key, records.InteractionPrefix)
			rec, ok := parseInteractionMap(iid, rawInter)
			if !ok || rec.Status != records.InteractionStatusPending {
				continue
			}
			if _, isLive := liveRunning[rec.ConversationID]; isLive {
				continue
			}
			if _, isClosing := allClosedOrClosing[rec.ConversationID]; isClosing {
				upd := rec
				upd.Status = records.InteractionStatusCancelled
				upd.CancelReason = "conversation-closed"
				upd.SettledAt = stamp
				phase3Settlements = append(phase3Settlements, interactionChange(upd))
				settledInteractionByID[iid] = upd
				recoveredConvSet[rec.ConversationID] = struct{}{}
				continue
			}
			if util.Expired(rec.ExpiresAt) {
				upd := rec
				upd.Status = records.InteractionStatusExpired
				upd.SettledAt = stamp
				phase3Settlements = append(phase3Settlements, interactionChange(upd))
				settledInteractionByID[iid] = upd
				expiredInteractionIDs = append(expiredInteractionIDs, iid)
				recoveredConvSet[rec.ConversationID] = struct{}{}
				continue
			}
			// Surviving alive pending interaction!
			if rec.CallRef != "" {
				survivingPendingByCallRef[rec.CallRef] = rec
			}
			survivingPendingByCID[rec.ConversationID] = append(survivingPendingByCID[rec.ConversationID], rec)
		}

		// 1c. Settle orphan pending `attempt:*` -> failed(interrupted-by-crash).
		for _, key := range slices.Sorted(maps.Keys(ws)) {
			if !strings.HasPrefix(key, records.AttemptPrefix) {
				continue
			}
			att, ok := ws[key].(map[string]any)
			if !ok || att == nil || strField(att, "status") != "pending" {
				continue
			}
			cid := strField(att, "conversationId")
			if _, isLive := liveRunning[cid]; isLive {
				continue
			}
			upd := cloneMap(att)
			upd["status"] = "failed"
			upd["error"] = map[string]any{
				"code":    "interrupted-by-crash",
				"message": "Model attempt was interrupted by process crash.",
			}
			upd["finishedAt"] = stamp
			phase3Settlements = append(phase3Settlements, storage.Change{ID: key, Value: upd})
			settledAttemptsCount++
			if cid != "" {
				recoveredConvSet[cid] = struct{}{}
			}
		}

		// 1d. Settle orphan running `sideband:*` -> failed.
		for _, key := range slices.Sorted(maps.Keys(ws)) {
			if !strings.HasPrefix(key, records.SidebandPrefix) {
				continue
			}
			sb, ok := ws[key].(map[string]any)
			if !ok || sb == nil || strField(sb, "status") != "running" {
				continue
			}
			cid := strField(sb, "conversationId")
			if _, isLive := liveRunning[cid]; isLive {
				continue
			}
			upd := cloneMap(sb)
			upd["status"] = "failed"
			upd["finishedAt"] = stamp
			phase3Settlements = append(phase3Settlements, storage.Change{ID: key, Value: upd})
			if cid != "" {
				recoveredConvSet[cid] = struct{}{}
			}
		}

		// 1e. Classify orphan running `call:*` records (3-state classification + settled HITL lookup).
		settledCallsByRef := make(map[string]map[string]any)
		pausedResolvedCallRefs := make(map[string]records.InteractionRecord)
		pausedResolvedByCID := make(map[string][]records.InteractionRecord)
		for _, key := range slices.Sorted(maps.Keys(ws)) {
			if !strings.HasPrefix(key, records.CallPrefix) {
				continue
			}
			callObj, ok := ws[key].(map[string]any)
			if !ok || callObj == nil || strField(callObj, "status") != "running" {
				continue
			}
			cid := strField(callObj, "conversationId")
			if _, isLive := liveRunning[cid]; isLive {
				continue
			}
			callRef := cmp.Or(strField(callObj, "callRef"), strings.TrimPrefix(key, records.CallPrefix))

			// If this call owns a surviving alive pending HITL interaction on a non-closed conversation,
			// preserve it as `running` so the recovered driver awaits/resumes it!
			if _, keepAlive := survivingPendingByCallRef[callRef]; keepAlive {
				if _, closing := allClosedOrClosing[cid]; !closing {
					continue
				}
			}

			// Look up attached `interaction:<iid>` from Phase 1b settlements OR directly from journal
			// (because `records.ShouldKeepInWorkingSet` evicts settled `interaction:*` records).
			iid := strField(callObj, "interactionId")
			if iid != "" {
				settledInter, found := settledInteractionByID[iid]
				if !found {
					loadedInter, loadedOK, lErr := loadInteractionRecordLocked(st, ws, iid)
					if lErr != nil {
						return lErr
					}
					if loadedOK {
						settledInter = loadedInter
						found = true
					}
				}
				if found {
					_, isClosing := allClosedOrClosing[cid]
					callConvObj, _ := ws[records.ConversationKey(cid)].(map[string]any)
					callConvPaused := !isClosing && callConvObj != nil &&
						strField(callConvObj, "lifecycle") == string(records.LifecyclePaused)

					// Paused conversation + already-resolved HITL interaction: preserve call as
					// `running` (and add to survivingCallRefSet) so Resume delivers/executes it!
					if callConvPaused && settledInter.Status == records.InteractionStatusResolved {
						pausedResolvedCallRefs[callRef] = settledInter
						pausedResolvedByCID[cid] = append(pausedResolvedByCID[cid], settledInter)
						continue
					}

					// Crashed active (or closed/non-paused) conversation with settled interaction:
					// settle `ask_user` or denied/expired/cancelled `tool_approval` via
					// `settleCallForSettledInteraction`, while approved `tool_approval` falls
					// through to `classifyCrashedRunningCall` (`dispatchStarted`).
					if settledInter.Kind == records.InteractionKindAskUser {
						updCall := settleCallForSettledInteraction(callObj, settledInter, stamp)
						phase3Settlements = append(phase3Settlements, tools.CallChange(updCall))
						settledCallsByRef[callRef] = updCall
						settledCallsCount++
						if cid != "" {
							recoveredConvSet[cid] = struct{}{}
						}
						continue
					}
					if settledInter.Kind == records.InteractionKindToolApproval {
						appOut, _ := interaction.FormatApprovalOutcome(&settledInter)
						if !appOut.Approved {
							updCall := settleCallForSettledInteraction(callObj, settledInter, stamp)
							phase3Settlements = append(phase3Settlements, tools.CallChange(updCall))
							settledCallsByRef[callRef] = updCall
							settledCallsCount++
							if cid != "" {
								recoveredConvSet[cid] = struct{}{}
							}
							continue
						}
						// Approved `tool_approval` on a crashed active conversation classifies via
						// `dispatchStarted` below (`not-executed` / `interrupted-by-crash` / `interrupted-unknown`).
					}
				}
			}

			// Standard 3-state crash classification for orphan running calls:
			//  1. !dispatchStarted -> `not-executed` (`not-executed`, effectUncertain: false);
			//  2. persisted replay == "safe" (or legacy built-in system tool) -> `failed` (`interrupted-by-crash`);
			//  3. persisted replay != "safe" post-dispatch -> `failed` (`interrupted-unknown` + `effectUncertain: true`).
			updCall := classifyCrashedRunningCall(st.Surface, callObj, stamp)
			phase3Settlements = append(phase3Settlements, tools.CallChange(updCall))
			settledCallsByRef[callRef] = updCall
			settledCallsCount++
			if cid != "" {
				recoveredConvSet[cid] = struct{}{}
			}
		}

		// ==================== Phase 2: Per-Conversation Convergence & Delegation Recovery ====================

		failedTargetTurns := make(map[[2]string]struct{})
		recoveryClosedTargets := make(map[string]struct{})
		driftPausedTargets := make(map[string]string)
		liveDelegatorTurns := make(map[[2]string]struct{})

		for cid := range allClosedOrClosing {
			recoveryClosedTargets[cid] = struct{}{}
		}

		// Iterate deterministically over all conversations in workingSet, placing reparent-converged
		// nodes first in strict BFS order so even a mid-recovery crash converges shallower nodes first.
		var rawConvIDs []string
		convIDSet := make(map[string]struct{})
		for key := range ws {
			if cid, ok := strings.CutPrefix(key, records.ConversationPrefix); ok && cid != "" {
				rawConvIDs = append(rawConvIDs, cid)
				convIDSet[cid] = struct{}{}
			}
		}
		slices.Sort(rawConvIDs)
		convIDs := make([]string, 0, len(rawConvIDs))
		addedConvIDs := make(map[string]struct{}, len(rawConvIDs))
		for _, rcid := range reparentBFSOrder {
			if _, exists := convIDSet[rcid]; exists {
				if _, dup := addedConvIDs[rcid]; !dup {
					convIDs = append(convIDs, rcid)
					addedConvIDs[rcid] = struct{}{}
				}
			}
		}
		for _, cid := range rawConvIDs {
			if _, dup := addedConvIDs[cid]; !dup {
				convIDs = append(convIDs, cid)
			}
		}

		for _, cid := range convIDs {
			patch, hasReparent := reparentUpdates[cid]
			if _, isLive := liveRunning[cid]; isLive {
				if conv := st.GetConversation(cid); conv != nil {
					lc := strField(conv, "lifecycle")
					if lc == string(records.LifecycleActive) || lc == string(records.LifecyclePaused) {
						if tid := strField(conv, "activeTurnId"); tid != "" {
							liveDelegatorTurns[[2]string{cid, tid}] = struct{}{}
						}
					}
					if hasReparent {
						if patch.hasParent {
							conv["parentId"] = patch.newParentID
						}
						conv["depth"] = patch.newDepth
						conv["remainingDepth"] = patch.newRem
						conv["maxDepthCeiling"] = patch.newCeiling
						conv["updatedAt"] = stamp
						phase3Settlements = append(phase3Settlements, conversationChange(conv))
						recoveredConvSet[cid] = struct{}{}
					}
				}
				continue
			}

			conv := st.GetConversation(cid)
			if conv == nil {
				continue
			}
			convChanged := false
			if hasReparent {
				if patch.hasParent {
					conv["parentId"] = patch.newParentID
				}
				conv["depth"] = patch.newDepth
				conv["remainingDepth"] = patch.newRem
				conv["maxDepthCeiling"] = patch.newCeiling
				conv["updatedAt"] = stamp
				convChanged = true
				recoveredConvSet[cid] = struct{}{}
			}

			origLC := records.ConversationLifecycle(strField(conv, "lifecycle"))
			activeTurnID := strField(conv, "activeTurnId")
			retention := cmp.Or(strField(conv, "retention"), string(definitions.RetentionPersistent))
			isUnderSubtreeClose := false
			if _, ok := subtreeCloseTargetSet[cid]; ok {
				isUnderSubtreeClose = true
			}

			// Collect surviving HITL calls (pending OR paused+resolved) for this conversation (zero full-history pread).
			var survivingCalls []RecoveredPendingCall
			if origLC != records.LifecycleClosed && !isUnderSubtreeClose &&
				(len(survivingPendingByCID[cid]) > 0 || len(pausedResolvedByCID[cid]) > 0) {
				allUnpairedHitl, hErr := CollectUnpairedHitlCallsForConversation(st, cid)
				if hErr != nil {
					return hErr
				}
				for _, item := range allUnpairedHitl {
					cref := strField(item.Call, "callRef")
					if _, keepPending := survivingPendingByCallRef[cref]; keepPending {
						survivingCalls = append(survivingCalls, item)
						continue
					}
					if _, keepPausedResolved := pausedResolvedCallRefs[cref]; keepPausedResolved {
						survivingCalls = append(survivingCalls, item)
					}
				}
			}
			survivingCallRefSet := make(map[string]struct{}, len(survivingCalls))
			for _, sc := range survivingCalls {
				survivingCallRefSet[strField(sc.Call, "callRef")] = struct{}{}
			}

			// Pair any remaining non-surviving unpaired `assistant.toolCalls` for this conversation
			// and mark `schedule.delivered = true` on acked `toolScheduling` calls!
			pairedMsgs, deliveredCallChanges, nextCursor, err := buildRecoveryPairedReceiptsLocked(
				st,
				cid,
				conv,
				settledCallsByRef,
				survivingCallRefSet,
				stamp,
			)
			if err != nil {
				return err
			}
			if len(deliveredCallChanges) > 0 {
				phase3Settlements = append(phase3Settlements, deliveredCallChanges...)
			}

			hasPaired := len(pairedMsgs) > 0
			if hasPaired {
				convChanged = true
				recoveredConvSet[cid] = struct{}{}
			}

			// Case 1: Closed or under explicit `subtree-close:<targetId>` barrier.
			if origLC == records.LifecycleClosed || isUnderSubtreeClose {
				if origLC != records.LifecycleClosed {
					conv["lifecycle"] = string(records.LifecycleClosed)
					conv["activeTurnId"] = nil
					delete(conv, "pauseReason")
					delete(conv, "pauseNote")
					conv["stagedEvents"] = []any{}
					if strField(conv, "closedAt") == "" {
						conv["closedAt"] = stamp
					}
					conv["updatedAt"] = stamp
					convChanged = true
					recoveredConvSet[cid] = struct{}{}
					// Preserve origMsgCount in Phase1CloseSeals (never claim paired receipts exist before Phase 2).
					phase1CloseSeals = append(phase1CloseSeals, conversationChange(cloneMap(conv)))
				} else if hasNonEmptyAnySlice(conv["stagedEvents"]) || strField(conv, "activeTurnId") != "" {
					conv["activeTurnId"] = nil
					conv["stagedEvents"] = []any{}
					conv["updatedAt"] = stamp
					convChanged = true
					recoveredConvSet[cid] = struct{}{}
				}

				if hasPaired {
					phase2ReceiptGroups = append(phase2ReceiptGroups, host.PairedReceiptGroup{
						Receipts:             pairedMsgs,
						ConversationTemplate: cloneMap(conv),
					})
					conv["messageCount"] = nextCursor
				}

				// Settle any lingering running turns on this closed conversation.
				for _, tKey := range slices.Sorted(maps.Keys(ws)) {
					tCID, tid, ok := records.ParseTurnKey(tKey)
					if !ok || tCID != cid {
						continue
					}
					rawTurn, ok := ws[tKey].(map[string]any)
					if !ok || rawTurn == nil || strField(rawTurn, "status") != "running" {
						continue
					}
					updTurn := cloneMap(rawTurn)
					updTurn["status"] = "cancelled"
					updTurn["error"] = map[string]any{"code": "conversation-closed"}
					updTurn["finishedAt"] = stamp
					phase3Settlements = append(phase3Settlements, turnChange(cid, tid, updTurn))
					recoveredConvSet[cid] = struct{}{}
				}
				if host.AppendCloseCleanupLocked(ws, cid, stamp, &phase3Settlements) {
					recoveredConvSet[cid] = struct{}{}
				}
				if convChanged {
					phase3Settlements = append(phase3Settlements, conversationChange(conv))
				}
				continue
			}

			// Case 2: Active or paused(implementation-drift) conversation with surviving pending HITL!
			isDriftPaused := origLC == records.LifecyclePaused &&
				records.PauseReason(strField(conv, "pauseReason")) == records.PauseReasonImplementationDrift
			if len(survivingCalls) > 0 && (origLC == records.LifecycleActive || isDriftPaused) {
				if hasPaired {
					phase2ReceiptGroups = append(phase2ReceiptGroups, host.PairedReceiptGroup{
						Receipts:             pairedMsgs,
						ConversationTemplate: cloneMap(conv),
					})
					conv["messageCount"] = nextCursor
				}

				if !compatible {
					// Park into `paused(implementation-drift)` so HITL is preserved safely until host restores surface!
					if !isDriftPaused {
						conv["lifecycle"] = string(records.LifecyclePaused)
						conv["pauseReason"] = string(records.PauseReasonImplementationDrift)
						conv["updatedAt"] = stamp
						convChanged = true
						driftPausedTargets[cid] = string(records.PauseReasonImplementationDrift)
						recoveredConvSet[cid] = struct{}{}
					}
					if activeTurnID != "" {
						liveDelegatorTurns[[2]string{cid, activeTurnID}] = struct{}{}
					}
					if convChanged {
						phase3Settlements = append(phase3Settlements, conversationChange(conv))
					}
					continue
				}

				// Compatible! Restore drift-paused -> active (or keep active) and schedule HITL resumption!
				if isDriftPaused {
					conv["lifecycle"] = string(records.LifecycleActive)
					delete(conv, "pauseReason")
					delete(conv, "pauseNote")
					conv["updatedAt"] = stamp
					convChanged = true
					recoveredConvSet[cid] = struct{}{}
				}
				if convChanged {
					phase3Settlements = append(phase3Settlements, conversationChange(conv))
				}

				turnID := activeTurnID
				reqID := ""
				if turnID != "" {
					if rawTurn, ok := ws[records.TurnKey(cid, turnID)].(map[string]any); ok && rawTurn != nil {
						reqID = strField(rawTurn, "requestId")
					}
					liveDelegatorTurns[[2]string{cid, turnID}] = struct{}{}
				}
				for _, sc := range survivingCalls {
					resumedInteractionIDs = append(resumedInteractionIDs, sc.Interaction.InteractionID)
				}
				launches = append(launches, pendingLaunch{
					cid:       cid,
					turnID:    turnID,
					requestID: reqID,
					pinned:    st.Surface,
					calls:     survivingCalls,
				})
				continue
			}

			// Case 3: Crashed active conversation (no surviving HITL) -> fail running turns!
			if origLC == records.LifecycleActive {
				recoveredConvSet[cid] = struct{}{}

				// Mark running turns failed(interrupted-by-crash).
				for _, tKey := range slices.Sorted(maps.Keys(ws)) {
					tCID, tid, ok := records.ParseTurnKey(tKey)
					if !ok || tCID != cid {
						continue
					}
					rawTurn, ok := ws[tKey].(map[string]any)
					if !ok || rawTurn == nil || strField(rawTurn, "status") != "running" {
						continue
					}
					updTurn := cloneMap(rawTurn)
					updTurn["status"] = "failed"
					updTurn["error"] = map[string]any{
						"code":    "interrupted-by-crash",
						"message": "Turn was interrupted by process crash.",
					}
					updTurn["finishedAt"] = stamp
					phase3Settlements = append(phase3Settlements, turnChange(cid, tid, updTurn))
					failedTargetTurns[[2]string{cid, tid}] = struct{}{}
				}

				// Non-root ephemeral auto-closes WITHOUT touching persistent children!
				if retention == string(definitions.RetentionEphemeral) && cid != rootID {
					conv["lifecycle"] = string(records.LifecycleClosed)
					conv["activeTurnId"] = nil
					delete(conv, "pauseReason")
					delete(conv, "pauseNote")
					conv["stagedEvents"] = []any{}
					conv["closedAt"] = stamp
					conv["updatedAt"] = stamp

					// Preserve origMsgCount in Phase1CloseSeals and ConversationTemplate!
					phase1CloseSeals = append(phase1CloseSeals, conversationChange(cloneMap(conv)))
					recoveryClosedTargets[cid] = struct{}{}
					allClosedOrClosing[cid] = struct{}{}

					if hasPaired {
						phase2ReceiptGroups = append(phase2ReceiptGroups, host.PairedReceiptGroup{
							Receipts:             pairedMsgs,
							ConversationTemplate: cloneMap(conv),
						})
						conv["messageCount"] = nextCursor
					}
					host.AppendCloseCleanupLocked(ws, cid, stamp, &phase3Settlements)
					phase3Settlements = append(phase3Settlements, conversationChange(conv))
					continue
				}

				// Persistent / root returns to `idle` and MUST satisfy `idle => stagedEvents == []`.
				if hasPaired {
					phase2ReceiptGroups = append(phase2ReceiptGroups, host.PairedReceiptGroup{
						Receipts:             pairedMsgs,
						ConversationTemplate: cloneMap(conv),
					})
					conv["messageCount"] = nextCursor
				}
				collaboration.MaterializeStagedEventsIntoChanges(cid, conv, activeTurnID, "", stamp, &phase3Settlements)
				conv["lifecycle"] = string(records.LifecycleIdle)
				conv["activeTurnId"] = nil
				delete(conv, "pauseReason")
				delete(conv, "pauseNote")
				conv["updatedAt"] = stamp
				phase3Settlements = append(phase3Settlements, conversationChange(conv))
				if compatible {
					drainCIDs = append(drainCIDs, cid)
				}
				continue
			}

			// Case 4: Idle conversation with lingering stagedEvents, unpaired receipts, or queued work.
			if origLC == records.LifecycleIdle {
				if hasPaired {
					phase2ReceiptGroups = append(phase2ReceiptGroups, host.PairedReceiptGroup{
						Receipts:             pairedMsgs,
						ConversationTemplate: cloneMap(conv),
					})
					conv["messageCount"] = nextCursor
				}
				if hasNonEmptyAnySlice(conv["stagedEvents"]) {
					collaboration.MaterializeStagedEventsIntoChanges(cid, conv, "", "", stamp, &phase3Settlements)
					conv["updatedAt"] = stamp
					convChanged = true
					recoveredConvSet[cid] = struct{}{}
				}
				if convChanged {
					phase3Settlements = append(phase3Settlements, conversationChange(conv))
				}
				if compatible &&
					(len(collaboration.LoadQueuedPendingDirectives(ws, cid)) > 0 ||
						collaboration.HasAlwaysWakeInbox(ws, cid)) {
					drainCIDs = append(drainCIDs, cid)
				}
				continue
			}

			// Case 5: Paused conversation (not drift-paused with surviving HITL).
			if activeTurnID != "" {
				liveDelegatorTurns[[2]string{cid, activeTurnID}] = struct{}{}
			}
			if hasPaired {
				phase2ReceiptGroups = append(phase2ReceiptGroups, host.PairedReceiptGroup{
					Receipts:             pairedMsgs,
					ConversationTemplate: cloneMap(conv),
				})
				conv["messageCount"] = nextCursor
			}
			if convChanged {
				conv["updatedAt"] = stamp
				phase3Settlements = append(phase3Settlements, conversationChange(conv))
			}
		}

		// Reset displaced foreground conversation if any closed/recovery-closed node held foreground.
		core.MaybeResetForegroundOnCloseLocked(st, allClosedOrClosing, &phase1CloseSeals)

		// Settle all 4 delegation recovery classes in strict precedence order!
		delRecovery := collaboration.RecoverOrphanedDelegationsChanges(ws, collaboration.RecoveryDelegationsInput{
			FailedTargetTurns:  failedTargetTurns,
			ClosedTargets:      recoveryClosedTargets,
			DriftPausedTargets: driftPausedTargets,
			LiveDelegatorTurns: liveDelegatorTurns,
		}, stamp)
		if len(delRecovery.Changes) > 0 {
			phase3Settlements = append(phase3Settlements, delRecovery.Changes...)
		}

		// Mark all lingering durable `subtree-close:<root>` intents completed strictly in FinalOnlyChanges!
		for _, intentRoot := range activeSubtreeRoots {
			existing := lingeringIntents[intentRoot]
			finalOnlyChanges = append(finalOnlyChanges, storage.Change{
				ID: records.SubtreeCloseKey(intentRoot),
				Value: records.SubtreeCloseRecord{
					TargetConversationID: intentRoot,
					Status:               records.SubtreeCloseCompleted,
					StartedAt:            cmp.Or(strField(existing, "startedAt"), stamp),
					CompletedAt:          stamp,
				},
			})
		}

		// Tombstone all lingering durable `subtree-reparent:<targetId>` barriers strictly in FinalOnlyChanges
		// AFTER all BFS descendant updates have been durably committed in <= 512 KiB chunks!
		for _, reparentTarget := range incompleteReparentIDs {
			finalOnlyChanges = append(finalOnlyChanges, storage.Change{
				ID:    records.SubtreeReparentKey(reparentTarget),
				Value: nil,
			})
		}

		// Commit bounded settlement plan (`<= 512 KiB` chunks).
		plan := host.BoundedSettlementPlan{
			Phase1CloseSeals:          phase1CloseSeals,
			Phase2PairedReceiptGroups: phase2ReceiptGroups,
			Phase3Settlements:         phase3Settlements,
			FinalOnlyChanges:          finalOnlyChanges,
			EmitSafePoint:             true,
			PointReason:               records.PointKindQuiescentTurn,
		}
		if !plan.IsEmpty() {
			if _, err := core.CommitBoundedSettlementLocked(st, plan); err != nil {
				return err
			}
		}

		// Sync every existing driver's phase & pending queues from converged workingSet.
		postWS := st.Journal.WorkingSet()
		for _, cid := range convIDs {
			if _, isLive := liveRunning[cid]; isLive {
				continue
			}
			if drv := h.DriverIfExists(cid); drv != nil {
				drv.SyncFromRecordLocked(st, st.GetConversation(cid))
			}
		}

		// Full DependencyWaitGraph resync under SessionCore.mu -> DependencyWaitGraph.mu.
		if wg != nil {
			wg.SyncDelegationEdgesFromState(st)
		}

		// Reserve active driver slots & monotonic generations strictly AFTER settlement commits!
		reservedLaunches := launches[:0]
		for _, l := range launches {
			drv := h.DriverFor(l.cid)
			if drv == nil {
				continue
			}
			if gen, ok := drv.ReserveRunLocked(st); ok {
				l.drv = drv
				l.gen = gen
				reservedLaunches = append(reservedLaunches, l)
			}
		}
		launches = reservedLaunches

		// Count remaining pending interactions across session.
		pendingCount := 0
		for key, raw := range postWS {
			if !strings.HasPrefix(key, records.InteractionPrefix) {
				continue
			}
			if obj, ok := raw.(map[string]any); ok && obj != nil &&
				strField(obj, "status") == string(records.InteractionStatusPending) {
				pendingCount++
			}
		}

		result = RecoverResult{
			RecoveredConversations: sortStringsDedup(slices.Collect(maps.Keys(recoveredConvSet))),
			SettledCalls:           settledCallsCount,
			ExpiredInteractions:    sortStringsDedup(expiredInteractionIDs),
			ResumedInteractions:    sortStringsDedup(resumedInteractionIDs),
			PendingInteractions:    pendingCount,
			SettledAttempts:        settledAttemptsCount,
			Compatible:             compatible,
		}
		return nil
	})
	if err != nil {
		return RecoverResult{}, err
	}

	// ==================== Post-Commit Unlocked Actions ====================
	if wg != nil {
		wg.Notify()
	}
	core.NotifyStateChange()

	// Re-arm bounded expiration timers for all surviving pending interactions!
	if interactions != nil {
		_ = interactions.ArmPendingTimers(ctx)
	}

	// Launch recovered drivers for surviving pending HITL calls.
	for _, l := range launches {
		if l.drv != nil {
			l.drv.launchRecoveredHitlTurn(l.gen, l.turnID, l.requestID, l.pinned, l.calls)
		}
	}

	// Drain idle conversations with queued followUps / delegations / always-wake inbox when compatible.
	if compatibleAfter {
		for _, cid := range sortStringsDedup(drainCIDs) {
			h.SchedulePostTurnDrain(cid)
		}
	}

	h.OnIdleChange()
	return result, nil
}

// ==================== Recovery Classification Helpers ====================

func classifyCrashedRunningCall(
	snap *surface.HostSurfaceSnapshot,
	callObj map[string]any,
	stamp string,
) map[string]any {
	name := strField(callObj, "name")
	dispatchStarted := boolField(callObj, "dispatchStarted")
	replaySafe := tools.IsPersistedCallReplaySafe(callObj, snap)

	var (
		status          CallStatus
		code            string
		msg             string
		effectUncertain bool
	)
	switch {
	case !dispatchStarted:
		status = CallStatusNotExecuted
		code = "not-executed"
		msg = fmt.Sprintf("Tool %q did not start before process crash.", name)
	case replaySafe:
		status = CallStatusFailed
		code = "interrupted-by-crash"
		msg = fmt.Sprintf("Tool %q was interrupted by process crash.", name)
	default:
		status = CallStatusFailed
		code = "interrupted-unknown"
		msg = fmt.Sprintf("Tool %q was interrupted by process crash after dispatch started; external effect is uncertain.", name)
		effectUncertain = true
	}

	receipt := tools.ErrorContent(code, msg, nil)
	upd := cloneMap(callObj)
	upd["status"] = string(status)
	upd["receiptContent"] = receipt
	upd["receiptIsError"] = true
	upd["finishedAt"] = stamp
	errObj := map[string]any{
		"code":    code,
		"message": msg,
	}
	if effectUncertain {
		upd["effectUncertain"] = true
		errObj["effectUncertain"] = true
	}
	upd["error"] = errObj
	return upd
}

func settleCallForSettledInteraction(
	callObj map[string]any,
	inter records.InteractionRecord,
	stamp string,
) map[string]any {
	upd := cloneMap(callObj)
	upd["finishedAt"] = stamp

	if inter.Kind == records.InteractionKindAskUser {
		formatted, fErr := interaction.FormatAskUserOutcome(&inter, inter.TimeoutBehavior)
		if formatted.IsError {
			upd["status"] = string(CallStatusFailed)
			if len(formatted.ErrorObj) > 0 {
				upd["error"] = cloneMap(formatted.ErrorObj)
			} else {
				code := "ask-user-timed-out"
				if se, ok := errors.AsServiceError(fErr); ok && se.Code != "" {
					code = se.Code
				}
				upd["error"] = map[string]any{"code": code}
			}
		} else {
			upd["status"] = string(CallStatusSucceeded)
			if formatted.Value != nil {
				upd["evidence"] = map[string]any{"value": util.DeepCloneJSON(formatted.Value)}
			}
		}
		upd["receiptContent"] = formatted.Content
		upd["receiptIsError"] = formatted.IsError
		return upd
	}

	// tool_approval expired or cancelled during recovery.
	appOut, appErr := interaction.FormatApprovalOutcome(&inter)
	errObj := cloneMap(appOut.ErrorObj)
	if len(errObj) == 0 {
		code := "approval-denied"
		if se, ok := errors.AsServiceError(appErr); ok && se.Code != "" {
			code = se.Code
		}
		errObj = map[string]any{"code": code}
	}
	upd["status"] = string(CallStatusNotExecuted)
	upd["receiptContent"] = appOut.Content
	upd["receiptIsError"] = true
	upd["error"] = errObj
	return upd
}

func buildRecoveryPairedReceiptsLocked(
	st *host.SessionState,
	cid string,
	conv map[string]any,
	settledCallsByRef map[string]map[string]any,
	skipCallRefs map[string]struct{},
	stamp string,
) ([]storage.Change, []storage.Change, uint64, error) {
	cursor, _ := u64Field(conv, "messageCount")
	unpaired := st.Journal.UnpairedAssistantMsgIndices(cid)
	if len(unpaired) == 0 {
		return nil, nil, cursor, nil
	}

	pairedRefs := make(map[string]struct{})
	for _, slot := range st.Journal.ActiveConversationMessagesMeta(cid) {
		if slot.Meta.Role == "tool" {
			if ref := cmp.Or(slot.Meta.CallRef, slot.Meta.CallID); ref != "" {
				pairedRefs[ref] = struct{}{}
			}
		}
	}

	var receipts []storage.Change
	var deliveredCallChanges []storage.Change
	for _, pair := range unpaired {
		msg, err := st.Journal.ReadMessageAtSeq(cid, pair[0], pair[1])
		if err != nil {
			return nil, nil, cursor, err
		}
		if msg == nil || strField(msg, "role") != "assistant" {
			continue
		}
		msgTurnID := strField(msg, "turnId")
		msgReqID := strField(msg, "requestId")
		for _, tc := range sliceOfMaps(msg["toolCalls"]) {
			callRef := cmp.Or(strField(tc, "callRef"), strField(tc, "id"))
			callID := cmp.Or(strField(tc, "id"), callRef)
			name := strField(tc, "name")
			if callRef == "" {
				continue
			}
			if _, paired := pairedRefs[callRef]; paired {
				continue
			}
			if _, skip := skipCallRefs[callRef]; skip {
				continue
			}
			pairedRefs[callRef] = struct{}{}

			callObj := settledCallsByRef[callRef]
			if callObj == nil {
				if rawCall, err := st.Journal.GetRecord(records.CallKey(callRef)); err == nil {
					callObj, _ = rawCall.(map[string]any)
				}
			}

			var receiptContent string
			var isErr bool
			var parts any
			if callObj != nil && strField(callObj, "status") != "running" {
				receiptContent = strField(callObj, "receiptContent")
				if receiptContent == "" {
					receiptContent = tools.ErrorContent("interrupted-by-crash", "Recovered terminal call.", nil)
				}
				if b, ok := callObj["receiptIsError"].(bool); ok {
					isErr = b
				} else {
					cs := strField(callObj, "status")
					isErr = cs == "failed" || cs == "not-executed"
				}
				if !isErr {
					if rp, exists := callObj["receiptParts"]; exists && rp != nil {
						parts = util.DeepCloneJSON(rp)
					}
				}
			} else {
				receiptContent = tools.ErrorContent("interrupted-by-crash", "Tool call interrupted by process crash.", nil)
				isErr = true
			}

			// Mark `schedule.delivered = true` on acked `toolScheduling` calls when recovery pairs
			// their terminal receipt so the next BoundaryCommit never emits duplicate `tool_scheduling_results`.
			if callObj != nil {
				if sched, ok := callObj["schedule"].(map[string]any); ok && sched != nil {
					ack := strField(sched, "ack")
					if (ack == "running" || ack == "queued") && !boolField(sched, "delivered") {
						updCall := cloneMap(callObj)
						if us, ok := updCall["schedule"].(map[string]any); ok {
							us["delivered"] = true
						}
						settledCallsByRef[callRef] = updCall
						deliveredCallChanges = append(deliveredCallChanges, tools.CallChange(updCall))
					}
				}
			}

			mrec := map[string]any{
				"index":     cursor,
				"role":      "tool",
				"content":   receiptContent,
				"callRef":   callRef,
				"callId":    callID,
				"name":      name,
				"isError":   isErr,
				"turnId":    msgTurnID,
				"requestId": msgReqID,
				"createdAt": stamp,
			}
			if parts != nil {
				mrec["parts"] = parts
			}
			receipts = append(receipts, messageChange(cid, mrec))
			cursor++
		}
	}

	return receipts, deliveredCallChanges, cursor, nil
}

func hasNonEmptyAnySlice(v any) bool {
	if v == nil {
		return false
	}
	switch s := v.(type) {
	case []any:
		return len(s) > 0
	case []records.RuntimeEventRecord:
		return len(s) > 0
	case []map[string]any:
		return len(s) > 0
	default:
		return false
	}
}
