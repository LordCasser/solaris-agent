package collaboration

import (
	"cmp"
	"context"
	"slices"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// TerminateArgs holds strictly validated arguments for the built-in `conversation_terminate` tool.
type TerminateArgs struct {
	TargetID string
}

// TerminateResult is the canonical structured JSON result returned by `conversation_terminate`
// and `handle.Terminate()`. `AlreadyClosed` is true iff `ClosedSubtreeCount == 0`.
type TerminateResult struct {
	ConversationID     string `json:"conversationId"`
	Lifecycle          string `json:"lifecycle"` // "closed"
	ClosedAt           string `json:"closedAt"`
	ClosedSubtreeCount int    `json:"closedSubtreeCount"`
	AlreadyClosed      bool   `json:"alreadyClosed"`
}

// TerminateOptions configures optional behavior for ExecuteTerminate.
type TerminateOptions struct {
	SkipCompatibleCheck bool
	// BuildExtraChanges optionally attaches extra atomic changes to the final batch
	// given the root conversation's closed record map.
	BuildExtraChanges func(rootClosed map[string]any) []storage.Change
}

// ParseTerminateArgs delegates strictly to `tools.ParseTerminateArguments`:
//   - `additionalProperties: false` (ONLY `targetId`);
//   - non-empty string (`minLength: 1`), NEVER calling `.TrimSpace()`.
func ParseTerminateArgs(raw any) (TerminateArgs, error) {
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return TerminateArgs{}, errors.NewService("invalid-arguments", 400, "", nil)
	}
	targetID, err := tools.ParseTerminateArguments(obj)
	if err != nil {
		return TerminateArgs{}, err
	}
	return TerminateArgs{TargetID: targetID}, nil
}

// ExecuteTerminate executes the convergent, race-free, crash-recoverable subtree termination kernel:
//   - Atomically checks existence (`404 conversation-not-found`), optional strict descendant
//     ownership (`403 not-descendant`), and root protection (`409 cannot-close-root`);
//   - Registers every discovered subtree node (penetrating closed intermediates) into
//     `core.EnterCloseBarrierLocked` with an idempotent deferred release;
//   - Quiesces live drivers and in-flight compactions across ALL nodes in `allSubtreeIDs` strictly
//     outside `SessionCore.mu` BEFORE evaluating `alreadyClosed` fast-return;
//   - Settles newly closed nodes plus any lingering durable `subtree-close:*` intents using
//     `core.CommitBoundedSettlementLocked` (single atomic batch when `<= 512 KiB`, or recoverable
//     chunked batches with `subtree-close:<targetId>` intent + Batch-1 root close seal + displaced
//     foreground reset + paired receipts + OTP `DOWN` delegation settlement);
//   - Removes settled and closing-owned outbound delegation mirror edges from `wg`, stops
//     background tasks strictly outside `SessionCore.mu`, and notifies waiters.
func ExecuteTerminate(
	ctx context.Context,
	core *host.SessionCore,
	wg *DependencyWaitGraph,
	hostHooks *CollaborationHost,
	targetID string,
	requiredAncestor string,
	opts TerminateOptions,
) (TerminateResult, error) {
	if core == nil {
		return TerminateResult{}, errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	acquiredBarriers := make(map[string]struct{})
	var barrierReleases []func()
	defer func() {
		for _, rel := range barrierReleases {
			rel()
		}
		core.NotifyStateChange()
	}()

	var finalAllSubtreeIDs []string

	for {
		var (
			quiesceDriverIDs []string
			quiesceCompIDs   []string
			done             bool
			result           TerminateResult
		)

		err := core.WithState(ctx, func(st *host.SessionState) error {
			if !opts.SkipCompatibleCheck {
				if err := core.EnsureCompatibleLocked(st); err != nil {
					return err
				}
			}
			ws := st.Journal.WorkingSet()

			target := st.GetConversation(targetID)
			if target == nil {
				return errors.NewService("conversation-not-found", 404, "", map[string]any{
					"conversationId": targetID,
				})
			}
			if requiredAncestor != "" && !IsDescendantInRecords(ws, requiredAncestor, targetID) {
				return errors.NewService("not-descendant", 403, "", map[string]any{
					"callerId": requiredAncestor,
					"targetId": targetID,
				})
			}
			if targetID == core.RootConversationIDLocked(st) {
				return errors.NewService("cannot-close-root", 409, "", map[string]any{
					"conversationId": targetID,
				})
			}

			// Discover full subtree penetrating already-closed intermediates.
			allSubtreeIDs := SubtreeIDsInRecords(ws, targetID, true)
			finalAllSubtreeIDs = allSubtreeIDs

			// Atomically acquire in-memory close barrier for any newly discovered subtree nodes.
			var newBarrierIDs []string
			for _, cid := range allSubtreeIDs {
				if _, held := acquiredBarriers[cid]; !held {
					acquiredBarriers[cid] = struct{}{}
					newBarrierIDs = append(newBarrierIDs, cid)
				}
			}
			if len(newBarrierIDs) > 0 {
				rel := core.EnterCloseBarrierLocked(st, newBarrierIDs)
				barrierReleases = append(barrierReleases, rel)
			}

			// Quiesce ALL busy drivers and compactions in allSubtreeIDs BEFORE checking alreadyClosed!
			for _, cid := range allSubtreeIDs {
				if hostHooks.isDriverRunningLocked(st, cid) {
					quiesceDriverIDs = append(quiesceDriverIDs, cid)
				}
				if hostHooks.isCompactionRunningLocked(st, cid) {
					quiesceCompIDs = append(quiesceCompIDs, cid)
				}
			}
			if len(quiesceDriverIDs) > 0 || len(quiesceCompIDs) > 0 {
				return nil
			}

			allSubtreeSet := make(map[string]struct{}, len(allSubtreeIDs))
			for _, cid := range allSubtreeIDs {
				allSubtreeSet[cid] = struct{}{}
			}

			// Collect any active durable `subtree-close:*` intents intersecting allSubtreeSet.
			lingeringIntents := make(map[string]map[string]any)
			for _, intentRoot := range records.ActiveSubtreeCloseRoots(ws) {
				if _, inSub := allSubtreeSet[intentRoot]; !inSub {
					continue
				}
				if raw, ok := ws[records.SubtreeCloseKey(intentRoot)].(map[string]any); ok && raw != nil {
					lingeringIntents[intentRoot] = cloneMap(raw)
				}
			}

			newlyClosedIDs := make([]string, 0, len(allSubtreeIDs))
			for _, cid := range allSubtreeIDs {
				if c := st.GetConversation(cid); c != nil && strField(c, "lifecycle") != string(records.LifecycleClosed) {
					newlyClosedIDs = append(newlyClosedIDs, cid)
				}
			}
			needsFGReset := core.NeedsForegroundResetOnCloseLocked(st, allSubtreeSet)

			// Idempotent fast-return when subtree is already fully closed & clean.
			if len(newlyClosedIDs) == 0 && len(lingeringIntents) == 0 && !needsFGReset && opts.BuildExtraChanges == nil {
				done = true
				result = TerminateResult{
					ConversationID:     targetID,
					Lifecycle:          string(records.LifecycleClosed),
					ClosedAt:           cmp.Or(strField(target, "closedAt"), util.NowISO()),
					ClosedSubtreeCount: 0,
					AlreadyClosed:      true,
				}
				return nil
			}

			// Build settlement set = newlyClosedIDs ∪ subtrees under lingering intents.
			settlementSet := make(map[string]struct{}, len(newlyClosedIDs))
			for _, cid := range newlyClosedIDs {
				settlementSet[cid] = struct{}{}
			}
			if len(lingeringIntents) > 0 {
				for _, cid := range allSubtreeIDs {
					if _, exists := settlementSet[cid]; exists {
						continue
					}
					for intentRoot := range lingeringIntents {
						if cid == intentRoot || IsDescendantInRecords(ws, intentRoot, cid) {
							settlementSet[cid] = struct{}{}
							break
						}
					}
				}
			}
			settlementIDs := make([]string, 0, len(settlementSet))
			for _, cid := range allSubtreeIDs {
				if _, ok := settlementSet[cid]; ok {
					settlementIDs = append(settlementIDs, cid)
				}
			}

			stamp := util.NowISO()
			alreadySettledRefs := make(map[string]struct{})
			var (
				plan                  host.BoundedSettlementPlan
				allRemoveRefs         []string
				hasBusinessSettlement bool
				rootClosed            map[string]any
			)

			// Phase 1: Batch-1 close seals (target root first + displaced foreground reset + descendants).
			contribs := make([]*convStopContribution, 0, len(settlementIDs))
			for _, tid := range settlementIDs {
				c, err := collectConversationStopSettlementLocked(core, st, hostHooks, tid, true, true, alreadySettledRefs, stamp)
				if err != nil {
					return err
				}
				if c == nil {
					continue
				}
				contribs = append(contribs, c)
				if c.hasBusinessSettlement {
					hasBusinessSettlement = true
				}
				allRemoveRefs = append(allRemoveRefs, c.settledDelegationRefs...)
				allRemoveRefs = append(allRemoveRefs, c.outboundOpenRefs...)
				if tid == targetID && c.finalConv != nil {
					rootClosed = c.finalConv
				}
			}

			// Put target root seal FIRST in Phase1CloseSeals, immediately followed by foreground reset,
			// then descendant seals (Invariant 1 of BoundedSettlementPlan).
			for _, c := range contribs {
				if c.cid == targetID && c.initialSealConv != nil {
					plan.Phase1CloseSeals = append(plan.Phase1CloseSeals, storage.Change{
						ID:    records.ConversationKey(c.cid),
						Value: c.initialSealConv,
					})
					break
				}
			}
			core.MaybeResetForegroundOnCloseLocked(st, allSubtreeSet, &plan.Phase1CloseSeals)
			for _, c := range contribs {
				if c.cid != targetID && c.initialSealConv != nil {
					plan.Phase1CloseSeals = append(plan.Phase1CloseSeals, storage.Change{
						ID:    records.ConversationKey(c.cid),
						Value: c.initialSealConv,
					})
				}
			}

			// Phase 2 & Phase 3: paired tool receipts + per-node settlements + final conversation records.
			for _, c := range contribs {
				if c.pairedReceiptGroup != nil {
					plan.Phase2PairedReceiptGroups = append(plan.Phase2PairedReceiptGroups, *c.pairedReceiptGroup)
				}
				plan.Phase3Settlements = append(plan.Phase3Settlements, c.phase3Changes...)
				if c.convMutated && c.finalConv != nil {
					plan.Phase3Settlements = append(plan.Phase3Settlements, storage.Change{
						ID:    records.ConversationKey(c.cid),
						Value: c.finalConv,
					})
				}
			}

			// OTP `DOWN`: settle all remaining open delegations targeting settlementSet as `closed`
			// without clobbering any ref already settled in alreadySettledRefs.
			downBatch := SettleClosedSubtreeDelegationsChanges(ws, settlementSet, alreadySettledRefs, stamp)
			if len(downBatch.Changes) > 0 {
				plan.Phase3Settlements = append(plan.Phase3Settlements, downBatch.Changes...)
				allRemoveRefs = append(allRemoveRefs, downBatch.SettledCallRefs...)
				hasBusinessSettlement = true
			}

			// Final-only changes: complete lingering `subtree-close:*` intents + optional BuildExtraChanges.
			lingeringKeys := make([]string, 0, len(lingeringIntents))
			for k := range lingeringIntents {
				lingeringKeys = append(lingeringKeys, k)
			}
			slices.Sort(lingeringKeys)
			for _, lid := range lingeringKeys {
				existing := lingeringIntents[lid]
				plan.FinalOnlyChanges = append(plan.FinalOnlyChanges, storage.Change{
					ID: records.SubtreeCloseKey(lid),
					Value: records.SubtreeCloseRecord{
						TargetConversationID: lid,
						Status:               records.SubtreeCloseCompleted,
						StartedAt:            cmp.Or(strField(existing, "startedAt"), stamp),
						CompletedAt:          stamp,
					},
				})
			}

			if rootClosed == nil {
				rootClosed = cloneMap(target)
			}
			if opts.BuildExtraChanges != nil {
				if extras := opts.BuildExtraChanges(cloneMap(rootClosed)); len(extras) > 0 {
					plan.FinalOnlyChanges = append(plan.FinalOnlyChanges, extras...)
				}
			}

			// Durable chunked barrier intent if payload exceeds 512 KiB.
			intentStartedAt := stamp
			if existingTargetIntent, ok := lingeringIntents[targetID]; ok {
				intentStartedAt = cmp.Or(strField(existingTargetIntent, "startedAt"), stamp)
			}
			plan.ChunkedSubtreeCloseIntent = &host.SubtreeCloseIntent{
				TargetConversationID: targetID,
				StartedAt:            intentStartedAt,
			}
			plan.EmitSafePoint = hasBusinessSettlement || len(lingeringIntents) > 0

			if !plan.IsEmpty() {
				if _, err := core.CommitBoundedSettlementLocked(st, plan); err != nil {
					return err
				}
			}

			if hostHooks != nil && hostHooks.ClearDriverQueuesLocked != nil {
				for _, tid := range settlementIDs {
					hostHooks.ClearDriverQueuesLocked(tid)
				}
			}
			if wg != nil && len(allRemoveRefs) > 0 {
				wg.RemoveDelegationEdges(allRemoveRefs)
			}

			done = true
			result = TerminateResult{
				ConversationID:     targetID,
				Lifecycle:          string(records.LifecycleClosed),
				ClosedAt:           cmp.Or(strField(rootClosed, "closedAt"), stamp),
				ClosedSubtreeCount: len(newlyClosedIDs),
				AlreadyClosed:      len(newlyClosedIDs) == 0,
			}
			return nil
		})
		if err != nil {
			return TerminateResult{}, err
		}

		if !done {
			// Quiesce busy drivers and compactions strictly OUTSIDE SessionCore.mu and re-check!
			for _, cid := range quiesceDriverIDs {
				if hostHooks != nil && hostHooks.AbortDriver != nil {
					if err := hostHooks.AbortDriver(ctx, cid); err != nil {
						return TerminateResult{}, err
					}
				}
			}
			for _, cid := range quiesceCompIDs {
				if hostHooks != nil && hostHooks.CancelCompaction != nil {
					if err := hostHooks.CancelCompaction(ctx, cid); err != nil {
						return TerminateResult{}, err
					}
				}
			}
			continue
		}

		// Unlocked post-commit notifications & background task teardown.
		if wg != nil {
			wg.Notify()
		}
		stopBackgroundTasksUnlocked(ctx, core, hostHooks, finalAllSubtreeIDs)
		return result, nil
	}
}
