package execution

import (
	"cmp"
	"context"
	stderrors "errors"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	rtcontext "github.com/LordCasser/solaris-agent/go/v2/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/interaction"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// PausedUnpairedHitlPlan holds the atomic journal mutations and surviving HITL calls produced
// by PreparePausedUnpairedHitlForResumeLocked when resuming a paused conversation.
type PausedUnpairedHitlPlan struct {
	Changes        []storage.Change
	NextMsgCount   uint64
	SurvivingCalls []RecoveredPendingCall
}

// CollectUnpairedHitlCallsForConversation scans ONLY the unpaired assistant toolCalls for cid
// (via Journal.UnpairedAssistantMsgIndices — zero full-history pread) and pairs running calls
// that carry an `interactionId` with their durable `interaction:<id>` record.
func CollectUnpairedHitlCallsForConversation(
	st *host.SessionState,
	cid string,
) ([]RecoveredPendingCall, error) {
	if st == nil || st.Journal == nil || cid == "" {
		return nil, nil
	}
	unpaired := st.Journal.UnpairedAssistantMsgIndices(cid)
	if len(unpaired) == 0 {
		return nil, nil
	}

	pairedRefs := make(map[string]struct{})
	for _, slot := range st.Journal.ActiveConversationMessagesMeta(cid) {
		if slot.Meta.Role == "tool" {
			if ref := cmp.Or(slot.Meta.CallRef, slot.Meta.CallID); ref != "" {
				pairedRefs[ref] = struct{}{}
			}
		}
	}

	ws := st.Journal.WorkingSet()
	var out []RecoveredPendingCall
	seenRefs := make(map[string]struct{})

	for _, pair := range unpaired {
		msg, err := st.Journal.ReadMessageAtSeq(cid, pair[0], pair[1])
		if err != nil {
			return nil, err
		}
		if msg == nil || strField(msg, "role") != "assistant" {
			continue
		}
		for _, tc := range sliceOfMaps(msg["toolCalls"]) {
			callRef := cmp.Or(strField(tc, "callRef"), strField(tc, "id"))
			callID := cmp.Or(strField(tc, "id"), callRef)
			if callRef == "" {
				continue
			}
			if _, paired := pairedRefs[callRef]; paired {
				continue
			}
			if _, dup := seenRefs[callRef]; dup {
				continue
			}
			seenRefs[callRef] = struct{}{}

			rawCall, err := st.Journal.GetRecord(records.CallKey(callRef))
			if err != nil {
				return nil, err
			}
			callObj, ok := rawCall.(map[string]any)
			if !ok || callObj == nil || strField(callObj, "status") != "running" {
				continue
			}
			iid := strField(callObj, "interactionId")
			if iid == "" {
				continue
			}
			interRec, ok, err := loadInteractionRecordLocked(st, ws, iid)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
			out = append(out, RecoveredPendingCall{
				Call:        cloneMap(callObj),
				CallID:      callID,
				Interaction: interRec,
			})
		}
	}
	return out, nil
}

// loadInteractionRecordLocked looks up `interaction:<iid>` from workingSet first, falling back
// to `st.Journal.GetRecord` because `records.ShouldKeepInWorkingSet` evicts settled interactions
// as soon as `status != "pending"`.
func loadInteractionRecordLocked(
	st *host.SessionState,
	ws map[string]any,
	iid string,
) (records.InteractionRecord, bool, error) {
	if iid == "" {
		return records.InteractionRecord{}, false, nil
	}
	key := records.InteractionKey(iid)
	if ws != nil {
		if rawInter, ok := ws[key].(map[string]any); ok && rawInter != nil {
			rec, ok := parseInteractionMap(iid, rawInter)
			return rec, ok, nil
		}
	}
	if st == nil || st.Journal == nil {
		return records.InteractionRecord{}, false, nil
	}
	loaded, err := st.Journal.GetRecord(key)
	if err != nil {
		return records.InteractionRecord{}, false, err
	}
	rawInter, ok := loaded.(map[string]any)
	if !ok || rawInter == nil {
		return records.InteractionRecord{}, false, nil
	}
	rec, ok := parseInteractionMap(iid, rawInter)
	return rec, ok, nil
}

// PreparePausedUnpairedHitlForResumeLocked prepares any unpaired HITL calls attached to a
// paused conversation being resumed:
//   - When `cancelRunningTools == true`: preserves already-resolved (`status == "resolved"`)
//     `ask_user` interactions and delivers their accepted answers; cancels still-pending
//     interactions and unexecuted `tool_approval` dispatches immediately with `cancelled` receipts.
//   - Offline-expired interactions: transitions to `expired` and formats `ask_user` / `tool_approval`
//     timeout receipt immediately.
//   - Already-cancelled or denied/rejected interactions: pairs error receipt immediately.
//   - Already-resolved `ask_user`: pairs formatted answer receipt immediately.
//   - Surviving `pending` interactions or `resolved(approved)` `tool_approval` calls: returned
//     in `SurvivingCalls` so `ResumeDriverRecoveredPendingInteractions` waits/executes them
//     with full Point 3 pre-dispatch recheck and ToolWatchdog!
func PreparePausedUnpairedHitlForResumeLocked(
	st *host.SessionState,
	cid string,
	cancelRunningTools bool,
	stamp string,
) (PausedUnpairedHitlPlan, error) {
	if st == nil || st.Journal == nil {
		return PausedUnpairedHitlPlan{}, nil
	}
	conv := st.GetConversation(cid)
	if conv == nil {
		return PausedUnpairedHitlPlan{}, nil
	}
	cursor, _ := u64Field(conv, "messageCount")
	plan := PausedUnpairedHitlPlan{NextMsgCount: cursor}

	items, err := CollectUnpairedHitlCallsForConversation(st, cid)
	if err != nil || len(items) == 0 {
		return plan, err
	}
	if stamp == "" {
		stamp = util.NowISO()
	}

	appendPairedReceipt := func(item RecoveredPendingCall, status CallStatus, content string, isErr bool, errCode string, evVal any) {
		callRef := strField(item.Call, "callRef")
		updCall := cloneMap(item.Call)
		updCall["status"] = string(status)
		updCall["receiptContent"] = content
		updCall["receiptIsError"] = isErr
		updCall["finishedAt"] = stamp
		if isErr && errCode != "" {
			updCall["error"] = map[string]any{"code": errCode}
		}
		if evVal != nil {
			updCall["evidence"] = map[string]any{"value": util.DeepCloneJSON(evVal)}
		}
		if sched, ok := updCall["schedule"].(map[string]any); ok && sched != nil {
			ack := strField(sched, "ack")
			if ack == "running" || ack == "queued" {
				sched["delivered"] = true
			}
		}
		plan.Changes = append(plan.Changes, tools.CallChange(updCall))

		mrec := map[string]any{
			"index":     plan.NextMsgCount,
			"role":      "tool",
			"content":   content,
			"callRef":   callRef,
			"callId":    item.CallID,
			"name":      strField(item.Call, "name"),
			"isError":   isErr,
			"turnId":    strField(item.Call, "turnId"),
			"requestId": strField(item.Call, "requestId"),
			"createdAt": stamp,
		}
		plan.Changes = append(plan.Changes, messageChange(cid, mrec))
		plan.NextMsgCount++
	}

	for _, item := range items {
		inter := item.Interaction
		if cancelRunningTools {
			// Preserve already-resolved `ask_user` answers even when cancelling running tools.
			if inter.Kind == records.InteractionKindAskUser && inter.Status == records.InteractionStatusResolved {
				formatted, fErr := interaction.FormatAskUserOutcome(&inter, inter.TimeoutBehavior)
				status := CallStatusSucceeded
				errCode := ""
				if formatted.IsError {
					status = CallStatusFailed
					errCode = strField(formatted.ErrorObj, "code")
					if errCode == "" {
						if se, ok := errors.AsServiceError(fErr); ok && se.Code != "" {
							errCode = se.Code
						} else {
							errCode = "ask-user-timed-out"
						}
					}
				}
				appendPairedReceipt(item, status, formatted.Content, formatted.IsError, errCode, formatted.Value)
				continue
			}
			if inter.Status == records.InteractionStatusPending {
				updInter := inter
				updInter.Status = records.InteractionStatusCancelled
				updInter.CancelReason = "cancelled"
				updInter.SettledAt = stamp
				plan.Changes = append(plan.Changes, interactionChange(updInter))
			}
			msg := fmt.Sprintf("Tool %q cancelled on resume.", strField(item.Call, "name"))
			bounded := tools.BoundedErrorReceiptAndRecord("cancelled", msg, nil, 0)
			appendPairedReceipt(item, CallStatusNotExecuted, bounded.Content, true, "cancelled", nil)
			continue
		}

		// Check offline expiry on pending interaction.
		if inter.Status == records.InteractionStatusPending && util.Expired(inter.ExpiresAt) {
			inter.Status = records.InteractionStatusExpired
			inter.SettledAt = stamp
			plan.Changes = append(plan.Changes, interactionChange(inter))
		}

		switch inter.Kind {
		case records.InteractionKindAskUser:
			if inter.Status == records.InteractionStatusPending {
				plan.SurvivingCalls = append(plan.SurvivingCalls, item)
				continue
			}
			formatted, fErr := interaction.FormatAskUserOutcome(&inter, inter.TimeoutBehavior)
			status := CallStatusSucceeded
			errCode := ""
			if formatted.IsError {
				status = CallStatusFailed
				errCode = strField(formatted.ErrorObj, "code")
				if errCode == "" {
					if se, ok := errors.AsServiceError(fErr); ok && se.Code != "" {
						errCode = se.Code
					} else {
						errCode = "ask-user-timed-out"
					}
				}
			}
			appendPairedReceipt(item, status, formatted.Content, formatted.IsError, errCode, formatted.Value)

		case records.InteractionKindToolApproval:
			if inter.Status == records.InteractionStatusPending {
				plan.SurvivingCalls = append(plan.SurvivingCalls, item)
				continue
			}
			appOut, appErr := interaction.FormatApprovalOutcome(&inter)
			if appOut.Approved {
				// Approved while paused -> hand to ResumeDriverRecoveredPendingInteractions for Point 3 recheck + execution!
				item.Interaction = inter
				plan.SurvivingCalls = append(plan.SurvivingCalls, item)
				continue
			}
			code := strField(appOut.ErrorObj, "code")
			if code == "" {
				if se, ok := errors.AsServiceError(appErr); ok && se.Code != "" {
					code = se.Code
				} else {
					code = "approval-denied"
				}
			}
			appendPairedReceipt(item, CallStatusNotExecuted, appOut.Content, true, code, nil)
		}
	}

	return plan, nil
}

// ResumeDriverRecoveredPendingInteractions concurrently awaits surviving pending HITL interactions
// recovered from a crash or paused resume (eliminating head-of-line blocking with proper HITL
// refcount freezing), runs Point 3 atomic `CheckToolDispatchAllowedLocked` before setting
// `dispatchStarted: true` + `InFlightTools.Register` for approved tools, executes approved tools
// with `batchAbortCh`, `ToolWatchdog`, `StoreEvidence`, and `ProjectToolResult` (budgeted by real
// batch size `len(recovered)`), and pairs all receipts via `core.PairUnpairedCallsLocked`.
func ResumeDriverRecoveredPendingInteractions(
	ctx context.Context,
	d *ConversationTurnDriver,
	turnID string,
	requestID string,
	recovered []RecoveredPendingCall,
) (bool, error) {
	if len(recovered) == 0 {
		return true, nil
	}

	exitSuspend := d.enterSuspendPhase()
	defer exitSuspend()

	interactions := d.host.Interactions()
	if interactions == nil {
		return false, errors.NewService("session-closed", 503, "", nil)
	}

	// Snapshot immutable session artifactsDir once so CAS prepared hydration runs strictly outside SessionCore.mu.
	stRaw, unlockRaw := d.core.LockStateRaw()
	sessionArtifactsDir := stRaw.ArtifactsDir
	unlockRaw()

	// Share ONE batchAbortCh wired to `activeBatchAbort` so `interrupt(cancelRunningTools: true)`
	// cancels pending tool_approval waits AND running recovered approved tools immediately.
	batchAbortCh := make(chan struct{})
	abortBatch := sync.OnceFunc(func() { close(batchAbortCh) })
	d.setActiveBatchAbort(abortBatch)
	defer d.clearActiveBatchAbort()
	if d.hasCancelRunningToolsInterrupt() {
		abortBatch()
	}

	// Acquire HITL wait freeze refcounts synchronously for ALL pending interactions BEFORE
	// launching worker goroutines so turnDurationMs remains frozen until all pending waits settle.
	guards := make([]*HitlWaitGuard, len(recovered))
	for i, item := range recovered {
		if item.Interaction.Status == records.InteractionStatusPending {
			guards[i] = d.quotaTracker.EnterHitlWait()
		}
	}

	batchSize := max(1, len(recovered))

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
	}

	for idx, item := range recovered {
		guard := guards[idx]
		wg.Add(1)
		go func(item RecoveredPendingCall, hitlGuard *HitlWaitGuard) {
			defer wg.Done()
			defer func() {
				if hitlGuard != nil {
					hitlGuard.Release()
				}
			}()

			if d.isCancelled() || ctx.Err() != nil {
				return
			}

			callRef := strField(item.Call, "callRef")
			toolName := strField(item.Call, "name")
			inter := item.Interaction

			// Wait if still pending (releasing hitlGuard immediately upon settlement).
			// `ask_user` cancels on steer / interrupt; `tool_approval` cancels ONLY on turn cancel
			// or `interrupt(cancelRunningTools: true)` (via shared batchAbortCh).
			if inter.Status == records.InteractionStatusPending {
				var settled *records.InteractionRecord
				if inter.Kind == records.InteractionKindAskUser {
					settled = d.awaitAskUserOrInterrupt(ctx, inter.InteractionID, batchAbortCh)
				} else {
					settled = d.awaitToolApprovalWithAbort(ctx, inter.InteractionID, batchAbortCh)
				}
				if hitlGuard != nil {
					hitlGuard.Release()
				}

				if d.isCancelled() || ctx.Err() != nil {
					return
				}
				if settled == nil {
					// Interrupted by host -> atomically cancel pending interaction unless already settled!
					var err error
					settled, err = interactions.CancelOne(inter.InteractionID, "interrupted")
					if err != nil && settled == nil {
						recordErr(err)
						return
					}
				}
				if settled != nil {
					inter = *settled
				}
			}

			// Handle `ask_user` terminal settlement.
			if inter.Kind == records.InteractionKindAskUser {
				formatted, fErr := interaction.FormatAskUserOutcome(&inter, inter.TimeoutBehavior)
				status := CallStatusSucceeded
				var errObj map[string]any
				if formatted.IsError {
					status = CallStatusFailed
					if len(formatted.ErrorObj) > 0 {
						errObj = cloneMap(formatted.ErrorObj)
					} else {
						code := "ask-user-timed-out"
						if se, ok := errors.AsServiceError(fErr); ok && se.Code != "" {
							code = se.Code
						}
						errObj = map[string]any{"code": code}
					}
				}
				var ev *records.CallEvidence
				if !formatted.IsError && formatted.Value != nil {
					ev = &records.CallEvidence{Value: util.DeepCloneJSON(formatted.Value)}
				}
				if err := commitRecoveredCallTerminal(ctx, d.core, d.cid, callRef, CallTerminalUpdate{
					Status:        status,
					Content:       formatted.Content,
					IsError:       formatted.IsError,
					Error:         errObj,
					Evidence:      ev,
					InteractionID: inter.InteractionID,
				}); err != nil {
					recordErr(err)
				}
				return
			}

			// Handle `tool_approval`.
			appOut, appErr := interaction.FormatApprovalOutcome(&inter)
			if !appOut.Approved {
				errObj := cloneMap(appOut.ErrorObj)
				if len(errObj) == 0 {
					code := "approval-denied"
					if se, ok := errors.AsServiceError(appErr); ok && se.Code != "" {
						code = se.Code
					}
					errObj = map[string]any{"code": code}
				}
				if err := commitRecoveredCallTerminal(ctx, d.core, d.cid, callRef, CallTerminalUpdate{
					Status:        CallStatusNotExecuted,
					Content:       appOut.Content,
					IsError:       true,
					Error:         errObj,
					InteractionID: inter.InteractionID,
				}); err != nil {
					recordErr(err)
				}
				return
			}

			// If `interrupt(cancelRunningTools: true)` fired before dispatch started, cancel cleanly without executing.
			if isClosed(batchAbortCh) {
				msg := fmt.Sprintf("Tool %q cancelled before dispatch started.", toolName)
				bounded := tools.BoundedErrorReceiptAndRecord("cancelled", msg, nil, 0)
				if err := commitRecoveredCallTerminal(ctx, d.core, d.cid, callRef, CallTerminalUpdate{
					Status:          CallStatusNotExecuted,
					Content:         bounded.Content,
					IsError:         true,
					Error:           bounded.Error,
					InteractionID:   inter.InteractionID,
					DispatchStarted: boolPtr(false),
				}); err != nil {
					recordErr(err)
				}
				return
			}

			// Hydrate any offloaded CAS `prepared` stub (> 64 KiB) strictly outside SessionCore.mu
			// BEFORE persisting `dispatchStarted: true` or invoking `def.Execute`.
			hydratedPrepared, prepErr := tools.ResolvePreparedReference(sessionArtifactsDir, item.Call["prepared"])
			if prepErr != nil {
				code := "artifact-unavailable"
				if se, ok := errors.AsServiceError(prepErr); ok && se.Code != "" {
					code = se.Code
				}
				msg := cmp.Or(prepErr.Error(), fmt.Sprintf("Failed to hydrate prepared arguments for tool %q.", toolName))
				bounded := tools.BoundedErrorReceiptAndRecord(code, msg, nil, 0)
				if err := commitRecoveredCallTerminal(ctx, d.core, d.cid, callRef, CallTerminalUpdate{
					Status:          CallStatusFailed,
					Content:         bounded.Content,
					IsError:         true,
					Error:           bounded.Error,
					InteractionID:   inter.InteractionID,
					DispatchStarted: boolPtr(false),
				}); err != nil {
					recordErr(err)
				}
				return
			}

			// Point 3 atomic pre-dispatch recheck under SessionCore.mu + dispatchStarted: true + InFlightTools lease!
			var (
				liveDef        *definitions.ToolDefinition
				execLease      *surface.InFlightCallLease
				recheckBlocked bool
				blockCode      string
				blockMsg       string
				artifactsDir   string
				sessionID      string
				limits         definitions.ProfileLimits
				effectiveLimit int
				convMeta       map[string]any
				parentID       *string
				depth          uint32
				profileKey     string
			)
			err := d.core.WithState(ctx, func(st *host.SessionState) error {
				if isClosed(batchAbortCh) {
					recheckBlocked = true
					blockCode = "cancelled"
					blockMsg = fmt.Sprintf("Tool %q cancelled before dispatch started.", toolName)
					return nil
				}
				conv := st.GetConversation(d.cid)
				if conv == nil || st.IsConvRecordClosedOrClosing(d.cid, conv) {
					recheckBlocked = true
					blockCode = "conversation-closed"
					blockMsg = "Conversation closed before approved tool could start."
					return nil
				}
				sessionID = st.SessionID
				artifactsDir = st.ArtifactsDir
				profileKey = strField(conv, "profileKey")
				prof, pErr := d.core.GetProfileLocked(st, profileKey)
				if pErr != nil {
					return pErr
				}
				limits = st.EffectiveLimits(prof)
				if pid := strField(conv, "parentId"); pid != "" {
					parentID = &pid
				}
				if dn, ok := u64Field(conv, "depth"); ok {
					depth = uint32(dn)
				}
				convMeta = cloneMap(mapField(conv, "metadata"))
				effectiveLimit = computeRecoveredToolLimitLocked(d.core, st, d.cid, prof, batchSize)

				origFP := strField(item.Call, "toolFingerprint")
				chk, execToken := d.CheckToolDispatchAllowedLocked(st, d.ActivePinnedCore(), toolName, origFP)
				if !chk.Allowed || chk.Def == nil {
					recheckBlocked = true
					blockCode = cmp.Or(chk.Code, "tool-disabled")
					blockMsg = cmp.Or(chk.Message, fmt.Sprintf("Tool %q is no longer allowed for dispatch.", toolName))
					return nil
				}
				liveDef = chk.Def

				// Atomically persist `dispatchStarted: true` and acquire `InFlightTools` lease inside SessionCore.mu!
				if st.InFlightTools != nil {
					execLease = st.InFlightTools.Register(toolName, execToken)
				}
				updCall := cloneMap(item.Call)
				updCall["replay"] = tools.ReplayForTool(liveDef)
				updCall["dispatchStarted"] = true
				if _, cErr := d.core.CommitWithTimelineLocked(st, []storage.Change{tools.CallChange(updCall)}, host.CommitOptions{}); cErr != nil {
					if execLease != nil {
						execLease.Release()
						execLease = nil
					}
					return cErr
				}
				return nil
			})
			if err != nil {
				if execLease != nil {
					execLease.Release()
				}
				recordErr(err)
				return
			}

			if recheckBlocked {
				if execLease != nil {
					execLease.Release()
				}
				bounded := tools.BoundedErrorReceiptAndRecord(blockCode, blockMsg, nil, 0)
				if err := commitRecoveredCallTerminal(ctx, d.core, d.cid, callRef, CallTerminalUpdate{
					Status:        CallStatusNotExecuted,
					Content:       bounded.Content,
					IsError:       true,
					Error:         bounded.Error,
					InteractionID: inter.InteractionID,
				}); err != nil {
					recordErr(err)
				}
				return
			}

			// Execute approved domain tool outside SessionCore.mu with batchAbortCh + ToolWatchdog + StoreEvidence + ProjectToolResult.
			upd := d.executeRecoveredApprovedTool(
				ctx,
				batchAbortCh,
				turnID,
				callRef,
				item.CallID,
				toolName,
				liveDef,
				hydratedPrepared,
				execLease,
				sessionID,
				artifactsDir,
				limits,
				effectiveLimit,
				parentID,
				depth,
				profileKey,
				convMeta,
				inter.InteractionID,
			)
			if d.isCancelled() {
				return
			}
			if err := commitRecoveredCallTerminal(ctx, d.core, d.cid, callRef, upd); err != nil {
				recordErr(err)
			}
		}(item, guard)
	}

	wg.Wait()

	if d.isCancelled() || ctx.Err() != nil {
		return false, nil
	}
	if firstErr != nil {
		return false, firstErr
	}

	// Pair all newly settled tool call receipts atomically via PairUnpairedCallsLocked.
	if err := d.core.WithState(ctx, func(st *host.SessionState) error {
		conv := st.GetConversation(d.cid)
		if conv == nil || st.IsConvRecordClosedOrClosing(d.cid, conv) {
			return nil
		}
		return d.core.PairUnpairedCallsLocked(st, d.cid, turnID, requestID)
	}); err != nil {
		return false, err
	}

	return true, nil
}

func (d *ConversationTurnDriver) executeRecoveredApprovedTool(
	ctx context.Context,
	batchAbortCh <-chan struct{},
	turnID string,
	callRef string,
	callID string,
	toolName string,
	def *definitions.ToolDefinition,
	prepared any,
	execLease *surface.InFlightCallLease,
	sessionID string,
	artifactsDir string,
	limits definitions.ProfileLimits,
	effectiveLimit int,
	parentID *string,
	depth uint32,
	profileKey string,
	convMeta map[string]any,
	interactionID string,
) CallTerminalUpdate {
	if def == nil || def.Execute == nil {
		if execLease != nil {
			execLease.Release()
		}
		bounded := tools.BoundedErrorReceiptAndRecord("tool-not-found", fmt.Sprintf("Tool %q has no executable handler.", toolName), nil, effectiveLimit)
		return CallTerminalUpdate{
			Status:          CallStatusFailed,
			Content:         bounded.Content,
			IsError:         true,
			Error:           bounded.Error,
			InteractionID:   interactionID,
			DispatchStarted: boolPtr(true),
		}
	}

	execCtx, execCancel := d.deriveCallContext(ctx, batchAbortCh)
	defer execCancel()

	wd := NewToolWatchdog(execCtx, limits.ToolExecutionTimeoutMS)
	defer wd.Dispose()

	d.addActiveToolRef(callRef)
	defer d.removeActiveToolRef(callRef)

	tctx := definitions.ToolContext{
		SessionID:            sessionID,
		ConversationID:       d.cid,
		ParentConversationID: parentID,
		Depth:                depth,
		ProfileKey:           profileKey,
		ConversationMetadata: convMeta,
		TurnID:               turnID,
		CallID:               callID,
		CallRef:              callRef,
		Name:                 toolName,
		Heartbeat:            wd.Heartbeat,
		ReportProgress: func(summary string) {
			wd.Heartbeat()
			bounded := util.TruncateUTF8Codepoints(summary, 512)
			d.core.EmitTransientIfOpen(map[string]any{
				"type":           "tool_progress",
				"conversationId": d.cid,
				"turnId":         turnID,
				"callRef":        callRef,
				"name":           toolName,
				"summary":        bounded,
				"progress":       bounded,
				"timestamp":      util.NowISO(),
			})
		},
	}

	type execOutcome struct {
		result any
		err    error
	}
	done := make(chan execOutcome, 1)
	leaseForGoroutine := execLease
	go func() {
		defer func() {
			if leaseForGoroutine != nil {
				leaseForGoroutine.Release()
			}
		}()
		var out execOutcome
		func() {
			defer func() {
				if r := recover(); r != nil {
					out.err = errors.NewService("tool-execution-failed", 500, fmt.Sprintf("tool %q panicked: %v", toolName, r), nil)
				}
			}()
			out.result, out.err = def.Execute(surface.WithoutCommitLock(wd.Context()), util.DeepCloneJSON(prepared), tctx)
		}()
		done <- out
	}()

	var (
		rawResult any
		runErr    error
	)
	select {
	case out := <-done:
		rawResult, runErr = out.result, out.err
	case <-wd.Context().Done():
		runErr = wd.Context().Err()
	}

	if runErr != nil {
		if wd.TimedOut() {
			msg := fmt.Sprintf("Tool %q exceeded execution timeout.", toolName)
			bounded := tools.BoundedErrorReceiptAndRecord("tool-timeout", msg, nil, effectiveLimit)
			errObj := cloneMap(bounded.Error)
			uncertain := tools.ReplayForTool(def) != "safe"
			if uncertain {
				errObj["effectUncertain"] = true
			}
			return CallTerminalUpdate{
				Status:          CallStatusFailed,
				Content:         bounded.Content,
				IsError:         true,
				Error:           errObj,
				InteractionID:   interactionID,
				DispatchStarted: boolPtr(true),
				EffectUncertain: uncertain,
			}
		}
		if d.isCancelled() || isClosed(batchAbortCh) || stderrors.Is(runErr, context.Canceled) {
			code := "cancelled"
			uncertain := tools.ReplayForTool(def) != "safe"
			if uncertain {
				code = "result-unknown"
			}
			msg := fmt.Sprintf("Tool %q cancelled after dispatch started.", toolName)
			bounded := tools.BoundedErrorReceiptAndRecord(code, msg, nil, effectiveLimit)
			errObj := cloneMap(bounded.Error)
			if uncertain {
				errObj["effectUncertain"] = true
			}
			return CallTerminalUpdate{
				Status:          CallStatusFailed,
				Content:         bounded.Content,
				IsError:         true,
				Error:           errObj,
				InteractionID:   interactionID,
				DispatchStarted: boolPtr(true),
				EffectUncertain: uncertain,
			}
		}
		code := "tool-error"
		if se, ok := errors.AsServiceError(runErr); ok && se.Code != "" {
			code = se.Code
		}
		bounded := tools.BoundedErrorReceiptAndRecord(code, runErr.Error(), nil, effectiveLimit)
		return CallTerminalUpdate{
			Status:          CallStatusFailed,
			Content:         bounded.Content,
			IsError:         true,
			Error:           bounded.Error,
			InteractionID:   interactionID,
			DispatchStarted: boolPtr(true),
		}
	}

	ev, storeErr := tools.StoreEvidence(artifactsDir, sessionID, callRef, rawResult)
	if storeErr != nil {
		code := "tool-error"
		if se, ok := errors.AsServiceError(storeErr); ok && se.Code != "" {
			code = se.Code
		}
		bounded := tools.BoundedErrorReceiptAndRecord(code, storeErr.Error(), nil, effectiveLimit)
		return CallTerminalUpdate{
			Status:          CallStatusFailed,
			Content:         bounded.Content,
			IsError:         true,
			Error:           bounded.Error,
			InteractionID:   interactionID,
			DispatchStarted: boolPtr(true),
		}
	}
	proj, projErr := tools.ProjectToolResult(def, rawResult, effectiveLimit, artifactsDir, sessionID, callRef)
	if projErr != nil {
		code := "tool-error"
		if se, ok := errors.AsServiceError(projErr); ok && se.Code != "" {
			code = se.Code
		}
		bounded := tools.BoundedErrorReceiptAndRecord(code, projErr.Error(), nil, effectiveLimit)
		return CallTerminalUpdate{
			Status:          CallStatusFailed,
			Content:         bounded.Content,
			IsError:         true,
			Error:           bounded.Error,
			Evidence:        &ev,
			InteractionID:   interactionID,
			DispatchStarted: boolPtr(true),
		}
	}

	return CallTerminalUpdate{
		Status:          CallStatusSucceeded,
		Content:         proj.Content,
		Parts:           proj.Parts,
		IsError:         false,
		Evidence:        &ev,
		Continuation:    proj.Continuation,
		InteractionID:   interactionID,
		DispatchStarted: boolPtr(true),
	}
}

func commitRecoveredCallTerminal(
	ctx context.Context,
	core *host.SessionCore,
	cid string,
	callRef string,
	upd CallTerminalUpdate,
) error {
	return core.WithState(ctx, func(st *host.SessionState) error {
		conv := st.GetConversation(cid)
		if conv == nil || st.IsConvRecordClosedOrClosing(cid, conv) {
			return nil
		}
		rawCall, err := st.Journal.GetRecord(records.CallKey(callRef))
		if err != nil {
			return err
		}
		callObj, ok := rawCall.(map[string]any)
		if !ok || callObj == nil {
			return nil
		}
		nextCall := cloneMap(callObj)
		nextCall["status"] = string(upd.Status)
		nextCall["receiptContent"] = upd.Content
		nextCall["receiptIsError"] = upd.IsError
		nextCall["finishedAt"] = util.NowISO()
		if len(upd.Parts) > 0 {
			nextCall["receiptParts"] = storedPartsToAnySlice(upd.Parts)
		}
		if upd.DispatchStarted != nil {
			nextCall["dispatchStarted"] = *upd.DispatchStarted
		}
		if upd.EffectUncertain {
			nextCall["effectUncertain"] = true
		}
		if upd.Evidence != nil {
			nextCall["evidence"] = structToMap(upd.Evidence)
		}
		if upd.Continuation != nil {
			nextCall["continuation"] = structToMap(upd.Continuation)
		}
		if len(upd.Error) > 0 {
			nextCall["error"] = cloneMap(upd.Error)
		}
		if upd.InteractionID != "" {
			nextCall["interactionId"] = upd.InteractionID
		}
		_, err = core.CommitWithTimelineLocked(st, []storage.Change{tools.CallChange(nextCall)}, host.CommitOptions{})
		return err
	})
}

func computeRecoveredToolLimitLocked(
	core *host.SessionCore,
	st *host.SessionState,
	cid string,
	profile *definitions.ProfileDefinition,
	batchSize int,
) int {
	if batchSize < 1 {
		batchSize = 1
	}
	res, err := core.ResolveActiveBindingWithFallbackLocked(st, cid, surface.PhaseExecution, false)
	if err != nil {
		return rtcontext.ResolveConversationToolOutputLimit(profile, nil, batchSize)
	}
	return rtcontext.ResolveConversationToolOutputLimit(profile, res.CatalogModel.Entry, batchSize)
}

func parseInteractionMap(iid string, obj map[string]any) (records.InteractionRecord, bool) {
	if obj == nil {
		return records.InteractionRecord{}, false
	}
	rec := records.InteractionRecord{
		InteractionID:   cmp.Or(strField(obj, "interactionId"), iid),
		SessionID:       strField(obj, "sessionId"),
		ConversationID:  strField(obj, "conversationId"),
		TurnID:          strField(obj, "turnId"),
		CallRef:         strField(obj, "callRef"),
		Kind:            records.InteractionKind(strField(obj, "kind")),
		Payload:         cloneMap(mapField(obj, "payload")),
		CreatedAt:       strField(obj, "createdAt"),
		ExpiresAt:       strField(obj, "expiresAt"),
		TimeoutBehavior: records.InteractionTimeoutBehavior(strField(obj, "timeoutBehavior")),
		Status:          records.InteractionStatus(strField(obj, "status")),
		SettledAt:       strField(obj, "settledAt"),
		CancelReason:    strField(obj, "cancelReason"),
	}
	if res := mapField(obj, "resolution"); res != nil {
		rec.Resolution = records.InteractionResolution(cloneMap(res))
	}
	return rec, rec.InteractionID != ""
}

// sortStringsDedup is a tiny helper for deterministic output lists.
func sortStringsDedup(items []string) []string {
	if len(items) == 0 {
		return []string{}
	}
	set := make(map[string]struct{}, len(items))
	for _, s := range items {
		if s != "" {
			set[s] = struct{}{}
		}
	}
	out := slices.Sorted(maps.Keys(set))
	if out == nil {
		return []string{}
	}
	return out
}
