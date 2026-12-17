package collaboration

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/internal/errors"
	"github.com/LordCasser/solaris-agent/go/internal/records"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/interaction"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/internal/storage"
	"github.com/LordCasser/solaris-agent/go/internal/util"
)

var cancelArgumentKeys = []string{"targetId"}

var stopSettledAttemptPurposes = map[string]struct{}{
	"turn":       {},
	"compaction": {},
	"recall":     {},
}

var stopSettledSidebandPurposes = map[string]struct{}{
	"compaction": {},
	"recall":     {},
}

// CancelArgs holds validated arguments for the built-in `conversation_cancel` tool.
type CancelArgs struct {
	TargetID string
}

// CancelResult is the canonical structured JSON result returned by `conversation_cancel`.
type CancelResult struct {
	TargetID              string   `json:"targetId"`
	CancelledIDs          []string `json:"cancelledIds"`
	CancelledInteractions int      `json:"cancelledInteractions"`
}

// StopSettleSummary summarizes the mutations committed by SettleConversationForStopLocked.
type StopSettleSummary struct {
	ConversationID        string
	Closed                bool
	CancelledInteractions int
	SettledDelegationRefs []string
	OutboundOpenRefs      []string
	HasBusinessSettlement bool
	HasPreservedFollowUps bool
	FinalCommitSeq        uint64
}

// ParseCancelArgs strictly validates `conversation_cancel` arguments (`{ targetId }`).
func ParseCancelArgs(raw any) (CancelArgs, error) {
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return CancelArgs{}, errors.NewService("invalid-arguments", 400, "", nil)
	}
	if err := util.OnlyKeys(obj, cancelArgumentKeys, "invalid-arguments"); err != nil {
		return CancelArgs{}, err
	}
	rawTarget, ok := obj["targetId"].(string)
	if !ok || strings.TrimSpace(rawTarget) == "" {
		return CancelArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "targetId"})
	}
	return CancelArgs{TargetID: strings.TrimSpace(rawTarget)}, nil
}

type convStopContribution struct {
	cid                   string
	initialSealConv       map[string]any
	finalConv             map[string]any
	convMutated           bool
	becomesClosed         bool
	pairedReceiptGroup    *host.PairedReceiptGroup
	phase3Changes         []storage.Change
	settledDelegationRefs []string
	outboundOpenRefs      []string
	affectedDelegators    map[string]struct{}
	cancelledInteractions int
	hasBusinessSettlement bool
	hasPreservedFollowUps bool
}

// collectConversationStopSettlementLocked gathers every bounded settlement mutation required
// to cleanly cancel or permanently close a single conversation under `SessionCore.mu`:
//   - pending HITL interactions (`interaction.CancelByConversationsLocked`);
//   - orphan pending `attempt:*` ONLY for `purpose ∈ {"turn", "compaction", "recall"}` (NEVER `sideband`/`probe`);
//   - orphan running `sideband:*` ONLY for `compaction`/`recall` (NEVER concurrent read-only `ask`/`probe`);
//   - queued `pending-directive:*` compact tombstones + queued delegation cancellation;
//   - queued `inbox:*` compact tombstones;
//   - running `turn:*` cancellation + target running delegation settlement (preserving real `cancelled` status);
//   - unpaired `assistant.toolCalls` paired receipts + running `call:*` (`result-unknown` when dispatched & non-idempotent);
//   - QNX outbound open delegation refs for wait-graph cleanup;
//   - `stagedEvents` materialization when returning to `idle` (or clearing when closing);
//   - preserving `persistent` targets as `idle` on cancel, auto-closing non-root `ephemeral`.
func collectConversationStopSettlementLocked(
	core *host.SessionCore,
	st *host.SessionState,
	hostHooks *CollaborationHost,
	cid string,
	closePermanently bool,
	reclaimQueuedInputs bool,
	alreadySettledRefs map[string]struct{},
	stamp string,
) (*convStopContribution, error) {
	ws := st.Journal.WorkingSet()
	conv := st.GetConversation(cid)
	if conv == nil {
		return nil, nil
	}

	rootID := core.RootConversationIDLocked(st)
	retention := cmp.Or(strField(conv, "retention"), string(definitions.RetentionPersistent))
	prevLifecycle := records.ConversationLifecycle(strField(conv, "lifecycle"))
	becomesClosed := closePermanently || (retention == string(definitions.RetentionEphemeral) && cid != rootID)

	contrib := &convStopContribution{
		cid:                cid,
		becomesClosed:      becomesClosed,
		affectedDelegators: make(map[string]struct{}),
	}

	reason := "cancelled"
	if becomesClosed {
		reason = "conversation-closed"
	}

	// 1. Pending HITL interactions.
	cancelledHitl := interaction.CancelByConversationsLocked(st, map[string]struct{}{cid: {}}, reason, &contrib.phase3Changes)
	if len(cancelledHitl) > 0 {
		contrib.cancelledInteractions = len(cancelledHitl)
		contrib.hasBusinessSettlement = true
	}

	// 2. Orphan pending `attempt:*` ONLY for purpose ∈ {"turn", "compaction", "recall"} (NEVER sideband/probe!).
	attemptChanges := collectCancelledAttemptsForConvLocked(st, cid, stopSettledAttemptPurposes, stamp)
	if len(attemptChanges) > 0 {
		contrib.phase3Changes = append(contrib.phase3Changes, attemptChanges...)
		contrib.hasBusinessSettlement = true
	}

	// 3. Orphan running `sideband:*` ONLY for compaction/recall (NEVER concurrent read-only ask/probe!).
	sidebandChanges := collectCancelledSidebandsForConvLocked(st, cid, stopSettledSidebandPurposes, stamp)
	if len(sidebandChanges) > 0 {
		contrib.phase3Changes = append(contrib.phase3Changes, sidebandChanges...)
		contrib.hasBusinessSettlement = true
	}

	// 4. Queued `pending-directive:*` tombstones + settlement of queued delegations they carried.
	// When `!becomesClosed && !reclaimQueuedInputs`, preserve queued `control == "followUp"`
	// durable directives so post-turn drain immediately executes them once the cancelled turn unwinds.
	effectiveReclaim := becomesClosed || reclaimQueuedInputs
	queuedDirectives := LoadQueuedPendingDirectives(ws, cid)
	if len(queuedDirectives) > 0 {
		var reclaimedDirectives []map[string]any
		for _, pd := range queuedDirectives {
			if !effectiveReclaim && strField(pd, "control") == "followUp" {
				contrib.hasPreservedFollowUps = true
				continue
			}
			reclaimedDirectives = append(reclaimedDirectives, pd)
			reqID := strField(pd, "requestId")
			tombstone := CompactCancelledPendingDirectiveMap(pd, stamp, reason)
			contrib.phase3Changes = append(contrib.phase3Changes, storage.Change{
				ID:    records.PendingDirectiveKey(cid, reqID),
				Value: tombstone,
			})
		}
		if len(reclaimedDirectives) > 0 {
			contrib.hasBusinessSettlement = true
			if !closePermanently {
				reclaimedDels := SettleReclaimedDelegationDirectivesChanges(ws, reclaimedDirectives, alreadySettledRefs, stamp)
				if len(reclaimedDels.Changes) > 0 {
					contrib.phase3Changes = append(contrib.phase3Changes, reclaimedDels.Changes...)
					for _, ref := range reclaimedDels.SettledCallRefs {
						alreadySettledRefs[ref] = struct{}{}
						contrib.settledDelegationRefs = append(contrib.settledDelegationRefs, ref)
					}
					for d := range reclaimedDels.AffectedDelegators {
						contrib.affectedDelegators[d] = struct{}{}
					}
				}
			}
		}
	}

	// 5. Queued `inbox:*` compact tombstones (only when closing or reclaiming queued inputs).
	if effectiveReclaim {
		inboxCancels := CancelQueuedInboxChanges(ws, cid, stamp)
		if len(inboxCancels) > 0 {
			contrib.phase3Changes = append(contrib.phase3Changes, inboxCancels...)
			contrib.hasBusinessSettlement = true
		}
	}

	// 6. QNX outbound open delegation refs owned by cid's active turn.
	activeTurnID := strField(conv, "activeTurnId")
	if activeTurnID != "" {
		contrib.outboundOpenRefs = CollectDelegatorTurnOpenCallRefs(st.Journal, cid, activeTurnID)
	}

	// 7. Running `conv:<cid>:turn:*` cancellation + target running delegation settlement.
	type cancelledTurnEntry struct {
		turnID  string
		turnRec map[string]any
	}
	var cancelledTurns []cancelledTurnEntry
	settledTurnIDs := make(map[string]struct{})
	cancelRunningTurn := func(turnObj map[string]any) {
		tid := strField(turnObj, "turnId")
		if tid == "" {
			return
		}
		if _, dup := settledTurnIDs[tid]; dup {
			return
		}
		settledTurnIDs[tid] = struct{}{}
		updTurn := cloneMap(turnObj)
		updTurn["status"] = "cancelled"
		updTurn["error"] = map[string]any{"code": "cancelled"}
		updTurn["finishedAt"] = stamp
		cancelledTurns = append(cancelledTurns, cancelledTurnEntry{turnID: tid, turnRec: updTurn})
		contrib.hasBusinessSettlement = true

		// Settle any running delegation bound to this exact turn as `cancelled` so OTP `DOWN`
		// preserves real terminal status when closing an active ephemeral/persistent turn!
		if !closePermanently {
			delBatch := SettleTargetRunningDelegationChanges(
				ws,
				cid,
				tid,
				records.DelegationStatusCancelled,
				records.BuildTerminalDelegationOutcome(records.DelegationStatusCancelled, "cancelled", "", ""),
				stamp,
			)
			for _, ch := range delBatch.Changes {
				ref := strings.TrimPrefix(ch.ID, records.DelegationPrefix)
				if _, skip := alreadySettledRefs[ref]; skip {
					continue
				}
				alreadySettledRefs[ref] = struct{}{}
				contrib.phase3Changes = append(contrib.phase3Changes, ch)
				contrib.settledDelegationRefs = append(contrib.settledDelegationRefs, ref)
			}
			for d := range delBatch.AffectedDelegators {
				contrib.affectedDelegators[d] = struct{}{}
			}
		}
	}

	if activeTurnID != "" {
		if rawTurn, ok := ws[records.TurnKey(cid, activeTurnID)].(map[string]any); ok && rawTurn != nil &&
			strField(rawTurn, "status") == "running" {
			cancelRunningTurn(rawTurn)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(ws)) {
		tCID, _, ok := records.ParseTurnKey(key)
		if !ok || tCID != cid {
			continue
		}
		if rawTurn, ok := ws[key].(map[string]any); ok && rawTurn != nil &&
			strField(rawTurn, "status") == "running" {
			cancelRunningTurn(rawTurn)
		}
	}

	// 8. Unpaired `assistant.toolCalls` + running `call:*` settlement with paired receipts.
	msgCursor, _ := util.ParseSafeNonNegInt(conv["messageCount"])
	origMsgCount := msgCursor

	var pairedReceipts []storage.Change
	pairedRefs := make(map[string]struct{})
	for _, slot := range st.Journal.ActiveConversationMessagesMeta(cid) {
		if slot.Meta.Role == "tool" {
			if ref := cmp.Or(slot.Meta.CallRef, slot.Meta.CallID); ref != "" {
				pairedRefs[ref] = struct{}{}
			}
		}
	}

	type unpairedDecl struct {
		callRef   string
		callID    string
		name      string
		turnID    string
		requestID string
	}
	var unpairedDecls []unpairedDecl
	callIDByRef := make(map[string]string)

	for _, pair := range st.Journal.UnpairedAssistantMsgIndices(cid) {
		msg, err := st.Journal.ReadMessageAtSeq(cid, pair[0], pair[1])
		if err != nil {
			return nil, err
		}
		if msg == nil {
			continue
		}
		msgTurnID := strField(msg, "turnId")
		msgReqID := strField(msg, "requestId")
		if tcs, ok := msg["toolCalls"].([]any); ok {
			for _, rawTC := range tcs {
				tc, ok := rawTC.(map[string]any)
				if !ok || tc == nil {
					continue
				}
				cref := cmp.Or(strField(tc, "callRef"), strField(tc, "id"))
				cidVal := cmp.Or(strField(tc, "id"), cref)
				name := strField(tc, "name")
				if cref == "" {
					continue
				}
				callIDByRef[cref] = cidVal
				if _, paired := pairedRefs[cref]; !paired {
					unpairedDecls = append(unpairedDecls, unpairedDecl{
						callRef:   cref,
						callID:    cidVal,
						name:      name,
						turnID:    msgTurnID,
						requestID: msgReqID,
					})
				}
			}
		}
	}

	settleRunningCall := func(call map[string]any) (updCall map[string]any, receipt string) {
		name := strField(call, "name")
		dispatchStarted, _ := call["dispatchStarted"].(bool)
		notStarted := !dispatchStarted
		isUncertain := !notStarted && !tools.IsPersistedCallReplaySafe(call, st.Surface)
		code := "cancelled"
		status := "failed"
		if notStarted {
			status = "not-executed"
		}
		var msg string
		if isUncertain {
			code = "result-unknown"
			if becomesClosed {
				msg = fmt.Sprintf(`Tool %q cancelled because conversation closed after dispatch started; external effect is uncertain.`, name)
			} else {
				msg = fmt.Sprintf(`Tool %q cancelled after dispatch started; external effect is uncertain.`, name)
			}
		} else if becomesClosed {
			msg = fmt.Sprintf(`Tool %q cancelled because conversation closed.`, name)
		} else {
			msg = fmt.Sprintf(`Tool %q cancelled.`, name)
		}
		bounded := tools.BoundedErrorReceiptAndRecord(code, msg, nil, 0)
		receipt = bounded.Content
		errObj := cloneMap(bounded.Error)
		if isUncertain {
			errObj["effectUncertain"] = true
		}

		updCall = cloneMap(call)
		updCall["status"] = status
		updCall["receiptContent"] = receipt
		updCall["receiptIsError"] = true
		if isUncertain {
			updCall["effectUncertain"] = true
		}
		updCall["error"] = errObj
		if sched, ok := updCall["schedule"].(map[string]any); ok && sched != nil {
			if strField(sched, "ack") != "" {
				if deliv, _ := sched["delivered"].(bool); !deliv {
					sched["delivered"] = true
				}
			}
		}
		return updCall, receipt
	}

	processedCallRefs := make(map[string]struct{}, len(unpairedDecls))
	for _, decl := range unpairedDecls {
		processedCallRefs[decl.callRef] = struct{}{}
		rawCall, _ := ws[records.CallKey(decl.callRef)].(map[string]any)
		if rawCall == nil {
			if loaded, err := st.Journal.GetRecord(records.CallKey(decl.callRef)); err == nil {
				rawCall, _ = loaded.(map[string]any)
			}
		}

		if rawCall == nil {
			cancelMsg := fmt.Sprintf(`Tool %q cancelled.`, decl.name)
			if becomesClosed {
				cancelMsg = fmt.Sprintf(`Tool %q cancelled because conversation closed.`, decl.name)
			}
			receipt := tools.BoundedErrorReceiptAndRecord("cancelled", cancelMsg, nil, 0).Content
			pairedReceipts = append(pairedReceipts, storage.Change{
				ID:    records.MessageKey(cid, msgCursor),
				Value: buildToolReceiptMessage(msgCursor, decl.callRef, decl.callID, decl.name, receipt, nil, true, decl.turnID, decl.requestID, stamp),
			})
			msgCursor++
			pairedRefs[decl.callRef] = struct{}{}
			contrib.hasBusinessSettlement = true
			continue
		}

		if strField(rawCall, "status") == "running" {
			updCall, receipt := settleRunningCall(rawCall)
			contrib.phase3Changes = append(contrib.phase3Changes, storage.Change{
				ID:    records.CallKey(decl.callRef),
				Value: updCall,
			})
			pairedReceipts = append(pairedReceipts, storage.Change{
				ID: records.MessageKey(cid, msgCursor),
				Value: buildToolReceiptMessage(
					msgCursor, decl.callRef, decl.callID, cmp.Or(strField(rawCall, "name"), decl.name),
					receipt, nil, true,
					cmp.Or(strField(rawCall, "turnId"), decl.turnID),
					cmp.Or(strField(rawCall, "requestId"), decl.requestID),
					stamp,
				),
			})
			msgCursor++
			pairedRefs[decl.callRef] = struct{}{}
			contrib.hasBusinessSettlement = true
			continue
		}

		// Already terminal call missing paired tool message.
		receipt := strField(rawCall, "receiptContent")
		if receipt == "" {
			cancelMsg := fmt.Sprintf(`Tool %q cancelled.`, cmp.Or(strField(rawCall, "name"), decl.name))
			if becomesClosed {
				cancelMsg = fmt.Sprintf(`Tool %q cancelled because conversation closed.`, cmp.Or(strField(rawCall, "name"), decl.name))
			}
			receipt = tools.BoundedErrorReceiptAndRecord("cancelled", cancelMsg, nil, 0).Content
		}
		isErr := strField(rawCall, "status") != "succeeded"
		if b, ok := rawCall["receiptIsError"].(bool); ok {
			isErr = b
		}
		var parts any
		if !isErr {
			if rp, exists := rawCall["receiptParts"]; exists && rp != nil {
				parts = util.DeepCloneJSON(rp)
			}
		}
		if sched, ok := rawCall["schedule"].(map[string]any); ok && sched != nil && strField(sched, "ack") != "" {
			if deliv, _ := sched["delivered"].(bool); !deliv {
				updCall := cloneMap(rawCall)
				if us, ok := updCall["schedule"].(map[string]any); ok {
					us["delivered"] = true
				}
				contrib.phase3Changes = append(contrib.phase3Changes, storage.Change{
					ID:    records.CallKey(decl.callRef),
					Value: updCall,
				})
			}
		}
		pairedReceipts = append(pairedReceipts, storage.Change{
			ID: records.MessageKey(cid, msgCursor),
			Value: buildToolReceiptMessage(
				msgCursor, decl.callRef, decl.callID, cmp.Or(strField(rawCall, "name"), decl.name),
				receipt, parts, isErr,
				cmp.Or(strField(rawCall, "turnId"), decl.turnID),
				cmp.Or(strField(rawCall, "requestId"), decl.requestID),
				stamp,
			),
		})
		msgCursor++
		pairedRefs[decl.callRef] = struct{}{}
		contrib.hasBusinessSettlement = true
	}

	// Stray running `call:*` records belonging to cid not listed in unpairedDecls.
	for _, key := range slices.Sorted(maps.Keys(ws)) {
		if !strings.HasPrefix(key, records.CallPrefix) {
			continue
		}
		cref := strings.TrimPrefix(key, records.CallPrefix)
		if _, done := processedCallRefs[cref]; done {
			continue
		}
		callObj, ok := ws[key].(map[string]any)
		if !ok || callObj == nil {
			continue
		}
		if strField(callObj, "conversationId") != cid || strField(callObj, "status") != "running" {
			continue
		}
		updCall, receipt := settleRunningCall(callObj)
		contrib.phase3Changes = append(contrib.phase3Changes, storage.Change{
			ID:    key,
			Value: updCall,
		})
		if _, paired := pairedRefs[cref]; !paired {
			cidVal := cmp.Or(callIDByRef[cref], strField(callObj, "callId"), cref)
			if sched, ok := callObj["schedule"].(map[string]any); ok && sched != nil {
				cidVal = cmp.Or(callIDByRef[cref], strField(callObj, "callId"), strField(sched, "callId"), cref)
			}
			pairedReceipts = append(pairedReceipts, storage.Change{
				ID: records.MessageKey(cid, msgCursor),
				Value: buildToolReceiptMessage(
					msgCursor, cref, cidVal, strField(callObj, "name"),
					receipt, nil, true, strField(callObj, "turnId"), strField(callObj, "requestId"), stamp,
				),
			})
			msgCursor++
			pairedRefs[cref] = struct{}{}
		}
		contrib.hasBusinessSettlement = true
	}

	// 9. Build initial close seal (only when closing), intermediate Phase 2 template,
	// and final conversation record.
	origStaged, _ := conv["stagedEvents"].([]any)
	stagedLen := len(origStaged)
	if stagedLen > 0 {
		contrib.hasBusinessSettlement = true
	}

	var initialSeal map[string]any
	finalConv := cloneMap(conv)
	delete(finalConv, "pauseReason")
	delete(finalConv, "pauseNote")
	finalConv["activeTurnId"] = nil
	finalConv["updatedAt"] = stamp

	if becomesClosed {
		initialSeal = cloneMap(finalConv)
		initialSeal["lifecycle"] = string(records.LifecycleClosed)
		initialSeal["stagedEvents"] = []any{}
		if strField(initialSeal, "closedAt") == "" {
			initialSeal["closedAt"] = stamp
		}
		finalConv = cloneMap(initialSeal)
	} else {
		finalConv["lifecycle"] = string(records.LifecycleIdle)
	}
	finalConv["messageCount"] = msgCursor

	// When returning to `idle` (non-closing cancel), materialize stagedEvents as durable `role:"event"` messages!
	stagedReceiptOffset := len(pairedReceipts)
	stagedMaterializedCount := 0
	if !becomesClosed && stagedLen > 0 {
		var stagedMsgChanges []storage.Change
		stagedMaterializedCount = MaterializeStagedEventsIntoChanges(cid, finalConv, activeTurnID, "", stamp, &stagedMsgChanges)
		if stagedMaterializedCount > 0 {
			pairedReceipts = append(pairedReceipts, stagedMsgChanges...)
			msgCursor, _ = util.ParseSafeNonNegInt(finalConv["messageCount"])
		}
	}

	// Attach bounded mid-stream partialOutput onto cancelled running turns using final msgCursor
	// (strictly after pairedReceipts and stagedEvents materialization, and never during session
	// shutdown), then append finalized turn changes to phase3Changes (zero post-append map mutation).
	for _, ct := range cancelledTurns {
		if !st.ResourcesClosing && hostHooks != nil && hostHooks.TakeCancelledPartialOutputLocked != nil {
			if draft := hostHooks.TakeCancelledPartialOutputLocked(cid, ct.turnID); draft != nil {
				if po := records.MaterializeTurnPartialOutput(draft, int(msgCursor)); po != nil {
					if poMap := records.TurnPartialOutputToMap(po); poMap != nil {
						ct.turnRec["partialOutput"] = poMap
					}
				}
			}
		}
		contrib.phase3Changes = append(contrib.phase3Changes, storage.Change{
			ID:    records.TurnKey(cid, ct.turnID),
			Value: ct.turnRec,
		})
	}
	if hostHooks != nil && hostHooks.ClearCancelledPartialOutputLocked != nil {
		hostHooks.ClearCancelledPartialOutputLocked(cid)
	}

	if len(pairedReceipts) > 0 {
		var phase2Template map[string]any
		hasStagedReceipts := false
		if becomesClosed {
			phase2Template = cloneMap(initialSeal)
		} else {
			// Preserve the pre-settlement non-idle lifecycle (`active`/`paused`) across
			// intermediate Phase 2 chunks so NO committed batch ever violates
			// `lifecycle == "idle" => stagedEvents == []`; when already `idle`, clear
			// `stagedEvents` on the template directly.
			phase2Template = cloneMap(conv)
			phase2Template["messageCount"] = origMsgCount
			phase2Template["updatedAt"] = stamp
			if prevLifecycle == records.LifecycleIdle {
				phase2Template["stagedEvents"] = []any{}
			} else if stagedMaterializedCount > 0 && stagedMaterializedCount == stagedLen {
				hasStagedReceipts = true
			}
		}
		contrib.pairedReceiptGroup = &host.PairedReceiptGroup{
			Receipts:                 pairedReceipts,
			ConversationTemplate:     phase2Template,
			HasStagedEventReceipts:   hasStagedReceipts,
			StagedEventReceiptOffset: stagedReceiptOffset,
		}
	}

	isNewlyClosed := becomesClosed && prevLifecycle != records.LifecycleClosed
	needsCleanup := prevLifecycle == records.LifecycleActive ||
		prevLifecycle == records.LifecyclePaused ||
		activeTurnID != "" ||
		strField(conv, "pauseReason") != "" ||
		strField(conv, "pauseNote") != "" ||
		stagedLen > 0 ||
		msgCursor != origMsgCount

	if isNewlyClosed || needsCleanup {
		contrib.initialSealConv = initialSeal
		contrib.finalConv = finalConv
		contrib.convMutated = true
	}
	if isNewlyClosed {
		contrib.hasBusinessSettlement = true
	}

	return contrib, nil
}

func collectCancelledAttemptsForConvLocked(
	st *host.SessionState,
	cid string,
	allowedPurposes map[string]struct{},
	stamp string,
) []storage.Change {
	ws := st.Journal.WorkingSet()
	var changes []storage.Change
	for _, key := range slices.Sorted(maps.Keys(ws)) {
		if !strings.HasPrefix(key, records.AttemptPrefix) {
			continue
		}
		att, ok := ws[key].(map[string]any)
		if !ok || att == nil || strField(att, "status") != "pending" {
			continue
		}
		attCID := strField(att, "conversationId")
		attPurpose := strField(att, "purpose")
		if reqRef := strField(att, "requestRef"); reqRef != "" && (attCID == "" || attPurpose == "") {
			if rawReq, err := st.Journal.GetRecord(records.RequestKey(reqRef)); err == nil {
				if reqObj, ok := rawReq.(map[string]any); ok && reqObj != nil {
					attCID = cmp.Or(attCID, strField(reqObj, "conversationId"))
					attPurpose = cmp.Or(attPurpose, strField(reqObj, "purpose"))
				}
			}
		}
		if attCID != cid {
			continue
		}
		if _, allowed := allowedPurposes[attPurpose]; !allowed {
			continue
		}
		upd := cloneMap(att)
		upd["status"] = "cancelled"
		upd["finishedAt"] = stamp
		changes = append(changes, storage.Change{
			ID:    key,
			Value: upd,
		})
	}
	return changes
}

func collectCancelledSidebandsForConvLocked(
	st *host.SessionState,
	cid string,
	allowedPurposes map[string]struct{},
	stamp string,
) []storage.Change {
	ws := st.Journal.WorkingSet()
	var changes []storage.Change
	for _, key := range slices.Sorted(maps.Keys(ws)) {
		if !strings.HasPrefix(key, records.SidebandPrefix) {
			continue
		}
		run, ok := ws[key].(map[string]any)
		if !ok || run == nil || strField(run, "status") != "running" {
			continue
		}
		if strField(run, "conversationId") != cid {
			continue
		}
		purpose := strField(run, "purpose")
		if purpose == "" {
			if reqRef := strField(run, "requestRef"); reqRef != "" {
				if rawReq, err := st.Journal.GetRecord(records.RequestKey(reqRef)); err == nil {
					if reqObj, ok := rawReq.(map[string]any); ok && reqObj != nil {
						purpose = strField(reqObj, "purpose")
					}
				}
			}
		}
		purpose = cmp.Or(purpose, strField(run, "kind"))
		if _, allowed := allowedPurposes[purpose]; !allowed {
			continue
		}
		upd := cloneMap(run)
		upd["status"] = "cancelled"
		upd["finishedAt"] = stamp
		changes = append(changes, storage.Change{
			ID:    key,
			Value: upd,
		})
	}
	return changes
}

func buildToolReceiptMessage(
	index uint64,
	callRef, callID, name, content string,
	parts any,
	isError bool,
	turnID, requestID, createdAt string,
) map[string]any {
	msg := map[string]any{
		"index":     index,
		"role":      "tool",
		"content":   content,
		"callRef":   callRef,
		"callId":    callID,
		"name":      name,
		"isError":   isError,
		"createdAt": createdAt,
	}
	if parts != nil {
		msg["parts"] = parts
	}
	if turnID != "" {
		msg["turnId"] = turnID
	}
	if requestID != "" {
		msg["requestId"] = requestID
	}
	return msg
}

// SettleConversationForStopLocked atomically settles a single conversation for `cancel`
// (`closePermanently=false`) or permanent close (`closePermanently=true`) under `SessionCore.mu`,
// committing via `core.CommitBoundedSettlementLocked`, cleaning wait-graph mirror edges, and
// clearing in-memory driver queues.
func SettleConversationForStopLocked(
	core *host.SessionCore,
	st *host.SessionState,
	wg *DependencyWaitGraph,
	hostHooks *CollaborationHost,
	cid string,
	closePermanently bool,
	reclaimQueuedInputs bool,
	stamp string,
) (StopSettleSummary, error) {
	summary, _, err := SettleConversationForStopWithExtraLocked(
		core, st, wg, hostHooks, cid, closePermanently, reclaimQueuedInputs, nil, stamp,
	)
	return summary, err
}

// SettleConversationForStopWithExtraLocked settles a single conversation for `cancel`
// (`closePermanently=false`) or permanent close (`closePermanently=true`) under `SessionCore.mu`,
// optionally attaching `buildExtra` changes (including an atomic `directive:<cid>:<reqId>`
// receipt stamped with the final batch's exact commitSeq) strictly onto the final commit batch
// of `core.CommitBoundedSettlementLocked`.
//
// Returns `(summary, extraCommitted, err)` where `summary.FinalCommitSeq` records the actual
// final committed journal sequence number across single-batch and multi-batch chunked commits.
func SettleConversationForStopWithExtraLocked(
	core *host.SessionCore,
	st *host.SessionState,
	wg *DependencyWaitGraph,
	hostHooks *CollaborationHost,
	cid string,
	closePermanently bool,
	reclaimQueuedInputs bool,
	buildExtra func(conv map[string]any, commitSeq uint64) []storage.Change,
	stamp string,
) (StopSettleSummary, bool, error) {
	if core == nil || st == nil || st.Journal == nil {
		return StopSettleSummary{}, false, errors.NewService("session-closed", 503, "", nil)
	}
	if stamp == "" {
		stamp = util.NowISO()
	}

	alreadySettled := make(map[string]struct{})
	contrib, err := collectConversationStopSettlementLocked(core, st, hostHooks, cid, closePermanently, reclaimQueuedInputs, alreadySettled, stamp)
	if err != nil || contrib == nil {
		return StopSettleSummary{ConversationID: cid}, false, err
	}

	var plan host.BoundedSettlementPlan
	if contrib.becomesClosed {
		closingSet := map[string]struct{}{cid: {}}
		// OTP DOWN for any remaining open delegation targeting cid (skipping real cancelled refs in alreadySettled).
		ws := st.Journal.WorkingSet()
		downBatch := SettleClosedSubtreeDelegationsChanges(ws, closingSet, alreadySettled, stamp)
		if len(downBatch.Changes) > 0 {
			contrib.phase3Changes = append(contrib.phase3Changes, downBatch.Changes...)
			contrib.settledDelegationRefs = append(contrib.settledDelegationRefs, downBatch.SettledCallRefs...)
			contrib.hasBusinessSettlement = true
		}

		if contrib.initialSealConv != nil {
			plan.Phase1CloseSeals = append(plan.Phase1CloseSeals, storage.Change{
				ID:    records.ConversationKey(cid),
				Value: contrib.initialSealConv,
			})
		}
		core.MaybeResetForegroundOnCloseLocked(st, closingSet, &plan.Phase1CloseSeals)
	}

	if contrib.pairedReceiptGroup != nil {
		plan.Phase2PairedReceiptGroups = append(plan.Phase2PairedReceiptGroups, *contrib.pairedReceiptGroup)
	}
	plan.Phase3Settlements = append(plan.Phase3Settlements, contrib.phase3Changes...)
	if contrib.convMutated && contrib.finalConv != nil {
		plan.Phase3Settlements = append(plan.Phase3Settlements, storage.Change{
			ID:    records.ConversationKey(cid),
			Value: contrib.finalConv,
		})
	}
	plan.EmitSafePoint = contrib.hasBusinessSettlement

	// Attach buildExtra (including `directive:<cid>:<reqId>` idempotency receipt) strictly
	// onto the FINAL batch so idempotency receipt and safe point commit atomically.
	var extras []storage.Change
	if buildExtra != nil {
		convForExtra := st.GetConversation(cid)
		if contrib.convMutated && contrib.finalConv != nil {
			convForExtra = contrib.finalConv
		}
		extras = buildExtra(cloneMap(convForExtra), st.Journal.Seq()+1)
		for _, ch := range extras {
			if plan.FinalDirectiveReceipt == nil && strings.HasPrefix(ch.ID, records.DirectivePrefix) {
				cp := ch
				plan.FinalDirectiveReceipt = &cp
			} else {
				plan.FinalOnlyChanges = append(plan.FinalOnlyChanges, ch)
			}
		}
	}

	var (
		extraCommitted bool
		finalCommitSeq uint64
	)
	if !plan.IsEmpty() {
		batches, err := core.CommitBoundedSettlementLocked(st, plan)
		if err != nil {
			return StopSettleSummary{}, false, err
		}
		if len(batches) > 0 {
			finalCommitSeq = batches[len(batches)-1].Seq
		}
		if len(extras) > 0 {
			extraCommitted = true
		}
	}

	effectiveReclaim := contrib.becomesClosed || reclaimQueuedInputs
	if hostHooks != nil {
		if effectiveReclaim {
			if hostHooks.ClearDriverQueuesLocked != nil {
				hostHooks.ClearDriverQueuesLocked(cid)
			}
		} else if hostHooks.ClearDriverSteerQueuesLocked != nil {
			hostHooks.ClearDriverSteerQueuesLocked(cid)
		}
	}

	removeRefs := make([]string, 0, len(contrib.settledDelegationRefs)+len(contrib.outboundOpenRefs))
	removeRefs = append(removeRefs, contrib.settledDelegationRefs...)
	removeRefs = append(removeRefs, contrib.outboundOpenRefs...)
	if wg != nil && len(removeRefs) > 0 {
		wg.RemoveDelegationEdges(removeRefs)
	}

	return StopSettleSummary{
		ConversationID:        cid,
		Closed:                contrib.becomesClosed,
		CancelledInteractions: contrib.cancelledInteractions,
		SettledDelegationRefs: contrib.settledDelegationRefs,
		OutboundOpenRefs:      contrib.outboundOpenRefs,
		HasBusinessSettlement: contrib.hasBusinessSettlement,
		HasPreservedFollowUps: contrib.hasPreservedFollowUps,
		FinalCommitSeq:        finalCommitSeq,
	}, extraCommitted, nil
}

// ExecuteCancel cancels active work on targetID and its subtree bottom-up:
//   - Atomically checks existence (`404 conversation-not-found`) and optional strict descendant
//     ownership (`403 not-descendant`) under `SessionCore.mu`, penetrating closed intermediates;
//   - Skips already-closed or closing nodes;
//   - Aborts live drivers and compactions strictly outside `SessionCore.mu`;
//   - Commits bounded settlement per node (`closePermanently=false`), preserving `persistent`
//     targets as `idle` while auto-closing non-root `ephemeral` conversations;
//   - Stops background tasks outside `SessionCore.mu` and broadcasts waitGraph notifications.
func ExecuteCancel(
	ctx context.Context,
	core *host.SessionCore,
	wg *DependencyWaitGraph,
	hostHooks *CollaborationHost,
	targetID string,
	requiredAncestor string,
) (CancelResult, error) {
	if core == nil {
		return CancelResult{}, errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var subtree []string
	err := core.WithState(ctx, func(st *host.SessionState) error {
		if err := core.EnsureCompatibleLocked(st); err != nil {
			return err
		}
		ws := st.Journal.WorkingSet()
		if st.GetConversation(targetID) == nil {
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
		// Penetrate already-closed intermediates so live grandchildren are still cancelled!
		subtree = SubtreeIDsInRecords(ws, targetID, true)
		return nil
	})
	if err != nil {
		return CancelResult{}, err
	}

	// Bottom-up cancellation (deepest descendants first, target root last).
	reverseOrder := slices.Clone(subtree)
	slices.Reverse(reverseOrder)

	totalInteractions := 0
	var bgStopIDs []string

	for _, cid := range reverseOrder {
		var (
			skip            bool
			needAbortDriver bool
			needCancelComp  bool
		)
		err := core.WithState(ctx, func(st *host.SessionState) error {
			conv := st.GetConversation(cid)
			if conv == nil || st.IsConvRecordClosedOrClosing(cid, conv) {
				skip = true
				return nil
			}
			needAbortDriver = hostHooks.isDriverRunningLocked(st, cid)
			needCancelComp = hostHooks.isCompactionRunningLocked(st, cid)
			return nil
		})
		if err != nil {
			return CancelResult{}, err
		}
		if skip {
			continue
		}

		// Abort live driver & compaction strictly OUTSIDE SessionCore.mu.
		if needAbortDriver && hostHooks != nil && hostHooks.AbortDriver != nil {
			if err := hostHooks.AbortDriver(ctx, cid); err != nil {
				return CancelResult{}, err
			}
		}
		if needCancelComp && hostHooks != nil && hostHooks.CancelCompaction != nil {
			if err := hostHooks.CancelCompaction(ctx, cid); err != nil {
				return CancelResult{}, err
			}
		}

		// Commit bounded stop settlement under SessionCore.mu.
		var summary StopSettleSummary
		err = core.WithState(ctx, func(st *host.SessionState) error {
			conv := st.GetConversation(cid)
			if conv == nil || st.IsConvRecordClosedOrClosing(cid, conv) {
				skip = true
				return nil
			}
			s, err := SettleConversationForStopLocked(core, st, wg, hostHooks, cid, false, true, util.NowISO())
			if err != nil {
				return err
			}
			summary = s
			return nil
		})
		if err != nil {
			return CancelResult{}, err
		}
		if skip {
			continue
		}

		totalInteractions += summary.CancelledInteractions
		bgStopIDs = append(bgStopIDs, cid)
		if wg != nil {
			wg.Notify()
		}
	}

	if len(bgStopIDs) > 0 {
		stopBackgroundTasksUnlocked(ctx, core, hostHooks, bgStopIDs)
	}

	return CancelResult{
		TargetID:              targetID,
		CancelledIDs:          subtree,
		CancelledInteractions: totalInteractions,
	}, nil
}

func stopBackgroundTasksUnlocked(
	ctx context.Context,
	core *host.SessionCore,
	hostHooks *CollaborationHost,
	cids []string,
) {
	if len(cids) == 0 {
		return
	}
	if hostHooks != nil && hostHooks.StopBackgroundTasks != nil {
		_ = hostHooks.StopBackgroundTasks(ctx, cids)
		return
	}
	if core == nil {
		return
	}
	st, unlock := core.LockStateRaw()
	bg := st.Background
	unlock()
	if bg != nil {
		_ = bg.StopConversations(ctx, cids)
	}
}
