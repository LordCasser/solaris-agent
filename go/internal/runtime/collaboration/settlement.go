package collaboration

import (
	"cmp"
	"encoding/json"
	"maps"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/internal/records"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/internal/storage"
	"github.com/LordCasser/solaris-agent/go/internal/util"
)

// DelegationSettlementBatch holds the atomic journal changes and side-effect metadata
// produced by one delegation settlement point.
type DelegationSettlementBatch struct {
	Changes            []storage.Change
	SettledCallRefs    []string
	AffectedDelegators map[string]struct{}
}

// PausedDelegationSettlementBatch extends DelegationSettlementBatch with the request IDs of
// delegation-only `pending-directive` items selectively reclaimed on target pause (POSIX WUNTRACED).
type PausedDelegationSettlementBatch struct {
	DelegationChanges     []storage.Change
	DirectiveChanges      []storage.Change
	SettledCallRefs       []string
	ReclaimedDirectiveIDs map[string]struct{}
	AffectedDelegators    map[string]struct{}
}

// AllChanges returns the concatenated delegation + directive changes for single-batch commit.
func (b PausedDelegationSettlementBatch) AllChanges() []storage.Change {
	out := make([]storage.Change, 0, len(b.DelegationChanges)+len(b.DirectiveChanges))
	out = append(out, b.DelegationChanges...)
	out = append(out, b.DirectiveChanges...)
	return out
}

// RecoveryDelegationsInput describes the 4 recovery delegation classes encountered during Recover():
//  1. FailedTargetTurns: crashed running target turns `(targetCID, targetTurnID)` -> `failed(interrupted-by-crash)`;
//  2. ClosedTargets: recovery-closed ephemeral or already-closed targets -> `closed`;
//  3. DriftPausedTargets: targets entering `paused(implementation-drift)` -> POSIX `WUNTRACED` pause + selective directive reclaim;
//  4. LiveDelegatorTurns: delegator `(cid, turnID)` pairs still live after recovery; any remaining `queued`
//     delegation whose delegator turn is NOT live is orphaned -> `cancelled` + matching directive reclaimed.
type RecoveryDelegationsInput struct {
	FailedTargetTurns  map[[2]string]struct{}
	ClosedTargets      map[string]struct{}
	DriftPausedTargets map[string]string
	LiveDelegatorTurns map[[2]string]struct{}
	AlreadySettledRefs map[string]struct{}
}

// RecoveryDelegationsResult captures all recovery delegation and directive mutations.
type RecoveryDelegationsResult struct {
	Changes               []storage.Change
	SettledCallRefs       []string
	ReclaimedDirectiveIDs map[string]struct{}
	AffectedDelegators    map[string]struct{}
}

// loadDelegationsForTargetMap returns all `delegation:*` maps in workingSet targeting targetCID
// (optionally restricted to unsettled `queued` | `running`), sorted by `(createdAt, delegationRef)`.
func loadDelegationsForTargetMap(ws map[string]any, targetCID string, openOnly bool) []map[string]any {
	if len(ws) == 0 || targetCID == "" {
		return nil
	}
	var out []map[string]any
	for key, raw := range ws {
		if !strings.HasPrefix(key, records.DelegationPrefix) {
			continue
		}
		obj, ok := raw.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		if strField(obj, "targetConversationId") != targetCID {
			continue
		}
		status := records.DelegationStatus(strField(obj, "status"))
		if openOnly && !records.IsDelegationUnsettled(status) {
			continue
		}
		cloned := cloneMap(obj)
		if strField(cloned, "delegationRef") == "" {
			cloned["delegationRef"] = strings.TrimPrefix(key, records.DelegationPrefix)
		}
		out = append(out, cloned)
	}
	slices.SortFunc(out, func(a, b map[string]any) int {
		if c := cmp.Compare(strField(a, "createdAt"), strField(b, "createdAt")); c != 0 {
			return c
		}
		return cmp.Compare(strField(a, "delegationRef"), strField(b, "delegationRef"))
	})
	return out
}

func settleDelegationMap(
	orig map[string]any,
	status records.DelegationStatus,
	outcome records.DelegationOutcome,
	pauseReason string,
	stamp string,
) map[string]any {
	upd := cloneMap(orig)
	upd["status"] = string(status)
	upd["settledAt"] = stamp
	if status == records.DelegationStatusPaused && pauseReason != "" {
		upd["pauseReason"] = pauseReason
	} else {
		upd["pauseReason"] = nil
	}
	upd["outcome"] = outcomeToMap(outcome)
	return upd
}

func outcomeToMap(out records.DelegationOutcome) map[string]any {
	m := map[string]any{
		"status": string(out.Status),
	}
	if out.Summary != "" {
		m["summary"] = out.Summary
	}
	if out.Output != nil {
		m["output"] = util.DeepCloneJSON(out.Output)
	}
	if out.Error != nil {
		errMap := map[string]any{"code": out.Error.Code}
		if out.Error.Message != "" {
			errMap["message"] = out.Error.Message
		}
		m["error"] = errMap
	}
	if out.PauseReason != "" {
		m["pauseReason"] = out.PauseReason
	}
	return m
}

// ==================== 5 Formal Delegation Settlement Points ====================

// SettleTargetRunningDelegationChanges (Settlement Point 1) settles any open `running` delegation(s)
// bound to `(targetCID, targetTurnID)` when the target turn reaches terminal status
// (`completed` | `failed` | `cancelled` | `paused` | `closed`).
func SettleTargetRunningDelegationChanges(
	ws map[string]any,
	targetCID string,
	targetTurnID string,
	status records.DelegationStatus,
	outcome records.DelegationOutcome,
	stamp string,
) DelegationSettlementBatch {
	batch := DelegationSettlementBatch{
		AffectedDelegators: make(map[string]struct{}),
	}
	if len(ws) == 0 || targetCID == "" || targetTurnID == "" {
		return batch
	}
	if stamp == "" {
		stamp = util.NowISO()
	}
	pauseReason := ""
	if status == records.DelegationStatusPaused {
		pauseReason = outcome.PauseReason
	}

	for _, d := range loadDelegationsForTargetMap(ws, targetCID, true) {
		if strField(d, "status") != string(records.DelegationStatusRunning) {
			continue
		}
		if strField(d, "targetTurnId") != targetTurnID {
			continue
		}
		dref := strField(d, "delegationRef")
		upd := settleDelegationMap(d, status, outcome, pauseReason, stamp)
		batch.Changes = append(batch.Changes, storage.Change{
			ID:    records.DelegationKey(dref),
			Value: upd,
		})
		batch.SettledCallRefs = append(batch.SettledCallRefs, dref)
		if delegator := strField(d, "delegatorConversationId"); delegator != "" {
			batch.AffectedDelegators[delegator] = struct{}{}
		}
	}
	return batch
}

// SettleTargetPausedDelegationsChanges (Settlement Point 2 — POSIX `WUNTRACED`) atomically:
//  1. Settles ALL open (`running` and `queued`) delegations targeting targetCID to `status: "paused"`
//     with `pauseReason`;
//  2. Selectively cancels ONLY queued `conv:<targetCID>:pending-directive:*` items carrying a delegation
//     (`delegation` / `delegationRef`), preserving normal host `followUp` / `steer` directives untouched!
func SettleTargetPausedDelegationsChanges(
	ws map[string]any,
	targetCID string,
	pauseReason records.PauseReason,
	stamp string,
) PausedDelegationSettlementBatch {
	batch := PausedDelegationSettlementBatch{
		ReclaimedDirectiveIDs: make(map[string]struct{}),
		AffectedDelegators:    make(map[string]struct{}),
	}
	if len(ws) == 0 || targetCID == "" {
		return batch
	}
	if stamp == "" {
		stamp = util.NowISO()
	}
	pr := string(pauseReason)
	outcome := records.BuildTerminalDelegationOutcome(records.DelegationStatusPaused, "", "", pr)
	settledSet := make(map[string]struct{})

	for _, d := range loadDelegationsForTargetMap(ws, targetCID, true) {
		dref := strField(d, "delegationRef")
		if dref == "" {
			continue
		}
		if _, dup := settledSet[dref]; dup {
			continue
		}
		settledSet[dref] = struct{}{}
		upd := settleDelegationMap(d, records.DelegationStatusPaused, outcome, pr, stamp)
		batch.DelegationChanges = append(batch.DelegationChanges, storage.Change{
			ID:    records.DelegationKey(dref),
			Value: upd,
		})
		batch.SettledCallRefs = append(batch.SettledCallRefs, dref)
		if delegator := strField(d, "delegatorConversationId"); delegator != "" {
			batch.AffectedDelegators[delegator] = struct{}{}
		}
	}

	// Selectively reclaim ONLY delegation-carrying pending-directives; normal host followUps stay queued.
	for _, pd := range LoadQueuedPendingDirectives(ws, targetCID) {
		if PendingDirectiveDelegationRef(pd) == "" {
			continue
		}
		reqID := strField(pd, "requestId")
		tombstone := CompactCancelledPendingDirectiveMap(pd, stamp, cmp.Or(pr, "target-paused"))
		batch.DirectiveChanges = append(batch.DirectiveChanges, storage.Change{
			ID:    records.PendingDirectiveKey(targetCID, reqID),
			Value: tombstone,
		})
		batch.ReclaimedDirectiveIDs[reqID] = struct{}{}
	}

	return batch
}

// SettleClosedSubtreeDelegationsChanges (Settlement Point 3 — OTP `DOWN`) settles all remaining
// open (`queued` | `running`) delegations targeting any conversation in closingTargetSet to
// `status: "closed"`, skipping refs in alreadySettledRefs so a target turn's REAL terminal status
// (`completed` / `failed` / `cancelled`) is never clobbered.
func SettleClosedSubtreeDelegationsChanges(
	ws map[string]any,
	closingTargetSet map[string]struct{},
	alreadySettledRefs map[string]struct{},
	stamp string,
) DelegationSettlementBatch {
	batch := DelegationSettlementBatch{
		AffectedDelegators: make(map[string]struct{}),
	}
	if len(ws) == 0 || len(closingTargetSet) == 0 {
		return batch
	}
	if stamp == "" {
		stamp = util.NowISO()
	}
	outcome := records.BuildTerminalDelegationOutcome(records.DelegationStatusClosed, "", "", "")

	sortedTargets := slices.Sorted(maps.Keys(closingTargetSet))
	for _, tid := range sortedTargets {
		for _, d := range loadDelegationsForTargetMap(ws, tid, true) {
			dref := strField(d, "delegationRef")
			if dref == "" {
				continue
			}
			if _, skip := alreadySettledRefs[dref]; skip {
				continue
			}
			upd := settleDelegationMap(d, records.DelegationStatusClosed, outcome, "", stamp)
			batch.Changes = append(batch.Changes, storage.Change{
				ID:    records.DelegationKey(dref),
				Value: upd,
			})
			batch.SettledCallRefs = append(batch.SettledCallRefs, dref)
			if delegator := strField(d, "delegatorConversationId"); delegator != "" {
				batch.AffectedDelegators[delegator] = struct{}{}
			}
		}
	}
	return batch
}

// SettleReclaimedDelegationDirectivesChanges (Settlement Point 4) settles open (`queued` | `running`)
// delegations whose queued `pending-directive` items were reclaimed by `cancel` or
// `interrupt({ reclaimQueuedInputs: true })` to `status: "cancelled"` (`error.code = "cancelled"`).
func SettleReclaimedDelegationDirectivesChanges(
	ws map[string]any,
	reclaimedDirectives []map[string]any,
	alreadySettledRefs map[string]struct{},
	stamp string,
) DelegationSettlementBatch {
	batch := DelegationSettlementBatch{
		AffectedDelegators: make(map[string]struct{}),
	}
	if len(ws) == 0 || len(reclaimedDirectives) == 0 {
		return batch
	}
	if stamp == "" {
		stamp = util.NowISO()
	}
	outcome := records.BuildTerminalDelegationOutcome(records.DelegationStatusCancelled, "cancelled", "", "")
	seen := make(map[string]struct{})

	for _, pd := range reclaimedDirectives {
		dref := PendingDirectiveDelegationRef(pd)
		if dref == "" {
			continue
		}
		if _, skip := alreadySettledRefs[dref]; skip {
			continue
		}
		if _, dup := seen[dref]; dup {
			continue
		}
		raw, ok := ws[records.DelegationKey(dref)].(map[string]any)
		if !ok || raw == nil {
			continue
		}
		if !records.IsDelegationUnsettled(records.DelegationStatus(strField(raw, "status"))) {
			continue
		}
		seen[dref] = struct{}{}
		upd := settleDelegationMap(raw, records.DelegationStatusCancelled, outcome, "", stamp)
		batch.Changes = append(batch.Changes, storage.Change{
			ID:    records.DelegationKey(dref),
			Value: upd,
		})
		batch.SettledCallRefs = append(batch.SettledCallRefs, dref)
		if delegator := strField(raw, "delegatorConversationId"); delegator != "" {
			batch.AffectedDelegators[delegator] = struct{}{}
		}
	}
	return batch
}

// RecoverOrphanedDelegationsChanges (Settlement Point 5 — 4-Class Recovery) handles all 4
// formal delegation crash-recovery classes in deterministic precedence order without clobbering
// more-specific terminal outcomes:
//  1. Crashed running target turns -> `failed` (`error.code = "interrupted-by-crash"`);
//  2. Drift-paused targets -> POSIX `WUNTRACED` `paused(pauseReason)` + selective delegation directive reclaim;
//  3. Closed / recovery-closed ephemeral targets -> OTP `DOWN` `closed`;
//  4. Remaining orphaned `queued` delegations whose owning delegator turn is no longer live ->
//     `cancelled` (`error.code = "cancelled"`) + reclaim matching queued `pending-directive`.
func RecoverOrphanedDelegationsChanges(
	ws map[string]any,
	input RecoveryDelegationsInput,
	stamp string,
) RecoveryDelegationsResult {
	res := RecoveryDelegationsResult{
		ReclaimedDirectiveIDs: make(map[string]struct{}),
		AffectedDelegators:    make(map[string]struct{}),
	}
	if len(ws) == 0 {
		return res
	}
	if stamp == "" {
		stamp = util.NowISO()
	}

	settledSet := make(map[string]struct{}, len(input.AlreadySettledRefs))
	for ref := range input.AlreadySettledRefs {
		settledSet[ref] = struct{}{}
	}
	recordSettled := func(batch DelegationSettlementBatch) {
		res.Changes = append(res.Changes, batch.Changes...)
		for _, ref := range batch.SettledCallRefs {
			settledSet[ref] = struct{}{}
			res.SettledCallRefs = append(res.SettledCallRefs, ref)
		}
		for d := range batch.AffectedDelegators {
			res.AffectedDelegators[d] = struct{}{}
		}
	}

	// Class 1: Crashed running target turns -> failed(interrupted-by-crash).
	if len(input.FailedTargetTurns) > 0 {
		pairs := make([][2]string, 0, len(input.FailedTargetTurns))
		for p := range input.FailedTargetTurns {
			pairs = append(pairs, p)
		}
		slices.SortFunc(pairs, func(a, b [2]string) int {
			if c := cmp.Compare(a[0], b[0]); c != 0 {
				return c
			}
			return cmp.Compare(a[1], b[1])
		})
		crashOutcome := records.BuildTerminalDelegationOutcome(
			records.DelegationStatusFailed,
			"interrupted-by-crash",
			"Target turn was interrupted by process crash.",
			"",
		)
		for _, pair := range pairs {
			b := SettleTargetRunningDelegationChanges(
				ws,
				pair[0],
				pair[1],
				records.DelegationStatusFailed,
				crashOutcome,
				stamp,
			)
			// Filter out any already settled ref.
			for _, ch := range b.Changes {
				ref := strings.TrimPrefix(ch.ID, records.DelegationPrefix)
				if _, skip := settledSet[ref]; skip {
					continue
				}
				settledSet[ref] = struct{}{}
				res.Changes = append(res.Changes, ch)
				res.SettledCallRefs = append(res.SettledCallRefs, ref)
			}
			for d := range b.AffectedDelegators {
				res.AffectedDelegators[d] = struct{}{}
			}
		}
	}

	// Class 2 (precedence before generic closed): Drift-paused targets -> POSIX WUNTRACED.
	if len(input.DriftPausedTargets) > 0 {
		for _, tid := range slices.Sorted(maps.Keys(input.DriftPausedTargets)) {
			pr := records.PauseReason(cmp.Or(input.DriftPausedTargets[tid], string(records.PauseReasonImplementationDrift)))
			pb := SettleTargetPausedDelegationsChanges(ws, tid, pr, stamp)
			for _, ch := range pb.DelegationChanges {
				ref := strings.TrimPrefix(ch.ID, records.DelegationPrefix)
				if _, skip := settledSet[ref]; skip {
					continue
				}
				settledSet[ref] = struct{}{}
				res.Changes = append(res.Changes, ch)
				res.SettledCallRefs = append(res.SettledCallRefs, ref)
			}
			res.Changes = append(res.Changes, pb.DirectiveChanges...)
			for rid := range pb.ReclaimedDirectiveIDs {
				res.ReclaimedDirectiveIDs[rid] = struct{}{}
			}
			for d := range pb.AffectedDelegators {
				res.AffectedDelegators[d] = struct{}{}
			}
		}
	}

	// Class 3: Closed or recovery-closed ephemeral targets -> OTP DOWN (`closed`).
	closingSet := make(map[string]struct{}, len(input.ClosedTargets))
	for cid := range input.ClosedTargets {
		closingSet[cid] = struct{}{}
	}
	for key, raw := range ws {
		if !strings.HasPrefix(key, records.ConversationPrefix) {
			continue
		}
		if obj, ok := raw.(map[string]any); ok && obj != nil &&
			strField(obj, "lifecycle") == string(records.LifecycleClosed) {
			cid := cmp.Or(strField(obj, "conversationId"), strings.TrimPrefix(key, records.ConversationPrefix))
			if cid != "" {
				closingSet[cid] = struct{}{}
			}
		}
	}
	if len(closingSet) > 0 {
		recordSettled(SettleClosedSubtreeDelegationsChanges(ws, closingSet, settledSet, stamp))
	}

	// Class 4: Remaining orphaned `queued` delegations whose owning delegator turn is no longer alive.
	isDelegatorLive := func(delegatorCID, delegatorTurnID string) bool {
		if delegatorCID == "" || delegatorTurnID == "" {
			return false
		}
		if input.LiveDelegatorTurns != nil {
			_, ok := input.LiveDelegatorTurns[[2]string{delegatorCID, delegatorTurnID}]
			return ok
		}
		if _, closed := closingSet[delegatorCID]; closed {
			return false
		}
		conv, ok := ws[records.ConversationKey(delegatorCID)].(map[string]any)
		if !ok || conv == nil {
			return false
		}
		return strField(conv, "lifecycle") == string(records.LifecycleActive) &&
			strField(conv, "activeTurnId") == delegatorTurnID
	}

	cancelOutcome := records.BuildTerminalDelegationOutcome(records.DelegationStatusCancelled, "cancelled", "", "")
	orphanedRefs := make(map[string]string) // ref -> targetCID
	keys := slices.Sorted(maps.Keys(ws))
	for _, key := range keys {
		if !strings.HasPrefix(key, records.DelegationPrefix) {
			continue
		}
		d, ok := ws[key].(map[string]any)
		if !ok || d == nil {
			continue
		}
		if strField(d, "status") != string(records.DelegationStatusQueued) {
			continue
		}
		dref := cmp.Or(strField(d, "delegationRef"), strings.TrimPrefix(key, records.DelegationPrefix))
		if _, skip := settledSet[dref]; skip {
			continue
		}
		delegatorCID := strField(d, "delegatorConversationId")
		delegatorTID := strField(d, "delegatorTurnId")
		if isDelegatorLive(delegatorCID, delegatorTID) {
			continue
		}
		settledSet[dref] = struct{}{}
		upd := settleDelegationMap(d, records.DelegationStatusCancelled, cancelOutcome, "", stamp)
		res.Changes = append(res.Changes, storage.Change{
			ID:    records.DelegationKey(dref),
			Value: upd,
		})
		res.SettledCallRefs = append(res.SettledCallRefs, dref)
		if delegatorCID != "" {
			res.AffectedDelegators[delegatorCID] = struct{}{}
		}
		if tcid := strField(d, "targetConversationId"); tcid != "" {
			orphanedRefs[dref] = tcid
		}
	}

	// Reclaim matching queued pending-directives for Class 4 orphaned delegations.
	if len(orphanedRefs) > 0 {
		targetSet := make(map[string]struct{}, len(orphanedRefs))
		for _, tcid := range orphanedRefs {
			targetSet[tcid] = struct{}{}
		}
		for _, tcid := range slices.Sorted(maps.Keys(targetSet)) {
			for _, pd := range LoadQueuedPendingDirectives(ws, tcid) {
				reqID := strField(pd, "requestId")
				if _, alreadyReclaimed := res.ReclaimedDirectiveIDs[reqID]; alreadyReclaimed {
					continue
				}
				dref := PendingDirectiveDelegationRef(pd)
				if _, isOrphan := orphanedRefs[dref]; !isOrphan {
					continue
				}
				tombstone := CompactCancelledPendingDirectiveMap(pd, stamp, "delegator-orphaned")
				res.Changes = append(res.Changes, storage.Change{
					ID:    records.PendingDirectiveKey(tcid, reqID),
					Value: tombstone,
				})
				res.ReclaimedDirectiveIDs[reqID] = struct{}{}
			}
		}
	}

	return res
}

// ==================== Zero-Pread O(turn delegations) Queries ====================

// CollectDelegatorTurnOpenCallRefs returns unsettled (`queued` | `running`) delegation callRefs
// owned by `(delegatorCID, delegatorTurnID)` using `Journal.CollectOutboundUnsettledDelegationRefs`
// (O(turn delegations), zero pread). Used for QNX late-reply isolation on turn exit.
func CollectDelegatorTurnOpenCallRefs(j *storage.Journal, delegatorCID, delegatorTurnID string) []string {
	if j == nil || delegatorCID == "" || delegatorTurnID == "" {
		return nil
	}
	return j.CollectOutboundUnsettledDelegationRefs(delegatorCID, delegatorTurnID)
}

// CollectUndeliveredSettledDelegations returns settled, undelivered, unobserved delegations owned
// by `(delegatorCID, delegatorTurnID)` in deterministic `(settledAt ?? createdAt ASC, delegationRef ASC)`
// order using `Journal.LoadTurnDelegations` (O(turn delegations), zero historical pread).
func CollectUndeliveredSettledDelegations(
	j *storage.Journal,
	delegatorCID string,
	delegatorTurnID string,
) ([]*records.DelegationRecord, error) {
	if j == nil || delegatorCID == "" || delegatorTurnID == "" {
		return nil, nil
	}
	all, err := j.LoadTurnDelegations(delegatorCID, delegatorTurnID)
	if err != nil {
		return nil, err
	}
	var out []*records.DelegationRecord
	for _, d := range all {
		if !records.IsDelegationUnsettled(d.Status) && !d.DeliveredToDelegator && !d.ObservedByDelegator {
			out = append(out, d)
		}
	}
	slices.SortFunc(out, func(a, b *records.DelegationRecord) int {
		ta := a.CreatedAt
		if a.SettledAt != nil && *a.SettledAt != "" {
			ta = *a.SettledAt
		}
		tb := b.CreatedAt
		if b.SettledAt != nil && *b.SettledAt != "" {
			tb = *b.SettledAt
		}
		if c := cmp.Compare(ta, tb); c != 0 {
			return c
		}
		return cmp.Compare(a.DelegationRef, b.DelegationRef)
	})
	return out, nil
}

// HasUnseenSettledDelegationForTargets reports whether `(callerCID, callerTurnID)` has at least
// one settled, undelivered, unobserved delegation targeting any ID in targetIDs (O(turn delegations),
// zero historical pread). Wakes `conversation_observe({ wait: true })` even when the target
// immediately began a subsequent turn.
func HasUnseenSettledDelegationForTargets(
	j *storage.Journal,
	callerCID string,
	callerTurnID string,
	targetIDs []string,
) bool {
	if j == nil || callerCID == "" || callerTurnID == "" || len(targetIDs) == 0 {
		return false
	}
	unseen, err := j.LoadUnseenSettledDelegationsForTurn(callerCID, callerTurnID)
	if err != nil || len(unseen) == 0 {
		return false
	}
	targets := make(map[string]struct{}, len(targetIDs))
	for _, t := range targetIDs {
		targets[t] = struct{}{}
	}
	for _, d := range unseen {
		if _, ok := targets[d.TargetConversationID]; ok {
			return true
		}
	}
	return false
}

// ==================== POSIX SIGTTIN Strict Non-Empty Transitive HITL Predicate ====================

// IsDelegationHitlBlocked evaluates the POSIX `SIGTTIN` strict non-empty transitive HITL-wait
// predicate for an open (`queued` | `running`) delegation `d`:
//
// Returns true iff `d` is unsettled, its target `C` is `active`, AND either:
//  1. `C` itself currently has `>= 1` pending `interaction:*` (`ask_user` or `tool_approval`) in workingSet; OR
//  2. `C` is currently in CompletionGate Step ② (`isInDelegationGateWait(C) == true`), has a **non-empty**
//     set of unsettled outbound delegations on `(C, C.activeTurnId)`, and **every** child delegation
//     recursively satisfies `IsDelegationHitlBlocked`.
//
// Uses DFS with `visited` backtracking (`delete(visited, targetCID)` on unwind) so diamond graphs
// (`P -> C1 -> G`, `P -> C2 -> G`) NEVER poison sibling branch evaluations with stale visited entries.
func IsDelegationHitlBlocked(
	j *storage.Journal,
	d *records.DelegationRecord,
	isInDelegationGateWait func(cid string) bool,
	visited map[string]struct{},
) bool {
	if j == nil || d == nil || !records.IsDelegationUnsettled(d.Status) {
		return false
	}
	targetCID := d.TargetConversationID
	if targetCID == "" {
		return false
	}
	if visited == nil {
		visited = make(map[string]struct{})
	}
	if _, seen := visited[targetCID]; seen {
		return false
	}

	ws := j.WorkingSet()
	targetConv, ok := ws[records.ConversationKey(targetCID)].(map[string]any)
	if !ok || targetConv == nil || strField(targetConv, "lifecycle") != string(records.LifecycleActive) {
		return false
	}

	if hasPendingInteractionInWS(ws, targetCID) {
		return true
	}

	if isInDelegationGateWait == nil || !isInDelegationGateWait(targetCID) {
		return false
	}
	activeTurnID := strField(targetConv, "activeTurnId")
	if activeTurnID == "" {
		return false
	}

	children, err := j.LoadTurnDelegations(targetCID, activeTurnID)
	if err != nil {
		return false
	}
	var openChildren []*records.DelegationRecord
	for _, child := range children {
		if records.IsDelegationUnsettled(child.Status) {
			openChildren = append(openChildren, child)
		}
	}
	// Strict non-empty universal quantifier: empty open set MUST return false.
	if len(openChildren) == 0 {
		return false
	}

	visited[targetCID] = struct{}{}
	defer delete(visited, targetCID)

	for _, child := range openChildren {
		if !IsDelegationHitlBlocked(j, child, isInDelegationGateWait, visited) {
			return false
		}
	}
	return true
}

func hasPendingInteractionInWS(ws map[string]any, cid string) bool {
	for key, raw := range ws {
		if !strings.HasPrefix(key, records.InteractionPrefix) {
			continue
		}
		obj, ok := raw.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		if strField(obj, "status") == string(records.InteractionStatusPending) &&
			strField(obj, "conversationId") == cid {
			return true
		}
	}
	return false
}

// ==================== Native Event Builders, Observed Marking & Graph Sync ====================

// BuildDelegationAssignedEventMessage constructs the native `role: "event"` (`event: "delegation_assigned"`)
// message written at the start of a dedicated delegated target turn.
func BuildDelegationAssignedEventMessage(
	index uint64,
	delegationRef string,
	fromConversationID string,
	fromTurnID string,
	prompt string,
	artifactRefs []string,
	turnID string,
	requestID string,
	createdAt string,
) map[string]any {
	payload := map[string]any{
		"delegationRef":      delegationRef,
		"fromConversationId": fromConversationID,
		"prompt":             prompt,
	}
	if len(artifactRefs) > 0 {
		payload["artifactRefs"] = slices.Clone(artifactRefs)
	}
	contentBytes, _ := util.MarshalNoEscape(payload)

	meta := map[string]any{
		"delegationRef":      delegationRef,
		"fromConversationId": fromConversationID,
	}
	if fromTurnID != "" {
		meta["fromTurnId"] = fromTurnID
	}
	if len(artifactRefs) > 0 {
		meta["artifactRefs"] = slices.Clone(artifactRefs)
	}

	msg := map[string]any{
		"index":     index,
		"role":      "event",
		"event":     records.EventDelegationAssigned,
		"content":   string(contentBytes),
		"meta":      meta,
		"createdAt": cmp.Or(createdAt, util.NowISO()),
	}
	if turnID != "" {
		msg["turnId"] = turnID
	}
	if requestID != "" {
		msg["requestId"] = requestID
	}
	return msg
}

// BuildDelegationSettledEventMessage constructs the native `role: "event"` (`event: "delegation_settled"`)
// message materialized into the delegator conversation at BoundaryCommit / CompletionGate.
func BuildDelegationSettledEventMessage(
	index uint64,
	d *records.DelegationRecord,
	turnID string,
	requestID string,
	createdAt string,
) map[string]any {
	payload := map[string]any{
		"delegationRef":        d.DelegationRef,
		"kind":                 string(d.Kind),
		"targetConversationId": d.TargetConversationID,
		"status":               string(d.Status),
	}
	if d.TargetTurnID != nil && *d.TargetTurnID != "" {
		payload["targetTurnId"] = *d.TargetTurnID
	}
	if d.PauseReason != nil && *d.PauseReason != "" {
		payload["pauseReason"] = *d.PauseReason
	}
	if d.SettledAt != nil && *d.SettledAt != "" {
		payload["settledAt"] = *d.SettledAt
	}
	if d.Outcome != nil {
		payload["outcome"] = outcomeToMap(*d.Outcome)
	}
	contentBytes, _ := util.MarshalNoEscape(payload)

	meta := map[string]any{
		"delegationRef":        d.DelegationRef,
		"targetConversationId": d.TargetConversationID,
		"status":               string(d.Status),
	}
	if d.TargetTurnID != nil && *d.TargetTurnID != "" {
		meta["targetTurnId"] = *d.TargetTurnID
	}
	if d.PauseReason != nil && *d.PauseReason != "" {
		meta["pauseReason"] = *d.PauseReason
	}

	msg := map[string]any{
		"index":     index,
		"role":      "event",
		"event":     records.EventDelegationSettled,
		"content":   string(contentBytes),
		"meta":      meta,
		"createdAt": cmp.Or(createdAt, util.NowISO()),
	}
	if turnID != "" {
		msg["turnId"] = turnID
	}
	if requestID != "" {
		msg["requestId"] = requestID
	}
	return msg
}

// BuildDelegationSettledDeliveries collects undelivered settled delegations for `(delegatorCID, delegatorTurnID)`
// and returns:
//   - `msgChanges`: one native `role: "event"` (`delegation_settled`) message per undelivered delegation;
//   - `delegationChanges`: matching `delegation:<ref>` updates with `deliveredToDelegator = true`;
//   - `nextIndex`: updated message cursor.
func BuildDelegationSettledDeliveries(
	j *storage.Journal,
	delegatorCID string,
	delegatorTurnID string,
	nextMsgIndex uint64,
	requestID string,
	stamp string,
) (msgChanges []storage.Change, delegationChanges []storage.Change, nextIndex uint64, err error) {
	undelivered, err := CollectUndeliveredSettledDelegations(j, delegatorCID, delegatorTurnID)
	if err != nil || len(undelivered) == 0 {
		return nil, nil, nextMsgIndex, err
	}
	if stamp == "" {
		stamp = util.NowISO()
	}

	ws := j.WorkingSet()
	cursor := nextMsgIndex
	msgChanges = make([]storage.Change, 0, len(undelivered))
	delegationChanges = make([]storage.Change, 0, len(undelivered))

	for _, d := range undelivered {
		msg := BuildDelegationSettledEventMessage(cursor, d, delegatorTurnID, requestID, stamp)
		msgChanges = append(msgChanges, storage.Change{
			ID:    records.MessageKey(delegatorCID, cursor),
			Value: msg,
		})
		cursor++

		upd := delegationRecordWithFlags(ws, d, true, d.ObservedByDelegator)
		delegationChanges = append(delegationChanges, storage.Change{
			ID:    records.DelegationKey(d.DelegationRef),
			Value: upd,
		})
	}
	return msgChanges, delegationChanges, cursor, nil
}

// MarkObservedDelegationsChanges builds `delegation:<ref>` updates setting `observedByDelegator = true`
// ONLY for settled delegations owned by `(callerCID, callerTurnID)` whose exact `targetTurnId` is
// demonstrably shown as settled in observeItems (i.e. `item.LastTurnID == *d.TargetTurnID` and
// `item.LastTurnStatus != "running" || item.Lifecycle == "paused"`).
//
// Delegations without `targetTurnId` (e.g., settled while queued) are marked when the observed
// target item is non-active (`idle` / `paused` / `closed`).
// Callers MUST NOT invoke this on timed-out or cancelled observe receipts.
func MarkObservedDelegationsChanges(
	j *storage.Journal,
	callerCID string,
	callerTurnID string,
	observeItems []ObserveItem,
) ([]storage.Change, error) {
	if j == nil || callerCID == "" || callerTurnID == "" || len(observeItems) == 0 {
		return nil, nil
	}
	unseen, err := j.LoadUnseenSettledDelegationsForTurn(callerCID, callerTurnID)
	if err != nil || len(unseen) == 0 {
		return nil, err
	}

	byTarget := make(map[string]ObserveItem, len(observeItems))
	for _, it := range observeItems {
		byTarget[it.ConversationID] = it
	}

	ws := j.WorkingSet()
	var changes []storage.Change
	for _, d := range unseen {
		item, ok := byTarget[d.TargetConversationID]
		if !ok {
			continue
		}
		matched := false
		if d.TargetTurnID != nil && *d.TargetTurnID != "" {
			if item.LastTurnID == *d.TargetTurnID &&
				(item.LastTurnStatus != "running" || item.Lifecycle == string(records.LifecyclePaused)) {
				matched = true
			}
		} else if item.Lifecycle != string(records.LifecycleActive) {
			matched = true
		}
		if !matched {
			continue
		}
		upd := delegationRecordWithFlags(ws, d, d.DeliveredToDelegator, true)
		changes = append(changes, storage.Change{
			ID:    records.DelegationKey(d.DelegationRef),
			Value: upd,
		})
	}
	return changes, nil
}

func delegationRecordWithFlags(ws map[string]any, d *records.DelegationRecord, delivered, observed bool) map[string]any {
	if raw, ok := ws[records.DelegationKey(d.DelegationRef)].(map[string]any); ok && raw != nil {
		upd := cloneMap(raw)
		upd["deliveredToDelegator"] = delivered
		upd["observedByDelegator"] = observed
		return upd
	}
	raw, _ := util.MarshalNoEscape(d)
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	if m == nil {
		m = map[string]any{"delegationRef": d.DelegationRef}
	}
	m["deliveredToDelegator"] = delivered
	m["observedByDelegator"] = observed
	return m
}

// MaterializeStagedEventsIntoChanges converts all `stagedEvents` stored on conv into durable
// `role: "event"` messages starting at `conv.messageCount`, clears `conv.stagedEvents = []`,
// advances `conv.messageCount`, and returns the number of materialized events.
func MaterializeStagedEventsIntoChanges(
	cid string,
	conv map[string]any,
	turnID string,
	requestID string,
	stamp string,
	changes *[]storage.Change,
) int {
	if conv == nil || changes == nil {
		return 0
	}
	staged, ok := conv["stagedEvents"].([]any)
	if !ok || len(staged) == 0 {
		return 0
	}
	if stamp == "" {
		stamp = util.NowISO()
	}
	cursor, _ := util.ParseSafeNonNegInt(conv["messageCount"])
	count := 0
	for _, raw := range staged {
		ev, ok := raw.(map[string]any)
		if !ok || ev == nil {
			continue
		}
		msg := map[string]any{
			"index":     cursor,
			"role":      "event",
			"event":     strField(ev, "event"),
			"content":   strField(ev, "content"),
			"createdAt": cmp.Or(strField(ev, "createdAt"), stamp),
		}
		if m, ok := ev["meta"].(map[string]any); ok && len(m) > 0 {
			msg["meta"] = cloneMap(m)
		}
		if p, ok := ev["parts"].([]any); ok && len(p) > 0 {
			msg["parts"] = util.DeepCloneJSON(p)
		}
		if turnID != "" {
			msg["turnId"] = turnID
		}
		if requestID != "" {
			msg["requestId"] = requestID
		}
		*changes = append(*changes, storage.Change{
			ID:    records.MessageKey(cid, cursor),
			Value: msg,
		})
		cursor++
		count++
	}
	conv["stagedEvents"] = []any{}
	conv["messageCount"] = cursor
	return count
}

// SyncWaitGraphAndNotify removes settledRefs from waitGraph (or resyncs from st when settledRefs is nil)
// and wakes any waitGraph / SessionCore waiters. MUST be invoked respecting `SessionCore.mu -> DependencyWaitGraph.mu`.
// Notice: `wg.Notify()` / `core.NotifyStateChange()` are safe to invoke outside `wg.mu`.
func SyncWaitGraphAndNotify(
	core *host.SessionCore,
	wg *DependencyWaitGraph,
	st *host.SessionState,
	settledRefs []string,
) {
	if wg != nil {
		if settledRefs != nil {
			wg.RemoveDelegationEdges(settledRefs)
		} else if st != nil {
			wg.SyncDelegationEdgesFromState(st)
		}
		wg.Notify()
	}
	if core != nil {
		core.NotifyStateChange()
	}
}
