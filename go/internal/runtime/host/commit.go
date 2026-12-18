package host

import (
	"cmp"
	"maps"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const (
	// BoundedSettlementChunkBytes is the target physical JSONL row ceiling (512 KiB) for
	// bounded single-batch vs recoverable chunked close, cancel, ephemeral auto-close, and
	// crash-recovery commits (well below storage.MaxRecordBytes = 1 MiB).
	BoundedSettlementChunkBytes = 524_288

	// BoundedSettlementOverheadReserve reserves byte headroom for the JSONL batch envelope
	// plus timeline `node:*` / `branch:*` / `current` / `point:*` / `binding` records so
	// every emitted JSONL line remains strictly <= BoundedSettlementChunkBytes.
	BoundedSettlementOverheadReserve = 4_096
)

// CommitOptions configures CommitWithTimelineLocked.
type CommitOptions struct {
	EmitSafePoint   bool
	PointReason     string
	FallbackReasons map[string]string
	NoTimelineNode  bool
	InitialBranchID string
	SkipBindingSync bool
}

// PairedReceiptGroup keeps every unpaired tool cancel receipt (`conv:<tid>:msg:<idx>`)
// in the exact same atomic chunk as its matching `conversation:<tid>.messageCount` update
// (BoundedSettlementPlan Invariant 2).
//
// When HasStagedEventReceipts is true, Receipts[StagedEventReceiptOffset:] are materialized
// `role: "event"` messages corresponding 1:1 in order to ConversationTemplate["stagedEvents"];
// each flushed Phase 2 chunk drops the already-materialized prefix from `stagedEvents` so
// intermediate batches stay compact, crash-idempotent, and never pair `idle` with non-empty
// `stagedEvents`.
type PairedReceiptGroup struct {
	Receipts                 []storage.Change
	ConversationTemplate     map[string]any
	HasStagedEventReceipts   bool
	StagedEventReceiptOffset int
}

// SubtreeCloseIntent identifies an explicit subtree termination that must persist a durable
// `subtree-close:<targetId>` barrier across multi-batch chunked settlement.
type SubtreeCloseIntent struct {
	TargetConversationID string
	StartedAt            string
}

// BoundedSettlementPlan describes a structured settlement committed as one atomic batch when
// total serialized payload fits within `BoundedSettlementChunkBytes - BoundedSettlementOverheadReserve`,
// or otherwise as deterministic `<= 512 KiB` recoverable chunks obeying all 3 atomicity invariants:
//  1. Phase1CloseSeals commits first (with `subtree-close:<targetId>` intent, target root
//     close seal, and displaced foreground reset atomically in Batch 1).
//  2. Each PairedReceiptGroup keeps every `conv:<tid>:msg:<idx>` receipt in the exact same
//     atomic batch as its matching `conversation:<tid>.messageCount` update.
//  3. FinalOnlyChanges, `subtree-close:<targetId>` completion (`status: "completed"`),
//     optional FinalDirectiveReceipt (stamped with the final batch's exact commitSeq), and
//     optional safe point commit strictly in the final batch.
type BoundedSettlementPlan struct {
	Phase1CloseSeals          []storage.Change
	Phase2PairedReceiptGroups []PairedReceiptGroup
	Phase3Settlements         []storage.Change
	FinalOnlyChanges          []storage.Change
	ChunkedSubtreeCloseIntent *SubtreeCloseIntent
	FinalDirectiveReceipt     *storage.Change
	EmitSafePoint             bool
	PointReason               string
	FallbackReasons           map[string]string
}

// IsEmpty reports whether the settlement plan carries no mutations.
func (p BoundedSettlementPlan) IsEmpty() bool {
	return len(p.Phase1CloseSeals) == 0 &&
		len(p.Phase2PairedReceiptGroups) == 0 &&
		len(p.Phase3Settlements) == 0 &&
		len(p.FinalOnlyChanges) == 0 &&
		p.FinalDirectiveReceipt == nil
}

// IsPointReadyWithOverlayLocked performs a zero-pread quiescence check overlaying pending
// mutations on top of st.Journal.WorkingSet() and SecondaryMetaIndex:
//   - ALL active-branch non-closed conversations MUST have `lifecycle == "idle"` (closed allowed);
//   - ZERO non-empty `stagedEvents` on any conversation;
//   - ZERO queued `conv:*:pending-directive:*` records;
//   - ZERO queued `conv:*:inbox:*` records with `wake == "always"` (or omitted default wake);
//   - ZERO `delegation:*` records with `status ∈ {"queued", "running"}`;
//   - ZERO `subtree-close:*` records with `status == "closing"`;
//   - ZERO `subtree-reparent:*` records with `status == "reparenting"`;
//   - ZERO `interaction:*` records with `status == "pending"`;
//   - ZERO running `conv:*:turn:*`, running `call:*`, pending `attempt:*`, running `sideband:*`;
//   - ZERO unpaired `assistant.toolCalls` across active-branch conversations.
func (c *SessionCore) IsPointReadyWithOverlayLocked(st *SessionState, overlay map[string]any) bool {
	if st == nil || st.Journal == nil {
		return false
	}
	return IsPointReadyWithOverlay(st.Journal, overlay)
}

// IsPointReadyWithOverlay evaluates zero-pread session quiescence over journal's workingSet
// and SecondaryMetaIndex overlaid with overlay (nil overlay inspects committed state only).
func IsPointReadyWithOverlay(journal *storage.Journal, overlay map[string]any) bool {
	if journal == nil {
		return false
	}

	ws := journal.WorkingSet()
	normOverlay := make(map[string]any, len(overlay))
	for k, v := range overlay {
		normOverlay[k] = normalizeOverlayValue(v)
	}

	convIDs := make(map[string]struct{})
	for key, raw := range ws {
		if _, overridden := normOverlay[key]; overridden {
			continue
		}
		obj, ok := raw.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		if !checkPointReadyEntry(key, obj, convIDs) {
			return false
		}
	}
	for key, raw := range normOverlay {
		obj, ok := raw.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		if !checkPointReadyEntry(key, obj, convIDs) {
			return false
		}
	}

	// Check unpaired assistant.toolCalls across all conversations using SecondaryMetaIndex (0 pread)
	// overlaid with any pending message changes in normOverlay.
	msgOverlays := make(map[string]map[uint64]any)
	for key, val := range normOverlay {
		if cid, idx, ok := records.ParseMessageKey(key); ok {
			if msgOverlays[cid] == nil {
				msgOverlays[cid] = make(map[uint64]any)
			}
			msgOverlays[cid][idx] = val
		}
	}

	for cid := range convIDs {
		openRefs := make(map[string]struct{})
		baseSlots := journal.ActiveConversationMessagesMeta(cid)
		baseByIdx := make(map[uint64]storage.MsgSlot, len(baseSlots))
		idxSet := make(map[uint64]struct{}, len(baseSlots)+len(msgOverlays[cid]))
		for _, slot := range baseSlots {
			baseByIdx[slot.Meta.Index] = slot
			idxSet[slot.Meta.Index] = struct{}{}
		}
		ov := msgOverlays[cid]
		for idx := range ov {
			idxSet[idx] = struct{}{}
		}

		for _, idx := range slices.Sorted(maps.Keys(idxSet)) {
			if ovVal, exists := ov[idx]; exists {
				ovObj, ok := ovVal.(map[string]any)
				if !ok || ovObj == nil {
					continue
				}
				switch ovObj["role"] {
				case "assistant":
					if tcs, ok := ovObj["toolCalls"].([]any); ok {
						for _, item := range tcs {
							if tc, ok := item.(map[string]any); ok {
								ref, _ := tc["callRef"].(string)
								if ref == "" {
									ref, _ = tc["id"].(string)
								}
								if ref != "" {
									openRefs[ref] = struct{}{}
								}
							}
						}
					}
				case "tool":
					ref, _ := ovObj["callRef"].(string)
					if ref == "" {
						ref, _ = ovObj["callId"].(string)
					}
					if ref != "" {
						delete(openRefs, ref)
					}
				}
			} else if slot, exists := baseByIdx[idx]; exists {
				switch slot.Meta.Role {
				case "assistant":
					for _, ref := range slot.Meta.AssistantToolCallRefs {
						openRefs[ref] = struct{}{}
					}
				case "tool":
					if ref := cmp.Or(slot.Meta.CallRef, slot.Meta.CallID); ref != "" {
						delete(openRefs, ref)
					}
				}
			}
		}
		if len(openRefs) > 0 {
			return false
		}
	}
	return true
}

func checkPointReadyEntry(key string, val map[string]any, convIDs map[string]struct{}) bool {
	status, _ := val["status"].(string)
	switch {
	case strings.HasPrefix(key, records.ConversationPrefix):
		lc, _ := val["lifecycle"].(string)
		if lc != string(records.LifecycleIdle) && lc != string(records.LifecycleClosed) {
			return false
		}
		if hasNonEmptySlice(val["stagedEvents"]) {
			return false
		}
		cid, _ := val["conversationId"].(string)
		cid = cmp.Or(cid, strings.TrimPrefix(key, records.ConversationPrefix))
		if cid != "" {
			convIDs[cid] = struct{}{}
		}
	case strings.HasPrefix(key, records.DelegationPrefix):
		if records.IsDelegationUnsettled(records.DelegationStatus(status)) {
			return false
		}
	case strings.HasPrefix(key, records.SubtreeClosePrefix):
		if status == string(records.SubtreeCloseClosing) {
			return false
		}
	case strings.HasPrefix(key, records.SubtreeReparentPrefix):
		if status == string(records.SubtreeReparentReparenting) {
			return false
		}
	case strings.HasPrefix(key, records.InteractionPrefix):
		if status == string(records.InteractionStatusPending) {
			return false
		}
	case strings.HasPrefix(key, records.CallPrefix):
		if status == "running" {
			return false
		}
	case strings.HasPrefix(key, records.AttemptPrefix):
		if status == "pending" {
			return false
		}
	case strings.HasPrefix(key, records.SidebandPrefix):
		if status == "running" {
			return false
		}
	default:
		if _, _, ok := records.ParseTurnKey(key); ok {
			if status == "running" {
				return false
			}
		} else if _, _, ok := records.ParsePendingDirectiveKey(key); ok {
			if status == string(records.PendingDirectiveQueued) {
				return false
			}
		} else if _, _, ok := records.ParseInboxKey(key); ok {
			if status == "queued" {
				wake, _ := val["wake"].(string)
				if wake == "" || wake == string(records.PostToInboxWakeAlways) {
					return false
				}
			}
		}
	}
	return true
}

// AppendReconciledBindingIfNeededLocked reconciles `binding` (`implementationHash` v7) inside
// outChanges whenever a compatible session's active-branch seed profiles or bound models change.
// Returns the newly computed ImplementationInfo when a `binding` change was appended.
func (c *SessionCore) AppendReconciledBindingIfNeededLocked(
	st *SessionState,
	outChanges *[]storage.Change,
	stamp string,
) (*surface.ImplementationInfo, error) {
	if st == nil || st.Journal == nil || st.Surface == nil || outChanges == nil {
		return nil, nil
	}
	ws := st.Journal.WorkingSet()
	curBinding, hasBinding := ws[records.BindingKey].(map[string]any)
	if !hasBinding || curBinding == nil {
		return nil, nil
	}
	curStatus, err := c.ImplementationStatusForSurfaceLocked(st, st.Surface)
	if err != nil || !curStatus.Compatible {
		return nil, err
	}

	candidate := make(map[string]any)
	for k, v := range ws {
		if k == records.SessionMetaKey || strings.HasPrefix(k, records.ConversationPrefix) {
			candidate[k] = v
		}
	}
	for _, ch := range *outChanges {
		if ch.ID == records.SessionMetaKey || strings.HasPrefix(ch.ID, records.ConversationPrefix) {
			candidate[ch.ID] = normalizeOverlayValue(ch.Value)
		}
	}

	var rootPID string
	if meta, ok := candidate[records.SessionMetaKey].(map[string]any); ok && meta != nil {
		rootPID, _ = meta["rootProfileId"].(string)
	}
	rootPID = cmp.Or(rootPID, st.Surface.DefaultProfileID)

	candIntegrity := surface.CheckActiveBranchReferentialIntegrity(
		candidate,
		st.Surface,
		st.BindingFallback,
		st.SessionID,
		surface.PhaseExecution,
	)
	seeds := surface.ExtractActiveBranchSeeds(candidate, rootPID, candIntegrity.EffectiveModels)
	nextInfo, err := surface.ComputeImplementationHash(st.Surface, seeds)
	if err != nil {
		return nil, err
	}
	curBoundHash, _ := curBinding["boundHash"].(string)
	if curBoundHash == nextInfo.Hash {
		return nil, nil
	}

	filtered := (*outChanges)[:0]
	for _, ch := range *outChanges {
		if ch.ID != records.BindingKey {
			filtered = append(filtered, ch)
		}
	}
	filtered = append(filtered, storage.Change{
		ID: records.BindingKey,
		Value: records.BindingRecord{
			BoundHash:     nextInfo.Hash,
			AvailableHash: nextInfo.Hash,
			BoundAt:       cmp.Or(stamp, util.NowISO()),
		},
	})
	*outChanges = filtered
	return &nextInfo, nil
}

// CommitWithTimelineLocked atomically appends changes along with timeline node + active branch
// advance + current marker (+ safe point when opts.EmitSafePoint && IsPointReadyWithOverlayLocked),
// reconciles `binding` (implementationHash v7) on active-branch model/profile seed changes,
// delivers pre/post WatchCommitSnapshot to st.WatchSink, fires InteractionNotifyHook if any
// `interaction:*` changed, and broadcasts NotifyStateChange.
//
// When opts.NoTimelineNode is true, behaves as a non-timeline accounting/sideband commit.
func (c *SessionCore) CommitWithTimelineLocked(
	st *SessionState,
	changes []storage.Change,
	opts CommitOptions,
) (*storage.CommitBatch, error) {
	if st == nil || st.Journal == nil {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	if len(changes) == 0 {
		return nil, errors.NewService("invalid-change", 400, "", nil)
	}
	if opts.NoTimelineNode {
		return c.commitNonTimelineLocked(st, changes, opts.FallbackReasons)
	}

	effectiveChanges := slices.Clone(changes)
	var pendingImplInfo *surface.ImplementationInfo

	if !opts.SkipBindingSync && st.Compatible && st.Surface != nil {
		touchesSeedSource := false
		hasExplicitBinding := false
		for _, ch := range effectiveChanges {
			if ch.ID == records.BindingKey {
				hasExplicitBinding = true
			}
			if ch.ID == records.SessionMetaKey || strings.HasPrefix(ch.ID, records.ConversationPrefix) {
				touchesSeedSource = true
			}
		}
		if touchesSeedSource && !hasExplicitBinding {
			info, err := c.AppendReconciledBindingIfNeededLocked(st, &effectiveChanges, util.NowISO())
			if err != nil {
				return nil, err
			}
			pendingImplInfo = info
		}
	}

	head, err := records.LoadCurrentTimelineHead(st.Journal.WorkingSet())
	if err != nil {
		return nil, err
	}
	nextSeq := st.Journal.Seq() + 1
	nodeID := util.NewUUID()

	extra := make([]storage.Change, 0, 4)
	if head != nil {
		parentNode := head.Head
		node, err := records.NewTimelineNode(nodeID, &parentNode, nextSeq, "")
		if err != nil {
			return nil, err
		}
		branch, err := records.WithBranchHead(head.Branch, nodeID)
		if err != nil {
			return nil, err
		}
		curMarker := records.CurrentMarker{
			BranchID: head.Current.BranchID,
			Head:     nodeID,
		}
		extra = append(extra,
			storage.Change{ID: records.NodePrefix + nodeID, Value: node},
			storage.Change{ID: records.BranchPrefix + head.Current.BranchID, Value: branch},
			storage.Change{ID: records.CurrentKey, Value: curMarker},
		)
	} else {
		node, err := records.NewTimelineNode(nodeID, nil, nextSeq, "")
		if err != nil {
			return nil, err
		}
		branchID := cmp.Or(opts.InitialBranchID, util.NewUUID())
		branch, err := records.NewBranch(branchID, nodeID, nodeID, nextSeq)
		if err != nil {
			return nil, err
		}
		curMarker := records.CurrentMarker{
			BranchID: branchID,
			Head:     nodeID,
		}
		extra = append(extra,
			storage.Change{ID: records.NodePrefix + nodeID, Value: node},
			storage.Change{ID: records.BranchPrefix + branchID, Value: branch},
			storage.Change{ID: records.CurrentKey, Value: curMarker},
		)
	}

	if opts.EmitSafePoint {
		overlay := changesToOverlayMap(effectiveChanges)
		if c.IsPointReadyWithOverlayLocked(st, overlay) {
			pointKind := cmp.Or(opts.PointReason, records.PointKindConversationTurn)
			pointID := util.NewUUID()
			pt, err := records.NewSafePoint(pointID, nodeID, pointKind)
			if err != nil {
				return nil, err
			}
			extra = append(extra, storage.Change{
				ID:    records.PointPrefix + pointID,
				Value: pt,
			})
		}
	}

	finalChanges := make([]storage.Change, 0, len(effectiveChanges)+len(extra))
	finalChanges = append(finalChanges, effectiveChanges...)
	finalChanges = append(finalChanges, extra...)

	mergedFallbacks := mergeFallbackReasons(st.PendingBindingFallbackReasons, opts.FallbackReasons)

	var prevState WatchCommitSnapshot
	emitWatch := st.WatchSink != nil && st.WatchSink.HasSubscribers()
	if emitWatch {
		prevState = capturePreCommitSnapshot(st, finalChanges)
	}

	batch, err := st.Journal.Append(finalChanges)
	if err != nil {
		return nil, err
	}

	clear(st.PendingBindingFallbackReasons)
	if pendingImplInfo != nil {
		st.ImplementationInfo = *pendingImplInfo
	} else if st.Surface != nil {
		for _, ch := range batch.Changes {
			if ch.ID == records.BindingKey {
				_, _ = c.RefreshImplementationInfoLocked(st)
				break
			}
		}
	}
	syncSessionOverridesFromBatch(st, batch)

	if !st.Closed && emitWatch && st.WatchSink != nil && st.WatchSink.HasSubscribers() {
		nextState := capturePostCommitSnapshot(st, batch, prevState, mergedFallbacks)
		st.WatchSink.EmitFromCommit(batch, prevState, nextState)
	}
	fireInteractionNotifyHook(st, batch)
	c.NotifyStateChange()
	return batch, nil
}

// CommitAccountingChangesLocked durably appends session-global accounting/attempt/sideband
// records (`attempt:*`, `request:*`, `sideband:*`) WITHOUT advancing `timeline:current.head`,
// and delivers pre/post WatchCommitSnapshot (including deduplicated `WatchEvent(type: "usage")`
// derived via prior `LatestAttemptStatus`) to `st.WatchSink` after append succeeds.
func (c *SessionCore) CommitAccountingChangesLocked(
	st *SessionState,
	changes []storage.Change,
) (*storage.CommitBatch, error) {
	return c.commitNonTimelineLocked(st, changes, nil)
}

func (c *SessionCore) commitNonTimelineLocked(
	st *SessionState,
	changes []storage.Change,
	explicitFallbacks map[string]string,
) (*storage.CommitBatch, error) {
	if st == nil || st.Journal == nil {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	if len(changes) == 0 {
		return nil, errors.NewService("invalid-change", 400, "", nil)
	}

	mergedFallbacks := mergeFallbackReasons(st.PendingBindingFallbackReasons, explicitFallbacks)

	var prevState WatchCommitSnapshot
	emitWatch := st.WatchSink != nil && st.WatchSink.HasSubscribers()
	if emitWatch {
		prevState = capturePreCommitSnapshot(st, changes)
	}

	batch, err := st.Journal.Append(changes)
	if err != nil {
		return nil, err
	}

	clear(st.PendingBindingFallbackReasons)
	syncSessionOverridesFromBatch(st, batch)

	if !st.Closed && emitWatch && st.WatchSink != nil && st.WatchSink.HasSubscribers() {
		nextState := capturePostCommitSnapshot(st, batch, prevState, mergedFallbacks)
		st.WatchSink.EmitFromCommit(batch, prevState, nextState)
	}
	fireInteractionNotifyHook(st, batch)
	c.NotifyStateChange()
	return batch, nil
}

// CommitBoundedSettlementLocked commits plan as ONE atomic batch whenever its deduplicated
// serialized payload fits within `BoundedSettlementChunkBytes - BoundedSettlementOverheadReserve`,
// or otherwise as deterministic `<= 512 KiB` recoverable chunks enforcing all 3 close/recovery
// atomicity invariants (Batch 1 `subtree-close:<targetId>` intent + root seal + foreground reset;
// paired tool receipts + `messageCount`; final batch `subtree-close:<targetId>` completion +
// `FinalDirectiveReceipt` + `IsPointReadyWithOverlayLocked`-gated safe point).
func (c *SessionCore) CommitBoundedSettlementLocked(
	st *SessionState,
	plan BoundedSettlementPlan,
) ([]*storage.CommitBatch, error) {
	if st == nil || st.Journal == nil {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	if plan.IsEmpty() {
		return nil, nil
	}

	const payloadBudget = BoundedSettlementChunkBytes - BoundedSettlementOverheadReserve

	// 1. Assemble deduplicated single-batch candidate and measure serialized bytes.
	combined := make([]storage.Change, 0, len(plan.Phase1CloseSeals)+len(plan.Phase3Settlements)+len(plan.FinalOnlyChanges)+len(plan.Phase2PairedReceiptGroups)*2+1)
	combined = append(combined, plan.Phase1CloseSeals...)
	for _, grp := range plan.Phase2PairedReceiptGroups {
		if len(grp.Receipts) == 0 {
			continue
		}
		combined = append(combined, grp.Receipts...)
		if convCh, ok := buildPairedConversationChange(grp.ConversationTemplate, grp.Receipts, nil); ok {
			combined = append(combined, convCh)
		}
	}
	combined = append(combined, plan.Phase3Settlements...)
	combined = append(combined, plan.FinalOnlyChanges...)
	if plan.FinalDirectiveReceipt != nil {
		stamped := stampDirectiveCommitSeq(*plan.FinalDirectiveReceipt, st.Journal.Seq()+1)
		combined = append(combined, stamped)
	}

	dedupSingle := dedupChangesKeepLast(combined)
	totalBytes, err := sumSerializedChangeBytes(dedupSingle)
	if err != nil {
		return nil, err
	}
	if totalBytes <= payloadBudget {
		batch, err := c.CommitWithTimelineLocked(st, dedupSingle, CommitOptions{
			EmitSafePoint:   plan.EmitSafePoint,
			PointReason:     plan.PointReason,
			FallbackReasons: plan.FallbackReasons,
		})
		if err != nil {
			return nil, err
		}
		return []*storage.CommitBatch{batch}, nil
	}

	// 2. Multi-batch recoverable chunked path (> 512 KiB incl. timeline overhead).
	var chunks [][]storage.Change

	phase1 := slices.Clone(plan.Phase1CloseSeals)
	var finalOnly []storage.Change
	var completedIntent *storage.Change

	if plan.ChunkedSubtreeCloseIntent != nil && plan.ChunkedSubtreeCloseIntent.TargetConversationID != "" {
		targetID := plan.ChunkedSubtreeCloseIntent.TargetConversationID
		startedAt := cmp.Or(plan.ChunkedSubtreeCloseIntent.StartedAt, util.NowISO())
		intentKey := records.SubtreeCloseKey(targetID)

		intentCh := storage.Change{
			ID: intentKey,
			Value: records.SubtreeCloseRecord{
				TargetConversationID: targetID,
				Status:               records.SubtreeCloseClosing,
				StartedAt:            startedAt,
			},
		}
		// Prepend intent so Batch 1 ALWAYS persists `subtree-close:<targetId>` ("closing")
		// atomically alongside target root close seal and displaced foreground reset.
		filteredP1 := make([]storage.Change, 0, len(phase1)+1)
		filteredP1 = append(filteredP1, intentCh)
		for _, ch := range phase1 {
			if ch.ID != intentKey {
				filteredP1 = append(filteredP1, ch)
			}
		}
		phase1 = filteredP1

		// Extract or synthesize the matching `"completed"` transition strictly for the FINAL batch.
		for _, ch := range plan.FinalOnlyChanges {
			if ch.ID == intentKey {
				cp := ch
				completedIntent = &cp
			} else {
				finalOnly = append(finalOnly, ch)
			}
		}
		if completedIntent == nil {
			ch := storage.Change{
				ID: intentKey,
				Value: records.SubtreeCloseRecord{
					TargetConversationID: targetID,
					Status:               records.SubtreeCloseCompleted,
					StartedAt:            startedAt,
					CompletedAt:          util.NowISO(),
				},
			}
			completedIntent = &ch
		}
	} else {
		finalOnly = slices.Clone(plan.FinalOnlyChanges)
	}

	// Invariant 1: Phase 1 close seals first (intent + target root + foreground reset in Batch 1).
	if err := packChangesIntoChunks(dedupChangesKeepLast(phase1), payloadBudget, &chunks); err != nil {
		return nil, err
	}

	// Invariant 2: Each paired tool receipt batch atomically advances `conversation:<tid>.messageCount`.
	for _, grp := range plan.Phase2PairedReceiptGroups {
		if err := packPairedReceiptGroupChunks(grp, payloadBudget, &chunks); err != nil {
			return nil, err
		}
	}

	// Phase 3: Remaining settlements (turns, calls, attempts, delegations, HITL, compact tombstones).
	if err := packChangesIntoChunks(dedupChangesKeepLast(plan.Phase3Settlements), payloadBudget, &chunks); err != nil {
		return nil, err
	}

	// Invariant 3: Final-only changes, `subtree-close:<targetId>` completion, and `FinalDirectiveReceipt`
	// land strictly in the FINAL batch.
	if len(finalOnly) > 0 {
		if err := packChangesIntoChunks(dedupChangesKeepLast(finalOnly), payloadBudget, &chunks); err != nil {
			return nil, err
		}
	}

	var tailChanges []storage.Change
	if completedIntent != nil {
		tailChanges = append(tailChanges, *completedIntent)
	}
	if plan.FinalDirectiveReceipt != nil {
		tailChanges = append(tailChanges, *plan.FinalDirectiveReceipt)
	}
	if len(tailChanges) > 0 {
		tailBytes, err := sumSerializedChangeBytes(tailChanges)
		if err != nil {
			return nil, err
		}
		tailBytes += 32 // reserve margin for stamped commitSeq digits

		fitsLast := false
		if len(chunks) > 0 && !chunksOverlapIDs(chunks[len(chunks)-1], tailChanges) {
			lastBytes, err := sumSerializedChangeBytes(chunks[len(chunks)-1])
			if err != nil {
				return nil, err
			}
			if lastBytes+tailBytes <= payloadBudget {
				fitsLast = true
			}
		}

		finalSeq := st.Journal.Seq() + uint64(len(chunks))
		if !fitsLast {
			finalSeq++
		}
		for i := range tailChanges {
			if plan.FinalDirectiveReceipt != nil && tailChanges[i].ID == plan.FinalDirectiveReceipt.ID {
				tailChanges[i] = stampDirectiveCommitSeq(tailChanges[i], finalSeq)
			}
		}

		if fitsLast {
			chunks[len(chunks)-1] = append(chunks[len(chunks)-1], tailChanges...)
		} else {
			chunks = append(chunks, tailChanges)
		}
	}

	batches := make([]*storage.CommitBatch, 0, len(chunks))
	for i, chunk := range chunks {
		isFinal := i+1 == len(chunks)
		var opts CommitOptions
		if isFinal {
			opts = CommitOptions{
				EmitSafePoint:   plan.EmitSafePoint,
				PointReason:     plan.PointReason,
				FallbackReasons: plan.FallbackReasons,
			}
		}
		batch, err := c.CommitWithTimelineLocked(st, dedupChangesKeepLast(chunk), opts)
		if err != nil {
			return batches, err
		}
		batches = append(batches, batch)
	}
	return batches, nil
}

// CommitBoundedReparentLocked commits a subtree reparent as ONE atomic batch whenever the
// target is a leaf (`len(descendantChanges) == 0`, NEVER writing `subtree-reparent:*`) OR
// `rootChange + descendantChanges` fits within `BoundedSettlementChunkBytes - BoundedSettlementOverheadReserve`.
// Otherwise, commits recoverable `<= 512 KiB` chunks inside the caller's single SessionCore.mu hold:
//   - If `[intent, rootChange]` fits within `storage.MaxRecordBytes - BoundedSettlementOverheadReserve`:
//     Batch 1 commits `subtree-reparent:<targetId>` (`status: "reparenting"`) + `conversation:<targetId>`.
//     Otherwise: Batch 0 commits `[intent]` and Batch 1 commits `[rootChange]`.
//   - Batch 2..N-1: BFS-ordered descendant `conversation:<cid>` chunks (`<= payloadBudget`; a single
//     legitimate descendant `> 512 KiB` and `< 1 MiB` occupies its own chunk cleanly).
//   - Final Batch: final descendant chunk (when fitting `<= payloadBudget`) + tombstone `subtree-reparent:<targetId> = nil`.
func (c *SessionCore) CommitBoundedReparentLocked(
	st *SessionState,
	targetID string,
	newParentID string,
	newDepth uint64,
	newRemainingDepth uint64,
	newMaxDepthCeiling uint64,
	updatedAt string,
	rootChange storage.Change,
	descendantChanges []storage.Change,
) ([]*storage.CommitBatch, error) {
	if st == nil || st.Journal == nil {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	const (
		payloadBudget      = BoundedSettlementChunkBytes - BoundedSettlementOverheadReserve
		singleRowSafeLimit = storage.MaxRecordBytes - BoundedSettlementOverheadReserve
	)

	rootBytes, err := serializedChangeBytes(rootChange)
	if err != nil {
		return nil, err
	}
	descBytes, err := sumSerializedChangeBytes(descendantChanges)
	if err != nil {
		return nil, err
	}
	if len(descendantChanges) == 0 || rootBytes+descBytes <= payloadBudget {
		single := make([]storage.Change, 0, 1+len(descendantChanges))
		single = append(single, rootChange)
		single = append(single, descendantChanges...)
		batch, err := c.CommitWithTimelineLocked(st, single, CommitOptions{})
		if err != nil {
			return nil, err
		}
		return []*storage.CommitBatch{batch}, nil
	}

	// Non-leaf chunked reparent: persist durable `subtree-reparent:<targetId>` barrier + moved root.
	ceilCopy := newMaxDepthCeiling
	intentCh := storage.Change{
		ID: records.SubtreeReparentKey(targetID),
		Value: records.SubtreeReparentRecord{
			TargetID:          targetID,
			NewParentID:       newParentID,
			NewDepth:          newDepth,
			NewRemainingDepth: newRemainingDepth,
			MaxDepthCeiling:   &ceilCopy,
			Status:            records.SubtreeReparentReparenting,
			UpdatedAt:         updatedAt,
		},
	}
	intentBytes, err := serializedChangeBytes(intentCh)
	if err != nil {
		return nil, err
	}

	var batches []*storage.CommitBatch
	if intentBytes+rootBytes <= singleRowSafeLimit {
		batch1, err := c.CommitWithTimelineLocked(st, []storage.Change{intentCh, rootChange}, CommitOptions{})
		if err != nil {
			return nil, err
		}
		batches = append(batches, batch1)
	} else {
		// Split Batch 0 `[intent]` -> Batch 1 `[rootChange]` when combined row would exceed single-row safe cap.
		batch0, err := c.CommitWithTimelineLocked(st, []storage.Change{intentCh}, CommitOptions{})
		if err != nil {
			return nil, err
		}
		batches = append(batches, batch0)
		batch1, err := c.CommitWithTimelineLocked(st, []storage.Change{rootChange}, CommitOptions{})
		if err != nil {
			return batches, err
		}
		batches = append(batches, batch1)
	}

	// Batch 2..N: BFS-ordered descendant chunks (`<= payloadBudget`) + tombstone on final batch.
	var chunks [][]storage.Change
	if err := packChangesIntoChunks(descendantChanges, payloadBudget, &chunks); err != nil {
		return batches, err
	}
	tombstone := storage.Change{
		ID:    records.SubtreeReparentKey(targetID),
		Value: nil,
	}
	tombBytes, err := serializedChangeBytes(tombstone)
	if err != nil {
		return batches, err
	}
	fitsLast := false
	if len(chunks) > 0 {
		lastBytes, err := sumSerializedChangeBytes(chunks[len(chunks)-1])
		if err != nil {
			return batches, err
		}
		if lastBytes+tombBytes <= payloadBudget {
			fitsLast = true
		}
	}
	if fitsLast {
		chunks[len(chunks)-1] = append(chunks[len(chunks)-1], tombstone)
	} else {
		chunks = append(chunks, []storage.Change{tombstone})
	}

	for _, chunk := range chunks {
		batch, err := c.CommitWithTimelineLocked(st, chunk, CommitOptions{})
		if err != nil {
			return batches, err
		}
		batches = append(batches, batch)
	}
	return batches, nil
}

// AppendCloseCleanupLocked appends zero-payload-copy compact cancellation tombstones for all
// queued `pending-directive` and queued `conv:<cid>:inbox:*` records owned by cid so no
// orphaned queued records remain to poison `IsPointReadyWithOverlayLocked` / `Rewind`.
func AppendCloseCleanupLocked(
	workingSet map[string]any,
	cid string,
	stamp string,
	changes *[]storage.Change,
) bool {
	if workingSet == nil || cid == "" || changes == nil {
		return false
	}
	stamp = cmp.Or(stamp, util.NowISO())
	cleaned := false

	for _, key := range slices.Sorted(maps.Keys(workingSet)) {
		raw := workingSet[key]
		obj, isObj := raw.(map[string]any)
		if !isObj || obj == nil {
			continue
		}
		if pdCID, reqID, ok := records.ParsePendingDirectiveKey(key); ok && pdCID == cid {
			if st, _ := obj["status"].(string); st == string(records.PendingDirectiveQueued) {
				rec := pendingDirectiveFromMap(pdCID, reqID, obj)
				compact := records.CompactCancelledPendingDirective(rec, stamp, "")
				*changes = append(*changes, storage.Change{ID: key, Value: compact})
				cleaned = true
			}
			continue
		}
		if inCID, msgID, ok := records.ParseInboxKey(key); ok && inCID == cid {
			if st, _ := obj["status"].(string); st == "queued" {
				rec := inboxRecordFromMap(inCID, msgID, obj)
				compact := records.CompactCancelledInbox(rec, stamp)
				*changes = append(*changes, storage.Change{ID: key, Value: compact})
				cleaned = true
			}
		}
	}
	return cleaned
}

// PairUnpairedCallsLocked synchronously pairs any unpaired `assistant.toolCalls` for cid
// with terminal or `interrupted-by-crash` tool receipts, setting `schedule.delivered = true`
// on calls carrying `schedule.ack ∈ {"running", "queued"}` and chunking both call updates
// and paired receipt messages within `<= BoundedSettlementChunkBytes` (512 KiB).
func (c *SessionCore) PairUnpairedCallsLocked(
	st *SessionState,
	cid string,
	turnID string,
	requestID string,
) error {
	return c.PairUnpairedCallsWithOptionsLocked(st, cid, turnID, requestID, CommitOptions{})
}

// PairUnpairedCallsWithOptionsLocked pairs any unpaired `assistant.toolCalls` for cid using
// bounded `<= BoundedSettlementChunkBytes` (512 KiB) chunks, advancing `conversation:<cid>.messageCount`
// atomically on every receipt chunk and emitting any requested safe point strictly on the final chunk.
func (c *SessionCore) PairUnpairedCallsWithOptionsLocked(
	st *SessionState,
	cid string,
	turnID string,
	requestID string,
	opts CommitOptions,
) error {
	if st == nil || st.Journal == nil {
		return errors.NewService("session-closed", 503, "", nil)
	}
	conv := st.GetConversation(cid)
	if conv == nil {
		return nil
	}
	unpaired := st.Journal.UnpairedAssistantMsgIndices(cid)
	if len(unpaired) == 0 {
		return nil
	}

	pairedRefs := make(map[string]struct{})
	for _, slot := range st.Journal.ActiveConversationMessagesMeta(cid) {
		if slot.Meta.Role == "tool" && slot.Meta.CallRef != "" {
			pairedRefs[slot.Meta.CallRef] = struct{}{}
		}
	}

	var deliveredCallChanges []storage.Change
	var receiptChanges []storage.Change
	cursor, _ := util.ParseSafeNonNegInt(conv["messageCount"])
	stamp := util.NowISO()

	for _, pair := range unpaired {
		idx, seq := pair[0], pair[1]
		msg, err := st.Journal.ReadMessageAtSeq(cid, idx, seq)
		if err != nil {
			return err
		}
		if msg == nil || msg["role"] != "assistant" {
			continue
		}
		tcs, ok := msg["toolCalls"].([]any)
		if !ok {
			continue
		}
		for _, item := range tcs {
			tc, ok := item.(map[string]any)
			if !ok {
				continue
			}
			callRef, _ := tc["callRef"].(string)
			if callRef == "" {
				continue
			}
			if _, already := pairedRefs[callRef]; already {
				continue
			}
			callRaw, err := st.Journal.GetRecord(records.CallKey(callRef))
			if err != nil {
				return err
			}
			callObj, _ := callRaw.(map[string]any)

			var receiptContent string
			var isErr bool
			if callObj != nil && callObj["status"] != "running" {
				if rc, ok := callObj["receiptContent"].(string); ok && rc != "" {
					receiptContent = rc
				} else {
					receiptContent = tools.ErrorContent("interrupted-by-crash", "Recovered terminal call.", nil)
				}
				if b, ok := callObj["receiptIsError"].(bool); ok {
					isErr = b
				} else {
					cs, _ := callObj["status"].(string)
					isErr = cs == "failed" || cs == "not-executed"
				}
			} else {
				receiptContent = tools.ErrorContent("interrupted-by-crash", "Tool call interrupted by process crash.", nil)
				isErr = true
			}

			pairedRefs[callRef] = struct{}{}

			if callObj != nil {
				if sched, ok := callObj["schedule"].(map[string]any); ok && sched != nil {
					ack, _ := sched["ack"].(string)
					delivered, _ := sched["delivered"].(bool)
					if (ack == "running" || ack == "queued") && !delivered {
						updCall := cloneMap(callObj)
						updSched, _ := updCall["schedule"].(map[string]any)
						updSched["delivered"] = true
						deliveredCallChanges = append(deliveredCallChanges, tools.CallChange(updCall))
					}
				}
			}

			msgTurnID, _ := msg["turnId"].(string)
			msgReqID, _ := msg["requestId"].(string)
			mrec := map[string]any{
				"index":     cursor,
				"role":      "tool",
				"content":   receiptContent,
				"callRef":   callRef,
				"callId":    tc["id"],
				"name":      tc["name"],
				"isError":   isErr,
				"turnId":    cmp.Or(msgTurnID, turnID),
				"requestId": cmp.Or(msgReqID, requestID),
				"createdAt": stamp,
			}
			if !isErr && callObj != nil {
				if rp, exists := callObj["receiptParts"]; exists && rp != nil {
					mrec["parts"] = util.DeepCloneJSON(rp)
				}
			}
			receiptChanges = append(receiptChanges, storage.Change{
				ID:    records.MessageKey(cid, cursor),
				Value: mrec,
			})
			cursor++
		}
	}

	if len(receiptChanges) == 0 {
		return nil
	}

	const payloadBudget = BoundedSettlementChunkBytes - BoundedSettlementOverheadReserve

	convTemplate := cloneMap(conv)
	convTemplate["updatedAt"] = stamp

	finalConv, hasConv := buildPairedConversationChange(convTemplate, receiptChanges, &cursor)
	single := make([]storage.Change, 0, len(deliveredCallChanges)+len(receiptChanges)+1)
	single = append(single, deliveredCallChanges...)
	single = append(single, receiptChanges...)
	if hasConv {
		single = append(single, finalConv)
	}
	dedupSingle := dedupChangesKeepLast(single)
	totalBytes, err := sumSerializedChangeBytes(dedupSingle)
	if err != nil {
		return err
	}
	if totalBytes <= payloadBudget {
		_, err = c.CommitWithTimelineLocked(st, dedupSingle, opts)
		return err
	}

	var chunks [][]storage.Change
	if err := packChangesIntoChunks(dedupChangesKeepLast(deliveredCallChanges), payloadBudget, &chunks); err != nil {
		return err
	}
	if err := packPairedReceiptGroupChunks(PairedReceiptGroup{
		Receipts:             receiptChanges,
		ConversationTemplate: convTemplate,
	}, payloadBudget, &chunks); err != nil {
		return err
	}

	for i, chunk := range chunks {
		isFinal := i+1 == len(chunks)
		chunkOpts := CommitOptions{
			NoTimelineNode:  opts.NoTimelineNode,
			InitialBranchID: opts.InitialBranchID,
			SkipBindingSync: opts.SkipBindingSync,
		}
		if isFinal {
			chunkOpts = opts
		}
		if _, err := c.CommitWithTimelineLocked(st, dedupChangesKeepLast(chunk), chunkOpts); err != nil {
			return err
		}
	}
	return nil
}

// ==================== Internal Commit & Packing Helpers ====================

func packPairedReceiptGroupChunks(
	grp PairedReceiptGroup,
	payloadBudget int,
	chunks *[][]storage.Change,
) error {
	if len(grp.Receipts) == 0 {
		return nil
	}

	origStaged, _ := grp.ConversationTemplate["stagedEvents"].([]any)
	useStagedTrim := grp.HasStagedEventReceipts &&
		grp.ConversationTemplate != nil &&
		len(origStaged) > 0 &&
		grp.StagedEventReceiptOffset >= 0 &&
		grp.StagedEventReceiptOffset+len(origStaged) <= len(grp.Receipts)

	var (
		hasConv        bool
		convOverhead   = 64
		receiptBudget  = 4_096
		baseConvBytes  = 64
		remStagedBytes []int
	)

	if useStagedTrim {
		shellTemplate := cloneMap(grp.ConversationTemplate)
		shellTemplate["stagedEvents"] = []any{}
		convSample, ok := buildPairedConversationChange(shellTemplate, grp.Receipts, nil)
		hasConv = ok
		if hasConv {
			sz, err := serializedChangeBytes(convSample)
			if err != nil {
				return err
			}
			baseConvBytes = sz + 64
		}
		remStagedBytes = make([]int, len(origStaged)+1)
		for k := len(origStaged) - 1; k >= 0; k-- {
			raw, err := util.MarshalNoEscape(origStaged[k])
			if err != nil {
				return err
			}
			remStagedBytes[k] = remStagedBytes[k+1] + len(raw) + 1
		}
	} else {
		convSample, ok := buildPairedConversationChange(grp.ConversationTemplate, grp.Receipts, nil)
		hasConv = ok
		if hasConv {
			sz, err := serializedChangeBytes(convSample)
			if err != nil {
				return err
			}
			convOverhead = sz + 64
		}
		receiptBudget = max(payloadBudget-convOverhead, 4_096)
	}

	var curMsgs []storage.Change
	curBytes := 0
	curMaterialized := 0
	var maxIdx uint64
	hasMaxIdx := false

	flushMsgs := func() {
		if len(curMsgs) == 0 {
			return
		}
		if hasConv {
			var countPtr *uint64
			if hasMaxIdx {
				nextCount := maxIdx + 1
				countPtr = &nextCount
			}
			tmpl := grp.ConversationTemplate
			if useStagedTrim {
				tmpl = cloneMap(grp.ConversationTemplate)
				if curMaterialized >= len(origStaged) {
					tmpl["stagedEvents"] = []any{}
				} else {
					rem := make([]any, len(origStaged)-curMaterialized)
					for j, item := range origStaged[curMaterialized:] {
						rem[j] = util.DeepCloneJSON(item)
					}
					tmpl["stagedEvents"] = rem
				}
			}
			if convCh, ok := buildPairedConversationChange(tmpl, curMsgs, countPtr); ok {
				curMsgs = append(curMsgs, convCh)
			}
		}
		*chunks = append(*chunks, dedupChangesKeepLast(curMsgs))
		curMsgs = nil
		curBytes = 0
	}

	for i, r := range grp.Receipts {
		sz, err := serializedChangeBytes(r)
		if err != nil {
			return err
		}
		nextMaterialized := curMaterialized
		if useStagedTrim && i >= grp.StagedEventReceiptOffset {
			nextMaterialized = min(i-grp.StagedEventReceiptOffset+1, len(origStaged))
		}

		if len(curMsgs) > 0 {
			exceeds := false
			if useStagedTrim {
				projectedBytes := curBytes + sz + baseConvBytes + remStagedBytes[nextMaterialized]
				exceeds = projectedBytes > payloadBudget
			} else {
				exceeds = curBytes+sz > receiptBudget
			}
			if exceeds {
				flushMsgs()
			}
		}
		if idx, ok := extractReceiptIndex(r); ok {
			if !hasMaxIdx || idx > maxIdx {
				maxIdx = idx
				hasMaxIdx = true
			}
		}
		curBytes += sz
		curMaterialized = nextMaterialized
		curMsgs = append(curMsgs, r)
	}
	flushMsgs()
	return nil
}

func serializedChangeBytes(ch storage.Change) (int, error) {
	raw, err := util.MarshalNoEscape(ch)
	if err != nil {
		return 0, err
	}
	return len(raw) + 1, nil
}

func sumSerializedChangeBytes(changes []storage.Change) (int, error) {
	total := 0
	for _, ch := range changes {
		sz, err := serializedChangeBytes(ch)
		if err != nil {
			return 0, err
		}
		total += sz
	}
	return total, nil
}

func packChangesIntoChunks(items []storage.Change, maxBytes int, out *[][]storage.Change) error {
	var cur []storage.Change
	curBytes := 0
	for _, ch := range items {
		sz, err := serializedChangeBytes(ch)
		if err != nil {
			return err
		}
		if len(cur) > 0 && curBytes+sz > maxBytes {
			*out = append(*out, cur)
			cur = nil
			curBytes = 0
		}
		curBytes += sz
		cur = append(cur, ch)
	}
	if len(cur) > 0 {
		*out = append(*out, cur)
	}
	return nil
}

func dedupChangesKeepLast(changes []storage.Change) []storage.Change {
	if len(changes) <= 1 {
		return changes
	}
	lastIdx := make(map[string]int, len(changes))
	for i, ch := range changes {
		lastIdx[ch.ID] = i
	}
	out := make([]storage.Change, 0, len(lastIdx))
	for i, ch := range changes {
		if lastIdx[ch.ID] == i {
			out = append(out, ch)
		}
	}
	return out
}

func chunksOverlapIDs(a, b []storage.Change) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	set := make(map[string]struct{}, len(a))
	for _, ch := range a {
		set[ch.ID] = struct{}{}
	}
	for _, ch := range b {
		if _, dup := set[ch.ID]; dup {
			return true
		}
	}
	return false
}

func buildPairedConversationChange(
	template map[string]any,
	receipts []storage.Change,
	explicitCount *uint64,
) (storage.Change, bool) {
	if template == nil {
		return storage.Change{}, false
	}
	cid, _ := template["conversationId"].(string)
	if cid == "" && len(receipts) > 0 {
		if parsedCID, _, ok := records.ParseMessageKey(receipts[0].ID); ok {
			cid = parsedCID
		}
	}
	if cid == "" {
		return storage.Change{}, false
	}
	upd := cloneMap(template)
	if explicitCount != nil {
		upd["messageCount"] = *explicitCount
	} else {
		curCount, _ := util.ParseSafeNonNegInt(upd["messageCount"])
		for _, r := range receipts {
			if idx, ok := extractReceiptIndex(r); ok && idx+1 > curCount {
				curCount = idx + 1
			}
		}
		upd["messageCount"] = curCount
	}
	return storage.Change{
		ID:    records.ConversationKey(cid),
		Value: upd,
	}, true
}

func extractReceiptIndex(ch storage.Change) (uint64, bool) {
	if _, idx, ok := records.ParseMessageKey(ch.ID); ok {
		return idx, true
	}
	if obj, ok := normalizeOverlayValue(ch.Value).(map[string]any); ok && obj != nil {
		return util.ParseSafeNonNegInt(obj["index"])
	}
	return 0, false
}

func stampDirectiveCommitSeq(ch storage.Change, seq uint64) storage.Change {
	norm, ok := normalizeOverlayValue(ch.Value).(map[string]any)
	if !ok || norm == nil {
		return ch
	}
	upd := cloneMap(norm)
	upd["commitSeq"] = seq
	return storage.Change{
		ID:    ch.ID,
		Value: upd,
	}
}

func changesToOverlayMap(changes []storage.Change) map[string]any {
	overlay := make(map[string]any, len(changes))
	for _, ch := range changes {
		overlay[ch.ID] = ch.Value
	}
	return overlay
}

func normalizeOverlayValue(v any) any {
	if v == nil {
		return nil
	}
	if _, ok := v.(map[string]any); ok {
		return v
	}
	raw, err := util.MarshalNoEscape(v)
	if err != nil {
		return v
	}
	decoded, err := util.DecodeStrictJSON(raw)
	if err != nil {
		return v
	}
	return decoded
}

func hasNonEmptySlice(v any) bool {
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
	case []string:
		return len(s) > 0
	default:
		return false
	}
}

func mergeFallbackReasons(pending, explicit map[string]string) map[string]string {
	if len(pending) == 0 && len(explicit) == 0 {
		return nil
	}
	out := make(map[string]string, len(pending)+len(explicit))
	maps.Copy(out, pending)
	maps.Copy(out, explicit)
	return out
}

func syncSessionOverridesFromBatch(st *SessionState, batch *storage.CommitBatch) {
	if st == nil || batch == nil {
		return
	}
	for _, ch := range batch.Changes {
		switch ch.ID {
		case records.SessionOverridesKey:
			if obj, ok := ch.Value.(map[string]any); ok && obj != nil {
				if parsed, err := parseSessionOverridesRecord(obj); err == nil {
					st.SessionOverrides = parsed
				}
			} else if ch.Value == nil {
				st.SessionOverrides = nil
			}
		case records.SessionMetaKey:
			syncLimitOverridesFromSessionMeta(st, ch.Value)
		}
	}
}

func syncLimitOverridesFromSessionMeta(st *SessionState, val any) {
	if st == nil || val == nil {
		return
	}
	obj, ok := normalizeOverlayValue(val).(map[string]any)
	if !ok || obj == nil {
		return
	}
	lo, hasLO := obj["limitOverrides"].(map[string]any)
	rawMax, hasMax := obj["maxSessionTokens"]
	if !hasLO && !hasMax {
		return
	}
	st.EnsureMapsInitialized()
	if hasLO {
		for k, v := range lo {
			if v == nil && k == "maxSessionTokens" {
				st.LimitOverrides[k] = nil
			} else if n, valid := util.ParseSafeNonNegInt(v); valid {
				cp := n
				st.LimitOverrides[k] = &cp
			}
		}
	}
	if hasMax {
		if rawMax == nil {
			st.LimitOverrides["maxSessionTokens"] = nil
		} else if n, valid := util.ParseSafeNonNegInt(rawMax); valid {
			cp := n
			st.LimitOverrides["maxSessionTokens"] = &cp
		}
	}
}

func fireInteractionNotifyHook(st *SessionState, batch *storage.CommitBatch) {
	if st == nil || st.InteractionNotifyHook == nil || batch == nil {
		return
	}
	for _, ch := range batch.Changes {
		if iid, ok := strings.CutPrefix(ch.ID, records.InteractionPrefix); ok && iid != "" {
			st.InteractionNotifyHook(iid)
		}
	}
}

func pendingDirectiveFromMap(cid, reqID string, obj map[string]any) records.PendingDirectiveRecord {
	rec := records.PendingDirectiveRecord{
		RequestID:      cmp.Or(strField(obj, "requestId"), reqID),
		ConversationID: cmp.Or(strField(obj, "conversationId"), cid),
		Control:        strField(obj, "control"),
		DelegationRef:  strField(obj, "delegationRef"),
		Status:         records.PendingDirectiveStatus(strField(obj, "status")),
		Fingerprint:    strField(obj, "fingerprint"),
		PayloadHash:    strField(obj, "payloadHash"),
		CreatedAt:      strField(obj, "createdAt"),
	}
	if ord, ok := util.ParseSafeNonNegInt(obj["order"]); ok {
		rec.Order = ord
	}
	if seq, ok := util.ParseSafeNonNegInt(obj["sequence"]); ok {
		rec.Sequence = seq
	}
	if delObj, ok := obj["delegation"].(map[string]any); ok && delObj != nil {
		rec.Delegation = &records.PendingDelegationPayload{
			DelegationRef:      strField(delObj, "delegationRef"),
			FromConversationID: strField(delObj, "fromConversationId"),
			FromTurnID:         strField(delObj, "fromTurnId"),
		}
	}
	return rec
}

func inboxRecordFromMap(cid, msgID string, obj map[string]any) records.InboxRecord {
	return records.InboxRecord{
		MessageID:          cmp.Or(strField(obj, "messageId"), msgID),
		FromConversationID: strField(obj, "fromConversationId"),
		Source:             strField(obj, "source"),
		ToConversationID:   cmp.Or(strField(obj, "toConversationId"), cid),
		SenderCallRef:      strField(obj, "senderCallRef"),
		CoalesceKey:        strField(obj, "coalesceKey"),
		RequestID:          strField(obj, "requestId"),
		Status:             strField(obj, "status"),
		CreatedAt:          strField(obj, "createdAt"),
	}
}

func strField(m map[string]any, key string) string {
	s, _ := m[key].(string)
	return s
}
