package session

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/observation"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/collaboration"
	rtcontext "github.com/LordCasser/solaris-agent/go/v2/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/execution"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// SafePointEntry is one paginated safe-point item sorted by `(Seq ASC, PointID ASC)`.
type SafePointEntry struct {
	PointID string `json:"pointId"`
	NodeID  string `json:"nodeId"`
	Kind    string `json:"kind"`
	Seq     uint64 `json:"seq"`
	Depth   uint64 `json:"depth"`
}

// ToMap converts SafePointEntry into its canonical JSON map representation.
func (e SafePointEntry) ToMap() map[string]any {
	return map[string]any{
		"pointId": e.PointID,
		"nodeId":  e.NodeID,
		"kind":    e.Kind,
		"seq":     e.Seq,
		"depth":   e.Depth,
	}
}

// SafePointsOptions configures Session.ListSafePoints and SessionInspector.ListSafePoints.
type SafePointsOptions struct {
	BranchID string
	Limit    *int
	Cursor   int
}

// SafePointsPage is the paginated response returned by ListSafePoints.
type SafePointsPage struct {
	Items       []SafePointEntry `json:"items"`
	Branch      string           `json:"branch"`
	Head        string           `json:"head"`
	UntilCommit uint64           `json:"untilCommit"`
	NextCursor  *int             `json:"nextCursor"`
}

// ToMap converts SafePointsPage into its canonical JSON map representation.
func (p SafePointsPage) ToMap() map[string]any {
	items := make([]map[string]any, len(p.Items))
	for i, it := range p.Items {
		items[i] = it.ToMap()
	}
	var nextCur any
	if p.NextCursor != nil {
		nextCur = *p.NextCursor
	}
	return map[string]any{
		"items":       items,
		"branch":      p.Branch,
		"head":        p.Head,
		"untilCommit": p.UntilCommit,
		"nextCursor":  nextCur,
	}
}

// ExpectedHead is the optimistic CAS precondition for Session.Rewind.
type ExpectedHead struct {
	BranchID string `json:"branchId"`
	Head     string `json:"head"`
}

// RewindOptions configures Session.Rewind.
type RewindOptions struct {
	PointID      string
	ExpectedHead *ExpectedHead
	OperationID  string
}

// RewindResult is the canonical receipt returned by Session.Rewind.
type RewindResult struct {
	BranchID string `json:"branchId"`
	Head     string `json:"head"`
	PointID  string `json:"pointId"`
	Replayed bool   `json:"replayed,omitzero"`
}

// ToMap converts RewindResult into its canonical JSON map representation.
func (r RewindResult) ToMap() map[string]any {
	out := map[string]any{
		"branchId": r.BranchID,
		"head":     r.Head,
		"pointId":  r.PointID,
	}
	if r.Replayed {
		out["replayed"] = true
	}
	return out
}

// RebindOptions configures Session.Rebind.
type RebindOptions struct {
	ExpectedCommitSeq *uint64
	ExpectedHash      string
}

// ==================== Safe Points Queries ====================

func safePointsInJournal(j *storage.Journal, branchID string) ([]SafePointEntry, error) {
	page, err := listSafePointsInJournal(j, SafePointsOptions{BranchID: branchID})
	if err != nil {
		return nil, err
	}
	return page.Items, nil
}

func listSafePointsInJournal(j *storage.Journal, opts SafePointsOptions) (*SafePointsPage, error) {
	if j == nil {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	if opts.Cursor < 0 {
		return nil, errors.NewService("invalid-cursor", 400, "", map[string]any{"cursor": opts.Cursor})
	}
	if opts.Limit != nil && *opts.Limit <= 0 {
		return nil, errors.NewService("invalid-cursor", 400, "", map[string]any{"limit": *opts.Limit})
	}

	tl, err := records.CheckedTimeline(j.WorkingSet())
	if err != nil {
		return nil, err
	}
	vis, err := records.Visible(tl, opts.BranchID, "")
	if err != nil {
		return nil, err
	}
	if vis == nil {
		return nil, errors.NewService("branch-not-found", 404, "", map[string]any{
			"branchId": opts.BranchID,
		})
	}

	nodeSet := make(map[string]struct{}, len(vis.Nodes))
	for _, nid := range vis.Nodes {
		nodeSet[nid] = struct{}{}
	}

	all := make([]SafePointEntry, 0, len(tl.Points))
	for _, pt := range tl.Points {
		if _, ok := nodeSet[pt.NodeID]; !ok {
			continue
		}
		node, ok := tl.Nodes[pt.NodeID]
		if !ok {
			continue
		}
		all = append(all, SafePointEntry{
			PointID: pt.PointID,
			NodeID:  pt.NodeID,
			Kind:    pt.Kind,
			Seq:     node.Seq,
			Depth:   node.Depth,
		})
	}
	slices.SortFunc(all, func(a, b SafePointEntry) int {
		if c := cmp.Compare(a.Seq, b.Seq); c != 0 {
			return c
		}
		return cmp.Compare(a.PointID, b.PointID)
	})

	var tail []SafePointEntry
	if opts.Cursor < len(all) {
		tail = all[opts.Cursor:]
	} else {
		tail = []SafePointEntry{}
	}

	var (
		sliced     []SafePointEntry
		nextCursor *int
	)
	if opts.Limit != nil {
		lim := *opts.Limit
		if len(tail) > lim {
			sliced = slices.Clone(tail[:lim])
			nc := opts.Cursor + lim
			nextCursor = &nc
		} else {
			sliced = slices.Clone(tail)
		}
	} else {
		sliced = slices.Clone(tail)
	}
	if sliced == nil {
		sliced = []SafePointEntry{}
	}

	var untilCommit uint64
	if vis.UntilSeq != nil {
		untilCommit = *vis.UntilSeq
	}

	return &SafePointsPage{
		Items:       sliced,
		Branch:      vis.BranchID,
		Head:        vis.Head,
		UntilCommit: untilCommit,
		NextCursor:  nextCursor,
	}, nil
}

// SafePoints returns all safe points visible on branchID (empty defaults to active branch)
// sorted deterministically by (Seq ASC, PointID ASC).
func (s *Session) SafePoints(branchID string) ([]SafePointEntry, error) {
	var out []SafePointEntry
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		pts, pErr := safePointsInJournal(st.Journal, branchID)
		if pErr != nil {
			return pErr
		}
		out = pts
		return nil
	})
	return out, err
}

// ListSafePoints returns paginated safe points visible on opts.BranchID (empty defaults to
// active branch), rejecting `limit == 0` (`400 invalid-cursor`) and unknown branches (`404 branch-not-found`).
func (s *Session) ListSafePoints(opts SafePointsOptions) (*SafePointsPage, error) {
	var out *SafePointsPage
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		page, pErr := listSafePointsInJournal(st.Journal, opts)
		if pErr != nil {
			return pErr
		}
		out = page
		return nil
	})
	return out, err
}

// ==================== Rewind ====================

func isBranchScopedKey(key string) bool {
	if key == records.SessionMetaKey || key == records.SessionOverridesKey {
		return true
	}
	if strings.HasPrefix(key, records.ConversationPrefix) ||
		strings.HasPrefix(key, records.DelegationPrefix) ||
		strings.HasPrefix(key, records.SubtreeClosePrefix) ||
		strings.HasPrefix(key, records.SubtreeReparentPrefix) ||
		strings.HasPrefix(key, records.CallPrefix) ||
		strings.HasPrefix(key, records.InteractionPrefix) {
		return true
	}
	if _, _, ok := records.ParseMessageKey(key); ok {
		return true
	}
	if _, _, ok := records.ParseTurnKey(key); ok {
		return true
	}
	if _, ok := records.ParseCompactionKey(key); ok {
		return true
	}
	if _, ok := records.ParseTaskBoardKey(key); ok {
		return true
	}
	if _, _, ok := records.ParseInboxKey(key); ok {
		return true
	}
	if _, _, ok := records.ParsePendingDirectiveKey(key); ok {
		return true
	}
	return false
}

func expectedHeadToMap(eh *ExpectedHead) map[string]any {
	if eh == nil {
		return nil
	}
	return map[string]any{
		"branchId": eh.BranchID,
		"head":     eh.Head,
	}
}

func expectedHeadEqual(a, b map[string]any) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	return strField(a, "branchId") == strField(b, "branchId") &&
		strField(a, "head") == strField(b, "head")
}

// Rewind atomically forks a new unfrozen timeline branch anchored at `opts.PointID` via an
// explicit `forkNode`, enforcing operationId idempotency (BEFORE CAS), busy checks (`409 rewind-busy`),
// expectedHead CAS (`409 stale-branch`), target referential integrity + `bindingFallback(PhaseRewind)`,
// the `reintroduces_entity` guard, closed-conversation immutability, and full branch-scoped
// record restoration/tombstoning (including `delegation:*`, `subtree-close:*`, and `subtree-reparent:*`).
func (s *Session) Rewind(ctx context.Context, opts RewindOptions) (*RewindResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(opts.PointID) == "" {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "pointId"})
	}
	if opts.OperationID != "" && !util.IsValidRequestID(opts.OperationID) {
		return nil, errors.NewService("invalid-request-id", 400, "", map[string]any{"operationId": opts.OperationID})
	}

	reqExpectedMap := expectedHeadToMap(opts.ExpectedHead)
	var result RewindResult

	err := s.core.WithState(ctx, func(st *host.SessionState) error {
		// 1. Check durable rewind-op:<operationId> idempotency BEFORE compatibility / busy / CAS!
		if opts.OperationID != "" {
			rawOp, err := st.Journal.GetRecord(records.RewindOpPrefix + opts.OperationID)
			if err != nil {
				return err
			}
			if opObj, ok := rawOp.(map[string]any); ok && opObj != nil {
				recordedExpected := mapField(opObj, "expectedHead")
				if strField(opObj, "pointId") != opts.PointID || !expectedHeadEqual(recordedExpected, reqExpectedMap) {
					return errors.NewService("request-id-conflict", 409, "", map[string]any{
						"operationId": opts.OperationID,
					})
				}
				result = RewindResult{
					BranchID: strField(opObj, "branchId"),
					Head:     strField(opObj, "head"),
					PointID:  opts.PointID,
					Replayed: true,
				}
				return nil
			}
		}

		// 2. Enforce live compatibility & quiescent session state.
		if err := s.core.EnsureCompatibleLocked(st); err != nil {
			return err
		}
		if s.IsBusyLocked(st) {
			return errors.NewService("rewind-busy", 409, "", nil)
		}

		liveWS := st.Journal.WorkingSet()
		tl, err := records.CheckedTimeline(liveWS)
		if err != nil {
			return err
		}
		if tl == nil || tl.Current == nil {
			return errors.NewService("corrupt-session", 503, "", nil)
		}

		// 3. Optimistic CAS on expectedHead.
		if opts.ExpectedHead != nil {
			if opts.ExpectedHead.BranchID != tl.Current.BranchID || opts.ExpectedHead.Head != tl.Current.Head {
				return errors.NewService("stale-branch", 409, "", map[string]any{
					"current": map[string]any{
						"branchId": tl.Current.BranchID,
						"head":     tl.Current.Head,
					},
				})
			}
		}

		// 4. Lookup target safe point & node.
		pt, ok := tl.Points[opts.PointID]
		if !ok {
			return errors.NewService("rewind-point-not-found", 404, "", map[string]any{
				"pointId": opts.PointID,
			})
		}
		targetNode, ok := tl.Nodes[pt.NodeID]
		if !ok {
			return errors.NewService("rewind-point-not-found", 404, "", map[string]any{
				"pointId": opts.PointID,
			})
		}

		// 5. Reconstruct exact target visible snapshot at targetNode.
		pathNodes, err := records.Chain(tl, targetNode.NodeID)
		if err != nil {
			return err
		}
		pathSeqs := make(map[uint64]struct{}, len(pathNodes))
		for _, nid := range pathNodes {
			if n, exists := tl.Nodes[nid]; exists {
				pathSeqs[n.Seq] = struct{}{}
			}
		}
		targetSeq := targetNode.Seq
		snap, err := st.Journal.SnapshotChecked(pathSeqs, &targetSeq)
		if err != nil {
			return err
		}

		// 6. Validate target referential integrity + bindingFallback(PhaseRewind) + reintroduces_entity guard.
		var (
			fallbackUpdates map[string]surface.FallbackUpdatePlan
			bindingChange   *storage.Change
		)
		if st.Surface != nil {
			targetIntegrity := surface.CheckActiveBranchReferentialIntegrity(
				snap,
				st.Surface,
				st.BindingFallback,
				st.SessionID,
				surface.PhaseRewind,
			)
			if !targetIntegrity.IsOK() {
				return targetIntegrity.IntoIncompatibleError()
			}

			livePhase := surface.PhaseExecution
			if st.ColdOpenDrifted {
				livePhase = surface.PhaseOpen
			}
			liveIntegrity := surface.CheckActiveBranchReferentialIntegrity(
				liveWS,
				st.Surface,
				st.BindingFallback,
				st.SessionID,
				livePhase,
			)
			liveRootPID := strField(mapField(liveWS, records.SessionMetaKey), "rootProfileId")
			liveSeeds := surface.ExtractActiveBranchSeeds(liveWS, liveRootPID, liveIntegrity.EffectiveModels)

			targetRootPID := cmp.Or(strField(mapField(snap, records.SessionMetaKey), "rootProfileId"), liveRootPID)
			targetSeeds := surface.ExtractActiveBranchSeeds(snap, targetRootPID, targetIntegrity.EffectiveModels)

			targetInfo, hErr := surface.ComputeImplementationHash(st.Surface, targetSeeds)
			if hErr != nil {
				return hErr
			}

			// Check whether target branch reintroduces any profile or model not in live branch.
			reintroduces := false
			liveProfiles := make(map[string]struct{}, len(liveSeeds.SeedProfileIDs))
			for _, pid := range liveSeeds.SeedProfileIDs {
				liveProfiles[pid] = struct{}{}
			}
			for _, pid := range targetSeeds.SeedProfileIDs {
				if _, exists := liveProfiles[pid]; !exists {
					reintroduces = true
					break
				}
			}
			if !reintroduces {
				liveModels := make(map[string]struct{}, len(liveSeeds.BoundModelKeys)+len(liveSeeds.SeedProfileIDs))
				for _, mk := range liveSeeds.BoundModelKeys {
					liveModels[mk] = struct{}{}
				}
				for _, pid := range liveSeeds.SeedProfileIDs {
					if prof := st.Surface.ProfileMap[pid]; prof != nil && prof.Models.Default != "" {
						liveModels[prof.Models.Default] = struct{}{}
					}
				}
				for _, mk := range targetSeeds.BoundModelKeys {
					if _, exists := liveModels[mk]; !exists {
						reintroduces = true
						break
					}
				}
			}

			targetBoundHash := strField(mapField(snap, records.BindingKey), "boundHash")
			if reintroduces && targetBoundHash != "" && targetBoundHash != targetInfo.Hash {
				return errors.NewService("implementation-incompatible", 409, "", map[string]any{
					"boundHash":     targetBoundHash,
					"availableHash": targetInfo.Hash,
					"reason":        "reintroduces-drifted-entity",
				})
			}

			fallbackUpdates = targetIntegrity.FallbackUpdates
			bc := storage.Change{
				ID: records.BindingKey,
				Value: records.BindingRecord{
					BoundHash: targetInfo.Hash,
					BoundAt:   util.NowISO(),
				},
			}
			bindingChange = &bc
		}

		// 7. Construct explicit forkNode, freeze old branch, create new branch, advance current.
		curBranch, ok := tl.Branches[tl.Current.BranchID]
		if !ok {
			return errors.NewService("corrupt-session", 503, "", nil)
		}
		nextSeq := st.Journal.Seq() + 1
		newBranchID := util.NewUUID()
		forkNodeID := util.NewUUID()
		stamp := util.NowISO()

		frozenOld := records.FreezeBranch(curBranch)
		forkNode, err := records.NewTimelineNode(forkNodeID, &targetNode, nextSeq, "rewind")
		if err != nil {
			return err
		}
		newBranch, err := records.NewBranch(newBranchID, forkNodeID, targetNode.NodeID, nextSeq)
		if err != nil {
			return err
		}
		newCur := records.CurrentMarker{
			BranchID: newBranchID,
			Head:     forkNodeID,
		}

		changes := []storage.Change{
			{ID: records.BranchPrefix + tl.Current.BranchID, Value: frozenOld},
			{ID: records.NodePrefix + forkNodeID, Value: forkNode},
			{ID: records.BranchPrefix + newBranchID, Value: newBranch},
			{ID: records.CurrentKey, Value: newCur},
		}

		handled := make(map[string]struct{})
		var fallbackWatchEvents []map[string]any

		// 8. Restore session:meta preserving live session-global fields (metadata, updatedAt,
		//    limitOverrides, maxSessionTokens) while restoring foregroundConversationId from snap.
		if snapMeta := mapField(snap, records.SessionMetaKey); snapMeta != nil {
			restoredMeta := cloneMap(snapMeta)
			if liveMeta := mapField(liveWS, records.SessionMetaKey); liveMeta != nil {
				if lm := mapField(liveMeta, "metadata"); len(lm) > 0 {
					restoredMeta["metadata"] = cloneMap(lm)
				} else {
					delete(restoredMeta, "metadata")
				}
				if u := strField(liveMeta, "updatedAt"); u != "" {
					restoredMeta["updatedAt"] = u
				}
				if lo := mapField(liveMeta, "limitOverrides"); lo != nil {
					restoredMeta["limitOverrides"] = cloneMap(lo)
				} else {
					delete(restoredMeta, "limitOverrides")
				}
				if rawMax, hasMax := liveMeta["maxSessionTokens"]; hasMax {
					restoredMeta["maxSessionTokens"] = util.DeepCloneJSON(rawMax)
				} else {
					delete(restoredMeta, "maxSessionTokens")
				}
				if strField(restoredMeta, "rootConversationId") == "" {
					if rcid := strField(liveMeta, "rootConversationId"); rcid != "" {
						restoredMeta["rootConversationId"] = rcid
					}
				}
			}
			changes = append(changes, storage.Change{
				ID:    records.SessionMetaKey,
				Value: restoredMeta,
			})
			handled[records.SessionMetaKey] = struct{}{}
		}

		// 9. Restore conversations, materialize fallbackUpdates ONLY on non-closed conversations
		//    (closed conversations remain immutable), and trim compaction views cleanly.
		for _, key := range slices.Sorted(maps.Keys(snap)) {
			if !strings.HasPrefix(key, records.ConversationPrefix) {
				continue
			}
			val, ok := snap[key].(map[string]any)
			if !ok || val == nil {
				continue
			}
			cid := cmp.Or(strField(val, "conversationId"), strings.TrimPrefix(key, records.ConversationPrefix))
			upd := cloneMap(val)
			upd["activeBranchId"] = newBranchID

			if strField(upd, "lifecycle") != string(records.LifecycleClosed) {
				if plan, hasFB := fallbackUpdates[cid]; hasFB && plan.UpdatedActiveBinding != nil {
					upd["activeBinding"] = cloneMap(plan.UpdatedActiveBinding)
					upd["updatedAt"] = stamp

					var prof = st.Surface.ProfileMap[strField(upd, "profileKey")]
					prevModel, prevEffort, prevMaxOut := collaboration.EffectiveBindingValues(val, prof)
					nextModel, nextEffort, nextMaxOut := collaboration.EffectiveBindingValues(upd, prof)

					// Strict ASCII order: "effort" < "maxOutputTokens" < "model".
					var changedFields []string
					if !equalOptStr(prevEffort, nextEffort) {
						changedFields = append(changedFields, "effort")
					}
					if !equalOptU64(prevMaxOut, nextMaxOut) {
						changedFields = append(changedFields, "maxOutputTokens")
					}
					if prevModel != nextModel {
						changedFields = append(changedFields, "model")
					}
					if len(changedFields) > 0 {
						bev := map[string]any{
							"type":           observation.WatchEventTypeConversationBinding,
							"commitSeq":      nextSeq,
							"conversationId": cid,
							"model":          nextModel,
							"changedFields":  changedFields,
							"fallbackReason": string(plan.Reason),
						}
						if nextEffort != nil {
							bev["effort"] = *nextEffort
						}
						if nextMaxOut != nil {
							bev["maxOutputTokens"] = *nextMaxOut
						}
						fallbackWatchEvents = append(fallbackWatchEvents, bev)
					}
				}
			}

			msgCount, _ := u64Field(upd, "messageCount")

			// Inherit & trim active CompactionView (versioned `conv:<cid>:compaction:<viewId>`
			// or legacy `conv:<cid>:compaction`) to rewound messageCount - 1.
			snapCompRec, _, ckey := loadActiveCompactionView(snap, cid)
			maxIdx := int64(msgCount) - 1
			trimmed := rtcontext.TrimCompactionViewToMessages(snapCompRec, maxIdx)
			if trimmed == nil {
				delete(upd, "activeCompactionViewId")
			}

			changes = append(changes, storage.Change{
				ID:    key,
				Value: upd,
			})
			handled[key] = struct{}{}

			if ckey != "" {
				if trimmed != nil {
					changes = append(changes, storage.Change{
						ID:    ckey,
						Value: trimmed,
					})
				} else if rawLive, exists := liveWS[ckey]; exists && rawLive != nil {
					changes = append(changes, storage.Change{
						ID:    ckey,
						Value: nil,
					})
				}
				handled[ckey] = struct{}{}
			}
		}

		// 10. Restore EVERY other branch-scoped record in snap (msg, turn, call, interaction,
		//     delegation, subtree-close, task-board, inbox, pending-directive, session:overrides).
		liveSeqMap := st.Journal.Secondary().LatestLiveSeq
		for _, key := range slices.Sorted(maps.Keys(snap)) {
			if _, done := handled[key]; done || !isBranchScopedKey(key) {
				continue
			}
			handled[key] = struct{}{}
			val := snap[key]
			if val == nil {
				if _, live := liveSeqMap[key]; live {
					changes = append(changes, storage.Change{ID: key, Value: nil})
				}
				continue
			}
			// Skip redundant physical write if live head already points to exact untouched version on pathSeqs.
			if liveSeq, live := liveSeqMap[key]; live && liveSeq <= targetNode.Seq {
				if _, onPath := pathSeqs[liveSeq]; onPath {
					continue
				}
			}
			changes = append(changes, storage.Change{
				ID:    key,
				Value: util.DeepCloneJSON(val),
			})
		}

		// 11. Tombstone EVERY live branch-scoped key absent from snap (including delegation:* & subtree-close:*).
		for _, key := range slices.Sorted(maps.Keys(liveSeqMap)) {
			if _, done := handled[key]; done || !isBranchScopedKey(key) {
				continue
			}
			if val, exists := snap[key]; !exists || val == nil {
				handled[key] = struct{}{}
				changes = append(changes, storage.Change{ID: key, Value: nil})
			}
		}

		// 12. Append reconciled binding, rewind audit record, and optional rewind-op:<operationId>.
		if bindingChange != nil {
			changes = append(changes, *bindingChange)
		}
		changes = append(changes, storage.Change{
			ID: records.RewindPrefix + util.NewUUID(),
			Value: records.RewindRecord{
				FromBranchID: tl.Current.BranchID,
				ToBranchID:   newBranchID,
				PointID:      opts.PointID,
				TargetNodeID: targetNode.NodeID,
				CreatedAt:    stamp,
			},
		})
		if opts.OperationID != "" {
			opRec := records.RewindOpRecord{
				OperationID:  opts.OperationID,
				PointID:      opts.PointID,
				ExpectedHead: reqExpectedMap,
				BranchID:     newBranchID,
				Head:         forkNodeID,
				CreatedAt:    stamp,
			}
			changes = append(changes, storage.Change{
				ID:    records.RewindOpPrefix + opts.OperationID,
				Value: opRec,
			})
		}

		st.Journal.RequestForcedPublication()
		if _, err := st.Journal.Append(changes); err != nil {
			return err
		}

		// 13. Clear coldOpenDrifted, refresh implementation info, reload session overrides,
		//     resync DependencyWaitGraph & per-conversation drivers, and emit WatchEvents.
		st.ColdOpenDrifted = false
		if st.Surface != nil {
			if _, rErr := s.core.RefreshImplementationInfoLocked(st); rErr != nil {
				return rErr
			}
		}
		if rawOv, ok := st.Journal.WorkingSet()[records.SessionOverridesKey]; ok && rawOv != nil {
			if layer, oErr := surface.OverridesLayerFromJSON(rawOv); oErr == nil {
				st.SessionOverrides = &records.SessionOverridesRecord{
					ToolGroups: overrideMapToStrings(layer.ToolGroups),
					Tools:      overrideMapToStrings(layer.Tools),
				}
			}
		} else {
			st.SessionOverrides = nil
		}

		s.waitGraph.SyncDelegationEdgesFromState(st)
		s.syncAllDriversAfterRewindLocked(st)

		if len(fallbackWatchEvents) > 0 && st.WatchSink != nil {
			for _, ev := range fallbackWatchEvents {
				st.WatchSink.EmitTransient(ev)
			}
		}
		s.core.NotifyStateChange()

		result = RewindResult{
			BranchID: newBranchID,
			Head:     forkNodeID,
			PointID:  opts.PointID,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	s.OnIdleChange()
	return &result, nil
}

func (s *Session) syncAllDriversAfterRewindLocked(st *host.SessionState) {
	s.driversMu.Lock()
	drivers := make(map[string]*execution.ConversationTurnDriver, len(s.drivers))
	maps.Copy(drivers, s.drivers)
	s.driversMu.Unlock()

	for cid, drv := range drivers {
		if drv == nil {
			continue
		}
		drv.ClearPendingQueuesLocked()
		if conv := st.GetConversation(cid); conv != nil {
			drv.SyncFromRecordLocked(st, conv)
		}
	}
}

// ==================== Rebind ====================

// Rebind reconciles the session's bound implementation hash and materializes any `bindingFallback(PhaseRebind)`
// updates on non-closed conversations while quiescent:
//   - Rejects busy sessions (`409 session-busy`);
//   - Checks `ExpectedCommitSeq` (`409 stale-branch`) and `ExpectedHash` (`409 implementation-mismatch`);
//   - Validates active-branch referential integrity (`integrity.FirstError()`);
//   - Materializes fallback updates on non-closed conversations via `CommitWithTimelineLocked` (advancing
//     the branch head so subsequent ForkSession / Rewind preserve updated bindings and emitting
//     `conversation_binding` events with `fallbackReason`); pure binding-only rebinds commit via
//     `CommitAccountingChangesLocked`;
//   - Clears `st.ColdOpenDrifted = false` and refreshes `ImplementationStatus`.
func (s *Session) Rebind(ctx context.Context, opts RebindOptions) (*host.ImplementationStatus, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	var status host.ImplementationStatus
	err := s.core.WithState(ctx, func(st *host.SessionState) error {
		if s.IsBusyLocked(st) {
			return errors.NewService("session-busy", 409, "", nil)
		}
		if opts.ExpectedCommitSeq != nil && st.Journal.Seq() != *opts.ExpectedCommitSeq {
			return errors.NewService("stale-branch", 409, "", map[string]any{
				"expectedCommitSeq": *opts.ExpectedCommitSeq,
				"actual":            st.Journal.Seq(),
			})
		}

		ws := st.Journal.WorkingSet()
		integrity := surface.CheckActiveBranchReferentialIntegrity(
			ws,
			st.Surface,
			st.BindingFallback,
			st.SessionID,
			surface.PhaseRebind,
		)
		if err := integrity.FirstError(); err != nil {
			return err
		}

		rootPID := strField(mapField(ws, records.SessionMetaKey), "rootProfileId")
		seeds := surface.ExtractActiveBranchSeeds(ws, rootPID, integrity.EffectiveModels)
		info, err := surface.ComputeImplementationHash(st.Surface, seeds)
		if err != nil {
			return err
		}
		if opts.ExpectedHash != "" && info.Hash != opts.ExpectedHash {
			return errors.NewService("implementation-mismatch", 409, "", map[string]any{
				"expectedHash":  opts.ExpectedHash,
				"availableHash": info.Hash,
			})
		}

		stamp := util.NowISO()
		var (
			changes         []storage.Change
			fbReasons       map[string]string
			materializedAny bool
		)
		for _, cid := range slices.Sorted(maps.Keys(integrity.FallbackUpdates)) {
			plan := integrity.FallbackUpdates[cid]
			conv := st.GetConversation(cid)
			if conv == nil || strField(conv, "lifecycle") == string(records.LifecycleClosed) {
				continue
			}
			upd := cloneMap(conv)
			upd["activeBinding"] = cloneMap(plan.UpdatedActiveBinding)
			upd["updatedAt"] = stamp
			changes = append(changes, storage.Change{
				ID:    records.ConversationKey(cid),
				Value: upd,
			})
			if fbReasons == nil {
				fbReasons = make(map[string]string)
			}
			fbReasons[cid] = string(plan.Reason)
			materializedAny = true
		}

		bindingCh := storage.Change{
			ID: records.BindingKey,
			Value: records.BindingRecord{
				BoundHash: info.Hash,
				BoundAt:   stamp,
			},
		}

		if materializedAny {
			changes = append(changes, bindingCh)
			if _, cErr := s.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{
				EmitSafePoint:   false,
				FallbackReasons: fbReasons,
			}); cErr != nil {
				return cErr
			}
		} else {
			curBound := strField(mapField(ws, records.BindingKey), "boundHash")
			if curBound != info.Hash {
				if _, cErr := s.core.CommitAccountingChangesLocked(st, []storage.Change{bindingCh}); cErr != nil {
					return cErr
				}
			}
		}

		st.ColdOpenDrifted = false
		refreshed, rErr := s.core.RefreshImplementationInfoLocked(st)
		if rErr != nil {
			return rErr
		}
		status = refreshed
		return nil
	})
	if err != nil {
		return nil, err
	}
	s.OnIdleChange()
	return &status, nil
}

func equalOptStr(a, b *string) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}

func equalOptU64(a, b *uint64) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}
