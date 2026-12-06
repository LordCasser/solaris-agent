package storage

import (
	"cmp"
	"encoding/json"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/internal/records"
	"github.com/LordCasser/solaris-agent/go/internal/util"
)

// BranchCallMeta pairs a branch-visible call record key and commit seq with its CallMeta.
type BranchCallMeta struct {
	Key  string
	Seq  uint64
	Meta records.CallMeta
}

// BranchRequestMeta pairs a branch-visible request commit seq with its RequestMeta.
type BranchRequestMeta struct {
	CommitSeq uint64
	Meta      records.RequestMeta
}

// ArtifactProducerMatch pairs a closed artifact-producing CallMeta with its resolved 64-hex digest.
type ArtifactProducerMatch struct {
	Meta   records.CallMeta
	Digest string
}

// Timeline parses and validates the active working-set timeline DAG.
func (j *Journal) Timeline() (*records.TimelineIndex, error) {
	return records.CheckedTimeline(j.workingSet)
}

// GetRecord returns the latest live (non-null) logical value of id on the active branch
// (checking workingSet first with zero pread, then verified pread if disk-resident).
func (j *Journal) GetRecord(id string) (any, error) {
	if val, ok := j.workingSet[id]; ok {
		return util.DeepCloneJSON(val), nil
	}
	seq, ok := j.secondary.LatestLiveSeq[id]
	if !ok {
		return nil, nil
	}
	val, err := j.ReadRecordAtSeq(seq, id)
	if err != nil {
		return nil, err
	}
	return val, nil
}

// GetRecordInBranch returns the latest non-null logical value of id visible in branchSeqs
// (nil branchSeqs queries the active branch).
func (j *Journal) GetRecordInBranch(id string, branchSeqs map[uint64]struct{}) (any, error) {
	if branchSeqs == nil {
		return j.GetRecord(id)
	}
	slots := j.secondary.VersionSeqs[id]
	for i := len(slots) - 1; i >= 0; i-- {
		if _, ok := branchSeqs[slots[i].Seq]; ok {
			val, err := j.ReadRecordAtSeq(slots[i].Seq, id)
			if err != nil {
				return nil, err
			}
			return val, nil
		}
	}
	return nil, nil
}

// ActiveConversationMessagesMeta returns active-branch MsgSlots for cid in ascending numeric index order (0 pread).
func (j *Journal) ActiveConversationMessagesMeta(cid string) []MsgSlot {
	cmap := j.secondary.ActiveMsgsByConv[cid]
	if len(cmap) == 0 {
		return nil
	}
	indices := slices.Sorted(maps.Keys(cmap))
	out := make([]MsgSlot, len(indices))
	for i, idx := range indices {
		out[i] = cmap[idx]
	}
	return out
}

// ActiveConversationMessageCount returns the live message count for cid on the active branch (0 pread).
func (j *Journal) ActiveConversationMessageCount(cid string) uint64 {
	return uint64(len(j.secondary.ActiveMsgsByConv[cid]))
}

// ResolveBranchMessagesMeta returns a branch's visible MsgSlots for cid in ascending index order (0 pread).
func (j *Journal) ResolveBranchMessagesMeta(cid string, branchSeqs map[uint64]struct{}) []MsgSlot {
	if branchSeqs == nil {
		return j.ActiveConversationMessagesMeta(cid)
	}
	keysByIdx := j.secondary.MsgKeysByConv[cid]
	if len(keysByIdx) == 0 {
		return nil
	}
	indices := slices.Sorted(maps.Keys(keysByIdx))
	var out []MsgSlot
	for _, idx := range indices {
		key := keysByIdx[idx]
		slots := j.secondary.VersionSeqs[key]
		for i := len(slots) - 1; i >= 0; i-- {
			s := slots[i].Seq
			if _, ok := branchSeqs[s]; ok {
				if meta, exists := j.secondary.MsgMetaBySeq[keySeq{key: key, seq: s}]; exists {
					out = append(out, MsgSlot{Seq: s, Meta: meta})
				}
				break
			}
		}
	}
	return out
}

// ResolveAllBranchMessagesMeta resolves all branch-visible MessageMeta across all conversations
// in deterministic (cid ASCII ASC, index ASC) order (0 pread).
func (j *Journal) ResolveAllBranchMessagesMeta(branchSeqs map[uint64]struct{}) []records.MessageMeta {
	var out []records.MessageMeta
	if branchSeqs == nil {
		for _, cmap := range j.secondary.ActiveMsgsByConv {
			for _, slot := range cmap {
				out = append(out, slot.Meta)
			}
		}
	} else {
		for _, keysByIdx := range j.secondary.MsgKeysByConv {
			for _, key := range keysByIdx {
				slots := j.secondary.VersionSeqs[key]
				for i := len(slots) - 1; i >= 0; i-- {
					s := slots[i].Seq
					if _, ok := branchSeqs[s]; ok {
						if meta, exists := j.secondary.MsgMetaBySeq[keySeq{key: key, seq: s}]; exists {
							out = append(out, meta)
						}
						break
					}
				}
			}
		}
	}
	slices.SortFunc(out, func(a, b records.MessageMeta) int {
		if c := cmp.Compare(a.CID, b.CID); c != 0 {
			return c
		}
		return cmp.Compare(a.Index, b.Index)
	})
	return out
}

// ResolveCallMetaInBranch resolves a single call:<callRef> (seq, *CallMeta) on the target branch (0 pread).
func (j *Journal) ResolveCallMetaInBranch(callRef string, branchSeqs map[uint64]struct{}) (uint64, *records.CallMeta, bool) {
	key := records.CallKey(callRef)
	if branchSeqs == nil {
		slot, ok := j.secondary.ActiveCalls[key]
		if !ok {
			return 0, nil, false
		}
		m := slot.meta
		return slot.seq, &m, true
	}
	slots := j.secondary.VersionSeqs[key]
	for i := len(slots) - 1; i >= 0; i-- {
		s := slots[i].Seq
		if _, ok := branchSeqs[s]; ok {
			if m, exists := j.secondary.CallMetaBySeq[keySeq{key: key, seq: s}]; exists {
				copyM := m
				return s, &copyM, true
			}
			return 0, nil, false
		}
	}
	return 0, nil, false
}

// ResolveBranchCallsMeta resolves all branch-visible call:* entries in deterministic
// (firstCommitSeq ASC, changeIndex ASC, key ASCII ASC) order.
func (j *Journal) ResolveBranchCallsMeta(branchSeqs map[uint64]struct{}) []BranchCallMeta {
	type item struct {
		firstSeq uint64
		firstIdx int
		key      string
		seq      uint64
		meta     records.CallMeta
	}
	var items []item
	for _, key := range j.order {
		if !strings.HasPrefix(key, records.CallPrefix) {
			continue
		}
		var seq uint64
		var meta records.CallMeta
		found := false
		if branchSeqs == nil {
			if slot, ok := j.secondary.ActiveCalls[key]; ok {
				seq, meta, found = slot.seq, slot.meta, true
			}
		} else {
			slots := j.secondary.VersionSeqs[key]
			for i := len(slots) - 1; i >= 0; i-- {
				s := slots[i].Seq
				if _, ok := branchSeqs[s]; ok {
					if m, exists := j.secondary.CallMetaBySeq[keySeq{key: key, seq: s}]; exists {
						seq, meta, found = s, m, true
					}
					break
				}
			}
		}
		if !found {
			continue
		}
		firstSeq, firstIdx := seq, meta.ChangeIndex
		if slots := j.secondary.VersionSeqs[key]; len(slots) > 0 {
			if branchSeqs == nil {
				firstSeq, firstIdx = slots[0].Seq, slots[0].ChangeIdx
			} else {
				for _, sl := range slots {
					if _, ok := branchSeqs[sl.Seq]; ok {
						firstSeq, firstIdx = sl.Seq, sl.ChangeIdx
						break
					}
				}
			}
		}
		items = append(items, item{
			firstSeq: firstSeq,
			firstIdx: firstIdx,
			key:      key,
			seq:      seq,
			meta:     meta,
		})
	}
	slices.SortFunc(items, func(a, b item) int {
		if c := cmp.Compare(a.firstSeq, b.firstSeq); c != 0 {
			return c
		}
		if c := cmp.Compare(a.firstIdx, b.firstIdx); c != 0 {
			return c
		}
		return cmp.Compare(a.key, b.key)
	})
	out := make([]BranchCallMeta, len(items))
	for i, it := range items {
		out[i] = BranchCallMeta{Key: it.key, Seq: it.seq, Meta: it.meta}
	}
	return out
}

// ResolveBranchRequestsMeta resolves all branch-visible (commitSeq, RequestMeta) entries in
// deterministic (commitSeq ASC, requestRef ASCII ASC) order using timeline-interval branch visibility.
func (j *Journal) ResolveBranchRequestsMeta(
	timeline *records.TimelineIndex,
	targetBranchID string,
	visSeqs map[uint64]struct{},
) []BranchRequestMeta {
	fallbackAll := func() []BranchRequestMeta {
		out := make([]BranchRequestMeta, 0, len(j.secondary.RequestKeys))
		for reqKey := range j.secondary.RequestKeys {
			meta, ok := j.secondary.LatestRequests[reqKey]
			if !ok {
				continue
			}
			seq := j.secondary.LatestRequestSeq[reqKey]
			out = append(out, BranchRequestMeta{CommitSeq: seq, Meta: meta})
		}
		slices.SortFunc(out, func(a, b BranchRequestMeta) int {
			if c := cmp.Compare(a.CommitSeq, b.CommitSeq); c != 0 {
				return c
			}
			return cmp.Compare(a.Meta.RequestRef, b.Meta.RequestRef)
		})
		return out
	}

	if timeline == nil || targetBranchID == "" || visSeqs == nil || len(timeline.Branches) == 0 {
		return fallbackAll()
	}

	isSeqVisible := buildTimelineVisibilityPredicate(timeline, targetBranchID, visSeqs)

	var out []BranchRequestMeta
	for reqKey := range j.secondary.RequestKeys {
		slots := j.secondary.VersionSeqs[reqKey]
		for i := len(slots) - 1; i >= 0; i-- {
			s := slots[i].Seq
			if isSeqVisible(s) {
				if meta, ok := j.secondary.RequestMetaBySeq[keySeq{key: reqKey, seq: s}]; ok {
					out = append(out, BranchRequestMeta{CommitSeq: s, Meta: meta})
				}
				break
			}
		}
	}
	slices.SortFunc(out, func(a, b BranchRequestMeta) int {
		if c := cmp.Compare(a.CommitSeq, b.CommitSeq); c != 0 {
			return c
		}
		return cmp.Compare(a.Meta.RequestRef, b.Meta.RequestRef)
	})
	return out
}

func buildTimelineVisibilityPredicate(
	tl *records.TimelineIndex,
	targetBranchID string,
	visSeqs map[uint64]struct{},
) func(uint64) bool {
	nodeSeqs := make(map[uint64]struct{}, len(tl.Nodes))
	for _, n := range tl.Nodes {
		nodeSeqs[n.Seq] = struct{}{}
	}
	type branchCreated struct {
		id         string
		createdSeq uint64
	}
	branchesByCreated := make([]branchCreated, 0, len(tl.Branches))
	for bid, br := range tl.Branches {
		branchesByCreated = append(branchesByCreated, branchCreated{id: bid, createdSeq: br.CreatedSeq})
	}
	slices.SortFunc(branchesByCreated, func(a, b branchCreated) int {
		if c := cmp.Compare(a.createdSeq, b.createdSeq); c != 0 {
			return c
		}
		return cmp.Compare(a.id, b.id)
	})

	writeBranch := func(s uint64) (string, bool) {
		for i := len(branchesByCreated) - 1; i >= 0; i-- {
			if branchesByCreated[i].createdSeq <= s {
				return branchesByCreated[i].id, true
			}
		}
		return "", false
	}

	ancestorCuts := make(map[string]uint64)
	visited := map[string]struct{}{targetBranchID: {}}
	currBID := targetBranchID
	for {
		currB, ok := tl.Branches[currBID]
		if !ok {
			break
		}
		baseNode, ok := tl.Nodes[currB.BaseHead]
		if !ok {
			break
		}
		baseSeq := baseNode.Seq
		ancBID, ok := writeBranch(baseSeq)
		if !ok || ancBID == currBID {
			break
		}
		if _, dup := visited[ancBID]; dup {
			break
		}
		visited[ancBID] = struct{}{}
		ancestorCuts[ancBID] = baseSeq
		currBID = ancBID
	}

	return func(s uint64) bool {
		if _, isNodeSeq := nodeSeqs[s]; isNodeSeq {
			_, ok := visSeqs[s]
			return ok
		}
		wb, ok := writeBranch(s)
		if !ok {
			return false
		}
		if wb == targetBranchID {
			return true
		}
		cut, hasCut := ancestorCuts[wb]
		return hasCut && s <= cut
	}
}

// ReadMessageAtSeq loads a single message `conv:<cid>:msg:<index>` at a known commit seq via shallow pread.
func (j *Journal) ReadMessageAtSeq(cid string, index, seq uint64) (map[string]any, error) {
	val, err := j.ReadRecordAtSeq(seq, records.MessageKey(cid, index))
	if err != nil || val == nil {
		return nil, err
	}
	obj, _ := val.(map[string]any)
	return obj, nil
}

// LoadConversationMessages loads all active-branch messages for cid in ascending numeric index order.
func (j *Journal) LoadConversationMessages(cid string) ([]map[string]any, error) {
	slots := j.ActiveConversationMessagesMeta(cid)
	if len(slots) == 0 {
		return nil, nil
	}
	out := make([]map[string]any, 0, len(slots))
	for _, slot := range slots {
		msg, err := j.ReadMessageAtSeq(cid, slot.Meta.Index, slot.Seq)
		if err != nil {
			return nil, err
		}
		if msg != nil {
			out = append(out, msg)
		}
	}
	return out, nil
}

// LoadConversationActiveWindowMessages loads ONLY the uncompacted + kept message window for cid
// when compView is present, skipping compacted historical spans cleanly.
func (j *Journal) LoadConversationActiveWindowMessages(cid string, compView map[string]any) ([]map[string]any, error) {
	if compView == nil {
		return j.LoadConversationMessages(cid)
	}
	cmap := j.secondary.ActiveMsgsByConv[cid]
	if len(cmap) == 0 {
		return nil, nil
	}

	needed := make(map[uint64]struct{})
	if entries, ok := compView["entries"].([]any); ok {
		for _, item := range entries {
			eObj, ok := item.(map[string]any)
			if !ok {
				continue
			}
			kind, _ := eObj["kind"].(string)
			action, _ := eObj["action"].(string)
			if kind != "keep" && action != "keep" {
				continue
			}
			if s, okS := util.ParseSafeNonNegInt(eObj["startMsgIndex"]); okS {
				if e, okE := util.ParseSafeNonNegInt(eObj["endMsgIndex"]); okE {
					for idx := range cmap {
						if idx >= s && idx <= e {
							needed[idx] = struct{}{}
						}
					}
				}
			}
			if rangesMap, ok := eObj["unitRanges"].(map[string]any); ok {
				for _, rv := range rangesMap {
					rObj, ok := rv.(map[string]any)
					if !ok {
						continue
					}
					if s, okS := util.ParseSafeNonNegInt(rObj["startMsgIndex"]); okS {
						if e, okE := util.ParseSafeNonNegInt(rObj["endMsgIndex"]); okE {
							for idx := range cmap {
								if idx >= s && idx <= e {
									needed[idx] = struct{}{}
								}
							}
						}
					}
				}
			}
			if rangesArr, ok := eObj["unitRanges"].([]any); ok {
				for _, rv := range rangesArr {
					rObj, ok := rv.(map[string]any)
					if !ok {
						continue
					}
					if s, okS := util.ParseSafeNonNegInt(rObj["startMsgIndex"]); okS {
						if e, okE := util.ParseSafeNonNegInt(rObj["endMsgIndex"]); okE {
							for idx := range cmap {
								if idx >= s && idx <= e {
									needed[idx] = struct{}{}
								}
							}
						}
					}
				}
			}
		}
	}

	var startTail uint64
	if covered, ok := util.ParseSafeNonNegInt(compView["coveredThroughMsgIndex"]); ok {
		startTail = covered + 1
	}
	for idx := range cmap {
		if idx >= startTail {
			needed[idx] = struct{}{}
		}
	}

	indices := slices.Sorted(maps.Keys(needed))
	out := make([]map[string]any, 0, len(indices))
	for _, idx := range indices {
		slot := cmap[idx]
		msg, err := j.ReadMessageAtSeq(cid, idx, slot.Seq)
		if err != nil {
			return nil, err
		}
		if msg != nil {
			out = append(out, msg)
		}
	}
	return out, nil
}

// LoadLastConversationMessage loads the highest-index active message for cid (at most 1 shallow pread).
func (j *Journal) LoadLastConversationMessage(cid string) (map[string]any, error) {
	cmap := j.secondary.ActiveMsgsByConv[cid]
	if len(cmap) == 0 {
		return nil, nil
	}
	var maxIdx uint64
	first := true
	for idx := range cmap {
		if first || idx > maxIdx {
			maxIdx = idx
			first = false
		}
	}
	slot := cmap[maxIdx]
	return j.ReadMessageAtSeq(cid, maxIdx, slot.Seq)
}

// ClosedBoundaryIndex returns the highest exclusive message index with zero open tool calls (0 pread).
func (j *Journal) ClosedBoundaryIndex(cid string) uint64 {
	slots := j.ActiveConversationMessagesMeta(cid)
	openRefs := make(map[string]struct{})
	var lastClosed uint64
	for _, slot := range slots {
		switch slot.Meta.Role {
		case "assistant":
			for _, ref := range slot.Meta.AssistantToolCallRefs {
				openRefs[ref] = struct{}{}
			}
			if len(openRefs) == 0 {
				lastClosed = slot.Meta.Index + 1
			}
		case "tool":
			ref := cmp.Or(slot.Meta.CallRef, slot.Meta.CallID)
			if ref != "" {
				delete(openRefs, ref)
			}
			if len(openRefs) == 0 {
				lastClosed = slot.Meta.Index + 1
			}
		default:
			if len(openRefs) == 0 {
				lastClosed = slot.Meta.Index + 1
			}
		}
	}
	return lastClosed
}

// LoadConversationTurns loads all active-branch turns for cid sorted by (createdAt, turnId).
func (j *Journal) LoadConversationTurns(cid string) ([]map[string]any, error) {
	tmap := j.secondary.ActiveTurnsByConv[cid]
	if len(tmap) == 0 {
		return nil, nil
	}
	type target struct {
		createdAt string
		turnID    string
		key       string
		seq       uint64
	}
	targets := make([]target, 0, len(tmap))
	for key, slot := range tmap {
		targets = append(targets, target{
			createdAt: slot.meta.CreatedAt,
			turnID:    slot.meta.TurnID,
			key:       key,
			seq:       slot.seq,
		})
	}
	slices.SortFunc(targets, func(a, b target) int {
		if c := cmp.Compare(a.createdAt, b.createdAt); c != 0 {
			return c
		}
		return cmp.Compare(a.turnID, b.turnID)
	})
	out := make([]map[string]any, 0, len(targets))
	for _, t := range targets {
		val, err := j.ReadRecordAtSeq(t.seq, t.key)
		if err != nil {
			return nil, err
		}
		if obj, ok := val.(map[string]any); ok && obj != nil {
			out = append(out, obj)
		}
	}
	return out, nil
}

// LoadConversationTurnsInBranch loads all turns for cid visible in branchSeqs sorted by (createdAt, turnId).
func (j *Journal) LoadConversationTurnsInBranch(cid string, branchSeqs map[uint64]struct{}) ([]map[string]any, error) {
	if branchSeqs == nil {
		return j.LoadConversationTurns(cid)
	}
	keys := j.secondary.TurnKeysByConv[cid]
	if len(keys) == 0 {
		return nil, nil
	}
	type target struct {
		createdAt string
		turnID    string
		key       string
		seq       uint64
	}
	var targets []target
	for key := range keys {
		slots := j.secondary.VersionSeqs[key]
		for i := len(slots) - 1; i >= 0; i-- {
			s := slots[i].Seq
			if _, ok := branchSeqs[s]; ok {
				if meta, exists := j.secondary.TurnMetaBySeq[keySeq{key: key, seq: s}]; exists {
					targets = append(targets, target{
						createdAt: meta.CreatedAt,
						turnID:    meta.TurnID,
						key:       key,
						seq:       s,
					})
				}
				break
			}
		}
	}
	slices.SortFunc(targets, func(a, b target) int {
		if c := cmp.Compare(a.createdAt, b.createdAt); c != 0 {
			return c
		}
		return cmp.Compare(a.turnID, b.turnID)
	})
	out := make([]map[string]any, 0, len(targets))
	for _, t := range targets {
		val, err := j.ReadRecordAtSeq(t.seq, t.key)
		if err != nil {
			return nil, err
		}
		if obj, ok := val.(map[string]any); ok && obj != nil {
			out = append(out, obj)
		}
	}
	return out, nil
}

// LoadTurnDelegationMaps returns all active-branch delegation:* record maps owned by (cid, turnID)
// in O(turn delegations) with ZERO historical pread, sorted by (createdAt, delegationRef).
func (j *Journal) LoadTurnDelegationMaps(cid, turnID string) []map[string]any {
	bucket := j.secondary.ActiveDelegationsByTurn[[2]string{cid, turnID}]
	if len(bucket) == 0 {
		return nil
	}
	out := make([]map[string]any, 0, len(bucket))
	for key := range bucket {
		if val, ok := j.workingSet[key].(map[string]any); ok && val != nil {
			cloned, _ := util.DeepCloneJSON(val).(map[string]any)
			out = append(out, cloned)
		}
	}
	slices.SortFunc(out, func(a, b map[string]any) int {
		ca, _ := a["createdAt"].(string)
		cb, _ := b["createdAt"].(string)
		if c := cmp.Compare(ca, cb); c != 0 {
			return c
		}
		da, _ := a["delegationRef"].(string)
		db, _ := b["delegationRef"].(string)
		return cmp.Compare(da, db)
	})
	return out
}

// LoadTurnDelegations returns all active-branch delegation:* records owned by (cid, turnID)
// in O(turn delegations) with ZERO historical pread, sorted by (CreatedAt, DelegationRef).
func (j *Journal) LoadTurnDelegations(cid, turnID string) ([]*records.DelegationRecord, error) {
	items := j.LoadTurnDelegationMaps(cid, turnID)
	if len(items) == 0 {
		return nil, nil
	}
	out := make([]*records.DelegationRecord, 0, len(items))
	for _, m := range items {
		raw, err := util.MarshalNoEscape(m)
		if err != nil {
			return nil, corruptSessionError()
		}
		var rec records.DelegationRecord
		if err := json.Unmarshal(raw, &rec); err != nil {
			return nil, corruptSessionError()
		}
		out = append(out, &rec)
	}
	return out, nil
}

// LoadUnseenSettledDelegationsForTurn returns settled delegations owned by (cid, turnID)
// not yet delivered via delegation_settled or observed via conversation_observe (0 pread).
func (j *Journal) LoadUnseenSettledDelegationsForTurn(cid, turnID string) ([]*records.DelegationRecord, error) {
	all, err := j.LoadTurnDelegations(cid, turnID)
	if err != nil {
		return nil, err
	}
	var out []*records.DelegationRecord
	for _, d := range all {
		if !records.IsDelegationUnsettled(d.Status) && !d.DeliveredToDelegator && !d.ObservedByDelegator {
			out = append(out, d)
		}
	}
	return out, nil
}

// CollectOutboundUnsettledDelegationRefs returns unsettled delegationRef strings owned by (cid, turnID)
// in deterministic (createdAt, delegationRef) order (0 pread).
func (j *Journal) CollectOutboundUnsettledDelegationRefs(cid, turnID string) []string {
	items := j.LoadTurnDelegationMaps(cid, turnID)
	var out []string
	for _, m := range items {
		status, _ := m["status"].(string)
		if records.IsDelegationUnsettled(records.DelegationStatus(status)) {
			if dref, ok := m["delegationRef"].(string); ok && dref != "" {
				out = append(out, dref)
			}
		}
	}
	return out
}

// LatestConfirmedTurnAttemptSample returns the pure O(1) monotonic physical calibration sample
// for (branchID, cid) filtered optionally by non-empty model and modelBindingHash.
// NO business calibration thresholds (4096 floor or 2.5 clamp) are applied in Layer 2!
func (j *Journal) LatestConfirmedTurnAttemptSample(branchID, cid, model, modelBindingHash string) (*CalibrationSlot, bool) {
	if branchID == "" {
		branchID = j.activeBranchID()
	}
	slot, ok := j.secondary.CalibrationSlots[[2]string{branchID, cid}]
	if !ok {
		return nil, false
	}
	if model != "" && slot.Model != model {
		return nil, false
	}
	if modelBindingHash != "" && slot.ModelBindingHash != modelBindingHash {
		return nil, false
	}
	cp := slot
	return &cp, true
}

// ActiveCompactionCommitSeq returns the effective commit seq of the live `conv:<cid>:compaction`
// record on branchID (empty branchID defaults to active branch; returns 0 if none).
func (j *Journal) ActiveCompactionCommitSeq(branchID, cid string) uint64 {
	activeBID := j.activeBranchID()
	if branchID == "" || branchID == activeBID {
		return j.secondary.ActiveCompactionCommitSeq[cid]
	}
	tl, err := records.CheckedTimeline(j.workingSet)
	if err != nil {
		return 0
	}
	vis, err := records.Visible(tl, branchID, "")
	if err != nil || vis == nil {
		return 0
	}
	isVis := buildTimelineVisibilityPredicate(tl, branchID, vis.Seqs)
	key := records.CompactionKey(cid)
	slots := j.secondary.VersionSeqs[key]
	for i := len(slots) - 1; i >= 0; i-- {
		s := slots[i].Seq
		if !isVis(s) {
			continue
		}
		if int(s) >= 1 && int(s) <= len(j.rows) {
			if dig, ok := j.rows[s-1].IDDigest(key); ok {
				if dig == NullValueDigest {
					return 0
				}
				return s
			}
		}
	}
	return 0
}

// LatestAttemptStatus returns the latest committed status for attempt:<ref>:<num> (0 pread).
func (j *Journal) LatestAttemptStatus(attemptKey string) (string, bool) {
	m, ok := j.secondary.LatestAttempts[attemptKey]
	if !ok {
		return "", false
	}
	return m.Status, true
}

// FindLastTurnMeta returns the latest active turn (turnKey, seq, *TurnMeta) for cid matching pred (0 pread).
func (j *Journal) FindLastTurnMeta(cid string, pred func(records.TurnMeta) bool) (string, uint64, *records.TurnMeta, bool) {
	tmap := j.secondary.ActiveTurnsByConv[cid]
	if len(tmap) == 0 {
		return "", 0, nil, false
	}
	type cand struct {
		createdAt string
		turnID    string
		key       string
		seq       uint64
		meta      records.TurnMeta
	}
	var cands []cand
	for key, slot := range tmap {
		if pred != nil && !pred(slot.meta) {
			continue
		}
		cands = append(cands, cand{
			createdAt: slot.meta.CreatedAt,
			turnID:    slot.meta.TurnID,
			key:       key,
			seq:       slot.seq,
			meta:      slot.meta,
		})
	}
	if len(cands) == 0 {
		return "", 0, nil, false
	}
	slices.SortFunc(cands, func(a, b cand) int {
		if c := cmp.Compare(a.createdAt, b.createdAt); c != 0 {
			return c
		}
		return cmp.Compare(a.turnID, b.turnID)
	})
	last := cands[len(cands)-1]
	return last.key, last.seq, &last.meta, true
}

// ProjectUsage computes the zero-pread `usage-statistics@1.0.0` report across all physical branches.
func (j *Journal) ProjectUsage(query records.UsageQuery) (*records.UsageReport, error) {
	attempts, reqs := j.usageIndexSlices()
	return records.ProjectUsageFromAttempts(attempts, reqs, query, j.seq)
}

// ConfirmedSessionTokensLowerBound independently computes confirmed input+output lower bound across all physical attempts.
func (j *Journal) ConfirmedSessionTokensLowerBound() (uint64, error) {
	attempts, reqs := j.usageIndexSlices()
	return records.ConfirmedSessionTokensLowerBound(attempts, reqs)
}

func (j *Journal) usageIndexSlices() ([]*records.AttemptMeta, map[string]*records.RequestMeta) {
	attempts := make([]*records.AttemptMeta, 0, len(j.secondary.LatestAttempts))
	for _, a := range j.secondary.LatestAttempts {
		cp := a
		attempts = append(attempts, &cp)
	}
	reqs := make(map[string]*records.RequestMeta, len(j.secondary.LatestRequests))
	for k, r := range j.secondary.LatestRequests {
		cp := r
		reqs[k] = &cp
	}
	return attempts, reqs
}

// IsPointReady checks zero-pread session quiescence over workingSet + SecondaryMetaIndex.
func (j *Journal) IsPointReady() bool {
	return j.IsPointReadyWithOverlay(nil)
}

// IsPointReadyWithOverlay checks zero-clone, zero-pread session quiescence overlaying pending changes.
func (j *Journal) IsPointReadyWithOverlay(changes []Change) bool {
	overlay := make(map[string]any, len(changes))
	for _, ch := range changes {
		overlay[ch.ID] = ch.Value
	}

	convIDs := make(map[string]struct{})
	for key, val := range j.workingSet {
		if _, overridden := overlay[key]; overridden {
			continue
		}
		obj, ok := val.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		if !checkPointReadyNonMsgEntry(key, obj, convIDs) {
			return false
		}
	}
	for key, val := range overlay {
		obj, ok := val.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		if !checkPointReadyNonMsgEntry(key, obj, convIDs) {
			return false
		}
	}

	msgOverlays := make(map[string]map[uint64]any)
	for key, val := range overlay {
		if cid, idx, ok := records.ParseMessageKey(key); ok {
			if msgOverlays[cid] == nil {
				msgOverlays[cid] = make(map[uint64]any)
			}
			msgOverlays[cid][idx] = val
		}
	}

	for cid := range convIDs {
		openRefs := make(map[string]struct{})
		base := j.secondary.ActiveMsgsByConv[cid]
		ov := msgOverlays[cid]

		idxSet := make(map[uint64]struct{}, len(base)+len(ov))
		for idx := range base {
			idxSet[idx] = struct{}{}
		}
		for idx := range ov {
			idxSet[idx] = struct{}{}
		}
		indices := slices.Sorted(maps.Keys(idxSet))

		for _, idx := range indices {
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
			} else if slot, exists := base[idx]; exists {
				switch slot.Meta.Role {
				case "assistant":
					for _, ref := range slot.Meta.AssistantToolCallRefs {
						openRefs[ref] = struct{}{}
					}
				case "tool":
					ref := cmp.Or(slot.Meta.CallRef, slot.Meta.CallID)
					if ref != "" {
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

func checkPointReadyNonMsgEntry(key string, val map[string]any, convIDs map[string]struct{}) bool {
	status, _ := val["status"].(string)
	switch {
	case strings.HasPrefix(key, records.ConversationPrefix):
		if val["lifecycle"] == string(records.LifecycleActive) {
			return false
		}
		if staged, ok := val["stagedEvents"].([]any); ok && len(staged) > 0 {
			return false
		}
		if cid, ok := val["conversationId"].(string); ok && cid != "" {
			convIDs[cid] = struct{}{}
		}
	case strings.HasPrefix(key, records.DelegationPrefix):
		if records.IsDelegationUnsettled(records.DelegationStatus(status)) {
			return false
		}
	case isTurnKey(key):
		if status == "running" {
			return false
		}
	case strings.HasPrefix(key, records.CallPrefix):
		if status == "running" {
			return false
		}
	case strings.HasPrefix(key, records.InteractionPrefix):
		if status == string(records.InteractionStatusPending) {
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
	default:
		if _, _, ok := records.ParsePendingDirectiveKey(key); ok && status == string(records.PendingDirectiveQueued) {
			return false
		}
	}
	return true
}

// UnpairedAssistantMsgIndices returns (msgIndex, commitSeq) pairs for unpaired assistant messages (0 pread).
func (j *Journal) UnpairedAssistantMsgIndices(cid string) [][2]uint64 {
	slots := j.ActiveConversationMessagesMeta(cid)
	if len(slots) == 0 {
		return nil
	}
	paired := make(map[string]struct{})
	for _, slot := range slots {
		if slot.Meta.Role == "tool" {
			if ref := cmp.Or(slot.Meta.CallRef, slot.Meta.CallID); ref != "" {
				paired[ref] = struct{}{}
			}
		}
	}
	var unpaired [][2]uint64
	for _, slot := range slots {
		if slot.Meta.Role != "assistant" {
			continue
		}
		for _, ref := range slot.Meta.AssistantToolCallRefs {
			if _, ok := paired[ref]; !ok {
				unpaired = append(unpaired, [2]uint64{slot.Meta.Index, slot.Seq})
				break
			}
		}
	}
	return unpaired
}

// DeriveAdmittedDeferredOrder returns admitted deferred tool names for cid strictly in Journal
// physical (commitSeq ASC, changeIdx ASC, key ASCII ASC) order — NEVER map iteration order!
func (j *Journal) DeriveAdmittedDeferredOrder(cid string, effectiveDeferredNames map[string]struct{}) []string {
	if len(effectiveDeferredNames) == 0 {
		return nil
	}
	type searchOrder struct {
		seq       uint64
		changeIdx int
		key       string
		names     []string
	}
	var searches []searchOrder
	for key, slot := range j.secondary.ActiveCalls {
		if slot.meta.ConversationID != cid || !slot.meta.IsAdmittedSearchTools {
			continue
		}
		firstSeq := uint64(math.MaxUint64)
		firstIdx := math.MaxInt
		if vSlots := j.secondary.VersionSeqs[key]; len(vSlots) > 0 {
			for _, vs := range vSlots {
				if cm, ok := j.secondary.CallMetaBySeq[keySeq{key: key, seq: vs.Seq}]; ok && cm.Status == "succeeded" {
					firstSeq = vs.Seq
					firstIdx = cm.ChangeIndex
					break
				}
			}
		}
		searches = append(searches, searchOrder{
			seq:       firstSeq,
			changeIdx: firstIdx,
			key:       key,
			names:     slot.meta.AdmittedToolNames,
		})
	}
	slices.SortFunc(searches, func(a, b searchOrder) int {
		if c := cmp.Compare(a.seq, b.seq); c != 0 {
			return c
		}
		if c := cmp.Compare(a.changeIdx, b.changeIdx); c != 0 {
			return c
		}
		return cmp.Compare(a.key, b.key)
	})
	var ordered []string
	seen := make(map[string]struct{})
	for _, s := range searches {
		for _, name := range s.names {
			if _, allowed := effectiveDeferredNames[name]; !allowed {
				continue
			}
			if _, dup := seen[name]; !dup {
				seen[name] = struct{}{}
				ordered = append(ordered, name)
			}
		}
	}
	return ordered
}

// HasOwnPersistedArtifacts reports whether cid owns any closed artifact-producing call on the active branch (0 pread).
func (j *Journal) HasOwnPersistedArtifacts(cid string) bool {
	for _, slot := range j.secondary.ActiveCalls {
		if slot.meta.ConversationID == cid && slot.meta.IsOwnArtifact {
			return true
		}
	}
	return false
}

// HasCommittedMessageImageRef reports whether any active-branch message carries an externalized image artifactRef (0 pread).
func (j *Journal) HasCommittedMessageImageRef(artifactRef string) bool {
	for _, cmap := range j.secondary.ActiveMsgsByConv {
		for _, slot := range cmap {
			if slices.Contains(slot.Meta.ImageArtifactRefs, artifactRef) {
				return true
			}
		}
	}
	return false
}

// FindMatchingArtifactProducers returns closed artifact-producing calls matching artifactRef
// on the active branch (continuation matches first, then evidence.artifactRef; deterministic key order).
func (j *Journal) FindMatchingArtifactProducers(artifactRef string) []ArtifactProducerMatch {
	isP1 := strings.HasPrefix(artifactRef, "p1.")
	keys := slices.Sorted(maps.Keys(j.secondary.ActiveCalls))
	var contMatches, evMatches []ArtifactProducerMatch
	for _, key := range keys {
		meta := j.secondary.ActiveCalls[key].meta
		if !meta.IsOwnArtifact {
			continue
		}
		if isP1 {
			if meta.P1 == artifactRef && meta.ContinuationDigest != "" {
				contMatches = append(contMatches, ArtifactProducerMatch{Meta: meta, Digest: meta.ContinuationDigest})
			}
		} else {
			if meta.ContinuationDigest == artifactRef {
				contMatches = append(contMatches, ArtifactProducerMatch{Meta: meta, Digest: artifactRef})
			} else if meta.EvidenceArtifactRef == artifactRef {
				evMatches = append(evMatches, ArtifactProducerMatch{Meta: meta, Digest: artifactRef})
			}
		}
	}
	return append(contMatches, evMatches...)
}

// FindLastCommittedTurnAnnouncedPoolJSON performs an O(1) shallow lookup of the most recent
// durably committed `purpose == "turn"` request's announcedToolPool for cid (at most 1 shallow pread).
func (j *Journal) FindLastCommittedTurnAnnouncedPoolJSON(cid string) (map[string]any, error) {
	slots := j.ActiveConversationMessagesMeta(cid)
	for i := len(slots) - 1; i >= 0; i-- {
		slot := slots[i]
		if slot.Meta.Role != "assistant" || slot.Meta.ResponseRef == "" {
			continue
		}
		reqKey := records.RequestKey(slot.Meta.ResponseRef)
		rmeta, ok := j.secondary.LatestRequests[reqKey]
		if !ok || rmeta.Purpose != "turn" || !rmeta.HasResult || !rmeta.HasAnnouncedToolPool {
			continue
		}
		pool, err := j.ReadRequestAnnouncedToolPool(slot.Meta.ResponseRef)
		if err != nil {
			return nil, err
		}
		if pool != nil {
			return pool, nil
		}
	}
	return nil, nil
}

// ComputeSummary derives the deterministic O(1) ManifestSummary purely from workingSet + SecondaryMetaIndex
// (ZERO journal.jsonl preads, ZERO filesystem mtime dependency).
func (j *Journal) ComputeSummary() ManifestSummary {
	meta, _ := j.workingSet[records.SessionMetaKey].(map[string]any)
	createdAt, _ := meta["createdAt"].(string)
	rootCID := records.RootConversationIDFromMeta(meta)
	fgCID := records.ForegroundConversationIDFromMeta(meta)

	rootProfileID, _ := meta["rootProfileId"].(string)
	if rootProfileID == "" {
		if conv, ok := j.workingSet[records.ConversationKey(rootCID)].(map[string]any); ok {
			rootProfileID, _ = conv["profileKey"].(string)
		}
	}
	if rootProfileID == "" {
		keys := slices.Sorted(maps.Keys(j.workingSet))
		for _, k := range keys {
			if !strings.HasPrefix(k, records.ConversationPrefix) {
				continue
			}
			if conv, ok := j.workingSet[k].(map[string]any); ok && conv != nil && conv["parentId"] == nil {
				if pk, ok := conv["profileKey"].(string); ok && pk != "" {
					rootProfileID = pk
					break
				}
			}
		}
	}

	var metadata map[string]any
	if m, ok := meta["metadata"].(map[string]any); ok && m != nil {
		metadata, _ = util.DeepCloneJSON(m).(map[string]any)
	}
	activeBranchID := j.activeBranchID()

	updatedAt := createdAt
	if meta != nil {
		if u, ok := meta["updatedAt"].(string); ok {
			maxISOTimestamp(&updatedAt, u)
		}
	}

	convMsgCounts := make(map[string]uint64)
	for k, v := range j.workingSet {
		obj, ok := v.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		if cid, ok := strings.CutPrefix(k, records.ConversationPrefix); ok {
			convMsgCounts[cid] = uint64(len(j.secondary.ActiveMsgsByConv[cid]))
			if ts, ok := obj["createdAt"].(string); ok {
				maxISOTimestamp(&updatedAt, ts)
			}
			if ts, ok := obj["updatedAt"].(string); ok {
				maxISOTimestamp(&updatedAt, ts)
			}
		} else if k == records.BindingKey || k == "session:binding" {
			if ts, ok := obj["boundAt"].(string); ok {
				maxISOTimestamp(&updatedAt, ts)
			}
		} else if bid, ok := strings.CutPrefix(k, records.BranchPrefix); ok && activeBranchID == bid {
			if ts, ok := obj["createdAt"].(string); ok {
				maxISOTimestamp(&updatedAt, ts)
			}
		} else if (strings.HasPrefix(k, records.RewindPrefix) || strings.HasPrefix(k, records.RewindOpPrefix)) &&
			activeBranchID != "" && obj["branchId"] == activeBranchID {
			if ts, ok := obj["createdAt"].(string); ok {
				maxISOTimestamp(&updatedAt, ts)
			}
		}
	}

	for cid := range convMsgCounts {
		for _, slot := range j.secondary.ActiveMsgsByConv[cid] {
			if slot.Meta.RawCreatedAt != nil {
				maxISOTimestamp(&updatedAt, *slot.Meta.RawCreatedAt)
			}
		}
		for _, tslot := range j.secondary.ActiveTurnsByConv[cid] {
			maxISOTimestamp(&updatedAt, tslot.meta.CreatedAt)
			maxISOTimestamp(&updatedAt, tslot.meta.CompletedAt)
			maxISOTimestamp(&updatedAt, tslot.meta.FinishedAt)
		}
	}

	return ManifestSummary{
		CreatedAt:                 createdAt,
		UpdatedAt:                 updatedAt,
		RootProfileID:             rootProfileID,
		ForegroundConversationID:  fgCID,
		ConversationMessageCounts: convMsgCounts,
		Metadata:                  metadata,
		ActiveBranchID:            activeBranchID,
	}
}

func maxISOTimestamp(best *string, candidate string) {
	if candidate != "" && candidate > *best {
		*best = candidate
	}
}

// LoadAllInteractions loads all live interaction:* records (optionally filtered by conversationID),
// sorted deterministically by (createdAt, interactionId).
func (j *Journal) LoadAllInteractions(conversationID string) ([]map[string]any, error) {
	type target struct {
		key string
		seq uint64
	}
	var targets []target
	for key, seq := range j.secondary.LatestLiveSeq {
		if strings.HasPrefix(key, records.InteractionPrefix) {
			targets = append(targets, target{key: key, seq: seq})
		}
	}
	var items []map[string]any
	for _, t := range targets {
		val, err := j.ReadRecordAtSeq(t.seq, t.key)
		if err != nil {
			return nil, err
		}
		obj, ok := val.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		if conversationID != "" && obj["conversationId"] != conversationID {
			continue
		}
		items = append(items, obj)
	}
	slices.SortFunc(items, func(a, b map[string]any) int {
		ca, _ := a["createdAt"].(string)
		cb, _ := b["createdAt"].(string)
		if c := cmp.Compare(ca, cb); c != 0 {
			return c
		}
		ia, _ := a["interactionId"].(string)
		ib, _ := b["interactionId"].(string)
		return cmp.Compare(ia, ib)
	})
	return items, nil
}

// SnapshotChecked reconstructs an independent logical snapshot for (seqs, untilSeq).
func (j *Journal) SnapshotChecked(seqs map[uint64]struct{}, untilSeq *uint64) (map[string]any, error) {
	until := j.seq
	if untilSeq != nil {
		until = *untilSeq
	}
	type target struct {
		id  string
		seq uint64
	}
	var targets []target
	for id, slots := range j.secondary.VersionSeqs {
		for i := len(slots) - 1; i >= 0; i-- {
			s := slots[i].Seq
			if s > until {
				continue
			}
			if seqs != nil {
				if _, ok := seqs[s]; !ok {
					continue
				}
			}
			targets = append(targets, target{id: id, seq: s})
			break
		}
	}
	latest := make(map[string]any, len(targets))
	for _, t := range targets {
		val, err := j.ReadRecordAtSeq(t.seq, t.id)
		if err != nil {
			return nil, err
		}
		latest[t.id] = val
	}
	return latest, nil
}
