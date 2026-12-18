package storage

import (
	"bytes"
	stderrors "errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// ForkCutInfo describes the resolved single-branch visibility cut for a session fork.
type ForkCutInfo struct {
	Nodes                   []string
	Seqs                    map[uint64]struct{}
	UpperSeq                uint64
	LiveLimitOverrides      map[string]any
	HasLiveMaxSessionTokens bool
	LiveMaxSessionTokens    any
	LiveBinding             map[string]any
	SrcIsCompatible         bool
	SrcActiveSeeds          map[string]struct{}
	SrcActiveModels         map[string]struct{}
}

// ForkPayload holds the rewritten single-branch JSONL payload and its artifact dependency sets.
type ForkPayload struct {
	Serialized            []byte
	BranchID              string
	HeadNodeID            string
	CommitSeq             uint64
	RequiredArtifactFiles map[string]struct{}
	ReferencedDigests     map[string]struct{}
}

// ForkJournalOptions configures ForkJournal.
type ForkJournalOptions struct {
	Layout              *ResolvedStorageLayout
	SourceSessionID     string
	DestSessionID       string
	PointID             string
	Metadata            *map[string]any // nil = preserve source; empty = clear; non-empty = override ONLY session:meta.metadata
	LiveBusy            bool
	SourceCompatible    bool
	SourceActiveSeeds   map[string]struct{}
	SourceActiveModels  map[string]struct{}
	ComputePointBinding func(rootProfileID string, convs map[string]map[string]any) map[string]any
	OnArtifactsCopied   func()
	SourcePaths         *SessionPaths
	DestPaths           *SessionPaths
	PinnedSourceFile    *os.File
	PinnedSourceLimit   *uint64
}

// ForkJournalResult reports the materialized forked session state.
type ForkJournalResult struct {
	DestSessionID   string
	DestPaths       SessionPaths
	BranchID        string
	HeadNodeID      string
	CommitSeq       uint64
	CopiedArtifacts []string
}

// IsQuiescentWorkingSet reports whether a session workingSet is quiescent (pointReady AND no active/paused conversations).
func IsQuiescentWorkingSet(workingSet map[string]any, isPointReady bool) bool {
	if !isPointReady {
		return false
	}
	for k, v := range workingSet {
		if !strings.HasPrefix(k, records.ConversationPrefix) {
			continue
		}
		obj, ok := v.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		lc, _ := obj["lifecycle"].(string)
		if lc == string(records.LifecycleActive) || lc == string(records.LifecyclePaused) {
			return false
		}
	}
	return true
}

// ReadFilePrefix reads exact [0..endOffset] prefix bytes from a pinned *os.File handle
// without touching concurrent appends past endOffset.
func ReadFilePrefix(f *os.File, endOffset uint64) ([]byte, error) {
	if endOffset == 0 {
		return nil, nil
	}
	buf := make([]byte, endOffset)
	read, err := readExactAtFull(f, buf, 0)
	if err != nil {
		return nil, err
	}
	return buf[:read], nil
}

// ResolveForkCut resolves the visible node ancestry and upper commit sequence for either a
// historical pointID fork or a quiescent head fork purely from workingSet + isPointReady.
func ResolveForkCut(
	sourceSessionID string,
	pointID string,
	workingSet map[string]any,
	isPointReady bool,
	latestSeq uint64,
	liveBusy bool,
	srcIsCompatible bool,
	srcActiveSeeds map[string]struct{},
	srcActiveModels map[string]struct{},
) (*ForkCutInfo, error) {
	var liveLimitOverrides map[string]any
	var hasLiveMaxSessionTokens bool
	var liveMaxSessionTokens any
	if meta, ok := workingSet[records.SessionMetaKey].(map[string]any); ok && meta != nil {
		if lim, ok := meta["limitOverrides"].(map[string]any); ok && lim != nil {
			liveLimitOverrides, _ = util.DeepCloneJSON(lim).(map[string]any)
		}
		if rawMax, exists := meta["maxSessionTokens"]; exists {
			hasLiveMaxSessionTokens = true
			liveMaxSessionTokens = util.DeepCloneJSON(rawMax)
		}
	}
	var liveBinding map[string]any
	if b, ok := workingSet[records.BindingKey].(map[string]any); ok && b != nil {
		liveBinding, _ = util.DeepCloneJSON(b).(map[string]any)
	}

	tl, err := records.CheckedTimeline(workingSet)
	if err != nil {
		return nil, err
	}

	if pointID != "" {
		pid := strings.TrimSpace(pointID)
		pt, ok := tl.Points[pid]
		if !ok {
			return nil, errors.NewService("safe-point-not-found", 404, "", map[string]any{"pointId": pid})
		}
		targetNode, ok := tl.Nodes[pt.NodeID]
		if !ok {
			return nil, corruptSessionError()
		}
		nodes, err := records.Chain(tl, pt.NodeID)
		if err != nil {
			return nil, err
		}
		seqs := make(map[uint64]struct{}, len(nodes))
		for _, nid := range nodes {
			if n, ok := tl.Nodes[nid]; ok {
				seqs[n.Seq] = struct{}{}
			}
		}
		return &ForkCutInfo{
			Nodes:           nodes,
			Seqs:            seqs,
			UpperSeq:        targetNode.Seq,
			LiveBinding:     liveBinding,
			SrcIsCompatible: srcIsCompatible,
			SrcActiveSeeds:  srcActiveSeeds,
			SrcActiveModels: srcActiveModels,
		}, nil
	}

	// Head fork requires full quiescence.
	if liveBusy || !IsQuiescentWorkingSet(workingSet, isPointReady) {
		return nil, errors.NewService("session-busy", 409, "", map[string]any{"sessionId": sourceSessionID})
	}
	if tl.Current == nil {
		return nil, corruptSessionError()
	}
	if _, ok := tl.Nodes[tl.Current.Head]; !ok {
		return nil, corruptSessionError()
	}
	nodes, err := records.Chain(tl, tl.Current.Head)
	if err != nil {
		return nil, err
	}
	seqs := make(map[uint64]struct{}, len(nodes))
	for _, nid := range nodes {
		if n, ok := tl.Nodes[nid]; ok {
			seqs[n.Seq] = struct{}{}
		}
	}
	return &ForkCutInfo{
		Nodes:                   nodes,
		Seqs:                    seqs,
		UpperSeq:                latestSeq,
		LiveLimitOverrides:      liveLimitOverrides,
		HasLiveMaxSessionTokens: hasLiveMaxSessionTokens,
		LiveMaxSessionTokens:    liveMaxSessionTokens,
		LiveBinding:             liveBinding,
		SrcIsCompatible:         srcIsCompatible,
		SrcActiveSeeds:          srcActiveSeeds,
		SrcActiveModels:         srcActiveModels,
	}, nil
}

// RewriteForkJournal rewrites the visible single-branch prefix of rawBytes into a clean forked
// JSONL payload, remapping commit sequences, branch IDs, session IDs, request.owner.snapshotSeq,
// optional session:meta.metadata (never conversation:main.metadata), limitOverrides, and binding.
func RewriteForkJournal(
	rawBytes []byte,
	cut *ForkCutInfo,
	newSID string,
	pointID string,
	metadata *map[string]any,
	computePointBinding func(rootProfileID string, convs map[string]map[string]any) map[string]any,
) (*ForkPayload, error) {
	if cut == nil || cut.UpperSeq == 0 || len(cut.Nodes) == 0 || len(cut.Seqs) == 0 {
		return nil, corruptSessionError()
	}

	// Slice at last '\n' BEFORE UTF-8 decoding so any uncommitted torn tail is safely ignored.
	completeEnd := 0
	if lastNL := bytes.LastIndexByte(rawBytes, '\n'); lastNL >= 0 {
		completeEnd = lastNL + 1
	}
	if !utf8.Valid(rawBytes[:completeEnd]) {
		return nil, corruptSessionError()
	}
	rawText := string(rawBytes[:completeEnd])
	var rawLines []string
	for line := range strings.SplitSeq(rawText, "\n") {
		if line != "" {
			rawLines = append(rawLines, line)
		}
	}
	if uint64(len(rawLines)) < cut.UpperSeq {
		return nil, corruptSessionError()
	}

	prefixRows := make([]forkBatch, 0, cut.UpperSeq)
	for i := range int(cut.UpperSeq) {
		expectedSeq := uint64(i + 1)
		jl, err := decodeLine([]byte(rawLines[i]), expectedSeq)
		if err != nil {
			return nil, err
		}
		prefixRows = append(prefixRows, forkBatch{seq: expectedSeq, changes: jl.Changes})
	}

	visibleNodeSet := make(map[string]struct{}, len(cut.Nodes))
	for _, nid := range cut.Nodes {
		visibleNodeSet[nid] = struct{}{}
	}
	visibleTurns := make(map[string]struct{})
	visibleResponseRefs := make(map[string]struct{})
	seqBranchVisible := make(map[uint64]bool, len(prefixRows))
	lastSeenNodeVisible := true

	for _, row := range prefixRows {
		for _, ch := range row.changes {
			obj, _ := ch.Value.(map[string]any)
			if ch.ID == records.CurrentKey && obj != nil {
				if head, ok := obj["head"].(string); ok {
					_, lastSeenNodeVisible = visibleNodeSet[head]
				}
			}
			if suffix, ok := strings.CutPrefix(ch.ID, records.NodePrefix); ok {
				nid := suffix
				if obj != nil {
					if s, ok := obj["nodeId"].(string); ok && s != "" {
						nid = s
					}
				}
				_, lastSeenNodeVisible = visibleNodeSet[nid]
			}
		}
		seqBranchVisible[row.seq] = lastSeenNodeVisible

		if _, onPath := cut.Seqs[row.seq]; !onPath {
			continue
		}
		for _, ch := range row.changes {
			obj, ok := ch.Value.(map[string]any)
			if !ok || obj == nil {
				continue
			}
			if isTurnKey(ch.ID) {
				if tid, ok := obj["turnId"].(string); ok && tid != "" {
					visibleTurns[tid] = struct{}{}
				}
			}
			if rref, ok := obj["responseRef"].(string); ok && rref != "" {
				visibleResponseRefs[rref] = struct{}{}
			}
		}
	}

	includedAccountingReqRefs := make(map[string]struct{})
	var filteredRows []forkBatch
	for _, row := range prefixRows {
		if _, onPath := cut.Seqs[row.seq]; onPath {
			filteredRows = append(filteredRows, row)
			continue
		}
		if len(row.changes) == 0 {
			continue
		}
		isAccounting := true
		for _, ch := range row.changes {
			if !strings.HasPrefix(ch.ID, records.RequestPrefix) && !strings.HasPrefix(ch.ID, records.AttemptPrefix) {
				isAccounting = false
				break
			}
		}
		if !isAccounting {
			continue
		}

		batchReqRefs := make(map[string]struct{})
		belongsToVisible := true
		for _, ch := range row.changes {
			reqRef, ok := strings.CutPrefix(ch.ID, records.RequestPrefix)
			if !ok {
				continue
			}
			obj, _ := ch.Value.(map[string]any)
			keep := false
			if _, inResp := visibleResponseRefs[reqRef]; inResp {
				keep = true
			} else if tid := extractTurnIDFromObj(obj); tid != "" {
				_, keep = visibleTurns[tid]
			} else if snapSeq, hasSnap := extractOwnerSnapshotSeq(obj); hasSnap {
				keep = snapSeq <= cut.UpperSeq && seqBranchVisible[snapSeq]
			} else {
				keep = seqBranchVisible[row.seq]
			}
			if keep {
				batchReqRefs[reqRef] = struct{}{}
			} else {
				belongsToVisible = false
			}
		}

		if belongsToVisible {
			for _, ch := range row.changes {
				rest, ok := strings.CutPrefix(ch.ID, records.AttemptPrefix)
				if !ok {
					continue
				}
				reqRef := rest
				if colon := strings.LastIndexByte(rest, ':'); colon >= 0 {
					reqRef = rest[:colon]
				}
				obj, _ := ch.Value.(map[string]any)
				keep := false
				if _, ok := visibleResponseRefs[reqRef]; ok {
					keep = true
				} else if _, ok := includedAccountingReqRefs[reqRef]; ok {
					keep = true
				} else if _, ok := batchReqRefs[reqRef]; ok {
					keep = true
				} else if tid := extractTurnIDFromObj(obj); tid != "" {
					_, keep = visibleTurns[tid]
				}
				if !keep {
					belongsToVisible = false
					break
				}
			}
		}

		if belongsToVisible {
			for rr := range batchReqRefs {
				includedAccountingReqRefs[rr] = struct{}{}
			}
			filteredRows = append(filteredRows, row)
		}
	}

	if len(filteredRows) == 0 {
		return nil, corruptSessionError()
	}

	oldSeqs := make([]uint64, len(filteredRows))
	seqMap := make(map[uint64]uint64, len(filteredRows))
	for i, row := range filteredRows {
		oldSeqs[i] = row.seq
		seqMap[row.seq] = uint64(i + 1)
	}
	remapSeq := func(s uint64) uint64 {
		if s == 0 {
			return 0
		}
		if hit, ok := seqMap[s]; ok {
			return hit
		}
		mapped := uint64(1)
		for i, oldS := range oldSeqs {
			if oldS <= s {
				mapped = uint64(i + 1)
			} else {
				break
			}
		}
		return mapped
	}

	forkBranchID := util.NewUUID()
	var nodeDepth uint64
	var prevNodeID string
	var rootNodeID string
	var rootNodeSeq uint64 = 1
	lastNodeBatchIdx := -1

	rewrittenBatches := make([]forkBatch, 0, len(filteredRows))
	for i, row := range filteredRows {
		newSeq := uint64(i + 1)
		var batchNodeID string
		outChanges := make([]Change, 0, len(row.changes)+2)

		for _, ch := range row.changes {
			id := ch.ID
			val := util.DeepCloneJSON(ch.Value)
			if val == nil ||
				strings.HasPrefix(id, records.BranchPrefix) ||
				id == records.CurrentKey ||
				strings.HasPrefix(id, records.RewindPrefix) ||
				strings.HasPrefix(id, records.RewindOpPrefix) ||
				strings.HasPrefix(id, records.SubtreeReparentPrefix) {
				continue
			}

			valObj, isObj := val.(map[string]any)
			switch {
			case strings.HasPrefix(id, records.PointPrefix):
				if isObj {
					if nid, ok := valObj["nodeId"].(string); ok {
						if _, vis := visibleNodeSet[nid]; !vis {
							continue
						}
					}
				}
				outChanges = append(outChanges, Change{ID: id, Value: val})

			case strings.HasPrefix(id, records.NodePrefix):
				suffix := strings.TrimPrefix(id, records.NodePrefix)
				nid := suffix
				if isObj {
					if s, ok := valObj["nodeId"].(string); ok && s != "" {
						nid = s
					}
					nodeDepth++
					valObj["seq"] = newSeq
					valObj["depth"] = nodeDepth
					if prevNodeID != "" {
						valObj["parent"] = prevNodeID
					} else {
						valObj["parent"] = nil
					}
				} else {
					nodeDepth++
				}
				if rootNodeID == "" {
					rootNodeID = nid
					rootNodeSeq = newSeq
				}
				prevNodeID = nid
				batchNodeID = nid
				lastNodeBatchIdx = i
				outChanges = append(outChanges, Change{ID: id, Value: val})

			case strings.HasPrefix(id, records.RequestPrefix) && isObj:
				if owner, ok := valObj["owner"].(map[string]any); ok && owner != nil {
					if ss, ok := util.ParseSafeNonNegInt(owner["snapshotSeq"]); ok {
						owner["snapshotSeq"] = remapSeq(ss)
					}
					if _, hasBid := owner["branchId"]; hasBid {
						owner["branchId"] = forkBranchID
					}
				}
				outChanges = append(outChanges, Change{ID: id, Value: valObj})

			case id == records.SessionMetaKey && isObj:
				valObj["sessionId"] = newSID
				if metadata != nil {
					if len(*metadata) == 0 {
						delete(valObj, "metadata")
					} else {
						valObj["metadata"] = util.DeepCloneJSON(*metadata)
					}
				}
				outChanges = append(outChanges, Change{ID: id, Value: valObj})

			case strings.HasPrefix(id, records.ConversationPrefix) && isObj:
				// NEVER override conversation:main.metadata — only update activeBranchId!
				valObj["activeBranchId"] = forkBranchID
				outChanges = append(outChanges, Change{ID: id, Value: valObj})

			case strings.HasPrefix(id, records.InteractionPrefix) && isObj:
				if _, hasSID := valObj["sessionId"]; hasSID {
					valObj["sessionId"] = newSID
				}
				outChanges = append(outChanges, Change{ID: id, Value: valObj})

			case isCompactionKey(id) && isObj:
				if cs, ok := util.ParseSafeNonNegInt(valObj["coveredThroughSeq"]); ok {
					valObj["coveredThroughSeq"] = remapSeq(cs)
				}
				if ss, ok := util.ParseSafeNonNegInt(valObj["snapshotSeq"]); ok {
					valObj["snapshotSeq"] = remapSeq(ss)
				}
				if _, hasBid := valObj["branchId"]; hasBid {
					valObj["branchId"] = forkBranchID
				}
				outChanges = append(outChanges, Change{ID: id, Value: valObj})

			case isTaskBoardKey(id) && isObj:
				if ls, ok := util.ParseSafeNonNegInt(valObj["lastUpdatedCommitSeq"]); ok {
					valObj["lastUpdatedCommitSeq"] = remapSeq(ls)
				}
				outChanges = append(outChanges, Change{ID: id, Value: valObj})

			case isTurnKey(id) && isObj:
				if _, hasBid := valObj["branchId"]; hasBid {
					valObj["branchId"] = forkBranchID
				}
				outChanges = append(outChanges, Change{ID: id, Value: valObj})

			case strings.HasPrefix(id, records.DirectivePrefix) && isObj:
				if cs, ok := util.ParseSafeNonNegInt(valObj["commitSeq"]); ok {
					valObj["commitSeq"] = remapSeq(cs)
				}
				outChanges = append(outChanges, Change{ID: id, Value: valObj})

			case strings.Contains(id, ":event-req:") && isObj:
				if receipt, ok := valObj["receipt"].(map[string]any); ok && receipt != nil {
					if cs, ok := util.ParseSafeNonNegInt(receipt["commitSeq"]); ok {
						receipt["commitSeq"] = remapSeq(cs)
					}
				}
				outChanges = append(outChanges, Change{ID: id, Value: valObj})

			default:
				outChanges = append(outChanges, Change{ID: id, Value: val})
			}
		}

		if rootNodeID != "" && batchNodeID != "" {
			outChanges = append(outChanges,
				Change{
					ID: records.BranchPrefix + forkBranchID,
					Value: map[string]any{
						"branchId":   forkBranchID,
						"head":       batchNodeID,
						"baseHead":   rootNodeID,
						"createdSeq": rootNodeSeq,
					},
				},
				Change{
					ID: records.CurrentKey,
					Value: map[string]any{
						"branchId": forkBranchID,
						"head":     batchNodeID,
					},
				},
			)
		}
		rewrittenBatches = append(rewrittenBatches, forkBatch{seq: newSeq, changes: outChanges})
	}

	if lastNodeBatchIdx < 0 {
		return nil, corruptSessionError()
	}

	// Reconcile effective session:meta (limitOverrides across rewind) and binding (across rebind/rewind)
	// onto the LAST timeline node batch (NEVER contaminating trailing accounting-only batches).
	var effectiveMeta map[string]any
	effectiveConvs := make(map[string]map[string]any)
	var effectiveBinding map[string]any
	for _, b := range rewrittenBatches {
		for _, ch := range b.changes {
			obj, isObj := ch.Value.(map[string]any)
			switch {
			case ch.ID == records.SessionMetaKey && isObj:
				effectiveMeta = obj
			case strings.HasPrefix(ch.ID, records.ConversationPrefix):
				if isObj {
					effectiveConvs[ch.ID] = obj
				} else {
					delete(effectiveConvs, ch.ID)
				}
			case ch.ID == records.BindingKey && isObj:
				effectiveBinding = obj
			}
		}
	}

	nodeChanges := rewrittenBatches[lastNodeBatchIdx].changes
	if pointID == "" && effectiveMeta != nil {
		metaDirty := false
		clonedMeta, _ := util.DeepCloneJSON(effectiveMeta).(map[string]any)
		if clonedMeta == nil {
			clonedMeta = map[string]any{}
		}
		if cut.LiveLimitOverrides != nil {
			if !jsonValuesEqual(effectiveMeta["limitOverrides"], cut.LiveLimitOverrides) {
				clonedMeta["limitOverrides"] = util.DeepCloneJSON(cut.LiveLimitOverrides)
				metaDirty = true
			}
		} else if _, effHasLO := effectiveMeta["limitOverrides"]; effHasLO {
			delete(clonedMeta, "limitOverrides")
			metaDirty = true
		}
		effMax, effHasMax := effectiveMeta["maxSessionTokens"]
		if cut.HasLiveMaxSessionTokens {
			if !effHasMax || !jsonValuesEqual(effMax, cut.LiveMaxSessionTokens) {
				clonedMeta["maxSessionTokens"] = util.DeepCloneJSON(cut.LiveMaxSessionTokens)
				metaDirty = true
			}
		} else if effHasMax {
			delete(clonedMeta, "maxSessionTokens")
			metaDirty = true
		}
		if metaDirty {
			nodeChanges = slices.DeleteFunc(nodeChanges, func(c Change) bool {
				return c.ID == records.SessionMetaKey
			})
			nodeChanges = append(nodeChanges, Change{ID: records.SessionMetaKey, Value: clonedMeta})
			effectiveMeta = clonedMeta
		}
	}

	var desiredBinding map[string]any
	if pointID == "" {
		desiredBinding = cut.LiveBinding
	} else if cut.SrcIsCompatible && computePointBinding != nil {
		var fRootPID string
		if effectiveMeta != nil {
			fRootPID, _ = effectiveMeta["rootProfileId"].(string)
		}
		fSeeds := make(map[string]struct{})
		fModels := make(map[string]struct{})
		for _, conv := range effectiveConvs {
			if pk, ok := conv["profileKey"].(string); ok && pk != "" {
				fSeeds[pk] = struct{}{}
			}
			if ab, ok := conv["activeBinding"].(map[string]any); ok {
				if m, ok := ab["model"].(string); ok && m != "" {
					fModels[m] = struct{}{}
				}
			}
		}
		if fRootPID != "" {
			fSeeds[fRootPID] = struct{}{}
		}
		allCovered := true
		for p := range fSeeds {
			if _, ok := cut.SrcActiveSeeds[p]; !ok {
				allCovered = false
				break
			}
		}
		if allCovered {
			for m := range fModels {
				if _, ok := cut.SrcActiveModels[m]; !ok {
					allCovered = false
					break
				}
			}
		}
		if allCovered {
			desiredBinding = computePointBinding(fRootPID, effectiveConvs)
		}
	}

	if desiredBinding != nil && !jsonValuesEqual(effectiveBinding, desiredBinding) {
		nodeChanges = slices.DeleteFunc(nodeChanges, func(c Change) bool {
			return c.ID == records.BindingKey
		})
		nodeChanges = append(nodeChanges, Change{ID: records.BindingKey, Value: util.DeepCloneJSON(desiredBinding)})
	}
	rewrittenBatches[lastNodeBatchIdx].changes = nodeChanges

	requiredArtifactFiles := collectRequiredArtifactFiles(rewrittenBatches)
	var serialized bytes.Buffer
	for _, b := range rewrittenBatches {
		if len(b.changes) == 0 {
			return nil, corruptSessionError()
		}
		lineBytes, err := encodeLine(b.seq, b.changes)
		if err != nil {
			return nil, err
		}
		serialized.Write(lineBytes)
	}
	outBytes := serialized.Bytes()
	referencedDigests := collectReferencedHexDigests(outBytes)

	return &ForkPayload{
		Serialized:            outBytes,
		BranchID:              forkBranchID,
		HeadNodeID:            prevNodeID,
		CommitSeq:             uint64(len(rewrittenBatches)),
		RequiredArtifactFiles: requiredArtifactFiles,
		ReferencedDigests:     referencedDigests,
	}, nil
}

// MaterializeForkFiles verifies and hardlinks/atomic-copies ONLY referenced 64-hex artifacts
// (returning 503 artifact-unavailable if any required artifact such as continuation.digest+".json"
// is missing/symlinked/tampered), invokes onArtifactsCopied, and atomically writes + syncs +
// closes + renames the destination journal file.
func MaterializeForkFiles(
	sessionsRoot string,
	sourcePaths SessionPaths,
	destPaths SessionPaths,
	newSID string,
	payload *ForkPayload,
	onArtifactsCopied func(),
) ([]string, error) {
	destJournalDir := filepath.Dir(destPaths.JournalPath)
	if destJournalDir == "" {
		destJournalDir = sessionsRoot
	}

	createdSessionDir := false
	if destPaths.Layout == LayoutPerSessionDir && destPaths.SessionDir != "" {
		if _, err := os.Stat(destPaths.SessionDir); stderrors.Is(err, os.ErrNotExist) {
			createdSessionDir = true
		}
	}
	createdArtifactsDir := false
	if _, err := os.Stat(destPaths.ArtifactsDir); stderrors.Is(err, os.ErrNotExist) {
		createdArtifactsDir = true
	}

	tmpJSONL := filepath.Join(destJournalDir, ".fork-"+newSID+"-"+util.NewUUID()+".tmp")
	succeeded := false
	defer func() {
		if !succeeded {
			_ = os.Remove(tmpJSONL)
			if createdSessionDir && destPaths.SessionDir != "" {
				_ = os.RemoveAll(destPaths.SessionDir)
			} else if createdArtifactsDir {
				_ = os.RemoveAll(destPaths.ArtifactsDir)
			}
		}
	}()

	if err := os.MkdirAll(destJournalDir, 0o755); err != nil {
		return nil, storageFailedError(err)
	}

	copied, err := copyForkArtifacts(sourcePaths, destPaths, payload.RequiredArtifactFiles, payload.ReferencedDigests)
	if err != nil {
		return nil, err
	}
	if onArtifactsCopied != nil {
		onArtifactsCopied()
	}

	f, err := os.OpenFile(tmpJSONL, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, storageFailedError(err)
	}
	if err := writeAllAndSyncClose(f, payload.Serialized); err != nil {
		return nil, storageFailedError(err)
	}
	if err := os.Rename(tmpJSONL, destPaths.JournalPath); err != nil {
		return nil, storageFailedError(err)
	}
	_ = SyncDir(destJournalDir)
	succeeded = true
	return copied, nil
}

// ForkJournal performs an end-to-end zero-side-effect atomic single-branch fork from
// opts.SourceSessionID into opts.DestSessionID.
func ForkJournal(opts ForkJournalOptions) (*ForkJournalResult, error) {
	if !util.IsValidSessionID(opts.SourceSessionID) {
		return nil, errors.NewService("invalid-session-id", 400, "", map[string]any{"sessionId": opts.SourceSessionID})
	}
	if !util.IsValidSessionID(opts.DestSessionID) {
		return nil, errors.NewService("invalid-session-id", 400, "", map[string]any{"sessionId": opts.DestSessionID})
	}
	if opts.SourceSessionID == opts.DestSessionID {
		return nil, errors.NewService("session-already-exists", 409, "", map[string]any{"sessionId": opts.DestSessionID})
	}

	var srcPaths, dstPaths SessionPaths
	var sessionsRoot string
	if opts.SourcePaths != nil && opts.DestPaths != nil {
		srcPaths = *opts.SourcePaths
		dstPaths = *opts.DestPaths
		sessionsRoot = filepath.Dir(dstPaths.JournalPath)
		if opts.Layout != nil {
			sessionsRoot = opts.Layout.SessionsRoot
		}
	} else if opts.Layout != nil {
		var err error
		srcPaths, err = opts.Layout.SessionPathsFor(opts.SourceSessionID)
		if err != nil {
			return nil, err
		}
		dstPaths, err = opts.Layout.SessionPathsFor(opts.DestSessionID)
		if err != nil {
			return nil, err
		}
		sessionsRoot = opts.Layout.SessionsRoot
	} else {
		return nil, invalidServerConfig("storage", "")
	}

	if _, err := os.Stat(dstPaths.JournalPath); err == nil {
		return nil, errors.NewService("session-already-exists", 409, "", map[string]any{"sessionId": opts.DestSessionID})
	}

	// Open single pinned read-only source file (zero side effects on active source!).
	srcFile := opts.PinnedSourceFile
	ownsSrcFile := false
	if srcFile == nil {
		var err error
		srcFile, err = openReadOnlyShared(srcPaths.JournalPath)
		if err != nil {
			if stderrors.Is(err, os.ErrNotExist) {
				return nil, sessionNotFoundError(opts.SourceSessionID)
			}
			return nil, storageFailedError(err)
		}
		ownsSrcFile = true
	}

	var limit uint64
	if opts.PinnedSourceLimit != nil {
		limit = *opts.PinnedSourceLimit
	} else {
		var err error
		limit, err = findLastNewline(srcFile)
		if err != nil {
			if ownsSrcFile {
				_ = srcFile.Close()
			}
			return nil, storageFailedError(err)
		}
	}

	if err := VerifyReadOnlyMetaFromFile(srcFile, limit, opts.SourceSessionID); err != nil {
		if ownsSrcFile {
			_ = srcFile.Close()
		}
		return nil, err
	}

	// OpenPinnedReadOnlyFile pins the exact same file descriptor & limit without re-opening path.
	srcJournal, err := OpenPinnedReadOnlyFile(srcPaths.JournalPath, srcFile, limit, JournalOpenOptions{
		SessionID:    opts.SourceSessionID,
		ArtifactsDir: srcPaths.ArtifactsDir,
		IndexDir:     srcPaths.IndexDir,
		ReadOnly:     true,
	})
	if err != nil {
		if ownsSrcFile {
			_ = srcFile.Close()
		}
		return nil, err
	}
	defer func() {
		if ownsSrcFile {
			_ = srcJournal.Close()
		} else {
			// Do not close caller-owned PinnedSourceFile.
			srcJournal.reader = nil
			_ = srcJournal.Close()
		}
	}()

	cut, err := ResolveForkCut(
		opts.SourceSessionID,
		opts.PointID,
		srcJournal.WorkingSet(),
		srcJournal.IsPointReady(),
		srcJournal.Seq(),
		opts.LiveBusy,
		opts.SourceCompatible,
		opts.SourceActiveSeeds,
		opts.SourceActiveModels,
	)
	if err != nil {
		return nil, err
	}

	endOffset, ok := srcJournal.RowEndOffset(cut.UpperSeq)
	if !ok {
		return nil, corruptSessionError()
	}
	rawPrefix, err := ReadFilePrefix(srcFile, endOffset)
	if err != nil {
		return nil, storageFailedError(err)
	}

	payload, err := RewriteForkJournal(
		rawPrefix,
		cut,
		opts.DestSessionID,
		opts.PointID,
		opts.Metadata,
		opts.ComputePointBinding,
	)
	if err != nil {
		return nil, err
	}

	copied, err := MaterializeForkFiles(
		sessionsRoot,
		srcPaths,
		dstPaths,
		opts.DestSessionID,
		payload,
		opts.OnArtifactsCopied,
	)
	if err != nil {
		return nil, err
	}

	return &ForkJournalResult{
		DestSessionID:   opts.DestSessionID,
		DestPaths:       dstPaths,
		BranchID:        payload.BranchID,
		HeadNodeID:      payload.HeadNodeID,
		CommitSeq:       payload.CommitSeq,
		CopiedArtifacts: copied,
	}, nil
}

// ==================== Fork Helpers ====================

func extractTurnIDFromObj(obj map[string]any) string {
	if obj == nil {
		return ""
	}
	if tid, ok := obj["turnId"].(string); ok && tid != "" {
		return tid
	}
	if owner, ok := obj["owner"].(map[string]any); ok && owner != nil {
		if tid, ok := owner["turnId"].(string); ok && tid != "" {
			return tid
		}
	}
	return ""
}

func extractOwnerSnapshotSeq(obj map[string]any) (uint64, bool) {
	if obj == nil {
		return 0, false
	}
	owner, ok := obj["owner"].(map[string]any)
	if !ok || owner == nil {
		return 0, false
	}
	return util.ParseSafeNonNegInt(owner["snapshotSeq"])
}

func isCompactionKey(id string) bool {
	_, ok := records.ParseCompactionKey(id)
	return ok
}

func isTaskBoardKey(id string) bool {
	_, ok := records.ParseTaskBoardKey(id)
	return ok
}

func collectReferencedHexDigests(data []byte) map[string]struct{} {
	out := make(map[string]struct{})
	i := 0
	for i < len(data) {
		if isASCIIHex(data[i]) {
			start := i
			allLower := true
			for i < len(data) && isASCIIHex(data[i]) {
				if data[i] >= 'A' && data[i] <= 'F' {
					allLower = false
				}
				i++
			}
			if allLower && i-start == 64 {
				out[string(data[start:i])] = struct{}{}
			}
		} else {
			i++
		}
	}
	return out
}

func isASCIIHex(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
}

func collectImagePartArtifacts(parts any, required map[string]struct{}) {
	arr, ok := parts.([]any)
	if !ok {
		return
	}
	for _, item := range arr {
		p, ok := item.(map[string]any)
		if !ok || p["type"] != "image" {
			continue
		}
		if aref, ok := p["artifactRef"].(string); ok && util.IsValidArtifactRef(aref) {
			required[aref+".bin"] = struct{}{}
		}
	}
}

func collectExactJSONDescriptor(val any, required map[string]struct{}) {
	obj, ok := val.(map[string]any)
	if !ok || len(obj) != 2 {
		return
	}
	aref, okRef := obj["artifactRef"].(string)
	_, okBytes := util.ParseSafeNonNegInt(obj["bytes"])
	if okRef && util.IsValidArtifactRef(aref) && okBytes {
		required[aref+".json"] = struct{}{}
	}
}

func collectToolCallArgumentArtifacts(toolCalls any, required map[string]struct{}) {
	arr, ok := toolCalls.([]any)
	if !ok {
		return
	}
	for _, item := range arr {
		if tc, ok := item.(map[string]any); ok {
			collectExactJSONDescriptor(tc["arguments"], required)
		}
	}
}

func collectRequiredArtifactFiles(batches []forkBatch) map[string]struct{} {
	latestCallStatus := make(map[string]string)
	for _, b := range batches {
		for _, ch := range b.changes {
			if strings.HasPrefix(ch.ID, records.CallPrefix) {
				if obj, ok := ch.Value.(map[string]any); ok {
					if st, ok := obj["status"].(string); ok {
						latestCallStatus[ch.ID] = st
					}
				}
			}
		}
	}

	required := make(map[string]struct{})
	for _, b := range batches {
		for _, ch := range b.changes {
			valObj, ok := ch.Value.(map[string]any)
			if !ok || valObj == nil {
				continue
			}
			id := ch.ID
			switch {
			case strings.HasPrefix(id, records.RequestPrefix):
				collectExactJSONDescriptor(valObj["resultBody"], required)
				if msgs, ok := valObj["messages"].([]any); ok {
					for _, item := range msgs {
						if mObj, ok := item.(map[string]any); ok {
							collectImagePartArtifacts(mObj["parts"], required)
							collectToolCallArgumentArtifacts(mObj["toolCalls"], required)
						}
					}
				}
			case strings.HasPrefix(id, records.AttemptPrefix):
				collectToolCallArgumentArtifacts(valObj["toolCalls"], required)
			case strings.HasPrefix(id, records.CallPrefix):
				collectExactJSONDescriptor(valObj["evidence"], required)
				collectExactJSONDescriptor(valObj["rawArguments"], required)
				st := latestCallStatus[id]
				isTerminal := st == "succeeded" || st == "failed" || st == "not-executed" || st == "backgrounded"
				if !isTerminal {
					if aref, _, ok := records.ParseOffloadStub(valObj["prepared"]); ok {
						required[aref+".json"] = struct{}{}
					}
				}
				if s, ok := valObj["argumentsRef"].(string); ok && util.IsValidArtifactRef(s) {
					required[s+".json"] = struct{}{}
				} else {
					collectExactJSONDescriptor(valObj["argumentsRef"], required)
				}
				if !isTerminal {
					if s, ok := valObj["preparedRef"].(string); ok && util.IsValidArtifactRef(s) {
						required[s+".json"] = struct{}{}
					} else {
						collectExactJSONDescriptor(valObj["preparedRef"], required)
					}
				}
				if cont, ok := valObj["continuation"].(map[string]any); ok {
					if dig, ok := cont["digest"].(string); ok {
						raw := strings.TrimPrefix(dig, "sha256:")
						if util.IsValidArtifactRef(raw) {
							required[raw+".json"] = struct{}{}
						}
					}
				}
				collectImagePartArtifacts(valObj["receiptParts"], required)
			case isMessageKey(id) || strings.HasPrefix(id, "message:"):
				collectImagePartArtifacts(valObj["parts"], required)
				collectToolCallArgumentArtifacts(valObj["toolCalls"], required)
			case strings.HasPrefix(id, records.DirectivePrefix) || strings.Contains(id, ":pending-directive:"):
				collectImagePartArtifacts(valObj["parts"], required)
				collectImagePartArtifacts(valObj["messageParts"], required)
				if behaviors, ok := valObj["behaviors"].([]any); ok {
					for _, item := range behaviors {
						if bObj, ok := item.(map[string]any); ok {
							collectImagePartArtifacts(bObj["parts"], required)
						}
					}
				}
			}
		}
	}
	return required
}

type forkBatch struct {
	seq     uint64
	changes []Change
}

func copyForkArtifacts(
	srcPaths SessionPaths,
	dstPaths SessionPaths,
	requiredFiles map[string]struct{},
	referencedDigests map[string]struct{},
) ([]string, error) {
	createdDir := false
	ensureDestArtifactsDir := func() error {
		if createdDir {
			return nil
		}
		if err := os.MkdirAll(dstPaths.ArtifactsDir, 0o755); err != nil {
			return storageFailedError(err)
		}
		createdDir = true
		return nil
	}

	copiedSet := make(map[string]struct{})

	// 1. Verify and link/copy every required artifact file strictly (503 artifact-unavailable if missing/symlink/corrupt).
	reqList := slices.Sorted(maps.Keys(requiredFiles))
	for _, fname := range reqList {
		stem, _, _ := strings.Cut(fname, ".")
		raw, err := ReadVerifiedArtifactFile(srcPaths.ArtifactsDir, fname, stem, stem)
		if err != nil {
			return nil, err
		}
		if err := ensureDestArtifactsDir(); err != nil {
			return nil, err
		}
		srcPath := filepath.Join(srcPaths.ArtifactsDir, fname)
		if err := linkOrAtomicWrite(srcPath, dstPaths.ArtifactsDir, fname, raw); err != nil {
			return nil, storageFailedError(err)
		}
		copiedSet[fname] = struct{}{}
	}

	// 2. Link/copy any other verified non-hidden regular files in source artifactsDir whose 64-hex stem is referenced.
	if len(referencedDigests) > 0 {
		entries, err := os.ReadDir(srcPaths.ArtifactsDir)
		if err == nil {
			for _, entry := range entries {
				fname := entry.Name()
				if strings.HasPrefix(fname, ".") {
					continue
				}
				if _, already := copiedSet[fname]; already {
					continue
				}
				stem, _, _ := strings.Cut(fname, ".")
				if len(stem) != 64 {
					continue
				}
				if _, ref := referencedDigests[stem]; !ref {
					continue
				}
				raw, err := ReadVerifiedArtifactFile(srcPaths.ArtifactsDir, fname, stem, stem)
				if err != nil {
					continue
				}
				if err := ensureDestArtifactsDir(); err != nil {
					return nil, err
				}
				srcPath := filepath.Join(srcPaths.ArtifactsDir, fname)
				if err := linkOrAtomicWrite(srcPath, dstPaths.ArtifactsDir, fname, raw); err != nil {
					return nil, storageFailedError(err)
				}
				copiedSet[fname] = struct{}{}
			}
		}
	}

	if createdDir {
		_ = SyncDir(dstPaths.ArtifactsDir)
	}
	return slices.Sorted(maps.Keys(copiedSet)), nil
}

func linkOrAtomicWrite(srcPath, dstDir, fname string, verifiedData []byte) error {
	dstPath := filepath.Join(dstDir, fname)
	if _, err := os.Lstat(dstPath); err == nil {
		return nil
	}
	if err := os.Link(srcPath, dstPath); err == nil {
		return nil
	}
	tmpPath := filepath.Join(dstDir, ".fork-art-"+util.NewUUID()+"-"+fname)
	f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	if err := writeAllAndSyncClose(f, verifiedData); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}
