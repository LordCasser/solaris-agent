package records

import (
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const (
	NodePrefix     = "node:"
	BranchPrefix   = "branch:"
	PointPrefix    = "point:"
	CurrentKey     = "current"
	RewindPrefix   = "rewind:"
	RewindOpPrefix = "rewind-op:"

	PointKindConversationStart = "conversation-start"
	PointKindConversationTurn  = "conversation-turn"
	PointKindSessionStart      = "session-start"
	PointKindQuiescentTurn     = "quiescent-turn"
)

// AcceptedPointKinds enumerates cross-language valid safe-point kinds.
var AcceptedPointKinds = []string{
	PointKindConversationStart,
	PointKindConversationTurn,
	PointKindSessionStart,
	PointKindQuiescentTurn,
}

// TimelineNodeRecord is the immutable `node:<nodeId>` commit node record.
type TimelineNodeRecord struct {
	NodeID string  `json:"nodeId"`
	Parent *string `json:"parent"`
	Seq    uint64  `json:"seq"`
	Depth  uint64  `json:"depth"`
	Kind   string  `json:"kind,omitempty"` // optional "rewind" on explicit forkNode
}

// BranchRecord is the durable `branch:<branchId>` record.
type BranchRecord struct {
	BranchID   string `json:"branchId"`
	Head       string `json:"head"`
	BaseHead   string `json:"baseHead"`
	CreatedSeq uint64 `json:"createdSeq"`
	Frozen     bool   `json:"frozen,omitzero"`
}

// SafePointRecord is the durable `point:<pointId>` record marking a quiescent fork boundary.
type SafePointRecord struct {
	PointID string `json:"pointId"`
	NodeID  string `json:"nodeId"`
	Kind    string `json:"kind"`
}

// CurrentMarker is the durable `current` pointer naming the active unfrozen branch and its head.
type CurrentMarker struct {
	BranchID string `json:"branchId"`
	Head     string `json:"head"`
}

// RewindRecord is the audit record written under `rewind:<id>`.
type RewindRecord struct {
	FromBranchID string `json:"fromBranchId"`
	ToBranchID   string `json:"toBranchId"`
	PointID      string `json:"pointId"`
	TargetNodeID string `json:"targetNodeId"`
	CreatedAt    string `json:"createdAt"`
}

// RewindOpRecord is the idempotency record written under `rewind-op:<operationId>`.
type RewindOpRecord struct {
	OperationID  string         `json:"operationId"`
	PointID      string         `json:"pointId"`
	ExpectedHead map[string]any `json:"expectedHead,omitempty"`
	BranchID     string         `json:"branchId"`
	Head         string         `json:"head"`
	Fingerprint  string         `json:"fingerprint,omitempty"`
	CreatedAt    string         `json:"createdAt"`
}

// CompactionUnitRange records the exact physical message index span of one immutable atomic
// ContextUnit (`u_<N>`) or nested absorbed summary anchor (`c_<N>`).
type CompactionUnitRange struct {
	UnitID        string `json:"unitId"`
	StartMsgIndex uint64 `json:"startMsgIndex"`
	EndMsgIndex   uint64 `json:"endMsgIndex"`
}

// CompactionViewEntry is one `keep` or `compact` span inside a unified Schema v8 CompactionViewRecord.
type CompactionViewEntry struct {
	Kind          string                `json:"kind"` // "keep" | "compact"
	SummaryID     string                `json:"summaryId,omitempty"`
	StartUnitID   string                `json:"startUnitId"`
	EndUnitID     string                `json:"endUnitId"`
	StartMsgIndex uint64                `json:"startMsgIndex"`
	EndMsgIndex   uint64                `json:"endMsgIndex"`
	Summary       string                `json:"summary,omitempty"`
	PreservedRefs []string              `json:"preservedRefs,omitempty"`
	UnitRanges    []CompactionUnitRange `json:"unitRanges,omitempty"`
	SummaryRanges []CompactionUnitRange `json:"summaryRanges,omitempty"`
}

// CompactionViewRecord is the durable `conv:<cid>:compaction` / `conv:<cid>:compaction:<viewId>` record.
type CompactionViewRecord struct {
	ViewID                 string                `json:"viewId"`
	ConversationID         string                `json:"conversationId"`
	BranchID               string                `json:"branchId"`
	CoveredThroughSeq      uint64                `json:"coveredThroughSeq"`
	CoveredThroughMsgIndex uint64                `json:"coveredThroughMsgIndex"`
	ParentViewID           *string               `json:"parentViewId"`
	Entries                []CompactionViewEntry `json:"entries"`
	NextUnitOrdinal        *uint64               `json:"nextUnitOrdinal,omitempty"`
	NextSummaryOrdinal     *uint64               `json:"nextSummaryOrdinal,omitempty"`
	BeforeTokens           uint64                `json:"beforeTokens"`
	AfterTokens            uint64                `json:"afterTokens"`
	CreatedAt              string                `json:"createdAt"`
}

// SidebandRunRecord is the durable `sideband:<cid>:<runId>` record.
type SidebandRunRecord struct {
	RunID          string `json:"runId"`
	ConversationID string `json:"conversationId"`
	BranchID       string `json:"branchId"`
	Kind           string `json:"kind"`
	SnapshotSeq    uint64 `json:"snapshotSeq"`
	RequestRef     string `json:"requestRef"`
	Status         string `json:"status"` // "running" | "completed" | "failed" | "cancelled"
	CreatedAt      string `json:"createdAt"`
	FinishedAt     string `json:"finishedAt,omitempty"`
}

// TimelineIndex is the validated derived in-memory timeline DAG.
type TimelineIndex struct {
	Nodes    map[string]TimelineNodeRecord
	Branches map[string]BranchRecord
	Points   map[string]SafePointRecord
	Current  *CurrentMarker
}

// CurrentTimelineHead holds the active timeline pointer, its head node, and its active unfrozen
// branch record validated in O(1) via direct map lookups (no full working-set iteration).
type CurrentTimelineHead struct {
	Current CurrentMarker
	Head    TimelineNodeRecord
	Branch  BranchRecord
}

// VisibleRange resolves a branch + optional head into its authoritative commit seq set.
type VisibleRange struct {
	BranchID string
	Head     string
	Nodes    []string
	Seqs     map[uint64]struct{}
	BaseSeq  *uint64
	UntilSeq *uint64
}

func invalidChangeErr() error {
	return errors.NewService("invalid-change", 400, "", nil)
}

// NewTimelineNode constructs a validated TimelineNodeRecord whose depth and seq strictly follow parent.
func NewTimelineNode(nodeID string, parent *TimelineNodeRecord, seq uint64, kind string) (TimelineNodeRecord, error) {
	if nodeID == "" || seq < 1 {
		return TimelineNodeRecord{}, invalidChangeErr()
	}
	if parent == nil {
		return TimelineNodeRecord{
			NodeID: nodeID,
			Parent: nil,
			Seq:    seq,
			Depth:  1,
			Kind:   kind,
		}, nil
	}
	if parent.Seq >= seq {
		return TimelineNodeRecord{}, invalidChangeErr()
	}
	pid := parent.NodeID
	return TimelineNodeRecord{
		NodeID: nodeID,
		Parent: &pid,
		Seq:    seq,
		Depth:  parent.Depth + 1,
		Kind:   kind,
	}, nil
}

// NewBranch constructs a new active BranchRecord.
func NewBranch(branchID, head, baseHead string, createdSeq uint64) (BranchRecord, error) {
	if branchID == "" || head == "" || baseHead == "" || createdSeq < 1 {
		return BranchRecord{}, invalidChangeErr()
	}
	return BranchRecord{
		BranchID:   branchID,
		Head:       head,
		BaseHead:   baseHead,
		CreatedSeq: createdSeq,
	}, nil
}

// WithBranchHead advances an unfrozen branch to head; frozen branches reject updates.
func WithBranchHead(branch BranchRecord, head string) (BranchRecord, error) {
	if branch.Frozen || head == "" {
		return BranchRecord{}, invalidChangeErr()
	}
	branch.Head = head
	return branch, nil
}

// FreezeBranch returns a frozen read-only copy of branch.
func FreezeBranch(branch BranchRecord) BranchRecord {
	branch.Frozen = true
	return branch
}

// NewSafePoint constructs a validated SafePointRecord.
func NewSafePoint(pointID, nodeID, kind string) (SafePointRecord, error) {
	if pointID == "" || nodeID == "" || !slices.Contains(AcceptedPointKinds, kind) {
		return SafePointRecord{}, invalidChangeErr()
	}
	return SafePointRecord{PointID: pointID, NodeID: nodeID, Kind: kind}, nil
}

// CheckedTimeline validates all node/branch/point/current records and cross-record invariants.
// Any structural or relational violation returns `503 corrupt-session`.
func CheckedTimeline(records map[string]any) (*TimelineIndex, error) {
	idx := &TimelineIndex{
		Nodes:    make(map[string]TimelineNodeRecord),
		Branches: make(map[string]BranchRecord),
		Points:   make(map[string]SafePointRecord),
	}
	for key, val := range records {
		switch {
		case strings.HasPrefix(key, NodePrefix):
			suffix := strings.TrimPrefix(key, NodePrefix)
			node, err := checkedNode(suffix, val)
			if err != nil {
				return nil, err
			}
			idx.Nodes[node.NodeID] = node
		case strings.HasPrefix(key, BranchPrefix):
			suffix := strings.TrimPrefix(key, BranchPrefix)
			br, err := checkedBranch(suffix, val)
			if err != nil {
				return nil, err
			}
			idx.Branches[br.BranchID] = br
		case strings.HasPrefix(key, PointPrefix):
			suffix := strings.TrimPrefix(key, PointPrefix)
			pt, err := checkedPoint(suffix, val)
			if err != nil {
				return nil, err
			}
			idx.Points[pt.PointID] = pt
		case key == CurrentKey:
			cur, err := checkedCurrent(val)
			if err != nil {
				return nil, err
			}
			idx.Current = &cur
		}
	}

	// Validate cross-record relationships.
	for _, node := range idx.Nodes {
		if node.Parent == nil {
			if node.Depth != 1 {
				return nil, corruptSessionErr()
			}
			continue
		}
		parent, ok := idx.Nodes[*node.Parent]
		if !ok || parent.Seq >= node.Seq || parent.Depth+1 != node.Depth {
			return nil, corruptSessionErr()
		}
	}
	for _, br := range idx.Branches {
		base, okBase := idx.Nodes[br.BaseHead]
		_, okHead := idx.Nodes[br.Head]
		if !okBase || !okHead || base.Seq > br.CreatedSeq {
			return nil, corruptSessionErr()
		}
		path, err := Chain(idx, br.Head)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(path, br.BaseHead) {
			return nil, corruptSessionErr()
		}
	}
	for _, pt := range idx.Points {
		if _, ok := idx.Nodes[pt.NodeID]; !ok {
			return nil, corruptSessionErr()
		}
	}
	if idx.Current == nil {
		if len(idx.Nodes) > 0 || len(idx.Branches) > 0 || len(idx.Points) > 0 {
			return nil, corruptSessionErr()
		}
	} else {
		br, ok := idx.Branches[idx.Current.BranchID]
		if !ok || br.Frozen || br.Head != idx.Current.Head {
			return nil, corruptSessionErr()
		}
	}
	return idx, nil
}

// LoadCurrentTimelineHead performs O(1) validation of the active timeline head using strictly
// 3 direct map lookups (`ws[CurrentKey]`, `ws[NodePrefix+cur.Head]`, `ws[BranchPrefix+cur.BranchID]`).
// Returns `(nil, nil)` when `CurrentKey` is absent (first commit on a new session), and returns
// `503 corrupt-session` on any malformed or missing current marker, head node, or active branch.
func LoadCurrentTimelineHead(ws map[string]any) (*CurrentTimelineHead, error) {
	rawCur, exists := ws[CurrentKey]
	if !exists {
		return nil, nil
	}
	cur, err := checkedCurrent(rawCur)
	if err != nil {
		return nil, err
	}

	rawHead, ok := ws[NodePrefix+cur.Head]
	if !ok {
		return nil, corruptSessionErr()
	}
	headNode, err := checkedNode(cur.Head, rawHead)
	if err != nil {
		return nil, err
	}
	if headNode.Parent == nil && headNode.Depth != 1 {
		return nil, corruptSessionErr()
	}

	rawBranch, ok := ws[BranchPrefix+cur.BranchID]
	if !ok {
		return nil, corruptSessionErr()
	}
	curBranch, err := checkedBranch(cur.BranchID, rawBranch)
	if err != nil {
		return nil, err
	}
	if curBranch.Frozen || curBranch.Head != cur.Head {
		return nil, corruptSessionErr()
	}
	if curBranch.BaseHead == headNode.NodeID && headNode.Seq > curBranch.CreatedSeq {
		return nil, corruptSessionErr()
	}

	return &CurrentTimelineHead{
		Current: cur,
		Head:    headNode,
		Branch:  curBranch,
	}, nil
}

// Chain walks parent links from head back to root and returns the root-first node ID path.
func Chain(idx *TimelineIndex, head string) ([]string, error) {
	if idx == nil {
		return nil, corruptSessionErr()
	}
	path := make([]string, 0)
	cur := head
	for cur != "" {
		node, ok := idx.Nodes[cur]
		if !ok || len(path) > len(idx.Nodes) {
			return nil, corruptSessionErr()
		}
		path = append(path, cur)
		if node.Parent == nil {
			break
		}
		cur = *node.Parent
	}
	slices.Reverse(path)
	return path, nil
}

// Visible resolves a branch (defaulting to current) and optional head into its authoritative VisibleRange.
// Returns (nil, nil) when branchID or head is unknown/off-path, and (linear, nil) for a timeline-less session.
func Visible(idx *TimelineIndex, branchID, head string) (*VisibleRange, error) {
	if idx == nil {
		return &VisibleRange{}, nil
	}
	chosen := branchID
	if chosen == "" {
		if idx.Current == nil {
			return &VisibleRange{}, nil
		}
		chosen = idx.Current.BranchID
	}
	br, ok := idx.Branches[chosen]
	if !ok {
		return nil, nil
	}
	path, err := Chain(idx, br.Head)
	if err != nil {
		return nil, err
	}
	target := head
	if target == "" {
		target = br.Head
	}
	end := slices.Index(path, target)
	if end < 0 {
		return nil, nil
	}
	nodes := slices.Clone(path[:end+1])
	seqs := make(map[uint64]struct{}, len(nodes))
	for _, nid := range nodes {
		node, ok := idx.Nodes[nid]
		if !ok {
			return nil, corruptSessionErr()
		}
		seqs[node.Seq] = struct{}{}
	}
	baseSeq := idx.Nodes[nodes[0]].Seq
	untilSeq := idx.Nodes[target].Seq
	return &VisibleRange{
		BranchID: chosen,
		Head:     target,
		Nodes:    nodes,
		Seqs:     seqs,
		BaseSeq:  &baseSeq,
		UntilSeq: &untilSeq,
	}, nil
}

func exactTimelineObject(val any, required, optional []string) (map[string]any, error) {
	obj, ok := val.(map[string]any)
	if !ok || obj == nil {
		return nil, corruptSessionErr()
	}
	for _, req := range required {
		if _, exists := obj[req]; !exists {
			return nil, corruptSessionErr()
		}
	}
	for k := range obj {
		if !slices.Contains(required, k) && !slices.Contains(optional, k) {
			return nil, corruptSessionErr()
		}
	}
	return obj, nil
}

func checkedNode(suffix string, val any) (TimelineNodeRecord, error) {
	obj, err := exactTimelineObject(val, []string{"nodeId", "parent", "seq", "depth"}, []string{"kind"})
	if err != nil {
		return TimelineNodeRecord{}, err
	}
	nid, ok := obj["nodeId"].(string)
	if !ok || nid == "" || nid != suffix {
		return TimelineNodeRecord{}, corruptSessionErr()
	}
	var parent *string
	if rawParent := obj["parent"]; rawParent != nil {
		ps, ok := rawParent.(string)
		if !ok || ps == "" {
			return TimelineNodeRecord{}, corruptSessionErr()
		}
		parent = &ps
	}
	seq, ok := util.ParseSafeNonNegInt(obj["seq"])
	if !ok || seq < 1 {
		return TimelineNodeRecord{}, corruptSessionErr()
	}
	depth, ok := util.ParseSafeNonNegInt(obj["depth"])
	if !ok || depth < 1 {
		return TimelineNodeRecord{}, corruptSessionErr()
	}
	var kind string
	if rawKind, exists := obj["kind"]; exists {
		ks, ok := rawKind.(string)
		if !ok || ks != "rewind" {
			return TimelineNodeRecord{}, corruptSessionErr()
		}
		kind = ks
	}
	return TimelineNodeRecord{
		NodeID: nid,
		Parent: parent,
		Seq:    seq,
		Depth:  depth,
		Kind:   kind,
	}, nil
}

func checkedBranch(suffix string, val any) (BranchRecord, error) {
	obj, err := exactTimelineObject(val, []string{"branchId", "head", "baseHead", "createdSeq"}, []string{"frozen"})
	if err != nil {
		return BranchRecord{}, err
	}
	bid, ok := obj["branchId"].(string)
	if !ok || bid == "" || bid != suffix {
		return BranchRecord{}, corruptSessionErr()
	}
	head, ok := obj["head"].(string)
	if !ok || head == "" {
		return BranchRecord{}, corruptSessionErr()
	}
	baseHead, ok := obj["baseHead"].(string)
	if !ok || baseHead == "" {
		return BranchRecord{}, corruptSessionErr()
	}
	createdSeq, ok := util.ParseSafeNonNegInt(obj["createdSeq"])
	if !ok || createdSeq < 1 {
		return BranchRecord{}, corruptSessionErr()
	}
	frozen := false
	if rawFrozen, exists := obj["frozen"]; exists {
		fb, ok := rawFrozen.(bool)
		if !ok {
			return BranchRecord{}, corruptSessionErr()
		}
		frozen = fb
	}
	return BranchRecord{
		BranchID:   bid,
		Head:       head,
		BaseHead:   baseHead,
		CreatedSeq: createdSeq,
		Frozen:     frozen,
	}, nil
}

func checkedPoint(suffix string, val any) (SafePointRecord, error) {
	obj, err := exactTimelineObject(val, []string{"pointId", "nodeId", "kind"}, nil)
	if err != nil {
		return SafePointRecord{}, err
	}
	pid, ok := obj["pointId"].(string)
	if !ok || pid == "" || pid != suffix {
		return SafePointRecord{}, corruptSessionErr()
	}
	nid, ok := obj["nodeId"].(string)
	if !ok || nid == "" {
		return SafePointRecord{}, corruptSessionErr()
	}
	kind, ok := obj["kind"].(string)
	if !ok || !slices.Contains(AcceptedPointKinds, kind) {
		return SafePointRecord{}, corruptSessionErr()
	}
	return SafePointRecord{PointID: pid, NodeID: nid, Kind: kind}, nil
}

func checkedCurrent(val any) (CurrentMarker, error) {
	obj, err := exactTimelineObject(val, []string{"branchId", "head"}, nil)
	if err != nil {
		return CurrentMarker{}, err
	}
	bid, ok := obj["branchId"].(string)
	if !ok || bid == "" {
		return CurrentMarker{}, corruptSessionErr()
	}
	head, ok := obj["head"].(string)
	if !ok || head == "" {
		return CurrentMarker{}, corruptSessionErr()
	}
	return CurrentMarker{BranchID: bid, Head: head}, nil
}
