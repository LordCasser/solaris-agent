package storage

import (
	"maps"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
)

// CalibrationSlot is the pure O(1) physical storage calibration sample for one
// (branchID, conversationID), monotonically advanced by (RequestCommitSeq, AttemptNumber)
// solely for confirmed ("input" in FinalFields) positive ActualInput `purpose == "turn"` attempts.
//
// Business calibration policies (4096 raw-estimate floor, 2.5 ratio clamp, compaction barrier)
// MUST NOT live in Layer 2 storage; they are applied exclusively in Layer 4 runtime/context.
type CalibrationSlot struct {
	RequestCommitSeq uint64
	AttemptNumber    uint64
	ActualInput      uint64
	RawEst           uint64
	Model            string
	ModelBindingHash string
}

// MsgSlot anchors one message's MessageMeta to the commit seq that wrote it.
type MsgSlot struct {
	Seq  uint64
	Meta records.MessageMeta
}

// SeqChangePos records the physical commit sequence and intra-batch change ordinal of a write.
type SeqChangePos struct {
	Seq       uint64
	ChangeIdx int
}

type keySeq struct {
	key string
	seq uint64
}

type callSlot struct {
	seq  uint64
	meta records.CallMeta
}

type turnSlot struct {
	seq  uint64
	meta records.TurnMeta
}

// SecondaryMetaIndex is the unified in-memory secondary metadata index populated identically
// across warm prefix load, tail replay, cold streaming replay, live append, and rewind.
// Historical per-seq metadata and VersionSeqs are NEVER discarded when later rewind commits
// write null tombstones, guaranteeing warm and cold frozen-branch queries match verbatim.
type SecondaryMetaIndex struct {
	VersionSeqs                    map[string][]SeqChangePos
	LatestLiveSeq                  map[string]uint64
	RequestFreezeSeq               map[string]uint64
	LatestRequestSeq               map[string]uint64
	LatestRequests                 map[string]records.RequestMeta
	RequestMetaBySeq               map[keySeq]records.RequestMeta
	RequestKeys                    map[string]struct{}
	MsgMetaBySeq                   map[keySeq]records.MessageMeta
	MsgKeysByConv                  map[string]map[uint64]string
	ActiveMsgsByConv               map[string]map[uint64]MsgSlot
	CallMetaBySeq                  map[keySeq]records.CallMeta
	ActiveCalls                    map[string]callSlot
	LatestAttempts                 map[string]records.AttemptMeta
	AttemptMetaBySeq               map[keySeq]records.AttemptMeta
	AttemptKeysByConv              map[string]map[string]struct{}
	ActiveCompactionCommitSeq      map[string]uint64
	CalibrationSlots               map[[2]string]CalibrationSlot
	TurnMetaBySeq                  map[keySeq]records.TurnMeta
	TurnKeysByConv                 map[string]map[string]struct{}
	ActiveTurnsByConv              map[string]map[string]turnSlot
	ActiveDelegationsByTurn        map[[2]string]map[string]struct{}
	ActiveDelegationOwner          map[string][2]string
	MaxPendingDirectiveSeq         uint64
	MaxScheduleTerminalOrderByTurn map[string]uint64
}

// NewSecondaryMetaIndex initializes an empty SecondaryMetaIndex with all maps allocated.
func NewSecondaryMetaIndex() SecondaryMetaIndex {
	return SecondaryMetaIndex{
		VersionSeqs:                    make(map[string][]SeqChangePos),
		LatestLiveSeq:                  make(map[string]uint64),
		RequestFreezeSeq:               make(map[string]uint64),
		LatestRequestSeq:               make(map[string]uint64),
		LatestRequests:                 make(map[string]records.RequestMeta),
		RequestMetaBySeq:               make(map[keySeq]records.RequestMeta),
		RequestKeys:                    make(map[string]struct{}),
		MsgMetaBySeq:                   make(map[keySeq]records.MessageMeta),
		MsgKeysByConv:                  make(map[string]map[uint64]string),
		ActiveMsgsByConv:               make(map[string]map[uint64]MsgSlot),
		CallMetaBySeq:                  make(map[keySeq]records.CallMeta),
		ActiveCalls:                    make(map[string]callSlot),
		LatestAttempts:                 make(map[string]records.AttemptMeta),
		AttemptMetaBySeq:               make(map[keySeq]records.AttemptMeta),
		AttemptKeysByConv:              make(map[string]map[string]struct{}),
		ActiveCompactionCommitSeq:      make(map[string]uint64),
		CalibrationSlots:               make(map[[2]string]CalibrationSlot),
		TurnMetaBySeq:                  make(map[keySeq]records.TurnMeta),
		TurnKeysByConv:                 make(map[string]map[string]struct{}),
		ActiveTurnsByConv:              make(map[string]map[string]turnSlot),
		ActiveDelegationsByTurn:        make(map[[2]string]map[string]struct{}),
		ActiveDelegationOwner:          make(map[string][2]string),
		MaxScheduleTerminalOrderByTurn: make(map[string]uint64),
	}
}

// Clear resets the entire SecondaryMetaIndex to its empty state.
func (s *SecondaryMetaIndex) Clear() {
	*s = NewSecondaryMetaIndex()
}

// UpsertActiveDelegation inserts or updates an active-branch `delegation:<callRef>` key
// in ActiveDelegationsByTurn in O(1) time.
func (s *SecondaryMetaIndex) UpsertActiveDelegation(key string, val any) {
	if !strings.HasPrefix(key, records.DelegationPrefix) {
		return
	}
	var newOwner [2]string
	hasOwner := false
	if obj, ok := val.(map[string]any); ok && obj != nil {
		cid, okC := obj["delegatorConversationId"].(string)
		tid, okT := obj["delegatorTurnId"].(string)
		if okC && cid != "" && okT && tid != "" {
			newOwner = [2]string{cid, tid}
			hasOwner = true
		}
	}

	if prevOwner, existed := s.ActiveDelegationOwner[key]; existed {
		if hasOwner && prevOwner == newOwner {
			return
		}
		if bucket, ok := s.ActiveDelegationsByTurn[prevOwner]; ok {
			delete(bucket, key)
			if len(bucket) == 0 {
				delete(s.ActiveDelegationsByTurn, prevOwner)
			}
		}
		delete(s.ActiveDelegationOwner, key)
	}

	if hasOwner {
		bucket, ok := s.ActiveDelegationsByTurn[newOwner]
		if !ok {
			bucket = make(map[string]struct{})
			s.ActiveDelegationsByTurn[newOwner] = bucket
		}
		bucket[key] = struct{}{}
		s.ActiveDelegationOwner[key] = newOwner
	}
}

// RemoveActiveDelegation removes a `delegation:<callRef>` key from ActiveDelegationsByTurn (on null tombstone).
func (s *SecondaryMetaIndex) RemoveActiveDelegation(key string) {
	prevOwner, ok := s.ActiveDelegationOwner[key]
	if !ok {
		return
	}
	delete(s.ActiveDelegationOwner, key)
	if bucket, exists := s.ActiveDelegationsByTurn[prevOwner]; exists {
		delete(bucket, key)
		if len(bucket) == 0 {
			delete(s.ActiveDelegationsByTurn, prevOwner)
		}
	}
}

// RebuildActiveDelegationsFromWorkingSet rebuilds ActiveDelegationsByTurn from workingSet
// (called once on warm prefix open or rewind branch switch).
func (s *SecondaryMetaIndex) RebuildActiveDelegationsFromWorkingSet(workingSet map[string]any) {
	clear(s.ActiveDelegationsByTurn)
	clear(s.ActiveDelegationOwner)
	for key, val := range workingSet {
		if strings.HasPrefix(key, records.DelegationPrefix) {
			if _, isObj := val.(map[string]any); isObj {
				s.UpsertActiveDelegation(key, val)
			}
		}
	}
}

// ApplyRow deterministically folds one committed IndexRow into SecondaryMetaIndex and order.
func (s *SecondaryMetaIndex) ApplyRow(row *IndexRow, order *[]string) {
	seq := row.Seq
	for changeIdx, pair := range row.IDs {
		id := pair.ID
		digest := pair.Digest
		if _, existed := s.VersionSeqs[id]; !existed {
			*order = append(*order, id)
		}
		s.VersionSeqs[id] = append(s.VersionSeqs[id], SeqChangePos{Seq: seq, ChangeIdx: changeIdx})

		if digest == NullValueDigest {
			delete(s.LatestLiveSeq, id)
			if cid, idx, ok := records.ParseMessageKey(id); ok {
				if cmap, exists := s.ActiveMsgsByConv[cid]; exists {
					delete(cmap, idx)
				}
			} else if strings.HasPrefix(id, records.CallPrefix) {
				delete(s.ActiveCalls, id)
			} else if strings.HasPrefix(id, records.AttemptPrefix) {
				delete(s.LatestAttempts, id)
			} else if strings.HasPrefix(id, records.RequestPrefix) {
				delete(s.LatestRequestSeq, id)
				delete(s.LatestRequests, id)
			} else if strings.HasPrefix(id, records.DelegationPrefix) {
				s.RemoveActiveDelegation(id)
			} else if cid, _, ok := records.ParseTurnKey(id); ok {
				if tmap, exists := s.ActiveTurnsByConv[cid]; exists {
					delete(tmap, id)
				}
			}
		} else {
			s.LatestLiveSeq[id] = seq
			if strings.HasPrefix(id, records.RequestPrefix) {
				s.LatestRequestSeq[id] = seq
			}
		}
	}

	for _, m := range row.Meta.Messages {
		key := records.MessageKey(m.CID, m.Index)
		s.MsgMetaBySeq[keySeq{key: key, seq: seq}] = m
		if s.MsgKeysByConv[m.CID] == nil {
			s.MsgKeysByConv[m.CID] = make(map[uint64]string)
		}
		s.MsgKeysByConv[m.CID][m.Index] = key
		if s.ActiveMsgsByConv[m.CID] == nil {
			s.ActiveMsgsByConv[m.CID] = make(map[uint64]MsgSlot)
		}
		s.ActiveMsgsByConv[m.CID][m.Index] = MsgSlot{Seq: seq, Meta: m}
	}

	for _, a := range row.Meta.Attempts {
		s.LatestAttempts[a.Key] = a
		s.AttemptMetaBySeq[keySeq{key: a.Key, seq: seq}] = a
		if a.ConversationID != "" {
			if s.AttemptKeysByConv[a.ConversationID] == nil {
				s.AttemptKeysByConv[a.ConversationID] = make(map[string]struct{})
			}
			s.AttemptKeysByConv[a.ConversationID][a.Key] = struct{}{}
		}
	}

	for _, c := range row.Meta.Calls {
		key := records.CallKey(c.CallRef)
		s.CallMetaBySeq[keySeq{key: key, seq: seq}] = c
		s.ActiveCalls[key] = callSlot{seq: seq, meta: c}
		if c.TurnID != nil && c.ScheduleTerminalOrder != nil {
			tid := *c.TurnID
			if *c.ScheduleTerminalOrder > s.MaxScheduleTerminalOrderByTurn[tid] {
				s.MaxScheduleTerminalOrderByTurn[tid] = *c.ScheduleTerminalOrder
			}
		}
	}

	for _, r := range row.Meta.Requests {
		key := records.RequestKey(r.RequestRef)
		if _, exists := s.RequestFreezeSeq[key]; !exists {
			s.RequestFreezeSeq[key] = seq
		}
		s.LatestRequestSeq[key] = seq
		s.LatestRequests[key] = r
		s.RequestKeys[key] = struct{}{}
		s.RequestMetaBySeq[keySeq{key: key, seq: seq}] = r
	}

	for _, t := range row.Meta.Turns {
		key := records.TurnKey(t.CID, t.TurnID)
		s.TurnMetaBySeq[keySeq{key: key, seq: seq}] = t
		if s.TurnKeysByConv[t.CID] == nil {
			s.TurnKeysByConv[t.CID] = make(map[string]struct{})
		}
		s.TurnKeysByConv[t.CID][key] = struct{}{}
		if s.ActiveTurnsByConv[t.CID] == nil {
			s.ActiveTurnsByConv[t.CID] = make(map[string]turnSlot)
		}
		s.ActiveTurnsByConv[t.CID][key] = turnSlot{seq: seq, meta: t}
	}
}

// CloneCalibrationSlots returns a shallow copy of the calibration slots map.
func (s *SecondaryMetaIndex) CloneCalibrationSlots() map[[2]string]CalibrationSlot {
	return maps.Clone(s.CalibrationSlots)
}
