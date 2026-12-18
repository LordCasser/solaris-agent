// Package host provides Solaris Go SDK's Layer 4.1 runtime session host:
// short-locked SessionState, SessionCore coordination funnel, WatchEventSink boundary,
// timeline/accounting commit pipelines, zero-pread pointReady checks, and <= 512 KiB
// recoverable chunked settlement plans.
//
// Layer 4.1 strictly forbids importing internal/runtime/{context,interaction,sideband,collaboration,execution}
// or Layer 5 (internal/observation, internal/session, internal/server).
package host

import (
	"cmp"
	"maps"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// WatchEventSink is the consumer-defined observation event boundary implemented by Layer 5
// `internal/observation.WatchHub` so Layer 4 runtime commits and execution phases can publish
// committed and transient watch events without importing Layer 5.
type WatchEventSink interface {
	EmitFromCommit(batch *storage.CommitBatch, prevState WatchCommitSnapshot, nextState WatchCommitSnapshot)
	EmitTransient(event map[string]any)
	HasSubscribers() bool
	HasSubscribersFor(eventType string) bool
	Close()
}

// WatchCommitSnapshot carries lightweight, zero-pread pre/post commit state required by
// Layer 5 WatchHub to derive committed watch events (activity, conversation_state,
// conversation_binding, turn_*, tool, usage, interaction, task_board) without holding
// SessionCore's commit lock or triggering historical journal preads.
type WatchCommitSnapshot struct {
	Seq             uint64
	SessionMeta     map[string]any
	Conversations   map[string]map[string]any
	Turns           map[string]map[string]any
	Calls           map[string]map[string]any
	Interactions    map[string]map[string]any
	TaskBoards      map[string]map[string]any
	Attempts        map[string]map[string]any
	AttemptStatuses map[string]string
	Requests        map[string]records.RequestMeta
	Branches        map[string]records.BranchRecord
	Current         *records.CurrentMarker
	Binding         map[string]any
	Profiles        map[string]*definitions.ProfileDefinition
	FallbackReasons map[string]string
	ActiveDrivers   map[string]bool
	// UsageEvents carries derived WatchEvent(type: "usage") payloads computed on the
	// post-commit snapshot with prior LatestAttemptStatus deduplication.
	UsageEvents []map[string]any
}

var validUsagePurposes = []string{
	"turn",
	"sideband",
	"probe",
	"compaction",
}

func newWatchCommitSnapshot(seq uint64) WatchCommitSnapshot {
	return WatchCommitSnapshot{
		Seq:             seq,
		Conversations:   make(map[string]map[string]any),
		Turns:           make(map[string]map[string]any),
		Calls:           make(map[string]map[string]any),
		Interactions:    make(map[string]map[string]any),
		TaskBoards:      make(map[string]map[string]any),
		Attempts:        make(map[string]map[string]any),
		AttemptStatuses: make(map[string]string),
		Requests:        make(map[string]records.RequestMeta),
		Branches:        make(map[string]records.BranchRecord),
		ActiveDrivers:   make(map[string]bool),
	}
}

// capturePreCommitSnapshot builds a lightweight, zero-pread pre-commit WatchCommitSnapshot
// directly from workingSet and SecondaryMetaIndex before Journal.Append executes.
func capturePreCommitSnapshot(st *SessionState, pendingChanges []storage.Change) WatchCommitSnapshot {
	if st == nil || st.Journal == nil {
		return newWatchCommitSnapshot(0)
	}
	snap := captureWorkingSetSnapshot(st)
	ws := st.Journal.WorkingSet()

	for _, ch := range pendingChanges {
		if reqRef, _, _, ok := records.ParseAttemptKey(ch.ID); ok {
			if _, seen := snap.AttemptStatuses[ch.ID]; !seen {
				if curObj, ok := ws[ch.ID].(map[string]any); ok {
					if status, ok := curObj["status"].(string); ok && status != "" {
						snap.AttemptStatuses[ch.ID] = status
					}
				}
				if _, seen := snap.AttemptStatuses[ch.ID]; !seen {
					if status, ok := st.Journal.LatestAttemptStatus(ch.ID); ok && status != "" {
						snap.AttemptStatuses[ch.ID] = status
					}
				}
			}
			if reqRef != "" {
				if _, exists := snap.Requests[reqRef]; !exists {
					if rm, ok := st.Journal.Secondary().LatestRequests[records.RequestKey(reqRef)]; ok {
						snap.Requests[reqRef] = rm
					}
				}
			}
		}
	}
	return snap
}

// capturePostCommitSnapshot builds a lightweight, zero-pread post-commit WatchCommitSnapshot
// after Journal.Append succeeds, retaining terminal records from batch.Changes that were
// evicted from workingSet (such as terminal turns, calls, interactions, and attempts) and
// deriving deduplicated usage watch events.
func capturePostCommitSnapshot(
	st *SessionState,
	batch *storage.CommitBatch,
	prevState WatchCommitSnapshot,
	fallbackReasons map[string]string,
) WatchCommitSnapshot {
	if st == nil || st.Journal == nil {
		return newWatchCommitSnapshot(0)
	}
	snap := captureWorkingSetSnapshot(st)
	if batch != nil {
		snap.Seq = batch.Seq
	}
	if len(fallbackReasons) > 0 {
		snap.FallbackReasons = maps.Clone(fallbackReasons)
	}

	if batch != nil {
		for _, ch := range batch.Changes {
			valObj, isObj := ch.Value.(map[string]any)
			switch {
			case ch.ID == records.SessionMetaKey && isObj:
				snap.SessionMeta = cloneMap(valObj)
			case ch.ID == records.BindingKey && isObj:
				snap.Binding = cloneMap(valObj)
			case strings.HasPrefix(ch.ID, records.ConversationPrefix) && isObj:
				cid := strings.TrimPrefix(ch.ID, records.ConversationPrefix)
				if cid != "" {
					snap.Conversations[cid] = cloneMap(valObj)
				}
			case strings.HasPrefix(ch.ID, records.CallPrefix) && isObj:
				snap.Calls[ch.ID] = cloneMap(valObj)
			case strings.HasPrefix(ch.ID, records.InteractionPrefix) && isObj:
				snap.Interactions[ch.ID] = cloneMap(valObj)
			case strings.HasPrefix(ch.ID, records.RequestPrefix) && isObj:
				reqRef := strings.TrimPrefix(ch.ID, records.RequestPrefix)
				if reqRef != "" {
					snap.Requests[reqRef] = requestMetaFromMap(reqRef, valObj)
				}
			case strings.HasPrefix(ch.ID, records.AttemptPrefix) && isObj:
				snap.Attempts[ch.ID] = cloneMap(valObj)
				if status, ok := valObj["status"].(string); ok && status != "" {
					snap.AttemptStatuses[ch.ID] = status
				}
				if reqRef, _, _, ok := records.ParseAttemptKey(ch.ID); ok && reqRef != "" {
					if _, exists := snap.Requests[reqRef]; !exists {
						if rm, ok := st.Journal.Secondary().LatestRequests[records.RequestKey(reqRef)]; ok {
							snap.Requests[reqRef] = rm
						}
					}
				}
			default:
				if _, _, ok := records.ParseTurnKey(ch.ID); ok && isObj {
					snap.Turns[ch.ID] = cloneMap(valObj)
				} else if cid, ok := records.ParseTaskBoardKey(ch.ID); ok && isObj {
					snap.TaskBoards[cid] = cloneMap(valObj)
				}
			}
		}
		snap.UsageEvents = DeriveUsageWatchEvents(batch, prevState, snap)
	}
	return snap
}

func captureWorkingSetSnapshot(st *SessionState) WatchCommitSnapshot {
	snap := newWatchCommitSnapshot(st.Journal.Seq())
	ws := st.Journal.WorkingSet()

	for key, raw := range ws {
		obj, isObj := raw.(map[string]any)
		if !isObj || obj == nil {
			continue
		}
		switch {
		case key == records.SessionMetaKey:
			snap.SessionMeta = cloneMap(obj)
		case key == records.BindingKey:
			snap.Binding = cloneMap(obj)
		case strings.HasPrefix(key, records.ConversationPrefix):
			cid := strings.TrimPrefix(key, records.ConversationPrefix)
			if cid != "" {
				snap.Conversations[cid] = cloneMap(obj)
			}
		case strings.HasPrefix(key, records.CallPrefix):
			snap.Calls[key] = cloneMap(obj)
		case strings.HasPrefix(key, records.InteractionPrefix):
			snap.Interactions[key] = cloneMap(obj)
		case strings.HasPrefix(key, records.AttemptPrefix):
			snap.Attempts[key] = cloneMap(obj)
			if status, ok := obj["status"].(string); ok && status != "" {
				snap.AttemptStatuses[key] = status
			}
		case strings.HasPrefix(key, records.BranchPrefix):
			if br, ok := branchFromMap(obj); ok {
				snap.Branches[br.BranchID] = br
			}
		case key == records.CurrentKey:
			if bid, okB := obj["branchId"].(string); okB && bid != "" {
				if head, okH := obj["head"].(string); okH && head != "" {
					snap.Current = &records.CurrentMarker{BranchID: bid, Head: head}
				}
			}
		default:
			if _, _, ok := records.ParseTurnKey(key); ok {
				snap.Turns[key] = cloneMap(obj)
			} else if cid, ok := records.ParseTaskBoardKey(key); ok {
				snap.TaskBoards[cid] = cloneMap(obj)
			}
		}
	}

	if st.Surface != nil && len(st.Surface.ProfileMap) > 0 {
		snap.Profiles = maps.Clone(st.Surface.ProfileMap)
	}
	if len(st.ActiveDrivers) > 0 {
		snap.ActiveDrivers = maps.Clone(st.ActiveDrivers)
	}
	return snap
}

// DeriveUsageWatchEvents derives canonical committed `WatchEvent(type: "usage")` entries from
// terminal `attempt:*` transitions in batch, deduplicated against prevState.AttemptStatuses
// (which includes evicted prior attempts from Journal.LatestAttemptStatus).
func DeriveUsageWatchEvents(
	batch *storage.CommitBatch,
	prevState WatchCommitSnapshot,
	nextState WatchCommitSnapshot,
) []map[string]any {
	if batch == nil || len(batch.Changes) == 0 {
		return nil
	}

	seenStatus := make(map[string]string, len(prevState.AttemptStatuses))
	maps.Copy(seenStatus, prevState.AttemptStatuses)

	sameBatchReqs := make(map[string]records.RequestMeta)
	for _, ch := range batch.Changes {
		if reqRef, ok := strings.CutPrefix(ch.ID, records.RequestPrefix); ok && reqRef != "" {
			if obj, isObj := ch.Value.(map[string]any); isObj && obj != nil {
				sameBatchReqs[reqRef] = requestMetaFromMap(reqRef, obj)
			}
		}
	}

	var events []map[string]any
	for _, ch := range batch.Changes {
		parsedReq, parsedNum, hasSuffix, isAttempt := records.ParseAttemptKey(ch.ID)
		if !isAttempt {
			continue
		}
		valObj, isObj := ch.Value.(map[string]any)
		if !isObj || valObj == nil {
			continue
		}
		status, _ := valObj["status"].(string)
		if status == "" {
			continue
		}

		prevStatus := seenStatus[ch.ID]
		seenStatus[ch.ID] = status
		if prevStatus == status {
			continue
		}
		if status != "succeeded" && status != "failed" && status != "cancelled" {
			continue
		}

		validUsage := extractValidUsageMap(valObj["usage"])
		if len(validUsage) == 0 {
			continue
		}

		reqRef, _ := valObj["requestRef"].(string)
		reqRef = cmp.Or(reqRef, parsedReq)
		if reqRef == "" {
			continue
		}

		var attemptNum uint64
		if hasSuffix {
			attemptNum = parsedNum
		}
		if n, ok := util.ParseSafeNonNegInt(valObj["number"]); ok && n >= 1 {
			attemptNum = n
		}
		if attemptNum == 0 {
			attemptNum = 1
		}

		cid, _ := valObj["conversationId"].(string)
		turnID, _ := valObj["turnId"].(string)
		model, _ := valObj["model"].(string)
		purpose, _ := valObj["purpose"].(string)

		if rm, ok := lookupRequestMeta(reqRef, sameBatchReqs, nextState.Requests, prevState.Requests); ok {
			cid = cmp.Or(cid, rm.ConversationID)
			turnID = cmp.Or(turnID, rm.TurnID)
			model = cmp.Or(model, rm.Model)
			purpose = cmp.Or(purpose, rm.Purpose)
		}

		if cid == "" {
			continue
		}
		if purpose == "" {
			purpose = "turn"
		}
		if !slices.Contains(validUsagePurposes, purpose) {
			continue
		}

		ev := map[string]any{
			"type":           "usage",
			"commitSeq":      batch.Seq,
			"conversationId": cid,
			"requestRef":     reqRef,
			"attempt":        attemptNum,
			"purpose":        purpose,
			"model":          model,
			"status":         status,
			"usage":          validUsage,
		}
		if turnID != "" {
			ev["turnId"] = turnID
		}
		if ff := extractValidFinalFields(valObj["finalFields"], validUsage); len(ff) > 0 {
			ev["finalFields"] = ff
		}
		events = append(events, ev)
	}
	return events
}

func lookupRequestMeta(
	reqRef string,
	sameBatch, nextReqs, prevReqs map[string]records.RequestMeta,
) (records.RequestMeta, bool) {
	if rm, ok := sameBatch[reqRef]; ok {
		return rm, true
	}
	if rm, ok := nextReqs[reqRef]; ok {
		return rm, true
	}
	if rm, ok := prevReqs[reqRef]; ok {
		return rm, true
	}
	return records.RequestMeta{}, false
}

func extractValidUsageMap(raw any) map[string]any {
	uObj, ok := raw.(map[string]any)
	if !ok || uObj == nil {
		return nil
	}
	out := make(map[string]any, len(records.UsageFields))
	for _, field := range records.UsageFields {
		v, exists := uObj[field]
		if !exists || v == nil {
			continue
		}
		if n, valid := util.ParseSafeNonNegInt(v); valid {
			out[field] = n
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func extractValidFinalFields(raw any, validUsage map[string]any) []string {
	var rawList []string
	switch list := raw.(type) {
	case []string:
		rawList = list
	case []any:
		rawList = make([]string, 0, len(list))
		for _, item := range list {
			if s, ok := item.(string); ok {
				rawList = append(rawList, s)
			}
		}
	default:
		return nil
	}
	if len(rawList) == 0 {
		return nil
	}
	out := make([]string, 0, len(rawList))
	for _, f := range rawList {
		if !slices.Contains(records.UsageFields, f) {
			continue
		}
		if _, hasUsageField := validUsage[f]; !hasUsageField {
			continue
		}
		if !slices.Contains(out, f) {
			out = append(out, f)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func requestMetaFromMap(reqRef string, obj map[string]any) records.RequestMeta {
	cid, _ := obj["conversationId"].(string)
	turnID, _ := obj["turnId"].(string)
	if owner, ok := obj["owner"].(map[string]any); ok && owner != nil {
		if oc, ok := owner["conversationId"].(string); ok && oc != "" {
			cid = cmp.Or(cid, oc)
		}
		if ot, ok := owner["turnId"].(string); ok && ot != "" {
			turnID = cmp.Or(turnID, ot)
		}
	}
	model, _ := obj["model"].(string)
	purpose, _ := obj["purpose"].(string)
	hash, _ := obj["modelBindingHash"].(string)
	_, hasResult := obj["result"]
	return records.RequestMeta{
		RequestRef:       reqRef,
		ConversationID:   cid,
		TurnID:           turnID,
		Model:            model,
		Purpose:          purpose,
		HasResult:        hasResult && obj["result"] != nil,
		ModelBindingHash: hash,
	}
}

func branchFromMap(obj map[string]any) (records.BranchRecord, bool) {
	bid, okB := obj["branchId"].(string)
	head, okH := obj["head"].(string)
	baseHead, okBase := obj["baseHead"].(string)
	createdSeq, okSeq := util.ParseSafeNonNegInt(obj["createdSeq"])
	if !okB || !okH || !okBase || !okSeq || bid == "" || head == "" || baseHead == "" {
		return records.BranchRecord{}, false
	}
	frozen, _ := obj["frozen"].(bool)
	return records.BranchRecord{
		BranchID:   bid,
		Head:       head,
		BaseHead:   baseHead,
		CreatedSeq: createdSeq,
		Frozen:     frozen,
	}, true
}

func cloneMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	cloned, _ := util.DeepCloneJSON(m).(map[string]any)
	return cloned
}
