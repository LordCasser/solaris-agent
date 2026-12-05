// Package observation provides Solaris Go SDK's Layer 5.0 read-only observation
// and bounded event-stream surface: WatchHub/WatchStream (18 event families / 19
// type discriminants, 128-item & 1 MiB ring queue with 503 slow-observer),
// synchronous Activity/Session/Inspector/Summary views, read-time 15-code turn
// retryability projection, and zero-pread indexed branch/turn/message/tool-fact/
// artifact/usage queries shared by live Session and lock-free SessionInspector.
//
// Layer 5, subRank 0: imports ONLY stdlib, github.com/google/uuid, L0 (errors, util),
// L1 (definitions, records), L2 (storage, llm/*), L3 (surface), and L4
// (runtime/{prompts,scheduler,taskboard,tools,host,context,interaction}).
// NEVER imports internal/session or internal/server.
package observation

import (
	"cmp"
	"context"
	stderrors "errors"
	"io"
	"iter"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/LordCasser/solaris-agent/go/internal/errors"
	"github.com/LordCasser/solaris-agent/go/internal/records"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/scheduler"
	"github.com/LordCasser/solaris-agent/go/internal/storage"
	"github.com/LordCasser/solaris-agent/go/internal/util"
)

const (
	// MaxWatchQueueItems is the hard per-subscriber ring queue item cap.
	MaxWatchQueueItems = 128

	// MaxWatchQueueBytes is the hard per-subscriber ring queue UTF-8 JSON byte cap (1 MiB).
	MaxWatchQueueBytes = 1_048_576

	// MaxWatchToolRawArgumentsBytes is the maximum UTF-8 byte length of inline non-marker
	// rawArguments attached to a committed WatchEvent(type: "tool").
	MaxWatchToolRawArgumentsBytes = 4_096

	// MaxToolProgressSummaryChars is the maximum Unicode scalar length of tool_progress.summary.
	MaxToolProgressSummaryChars = 512
)

// Canonical WatchEvent type discriminants across all 18 event families (19 discriminants).
const (
	WatchEventTypeSnapshot            = "snapshot"
	WatchEventTypeActivity            = "activity"
	WatchEventTypeDelta               = "delta"
	WatchEventTypeTurnStarted         = "turn_started"
	WatchEventTypeTurnCompleted       = "turn_completed"
	WatchEventTypeTurnFailed          = "turn_failed"
	WatchEventTypeTurnCancelled       = "turn_cancelled"
	WatchEventTypeConversationState   = "conversation_state"
	WatchEventTypeConversationBinding = "conversation_binding"
	WatchEventTypeTool                = "tool"
	WatchEventTypeUsage               = "usage"
	WatchEventTypeAttemptRetry        = "attempt_retry"
	WatchEventTypeToolProgress        = "tool_progress"
	WatchEventTypeInteraction         = "interaction"
	WatchEventTypeTaskBoard           = "task_board"
	WatchEventTypeCompactionStarted   = "compaction_started"
	WatchEventTypeCompactionSettled   = "compaction_settled"
	WatchEventTypeToolsChanged        = "tools_changed"
	WatchEventTypeSkillsChanged       = "skills_changed"
)

// AllWatchEventTypes enumerates all 19 WatchEvent `type` discriminants across the 18 event families.
var AllWatchEventTypes = []string{
	WatchEventTypeSnapshot,
	WatchEventTypeActivity,
	WatchEventTypeDelta,
	WatchEventTypeTurnStarted,
	WatchEventTypeTurnCompleted,
	WatchEventTypeTurnFailed,
	WatchEventTypeTurnCancelled,
	WatchEventTypeConversationState,
	WatchEventTypeConversationBinding,
	WatchEventTypeTool,
	WatchEventTypeUsage,
	WatchEventTypeAttemptRetry,
	WatchEventTypeToolProgress,
	WatchEventTypeInteraction,
	WatchEventTypeTaskBoard,
	WatchEventTypeCompactionStarted,
	WatchEventTypeCompactionSettled,
	WatchEventTypeToolsChanged,
	WatchEventTypeSkillsChanged,
}

// WatchEvent is a canonical JSON-shaped observation event map carrying `"type"`.
type WatchEvent = map[string]any

// Compile-time check that *WatchHub implements host.WatchEventSink.
var _ host.WatchEventSink = (*WatchHub)(nil)

type queuedWatchItem struct {
	event map[string]any
	bytes int
}

type observerEntry struct {
	conversationID string

	mu               sync.Mutex
	ring             [MaxWatchQueueItems]queuedWatchItem
	head             int
	count            int
	queuedBytes      int
	lastDeliveredSeq uint64
	terminalErr      error
	closed           bool

	notify *scheduler.Broadcaster
}

func newObserverEntry(conversationID string, initialCommitSeq uint64, closed bool) *observerEntry {
	return &observerEntry{
		conversationID:   conversationID,
		lastDeliveredSeq: initialCommitSeq,
		closed:           closed,
		notify:           scheduler.NewBroadcaster(),
	}
}

func (o *observerEntry) pushLocked(ev map[string]any, size int) {
	tail := (o.head + o.count) % MaxWatchQueueItems
	o.ring[tail] = queuedWatchItem{event: ev, bytes: size}
	o.count++
	o.queuedBytes += size
}

func (o *observerEntry) popLocked() (queuedWatchItem, bool) {
	if o.count == 0 {
		return queuedWatchItem{}, false
	}
	item := o.ring[o.head]
	o.ring[o.head] = queuedWatchItem{}
	o.head = (o.head + 1) % MaxWatchQueueItems
	o.count--
	o.queuedBytes = max(0, o.queuedBytes-item.bytes)
	return item, true
}

func (o *observerEntry) clearLocked() {
	clear(o.ring[:])
	o.head = 0
	o.count = 0
	o.queuedBytes = 0
}

// WatchHub fans out committed and transient WatchEvents to independent bounded
// per-subscriber WatchStreams while strictly maintaining lock order:
//
//	SessionCore.mu -> WatchHub.mu -> ObserverEntry.mu -> Broadcaster.mu
//
// WatchHub NEVER calls back into SessionCore while holding WatchHub.mu.
type WatchHub struct {
	nextID atomic.Uint64

	mu        sync.Mutex
	closed    bool
	observers map[uint64]*observerEntry
}

// NewWatchHub creates a ready WatchHub implementing host.WatchEventSink.
func NewWatchHub() *WatchHub {
	return &WatchHub{
		observers: make(map[uint64]*observerEntry),
	}
}

// Subscribe creates an unfiltered WatchStream preloaded with initialSnapshot as its first frame
// and initializes lastDeliveredSeq to initialCommitSeq.
func (h *WatchHub) Subscribe(initialSnapshot map[string]any, initialCommitSeq uint64) *WatchStream {
	return h.SubscribeConversation("", initialSnapshot, initialCommitSeq)
}

// SubscribeConversation creates a WatchStream optionally filtered to conversationID
// (empty string receives all session events), preloaded with initialSnapshot as its first
// frame and lastDeliveredSeq initialized to initialCommitSeq.
func (h *WatchHub) SubscribeConversation(
	conversationID string,
	initialSnapshot map[string]any,
	initialCommitSeq uint64,
) *WatchStream {
	id := h.nextID.Add(1)

	snap := cloneMap(initialSnapshot)
	if snap == nil {
		snap = make(map[string]any, 2)
	}
	if strField(snap, "type") == "" {
		snap["type"] = WatchEventTypeSnapshot
	}
	if _, exists := snap["commitSeq"]; !exists {
		snap["commitSeq"] = initialCommitSeq
	}
	snapBytes := watchEventJSONBytes(snap)

	h.mu.Lock()
	isClosed := h.closed
	entry := newObserverEntry(conversationID, initialCommitSeq, isClosed)
	if !isClosed {
		entry.pushLocked(snap, snapBytes)
		h.observers[id] = entry
	}
	h.mu.Unlock()

	return &WatchStream{
		id:    id,
		hub:   h,
		entry: entry,
	}
}

// EmitFromCommit derives committed WatchEvents from batch and pre/post zero-pread snapshots
// and fans them out in strict three-phase order:
//  1. earlyEvents (`turn_started`, `usage`, `tool`, `interaction`, `task_board`)
//  2. terminalTurnEvents (`turn_completed`, `turn_failed`, `turn_cancelled`)
//  3. convStateEvents (`conversation_state`, `conversation_binding`)
//
// `usage` is always delivered strictly BEFORE terminal `turn_*` and `conversation_state`.
func (h *WatchHub) EmitFromCommit(
	batch *storage.CommitBatch,
	prevState host.WatchCommitSnapshot,
	nextState host.WatchCommitSnapshot,
) {
	if h == nil || batch == nil {
		return
	}
	events := DeriveCommitWatchEvents(batch, prevState, nextState)
	h.EmitMany(events)
}

// EmitTransient fans out one bounded transient WatchEvent (`delta`, `attempt_retry`,
// `tool_progress`, `compaction_started`, `compaction_settled`, `tools_changed`,
// `skills_changed`, or explicit `activity`).
func (h *WatchHub) EmitTransient(event map[string]any) {
	if h == nil || event == nil {
		return
	}
	normalized := cloneMap(event)
	if normalized == nil {
		return
	}
	if strField(normalized, "type") == WatchEventTypeToolProgress {
		if summary, ok := normalized["summary"].(string); ok {
			normalized["summary"] = util.TruncateUTF8Codepoints(summary, MaxToolProgressSummaryChars)
		}
	}
	h.emitPrepared(normalized)
}

// EmitMany fans out events sequentially preserving exact slice order.
func (h *WatchHub) EmitMany(events []map[string]any) {
	if h == nil || len(events) == 0 {
		return
	}
	for _, ev := range events {
		if ev != nil {
			h.emitPrepared(ev)
		}
	}
}

// EmitActivity fans out an explicit `activity` update derived from an ActivityView map.
func (h *WatchHub) EmitActivity(activityView map[string]any) {
	if h == nil || activityView == nil {
		return
	}
	ev := cloneMap(activityView)
	ev["type"] = WatchEventTypeActivity
	h.emitPrepared(ev)
}

func (h *WatchHub) emitPrepared(event map[string]any) {
	evCID := strField(event, "conversationId")
	var evBytes int
	evBytesComputed := false

	var overflowed []uint64
	var toWake []*observerEntry

	h.mu.Lock()
	if h.closed || len(h.observers) == 0 {
		h.mu.Unlock()
		return
	}
	for id, obs := range h.observers {
		if obs.conversationID != "" && evCID != obs.conversationID {
			continue
		}
		if !evBytesComputed {
			evBytes = watchEventJSONBytes(event)
			evBytesComputed = true
		}

		obs.mu.Lock()
		if obs.closed {
			obs.mu.Unlock()
			continue
		}
		if obs.count >= MaxWatchQueueItems || obs.queuedBytes+evBytes > MaxWatchQueueBytes {
			lastSeq := obs.lastDeliveredSeq
			obs.clearLocked()
			obs.terminalErr = errors.NewService("slow-observer", 503, "", map[string]any{
				"constraint":    "observation",
				"lastCommitSeq": lastSeq,
			})
			obs.closed = true
			overflowed = append(overflowed, id)
			toWake = append(toWake, obs)
		} else {
			obs.pushLocked(cloneMap(event), evBytes)
			toWake = append(toWake, obs)
		}
		obs.mu.Unlock()
	}
	for _, id := range overflowed {
		delete(h.observers, id)
	}
	h.mu.Unlock()

	for _, obs := range toWake {
		obs.notify.Broadcast()
	}
}

// Close closes the hub, clears all subscribers' pending buffers without setting a terminal error,
// and wakes all waiting streams so they terminate cleanly with io.EOF. Idempotent.
func (h *WatchHub) Close() {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.closed = true
	drained := make([]*observerEntry, 0, len(h.observers))
	for _, obs := range h.observers {
		drained = append(drained, obs)
	}
	clear(h.observers)
	h.mu.Unlock()

	for _, obs := range drained {
		obs.mu.Lock()
		obs.clearLocked()
		obs.terminalErr = nil
		obs.closed = true
		obs.mu.Unlock()
		obs.notify.Broadcast()
	}
}

func (h *WatchHub) unregister(id uint64) {
	if h == nil {
		return
	}
	h.mu.Lock()
	delete(h.observers, id)
	h.mu.Unlock()
}

// WatchStream is a single subscriber's bounded FIFO observation stream.
type WatchStream struct {
	id    uint64
	hub   *WatchHub
	entry *observerEntry
}

// Next blocks until the next event is available, a terminal slow-observer error is ready,
// the stream closes cleanly (io.EOF), or ctx is cancelled (ctx.Err()).
//
// On buffer overflow, Next returns (nil, *errors.ServiceError{Code: "slow-observer", Status: 503})
// once, and returns (nil, io.EOF) on subsequent calls.
func (s *WatchStream) Next(ctx context.Context) (map[string]any, error) {
	if s == nil || s.entry == nil {
		return nil, io.EOF
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	for {
		s.entry.mu.Lock()
		if item, ok := s.entry.popLocked(); ok {
			if seq, hasSeq := util.ParseSafeNonNegInt(item.event["commitSeq"]); hasSeq && seq > s.entry.lastDeliveredSeq {
				s.entry.lastDeliveredSeq = seq
			}
			s.entry.mu.Unlock()
			return item.event, nil
		}
		if s.entry.terminalErr != nil {
			err := s.entry.terminalErr
			s.entry.terminalErr = nil
			s.entry.mu.Unlock()
			return nil, err
		}
		if s.entry.closed {
			s.entry.mu.Unlock()
			return nil, io.EOF
		}
		waitCh := s.entry.notify.WaitChan()
		s.entry.mu.Unlock()

		select {
		case <-waitCh:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// Events returns a Go 1.24 iter.Seq2 range iterator yielding (event, nil) pairs until clean
// close (io.EOF stops iteration without yielding an error), terminal slow-observer error
// (yields (nil, err) then stops), or context cancellation (yields (nil, ctx.Err()) then stops).
func (s *WatchStream) Events(ctx context.Context) iter.Seq2[map[string]any, error] {
	return func(yield func(map[string]any, error) bool) {
		for {
			ev, err := s.Next(ctx)
			if stderrors.Is(err, io.EOF) {
				return
			}
			if err != nil {
				yield(nil, err)
				return
			}
			if !yield(ev, nil) {
				return
			}
		}
	}
}

// Close unregisters the stream from WatchHub, clears any buffered items, and wakes any
// blocked Next callers with io.EOF. Idempotent.
func (s *WatchStream) Close() error {
	if s == nil || s.entry == nil {
		return nil
	}
	s.hub.unregister(s.id)

	s.entry.mu.Lock()
	s.entry.clearLocked()
	s.entry.terminalErr = nil
	s.entry.closed = true
	s.entry.mu.Unlock()

	s.entry.notify.Broadcast()
	return nil
}

// DeriveCommitWatchEvents computes the ordered slice of committed WatchEvents for one
// CommitBatch and its pre/post WatchCommitSnapshots:
//
//	Phase 1 (earlyEvents):        turn_started, usage, tool, interaction, task_board
//	Phase 2 (terminalTurnEvents): turn_completed, turn_failed, turn_cancelled
//	Phase 3 (convStateEvents):    conversation_state, conversation_binding
func DeriveCommitWatchEvents(
	batch *storage.CommitBatch,
	prevState host.WatchCommitSnapshot,
	nextState host.WatchCommitSnapshot,
) []map[string]any {
	if batch == nil || len(batch.Changes) == 0 {
		return nil
	}

	commitSeq := batch.Seq
	var earlyEvents []map[string]any
	var terminalTurnEvents []map[string]any
	var convStateEvents []map[string]any

	usageEvents := nextState.UsageEvents
	if len(usageEvents) == 0 {
		usageEvents = host.DeriveUsageWatchEvents(batch, prevState, nextState)
	}
	usageEmitted := false
	emitUsageEarly := func() {
		if usageEmitted {
			return
		}
		usageEmitted = true
		for _, uev := range usageEvents {
			if cp := cloneMap(uev); cp != nil {
				earlyEvents = append(earlyEvents, cp)
			}
		}
	}

	var defaultBranchID string
	if nextState.Current != nil {
		defaultBranchID = nextState.Current.BranchID
	}

	for _, ch := range batch.Changes {
		val, isObj := ch.Value.(map[string]any)
		if !isObj || val == nil {
			continue
		}

		if cid, tid, ok := records.ParseTurnKey(ch.ID); ok {
			prevTurn := prevState.Turns[ch.ID]
			prevStatus := strField(prevTurn, "status")
			newStatus := strField(val, "status")
			if prevStatus == newStatus {
				continue
			}

			convID := cmp.Or(strField(val, "conversationId"), cid)
			turnID := cmp.Or(strField(val, "turnId"), tid)
			reqID := strField(val, "requestId")
			branchID := cmp.Or(strField(val, "branchId"), defaultBranchID)

			switch newStatus {
			case "running":
				earlyEvents = append(earlyEvents, map[string]any{
					"type":           WatchEventTypeTurnStarted,
					"commitSeq":      commitSeq,
					"conversationId": convID,
					"turnId":         turnID,
					"requestId":      reqID,
					"branchId":       branchID,
				})
			case "completed":
				ev := map[string]any{
					"type":           WatchEventTypeTurnCompleted,
					"commitSeq":      commitSeq,
					"conversationId": convID,
					"turnId":         turnID,
					"requestId":      reqID,
					"branchId":       branchID,
					"output":         util.DeepCloneJSON(val["output"]),
				}
				if okind := strField(val, "outputKind"); okind != "" {
					ev["outputKind"] = okind
				}
				if rref := strField(val, "responseRef"); rref != "" {
					ev["responseRef"] = rref
				}
				terminalTurnEvents = append(terminalTurnEvents, ev)
			case "failed":
				code := cmp.Or(strField(val, "code"), nestedStrField(val, "error", "code"), "internal-error")
				ev := map[string]any{
					"type":           WatchEventTypeTurnFailed,
					"commitSeq":      commitSeq,
					"conversationId": convID,
					"turnId":         turnID,
					"requestId":      reqID,
					"branchId":       branchID,
					"code":           code,
				}
				if errObj, ok := val["error"].(map[string]any); ok && errObj != nil {
					ev["error"] = util.DeepCloneJSON(errObj)
					if rawDetails, ok := errObj["details"].(map[string]any); ok && len(rawDetails) > 0 {
						if _, known := errors.ModelRetryable(code); known {
							if sanitized := errors.PublicDiagnostics(code, rawDetails); len(sanitized) > 0 {
								ev["details"] = sanitized
							}
						} else {
							ev["details"] = util.DeepCloneJSON(rawDetails)
						}
					}
				}
				terminalTurnEvents = append(terminalTurnEvents, ev)
			case "cancelled":
				terminalTurnEvents = append(terminalTurnEvents, map[string]any{
					"type":           WatchEventTypeTurnCancelled,
					"commitSeq":      commitSeq,
					"conversationId": convID,
					"turnId":         turnID,
					"requestId":      reqID,
					"branchId":       branchID,
				})
			}
			continue
		}

		if cid, ok := strings.CutPrefix(ch.ID, records.ConversationPrefix); ok && cid != "" {
			convID := cmp.Or(strField(val, "conversationId"), cid)
			prevConv := prevState.Conversations[convID]
			if prevConv == nil && convID != cid {
				prevConv = prevState.Conversations[cid]
			}

			stateChanged := prevConv == nil ||
				strField(prevConv, "lifecycle") != strField(val, "lifecycle") ||
				strField(prevConv, "pauseReason") != strField(val, "pauseReason") ||
				strField(prevConv, "pauseNote") != strField(val, "pauseNote") ||
				strField(prevConv, "activeTurnId") != strField(val, "activeTurnId")

			if stateChanged {
				lc := cmp.Or(strField(val, "lifecycle"), string(records.LifecycleIdle))
				phase := defaultConversationPhase(lc, false)
				if lc == string(records.LifecycleActive) {
					phase = string(records.PhaseBoundaryCommit)
				}
				var activeTurnID any
				if tid := strField(val, "activeTurnId"); tid != "" {
					activeTurnID = tid
				}
				ev := map[string]any{
					"type":           WatchEventTypeConversationState,
					"commitSeq":      commitSeq,
					"conversationId": convID,
					"lifecycle":      lc,
					"phase":          phase,
					"activeTurnId":   activeTurnID,
				}
				if pr := strField(val, "pauseReason"); pr != "" {
					ev["pauseReason"] = pr
				}
				if pn := strField(val, "pauseNote"); pn != "" {
					ev["pauseNote"] = pn
				}
				convStateEvents = append(convStateEvents, ev)
			}

			// Emit `conversation_binding` ONLY for already-existing conversations (never fresh creation).
			if prevConv != nil {
				prevModel, prevEffort, prevMaxOut := extractEffectiveBindingTriple(prevConv)
				nextModel, nextEffort, nextMaxOut := extractEffectiveBindingTriple(val)

				// Strict ASCII ascending order: "effort" < "maxOutputTokens" < "model".
				var changedFields []string
				if !equalStrPtr(prevEffort, nextEffort) {
					changedFields = append(changedFields, "effort")
				}
				if !equalUint64Ptr(prevMaxOut, nextMaxOut) {
					changedFields = append(changedFields, "maxOutputTokens")
				}
				if prevModel != nextModel {
					changedFields = append(changedFields, "model")
				}
				if len(changedFields) > 0 {
					bev := map[string]any{
						"type":           WatchEventTypeConversationBinding,
						"commitSeq":      commitSeq,
						"conversationId": convID,
						"model":          nextModel,
						"changedFields":  changedFields,
					}
					if nextEffort != nil {
						bev["effort"] = *nextEffort
					}
					if nextMaxOut != nil {
						bev["maxOutputTokens"] = *nextMaxOut
					}
					if reason := nextState.FallbackReasons[convID]; reason != "" {
						bev["fallbackReason"] = reason
					}
					convStateEvents = append(convStateEvents, bev)
				}
			}
			continue
		}

		if strings.HasPrefix(ch.ID, records.CallPrefix) {
			earlyEvents = append(earlyEvents, buildToolWatchEvent(ch.ID, val, commitSeq))
			continue
		}

		if strings.HasPrefix(ch.ID, records.AttemptPrefix) {
			emitUsageEarly()
			continue
		}

		if strings.HasPrefix(ch.ID, records.InteractionPrefix) {
			earlyEvents = append(earlyEvents, map[string]any{
				"type":           WatchEventTypeInteraction,
				"commitSeq":      commitSeq,
				"conversationId": strField(val, "conversationId"),
				"interaction":    util.DeepCloneJSON(val),
			})
			continue
		}

		if cid, ok := records.ParseTaskBoardKey(ch.ID); ok {
			earlyEvents = append(earlyEvents, map[string]any{
				"type":           WatchEventTypeTaskBoard,
				"commitSeq":      commitSeq,
				"conversationId": cmp.Or(strField(val, "conversationId"), cid),
				"rev":            util.DeepCloneJSON(val["rev"]),
				"activeHeadline": util.DeepCloneJSON(val["activeHeadline"]),
				"summary":        util.DeepCloneJSON(val["summary"]),
				"items":          util.DeepCloneJSON(val["items"]),
			})
			continue
		}
	}

	// Ensure pre-derived UsageEvents are still emitted in earlyEvents even if batch.Changes had no direct match.
	emitUsageEarly()

	total := len(earlyEvents) + len(terminalTurnEvents) + len(convStateEvents)
	if total == 0 {
		return nil
	}
	out := make([]map[string]any, 0, total)
	out = append(out, earlyEvents...)
	out = append(out, terminalTurnEvents...)
	out = append(out, convStateEvents...)
	return out
}

func buildToolWatchEvent(key string, val map[string]any, commitSeq uint64) map[string]any {
	callRef := cmp.Or(strField(val, "callRef"), strings.TrimPrefix(key, records.CallPrefix))
	dispatchStarted, _ := val["dispatchStarted"].(bool)

	ev := map[string]any{
		"type":            WatchEventTypeTool,
		"commitSeq":       commitSeq,
		"conversationId":  strField(val, "conversationId"),
		"turnId":          strField(val, "turnId"),
		"requestId":       strField(val, "requestId"),
		"callRef":         callRef,
		"name":            strField(val, "name"),
		"status":          strField(val, "status"),
		"dispatchStarted": dispatchStarted,
	}
	if callID := ExtractCallID(val); callID != "" {
		ev["callId"] = callID
	}
	if iid := strField(val, "interactionId"); iid != "" {
		ev["interactionId"] = iid
	}
	if errObj, ok := val["error"].(map[string]any); ok && errObj != nil {
		if code := strField(errObj, "code"); code != "" {
			ev["errorCode"] = code
		}
		ev["error"] = util.DeepCloneJSON(errObj)
	}
	if eu, ok := val["effectUncertain"].(bool); ok {
		ev["effectUncertain"] = eu
	}

	argMeta := InspectCallArgumentsMeta(val)
	if argMeta.HasArgumentsBytes {
		ev["argumentsBytes"] = argMeta.ArgumentsBytes
	}
	if !argMeta.ArgumentsOversized && argMeta.HasInlineRaw && len(argMeta.InlineRaw) <= MaxWatchToolRawArgumentsBytes {
		ev["rawArguments"] = argMeta.InlineRaw
	}
	if argMeta.ArgumentsOversized {
		ev["argumentsOversized"] = true
	}
	if sched := BuildToolScheduleView(val); sched != nil {
		ev["schedule"] = sched
	}
	return ev
}

// ==================== Transient Event Builders ====================

// NewDeltaEvent constructs a bounded transient `delta` WatchEvent (1-based sequence).
func NewDeltaEvent(
	conversationID string,
	turnID *string,
	requestRef string,
	attempt uint64,
	kind string,
	blockIndex int,
	text string,
	sequence uint64,
) map[string]any {
	var tidVal any
	if turnID != nil && *turnID != "" {
		tidVal = *turnID
	}
	return map[string]any{
		"type":           WatchEventTypeDelta,
		"conversationId": conversationID,
		"turnId":         tidVal,
		"requestRef":     requestRef,
		"attempt":        attempt,
		"kind":           kind,
		"blockIndex":     blockIndex,
		"text":           text,
		"sequence":       sequence,
	}
}

// NewToolProgressEvent constructs a bounded transient `tool_progress` WatchEvent with
// summary truncated to at most MaxToolProgressSummaryChars (512 Unicode scalar code points).
func NewToolProgressEvent(conversationID, turnID, callRef, name, summary string) map[string]any {
	return map[string]any{
		"type":           WatchEventTypeToolProgress,
		"conversationId": conversationID,
		"turnId":         turnID,
		"callRef":        callRef,
		"name":           name,
		"summary":        util.TruncateUTF8Codepoints(summary, MaxToolProgressSummaryChars),
	}
}

// NewAttemptRetryEvent constructs a transient `attempt_retry` WatchEvent (17th event family).
func NewAttemptRetryEvent(
	commitSeq uint64,
	conversationID string,
	turnID string,
	requestRef string,
	purpose string,
	model string,
	failedAttempt uint64,
	maxAttempts uint32,
	delayMS uint64,
	code string,
	hadDelta bool,
	rawDetails map[string]any,
) map[string]any {
	ev := map[string]any{
		"type":           WatchEventTypeAttemptRetry,
		"commitSeq":      commitSeq,
		"conversationId": conversationID,
		"requestRef":     requestRef,
		"purpose":        purpose,
		"model":          model,
		"failedAttempt":  failedAttempt,
		"nextAttempt":    failedAttempt + 1,
		"maxAttempts":    maxAttempts,
		"delayMs":        delayMS,
		"code":           code,
		"hadDelta":       purpose == "turn" && hadDelta,
	}
	if purpose == "turn" && turnID != "" {
		ev["turnId"] = turnID
	}
	if sanitized := errors.PublicDiagnostics(code, rawDetails); len(sanitized) > 0 {
		ev["details"] = sanitized
	}
	return ev
}

// NewCompactionStartedEvent constructs a transient `compaction_started` WatchEvent.
func NewCompactionStartedEvent(conversationID, trigger string, snapshotSeq uint64, focus string) map[string]any {
	ev := map[string]any{
		"type":           WatchEventTypeCompactionStarted,
		"conversationId": conversationID,
		"trigger":        trigger,
		"snapshotSeq":    snapshotSeq,
	}
	if focus != "" {
		ev["focus"] = focus
	}
	return ev
}

// NewSkillsChangedEvent constructs a transient `skills_changed` WatchEvent.
func NewSkillsChangedEvent(
	conversationID string,
	generation uint64,
	addedSkills, removedSkills, updatedSkills []string,
) map[string]any {
	if addedSkills == nil {
		addedSkills = []string{}
	}
	if removedSkills == nil {
		removedSkills = []string{}
	}
	if updatedSkills == nil {
		updatedSkills = []string{}
	}
	return map[string]any{
		"type":           WatchEventTypeSkillsChanged,
		"conversationId": conversationID,
		"generation":     generation,
		"addedSkills":    addedSkills,
		"removedSkills":  removedSkills,
		"updatedSkills":  updatedSkills,
	}
}

// ==================== Internal Helpers ====================

func watchEventJSONBytes(ev map[string]any) int {
	raw, err := util.MarshalNoEscape(ev)
	if err != nil {
		return 0
	}
	return len(raw)
}

func cloneMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	cp, _ := util.DeepCloneJSON(m).(map[string]any)
	return cp
}

func strField(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	s, _ := m[key].(string)
	return s
}

func nestedStrField(m map[string]any, outer, inner string) string {
	if m == nil {
		return ""
	}
	sub, ok := m[outer].(map[string]any)
	if !ok || sub == nil {
		return ""
	}
	s, _ := sub[inner].(string)
	return s
}

func extractEffectiveBindingTriple(conv map[string]any) (model string, effort *string, maxOutputTokens *uint64) {
	if conv == nil {
		return "", nil, nil
	}
	ab, ok := conv["activeBinding"].(map[string]any)
	if !ok || ab == nil {
		return "", nil, nil
	}
	model = strField(ab, "model")
	if eff := strField(ab, "effort"); eff != "" {
		v := eff
		effort = &v
	}
	if mo, ok := util.ParseSafeNonNegInt(ab["maxOutputTokens"]); ok && mo >= 1 {
		v := mo
		maxOutputTokens = &v
	}
	return model, effort, maxOutputTokens
}

func equalStrPtr(a, b *string) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}

func equalUint64Ptr(a, b *uint64) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}

func defaultConversationPhase(lifecycle string, driverActive bool) string {
	switch lifecycle {
	case string(records.LifecycleClosed):
		return string(records.PhaseClosed)
	case string(records.LifecyclePaused):
		return string(records.PhasePaused)
	case string(records.LifecycleActive):
		return string(records.PhaseSampling)
	default:
		if driverActive {
			return string(records.PhaseSampling)
		}
		return string(records.PhaseIdle)
	}
}
