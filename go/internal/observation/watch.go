// Package observation provides Solaris Go SDK's Layer 5.0 read-only observation
// and bounded event-stream surface: WatchHub/WatchStream (18 event families / 19
// type discriminants, dynamic growable bounded ring queue with 503 slow-observer,
// lock-free 19-bit activeTypeMask fast-path, and opt-in lossless per-conversation
// causal-barrier delta coalescing), synchronous Activity/Session/Inspector/Summary
// views, read-time 15-code turn retryability projection, and zero-pread indexed
// branch/turn/message/tool-fact/artifact/usage queries shared by live Session and
// lock-free SessionInspector.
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

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/scheduler"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const (
	// DefaultWatchQueueItems is the default per-subscriber WatchStream queue item cap.
	DefaultWatchQueueItems = 128

	// MinWatchQueueItems is the minimum configurable per-subscriber WatchStream queue item cap.
	MinWatchQueueItems = 1

	// MaxConfiguredWatchQueueItems is the maximum configurable per-subscriber WatchStream queue item cap.
	MaxConfiguredWatchQueueItems = 16_384

	// DefaultWatchQueueBytes is the default per-subscriber WatchStream UTF-8 JSON byte cap (1 MiB).
	DefaultWatchQueueBytes = 1_048_576

	// MinWatchQueueBytes is the minimum configurable per-subscriber WatchStream queue byte cap (1 KiB).
	MinWatchQueueBytes = 1_024

	// MaxConfiguredWatchQueueBytes is the maximum configurable per-subscriber WatchStream queue byte cap (64 MiB).
	MaxConfiguredWatchQueueBytes = 67_108_864

	// MaxWatchQueueItems is the default per-subscriber ring queue item cap (preserved for 1.x compatibility).
	MaxWatchQueueItems = DefaultWatchQueueItems

	// MaxWatchQueueBytes is the default per-subscriber ring queue UTF-8 JSON byte cap (1 MiB; preserved for 1.x compatibility).
	MaxWatchQueueBytes = DefaultWatchQueueBytes

	// MaxWatchToolRawArgumentsBytes is the maximum UTF-8 byte length of inline non-marker
	// rawArguments attached to a committed WatchEvent(type: "tool").
	MaxWatchToolRawArgumentsBytes = 4_096

	// MaxToolProgressSummaryChars is the maximum Unicode scalar length of tool_progress.summary.
	MaxToolProgressSummaryChars = 512

	watchEventTypeCount = 19
	allWatchTypesMask   = uint32((1 << watchEventTypeCount) - 1)
	initialWatchRingCap = 16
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

// WatchServerOptions configures process-wide default WatchStream buffering and coalescing
// parameters on AgentServerOptions.Watch.
type WatchServerOptions struct {
	MaxQueueItems  *int  `json:"maxQueueItems,omitempty"`
	MaxQueueBytes  *int  `json:"maxQueueBytes,omitempty"`
	CoalesceDeltas *bool `json:"coalesceDeltas,omitempty"`
}

// WatchOptions configures Session.Watch and ConversationHandle.Watch.
type WatchOptions struct {
	// ConversationID optionally filters WatchEvents to a single conversation.
	// Empty string subscribes to all conversations in the session.
	ConversationID string   `json:"conversationId,omitempty"`
	IncludeTypes   []string `json:"includeTypes,omitempty"`
	ExcludeTypes   []string `json:"excludeTypes,omitempty"`
	MaxQueueItems  *int     `json:"maxQueueItems,omitempty"`
	MaxQueueBytes  *int     `json:"maxQueueBytes,omitempty"`
	CoalesceDeltas *bool    `json:"coalesceDeltas,omitempty"`
}

// ResolvedWatchDefaults holds validated process-wide WatchStream transport defaults
// inherited by all Sessions opened or created on an AgentServer.
type ResolvedWatchDefaults struct {
	MaxQueueItems  int
	MaxQueueBytes  int
	CoalesceDeltas bool
}

// DefaultWatchDefaults returns the SDK default WatchStream transport parameters.
func DefaultWatchDefaults() ResolvedWatchDefaults {
	return ResolvedWatchDefaults{
		MaxQueueItems:  DefaultWatchQueueItems,
		MaxQueueBytes:  DefaultWatchQueueBytes,
		CoalesceDeltas: false,
	}
}

// NormalizeWatchDefaults fills unset zero fields in d with SDK defaults.
func NormalizeWatchDefaults(d ResolvedWatchDefaults) ResolvedWatchDefaults {
	if d.MaxQueueItems <= 0 {
		d.MaxQueueItems = DefaultWatchQueueItems
	}
	if d.MaxQueueBytes <= 0 {
		d.MaxQueueBytes = DefaultWatchQueueBytes
	}
	return d
}

// ValidateAndResolveWatchServerOptions validates AgentServerOptions.Watch synchronously
// before touching disk, acquiring locks, connecting MCP, or binding SkillLoader.
// Returns `400 invalid-server-config` when bounds are violated.
func ValidateAndResolveWatchServerOptions(opts *WatchServerOptions) (ResolvedWatchDefaults, error) {
	res := DefaultWatchDefaults()
	if opts == nil {
		return res, nil
	}
	if opts.MaxQueueItems != nil {
		v := *opts.MaxQueueItems
		if v < MinWatchQueueItems || v > MaxConfiguredWatchQueueItems {
			return ResolvedWatchDefaults{}, errors.NewService("invalid-server-config", 400, "", map[string]any{
				"field": "watch.maxQueueItems",
				"min":   MinWatchQueueItems,
				"max":   MaxConfiguredWatchQueueItems,
			})
		}
		res.MaxQueueItems = v
	}
	if opts.MaxQueueBytes != nil {
		v := *opts.MaxQueueBytes
		if v < MinWatchQueueBytes || v > MaxConfiguredWatchQueueBytes {
			return ResolvedWatchDefaults{}, errors.NewService("invalid-server-config", 400, "", map[string]any{
				"field": "watch.maxQueueBytes",
				"min":   MinWatchQueueBytes,
				"max":   MaxConfiguredWatchQueueBytes,
			})
		}
		res.MaxQueueBytes = v
	}
	if opts.CoalesceDeltas != nil {
		res.CoalesceDeltas = *opts.CoalesceDeltas
	}
	return res, nil
}

// ResolvedWatchSubscriptionConfig holds validated per-subscription WatchStream parameters.
type ResolvedWatchSubscriptionConfig struct {
	ConversationID string
	TypeMask       uint32
	MaxQueueItems  int
	MaxQueueBytes  int
	CoalesceDeltas bool
}

// AllowsType reports whether eventType passes this subscription's 19-bit filter mask.
func (c ResolvedWatchSubscriptionConfig) AllowsType(eventType string) bool {
	bit := watchEventTypeMask(eventType)
	return bit != 0 && (c.TypeMask&bit) != 0
}

// ValidateAndResolveWatchOptions validates per-subscription WatchOptions and merges them
// over server defaults using precedence `subscriptionOverride ?? serverDefault ?? sdkDefault`.
// Returns `400 invalid-input` on out-of-range limits or invalid event-type filters.
func ValidateAndResolveWatchOptions(
	opts WatchOptions,
	defaults ResolvedWatchDefaults,
) (ResolvedWatchSubscriptionConfig, error) {
	defs := NormalizeWatchDefaults(defaults)
	cfg := ResolvedWatchSubscriptionConfig{
		ConversationID: opts.ConversationID,
		TypeMask:       allWatchTypesMask,
		MaxQueueItems:  defs.MaxQueueItems,
		MaxQueueBytes:  defs.MaxQueueBytes,
		CoalesceDeltas: defs.CoalesceDeltas,
	}

	if opts.MaxQueueItems != nil {
		v := *opts.MaxQueueItems
		if v < MinWatchQueueItems || v > MaxConfiguredWatchQueueItems {
			return ResolvedWatchSubscriptionConfig{}, errors.NewService("invalid-input", 400, "", map[string]any{
				"field": "maxQueueItems",
				"min":   MinWatchQueueItems,
				"max":   MaxConfiguredWatchQueueItems,
			})
		}
		cfg.MaxQueueItems = v
	}
	if opts.MaxQueueBytes != nil {
		v := *opts.MaxQueueBytes
		if v < MinWatchQueueBytes || v > MaxConfiguredWatchQueueBytes {
			return ResolvedWatchSubscriptionConfig{}, errors.NewService("invalid-input", 400, "", map[string]any{
				"field": "maxQueueBytes",
				"min":   MinWatchQueueBytes,
				"max":   MaxConfiguredWatchQueueBytes,
			})
		}
		cfg.MaxQueueBytes = v
	}
	if opts.CoalesceDeltas != nil {
		cfg.CoalesceDeltas = *opts.CoalesceDeltas
	}

	if opts.IncludeTypes != nil && opts.ExcludeTypes != nil {
		return ResolvedWatchSubscriptionConfig{}, errors.NewService("invalid-input", 400, "", map[string]any{
			"field":  "includeTypes",
			"reason": "mutually-exclusive-with-excludeTypes",
		})
	}
	if opts.IncludeTypes != nil {
		if len(opts.IncludeTypes) == 0 {
			return ResolvedWatchSubscriptionConfig{}, errors.NewService("invalid-input", 400, "", map[string]any{
				"field":  "includeTypes",
				"reason": "empty",
			})
		}
		var mask uint32
		for _, raw := range opts.IncludeTypes {
			bit := watchEventTypeMask(raw)
			if bit == 0 {
				return ResolvedWatchSubscriptionConfig{}, errors.NewService("invalid-input", 400, "", map[string]any{
					"field":     "includeTypes",
					"eventType": raw,
				})
			}
			mask |= bit
		}
		cfg.TypeMask = mask
	} else if opts.ExcludeTypes != nil {
		var excluded uint32
		for _, raw := range opts.ExcludeTypes {
			bit := watchEventTypeMask(raw)
			if bit == 0 {
				return ResolvedWatchSubscriptionConfig{}, errors.NewService("invalid-input", 400, "", map[string]any{
					"field":     "excludeTypes",
					"eventType": raw,
				})
			}
			excluded |= bit
		}
		mask := allWatchTypesMask &^ excluded
		if mask == 0 {
			return ResolvedWatchSubscriptionConfig{}, errors.NewService("invalid-input", 400, "", map[string]any{
				"field":  "excludeTypes",
				"reason": "excludes-all-types",
			})
		}
		cfg.TypeMask = mask
	}

	return cfg, nil
}

func watchEventTypeBitIndex(eventType string) int {
	switch eventType {
	case WatchEventTypeSnapshot:
		return 0
	case WatchEventTypeActivity:
		return 1
	case WatchEventTypeDelta:
		return 2
	case WatchEventTypeTurnStarted:
		return 3
	case WatchEventTypeTurnCompleted:
		return 4
	case WatchEventTypeTurnFailed:
		return 5
	case WatchEventTypeTurnCancelled:
		return 6
	case WatchEventTypeConversationState:
		return 7
	case WatchEventTypeConversationBinding:
		return 8
	case WatchEventTypeTool:
		return 9
	case WatchEventTypeUsage:
		return 10
	case WatchEventTypeAttemptRetry:
		return 11
	case WatchEventTypeToolProgress:
		return 12
	case WatchEventTypeInteraction:
		return 13
	case WatchEventTypeTaskBoard:
		return 14
	case WatchEventTypeCompactionStarted:
		return 15
	case WatchEventTypeCompactionSettled:
		return 16
	case WatchEventTypeToolsChanged:
		return 17
	case WatchEventTypeSkillsChanged:
		return 18
	default:
		return -1
	}
}

func watchEventTypeMask(eventType string) uint32 {
	idx := watchEventTypeBitIndex(eventType)
	if idx < 0 {
		return 0
	}
	return uint32(1) << idx
}

// Compile-time check that *WatchHub implements host.WatchEventSink.
var _ host.WatchEventSink = (*WatchHub)(nil)

const (
	turnIDAbsent uint8 = 0
	turnIDNil    uint8 = 1
	turnIDString uint8 = 2
)

type deltaCoalesceKey struct {
	conversationID string
	turnIDKind     uint8
	turnID         string
	requestRef     string
	attempt        uint64
	kind           string
	blockIndex     uint64
}

type queuedWatchItem struct {
	event         map[string]any
	bytes         int
	coalesceable  bool
	key           deltaCoalesceKey
	chunks        []string
	deltaSeq      uint64
	deltaSeqBytes int
	hasDeltaSeq   bool
}

type observerEntry struct {
	conversationID string
	typeMask       uint32
	maxQueueItems  int
	maxQueueBytes  int
	coalesceDeltas bool

	mu                 sync.Mutex
	ring               []queuedWatchItem
	head               int
	count              int
	headSeq            uint64
	pendingDeltaByConv map[string]uint64
	queuedBytes        int
	lastDeliveredSeq   uint64
	terminalErr        error
	closed             bool

	notify *scheduler.Broadcaster
}

func newObserverEntry(cfg ResolvedWatchSubscriptionConfig, closed bool) *observerEntry {
	var ring []queuedWatchItem
	var pending map[string]uint64
	if !closed {
		initCap := min(cfg.MaxQueueItems, initialWatchRingCap)
		if initCap > 0 {
			ring = make([]queuedWatchItem, initCap)
		}
		if cfg.CoalesceDeltas {
			pending = make(map[string]uint64)
		}
	}
	return &observerEntry{
		conversationID:     cfg.ConversationID,
		typeMask:           cfg.TypeMask,
		maxQueueItems:      cfg.MaxQueueItems,
		maxQueueBytes:      cfg.MaxQueueBytes,
		coalesceDeltas:     cfg.CoalesceDeltas,
		ring:               ring,
		pendingDeltaByConv: pending,
		lastDeliveredSeq:   0,
		closed:             closed,
		notify:             scheduler.NewBroadcaster(),
	}
}

func (o *observerEntry) growLocked() {
	oldCap := len(o.ring)
	newCap := min(max(oldCap*2, initialWatchRingCap), o.maxQueueItems)
	if newCap <= oldCap {
		newCap = o.maxQueueItems
	}
	next := make([]queuedWatchItem, newCap)
	if o.count > 0 && oldCap > 0 {
		first := min(o.count, oldCap-o.head)
		copy(next[:first], o.ring[o.head:o.head+first])
		if o.count > first {
			copy(next[first:o.count], o.ring[:o.count-first])
		}
	}
	clear(o.ring)
	o.ring = next
	o.head = 0
}

func (o *observerEntry) pushItemLocked(item queuedWatchItem) uint64 {
	if o.count == len(o.ring) {
		o.growLocked()
	}
	slotSeq := o.headSeq + uint64(o.count)
	tail := (o.head + o.count) % len(o.ring)
	o.ring[tail] = item
	o.count++
	o.queuedBytes += item.bytes
	return slotSeq
}

func (o *observerEntry) popLocked() (queuedWatchItem, bool) {
	if o.count == 0 {
		return queuedWatchItem{}, false
	}
	poppedSeq := o.headSeq
	item := o.ring[o.head]
	o.ring[o.head] = queuedWatchItem{}
	o.head = (o.head + 1) % len(o.ring)
	o.headSeq++
	o.count--
	o.queuedBytes = max(0, o.queuedBytes-item.bytes)

	// Once popped/delivered, clear its barrier so delivered events are never mutated.
	if item.coalesceable && o.pendingDeltaByConv != nil {
		if curSeq, ok := o.pendingDeltaByConv[item.key.conversationID]; ok && curSeq == poppedSeq {
			delete(o.pendingDeltaByConv, item.key.conversationID)
		}
	}
	if len(item.chunks) > 0 {
		item.event["text"] = strings.Join(item.chunks, "")
		item.chunks = nil
	}
	return item, true
}

func (o *observerEntry) clearLocked() {
	clear(o.ring)
	o.head = 0
	o.count = 0
	o.queuedBytes = 0
	if o.pendingDeltaByConv != nil {
		clear(o.pendingDeltaByConv)
	}
}

// WatchHub fans out committed and transient WatchEvents to independent bounded
// per-subscriber WatchStreams while strictly maintaining lock order:
//
//	SessionCore.mu -> WatchHub.mu -> ObserverEntry.mu -> Broadcaster.mu
//
// WatchHub maintains a lock-free 19-bit activeTypeMask backed by per-type observer
// reference counts under WatchHub.mu, and NEVER calls back into SessionCore while
// holding WatchHub.mu.
type WatchHub struct {
	nextID         atomic.Uint64
	activeTypeMask atomic.Uint32

	mu            sync.Mutex
	closed        bool
	observers     map[uint64]*observerEntry
	typeRefCounts [watchEventTypeCount]uint32
}

// NewWatchHub creates a ready WatchHub implementing host.WatchEventSink.
func NewWatchHub() *WatchHub {
	return &WatchHub{
		observers: make(map[uint64]*observerEntry),
	}
}

// HasSubscribers reports lock-free whether at least one active WatchStream is attached.
func (h *WatchHub) HasSubscribers() bool {
	return h != nil && h.activeTypeMask.Load() != 0
}

// HasSubscribersFor reports lock-free whether at least one active WatchStream accepts eventType.
func (h *WatchHub) HasSubscribersFor(eventType string) bool {
	if h == nil {
		return false
	}
	bit := watchEventTypeMask(eventType)
	return bit != 0 && (h.activeTypeMask.Load()&bit) != 0
}

func (h *WatchHub) addObserverMaskLocked(mask uint32) {
	var active uint32
	for i := range watchEventTypeCount {
		bit := uint32(1) << i
		if (mask & bit) != 0 {
			h.typeRefCounts[i]++
		}
		if h.typeRefCounts[i] > 0 {
			active |= bit
		}
	}
	h.activeTypeMask.Store(active)
}

func (h *WatchHub) removeObserverMaskLocked(mask uint32) {
	var active uint32
	for i := range watchEventTypeCount {
		bit := uint32(1) << i
		if (mask&bit) != 0 && h.typeRefCounts[i] > 0 {
			h.typeRefCounts[i]--
		}
		if h.typeRefCounts[i] > 0 {
			active |= bit
		}
	}
	h.activeTypeMask.Store(active)
}

// Subscribe creates an unfiltered default-bounded WatchStream preloaded with initialSnapshot
// as its first frame. lastDeliveredSeq initializes to 0 and advances only when Next() delivers
// an event carrying commitSeq.
func (h *WatchHub) Subscribe(initialSnapshot map[string]any, initialCommitSeq uint64) *WatchStream {
	return h.SubscribeConversation("", initialSnapshot, initialCommitSeq)
}

// SubscribeConversation creates a default-bounded WatchStream optionally filtered to
// conversationID (empty string receives all session events), preloaded with initialSnapshot.
func (h *WatchHub) SubscribeConversation(
	conversationID string,
	initialSnapshot map[string]any,
	initialCommitSeq uint64,
) *WatchStream {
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
	return h.SubscribeWithConfig(ResolvedWatchSubscriptionConfig{
		ConversationID: conversationID,
		TypeMask:       allWatchTypesMask,
		MaxQueueItems:  DefaultWatchQueueItems,
		MaxQueueBytes:  DefaultWatchQueueBytes,
		CoalesceDeltas: false,
	}, snap)
}

// SubscribeWithConfig creates a WatchStream with validated per-subscription filter, queue
// bounds, and coalescing settings. When cfg allows WatchEventTypeSnapshot and initialSnapshot
// is non-nil, frame 0 is enqueued unconditionally even if its JSON byte size exceeds
// cfg.MaxQueueBytes. lastDeliveredSeq always starts at 0.
func (h *WatchHub) SubscribeWithConfig(
	cfg ResolvedWatchSubscriptionConfig,
	initialSnapshot map[string]any,
) *WatchStream {
	if cfg.TypeMask == 0 {
		cfg.TypeMask = allWatchTypesMask
	}
	if cfg.MaxQueueItems <= 0 {
		cfg.MaxQueueItems = DefaultWatchQueueItems
	}
	if cfg.MaxQueueBytes <= 0 {
		cfg.MaxQueueBytes = DefaultWatchQueueBytes
	}

	id := h.nextID.Add(1)

	var (
		snap      map[string]any
		snapBytes int
		hasSnap   bool
	)
	if cfg.AllowsType(WatchEventTypeSnapshot) && initialSnapshot != nil {
		snap = cloneMap(initialSnapshot)
		if snap == nil {
			snap = make(map[string]any, 1)
		}
		if strField(snap, "type") == "" {
			snap["type"] = WatchEventTypeSnapshot
		}
		snapBytes = watchEventJSONBytes(snap)
		hasSnap = true
	}

	h.mu.Lock()
	isClosed := h.closed
	entry := newObserverEntry(cfg, isClosed)
	if !isClosed {
		if hasSnap {
			entry.pushItemLocked(queuedWatchItem{
				event: snap,
				bytes: snapBytes,
			})
		}
		h.observers[id] = entry
		h.addObserverMaskLocked(entry.typeMask)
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
	if h == nil || batch == nil || !h.HasSubscribers() {
		return
	}
	events := DeriveCommitWatchEvents(batch, prevState, nextState)
	h.EmitMany(events)
}

// EmitTransient fans out one bounded transient WatchEvent (`delta`, `attempt_retry`,
// `tool_progress`, `compaction_started`, `compaction_settled`, `tools_changed`,
// `skills_changed`, or explicit `activity`). Skips cloning and locking when zero
// observers subscribe to event["type"].
func (h *WatchHub) EmitTransient(event map[string]any) {
	if h == nil || event == nil {
		return
	}
	evType := strField(event, "type")
	if !h.HasSubscribersFor(evType) {
		return
	}
	normalized := cloneMap(event)
	if normalized == nil {
		return
	}
	if evType == WatchEventTypeToolProgress {
		if summary, ok := normalized["summary"].(string); ok {
			normalized["summary"] = util.TruncateUTF8Codepoints(summary, MaxToolProgressSummaryChars)
		}
	}
	h.emitPrepared(normalized)
}

// EmitMany fans out events sequentially preserving exact slice order.
func (h *WatchHub) EmitMany(events []map[string]any) {
	if h == nil || len(events) == 0 || !h.HasSubscribers() {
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
	if h == nil || activityView == nil || !h.HasSubscribersFor(WatchEventTypeActivity) {
		return
	}
	ev := cloneMap(activityView)
	ev["type"] = WatchEventTypeActivity
	h.emitPrepared(ev)
}

func (h *WatchHub) emitPrepared(event map[string]any) {
	evType := strField(event, "type")
	evBit := watchEventTypeMask(evType)
	if evBit == 0 || (h.activeTypeMask.Load()&evBit) == 0 {
		return
	}
	evCID := strField(event, "conversationId")

	var (
		isDeltaCoalesceable bool
		dKey                deltaCoalesceKey
		dText               string
		dSeq                uint64
		dSeqBytes           int
		dHasSeq             bool
		dTextInnerBytes     int
		dTextInnerComputed  bool
	)
	if evType == WatchEventTypeDelta {
		dKey, dText, dSeq, dSeqBytes, dHasSeq, isDeltaCoalesceable = parseCoalesceableDelta(event)
	}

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
		if (obs.typeMask & evBit) == 0 {
			continue
		}
		if obs.conversationID != "" && evCID != obs.conversationID {
			continue
		}

		obs.mu.Lock()
		if obs.closed {
			obs.mu.Unlock()
			continue
		}

		coalesced := false
		overflowedNow := false

		// Check lossless causal-barrier delta coalescing BEFORE obs.count >= obs.maxQueueItems.
		if obs.coalesceDeltas && isDeltaCoalesceable && obs.pendingDeltaByConv != nil {
			if slotSeq, ok := obs.pendingDeltaByConv[dKey.conversationID]; ok &&
				slotSeq >= obs.headSeq &&
				slotSeq-obs.headSeq < uint64(obs.count) {
				offset := int(slotSeq - obs.headSeq)
				ringIdx := (obs.head + offset) % len(obs.ring)
				existing := &obs.ring[ringIdx]
				if existing.coalesceable && existing.key == dKey && existing.hasDeltaSeq == dHasSeq {
					if !dTextInnerComputed {
						dTextInnerBytes = watchJSONStringInnerBytes(dText)
						dTextInnerComputed = true
					}
					seqDelta := 0
					var targetSeq uint64
					var newSeqBytes int
					if dHasSeq {
						targetSeq = max(existing.deltaSeq, dSeq)
						if targetSeq > existing.deltaSeq {
							newSeqBytes = decimalDigits(targetSeq)
							seqDelta = newSeqBytes - existing.deltaSeqBytes
						}
					}
					addedBytes := dTextInnerBytes + seqDelta
					// Check byte budget strictly BEFORE mutating the queued item.
					if obs.queuedBytes+addedBytes > obs.maxQueueBytes {
						overflowedNow = true
					} else {
						if len(existing.chunks) == 0 {
							prevText, _ := existing.event["text"].(string)
							existing.chunks = []string{prevText, dText}
						} else {
							existing.chunks = append(existing.chunks, dText)
						}
						if dHasSeq && targetSeq > existing.deltaSeq {
							existing.deltaSeq = targetSeq
							existing.deltaSeqBytes = newSeqBytes
							existing.event["sequence"] = targetSeq
						}
						existing.bytes += addedBytes
						obs.queuedBytes += addedBytes
						coalesced = true
					}
				}
			}
		}

		if !coalesced && !overflowedNow {
			if !evBytesComputed {
				evBytes = watchEventJSONBytes(event)
				evBytesComputed = true
			}
			if obs.count >= obs.maxQueueItems || obs.queuedBytes+evBytes > obs.maxQueueBytes {
				overflowedNow = true
			} else {
				item := queuedWatchItem{
					event: cloneMap(event),
					bytes: evBytes,
				}
				if obs.coalesceDeltas && isDeltaCoalesceable {
					item.coalesceable = true
					item.key = dKey
					item.deltaSeq = dSeq
					item.deltaSeqBytes = dSeqBytes
					item.hasDeltaSeq = dHasSeq
				}
				slotSeq := obs.pushItemLocked(item)
				if obs.pendingDeltaByConv != nil {
					if obs.coalesceDeltas && isDeltaCoalesceable {
						obs.pendingDeltaByConv[dKey.conversationID] = slotSeq
					} else if evCID == "" {
						clear(obs.pendingDeltaByConv)
					} else {
						delete(obs.pendingDeltaByConv, evCID)
					}
				}
				toWake = append(toWake, obs)
			}
		}

		if overflowedNow {
			lastSeq := obs.lastDeliveredSeq
			obs.clearLocked()
			obs.terminalErr = errors.NewService("slow-observer", 503, "", map[string]any{
				"constraint":    "observation",
				"lastCommitSeq": lastSeq,
			})
			obs.closed = true
			overflowed = append(overflowed, id)
			toWake = append(toWake, obs)
		}
		obs.mu.Unlock()
	}
	for _, id := range overflowed {
		if obs, exists := h.observers[id]; exists {
			delete(h.observers, id)
			h.removeObserverMaskLocked(obs.typeMask)
		}
	}
	h.mu.Unlock()

	for _, obs := range toWake {
		obs.notify.Broadcast()
	}
}

// Close closes the hub, clears all subscribers' pending buffers without setting a terminal error,
// zeroes activeTypeMask, and wakes all waiting streams so they terminate cleanly with io.EOF.
// Idempotent.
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
	clear(h.typeRefCounts[:])
	h.activeTypeMask.Store(0)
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
	if obs, exists := h.observers[id]; exists {
		delete(h.observers, id)
		h.removeObserverMaskLocked(obs.typeMask)
	}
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

func watchJSONStringInnerBytes(s string) int {
	raw, err := util.MarshalNoEscape(s)
	if err != nil || len(raw) < 2 {
		return len(s)
	}
	return len(raw) - 2
}

func watchJSONValueBytes(v any) int {
	raw, err := util.MarshalNoEscape(v)
	if err != nil {
		return 0
	}
	return len(raw)
}

func watchSeqJSONBytes(raw any, parsed uint64) int {
	switch raw.(type) {
	case uint64, uint, uint32, uint16, uint8, int, int64, int32, int16, int8:
		return decimalDigits(parsed)
	default:
		return watchJSONValueBytes(raw)
	}
}

func decimalDigits(n uint64) int {
	if n == 0 {
		return 1
	}
	digits := 0
	for n > 0 {
		digits++
		n /= 10
	}
	return digits
}

// parseCoalesceableDelta validates the exact lossless delta coalescing preconditions:
//   - type == "delta", no `commitSeq` key present (even explicit nil is rejected)
//   - non-empty string conversationId and requestRef
//   - strict 3-state turnId (absent vs explicit nil vs string; rejects non-string types)
//   - integer attempt >= 1, kind ∈ {"text", "reasoning"}, integer blockIndex >= 0
//   - string text
//   - sequence absent or non-negative safe integer (with exact serialized JSON byte width)
func parseCoalesceableDelta(event map[string]any) (
	key deltaCoalesceKey,
	text string,
	seq uint64,
	seqBytes int,
	hasSeq bool,
	ok bool,
) {
	if _, exists := event["commitSeq"]; exists {
		return deltaCoalesceKey{}, "", 0, 0, false, false
	}
	cid, okCID := event["conversationId"].(string)
	if !okCID || cid == "" {
		return deltaCoalesceKey{}, "", 0, 0, false, false
	}
	reqRef, okReq := event["requestRef"].(string)
	if !okReq || reqRef == "" {
		return deltaCoalesceKey{}, "", 0, 0, false, false
	}
	var (
		turnIDKind uint8
		turnID     string
	)
	if rawTID, exists := event["turnId"]; exists {
		if rawTID == nil {
			turnIDKind = turnIDNil
		} else {
			s, okStr := rawTID.(string)
			if !okStr {
				return deltaCoalesceKey{}, "", 0, 0, false, false
			}
			turnIDKind = turnIDString
			turnID = s
		}
	}
	attempt, okAtt := util.ParseSafeNonNegInt(event["attempt"])
	if !okAtt || attempt < 1 {
		return deltaCoalesceKey{}, "", 0, 0, false, false
	}
	kind, okKind := event["kind"].(string)
	if !okKind || (kind != "text" && kind != "reasoning") {
		return deltaCoalesceKey{}, "", 0, 0, false, false
	}
	blockIdx, okBlk := util.ParseSafeNonNegInt(event["blockIndex"])
	if !okBlk {
		return deltaCoalesceKey{}, "", 0, 0, false, false
	}
	textVal, okText := event["text"].(string)
	if !okText {
		return deltaCoalesceKey{}, "", 0, 0, false, false
	}
	if rs, exists := event["sequence"]; exists {
		s, okSeq := util.ParseSafeNonNegInt(rs)
		if !okSeq {
			return deltaCoalesceKey{}, "", 0, 0, false, false
		}
		seq = s
		seqBytes = watchSeqJSONBytes(rs, s)
		hasSeq = true
	}
	return deltaCoalesceKey{
		conversationID: cid,
		turnIDKind:     turnIDKind,
		turnID:         turnID,
		requestRef:     reqRef,
		attempt:        attempt,
		kind:           kind,
		blockIndex:     blockIdx,
	}, textVal, seq, seqBytes, hasSeq, true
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
