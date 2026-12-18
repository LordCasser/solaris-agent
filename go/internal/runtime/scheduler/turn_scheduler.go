// Package scheduler provides Solaris Go SDK's L4.0 five-lane async tool scheduler,
// per-turn adaptive coalescing coordinator, and bounded background task manager.
//
// Layer 4.0 leaf: depends ONLY on stdlib, github.com/google/uuid, L0 (errors, util),
// and L1 (definitions, records). Zero dependencies on storage, surface, llm, or sibling runtime packages.
package scheduler

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
)

// Broadcaster implements a context-friendly close-and-replace broadcast channel.
// Callers obtain WaitChan() BEFORE inspecting state so no wakeup edge can be lost,
// and every wait can select directly on both <-WaitChan() and <-ctx.Done().
type Broadcaster struct {
	mu sync.Mutex
	ch chan struct{}
}

// NewBroadcaster creates a ready Broadcaster.
func NewBroadcaster() *Broadcaster {
	return &Broadcaster{ch: make(chan struct{})}
}

// WaitChan returns the current broadcast channel, closed on the next Broadcast call.
func (b *Broadcaster) WaitChan() <-chan struct{} {
	b.mu.Lock()
	ch := b.ch
	b.mu.Unlock()
	return ch
}

// Broadcast wakes all current waiters by closing the active channel and installing a fresh one.
func (b *Broadcaster) Broadcast() {
	b.mu.Lock()
	old := b.ch
	b.ch = make(chan struct{})
	b.mu.Unlock()
	close(old)
}

// Lane identifies one of the 5 concurrency lanes in ToolScheduler.
type Lane string

const (
	// LaneBuiltin is Lane 1 (ImmediateControl): zero-slot built-in control calls
	// (e.g. task_board, search_tools, background_task status/list/cancel/detach)
	// that never consume ConcurrentPool slots.
	LaneBuiltin Lane = "builtin"
	// LaneSuspend is Lane 2 (SuspendWait): zero-slot blocking wait calls
	// (e.g. ask_user, background_task wait, conversation_observe wait) that never
	// consume ConcurrentPool slots and bypass pool/serial barriers.
	LaneSuspend Lane = "suspend"
	// LaneRead is Lane 3 (ConcurrentPool): concurrent tool calls bounded by maxConcurrentTools.
	LaneRead Lane = "read"
	// LaneWrite serializes calls sharing the same ResourceKey (or the default write key
	// when empty) while consuming 1 ConcurrentPool slot and honoring exclusive barriers.
	LaneWrite Lane = "write"
	// LaneExclusive is Lane 4/5 (ExclusiveSerial / ExclusiveTerminal): drains earlier
	// pool/write/serial work before executing exclusively and holds later work until finished.
	LaneExclusive Lane = "exclusive"
	// LaneUnclassified is the conservative serial fallback with exclusive drain semantics.
	LaneUnclassified Lane = "unclassified"
)

// IsZeroSlot reports whether calls on this lane bypass ConcurrentPool slot limits.
func (l Lane) IsZeroSlot() bool {
	return l == LaneBuiltin || l == LaneSuspend
}

// IsExclusive reports whether calls on this lane drain surrounding work and run exclusively.
func (l Lane) IsExclusive() bool {
	return l == LaneExclusive || l == LaneUnclassified || l == ""
}

func normalizeLane(l Lane) Lane {
	switch l {
	case LaneBuiltin, LaneSuspend, LaneRead, LaneWrite, LaneExclusive, LaneUnclassified:
		return l
	default:
		return LaneUnclassified
	}
}

// DefaultMaxConcurrentTools is the canonical ConcurrentPool concurrency cap when
// Profile.ToolScheduling is enabled (non-nil) without an explicit MaxConcurrentTools override
// (per openspec/specs/async-execution-engine/spec.md:38 & tool-conversations/spec.md:20,
// matching go/internal/surface/tool_pool.go; maxConcurrentTools defaults to 1 when omitted).
const DefaultMaxConcurrentTools = 1

// ResolveMaxConcurrentTools resolves the effective ConcurrentPool concurrency cap
// from optional ToolSchedulingOptions:
//   - opts == nil: serial by default (1)
//   - opts != nil && opts.MaxConcurrentTools == nil: DefaultMaxConcurrentTools (1)
//   - opts != nil && opts.MaxConcurrentTools != nil: max(1, *opts.MaxConcurrentTools)
func ResolveMaxConcurrentTools(opts *definitions.ToolSchedulingOptions) int {
	if opts == nil {
		return 1
	}
	if opts.MaxConcurrentTools == nil {
		return DefaultMaxConcurrentTools
	}
	if *opts.MaxConcurrentTools < 1 {
		return 1
	}
	if *opts.MaxConcurrentTools > uint64(math.MaxInt) {
		return math.MaxInt
	}
	return int(*opts.MaxConcurrentTools)
}

// ClassifyToolLane maps a ToolDefinition and Profile ToolSchedulingOptions onto its concurrency lane.
// When opts == nil (Profile.ToolScheduling not enabled), domain tools run serially on LaneExclusive.
func ClassifyToolLane(def *definitions.ToolDefinition, opts *definitions.ToolSchedulingOptions, isSuspendWait bool) Lane {
	if def == nil {
		return LaneUnclassified
	}
	if def.System != "" {
		switch def.System {
		case "submit-output", "read-artifact", "recall":
			return LaneExclusive
		case "ask-user":
			return LaneSuspend
		case "background-task":
			if isSuspendWait {
				return LaneSuspend
			}
			return LaneBuiltin
		default:
			if isSuspendWait {
				return LaneSuspend
			}
			return LaneBuiltin
		}
	}
	if opts == nil {
		return LaneExclusive
	}
	if slices.Contains(opts.SerialTools, def.Name) {
		return LaneExclusive
	}
	return LaneRead
}

// CallState is the lifecycle state of a call tracked by ToolScheduler.
type CallState string

const (
	CallStateQueued           CallState = "queued"
	CallStateRunning          CallState = "running"
	CallStateAwaitingApproval CallState = "awaiting-approval"
	CallStateCompleted        CallState = "completed"
	CallStateNotExecuted      CallState = "not-executed"
)

// StartFn executes a scheduled call once it acquires its lane slot and passes pre-execution recheck.
type StartFn func(ctx context.Context)

// RecheckFn performs pre-execution 3-point validation (e.g. returning 400/409 tool-disabled
// or tool-changed) immediately before invoking StartFn for a queued or newly-approved call.
type RecheckFn func(callRef string) error

// NotExecutedFn is invoked outside scheduler locks when a call transitions directly to
// not-executed without invoking StartFn (due to queue cancellation or failed recheck).
type NotExecutedFn func(callRef string, err error)

// PanicFn is optionally invoked if a spawned tool goroutine panics and is recovered.
type PanicFn func(callRef string, recovered any)

// ScheduledCall describes one tool call submitted to ToolScheduler.Admit.
type ScheduledCall struct {
	CallRef       string
	Lane          Lane
	ResourceKey   string
	Start         StartFn
	Recheck       RecheckFn
	OnNotExecuted NotExecutedFn
}

// CallSnapshot is an immutable point-in-time status view for one admitted call.
type CallSnapshot struct {
	CallRef     string
	Lane        Lane
	ResourceKey string
	State       CallState
	Reason      string
	Err         error
}

type queuedCall struct {
	callRef       string
	lane          Lane
	resourceKey   string
	start         StartFn
	recheck       RecheckFn
	onNotExecuted NotExecutedFn
	priority      bool
}

type activeSlot struct {
	slotID        uint64
	callRef       string
	lane          Lane
	resourceKey   string
	cancel        context.CancelCauseFunc
	recheck       RecheckFn
	onNotExecuted NotExecutedFn
	released      bool
}

type awaitingEntry struct {
	lane          Lane
	resourceKey   string
	cancel        context.CancelCauseFunc
	recheck       RecheckFn
	onNotExecuted NotExecutedFn
}

type approvalMonitorEntry struct {
	id     uint64
	cancel func()
}

type pendingNotExecuted struct {
	callRef string
	fn      NotExecutedFn
	err     error
}

// ToolSchedulerOption configures optional ToolScheduler hooks.
type ToolSchedulerOption func(*ToolScheduler)

// WithDefaultRecheck installs a default pre-execution recheck hook used whenever a
// ScheduledCall does not provide a per-call Recheck function.
func WithDefaultRecheck(fn RecheckFn) ToolSchedulerOption {
	return func(s *ToolScheduler) {
		s.defaultRecheck = fn
	}
}

// WithPanicHandler installs an observer invoked if any spawned tool goroutine panics.
func WithPanicHandler(fn PanicFn) ToolSchedulerOption {
	return func(s *ToolScheduler) {
		s.onPanic = fn
	}
}

// withBroadcaster shares an existing Broadcaster (used by SchedulingTurn).
func withBroadcaster(b *Broadcaster) ToolSchedulerOption {
	return func(s *ToolScheduler) {
		if b != nil {
			s.notify = b
		}
	}
}

// ToolScheduler coordinates five-lane tool concurrency, HITL approval slot release,
// pre-execution 3-point recheck, lock-free live cancellation, and panic-safe WaitGroup draining.
type ToolScheduler struct {
	limit          int
	notify         *Broadcaster
	defaultRecheck RecheckFn
	onPanic        PanicFn

	mu               sync.Mutex
	closed           bool
	nextSlotID       uint64
	nextMonitorID    uint64
	admittedOrder    []string
	states           map[string]CallSnapshot
	queue            []queuedCall
	runningPool      map[string]*activeSlot
	runningExclusive *activeSlot
	runningNonPool   map[string]*activeSlot
	awaitingApproval map[string]*awaitingEntry
	approvalMonitors map[string]approvalMonitorEntry

	wg sync.WaitGroup
}

// NewToolScheduler creates a ToolScheduler capped at max(1, maxConcurrentTools) pool slots.
func NewToolScheduler(maxConcurrentTools int, opts ...ToolSchedulerOption) *ToolScheduler {
	s := &ToolScheduler{
		limit:            max(1, maxConcurrentTools),
		notify:           NewBroadcaster(),
		states:           make(map[string]CallSnapshot),
		runningPool:      make(map[string]*activeSlot),
		runningNonPool:   make(map[string]*activeSlot),
		awaitingApproval: make(map[string]*awaitingEntry),
		approvalMonitors: make(map[string]approvalMonitorEntry),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

// Limit returns the configured ConcurrentPool concurrency cap.
func (s *ToolScheduler) Limit() int {
	return s.limit
}

// WaitChan returns a channel closed on the next scheduler state transition.
func (s *ToolScheduler) WaitChan() <-chan struct{} {
	return s.notify.WaitChan()
}

// Broadcaster returns the underlying state-change Broadcaster.
func (s *ToolScheduler) Broadcaster() *Broadcaster {
	return s.notify
}

// Admit registers a batch of calls atomically and immediately launches every call
// permitted by its lane and the current pool capacity.
//
// If the scheduler is already closed, every admitted call transitions immediately
// to not-executed (invoking OnNotExecuted outside scheduler locks) without calling Start.
func (s *ToolScheduler) Admit(calls []ScheduledCall) error {
	if len(calls) == 0 {
		return nil
	}

	batchSeen := make(map[string]struct{}, len(calls))
	for _, c := range calls {
		if c.CallRef == "" {
			return errors.NewService("invalid-arguments", 400, "empty callRef", nil)
		}
		if _, dup := batchSeen[c.CallRef]; dup {
			return errors.NewService("invalid-arguments", 400, "duplicate callRef in batch", map[string]any{"callRef": c.CallRef})
		}
		batchSeen[c.CallRef] = struct{}{}
	}

	var rejected []pendingNotExecuted

	s.mu.Lock()
	for _, c := range calls {
		if _, exists := s.states[c.CallRef]; exists {
			s.mu.Unlock()
			return errors.NewService("invalid-arguments", 400, "call already admitted", map[string]any{"callRef": c.CallRef})
		}
	}

	if s.closed {
		closedErr := errors.NewService("cancelled", 499, "scheduler closed", nil)
		for _, c := range calls {
			lane := normalizeLane(c.Lane)
			s.admittedOrder = append(s.admittedOrder, c.CallRef)
			s.states[c.CallRef] = CallSnapshot{
				CallRef:     c.CallRef,
				Lane:        lane,
				ResourceKey: c.ResourceKey,
				State:       CallStateNotExecuted,
				Reason:      "scheduler closed",
				Err:         closedErr,
			}
			if c.OnNotExecuted != nil {
				rejected = append(rejected, pendingNotExecuted{
					callRef: c.CallRef,
					fn:      c.OnNotExecuted,
					err:     closedErr,
				})
			}
		}
		s.mu.Unlock()
		invokeNotExecuted(rejected)
		s.notify.Broadcast()
		return nil
	}

	for _, c := range calls {
		lane := normalizeLane(c.Lane)
		entry := queuedCall{
			callRef:       c.CallRef,
			lane:          lane,
			resourceKey:   c.ResourceKey,
			start:         c.Start,
			recheck:       c.Recheck,
			onNotExecuted: c.OnNotExecuted,
		}
		s.admittedOrder = append(s.admittedOrder, c.CallRef)
		s.states[c.CallRef] = CallSnapshot{
			CallRef:     c.CallRef,
			Lane:        lane,
			ResourceKey: c.ResourceKey,
			State:       CallStateQueued,
		}
		if lane.IsZeroSlot() {
			s.launchNonPoolLocked(entry)
		} else {
			s.queue = append(s.queue, entry)
		}
	}
	s.pumpLocked()
	s.mu.Unlock()

	s.notify.Broadcast()
	return nil
}

// Snapshot returns point-in-time views of all live (queued, running, or awaiting-approval)
// calls in admission order.
func (s *ToolScheduler) Snapshot() []CallSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]CallSnapshot, 0, len(s.queue)+len(s.runningPool)+len(s.runningNonPool)+len(s.awaitingApproval)+1)
	for _, ref := range s.admittedOrder {
		snap, ok := s.states[ref]
		if !ok {
			continue
		}
		if snap.State == CallStateQueued || snap.State == CallStateRunning || snap.State == CallStateAwaitingApproval {
			out = append(out, snap)
		}
	}
	return out
}

// AllSnapshots returns point-in-time views of all admitted calls (including completed and not-executed)
// in admission order.
func (s *ToolScheduler) AllSnapshots() []CallSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]CallSnapshot, 0, len(s.admittedOrder))
	for _, ref := range s.admittedOrder {
		if snap, ok := s.states[ref]; ok {
			out = append(out, snap)
		}
	}
	return out
}

// StateOf returns the recorded snapshot for callRef.
func (s *ToolScheduler) StateOf(callRef string) (CallSnapshot, bool) {
	s.mu.Lock()
	snap, ok := s.states[callRef]
	s.mu.Unlock()
	return snap, ok
}

// ActiveCount returns the total number of queued, running, and awaiting-approval calls.
func (s *ToolScheduler) ActiveCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := len(s.queue) + len(s.runningPool) + len(s.runningNonPool) + len(s.awaitingApproval)
	if s.runningExclusive != nil {
		n++
	}
	return n
}

// RunningCount returns the number of currently executing calls across all lanes.
func (s *ToolScheduler) RunningCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := len(s.runningPool) + len(s.runningNonPool)
	if s.runningExclusive != nil {
		n++
	}
	return n
}

// QueuedCount returns the number of calls waiting in the dispatch queue.
func (s *ToolScheduler) QueuedCount() int {
	s.mu.Lock()
	n := len(s.queue)
	s.mu.Unlock()
	return n
}

// IsAwaitingApproval reports whether callRef is currently suspended awaiting HITL approval.
func (s *ToolScheduler) IsAwaitingApproval(callRef string) bool {
	if callRef == "" {
		return false
	}
	s.mu.Lock()
	_, ok := s.awaitingApproval[callRef]
	s.mu.Unlock()
	return ok
}

func (s *ToolScheduler) suspendSlotLocked(callRef string) bool {
	if slot, ok := s.runningPool[callRef]; ok {
		delete(s.runningPool, callRef)
		slot.released = true
		s.awaitingApproval[callRef] = &awaitingEntry{
			lane:          slot.lane,
			resourceKey:   slot.resourceKey,
			cancel:        slot.cancel,
			recheck:       slot.recheck,
			onNotExecuted: slot.onNotExecuted,
		}
		if snap, exists := s.states[callRef]; exists {
			snap.State = CallStateAwaitingApproval
			s.states[callRef] = snap
		}
		s.pumpLocked()
		return true
	}
	if s.runningExclusive != nil && s.runningExclusive.callRef == callRef {
		slot := s.runningExclusive
		s.runningExclusive = nil
		slot.released = true
		s.awaitingApproval[callRef] = &awaitingEntry{
			lane:          slot.lane,
			resourceKey:   slot.resourceKey,
			cancel:        slot.cancel,
			recheck:       slot.recheck,
			onNotExecuted: slot.onNotExecuted,
		}
		if snap, exists := s.states[callRef]; exists {
			snap.State = CallStateAwaitingApproval
			s.states[callRef] = snap
		}
		s.pumpLocked()
		return true
	}
	return false
}

// SuspendForApproval immediately releases callRef's ConcurrentPool or Exclusive slot while
// the call awaits HITL approval, pumping queued sibling calls into the freed slot.
func (s *ToolScheduler) SuspendForApproval(callRef string) bool {
	s.mu.Lock()
	if s.closed || !s.suspendSlotLocked(callRef) {
		s.mu.Unlock()
		return false
	}
	s.mu.Unlock()
	s.notify.Broadcast()
	return true
}

// SuspendAndSpawnApprovalMonitor atomically releases callRef's concurrency slot into
// awaitingApproval AND registers/spawns its WaitGroup-tracked approval monitor goroutine
// under a single ToolScheduler.mu lock, eliminating the cancel/stop race window between
// SuspendForApproval and SpawnApprovalMonitor.
func (s *ToolScheduler) SuspendAndSpawnApprovalMonitor(callRef string, fn func(ctx context.Context)) bool {
	if callRef == "" || fn == nil {
		return false
	}
	var prevHook func()
	s.mu.Lock()
	if s.closed || !s.suspendSlotLocked(callRef) {
		s.mu.Unlock()
		return false
	}
	monCtx, monCancel := context.WithCancel(context.Background())
	if prev, exists := s.approvalMonitors[callRef]; exists {
		prevHook = prev.cancel
	}
	s.nextMonitorID++
	myID := s.nextMonitorID
	s.approvalMonitors[callRef] = approvalMonitorEntry{
		id:     myID,
		cancel: monCancel,
	}
	onPanic := s.onPanic
	s.wg.Add(1)
	s.mu.Unlock()

	if prevHook != nil {
		safeInvokeHook(prevHook)
	}

	s.launchApprovalMonitor(callRef, myID, monCtx, monCancel, onPanic, fn)
	s.notify.Broadcast()
	return true
}

// TrackApprovalMonitor registers a cancellation hook for a detached HITL approval monitor
// so Cancel, CancelAllLive, and Stop abort it without leaking goroutines.
// If the scheduler is already closed, cancelHook is invoked immediately outside locks.
func (s *ToolScheduler) TrackApprovalMonitor(callRef string, cancelHook func()) {
	if callRef == "" || cancelHook == nil {
		return
	}
	var toCancel func()
	s.mu.Lock()
	if s.closed {
		toCancel = cancelHook
	} else {
		if prev, exists := s.approvalMonitors[callRef]; exists {
			toCancel = prev.cancel
		}
		s.nextMonitorID++
		s.approvalMonitors[callRef] = approvalMonitorEntry{
			id:     s.nextMonitorID,
			cancel: cancelHook,
		}
	}
	s.mu.Unlock()
	if toCancel != nil {
		safeInvokeHook(toCancel)
	}
}

// UntrackApprovalMonitor removes a previously registered approval monitor hook without calling it.
func (s *ToolScheduler) UntrackApprovalMonitor(callRef string) {
	s.mu.Lock()
	delete(s.approvalMonitors, callRef)
	s.mu.Unlock()
}

// SpawnApprovalMonitor starts a WaitGroup-tracked, panic-recovered approval monitor goroutine
// bound to a derived context and automatically registers its cancel hook in approvalMonitors.
// Returns false without running fn if the scheduler is closed or callRef is no longer in
// awaitingApproval (e.g. cancelled between SuspendForApproval and SpawnApprovalMonitor).
func (s *ToolScheduler) SpawnApprovalMonitor(callRef string, fn func(ctx context.Context)) bool {
	if callRef == "" || fn == nil {
		return false
	}
	var prevHook func()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false
	}
	if _, awaiting := s.awaitingApproval[callRef]; !awaiting {
		s.mu.Unlock()
		return false
	}
	monCtx, monCancel := context.WithCancel(context.Background())
	if prev, exists := s.approvalMonitors[callRef]; exists {
		prevHook = prev.cancel
	}
	s.nextMonitorID++
	myID := s.nextMonitorID
	s.approvalMonitors[callRef] = approvalMonitorEntry{
		id:     myID,
		cancel: monCancel,
	}
	onPanic := s.onPanic
	s.wg.Add(1)
	s.mu.Unlock()

	if prevHook != nil {
		safeInvokeHook(prevHook)
	}

	s.launchApprovalMonitor(callRef, myID, monCtx, monCancel, onPanic, fn)
	return true
}

func (s *ToolScheduler) launchApprovalMonitor(
	callRef string,
	myID uint64,
	monCtx context.Context,
	monCancel context.CancelFunc,
	onPanic PanicFn,
	fn func(ctx context.Context),
) {
	go func() {
		defer s.wg.Done()
		defer monCancel()
		defer func() {
			s.mu.Lock()
			if cur, exists := s.approvalMonitors[callRef]; exists && cur.id == myID {
				delete(s.approvalMonitors, callRef)
			}
			s.mu.Unlock()
			if r := recover(); r != nil && onPanic != nil {
				safeInvokePanic(onPanic, callRef, r)
			}
		}()
		fn(monCtx)
	}()
}

// ResumeApproved re-enqueues an approved call at the FRONT of the queue (high-priority slot reclaim).
// Before start executes, recheck (or the scheduler default recheck) is invoked so tools disabled
// or changed during approval fail cleanly with not-executed without executing host code.
func (s *ToolScheduler) ResumeApproved(callRef string, start StartFn, recheck RecheckFn, onNotExecuted NotExecutedFn) bool {
	var monitorCancel func()
	s.mu.Lock()
	if mon, exists := s.approvalMonitors[callRef]; exists {
		monitorCancel = mon.cancel
		delete(s.approvalMonitors, callRef)
	}
	aw, ok := s.awaitingApproval[callRef]
	if !ok {
		s.mu.Unlock()
		if monitorCancel != nil {
			safeInvokeHook(monitorCancel)
		}
		return false
	}
	delete(s.awaitingApproval, callRef)
	if s.closed {
		s.mu.Unlock()
		if monitorCancel != nil {
			safeInvokeHook(monitorCancel)
		}
		return false
	}
	if recheck == nil {
		recheck = aw.recheck
	}
	if onNotExecuted == nil {
		onNotExecuted = aw.onNotExecuted
	}
	entry := queuedCall{
		callRef:       callRef,
		lane:          aw.lane,
		resourceKey:   aw.resourceKey,
		start:         start,
		recheck:       recheck,
		onNotExecuted: onNotExecuted,
		priority:      true,
	}
	if snap, exists := s.states[callRef]; exists {
		snap.State = CallStateQueued
		s.states[callRef] = snap
	}
	s.queue = slices.Insert(s.queue, 0, entry)
	s.pumpLocked()
	s.mu.Unlock()

	if monitorCancel != nil {
		safeInvokeHook(monitorCancel)
	}
	s.notify.Broadcast()
	return true
}

// FinishWithoutSlot completes an approval-denied, expired, or cancelled call that never
// re-acquired a concurrency slot.
func (s *ToolScheduler) FinishWithoutSlot(callRef string, state CallState, err error) bool {
	var monitorCancel func()
	s.mu.Lock()
	if mon, exists := s.approvalMonitors[callRef]; exists {
		monitorCancel = mon.cancel
		delete(s.approvalMonitors, callRef)
	}
	_, wasAwaiting := s.awaitingApproval[callRef]
	delete(s.awaitingApproval, callRef)
	if wasAwaiting {
		if snap, exists := s.states[callRef]; exists {
			if state == "" {
				state = CallStateNotExecuted
			}
			snap.State = state
			snap.Err = err
			if err != nil {
				snap.Reason = err.Error()
			}
			s.states[callRef] = snap
		}
		s.pumpLocked()
	}
	s.mu.Unlock()

	if monitorCancel != nil {
		safeInvokeHook(monitorCancel)
	}
	if wasAwaiting {
		s.notify.Broadcast()
	}
	return wasAwaiting
}

// Cancel cancels a single queued, awaiting-approval, or running call without closing the scheduler.
func (s *ToolScheduler) Cancel(callRef string, reason string) bool {
	cancelErr := errors.NewService("cancelled", 499, cmp.Or(reason, "cancelled"), nil)
	var notExec []pendingNotExecuted
	var cancelFn context.CancelCauseFunc
	var monitorCancel func()
	matched := false

	s.mu.Lock()
	// 1. Check queued entries.
	if idx := slices.IndexFunc(s.queue, func(e queuedCall) bool { return e.callRef == callRef }); idx >= 0 {
		entry := s.queue[idx]
		s.queue = slices.Delete(s.queue, idx, idx+1)
		if snap, exists := s.states[callRef]; exists {
			snap.State = CallStateNotExecuted
			snap.Reason = cmp.Or(reason, "cancelled")
			snap.Err = cancelErr
			s.states[callRef] = snap
		}
		if entry.onNotExecuted != nil {
			notExec = append(notExec, pendingNotExecuted{callRef: callRef, fn: entry.onNotExecuted, err: cancelErr})
		}
		s.pumpLocked()
		matched = true
	}

	// 2. Check approval monitor + awaiting-approval entry.
	if mon, exists := s.approvalMonitors[callRef]; exists {
		monitorCancel = mon.cancel
		delete(s.approvalMonitors, callRef)
		matched = true
	}
	if aw, exists := s.awaitingApproval[callRef]; exists {
		cancelFn = aw.cancel
		delete(s.awaitingApproval, callRef)
		if snap, ok := s.states[callRef]; ok {
			snap.State = CallStateNotExecuted
			snap.Reason = cmp.Or(reason, "cancelled")
			snap.Err = cancelErr
			s.states[callRef] = snap
		}
		if aw.onNotExecuted != nil {
			notExec = append(notExec, pendingNotExecuted{
				callRef: callRef,
				fn:      aw.onNotExecuted,
				err:     cancelErr,
			})
		}
		matched = true
	}

	// 3. Check running slots.
	if !matched {
		if slot, exists := s.runningPool[callRef]; exists {
			cancelFn = slot.cancel
			matched = true
		} else if slot, exists := s.runningNonPool[callRef]; exists {
			cancelFn = slot.cancel
			matched = true
		} else if s.runningExclusive != nil && s.runningExclusive.callRef == callRef {
			cancelFn = s.runningExclusive.cancel
			matched = true
		}
	}
	s.mu.Unlock()

	if monitorCancel != nil {
		safeInvokeHook(monitorCancel)
	}
	if cancelFn != nil {
		cancelFn(cancelErr)
	}
	invokeNotExecuted(notExec)
	if matched {
		s.notify.Broadcast()
	}
	return matched
}

// CancelAllLive cancels every currently queued, awaiting-approval, approval-monitored,
// and running call WITHOUT closing the scheduler.
//
// Callers MUST NOT hold a commit lock when invoking CancelAllLive. All scheduler mutexes
// are released BEFORE invoking cancellation causes, approval monitor hooks, or queued
// not-executed callbacks, eliminating any possibility of lock inversion or self-deadlock.
func (s *ToolScheduler) CancelAllLive(reason string) {
	cancelErr := errors.NewService("cancelled", 499, cmp.Or(reason, "cancelled"), nil)
	var notExec []pendingNotExecuted
	var cancels []context.CancelCauseFunc
	var monitorCancels []func()

	s.mu.Lock()
	for _, entry := range s.queue {
		if snap, exists := s.states[entry.callRef]; exists {
			snap.State = CallStateNotExecuted
			snap.Reason = cmp.Or(reason, "cancelled")
			snap.Err = cancelErr
			s.states[entry.callRef] = snap
		}
		if entry.onNotExecuted != nil {
			notExec = append(notExec, pendingNotExecuted{
				callRef: entry.callRef,
				fn:      entry.onNotExecuted,
				err:     cancelErr,
			})
		}
	}
	clear(s.queue)
	s.queue = s.queue[:0]

	for _, callRef := range slices.Sorted(maps.Keys(s.awaitingApproval)) {
		aw := s.awaitingApproval[callRef]
		if aw.cancel != nil {
			cancels = append(cancels, aw.cancel)
		}
		if snap, exists := s.states[callRef]; exists {
			snap.State = CallStateNotExecuted
			snap.Reason = cmp.Or(reason, "cancelled")
			snap.Err = cancelErr
			s.states[callRef] = snap
		}
		if aw.onNotExecuted != nil {
			notExec = append(notExec, pendingNotExecuted{
				callRef: callRef,
				fn:      aw.onNotExecuted,
				err:     cancelErr,
			})
		}
		delete(s.awaitingApproval, callRef)
	}

	for callRef, mon := range s.approvalMonitors {
		monitorCancels = append(monitorCancels, mon.cancel)
		delete(s.approvalMonitors, callRef)
	}

	for _, slot := range s.runningPool {
		cancels = append(cancels, slot.cancel)
	}
	if s.runningExclusive != nil {
		cancels = append(cancels, s.runningExclusive.cancel)
	}
	for _, slot := range s.runningNonPool {
		cancels = append(cancels, slot.cancel)
	}
	s.mu.Unlock()

	for _, hook := range monitorCancels {
		safeInvokeHook(hook)
	}
	for _, cancelFn := range cancels {
		cancelFn(cancelErr)
	}
	invokeNotExecuted(notExec)
	s.notify.Broadcast()
}

// Stop permanently closes the scheduler, aborts all live work, transitions queued entries to
// not-executed, aborts tracked approval monitors, and drains all spawned goroutines via WaitGroup
// bounded by ctx.
func (s *ToolScheduler) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	cancelErr := errors.NewService("cancelled", 499, "scheduler stopped", nil)
	var notExec []pendingNotExecuted
	var cancels []context.CancelCauseFunc
	var monitorCancels []func()

	s.mu.Lock()
	s.closed = true
	for _, entry := range s.queue {
		if snap, exists := s.states[entry.callRef]; exists {
			snap.State = CallStateNotExecuted
			snap.Reason = "scheduler stopped"
			snap.Err = cancelErr
			s.states[entry.callRef] = snap
		}
		if entry.onNotExecuted != nil {
			notExec = append(notExec, pendingNotExecuted{
				callRef: entry.callRef,
				fn:      entry.onNotExecuted,
				err:     cancelErr,
			})
		}
	}
	clear(s.queue)
	s.queue = s.queue[:0]

	for _, callRef := range slices.Sorted(maps.Keys(s.awaitingApproval)) {
		aw := s.awaitingApproval[callRef]
		if aw.cancel != nil {
			cancels = append(cancels, aw.cancel)
		}
		if snap, exists := s.states[callRef]; exists {
			snap.State = CallStateNotExecuted
			snap.Reason = "scheduler stopped"
			snap.Err = cancelErr
			s.states[callRef] = snap
		}
		if aw.onNotExecuted != nil {
			notExec = append(notExec, pendingNotExecuted{
				callRef: callRef,
				fn:      aw.onNotExecuted,
				err:     cancelErr,
			})
		}
		delete(s.awaitingApproval, callRef)
	}

	for callRef, mon := range s.approvalMonitors {
		monitorCancels = append(monitorCancels, mon.cancel)
		delete(s.approvalMonitors, callRef)
	}

	for _, slot := range s.runningPool {
		cancels = append(cancels, slot.cancel)
	}
	if s.runningExclusive != nil {
		cancels = append(cancels, s.runningExclusive.cancel)
	}
	for _, slot := range s.runningNonPool {
		cancels = append(cancels, slot.cancel)
	}
	s.mu.Unlock()

	for _, hook := range monitorCancels {
		safeInvokeHook(hook)
	}
	for _, cancelFn := range cancels {
		cancelFn(cancelErr)
	}
	invokeNotExecuted(notExec)
	s.notify.Broadcast()

	return s.Drain(ctx)
}

// Drain waits for all currently spawned scheduler goroutines to exit, respecting ctx.Done().
func (s *ToolScheduler) Drain(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *ToolScheduler) pumpLocked() {
	if s.closed {
		return
	}
	blockedWriteKeys := make(map[string]struct{})
	for _, slot := range s.runningPool {
		if slot.lane == LaneWrite {
			blockedWriteKeys[slot.resourceKey] = struct{}{}
		}
	}

	i := 0
	for i < len(s.queue) {
		entry := s.queue[i]
		switch entry.lane {
		case LaneBuiltin, LaneSuspend:
			s.queue = slices.Delete(s.queue, i, i+1)
			s.launchNonPoolLocked(entry)
		case LaneExclusive, LaneUnclassified:
			// Exclusive/Unclassified drains all earlier pool/write/exclusive work
			// and blocks everything queued behind it from leapfrogging.
			if s.runningExclusive != nil || len(s.runningPool) > 0 || i > 0 {
				return
			}
			s.queue = slices.Delete(s.queue, i, i+1)
			s.launchExclusiveLocked(entry)
			return
		case LaneRead:
			if s.runningExclusive != nil || len(s.runningPool) >= s.limit {
				return
			}
			s.queue = slices.Delete(s.queue, i, i+1)
			s.launchPoolLocked(entry)
		case LaneWrite:
			if s.runningExclusive != nil || len(s.runningPool) >= s.limit {
				return
			}
			if _, busy := blockedWriteKeys[entry.resourceKey]; busy {
				blockedWriteKeys[entry.resourceKey] = struct{}{}
				i++
				continue
			}
			s.queue = slices.Delete(s.queue, i, i+1)
			blockedWriteKeys[entry.resourceKey] = struct{}{}
			s.launchPoolLocked(entry)
		default:
			if s.runningExclusive != nil || len(s.runningPool) > 0 || i > 0 {
				return
			}
			s.queue = slices.Delete(s.queue, i, i+1)
			s.launchExclusiveLocked(entry)
			return
		}
	}
}

func (s *ToolScheduler) launchNonPoolLocked(entry queuedCall) {
	slot, callCtx := s.registerSlotLocked(entry)
	s.runningNonPool[entry.callRef] = slot
	s.spawnEntryLocked(entry, slot, callCtx)
}

func (s *ToolScheduler) launchPoolLocked(entry queuedCall) {
	slot, callCtx := s.registerSlotLocked(entry)
	s.runningPool[entry.callRef] = slot
	s.spawnEntryLocked(entry, slot, callCtx)
}

func (s *ToolScheduler) launchExclusiveLocked(entry queuedCall) {
	slot, callCtx := s.registerSlotLocked(entry)
	s.runningExclusive = slot
	s.spawnEntryLocked(entry, slot, callCtx)
}

func (s *ToolScheduler) registerSlotLocked(entry queuedCall) (*activeSlot, context.Context) {
	callCtx, cancel := context.WithCancelCause(context.Background())
	s.nextSlotID++
	slot := &activeSlot{
		slotID:        s.nextSlotID,
		callRef:       entry.callRef,
		lane:          entry.lane,
		resourceKey:   entry.resourceKey,
		cancel:        cancel,
		recheck:       entry.recheck,
		onNotExecuted: entry.onNotExecuted,
	}
	if snap, exists := s.states[entry.callRef]; exists {
		snap.State = CallStateRunning
		snap.Reason = ""
		snap.Err = nil
		s.states[entry.callRef] = snap
	}
	return slot, callCtx
}

func (s *ToolScheduler) spawnEntryLocked(entry queuedCall, slot *activeSlot, callCtx context.Context) {
	recheck := entry.recheck
	if recheck == nil {
		recheck = s.defaultRecheck
	}
	onPanic := s.onPanic
	slotID := slot.slotID
	cancel := slot.cancel

	// Increment WaitGroup BEFORE unlocking mu so Stop/Drain cannot race wg.Add with wg.Wait.
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer cancel(nil)

		finalState := CallStateCompleted
		var finalErr error
		var finalReason string
		var recovered any
		panicked := false

		defer func() {
			if r := recover(); r != nil {
				panicked = true
				recovered = r
				finalState = CallStateCompleted
				finalErr = errors.NewService("tool-error", 500, fmt.Sprintf("tool panic: %v", r), nil)
				finalReason = finalErr.Error()
			}
			s.finishSlot(entry.callRef, slotID, finalState, finalReason, finalErr)
			if panicked && onPanic != nil {
				safeInvokePanic(onPanic, entry.callRef, recovered)
			}
		}()

		// Guard against cancellation racing between goroutine spawn and scheduling.
		if callCtx.Err() != nil {
			cause := normalizeCancelCause(context.Cause(callCtx))
			finalState = CallStateNotExecuted
			finalErr = cause
			finalReason = cause.Error()
			if entry.onNotExecuted != nil {
				entry.onNotExecuted(entry.callRef, cause)
			}
			return
		}

		// Pre-execution 3-point recheck (e.g. tool-disabled / tool-changed) before touching host code.
		if recheck != nil {
			if err := recheck(entry.callRef); err != nil {
				finalState = CallStateNotExecuted
				finalErr = err
				finalReason = err.Error()
				if entry.onNotExecuted != nil {
					entry.onNotExecuted(entry.callRef, err)
				}
				return
			}
		}

		// Re-check cancellation after recheck before entering host Start.
		if callCtx.Err() != nil {
			cause := normalizeCancelCause(context.Cause(callCtx))
			finalState = CallStateNotExecuted
			finalErr = cause
			finalReason = cause.Error()
			if entry.onNotExecuted != nil {
				entry.onNotExecuted(entry.callRef, cause)
			}
			return
		}

		if entry.start != nil {
			entry.start(callCtx)
		}
	}()
}

func (s *ToolScheduler) finishSlot(callRef string, slotID uint64, finalState CallState, reason string, err error) {
	s.mu.Lock()
	matchedActive := false
	if slot, ok := s.runningPool[callRef]; ok && slot.slotID == slotID {
		if !slot.released {
			delete(s.runningPool, callRef)
		}
		matchedActive = true
	} else if slot, ok := s.runningNonPool[callRef]; ok && slot.slotID == slotID {
		if !slot.released {
			delete(s.runningNonPool, callRef)
		}
		matchedActive = true
	} else if s.runningExclusive != nil && s.runningExclusive.callRef == callRef && s.runningExclusive.slotID == slotID {
		if !s.runningExclusive.released {
			s.runningExclusive = nil
		}
		matchedActive = true
	}

	if matchedActive {
		if snap, exists := s.states[callRef]; exists {
			snap.State = finalState
			snap.Reason = reason
			snap.Err = err
			s.states[callRef] = snap
		}
		s.pumpLocked()
	}
	s.mu.Unlock()

	if matchedActive {
		s.notify.Broadcast()
	}
}

func normalizeCancelCause(cause error) error {
	if cause == nil {
		return errors.NewService("cancelled", 499, "cancelled", nil)
	}
	if _, ok := errors.AsServiceError(cause); ok {
		return cause
	}
	return errors.NewService("cancelled", 499, cause.Error(), nil).WithCause(cause)
}

func invokeNotExecuted(items []pendingNotExecuted) {
	for _, item := range items {
		if item.fn == nil {
			continue
		}
		func() {
			defer func() { _ = recover() }()
			item.fn(item.callRef, item.err)
		}()
	}
}

func safeInvokeHook(fn func()) {
	defer func() { _ = recover() }()
	fn()
}

func safeInvokePanic(fn PanicFn, callRef string, recovered any) {
	defer func() { _ = recover() }()
	fn(callRef, recovered)
}
