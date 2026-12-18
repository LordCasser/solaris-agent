package scheduler

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// Default adaptive coalescing window durations matching Solaris cross-language scheduling semantics.
const (
	DefaultCoalesceQuietWindow = 250 * time.Millisecond
	DefaultCoalesceMaxWindow   = 750 * time.Millisecond
	DefaultCoalesceErrorWindow = 100 * time.Millisecond
	DefaultCoalesceMinWait     = 5 * time.Millisecond
)

// CoalesceConfig configures bounded adaptive coalescing windows for SchedulingTurn.WaitForRound.
type CoalesceConfig struct {
	QuietWindow time.Duration
	MaxWindow   time.Duration
	ErrorWindow time.Duration
	MinWait     time.Duration
}

// DefaultCoalesceConfig returns canonical Solaris coalescing window defaults.
func DefaultCoalesceConfig() CoalesceConfig {
	return CoalesceConfig{
		QuietWindow: DefaultCoalesceQuietWindow,
		MaxWindow:   DefaultCoalesceMaxWindow,
		ErrorWindow: DefaultCoalesceErrorWindow,
		MinWait:     DefaultCoalesceMinWait,
	}
}

func (c CoalesceConfig) normalized() CoalesceConfig {
	out := c
	if out.QuietWindow <= 0 {
		out.QuietWindow = DefaultCoalesceQuietWindow
	}
	if out.MaxWindow <= 0 {
		out.MaxWindow = DefaultCoalesceMaxWindow
	}
	if out.MaxWindow < out.QuietWindow {
		out.MaxWindow = out.QuietWindow
	}
	if out.ErrorWindow <= 0 {
		out.ErrorWindow = DefaultCoalesceErrorWindow
	}
	if out.MinWait <= 0 {
		out.MinWait = DefaultCoalesceMinWait
	}
	out.MinWait = min(out.MinWait, out.QuietWindow, out.ErrorWindow)
	if out.MinWait <= 0 {
		out.MinWait = time.Millisecond
	}
	return out
}

// BoundaryState reports live external conversation boundary signals observed during
// coalescing or CompletionGate draining.
//
// Pure configuration steer (model / effort / maxOutputTokens without a message or interrupt)
// MUST report both HasInterruptiveBoundary == false and HasWakeableInbox == false so running
// tool batches are NOT prematurely interrupted or given spurious "running" ACKs.
type BoundaryState struct {
	HasInterruptiveBoundary bool
	HasWakeableInbox        bool
}

// ShouldWake reports whether an external boundary requires waking a waiting round immediately.
func (b BoundaryState) ShouldWake() bool {
	return b.HasInterruptiveBoundary || b.HasWakeableInbox
}

// WakeCheckFn inspects live conversation boundary state (`HasInterruptiveBoundary() || HasWakeableInbox()`).
type WakeCheckFn func() BoundaryState

// RoundWaitReason explains why WaitForRound returned.
type RoundWaitReason string

const (
	RoundWaitAllTerminal  RoundWaitReason = "all-terminal"
	RoundWaitCoalesced    RoundWaitReason = "coalesced"
	RoundWaitErrorGrace   RoundWaitReason = "error-grace"
	RoundWaitBoundary     RoundWaitReason = "boundary"
	RoundWaitBatchAborted RoundWaitReason = "batch-aborted"
	RoundWaitCancelled    RoundWaitReason = "cancelled"
)

// GateDrainReason explains why DrainForCompletionGate returned.
type GateDrainReason string

const (
	GateDrainDrained           GateDrainReason = "drained"
	GateDrainFailurePreempted  GateDrainReason = "failure-preempted"
	GateDrainBoundaryPreempted GateDrainReason = "boundary-preempted"
	GateDrainCancelled         GateDrainReason = "cancelled"
)

// CompletedCall records a terminal tool outcome tracked by SchedulingTurn.
type CompletedCall struct {
	CallRef       string
	Status        string // "succeeded" | "failed" | "cancelled" | "not-executed" | "backgrounded"
	Content       string
	IsError       bool
	TerminalOrder uint64
	DeliveredRef  string
	CompletedAt   time.Time
}

// RoundWaitOptions configures SchedulingTurn.WaitForRoundWithOptions.
type RoundWaitOptions struct {
	BatchRefs       []string
	NonAckRefs      map[string]struct{}
	IsNonAck        func(callRef string) bool
	IsTerminal      func(callRef string) bool
	IsError         func(callRef string) bool
	RemainingBudget func() *time.Duration
	BatchAbort      <-chan struct{}
	WakeCheck       WakeCheckFn
}

// GateDrainOptions configures SchedulingTurn.DrainForCompletionGate.
type GateDrainOptions struct {
	RunningRefs     func() []string
	HasNewFailure   func() bool
	RemainingBudget func() *time.Duration
	WakeCheck       WakeCheckFn
}

// SchedulingTurnOption configures a SchedulingTurn instance.
type SchedulingTurnOption func(*SchedulingTurn)

// WithClock installs an injectable util.Clock for timestamps and coalesce timers.
func WithClock(c util.Clock) SchedulingTurnOption {
	return func(st *SchedulingTurn) {
		st.clock = c
	}
}

// WithCoalesceConfig overrides the adaptive coalescing window durations.
func WithCoalesceConfig(cfg CoalesceConfig) SchedulingTurnOption {
	return func(st *SchedulingTurn) {
		st.coalesce = cfg.normalized()
	}
}

// WithSchedulerOptions forwards options to the underlying ToolScheduler.
func WithSchedulerOptions(opts ...ToolSchedulerOption) SchedulingTurnOption {
	return func(st *SchedulingTurn) {
		st.schedulerOpts = append(st.schedulerOpts, opts...)
	}
}

// SchedulingTurn coordinates one Turn's ToolScheduler, per-turn async tool dispatch tracking
// (`running`, `completed`, `deferredResults`, `ackSent`, `delivered`), adaptive coalescing
// wait windows, and CompletionGate Step 1 draining.
type SchedulingTurn struct {
	turnID        string
	limit         int
	serialTools   map[string]struct{}
	scheduler     *ToolScheduler
	notify        *Broadcaster
	clock         util.Clock
	coalesce      CoalesceConfig
	schedulerOpts []ToolSchedulerOption

	mu                   sync.Mutex
	running              map[string]time.Time
	completed            map[string]CompletedCall
	deferredResults      map[string]CompletedCall
	ackSent              map[string]string
	delivered            map[string]struct{}
	nonAckRefs           map[string]struct{}
	awaitingApprovalRefs map[string]struct{}
	activeWaits          int
	nextTerminalOrder    uint64
	observedModelMS      *float64
}

// NewSchedulingTurn creates a SchedulingTurn owning a five-lane ToolScheduler sharing a
// single close-and-replace Broadcaster.
func NewSchedulingTurn(turnID string, maxConcurrentTools int, serialTools []string, opts ...SchedulingTurnOption) *SchedulingTurn {
	notify := NewBroadcaster()
	serialSet := make(map[string]struct{}, len(serialTools))
	for _, name := range serialTools {
		if name != "" {
			serialSet[name] = struct{}{}
		}
	}
	st := &SchedulingTurn{
		turnID:               turnID,
		limit:                max(1, maxConcurrentTools),
		serialTools:          serialSet,
		notify:               notify,
		coalesce:             DefaultCoalesceConfig(),
		running:              make(map[string]time.Time),
		completed:            make(map[string]CompletedCall),
		deferredResults:      make(map[string]CompletedCall),
		ackSent:              make(map[string]string),
		delivered:            make(map[string]struct{}),
		nonAckRefs:           make(map[string]struct{}),
		awaitingApprovalRefs: make(map[string]struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(st)
		}
	}
	schedOpts := append([]ToolSchedulerOption{withBroadcaster(notify)}, st.schedulerOpts...)
	st.scheduler = NewToolScheduler(st.limit, schedOpts...)
	return st
}

// TurnID returns the owning turn identifier.
func (st *SchedulingTurn) TurnID() string { return st.turnID }

// Scheduler returns the owned five-lane ToolScheduler.
func (st *SchedulingTurn) Scheduler() *ToolScheduler { return st.scheduler }

// IsSerialTool reports whether toolName is listed in the profile's serialTools set.
func (st *SchedulingTurn) IsSerialTool(toolName string) bool {
	_, ok := st.serialTools[toolName]
	return ok
}

// Notify broadcasts a state change to all waiting WaitForRound / DrainForCompletionGate callers.
func (st *SchedulingTurn) Notify() {
	st.notify.Broadcast()
}

// WaitChan returns the current broadcast wakeup channel.
func (st *SchedulingTurn) WaitChan() <-chan struct{} {
	return st.notify.WaitChan()
}

func (st *SchedulingTurn) effectiveClock() util.Clock {
	if st.clock != nil {
		return st.clock
	}
	return util.CurrentClock()
}

// RecordModelLatency updates the in-memory EMA of live model round-trip latency (ms).
func (st *SchedulingTurn) RecordModelLatency(durationMS float64) {
	if durationMS < 0 {
		return
	}
	st.mu.Lock()
	if st.observedModelMS == nil {
		v := durationMS
		st.observedModelMS = &v
	} else {
		v := (*st.observedModelMS)*0.5 + durationMS*0.5
		st.observedModelMS = &v
	}
	st.mu.Unlock()
}

// BeginWait increments the active SuspendWait depth and returns an idempotent release function.
func (st *SchedulingTurn) BeginWait() func() {
	st.mu.Lock()
	st.activeWaits++
	st.mu.Unlock()
	st.notify.Broadcast()

	var once sync.Once
	return func() {
		once.Do(func() {
			st.mu.Lock()
			if st.activeWaits > 0 {
				st.activeWaits--
			}
			st.mu.Unlock()
			st.notify.Broadcast()
		})
	}
}

// ActiveWaits returns the current number of active SuspendWait leases.
func (st *SchedulingTurn) ActiveWaits() int {
	st.mu.Lock()
	n := st.activeWaits
	st.mu.Unlock()
	return n
}

// MarkRunning records callRef as running in this turn.
func (st *SchedulingTurn) MarkRunning(callRef string) {
	if callRef == "" {
		return
	}
	now := st.effectiveClock().Now()
	st.mu.Lock()
	if _, alreadyDone := st.completed[callRef]; !alreadyDone {
		if _, exists := st.running[callRef]; !exists {
			st.running[callRef] = now
		}
	}
	st.mu.Unlock()
	st.notify.Broadcast()
}

// MarkNonAck marks callRefs that MUST settle before the batch emits interim ACKs
// (e.g. ask_user, HITL tool approval, control, serial, submit_turn_output).
func (st *SchedulingTurn) MarkNonAck(callRefs ...string) {
	st.mu.Lock()
	for _, ref := range callRefs {
		if ref != "" {
			st.nonAckRefs[ref] = struct{}{}
		}
	}
	st.mu.Unlock()
	st.notify.Broadcast()
}

// ClearNonAck removes callRefs from the turn's dynamic non-ACK set and wakes waiters.
func (st *SchedulingTurn) ClearNonAck(callRefs ...string) {
	st.mu.Lock()
	for _, ref := range callRefs {
		delete(st.nonAckRefs, ref)
	}
	st.mu.Unlock()
	st.notify.Broadcast()
}

// MarkAwaitingApproval records that callRef is dynamically suspended awaiting HITL approval,
// blocking premature interim ACKs in WaitForRoundWithOptions until cleared or settled.
func (st *SchedulingTurn) MarkAwaitingApproval(callRef string) {
	if callRef == "" {
		return
	}
	st.mu.Lock()
	st.awaitingApprovalRefs[callRef] = struct{}{}
	st.mu.Unlock()
	st.notify.Broadcast()
}

// ClearAwaitingApproval clears callRef's dynamic awaiting-approval state and wakes waiters.
func (st *SchedulingTurn) ClearAwaitingApproval(callRef string) {
	if callRef == "" {
		return
	}
	st.mu.Lock()
	delete(st.awaitingApprovalRefs, callRef)
	st.mu.Unlock()
	st.notify.Broadcast()
}

// IsAwaitingApproval reports whether callRef is currently awaiting HITL approval either via
// explicit MarkAwaitingApproval tracking or via the underlying ToolScheduler.
func (st *SchedulingTurn) IsAwaitingApproval(callRef string) bool {
	if callRef == "" {
		return false
	}
	st.mu.Lock()
	_, ok := st.awaitingApprovalRefs[callRef]
	st.mu.Unlock()
	if ok {
		return true
	}
	return st.scheduler != nil && st.scheduler.IsAwaitingApproval(callRef)
}

// MarkAckSent records that an interim ACK ("queued" or "running") was paired for callRef.
// If callRef already completed before MarkAckSent and has not been delivered yet, it is
// automatically staged in deferredResults.
func (st *SchedulingTurn) MarkAckSent(callRef, ackStatus string) {
	if callRef == "" {
		return
	}
	st.mu.Lock()
	st.ackSent[callRef] = cmp.Or(ackStatus, "running")
	if comp, ok := st.completed[callRef]; ok {
		if _, deliv := st.delivered[callRef]; !deliv {
			st.deferredResults[callRef] = comp
		}
	}
	st.mu.Unlock()
	st.notify.Broadcast()
}

// RecordCompleted records a terminal outcome for callRef, removes it from running,
// stages it into deferredResults if an interim ACK was already sent (and not yet delivered),
// and broadcasts a wakeup.
func (st *SchedulingTurn) RecordCompleted(res CompletedCall) {
	if res.CallRef == "" {
		return
	}
	if res.CompletedAt.IsZero() {
		res.CompletedAt = st.effectiveClock().Now()
	}
	st.mu.Lock()
	delete(st.running, res.CallRef)
	delete(st.awaitingApprovalRefs, res.CallRef)
	if res.TerminalOrder == 0 {
		st.nextTerminalOrder++
		res.TerminalOrder = st.nextTerminalOrder
	} else if res.TerminalOrder > st.nextTerminalOrder {
		st.nextTerminalOrder = res.TerminalOrder
	}
	st.completed[res.CallRef] = res
	if _, acked := st.ackSent[res.CallRef]; acked {
		if _, deliv := st.delivered[res.CallRef]; !deliv {
			st.deferredResults[res.CallRef] = res
		}
	}
	st.mu.Unlock()
	st.notify.Broadcast()
}

// MarkDelivered marks callRefs as durably delivered to the model and removes them from deferredResults.
func (st *SchedulingTurn) MarkDelivered(callRefs ...string) {
	st.mu.Lock()
	for _, ref := range callRefs {
		if ref == "" {
			continue
		}
		st.delivered[ref] = struct{}{}
		delete(st.deferredResults, ref)
	}
	st.mu.Unlock()
	st.notify.Broadcast()
}

// IsRunning reports whether callRef is currently tracked as running.
func (st *SchedulingTurn) IsRunning(callRef string) bool {
	st.mu.Lock()
	_, ok := st.running[callRef]
	st.mu.Unlock()
	return ok
}

// IsCompleted reports whether callRef has a recorded terminal outcome.
func (st *SchedulingTurn) IsCompleted(callRef string) bool {
	st.mu.Lock()
	_, ok := st.completed[callRef]
	st.mu.Unlock()
	return ok
}

// IsError reports whether callRef completed with an error outcome.
func (st *SchedulingTurn) IsError(callRef string) bool {
	st.mu.Lock()
	c, ok := st.completed[callRef]
	st.mu.Unlock()
	return ok && c.IsError
}

// AckStatus returns the interim ACK status ("queued" | "running") sent for callRef, if any.
func (st *SchedulingTurn) AckStatus(callRef string) (string, bool) {
	st.mu.Lock()
	s, ok := st.ackSent[callRef]
	st.mu.Unlock()
	return s, ok
}

// IsDelivered reports whether callRef has been marked delivered.
func (st *SchedulingTurn) IsDelivered(callRef string) bool {
	st.mu.Lock()
	_, ok := st.delivered[callRef]
	st.mu.Unlock()
	return ok
}

// RunningRefs returns sorted callRefs currently tracked as running.
func (st *SchedulingTurn) RunningRefs() []string {
	st.mu.Lock()
	refs := slices.Sorted(maps.Keys(st.running))
	st.mu.Unlock()
	return refs
}

// PendingDeferredResults returns all ACKed, completed, undelivered results sorted by
// (TerminalOrder ASC, CallRef ASC).
func (st *SchedulingTurn) PendingDeferredResults() []CompletedCall {
	st.mu.Lock()
	out := make([]CompletedCall, 0, len(st.deferredResults))
	for ref, res := range st.deferredResults {
		if _, deliv := st.delivered[ref]; !deliv {
			out = append(out, res)
		}
	}
	st.mu.Unlock()
	slices.SortFunc(out, func(a, b CompletedCall) int {
		if c := cmp.Compare(a.TerminalOrder, b.TerminalOrder); c != 0 {
			return c
		}
		return cmp.Compare(a.CallRef, b.CallRef)
	})
	return out
}

// HasPendingDeferredFailure reports whether any undelivered deferred result is an error.
func (st *SchedulingTurn) HasPendingDeferredFailure() bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	for ref, res := range st.deferredResults {
		if _, deliv := st.delivered[ref]; !deliv && res.IsError {
			return true
		}
	}
	return false
}

func (st *SchedulingTurn) isNonAck(callRef string) bool {
	st.mu.Lock()
	_, ok := st.nonAckRefs[callRef]
	st.mu.Unlock()
	return ok
}

// WaitForRound waits for batchRefs using adaptive coalescing and wakeCheck
// (`HasInterruptiveBoundary || HasWakeableInbox`). Pure configuration steer MUST NOT set
// either flag on BoundaryState so slow tools finish naturally without spurious "running" ACKs.
func (st *SchedulingTurn) WaitForRound(ctx context.Context, batchRefs []string, wakeCheck WakeCheckFn) (RoundWaitReason, error) {
	return st.WaitForRoundWithOptions(ctx, RoundWaitOptions{
		BatchRefs: batchRefs,
		WakeCheck: wakeCheck,
	})
}

// WaitForRoundWithOptions waits for one tool batch round with full control over terminal/error
// predicates, non-ACK blocking refs, turn duration budget, and batch abort signaling.
func (st *SchedulingTurn) WaitForRoundWithOptions(ctx context.Context, opts RoundWaitOptions) (RoundWaitReason, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	clock := st.effectiveClock()
	cfg := st.coalesce.normalized()

	isTerminal := opts.IsTerminal
	if isTerminal == nil {
		isTerminal = st.IsCompleted
	}
	isError := opts.IsError
	if isError == nil {
		isError = st.IsError
	}
	isNonAck := func(ref string) bool {
		if opts.IsNonAck != nil && opts.IsNonAck(ref) {
			return true
		}
		if opts.NonAckRefs != nil {
			if _, ok := opts.NonAckRefs[ref]; ok {
				return true
			}
		} else if st.isNonAck(ref) {
			return true
		}
		return st.IsAwaitingApproval(ref)
	}

	var firstTerminalAt *time.Time
	var lastTerminalAt *time.Time
	var sawErrorAt *time.Time
	prevTerminalCount := 0
	wasBlockingNonAck := false

	for {
		// Obtain broadcast channel BEFORE inspecting predicates so zero wakeup edges are lost.
		notifyCh := st.notify.WaitChan()

		if err := ctx.Err(); err != nil {
			return RoundWaitCancelled, err
		}
		if opts.BatchAbort != nil {
			select {
			case <-opts.BatchAbort:
				return RoundWaitBatchAborted, nil
			default:
			}
		}

		var remBudget *time.Duration
		if opts.RemainingBudget != nil {
			remBudget = opts.RemainingBudget()
			if remBudget != nil && *remBudget <= 0 {
				return "", errors.NewService("turn-duration-exceeded", 408, "", nil)
			}
		}

		now := clock.Now()
		terminalCount := 0
		hasTerminalError := false
		nonTerminalCount := 0
		blockingNonAck := false

		for _, ref := range opts.BatchRefs {
			if isTerminal(ref) {
				terminalCount++
				if isError(ref) {
					hasTerminalError = true
				}
			} else {
				nonTerminalCount++
				if isNonAck(ref) {
					blockingNonAck = true
				}
			}
		}

		if nonTerminalCount == 0 {
			return RoundWaitAllTerminal, nil
		}

		if terminalCount > prevTerminalCount {
			prevTerminalCount = terminalCount
			t := now
			if firstTerminalAt == nil {
				firstTerminalAt = &t
			}
			lt := now
			lastTerminalAt = &lt
			if sawErrorAt == nil && hasTerminalError {
				et := now
				sawErrorAt = &et
			}
		}

		if blockingNonAck {
			wasBlockingNonAck = true
		} else {
			if wasBlockingNonAck {
				// Do not charge HITL approval wait time against freshly-approved tools' coalesce window.
				wasBlockingNonAck = false
				if firstTerminalAt != nil {
					t1, t2 := now, now
					firstTerminalAt = &t1
					lastTerminalAt = &t2
				}
				if sawErrorAt != nil {
					et := now
					sawErrorAt = &et
				}
			}

			if opts.WakeCheck != nil && opts.WakeCheck().ShouldWake() {
				return RoundWaitBoundary, nil
			}
			if sawErrorAt != nil && now.Sub(*sawErrorAt) >= cfg.ErrorWindow {
				return RoundWaitErrorGrace, nil
			}
			if firstTerminalAt != nil && lastTerminalAt != nil {
				if now.Sub(*lastTerminalAt) >= cfg.QuietWindow || now.Sub(*firstTerminalAt) >= cfg.MaxWindow {
					return RoundWaitCoalesced, nil
				}
			}
		}

		var waitDur *time.Duration
		if !blockingNonAck {
			if sawErrorAt != nil {
				errRem := cfg.ErrorWindow - now.Sub(*sawErrorAt)
				rem := errRem
				if firstTerminalAt != nil {
					mRem := cfg.MaxWindow - now.Sub(*firstTerminalAt)
					rem = min(rem, mRem)
				}
				d := max(time.Duration(0), rem)
				if d > 0 && d < cfg.MinWait {
					if firstTerminalAt == nil || now.Add(cfg.MinWait).Sub(*firstTerminalAt) <= cfg.MaxWindow {
						d = cfg.MinWait
					}
				}
				waitDur = &d
			} else if firstTerminalAt != nil && lastTerminalAt != nil {
				qRem := cfg.QuietWindow - now.Sub(*lastTerminalAt)
				mRem := cfg.MaxWindow - now.Sub(*firstTerminalAt)
				d := max(cfg.MinWait, min(qRem, mRem))
				waitDur = &d
			}
		}
		if remBudget != nil {
			clamped := max(cfg.MinWait, *remBudget)
			if waitDur == nil || clamped < *waitDur {
				waitDur = &clamped
			}
		}

		var timerCh <-chan time.Time
		if waitDur != nil {
			timerCh = clock.After(*waitDur)
		}

		select {
		case <-ctx.Done():
			return RoundWaitCancelled, ctx.Err()
		case <-opts.BatchAbort:
			return RoundWaitBatchAborted, nil
		case <-notifyCh:
		case <-timerCh:
		}
	}
}

// DrainForCompletionGate performs zero-sampling CompletionGate Step 1 draining of in-flight
// background tools, immediately preempting on any new tool failure or interruptive boundary.
func (st *SchedulingTurn) DrainForCompletionGate(ctx context.Context, opts GateDrainOptions) (GateDrainReason, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	clock := st.effectiveClock()
	minWait := st.coalesce.normalized().MinWait

	runningRefsFn := opts.RunningRefs
	if runningRefsFn == nil {
		runningRefsFn = st.RunningRefs
	}
	hasNewFailureFn := opts.HasNewFailure
	if hasNewFailureFn == nil {
		hasNewFailureFn = st.HasPendingDeferredFailure
	}

	for {
		notifyCh := st.notify.WaitChan()

		if err := ctx.Err(); err != nil {
			return GateDrainCancelled, err
		}
		if opts.WakeCheck != nil && opts.WakeCheck().ShouldWake() {
			return GateDrainBoundaryPreempted, nil
		}
		if hasNewFailureFn() {
			return GateDrainFailurePreempted, nil
		}
		if len(runningRefsFn()) == 0 {
			return GateDrainDrained, nil
		}

		var timerCh <-chan time.Time
		if opts.RemainingBudget != nil {
			rem := opts.RemainingBudget()
			if rem != nil {
				if *rem <= 0 {
					return "", errors.NewService("turn-duration-exceeded", 408, "", nil)
				}
				timerCh = clock.After(max(minWait, *rem))
			}
		}

		select {
		case <-ctx.Done():
			return GateDrainCancelled, ctx.Err()
		case <-notifyCh:
		case <-timerCh:
		}
	}
}

// Close permanently stops the underlying ToolScheduler and wakes all waiters.
func (st *SchedulingTurn) Close(ctx context.Context) error {
	err := st.scheduler.Stop(ctx)
	st.notify.Broadcast()
	return err
}
