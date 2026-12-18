package execution

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/scheduler"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// ==================== Tier 1: Per-Turn Autonomy Budgets & HITL Clock Freeze ====================

// TurnQuotaSnapshot is a point-in-time read of a conversation turn's Tier 1 budget usage.
type TurnQuotaSnapshot struct {
	Steps           uint64
	ModelCalls      uint64
	ToolCalls       uint64
	ActiveComputeMS uint64
	PausedForHitl   bool
}

// ResolveTurnDurationMS resolves the effective per-turn compute duration budget in milliseconds:
//   - If activeBinding explicitly contains `"turnDurationMs"` (including explicit `null` from
//     `timeout(null)`), honors it (`nil` when `null`, or `*uint64` when positive integer).
//   - Otherwise falls back to `limits.TurnDurationMS`.
func ResolveTurnDurationMS(activeBinding map[string]any, limits definitions.ProfileLimits) *uint64 {
	if activeBinding != nil {
		if raw, exists := activeBinding["turnDurationMs"]; exists {
			if raw == nil {
				return nil
			}
			if n, ok := util.ParseSafeNonNegInt(raw); ok && n > 0 {
				return &n
			}
			return nil
		}
	}
	if limits.TurnDurationMS != nil {
		v := *limits.TurnDurationMS
		return &v
	}
	return nil
}

// TurnQuotaTracker tracks Tier 1 soft turn budgets (`maxTurnSteps`, `maxTurnModelCalls`,
// `maxTurnToolCalls`, `turnDurationMs`) with nested HITL clock freeze excluding cumulative
// human-wait duration from active compute elapsed time.
//
// Counters reset ONLY when opening a fresh turn from `idle`; resuming a `paused` turn preserves
// all counters and resumes the active compute clock cleanly.
type TurnQuotaTracker struct {
	mu            sync.Mutex
	steps         uint64
	modelCalls    uint64
	toolCalls     uint64
	activeElapsed time.Duration
	runningSince  *time.Time
	hitlWaitDepth int
	hitlChanged   *scheduler.Broadcaster
}

// NewTurnQuotaTracker constructs an idle TurnQuotaTracker with zeroed counters.
func NewTurnQuotaTracker() *TurnQuotaTracker {
	return &TurnQuotaTracker{
		hitlChanged: scheduler.NewBroadcaster(),
	}
}

// HitlWaitGuard freezes `TurnQuotaTracker`'s `turnDurationMs` clock for the duration of a
// pending HITL interaction (or transitive POSIX SIGTTIN delegation wait). Calling Release
// is idempotent and unfreezes the clock once all nested guards have released.
type HitlWaitGuard struct {
	tracker *TurnQuotaTracker
	once    sync.Once
}

// Release ends this HITL wait guard, restarting the active compute clock when nesting hits 0.
func (g *HitlWaitGuard) Release() {
	if g == nil || g.tracker == nil {
		return
	}
	g.once.Do(func() {
		t := g.tracker
		notify := false
		t.mu.Lock()
		if t.hitlWaitDepth > 0 {
			t.hitlWaitDepth--
			if t.hitlWaitDepth == 0 && t.runningSince == nil {
				now := util.CurrentClock().Now()
				t.runningSince = &now
				notify = true
			}
		}
		t.mu.Unlock()
		if notify {
			t.hitlChanged.Broadcast()
		}
	})
}

// Reset clears all Tier 1 counters and stops the active compute clock (called when returning to `idle`).
func (t *TurnQuotaTracker) Reset() {
	t.mu.Lock()
	t.steps = 0
	t.modelCalls = 0
	t.toolCalls = 0
	t.activeElapsed = 0
	t.runningSince = nil
	t.hitlWaitDepth = 0
	t.mu.Unlock()
	t.hitlChanged.Broadcast()
}

// ResetForFreshTurn resets all Tier 1 counters and starts the active compute clock for a new turn.
func (t *TurnQuotaTracker) ResetForFreshTurn() {
	now := util.CurrentClock().Now()
	t.mu.Lock()
	t.steps = 0
	t.modelCalls = 0
	t.toolCalls = 0
	t.activeElapsed = 0
	t.runningSince = &now
	t.hitlWaitDepth = 0
	t.mu.Unlock()
	t.hitlChanged.Broadcast()
}

// ResumeClock resumes active compute timing without resetting Tier 1 counters (e.g. `Paused -> Active`).
func (t *TurnQuotaTracker) ResumeClock() {
	now := util.CurrentClock().Now()
	notify := false
	t.mu.Lock()
	if t.hitlWaitDepth == 0 && t.runningSince == nil {
		t.runningSince = &now
		notify = true
	}
	t.mu.Unlock()
	if notify {
		t.hitlChanged.Broadcast()
	}
}

// PauseClock banks elapsed active compute time and stops the clock while no loop is running.
func (t *TurnQuotaTracker) PauseClock() {
	now := util.CurrentClock().Now()
	t.mu.Lock()
	if t.runningSince != nil {
		if delta := now.Sub(*t.runningSince); delta > 0 {
			t.activeElapsed += delta
		}
		t.runningSince = nil
	}
	t.mu.Unlock()
}

// RestoreElapsedComputeMS restores persisted active compute elapsed milliseconds from a paused
// turn record (leaving the clock stopped until ResumeClock is called).
func (t *TurnQuotaTracker) RestoreElapsedComputeMS(ms uint64) {
	t.mu.Lock()
	t.activeElapsed = util.SafeDurationMS(ms)
	t.runningSince = nil
	t.mu.Unlock()
}

// EnterHitlWait freezes `turnDurationMs` accumulation until the returned guard is released.
func (t *TurnQuotaTracker) EnterHitlWait() *HitlWaitGuard {
	now := util.CurrentClock().Now()
	t.mu.Lock()
	wasActive := t.hitlWaitDepth == 0
	if wasActive && t.runningSince != nil {
		if delta := now.Sub(*t.runningSince); delta > 0 {
			t.activeElapsed += delta
		}
		t.runningSince = nil
	}
	t.hitlWaitDepth++
	t.mu.Unlock()
	if wasActive {
		t.hitlChanged.Broadcast()
	}
	return &HitlWaitGuard{tracker: t}
}

// HitlChangeChan returns a channel closed whenever the HITL freeze state transitions.
func (t *TurnQuotaTracker) HitlChangeChan() <-chan struct{} {
	return t.hitlChanged.WaitChan()
}

// IsPausedForHitl reports whether the compute clock is currently frozen for HITL wait.
func (t *TurnQuotaTracker) IsPausedForHitl() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.hitlWaitDepth > 0
}

// ElapsedCompute returns cumulative pure active compute time (excluding frozen HITL durations).
func (t *TurnQuotaTracker) ElapsedCompute() time.Duration {
	now := util.CurrentClock().Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	elapsed := t.activeElapsed
	if t.runningSince != nil {
		if delta := now.Sub(*t.runningSince); delta > 0 {
			elapsed += delta
		}
	}
	return elapsed
}

// ElapsedComputeMS returns cumulative pure active compute time in milliseconds.
func (t *TurnQuotaTracker) ElapsedComputeMS() uint64 {
	ms := t.ElapsedCompute().Milliseconds()
	if ms < 0 {
		return 0
	}
	return uint64(ms)
}

// RemainingDuration returns remaining active compute time against turnDurationMS.
// Returns `(0, false)` when turnDurationMS is nil (unbounded) OR while paused on HITL wait.
// Returns `(0, true)` when active compute time has reached or exceeded the limit.
func (t *TurnQuotaTracker) RemainingDuration(turnDurationMS *uint64) (time.Duration, bool) {
	if turnDurationMS == nil {
		return 0, false
	}
	now := util.CurrentClock().Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.hitlWaitDepth > 0 {
		return 0, false
	}
	elapsed := t.activeElapsed
	if t.runningSince != nil {
		if delta := now.Sub(*t.runningSince); delta > 0 {
			elapsed += delta
		}
	}
	limit := util.SafeDurationMS(*turnDurationMS)
	if elapsed >= limit {
		return 0, true
	}
	return limit - elapsed, true
}

// Steps returns the current count of foreground reasoning steps.
func (t *TurnQuotaTracker) Steps() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.steps
}

// ModelCalls returns the current count of foreground model calls.
func (t *TurnQuotaTracker) ModelCalls() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.modelCalls
}

// ToolCalls returns the current count of dispatched foreground tool calls.
func (t *TurnQuotaTracker) ToolCalls() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.toolCalls
}

// Snapshot returns a consistent snapshot of all Tier 1 counters and elapsed compute time.
func (t *TurnQuotaTracker) Snapshot() TurnQuotaSnapshot {
	now := util.CurrentClock().Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	elapsed := t.activeElapsed
	if t.runningSince != nil {
		if delta := now.Sub(*t.runningSince); delta > 0 {
			elapsed += delta
		}
	}
	ms := elapsed.Milliseconds()
	if ms < 0 {
		ms = 0
	}
	return TurnQuotaSnapshot{
		Steps:           t.steps,
		ModelCalls:      t.modelCalls,
		ToolCalls:       t.toolCalls,
		ActiveComputeMS: uint64(ms),
		PausedForHitl:   t.hitlWaitDepth > 0,
	}
}

// CheckBeforeStep verifies `maxTurnSteps`, `maxTurnModelCalls`, and `turnDurationMs` before
// initiating a foreground step without mutating counters.
func (t *TurnQuotaTracker) CheckBeforeStep(limits definitions.ProfileLimits, activeBinding map[string]any) error {
	t.mu.Lock()
	steps := t.steps
	modelCalls := t.modelCalls
	t.mu.Unlock()

	if limits.MaxTurnSteps != nil && steps >= *limits.MaxTurnSteps {
		return errors.NewService("turn-step-limit", 429, "", map[string]any{
			"limit":  *limits.MaxTurnSteps,
			"actual": steps + 1,
		})
	}
	if limits.MaxTurnModelCalls != nil && modelCalls >= *limits.MaxTurnModelCalls {
		return errors.NewService("turn-model-limit", 429, "", map[string]any{
			"limit":  *limits.MaxTurnModelCalls,
			"actual": modelCalls + 1,
		})
	}
	turnDur := ResolveTurnDurationMS(activeBinding, limits)
	return t.CheckTurnDuration(turnDur)
}

// CheckTurnDuration returns `408 turn-duration-exceeded` if active compute time has reached turnDurationMS.
func (t *TurnQuotaTracker) CheckTurnDuration(turnDurationMS *uint64) error {
	if rem, bounded := t.RemainingDuration(turnDurationMS); bounded && rem <= 0 {
		return errors.NewService("turn-duration-exceeded", 408, "", map[string]any{
			"limit":  *turnDurationMS,
			"actual": t.ElapsedComputeMS(),
		})
	}
	return nil
}

// IncSteps increments the foreground reasoning step count by 1.
func (t *TurnQuotaTracker) IncSteps() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.steps++
	return t.steps
}

// RecordStep increments steps and fails with `429 turn-step-limit` if exceeded.
func (t *TurnQuotaTracker) RecordStep(limits definitions.ProfileLimits) error {
	steps := t.IncSteps()
	if limits.MaxTurnSteps != nil && steps > *limits.MaxTurnSteps {
		return errors.NewService("turn-step-limit", 429, "", map[string]any{
			"limit":  *limits.MaxTurnSteps,
			"actual": steps,
		})
	}
	return nil
}

// HasModelCallBudget reports whether another foreground model call fits within `maxTurnModelCalls`.
func (t *TurnQuotaTracker) HasModelCallBudget(limits definitions.ProfileLimits) bool {
	if limits.MaxTurnModelCalls == nil {
		return true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.modelCalls < *limits.MaxTurnModelCalls
}

// IncModelCalls increments the foreground model call count by 1.
func (t *TurnQuotaTracker) IncModelCalls() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.modelCalls++
	return t.modelCalls
}

// CheckAndRecordModelCall checks `maxTurnModelCalls` and increments the counter atomically.
func (t *TurnQuotaTracker) CheckAndRecordModelCall(limits definitions.ProfileLimits) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if limits.MaxTurnModelCalls != nil && t.modelCalls >= *limits.MaxTurnModelCalls {
		return errors.NewService("turn-model-limit", 429, "", map[string]any{
			"limit":  *limits.MaxTurnModelCalls,
			"actual": t.modelCalls + 1,
		})
	}
	t.modelCalls++
	return nil
}

// CheckToolBudget verifies that admitting count more foreground tool calls fits within `maxTurnToolCalls`.
func (t *TurnQuotaTracker) CheckToolBudget(limits definitions.ProfileLimits, count uint64) error {
	if limits.MaxTurnToolCalls == nil {
		return nil
	}
	t.mu.Lock()
	cur := t.toolCalls
	t.mu.Unlock()
	if cur+count > *limits.MaxTurnToolCalls {
		return errors.NewService("turn-tool-limit", 429, "", map[string]any{
			"limit":  *limits.MaxTurnToolCalls,
			"actual": cur + count,
		})
	}
	return nil
}

// AddToolCalls adds count to the foreground tool call counter.
func (t *TurnQuotaTracker) AddToolCalls(count uint64) uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.toolCalls += count
	return t.toolCalls
}

// RecordToolCalls checks and adds count foreground tool calls atomically.
func (t *TurnQuotaTracker) RecordToolCalls(limits definitions.ProfileLimits, count uint64) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if limits.MaxTurnToolCalls != nil && t.toolCalls+count > *limits.MaxTurnToolCalls {
		return errors.NewService("turn-tool-limit", 429, "", map[string]any{
			"limit":  *limits.MaxTurnToolCalls,
			"actual": t.toolCalls + count,
		})
	}
	t.toolCalls += count
	return nil
}

// WaitForWorkWithTurnDuration awaits doneCh while enforcing strict preemption order
// `ctx/cancel > interrupt > turnDurationMs` and dynamically re-arming timers across HITL clock
// freeze/unfreeze transitions.
//
// Returns nil when doneCh closes, `499 cancelled` on cancel/ctx cancel, `499 interrupted` on
// interruptCh close, or `408 turn-duration-exceeded` when active compute time hits the limit.
func (t *TurnQuotaTracker) WaitForWorkWithTurnDuration(
	ctx context.Context,
	doneCh <-chan struct{},
	getTurnDurationMS func() *uint64,
	cancelCh <-chan struct{},
	interruptCh <-chan struct{},
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		// Biased immediate completion / preemption checks.
		select {
		case <-doneCh:
			return nil
		default:
		}
		if isClosed(cancelCh) || ctx.Err() != nil {
			return errors.NewService("cancelled", 499, "", nil)
		}
		if isClosed(interruptCh) {
			return errors.NewService("interrupted", 499, "", nil)
		}

		limitMS := getTurnDurationMS()
		rem, bounded := t.RemainingDuration(limitMS)
		if bounded && rem <= 0 {
			details := map[string]any{"actual": t.ElapsedComputeMS()}
			if limitMS != nil {
				details["limit"] = *limitMS
			}
			return errors.NewService("turn-duration-exceeded", 408, "", details)
		}

		hitlCh := t.HitlChangeChan()
		var timer *time.Timer
		var timerCh <-chan time.Time
		if bounded {
			if _, isSys := util.CurrentClock().(util.SystemClock); isSys {
				timer = time.NewTimer(rem)
				timerCh = timer.C
			} else {
				timerCh = util.CurrentClock().After(rem)
			}
		}

		select {
		case <-doneCh:
			stopTimer(timer)
			return nil
		case <-cancelCh:
			stopTimer(timer)
			return errors.NewService("cancelled", 499, "", nil)
		case <-ctx.Done():
			stopTimer(timer)
			return errors.NewService("cancelled", 499, "", nil)
		case <-interruptCh:
			stopTimer(timer)
			return errors.NewService("interrupted", 499, "", nil)
		case <-hitlCh:
			stopTimer(timer)
			// Re-arm on HITL freeze / unfreeze transition.
		case <-timerCh:
			stopTimer(timer)
			// Re-evaluate against live clock & HITL state on next iteration.
		}
	}
}

// ==================== Tier 2: Isolated Tool & Stream-Idle Watchdogs ====================

// ToolWatchdog enforces Tier 2 isolated per-tool execution timeouts (`toolExecutionTimeoutMs`)
// with liveness resets via `Heartbeat()`. Always call `Dispose()` to cancel the monitor goroutine.
type ToolWatchdog struct {
	ctx       context.Context
	cancel    context.CancelCauseFunc
	timedOut  atomic.Bool
	timeoutMS *uint64
	heartbeat chan struct{}
	stopCh    chan struct{}
	stopOnce  sync.Once
	wg        sync.WaitGroup
}

// NewToolWatchdog creates a ToolWatchdog derived from parentCtx. When timeoutMS is nil or 0,
// the watchdog only mirrors parentCtx cancellation without a timeout timer.
func NewToolWatchdog(parentCtx context.Context, timeoutMS *uint64) *ToolWatchdog {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	ctx, cancel := context.WithCancelCause(parentCtx)
	var limitCopy *uint64
	if timeoutMS != nil && *timeoutMS > 0 {
		v := *timeoutMS
		limitCopy = &v
	}
	w := &ToolWatchdog{
		ctx:       ctx,
		cancel:    cancel,
		timeoutMS: limitCopy,
		heartbeat: make(chan struct{}, 1),
		stopCh:    make(chan struct{}),
	}
	if limitCopy != nil {
		w.wg.Add(1)
		go w.run(util.SafeDurationMS(*limitCopy))
	}
	return w
}

func (w *ToolWatchdog) run(timeout time.Duration) {
	defer w.wg.Done()
	for {
		var timer *time.Timer
		var timerCh <-chan time.Time
		if _, isSys := util.CurrentClock().(util.SystemClock); isSys {
			timer = time.NewTimer(timeout)
			timerCh = timer.C
		} else {
			timerCh = util.CurrentClock().After(timeout)
		}
		select {
		case <-w.stopCh:
			stopTimer(timer)
			return
		case <-w.ctx.Done():
			stopTimer(timer)
			return
		case <-w.heartbeat:
			stopTimer(timer)
			// Reset watchdog deadline from now.
		case <-timerCh:
			stopTimer(timer)
			w.timedOut.Store(true)
			w.cancel(errors.NewService("tool-timeout", 408, "", nil))
			return
		}
	}
}

// Context returns the cancellable execution context wired to parent cancellation and tool timeout.
func (w *ToolWatchdog) Context() context.Context {
	return w.ctx
}

// Heartbeat resets the tool execution idle deadline if the watchdog has not yet fired.
func (w *ToolWatchdog) Heartbeat() {
	if w == nil || w.timeoutMS == nil || w.timedOut.Load() {
		return
	}
	select {
	case w.heartbeat <- struct{}{}:
	default:
	}
}

// TimedOut reports whether this watchdog cancelled the tool due to `toolExecutionTimeoutMs`.
func (w *ToolWatchdog) TimedOut() bool {
	if w == nil {
		return false
	}
	return w.timedOut.Load()
}

// Dispose stops the monitor goroutine and releases its timer resources cleanly. Idempotent.
func (w *ToolWatchdog) Dispose() {
	if w == nil {
		return
	}
	w.stopOnce.Do(func() {
		close(w.stopCh)
		w.wg.Wait()
		w.cancel(nil)
	})
}

// StreamIdleWatchdog enforces Tier 2 stream-chunk idle liveness (`streamIdleTimeoutMs`) with
// resettable chunk heartbeats via `Touch()`.
type StreamIdleWatchdog struct {
	inner     *ToolWatchdog
	timeoutMS uint64
	startedAt time.Time
}

// NewStreamIdleWatchdog creates a StreamIdleWatchdog derived from parentCtx.
func NewStreamIdleWatchdog(parentCtx context.Context, timeoutMS uint64) *StreamIdleWatchdog {
	var lim *uint64
	if timeoutMS > 0 {
		v := timeoutMS
		lim = &v
	}
	return &StreamIdleWatchdog{
		inner:     NewToolWatchdog(parentCtx, lim),
		timeoutMS: timeoutMS,
		startedAt: util.CurrentClock().Now(),
	}
}

// Context returns the watchdog's cancellable context.
func (w *StreamIdleWatchdog) Context() context.Context {
	return w.inner.Context()
}

// Touch resets the stream idle timer upon receiving a new chunk or event.
func (w *StreamIdleWatchdog) Touch() {
	if w != nil && w.inner != nil {
		w.inner.Heartbeat()
	}
}

// TimedOut reports whether the stream idle deadline expired.
func (w *StreamIdleWatchdog) TimedOut() bool {
	return w != nil && w.inner != nil && w.inner.TimedOut()
}

const maxStreamIdleElapsedMS uint64 = 86_400_000

// Error returns a classified retryable `stream-idle-timeout` ModelError with bounded diagnostics
// (`elapsedMs` clamped to `[0, 86_400_000]` per openspec/specs/conversation-runtime/spec.md:120).
func (w *StreamIdleWatchdog) Error() *errors.ModelError {
	rawMS := max(int64(0), util.CurrentClock().Now().Sub(w.startedAt).Milliseconds())
	elapsed := min(uint64(rawMS), maxStreamIdleElapsedMS)
	return errors.NewModel("stream-idle-timeout", true, "", map[string]any{
		"limit":     w.timeoutMS,
		"elapsedMs": elapsed,
	})
}

// Dispose cleans up the underlying watchdog goroutine and timer. Idempotent.
func (w *StreamIdleWatchdog) Dispose() {
	if w != nil && w.inner != nil {
		w.inner.Dispose()
	}
}

// ==================== Tier 3: Cumulative Session Token Watermark ====================

// CheckSessionTokenQuotaLocked evaluates Tier 3 cumulative session token quota under SessionCore.mu.
//
// It reads `EffectiveLimits(profile).MaxSessionTokens` (honoring explicit `null` override) and
// compares it against `Journal.ConfirmedSessionTokensLowerBound()`, propagating any `503 corrupt-session`
// or `503 usage-overflow` errors.
//
// Returns `(reached, confirmed, limit, err)`. When `reached` is true, `limit != nil` and
// `confirmed >= *limit`.
func CheckSessionTokenQuotaLocked(
	st *host.SessionState,
	profile *definitions.ProfileDefinition,
) (reached bool, confirmed uint64, limit *uint64, err error) {
	return CheckSessionTokenQuotaWithOverrideLocked(st, profile, definitions.Override[uint64]{})
}

// CheckSessionTokenQuotaWithOverrideLocked evaluates the Tier 3 cumulative `maxSessionTokens`
// confirmed lower bound taking into account an uncommitted staged override (without mutating
// `st.LimitOverrides` prior to commit).
func CheckSessionTokenQuotaWithOverrideLocked(
	st *host.SessionState,
	profile *definitions.ProfileDefinition,
	stagedMax definitions.Override[uint64],
) (reached bool, confirmed uint64, limit *uint64, err error) {
	if st == nil || st.Journal == nil {
		return false, 0, nil, nil
	}
	effLimits := st.EffectiveLimits(profile)
	switch stagedMax.State() {
	case definitions.OverrideClear:
		effLimits.MaxSessionTokens = nil
	case definitions.OverrideSet:
		if v, ok := stagedMax.Value(); ok {
			cp := v
			effLimits.MaxSessionTokens = &cp
		}
	}
	if effLimits.MaxSessionTokens == nil {
		return false, 0, nil, nil
	}
	confirmed, err = st.Journal.ConfirmedSessionTokensLowerBound()
	if err != nil {
		return false, 0, effLimits.MaxSessionTokens, err
	}
	lim := *effLimits.MaxSessionTokens
	return confirmed >= lim, confirmed, &lim, nil
}

// SessionTokenQuotaError constructs the canonical `429 session-token-quota-reached` ServiceError.
func SessionTokenQuotaError(confirmed, limit uint64) *errors.ServiceError {
	return errors.NewService("session-token-quota-reached", 429, "", map[string]any{
		"limit":  limit,
		"actual": confirmed,
	})
}

func isClosed(ch <-chan struct{}) bool {
	if ch == nil {
		return false
	}
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func stopTimer(t *time.Timer) {
	if t == nil {
		return
	}
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
}
