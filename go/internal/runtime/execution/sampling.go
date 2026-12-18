package execution

import (
	"cmp"
	"context"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	rtcontext "github.com/LordCasser/solaris-agent/go/v2/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/errorpolicy"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/sideband"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// stepSamplingKind classifies the result of Phases 2-3 (`BlockingCompact` + `Sampling`).
type stepSamplingKind int

const (
	stepSamplingCancelled stepSamplingKind = iota
	stepSamplingRetryBoundary
	stepSamplingToolBatch
	stepSamplingReply
)

type stepSamplingOutcome struct {
	kind                 stepSamplingKind
	reqRef               string
	batchEntries         []BatchEntry
	remainingInputTokens int64
	replyText            string
	replyModel           string
	replyBindingHash     string
	replyBlocks          []map[string]any
}

type deltaTracker struct {
	mu         sync.Mutex
	sequence   uint64
	lastKind   string
	hasBlock   bool
	blockIndex uint64
}

func (dt *deltaTracker) next(kind string, explicitBlockIndex *uint64) (uint64, uint64) {
	dt.mu.Lock()
	defer dt.mu.Unlock()
	var idx uint64
	if explicitBlockIndex != nil {
		idx = *explicitBlockIndex
		dt.lastKind = kind
		dt.blockIndex = idx
		dt.hasBlock = true
	} else if dt.hasBlock && dt.lastKind == kind {
		idx = dt.blockIndex
	} else {
		if !dt.hasBlock {
			idx = 0
		} else {
			idx = dt.blockIndex + 1
		}
		dt.lastKind = kind
		dt.blockIndex = idx
		dt.hasBlock = true
	}
	dt.sequence++
	return idx, dt.sequence
}

// executeSamplingStep runs Phases 2 and 3 for one reasoning step:
//   - Enforces Tier 1 turn quotas (`CheckBeforeStep`) before starting.
//   - Assembles the calibrated wire request (`buildStepPayload`).
//   - Phase 2: Dual-watermark auto compaction (`>= 75%` detached background, `>= 95%` singleflight
//     `BlockingCompact`) strictly gated on `profile.Context != nil && profile.Context.Compaction != nil`,
//     followed by the UNCONDITIONAL pre-send `400 context-overflow` gate.
//   - Phase 3: Bounded `Profile.Limits.ModelRetry` loop with unlocked per-attempt credential
//     resolution, 0ms preemption (`cancel > interrupt > turnDurationMs > stream-idle-timeout`),
//     armed cancel guard (zero ghost `attempt:k+1`), partial usage preservation, `attempt_retry`
//     strictly after failed attempt commit, single upstream `context-overflow` -> `BlockingCompact`
//     retry with fresh `request:<newRef>`, and atomic Commit 1 (`request.result`, `attempt(succeeded)`,
//     assistant `msg` with `<= 896 KiB` bounded tool arguments & CAS offload, running `call:<ref>`).
func (d *ConversationTurnDriver) executeSamplingStep(
	ctx context.Context,
	turnID string,
	requestID string,
	conv map[string]any,
	profile *definitions.ProfileDefinition,
	schedulingEnabled bool,
	pinnedCore *surface.HostSurfaceSnapshot,
) (stepSamplingOutcome, error) {
	d.ClearCancelledPartialOutput()
	activeBinding := mapField(conv, "activeBinding")
	var (
		limits       definitions.ProfileLimits
		artifactsDir string
		proto        wire.Protocol
	)
	if err := d.core.WithState(ctx, func(st *host.SessionState) error {
		limits = st.EffectiveLimits(profile)
		artifactsDir = st.ArtifactsDir
		proto = st.Protocol
		return nil
	}); err != nil {
		return stepSamplingOutcome{}, err
	}

	// Enforce Tier 1 turn quotas BEFORE starting step.
	if err := d.quotaTracker.CheckBeforeStep(limits, activeBinding); err != nil {
		return stepSamplingOutcome{}, err
	}

	stepBuilt, err := d.buildStepPayload(ctx, turnID, schedulingEnabled, pinnedCore, profile)
	if err != nil {
		return stepSamplingOutcome{}, err
	}

	getTurnDurationMS := func() *uint64 {
		var dur *uint64
		_ = d.core.WithState(context.Background(), func(st *host.SessionState) error {
			eff := st.EffectiveLimits(profile)
			if c := st.GetConversation(d.cid); c != nil {
				dur = ResolveTurnDurationMS(mapField(c, "activeBinding"), eff)
			} else {
				dur = eff.TurnDurationMS
			}
			return nil
		})
		return dur
	}

	compactionEnabled := profile != nil && profile.Context != nil && profile.Context.Compaction != nil

	// ==================== PHASE 2: Dual-Watermark Compaction ====================
	if compactionEnabled {
		if stepBuilt.Budget.ShouldBlockingCompact || stepBuilt.Budget.IsOverBudget {
			d.setPhase(PhaseBlockingCompact)
			runPhase2Blocking := func() error {
				rem, bounded := d.quotaTracker.RemainingDuration(getTurnDurationMS())
				if bounded && rem <= 0 {
					return d.turnDurationExceededErr(getTurnDurationMS)
				}
				var (
					compactCtx    context.Context
					compactCancel context.CancelFunc
				)
				if bounded {
					compactCtx, compactCancel = context.WithTimeout(ctx, rem)
				} else {
					compactCtx, compactCancel = context.WithCancel(ctx)
				}
				defer compactCancel()

				_, runErr := d.host.Compactor().RunBlocking(
					compactCtx,
					d.core,
					d.cid,
					d.cancelCh(),
					d.interruptCh(),
					func() bool {
						check, bErr := d.buildStepPayload(context.Background(), turnID, schedulingEnabled, pinnedCore, profile)
						if bErr != nil {
							return false
						}
						return check.Budget.ShouldBlockingCompact || check.Budget.IsOverBudget
					},
				)
				if runErr != nil {
					if d.isCancelled() {
						return errors.NewService("cancelled", 499, "", nil)
					}
					if d.isInterrupted() {
						return errors.NewService("interrupted", 499, "", nil)
					}
					if r2, b2 := d.quotaTracker.RemainingDuration(getTurnDurationMS()); b2 && r2 <= 0 {
						return d.turnDurationExceededErr(getTurnDurationMS)
					}
					// Fault-tolerant degradation when foreground payload may still fit headroom.
				}
				return nil
			}

			if err := runPhase2Blocking(); err != nil {
				if errors.IsCode(err, "cancelled") {
					return stepSamplingOutcome{kind: stepSamplingCancelled}, nil
				}
				if errors.IsCode(err, "interrupted") {
					return stepSamplingOutcome{kind: stepSamplingRetryBoundary}, nil
				}
				return stepSamplingOutcome{}, err
			}
			if d.isCancelled() {
				return stepSamplingOutcome{kind: stepSamplingCancelled}, nil
			}
			if d.isInterrupted() {
				return stepSamplingOutcome{kind: stepSamplingRetryBoundary}, nil
			}
			if err := d.quotaTracker.CheckTurnDuration(getTurnDurationMS()); err != nil {
				return stepSamplingOutcome{}, err
			}
			stepBuilt, err = d.buildStepPayload(ctx, turnID, schedulingEnabled, pinnedCore, profile)
			if err != nil {
				return stepSamplingOutcome{}, err
			}
		} else if stepBuilt.Budget.ShouldBackgroundCompact {
			d.host.Compactor().TriggerBackground(d.core, d.cid)
		}
	}

	// Unconditional pre-send hard window guard (applies BOTH with and without compaction enabled).
	if stepBuilt.Budget.IsOverBudget {
		return stepSamplingOutcome{}, errors.NewService("context-overflow", 400, "", map[string]any{
			"estimatedInputTokens": stepBuilt.Budget.CalibratedEstimate,
			"availableInputTokens": stepBuilt.Budget.AvailableInputBudget,
		})
	}

	// ==================== PHASE 3: Sampling ====================
	if d.isCancelled() {
		return stepSamplingOutcome{kind: stepSamplingCancelled}, nil
	}
	if d.isInterrupted() {
		return stepSamplingOutcome{kind: stepSamplingRetryBoundary}, nil
	}
	d.setPhase(PhaseSampling)
	d.quotaTracker.IncSteps()

	retryPolicy := definitions.ResolveModelRetry(limits.ModelRetry)

	overflowRetried := false
	var (
		outcome             *llm.AttemptOutcome
		succeededAttemptNo  uint64
		succeededStartedAt  string
		reqRef              string
		finalBuilt          *FrozenStepPayload
		succeededPartialBuf *records.PartialOutputBuffer
	)

overflowLoop:
	for {
		// Hydrate offloaded image artifacts strictly OUTSIDE SessionCore.mu right before sampling!
		hydratedMsgs, hydErr := rtcontext.HydrateModelMessages(stepBuilt.WireRequest.Messages, artifactsDir)
		if hydErr != nil {
			return stepSamplingOutcome{}, hydErr
		}
		stepBuilt.WireRequest.Messages = hydratedMsgs

		reqRef = util.NewUUID()
		var attemptNumber uint64 = 1

		for {
			d.ClearCancelledPartialOutput()
			// Pre-attempt strict preemption order: cancel > interrupt > turnDurationMs.
			if d.isCancelled() {
				return stepSamplingOutcome{kind: stepSamplingCancelled}, nil
			}
			if d.isInterrupted() {
				return stepSamplingOutcome{kind: stepSamplingRetryBoundary}, nil
			}
			if err := d.quotaTracker.CheckTurnDuration(getTurnDurationMS()); err != nil {
				return stepSamplingOutcome{}, err
			}

			// Unlocked per-attempt credential resolution (supports secret rotation mid-retry),
			// raced with cancel > interrupt > turnDurationMs.
			secret, credOutcome, err := d.resolveCredentialRaced(ctx, stepBuilt.CredentialRef, getTurnDurationMS)
			if err != nil {
				return stepSamplingOutcome{}, err
			}
			if credOutcome == stepSamplingCancelled {
				return stepSamplingOutcome{kind: stepSamplingCancelled}, nil
			}
			if credOutcome == stepSamplingRetryBoundary {
				return stepSamplingOutcome{kind: stepSamplingRetryBoundary}, nil
			}

			// Re-check preemption after credential resolution before consuming modelCalls or writing pending attempt.
			if d.isCancelled() {
				return stepSamplingOutcome{kind: stepSamplingCancelled}, nil
			}
			if d.isInterrupted() {
				return stepSamplingOutcome{kind: stepSamplingRetryBoundary}, nil
			}
			if err := d.quotaTracker.CheckTurnDuration(getTurnDurationMS()); err != nil {
				return stepSamplingOutcome{}, err
			}

			var liveLimits definitions.ProfileLimits
			_ = d.core.WithState(context.Background(), func(st *host.SessionState) error {
				liveLimits = st.EffectiveLimits(profile)
				return nil
			})

			// Increment maxTurnModelCalls immediately before committing attempt:<ref>:<k>.
			d.quotaTracker.IncModelCalls()

			startedAt := util.NowISO()
			committedAttempt := false
			err = d.core.WithState(ctx, func(st *host.SessionState) error {
				if st.IsConversationClosedOrClosing(d.cid) {
					return nil
				}
				attRec := map[string]any{
					"requestRef":     reqRef,
					"number":         attemptNumber,
					"status":         "pending",
					"conversationId": d.cid,
					"turnId":         turnID,
					"purpose":        "turn",
					"model":          stepBuilt.ModelKey,
					"createdAt":      startedAt,
				}
				if attemptNumber == 1 {
					reqRec := buildDurableRequestRecord(
						reqRef,
						d.cid,
						turnID,
						requestID,
						stepBuilt,
						startedAt,
					)
					_, err := d.core.CommitAccountingChangesLocked(st, []storage.Change{
						requestChange(reqRef, reqRec),
						attemptChange(reqRef, attemptNumber, attRec),
					})
					if err != nil {
						return err
					}
				} else {
					if _, err := d.core.CommitAccountingChangesLocked(st, []storage.Change{
						attemptChange(reqRef, attemptNumber, attRec),
					}); err != nil {
						return err
					}
				}
				committedAttempt = true
				return nil
			})
			if err != nil {
				return stepSamplingOutcome{}, err
			}
			if !committedAttempt {
				return stepSamplingOutcome{kind: stepSamplingCancelled}, nil
			}

			// Build attempt-scoped context with secret & live streamIdleTimeoutMs.
			attemptReq := stepBuilt.WireRequest
			attemptReq.Credential = secret
			if liveLimits.StreamIdleTimeoutMS != nil {
				attemptReq.StreamIdleTimeoutMS = *liveLimits.StreamIdleTimeoutMS
			}

			attemptCtx, attemptCancel := context.WithCancelCause(ctx)
			d.setActiveStreamCancel(attemptCancel)

			var (
				partialUsage llm.PartialUsage
				hadDelta     atomic.Bool
				dt           deltaTracker
			)
			partialBuf := records.NewPartialOutputBuffer(reqRef, int(attemptNumber))
			onDelta := func(ev wire.ModelEvent) {
				switch ev.Kind {
				case wire.EventUsage:
					if ev.Usage != nil {
						partialUsage.Record(ev.Usage, ev.FinalFields)
					}
				case wire.EventTextDelta, wire.EventReasoningDelta:
					if ev.Text == "" {
						return
					}
					kind := "text"
					if ev.Kind == wire.EventReasoningDelta {
						kind = "reasoning"
					}
					var explicitIdx *uint64
					if ev.BlockIndex >= 0 {
						bi := uint64(ev.BlockIndex)
						explicitIdx = &bi
					}
					blockIdx, seq := dt.next(kind, explicitIdx)
					hadDelta.Store(true)
					partialBuf.Push(kind, blockIdx, ev.Text)
					if !d.core.HasWatchSubscribersFor("delta") {
						return
					}
					d.core.EmitTransientIfOpen(map[string]any{
						"type":           "delta",
						"conversationId": d.cid,
						"turnId":         turnID,
						"requestRef":     reqRef,
						"attempt":        attemptNumber,
						"kind":           kind,
						"blockIndex":     blockIdx,
						"text":           ev.Text,
						"sequence":       seq,
					})
				}
			}

			type attemptCallRes struct {
				out *llm.AttemptOutcome
				err error
			}
			resCh := make(chan attemptCallRes, 1)
			t0 := util.CurrentClock().Now()
			go func() {
				var (
					out     llm.AttemptOutcome
					callErr error
				)
				func() {
					defer func() {
						if r := recover(); r != nil {
							callErr = errors.NewService("internal-error", 500, fmt.Sprintf("model attempt panicked: %v", r), nil)
						}
					}()
					out, callErr = llm.RunModelAttempt(attemptCtx, proto, attemptReq, onDelta)
				}()
				cp := out
				resCh <- attemptCallRes{out: &cp, err: callErr}
			}()

			doneCh := make(chan struct{})
			var callRes attemptCallRes
			go func() {
				callRes = <-resCh
				close(doneCh)
			}()

			waitErr := d.quotaTracker.WaitForWorkWithTurnDuration(
				ctx,
				doneCh,
				getTurnDurationMS,
				d.cancelCh(),
				d.interruptCh(),
			)
			if waitErr != nil {
				attemptCancel(waitErr)
				<-doneCh
			}
			d.clearActiveStreamCancel(attemptCancel)
			attemptCancel(nil)

			// Record model latency on schedulingTurn if active.
			if sturn := d.currentSchedulingTurn(); sturn != nil {
				latencyMS := float64(max(int64(0), util.CurrentClock().Now().Sub(t0).Milliseconds()))
				sturn.RecordModelLatency(latencyMS)
			}

			// Extract best available usage/finalFields (confirmed from outcome if succeeded, else merge partialUsage).
			snapUsage := func() (wire.Usage, []string) {
				if callRes.out != nil && callRes.err == nil {
					return callRes.out.Usage, callRes.out.FinalFields
				}
				if callRes.out != nil {
					partialUsage.Record(&callRes.out.Usage, callRes.out.FinalFields)
				}
				return partialUsage.Snapshot()
			}

			// Strict preemption order: cancel > interrupt > turnDurationMs > model error!
			// Evaluate `IsConversationClosing` (acquires `SessionCore.mu`) BEFORE `isCancelled()`
			// so a cancel armed while waiting on the state lock is observed immediately.
			isClosing := d.core.IsConversationClosing(d.cid)
			if isClosing || d.isCancelled() || (waitErr != nil && errors.IsCode(waitErr, "cancelled")) {
				if d.core.IsClosedOrClosing() {
					d.ClearCancelledPartialOutput()
				} else {
					d.setCancelledPartialOutput(turnID, partialBuf.Finalize())
				}
				u, ff := snapUsage()
				_, _ = d.recordAttemptTerminal(reqRef, attemptNumber, turnID, stepBuilt.ModelKey, startedAt, "cancelled", "cancelled", nil, u, ff, false)
				return stepSamplingOutcome{kind: stepSamplingCancelled}, nil
			}
			if d.isInterrupted() || (waitErr != nil && errors.IsCode(waitErr, "interrupted")) {
				d.ClearCancelledPartialOutput()
				u, ff := snapUsage()
				_, _ = d.recordAttemptTerminal(reqRef, attemptNumber, turnID, stepBuilt.ModelKey, startedAt, "cancelled", "interrupted", nil, u, ff, true)
				return stepSamplingOutcome{kind: stepSamplingRetryBoundary}, nil
			}
			if waitErr != nil && errors.IsCode(waitErr, "turn-duration-exceeded") {
				d.ClearCancelledPartialOutput()
				u, ff := snapUsage()
				_, _ = d.recordAttemptTerminal(reqRef, attemptNumber, turnID, stepBuilt.ModelKey, startedAt, "failed", "turn-duration-exceeded", nil, u, ff, false)
				return stepSamplingOutcome{}, waitErr
			}
			if err := d.quotaTracker.CheckTurnDuration(getTurnDurationMS()); err != nil {
				d.ClearCancelledPartialOutput()
				u, ff := snapUsage()
				_, _ = d.recordAttemptTerminal(reqRef, attemptNumber, turnID, stepBuilt.ModelKey, startedAt, "failed", "turn-duration-exceeded", nil, u, ff, false)
				return stepSamplingOutcome{}, err
			}

			if callRes.err == nil && callRes.out != nil {
				outcome = callRes.out
				succeededAttemptNo = attemptNumber
				succeededStartedAt = startedAt
				finalBuilt = stepBuilt
				succeededPartialBuf = partialBuf
				break overflowLoop
			}

			d.ClearCancelledPartialOutput()

			modelErr := callRes.err
			if modelErr == nil {
				modelErr = errors.NewModel("model-error", false, "empty attempt outcome", nil)
			}
			u, ff := snapUsage()
			errCode, sanitizedDetails, _ := classifyAttemptError(modelErr)
			failedCommitSeq, attemptCommitted := d.recordAttemptTerminal(
				reqRef,
				attemptNumber,
				turnID,
				stepBuilt.ModelKey,
				startedAt,
				"failed",
				errCode,
				sanitizedDetails,
				u,
				ff,
				false,
			)
			if !attemptCommitted {
				return stepSamplingOutcome{kind: stepSamplingCancelled}, nil
			}

			// Preemption & close guard strictly BEFORE policy evaluation.
			if d.isCancelled() {
				return stepSamplingOutcome{kind: stepSamplingCancelled}, nil
			}
			if d.isInterrupted() {
				return stepSamplingOutcome{kind: stepSamplingRetryBoundary}, nil
			}
			if err := d.quotaTracker.CheckTurnDuration(getTurnDurationMS()); err != nil {
				return stepSamplingOutcome{}, err
			}

			me, isModelErr := errors.AsModelError(modelErr)
			if !isModelErr {
				return stepSamplingOutcome{}, modelErr
			}

			// Snapshot effective limits, session ID, and ModelErrorPolicy under short lock,
			// then release SessionCore.mu BEFORE invoking ModelErrorPolicyFn.
			var (
				convClosed       bool
				curLimits        definitions.ProfileLimits
				sessionID        string
				modelErrorPolicy errorpolicy.ModelErrorPolicy
			)
			if stErr := d.core.WithState(context.Background(), func(st *host.SessionState) error {
				if st.IsConversationClosedOrClosing(d.cid) {
					convClosed = true
					return nil
				}
				curLimits = st.EffectiveLimits(profile)
				sessionID = st.SessionID
				modelErrorPolicy = st.ModelErrorPolicy
				return nil
			}); stErr != nil || convClosed {
				return stepSamplingOutcome{kind: stepSamplingCancelled}, nil
			}

			hasModelBudget := d.quotaTracker.HasModelCallBudget(curLimits)
			didDelta := hadDelta.Load()

			providerID := stepBuilt.ProviderID
			if providerID == "" {
				if pid, _, ok := definitions.SplitModel(stepBuilt.ModelKey); ok {
					providerID = pid
				}
			}
			wireProto := errorpolicy.ModelProtocol(cmp.Or(strField(stepBuilt.Provider, "type"), string(errorpolicy.ModelProtocolChatCompletions)))
			profileID := ""
			if profile != nil {
				profileID = profile.ID
			}
			if profileID == "" {
				profileID = strField(conv, "profileKey")
			}

			evalRes := errorpolicy.Evaluate(errorpolicy.EvaluateInput{
				Policy:             modelErrorPolicy,
				RetryPolicy:        retryPolicy,
				SessionID:          sessionID,
				ConversationID:     d.cid,
				TurnID:             turnID,
				ProfileID:          profileID,
				Purpose:            errorpolicy.ModelErrorPurposeTurn,
				RequestRef:         reqRef,
				Model:              stepBuilt.ModelKey,
				ProviderID:         providerID,
				Protocol:           wireProto,
				AttemptNumber:      attemptNumber,
				HadDelta:           didDelta,
				OverflowCompacted:  overflowRetried,
				CompactionEnabled:  compactionEnabled,
				HasModelCallBudget: hasModelBudget,
				RemainingTurnFn: func() (time.Duration, bool) {
					return d.quotaTracker.RemainingDuration(getTurnDurationMS())
				},
				Error: me,
			})

			// Re-check preemption after unlocked policy evaluation before acting on decision.
			if d.isCancelled() {
				return stepSamplingOutcome{kind: stepSamplingCancelled}, nil
			}
			if d.isInterrupted() {
				return stepSamplingOutcome{kind: stepSamplingRetryBoundary}, nil
			}

			switch evalRes.Kind {
			case errorpolicy.OutcomePolicyError:
				return stepSamplingOutcome{}, evalRes.PolicyErr

			case errorpolicy.OutcomeTurnDurationExceeded:
				return stepSamplingOutcome{}, d.turnDurationExceededErr(getTurnDurationMS)

			case errorpolicy.OutcomeCompactAndRetry:
				// Single-shot `BlockingCompact` recovery with fresh request:<newRef>.
				if err := d.quotaTracker.CheckTurnDuration(getTurnDurationMS()); err != nil {
					return stepSamplingOutcome{}, err
				}
				overflowRetried = true
				d.setPhase(PhaseBlockingCompact)

				// Compare against the CompactionCoveredThroughSeq ACTUALLY used when stepBuilt
				// built the failed request (so if background compaction committed while the
				// request was in flight, we still retry once against the newer view!).
				prevCoveredSeq := stepBuilt.CompactionCoveredThroughSeq
				liveCoveredSeq := func() uint64 {
					var cov uint64
					_ = d.core.WithState(context.Background(), func(st *host.SessionState) error {
						if cv := loadActiveCompactionView(st.Journal.WorkingSet(), d.cid); cv != nil {
							cov = cv.CoveredThroughSeq
						}
						return nil
					})
					return cov
				}

				var compRes CompactResult
				if liveCoveredSeq() <= prevCoveredSeq {
					rem, bounded := d.quotaTracker.RemainingDuration(getTurnDurationMS())
					var (
						compactCtx    context.Context
						compactCancel context.CancelFunc
					)
					if bounded {
						compactCtx, compactCancel = context.WithTimeout(ctx, rem)
					} else {
						compactCtx, compactCancel = context.WithCancel(ctx)
					}
					compRes, _ = d.host.Compactor().RunBlocking(
						compactCtx,
						d.core,
						d.cid,
						d.cancelCh(),
						d.interruptCh(),
						func() bool {
							return liveCoveredSeq() <= prevCoveredSeq
						},
					)
					compactCancel()
				}

				// Preemption precedence BEFORE inspecting compRes.Compacted / live view.
				if d.isCancelled() {
					return stepSamplingOutcome{kind: stepSamplingCancelled}, nil
				}
				if d.isInterrupted() {
					return stepSamplingOutcome{kind: stepSamplingRetryBoundary}, nil
				}
				if err := d.quotaTracker.CheckTurnDuration(getTurnDurationMS()); err != nil {
					return stepSamplingOutcome{}, err
				}

				if compRes.Compacted || liveCoveredSeq() > prevCoveredSeq {
					var postLimits definitions.ProfileLimits
					_ = d.core.WithState(context.Background(), func(st *host.SessionState) error {
						postLimits = st.EffectiveLimits(profile)
						return nil
					})
					if d.quotaTracker.HasModelCallBudget(postLimits) {
						rebuilt, rErr := d.buildStepPayload(ctx, turnID, schedulingEnabled, pinnedCore, profile)
						if rErr == nil && !rebuilt.Budget.IsOverBudget {
							stepBuilt = rebuilt
							d.setPhase(PhaseSampling)
							continue overflowLoop
						}
					}
				}
				return stepSamplingOutcome{}, modelErr

			case errorpolicy.OutcomeRetry:
				delayMS := evalRes.DelayMS

				// Emit `attempt_retry` strictly AFTER failed attempt commits (so partial usage precedes it),
				// carrying the real failed ModelError code and bounded PublicDiagnostics.
				if failedCommitSeq > 0 {
					retryEv := sideband.BuildAttemptRetryEvent(
						failedCommitSeq,
						d.cid,
						turnID,
						reqRef,
						"turn",
						stepBuilt.ModelKey,
						attemptNumber,
						retryPolicy.MaxAttempts,
						delayMS,
						me.Code,
						didDelta,
						me.Details,
					)
					d.core.EmitTransientIfOpen(retryEv)
				}

				// Backoff sleep with 0ms preemption (cancel > interrupt > turnDurationMs).
				if delayMS > 0 {
					sleepDone := make(chan struct{})
					var timer *time.Timer
					var timerCh <-chan time.Time
					dur := util.SafeDurationMS(delayMS)
					if _, isSys := util.CurrentClock().(util.SystemClock); isSys {
						timer = time.NewTimer(dur)
						timerCh = timer.C
					} else {
						timerCh = util.CurrentClock().After(dur)
					}
					sleepStop := make(chan struct{})
					go func() {
						defer close(sleepDone)
						select {
						case <-timerCh:
						case <-sleepStop:
						}
					}()
					sleepWaitErr := d.quotaTracker.WaitForWorkWithTurnDuration(
						ctx,
						sleepDone,
						getTurnDurationMS,
						d.cancelCh(),
						d.interruptCh(),
					)
					close(sleepStop)
					stopTimer(timer)
					<-sleepDone
					if sleepWaitErr != nil {
						if errors.IsCode(sleepWaitErr, "cancelled") {
							return stepSamplingOutcome{kind: stepSamplingCancelled}, nil
						}
						if errors.IsCode(sleepWaitErr, "interrupted") {
							return stepSamplingOutcome{kind: stepSamplingRetryBoundary}, nil
						}
						return stepSamplingOutcome{}, sleepWaitErr
					}
				}

				// Armed cancel guard post-sleep: zero ghost `attempt:k+1` and zero leaked `modelCalls`!
				if d.isCancelled() {
					return stepSamplingOutcome{kind: stepSamplingCancelled}, nil
				}
				if d.isInterrupted() {
					return stepSamplingOutcome{kind: stepSamplingRetryBoundary}, nil
				}
				if err := d.quotaTracker.CheckTurnDuration(getTurnDurationMS()); err != nil {
					return stepSamplingOutcome{}, err
				}
				var postLimits definitions.ProfileLimits
				_ = d.core.WithState(context.Background(), func(st *host.SessionState) error {
					postLimits = st.EffectiveLimits(profile)
					return nil
				})
				if !d.quotaTracker.HasModelCallBudget(postLimits) {
					return stepSamplingOutcome{}, modelErr
				}

				attemptNumber++

			default:
				return stepSamplingOutcome{}, modelErr
			}
		}
	}

	// Normalize canonical blocks so storage/response.go invariant `text == blocksText(blocks)` ALWAYS holds.
	blocks := normalizeResultBlocks(outcome.Blocks, outcome.Text)
	text := outcome.Text

	if outcome.StopReason == "tools" && len(outcome.ToolCalls) == 0 {
		return stepSamplingOutcome{}, errors.InvalidStreamError("empty-tool-stop")
	}

	// Prepare tool batch entries off-lock (never embed > 1 MiB raw args into JSONL!).
	batchEntries := make([]BatchEntry, 0, len(outcome.ToolCalls))
	for _, tc := range outcome.ToolCalls {
		callRef := tools.NewCallRef()
		storedRaw, _, artRef, oversized, pErr := tools.PersistRawArguments(artifactsDir, tc.Arguments)
		if pErr != nil {
			return stepSamplingOutcome{}, pErr
		}
		batchEntries = append(batchEntries, BatchEntry{
			CallRef:               callRef,
			CallID:                tc.ID,
			Name:                  tc.Name,
			RawArguments:          tc.Arguments,
			PersistedRawArguments: storedRaw,
			RawArtifactRef:        artRef,
			IsOversized:           oversized,
			Def:                   finalBuilt.ByName[tc.Name],
			ToolFingerprint:       finalBuilt.ToolFingerprints[tc.Name],
		})
	}

	// Enforce maxTurnToolCalls BEFORE admitting tools, persisting succeeded attempt+usage first!
	if len(batchEntries) > 0 {
		if limitErr := d.quotaTracker.CheckToolBudget(limits, uint64(len(batchEntries))); limitErr != nil {
			_ = d.core.WithState(ctx, func(st *host.SessionState) error {
				if st.IsConversationClosedOrClosing(d.cid) {
					return nil
				}
				stamp := util.NowISO()
				rawReqVal, _ := st.Journal.GetRecord(records.RequestKey(reqRef))
				reqVal := asMap(rawReqVal)
				if reqVal == nil {
					reqVal = map[string]any{"requestRef": reqRef}
				} else {
					reqVal = cloneMap(reqVal)
				}
				reqVal["result"] = map[string]any{
					"text":   text,
					"blocks": blocks,
					"stop":   outcome.StopReason,
				}
				attRec := buildSucceededAttemptMap(
					reqRef, succeededAttemptNo, d.cid, turnID, finalBuilt.ModelKey,
					text, blocks, outcome.StopReason, outcome.Usage, outcome.FinalFields,
					succeededStartedAt, stamp,
				)
				_, cErr := d.core.CommitAccountingChangesLocked(st, []storage.Change{
					requestChange(reqRef, reqVal),
					attemptChange(reqRef, succeededAttemptNo, attRec),
				})
				return cErr
			})
			return stepSamplingOutcome{}, limitErr
		}
		d.quotaTracker.AddToolCalls(uint64(len(batchEntries)))
	}

	// Commit 1: request.result + attempt(succeeded) + assistant msg (+ running CallRecords when tools).
	committedStep := false
	err = d.core.WithState(ctx, func(st *host.SessionState) error {
		liveConv := st.GetConversation(d.cid)
		if liveConv == nil || st.IsConvRecordClosedOrClosing(d.cid, liveConv) || d.isCancelled() {
			return nil
		}
		stamp := util.NowISO()
		rawReqVal, err := st.Journal.GetRecord(records.RequestKey(reqRef))
		if err != nil {
			return err
		}
		reqVal := asMap(rawReqVal)
		if reqVal == nil {
			reqVal = map[string]any{"requestRef": reqRef}
		} else {
			reqVal = cloneMap(reqVal)
		}
		reqVal["result"] = map[string]any{
			"text":   text,
			"blocks": blocks,
			"stop":   outcome.StopReason,
		}

		msgIdx, _ := u64Field(liveConv, "messageCount")
		msgRec := map[string]any{
			"index":            msgIdx,
			"role":             "assistant",
			"model":            finalBuilt.ModelKey,
			"modelBindingHash": finalBuilt.ModelBindingHash,
			"content":          text,
			"blocks":           blocks,
			"responseRef":      reqRef,
			"turnId":           turnID,
			"requestId":        requestID,
			"createdAt":        stamp,
		}

		updConv := cloneMap(liveConv)
		updConv["messageCount"] = msgIdx + 1
		updConv["updatedAt"] = stamp

		attRec := buildSucceededAttemptMap(
			reqRef, succeededAttemptNo, d.cid, turnID, finalBuilt.ModelKey,
			text, blocks, outcome.StopReason, outcome.Usage, outcome.FinalFields,
			succeededStartedAt, stamp,
		)

		callChanges := make([]storage.Change, 0, len(batchEntries))
		for _, e := range batchEntries {
			callRec := map[string]any{
				"callRef":         e.CallRef,
				"callId":          e.CallID,
				"conversationId":  d.cid,
				"name":            e.Name,
				"rawArguments":    e.PersistedRawArguments,
				"prepared":        nil,
				"status":          string(CallStatusRunning),
				"replay":          tools.ReplayForTool(e.Def),
				"dispatchStarted": false,
				"turnId":          turnID,
				"requestId":       requestID,
				"createdAt":       stamp,
			}
			if e.ToolFingerprint != "" {
				callRec["toolFingerprint"] = e.ToolFingerprint
			}
			if e.IsOversized {
				callRec["argumentsOversized"] = true
			}
			if e.IsOversized || e.RawArtifactRef != "" {
				callRec["argumentsBytes"] = len(e.RawArguments)
			}
			if schedulingEnabled {
				callRec["schedule"] = map[string]any{
					"batchRef": reqRef,
					"callId":   e.CallID,
				}
			}
			callChanges = append(callChanges, tools.CallChange(callRec))
		}

		if len(batchEntries) > 0 {
			fixedOverhead := measureCommit1FixedOverhead(reqRef, reqVal, attRec, msgRec, updConv, batchEntries, callChanges, outcome.StopReason, blocks)
			incoming := make([]tools.IncomingToolCall, len(batchEntries))
			for i, e := range batchEntries {
				incoming[i] = tools.IncomingToolCall{
					RawArguments: e.RawArguments,
					IsOversized:  e.IsOversized,
					ArtifactRef:  e.RawArtifactRef,
				}
			}
			selectedArgs := tools.SelectMessageToolArguments(incoming, fixedOverhead)
			tcs := make([]any, len(batchEntries))
			for i, e := range batchEntries {
				tcs[i] = map[string]any{
					"id":        e.CallID,
					"callRef":   e.CallRef,
					"name":      e.Name,
					"arguments": selectedArgs[i],
				}
			}
			msgRec["toolCalls"] = tcs
		}

		changes := make([]storage.Change, 0, 4+len(callChanges))
		changes = append(changes,
			requestChange(reqRef, reqVal),
			attemptChange(reqRef, succeededAttemptNo, attRec),
			messageChange(d.cid, msgRec),
			conversationChange(updConv),
		)
		changes = append(changes, callChanges...)

		if _, err := d.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{
			EmitSafePoint: false,
		}); err != nil {
			return err
		}
		committedStep = true
		return nil
	})
	if err != nil {
		return stepSamplingOutcome{}, err
	}
	if !committedStep {
		if d.isCancelled() || d.core.IsConversationClosing(d.cid) {
			if d.core.IsClosedOrClosing() {
				d.ClearCancelledPartialOutput()
			} else {
				d.setCancelledPartialOutput(turnID, succeededPartialBuf.Finalize())
			}
			_, _ = d.recordAttemptTerminal(
				reqRef,
				succeededAttemptNo,
				turnID,
				finalBuilt.ModelKey,
				succeededStartedAt,
				"cancelled",
				"cancelled",
				nil,
				outcome.Usage,
				outcome.FinalFields,
				false,
			)
		} else {
			d.ClearCancelledPartialOutput()
		}
		return stepSamplingOutcome{kind: stepSamplingCancelled}, nil
	}
	d.ClearCancelledPartialOutput()

	if len(batchEntries) > 0 {
		return stepSamplingOutcome{
			kind:                 stepSamplingToolBatch,
			reqRef:               reqRef,
			batchEntries:         batchEntries,
			remainingInputTokens: finalBuilt.Budget.RemainingInputTokens,
			replyModel:           finalBuilt.ModelKey,
			replyBindingHash:     finalBuilt.ModelBindingHash,
		}, nil
	}
	return stepSamplingOutcome{
		kind:             stepSamplingReply,
		reqRef:           reqRef,
		replyText:        text,
		replyModel:       finalBuilt.ModelKey,
		replyBindingHash: finalBuilt.ModelBindingHash,
		replyBlocks:      blocks,
	}, nil
}

func (d *ConversationTurnDriver) resolveCredentialRaced(
	ctx context.Context,
	credRef string,
	getTurnDurationMS func() *uint64,
) (string, stepSamplingKind, error) {
	if credRef == "" {
		return "", stepSamplingReply, nil
	}
	type credRes struct {
		secret string
		err    error
	}
	ch := make(chan credRes, 1)
	credCtx, credCancel := context.WithCancel(ctx)
	defer credCancel()
	go func() {
		var (
			sec string
			err error
		)
		func() {
			defer func() {
				if r := recover(); r != nil {
					err = errors.NewService("invalid-credential", 503, fmt.Sprintf("credential resolver panicked: %v", r), map[string]any{"credentialRef": credRef})
				}
			}()
			sec, err = d.core.ResolveCredential(credCtx, credRef)
		}()
		ch <- credRes{secret: sec, err: err}
	}()

	doneCh := make(chan struct{})
	var res credRes
	go func() {
		res = <-ch
		close(doneCh)
	}()

	waitErr := d.quotaTracker.WaitForWorkWithTurnDuration(
		ctx,
		doneCh,
		getTurnDurationMS,
		d.cancelCh(),
		d.interruptCh(),
	)
	if waitErr != nil {
		credCancel()
		<-doneCh
		if errors.IsCode(waitErr, "cancelled") {
			return "", stepSamplingCancelled, nil
		}
		if errors.IsCode(waitErr, "interrupted") {
			return "", stepSamplingRetryBoundary, nil
		}
		return "", stepSamplingCancelled, waitErr
	}
	if res.err != nil {
		return "", stepSamplingCancelled, res.err
	}
	return res.secret, stepSamplingReply, nil
}

func (d *ConversationTurnDriver) turnDurationExceededErr(getTurnDurationMS func() *uint64) error {
	details := map[string]any{"actual": d.quotaTracker.ElapsedComputeMS()}
	if lim := getTurnDurationMS(); lim != nil {
		details["limit"] = *lim
	}
	return errors.NewService("turn-duration-exceeded", 408, "", details)
}

func (d *ConversationTurnDriver) recordAttemptTerminal(
	reqRef string,
	attemptNumber uint64,
	turnID string,
	modelKey string,
	startedAt string,
	status string,
	code string,
	errorDetails map[string]any,
	usage wire.Usage,
	finalFields []string,
	recordInterruptMarker bool,
) (uint64, bool) {
	var (
		seq       uint64
		committed bool
	)
	_ = d.core.WithState(context.Background(), func(st *host.SessionState) error {
		if st.IsConversationClosedOrClosing(d.cid) {
			return nil
		}
		stamp := util.NowISO()
		errObj := map[string]any{"code": code}
		if len(errorDetails) > 0 {
			errObj["details"] = errorDetails
		}
		attRec := map[string]any{
			"requestRef":     reqRef,
			"number":         attemptNumber,
			"status":         status,
			"conversationId": d.cid,
			"turnId":         turnID,
			"purpose":        "turn",
			"model":          modelKey,
			"error":          errObj,
			"createdAt":      startedAt,
			"finishedAt":     stamp,
		}
		if uMap := usageToMap(usage); len(uMap) > 0 {
			attRec["usage"] = uMap
		}
		if len(finalFields) > 0 {
			attRec["finalFields"] = finalFields
		}
		changes := make([]storage.Change, 0, 2)
		if recordInterruptMarker {
			changes = append(changes, storage.Change{
				ID: "directive-interrupt:" + reqRef + ":" + strconv.FormatUint(attemptNumber, 10),
				Value: map[string]any{
					"requestRef": reqRef,
					"attempt":    attemptNumber,
					"createdAt":  stamp,
				},
			})
		}
		changes = append(changes, attemptChange(reqRef, attemptNumber, attRec))
		batch, err := d.core.CommitAccountingChangesLocked(st, changes)
		if err != nil {
			return err
		}
		if batch != nil {
			seq = batch.Seq
		}
		committed = true
		return nil
	})
	return seq, committed
}

func classifyAttemptError(err error) (code string, sanitizedDetails map[string]any, retryAfterMS *uint64) {
	if me, ok := errors.AsModelError(err); ok {
		return me.Code, errors.PublicDiagnostics(me.Code, me.Details), me.RetryAfterMS
	}
	if se, ok := errors.AsServiceError(err); ok {
		if se.IsModelError {
			return se.Code, errors.PublicDiagnostics(se.Code, se.Details), se.RetryAfterMS
		}
		return se.Code, se.Details, se.RetryAfterMS
	}
	return "model-failed", nil, nil
}

func buildDurableRequestRecord(
	reqRef string,
	cid string,
	turnID string,
	requestID string,
	built *FrozenStepPayload,
	startedAt string,
) map[string]any {
	rec := map[string]any{
		"requestRef":     reqRef,
		"conversationId": cid,
		"turnId":         turnID,
		"purpose":        "turn",
		"owner": map[string]any{
			"conversationId": cid,
			"turnId":         turnID,
			"requestId":      requestID,
		},
		"model":                built.ModelKey,
		"providerId":           built.ProviderID,
		"modelBindingHash":     built.ModelBindingHash,
		"estimatedInputTokens": built.Budget.RawEstimate,
		"maxOutputTokens":      built.MaxOutputTokens,
		"announcedToolPool":    structToMap(built.AnnouncedToolPool),
		"toolFingerprints":     built.ToolFingerprints,
		"createdAt":            startedAt,
	}
	if built.Effort != nil && *built.Effort != "" {
		rec["effort"] = *built.Effort
	}
	if len(built.Layer7Notices) > 0 {
		notices := make([]any, len(built.Layer7Notices))
		for i, n := range built.Layer7Notices {
			item := map[string]any{
				"event":   n.Event,
				"content": n.Content,
			}
			if len(n.Meta) > 0 {
				item["meta"] = util.DeepCloneJSON(n.Meta)
			}
			notices[i] = item
		}
		rec["layer7Notices"] = notices
	}
	return rec
}

func buildSucceededAttemptMap(
	reqRef string,
	attemptNumber uint64,
	cid string,
	turnID string,
	modelKey string,
	text string,
	blocks []map[string]any,
	stop string,
	usage wire.Usage,
	finalFields []string,
	startedAt string,
	finishedAt string,
) map[string]any {
	att := map[string]any{
		"requestRef":     reqRef,
		"number":         attemptNumber,
		"status":         "succeeded",
		"responseRef":    reqRef,
		"conversationId": cid,
		"turnId":         turnID,
		"purpose":        "turn",
		"model":          modelKey,
		"text":           text,
		"blocks":         blocks,
		"stop":           stop,
		"createdAt":      startedAt,
		"finishedAt":     finishedAt,
	}
	if uMap := usageToMap(usage); len(uMap) > 0 {
		att["usage"] = uMap
	}
	if len(finalFields) > 0 {
		att["finalFields"] = finalFields
	}
	return att
}

func usageToMap(u wire.Usage) map[string]any {
	out := make(map[string]any, 5)
	if u.Input != nil {
		out["input"] = *u.Input
	}
	if u.Output != nil {
		out["output"] = *u.Output
	}
	if u.CacheRead != nil {
		out["cacheRead"] = *u.CacheRead
	}
	if u.CacheWrite != nil {
		out["cacheWrite"] = *u.CacheWrite
	}
	if u.Reasoning != nil {
		out["reasoning"] = *u.Reasoning
	}
	return out
}

func normalizeResultBlocks(blocks []map[string]any, text string) []map[string]any {
	if len(blocks) > 0 {
		out := make([]map[string]any, len(blocks))
		for i, b := range blocks {
			out[i] = cloneMap(b)
		}
		return out
	}
	if text == "" {
		return []map[string]any{}
	}
	return []map[string]any{
		{"type": "text", "text": text},
	}
}

func measureCommit1FixedOverhead(
	reqRef string,
	reqVal map[string]any,
	attRec map[string]any,
	msgRec map[string]any,
	updConv map[string]any,
	batchEntries []BatchEntry,
	callChanges []storage.Change,
	stop string,
	blocks []map[string]any,
) int {
	reqShell := cloneMap(reqVal)
	bodyBytes, _ := util.CanonicalJSONBytes(map[string]any{"blocks": blocks})
	if len(bodyBytes) > 8_192 {
		reqShell["result"] = map[string]any{"stop": stop}
		reqShell["resultBody"] = map[string]any{
			"artifactRef": "0000000000000000000000000000000000000000000000000000000000000000",
			"bytes":       len(bodyBytes),
		}
	} else {
		reqShell["result"] = map[string]any{"blocks": blocks, "stop": stop}
	}
	reqBytes := encodedChangeLen(requestChange(reqRef, reqShell))

	attShell := cloneMap(attRec)
	delete(attShell, "text")
	delete(attShell, "blocks")
	attBytes := encodedChangeLen(storage.Change{ID: "attempt:" + reqRef + ":1", Value: attShell})

	msgShell := cloneMap(msgRec)
	delete(msgShell, "content")
	delete(msgShell, "blocks")
	shellTCs := make([]any, len(batchEntries))
	for i, e := range batchEntries {
		shellTCs[i] = map[string]any{
			"id":        e.CallID,
			"callRef":   e.CallRef,
			"name":      e.Name,
			"arguments": "",
		}
	}
	msgShell["toolCalls"] = shellTCs
	msgBytes := encodedChangeLen(storage.Change{ID: "conv:x:msg:0", Value: msgShell})

	convBytes := encodedChangeLen(conversationChange(updConv))
	callsBytes := 0
	for _, ch := range callChanges {
		callsBytes += encodedChangeLen(ch) + 1
	}
	return reqBytes + attBytes + msgBytes + convBytes + callsBytes + 2_048
}

func encodedChangeLen(ch storage.Change) int {
	raw, err := util.MarshalNoEscape(ch)
	if err != nil {
		return 256
	}
	return len(raw)
}
