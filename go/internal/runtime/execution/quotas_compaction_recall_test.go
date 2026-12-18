package execution

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	rtcontext "github.com/LordCasser/solaris-agent/go/v2/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

func TestQuotas_Tier1TurnQuotaTrackerAndHitlClockFreeze(t *testing.T) {
	// Subtest 1: Deterministic fake clock + nested HitlWaitGuard excludes paused duration from budget.
	t.Run("HitlWaitGuardFreezesTurnDurationClock", func(t *testing.T) {
		clk := newTestFakeClock(time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC))
		restore := util.UseClock(clk)
		defer restore()

		limMS := uint64(1000)
		// Explicit timeout(null) override clears profile TurnDurationMS.
		if got := ResolveTurnDurationMS(map[string]any{"turnDurationMs": nil}, definitions.ProfileLimits{TurnDurationMS: &limMS}); got != nil {
			t.Fatalf("expected nil duration on explicit null override, got %d", *got)
		}
		if got := ResolveTurnDurationMS(map[string]any{}, definitions.ProfileLimits{TurnDurationMS: &limMS}); got == nil || *got != 1000 {
			t.Fatalf("expected fallback to profile 1000ms, got %v", got)
		}

		tr := NewTurnQuotaTracker()
		tr.ResetForFreshTurn()

		clk.Advance(400 * time.Millisecond)
		if err := tr.CheckTurnDuration(&limMS); err != nil {
			t.Fatalf("unexpected duration error at 400ms: %v", err)
		}

		// Freeze clock via two nested HITL guards and advance wall clock by 10s!
		g1 := tr.EnterHitlWait()
		g2 := tr.EnterHitlWait()
		clk.Advance(5 * time.Second)
		g1.Release() // Still frozen because g2 is active!
		clk.Advance(5 * time.Second)
		if err := tr.CheckTurnDuration(&limMS); err != nil {
			t.Fatalf("duration MUST remain frozen during nested HITL wait: %v", err)
		}
		g2.Release() // Unfreezes now!
		g2.Release() // Idempotent!

		// Advance 500ms active compute -> cumulative active = 900ms (< 1000ms).
		clk.Advance(500 * time.Millisecond)
		if err := tr.CheckTurnDuration(&limMS); err != nil {
			t.Fatalf("unexpected duration error at 900ms active compute: %v", err)
		}
		// Advance another 150ms -> 1050ms >= 1000ms -> breach!
		clk.Advance(150 * time.Millisecond)
		if err := tr.CheckTurnDuration(&limMS); !errors.IsCode(err, "turn-duration-exceeded") {
			t.Fatalf("expected turn-duration-exceeded at 1050ms, got %v", err)
		}
	})

	// Subtest 2: maxTurnToolCalls breach persists succeeded attempt + usage BEFORE failing turn!
	t.Run("MaxTurnToolCallsPersistsAttemptUsageBeforeFail", func(t *testing.T) {
		maxTools := uint64(1)
		h := newTestHarness(t, testHarnessOpts{
			rootProfileOpts: func(o *definitions.ProfileOptions) {
				o.Limits.MaxTurnToolCalls = &maxTools
			},
			handlers: []streamHandler{
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return toolCallsStream([]wire.ModelToolCall{
						{ID: "tc1", Name: "echo_tool", Arguments: `{"value":"a"}`},
						{ID: "tc2", Name: "echo_tool", Arguments: `{"value":"b"}`},
					}, 123, 45), nil
				},
			},
		})

		adm := h.SendUserMessage(t, "main", "call two tools", DirectiveFollowUp)
		h.WaitAllIdle(t, 5*time.Second)

		turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "failed" {
			t.Fatalf("turn status = %q, want failed", got)
		}
		errObj := mapField(turn, "error")
		if code := strField(errObj, "code"); code != "turn-tool-limit" {
			t.Fatalf("turn error code = %q, want turn-tool-limit (err=%v)", code, errObj)
		}

		// Verify the succeeded attempt + usage (123 + 45 = 168) was durably persisted before failing!
		var confirmed uint64
		if err := h.core.WithState(t.Context(), func(st *host.SessionState) error {
			var err error
			confirmed, err = st.Journal.ConfirmedSessionTokensLowerBound()
			return err
		}); err != nil {
			t.Fatalf("ConfirmedSessionTokensLowerBound: %v", err)
		}
		if confirmed != 168 {
			t.Fatalf("confirmed session tokens = %d, want 168 (succeeded attempt persisted before tool-limit fail)", confirmed)
		}
	})
}

func TestQuotas_Tier2Watchdogs(t *testing.T) {
	t.Run("ToolWatchdogHeartbeatAndTimeout", func(t *testing.T) {
		lim := uint64(80)
		wd := NewToolWatchdog(t.Context(), &lim)
		defer wd.Dispose()

		// Keep extending with Heartbeat past original 80ms deadline.
		for range 3 {
			time.Sleep(40 * time.Millisecond)
			if wd.TimedOut() {
				t.Fatalf("watchdog fired despite active heartbeats")
			}
			wd.Heartbeat()
		}

		// Stop heartbeating -> should fire 408 tool-timeout.
		select {
		case <-wd.Context().Done():
		case <-time.After(1 * time.Second):
			t.Fatalf("watchdog failed to fire after heartbeat stopped")
		}
		if !wd.TimedOut() {
			t.Fatalf("expected TimedOut() == true")
		}
		if cause := context.Cause(wd.Context()); !errors.IsCode(cause, "tool-timeout") {
			t.Fatalf("cause = %v, want tool-timeout", cause)
		}
	})

	t.Run("StreamIdleWatchdogErrorShape", func(t *testing.T) {
		wd := NewStreamIdleWatchdog(t.Context(), 50)
		defer wd.Dispose()
		select {
		case <-wd.Context().Done():
		case <-time.After(1 * time.Second):
			t.Fatalf("stream idle watchdog did not fire")
		}
		if !wd.TimedOut() {
			t.Fatalf("expected TimedOut() == true")
		}
		me := wd.Error()
		if me.Code != "stream-idle-timeout" || !me.Retryable {
			t.Fatalf("unexpected ModelError: %+v", me)
		}
	})
}

func TestQuotas_Tier3SessionTokenQuotaPausedAndNullOverride(t *testing.T) {
	lim := uint64(100)
	h := newTestHarness(t, testHarnessOpts{
		maxSessionTokens: &lim,
		handlers: []streamHandler{
			// Step 1: consumes 80 + 30 = 110 tokens (>= 100 limit!) and calls echo_tool.
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return toolCallsStream([]wire.ModelToolCall{
					{ID: "tc1", Name: "echo_tool", Arguments: `{"value":"hi"}`},
				}, 80, 30), nil
			},
			// Step 2 (runs only after host lifts maxSessionTokens to null and resumes):
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return textReplyStream("resumed after quota lifted", 20, 10), nil
			},
		},
	})

	adm := h.SendUserMessage(t, "main", "do work", DirectiveFollowUp)
	h.WaitAllIdle(t, 5*time.Second)

	// Conversation must now be paused with pauseReason == quota_paused (NOT failed!).
	conv := h.GetConversation(t, "main")
	if got := strField(conv, "lifecycle"); got != string(records.LifecyclePaused) {
		t.Fatalf("lifecycle = %q, want paused", got)
	}
	if got := strField(conv, "pauseReason"); got != string(records.PauseReasonQuotaPaused) {
		t.Fatalf("pauseReason = %q, want quota_paused", got)
	}

	// Lift maxSessionTokens via explicit null override on session:meta and resume turn.
	var resOutcome ResumeOutcome
	if err := h.core.WithState(t.Context(), func(st *host.SessionState) error {
		rawMeta, _ := st.Journal.WorkingSet()[records.SessionMetaKey].(map[string]any)
		updMeta := cloneMap(rawMeta)
		updMeta["maxSessionTokens"] = nil
		updMeta["updatedAt"] = util.NowISO()
		if _, err := dCommitHelper(h.core, st, []storage.Change{{ID: records.SessionMetaKey, Value: updMeta}}); err != nil {
			return err
		}
		var err error
		resOutcome, err = h.DriverFor("main").CommitPausedResumeLocked(st, ResumeOptions{RequestID: util.NewUUID()})
		return err
	}); err != nil {
		t.Fatalf("lift quota & resume: %v", err)
	}
	resOutcome.Launch()
	h.WaitAllIdle(t, 5*time.Second)

	turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
	if got := strField(turn, "status"); got != "completed" {
		t.Fatalf("post-resume turn status = %q, want completed (turn=%#v)", got, turn)
	}
	if got := strField(turn, "output"); got != "resumed after quota lifted" {
		t.Fatalf("post-resume output = %q", got)
	}

	// Verify 503 corrupt-session propagation when an attempt record is malformed!
	var checkErr error
	_ = h.core.WithState(t.Context(), func(st *host.SessionState) error {
		rawMeta, _ := st.Journal.WorkingSet()[records.SessionMetaKey].(map[string]any)
		updMeta := cloneMap(rawMeta)
		updMeta["maxSessionTokens"] = uint64(500)
		_, _ = h.core.CommitAccountingChangesLocked(st, []storage.Change{
			{ID: records.SessionMetaKey, Value: updMeta},
			{ID: "attempt:badref:1", Value: map[string]any{"requestRef": "badref", "number": 1, "status": "bogus-status"}},
		})
		prof, _ := h.core.GetProfileLocked(st, "root")
		_, _, _, checkErr = CheckSessionTokenQuotaLocked(st, prof)
		return nil
	})
	if !errors.IsCode(checkErr, "corrupt-session") {
		t.Fatalf("expected 503 corrupt-session propagation on malformed attempt, got %v", checkErr)
	}
}

func dCommitHelper(core *host.SessionCore, st *host.SessionState, changes []storage.Change) (*storage.CommitBatch, error) {
	return core.CommitWithTimelineLocked(st, changes, host.CommitOptions{})
}

func TestCompactor_ManualValidationPreemptionSingleflightAndErrors(t *testing.T) {
	// Subtest 1: Empty units -> noop(no-units) with ZERO LLM calls.
	t.Run("EmptyUnitsNoopZeroModelCalls", func(t *testing.T) {
		h := newTestHarness(t, testHarnessOpts{
			rootProfileOpts: func(o *definitions.ProfileOptions) {
				o.Context = &definitions.ContextOptions{
					Compaction: &definitions.CompactionOptions{Prompt: "Compact."},
				}
			},
		})
		res, err := h.compactor.CompactNow(t.Context(), h.core, "main", nil)
		if err != nil {
			t.Fatalf("CompactNow: %v", err)
		}
		if res.Compacted || res.Reason != "no-units" {
			t.Fatalf("got %+v, want Compacted=false Reason=no-units", res)
		}
		if got := h.proto.RequestCount(); got != 0 {
			t.Fatalf("model calls = %d, want 0", got)
		}
	})

	// Subtest 2: Manual option validation fails BEFORE preempting in-flight background compaction or emitting compaction_started;
	// then differing manual focus preempts background compaction; identical manual call reuses singleflight!
	t.Run("PreValidationPreemptionAndSingleflightReuse", func(t *testing.T) {
		bgStarted := make(chan struct{})
		bgRelease := make(chan struct{})
		manualStarted := make(chan struct{})
		manualRelease := make(chan struct{})
		var compCalls atomic.Int32

		validPlan := func(summary string) wire.ModelStream {
			plan := map[string]any{
				"spans": []any{
					map[string]any{
						"action":        "compact",
						"startUnitId":   "u_1",
						"endUnitId":     "u_2",
						"summary":       summary,
						"preservedRefs": []any{},
					},
				},
			}
			raw, _ := json.Marshal(plan)
			return textReplyStream(string(raw), 50, 20)
		}

		h := newTestHarness(t, testHarnessOpts{
			rootProfileOpts: func(o *definitions.ProfileOptions) {
				o.Context = &definitions.ContextOptions{
					Compaction: &definitions.CompactionOptions{Prompt: "Compact carefully."},
				}
			},
			handlers: []streamHandler{
				// Turn 1: create substantial units u_1, u_2.
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream(strings.Repeat("substantial turn one history payload ", 50), 100, 250), nil
				},
				// Compaction call 1 (background): blocks until cancelled (preempted).
				func(ctx context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					compCalls.Add(1)
					close(bgStarted)
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-bgRelease:
						return validPlan("bg summary"), nil
					}
				},
				// Compaction call 2 (manual with focus): blocks until released so second concurrent manual call joins it!
				func(ctx context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					compCalls.Add(1)
					close(manualStarted)
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-manualRelease:
						return validPlan("focused manual summary"), nil
					}
				},
			},
		})

		h.SendUserMessage(t, "main", "seed turn", DirectiveFollowUp)
		h.WaitAllIdle(t, 5*time.Second)

		if launched := h.compactor.TriggerBackground(h.core, "main"); !launched {
			t.Fatalf("expected TriggerBackground to launch")
		}
		<-bgStarted

		// Invalid manual effort MUST fail BEFORE preempting running background compaction!
		badEffort := "nonexistent-effort"
		if _, err := h.compactor.CompactNow(t.Context(), h.core, "main", &CompactOptions{Effort: &badEffort}); !errors.IsCode(err, "effort-not-allowed") {
			t.Fatalf("expected effort-not-allowed, got %v", err)
		}
		// Background compaction must STILL be running!
		if !h.compactor.IsRunning("main") {
			t.Fatalf("invalid manual options preempted background compaction!")
		}

		// Now launch TWO concurrent manual compactions with identical custom focus -> preempts bg, second joins first!
		type resErr struct {
			res CompactResult
			err error
		}
		ch1 := make(chan resErr, 1)
		ch2 := make(chan resErr, 1)
		opts := &CompactOptions{Focus: "keep errors", HasFocus: true}
		go func() {
			r, e := h.compactor.CompactNow(t.Context(), h.core, "main", opts)
			ch1 <- resErr{r, e}
		}()
		<-manualStarted
		go func() {
			r, e := h.compactor.CompactNow(t.Context(), h.core, "main", opts)
			ch2 <- resErr{r, e}
		}()
		// Give goroutine 2 a moment to enter singleflight wait, then release.
		time.Sleep(30 * time.Millisecond)
		close(manualRelease)

		r1 := <-ch1
		r2 := <-ch2
		if r1.err != nil || r2.err != nil {
			t.Fatalf("manual compact errors: r1=%v, r2=%v", r1.err, r2.err)
		}
		if !r1.res.Compacted || !r2.res.Compacted {
			t.Fatalf("expected both callers to see Compacted=true: r1=%+v r2=%+v", r1.res, r2.res)
		}
		if !r2.res.ReusedInFlight && !r1.res.ReusedInFlight {
			t.Fatalf("expected one concurrent caller to report ReusedInFlight=true: r1=%+v r2=%+v", r1.res, r2.res)
		}
		if got := compCalls.Load(); got != 2 {
			t.Fatalf("compaction model calls = %d, want 2 (1 preempted bg + 1 shared manual)", got)
		}
		h.WaitAllIdle(t, 5*time.Second)
	})

	// Subtest 3: Automatic compaction omitted when Profile.Context.Compaction == nil.
	t.Run("OmittedWhenProfileCompactionNil", func(t *testing.T) {
		h := newTestHarness(t, testHarnessOpts{
			handlers: []streamHandler{
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("reply without compaction config", 50, 10), nil
				},
			},
		})
		h.SendUserMessage(t, "main", "hi", DirectiveFollowUp)
		h.WaitAllIdle(t, 5*time.Second)
		if launched := h.compactor.TriggerBackground(h.core, "main"); launched {
			t.Fatalf("expected TriggerBackground=false when Profile.Context.Compaction == nil")
		}
	})

	// Subtest 4: Single-unit overflow -> 0 model calls + compaction_settled(failed, compaction-input-too-large).
	t.Run("SingleUnitOverflowZeroModelCalls", func(t *testing.T) {
		h := newTestHarness(t, testHarnessOpts{
			contextTokens:   2_200,
			maxOutputTokens: 1_800, // Very small available input budget (~400 tokens)!
			rootProfileOpts: func(o *definitions.ProfileOptions) {
				o.Context = &definitions.ContextOptions{
					Compaction: &definitions.CompactionOptions{Prompt: "Compact."},
				}
			},
			handlers: []streamHandler{
				// Seed a single giant user+assistant turn that exceeds 400 tokens by itself.
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream(strings.Repeat("oversized single unit payload ", 250), 100, 500), nil
				},
			},
		})
		// Inject a huge user message directly into history (simulating a single huge unit) so we bypass sampling pre-send gate.
		stamp := util.NowISO()
		if err := h.core.WithState(t.Context(), func(st *host.SessionState) error {
			conv := st.GetConversation("main")
			conv["messageCount"] = uint64(1)
			conv["updatedAt"] = stamp
			msg0 := map[string]any{
				"index":     uint64(0),
				"role":      "user",
				"content":   strings.Repeat("massive uncompactable single unit content ", 300),
				"createdAt": stamp,
			}
			_, err := h.core.CommitWithTimelineLocked(st, []storage.Change{
				messageChange("main", msg0),
				conversationChange(conv),
			}, host.CommitOptions{})
			return err
		}); err != nil {
			t.Fatalf("seed giant unit: %v", err)
		}

		res, err := h.compactor.CompactNow(t.Context(), h.core, "main", nil)
		if err != nil {
			t.Fatalf("CompactNow: %v", err)
		}
		if res.Compacted || res.Reason != "compaction-input-too-large" {
			t.Fatalf("got %+v, want Compacted=false Reason=compaction-input-too-large", res)
		}
		if got := h.proto.RequestCount(); got != 0 {
			t.Fatalf("expected 0 model calls on single-unit overflow, got %d", got)
		}
		settled := h.watch.TransientEventsOfType("compaction_settled")
		if len(settled) == 0 || strField(settled[len(settled)-1], "reason") != "compaction-input-too-large" {
			t.Fatalf("expected compaction_settled with compaction-input-too-large, got %v", settled)
		}
	})
}

func TestRecallContext_RangePreservesEventsTightBudgetFoldsWithoutLLMOrP1(t *testing.T) {
	// Subtest 1: Pure local Range mode (0 LLM calls) preserving native role:"event" + event fields
	// on compacted units, plus inverted range rejection (400 invalid-arguments).
	t.Run("RangePreservesNativeEventAndRejectsInvertedRange", func(t *testing.T) {
		h := newTestHarness(t, testHarnessOpts{})
		stamp := util.NowISO()
		if err := h.core.WithState(t.Context(), func(st *host.SessionState) error {
			conv := st.GetConversation("main")
			conv["messageCount"] = uint64(3)
			conv["activeCompactionViewId"] = "cv_1"
			conv["updatedAt"] = stamp
			m0 := map[string]any{"index": uint64(0), "role": "user", "content": "first question", "createdAt": stamp}
			m1 := map[string]any{"index": uint64(1), "role": "event", "event": records.EventRouteHandoff, "content": "switched model", "createdAt": stamp}
			m2 := map[string]any{"index": uint64(2), "role": "assistant", "content": "first answer", "createdAt": stamp}
			view := records.CompactionViewRecord{
				ViewID:                 "cv_1",
				ConversationID:         "main",
				CoveredThroughMsgIndex: 2,
				Entries: []records.CompactionViewEntry{
					{
						Kind:          "compact",
						SummaryID:     "c_1",
						StartUnitID:   "u_1",
						EndUnitID:     "u_3",
						StartMsgIndex: 0,
						EndMsgIndex:   2,
						Summary:       "compacted",
						UnitRanges: []records.CompactionUnitRange{
							{UnitID: "u_1", StartMsgIndex: 0, EndMsgIndex: 0},
							{UnitID: "u_2", StartMsgIndex: 1, EndMsgIndex: 1},
							{UnitID: "u_3", StartMsgIndex: 2, EndMsgIndex: 2},
						},
					},
				},
				CreatedAt: stamp,
			}
			_, err := h.core.CommitWithTimelineLocked(st, []storage.Change{
				messageChange("main", m0),
				messageChange("main", m1),
				messageChange("main", m2),
				{ID: records.CompactionViewKey("main", "cv_1"), Value: view},
				conversationChange(conv),
			}, host.CommitOptions{})
			return err
		}); err != nil {
			t.Fatalf("seed messages: %v", err)
		}

		budgetIn := rtcontext.RecallBudgetInput{
			EffectiveToolLimit:   16_000,
			BatchSize:            1,
			RecallBatchCount:     1,
			RemainingInputTokens: 64_000,
		}

		// Inverted range u_3..u_1 -> 400 invalid-arguments.
		_, invErr := ExecuteRecallContext(t.Context(), h.core, "main", "call-inv", RecallArgs{
			Mode:        rtcontext.RecallModeRange,
			StartUnitID: "u_3",
			EndUnitID:   "u_1",
			Detail:      rtcontext.RecallDetailCompact,
		}, budgetIn)
		if !errors.IsCode(invErr, "invalid-arguments") {
			t.Fatalf("expected invalid-arguments for inverted range, got %v", invErr)
		}

		// Valid range u_1..u_3 -> pure local with 0 LLM calls preserving role:"event" & event field!
		rec, err := ExecuteRecallContext(t.Context(), h.core, "main", "call-ok", RecallArgs{
			Mode:        rtcontext.RecallModeRange,
			StartUnitID: "u_1",
			EndUnitID:   "u_3",
			Detail:      rtcontext.RecallDetailCompact,
		}, budgetIn)
		if err != nil {
			t.Fatalf("ExecuteRecallContext: %v", err)
		}
		if h.proto.RequestCount() != 0 {
			t.Fatalf("expected 0 LLM calls on pure local recall, calls=%d", h.proto.RequestCount())
		}
		if !strings.Contains(rec.Content, `"role":"event"`) || !strings.Contains(rec.Content, records.EventRouteHandoff) {
			t.Fatalf("expected range receipt to preserve native role:event + event field, got: %s", rec.Content)
		}
	})

	// Subtest 2: Tight terminal budget (2 KiB) folds huge archived message in Range mode with 0 LLM calls
	// and ZERO secondary p1. wrapping, while MessageSlice reads losslessly within budget.
	t.Run("TightBudgetFoldsCleanlyWithoutP1OrLLM", func(t *testing.T) {
		maxPage := 4_096
		h := newTestHarness(t, testHarnessOpts{
			contextTokens:   2_200,
			maxOutputTokens: 1_900,
			rootProfileOpts: func(o *definitions.ProfileOptions) {
				o.Context = &definitions.ContextOptions{
					Recall: &definitions.RecallConfig{
						MaxPageBytes: &maxPage,
					},
				}
			},
		})
		stamp := util.NowISO()
		bigContent := strings.Repeat("archived-log-entry-0123456789 ", 600) // ~18,000 bytes
		if err := h.core.WithState(t.Context(), func(st *host.SessionState) error {
			conv := st.GetConversation("main")
			conv["messageCount"] = uint64(1)
			conv["activeCompactionViewId"] = "cv_1"
			conv["updatedAt"] = stamp
			m0 := map[string]any{"index": uint64(0), "role": "user", "content": bigContent, "createdAt": stamp}
			view := records.CompactionViewRecord{
				ViewID:                 "cv_1",
				ConversationID:         "main",
				CoveredThroughMsgIndex: 0,
				Entries: []records.CompactionViewEntry{
					{
						Kind:          "compact",
						SummaryID:     "c_1",
						StartUnitID:   "u_1",
						EndUnitID:     "u_1",
						StartMsgIndex: 0,
						EndMsgIndex:   0,
						Summary:       "compacted huge message",
						UnitRanges: []records.CompactionUnitRange{
							{UnitID: "u_1", StartMsgIndex: 0, EndMsgIndex: 0},
						},
					},
				},
				CreatedAt: stamp,
			}
			_, err := h.core.CommitWithTimelineLocked(st, []storage.Change{
				messageChange("main", m0),
				{ID: records.CompactionViewKey("main", "cv_1"), Value: view},
				conversationChange(conv),
			}, host.CommitOptions{})
			return err
		}); err != nil {
			t.Fatalf("seed big message: %v", err)
		}

		// Tight remainingInputTokens=0 clamps effectiveRecallBudget to floorBytes (2048 B).
		rec, err := ExecuteRecallContext(t.Context(), h.core, "main", "call-tight", RecallArgs{
			Mode:        rtcontext.RecallModeRange,
			StartUnitID: "u_1",
			EndUnitID:   "u_1",
			Detail:      rtcontext.RecallDetailCompact,
		}, rtcontext.RecallBudgetInput{
			EffectiveToolLimit:   8_192,
			BatchSize:            1,
			RecallBatchCount:     1,
			RemainingInputTokens: 0,
		})
		if err != nil {
			t.Fatalf("ExecuteRecallContext tight budget: %v", err)
		}
		if h.proto.RequestCount() != 0 {
			t.Fatalf("expected 0 LLM calls, got %d", h.proto.RequestCount())
		}
		if util.SerializedInnerJSONBytes(rec.Content) > definitions.MinRecallMaxPageBytes {
			t.Fatalf("recall receipt exceeded floor budget 2048: got %d", util.SerializedInnerJSONBytes(rec.Content))
		}
		if strings.Contains(rec.Content, `"artifactRef":"p1.`) {
			t.Fatalf("v2.0.0 recall_context MUST NOT emit secondary p1. wrapping: %s", rec.Content)
		}
	})
}
