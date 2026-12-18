package execution

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

func TestReActLoop_TextReplyAndSafePoint(t *testing.T) {
	h := newTestHarness(t, testHarnessOpts{
		handlers: []streamHandler{
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return textReplyStream("hello from solaris go", 120, 24), nil
			},
		},
	})

	adm := h.SendUserMessage(t, "main", "hi", DirectiveFollowUp)
	h.WaitAllIdle(t, 5*time.Second)

	conv := h.GetConversation(t, "main")
	if got := strField(conv, "lifecycle"); got != string(records.LifecycleIdle) {
		t.Fatalf("lifecycle = %q, want idle", got)
	}
	turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
	if got := strField(turn, "status"); got != "completed" {
		t.Fatalf("turn status = %q, want completed (turn=%#v)", got, turn)
	}
	if got := strField(turn, "output"); got != "hello from solaris go" {
		t.Fatalf("turn output = %q, want hello from solaris go", got)
	}
	if got := strField(turn, "outputKind"); got != "reply" {
		t.Fatalf("turn outputKind = %q, want reply", got)
	}

	msgs := h.GetMessages(t, "main")
	if len(msgs) != 2 {
		t.Fatalf("len(msgs) = %d, want 2", len(msgs))
	}
	if strField(msgs[0], "role") != "user" || strField(msgs[1], "role") != "assistant" {
		t.Fatalf("unexpected roles: %v, %v", msgs[0]["role"], msgs[1]["role"])
	}

	// Verify transient delta and conversation_state events were emitted.
	deltas := h.watch.TransientEventsOfType("delta")
	if len(deltas) == 0 {
		t.Fatalf("expected >= 1 transient delta watch event")
	}
	states := h.watch.TransientEventsOfType("conversation_state")
	if len(states) == 0 {
		t.Fatalf("expected >= 1 transient conversation_state watch event")
	}

	// Verify session quiescence (IsPointReadyWithOverlayLocked).
	_ = h.core.WithState(t.Context(), func(st *host.SessionState) error {
		if !h.core.IsPointReadyWithOverlayLocked(st, nil) {
			t.Fatalf("expected session to be point-ready after turn completion")
		}
		return nil
	})
}

func TestReActLoop_MultiStepToolBatchAndSubmitTurnOutputExclusivity(t *testing.T) {
	h := newTestHarness(t, testHarnessOpts{
		rootProfileOpts: func(o *definitions.ProfileOptions) {
			o.Completion = definitions.CompletionPolicy{
				Mode: definitions.CompletionModeStrict,
				OutputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"answer": map[string]any{"type": "string"},
					},
					"required": []string{"answer"},
				},
			}
		},
		handlers: []streamHandler{
			// Step 1: Mix submit_turn_output with a sibling tool -> MUST reject entire batch with invalid-tool-batch!
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return toolCallsStream([]wire.ModelToolCall{
					{ID: "c1", Name: "echo_tool", Arguments: `{"value":"a"}`},
					{ID: "c2", Name: tools.SubmitTurnOutputToolName, Arguments: `{"answer":"premature"}`},
				}, 100, 20), nil
			},
			// Step 2: Run two parallel tools cleanly.
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return toolCallsStream([]wire.ModelToolCall{
					{ID: "c3", Name: "echo_tool", Arguments: `{"value":"first"}`},
					{ID: "c4", Name: "echo_tool", Arguments: `{"value":"second"}`},
				}, 150, 25), nil
			},
			// Step 3: Call submit_turn_output alone -> accepted contract settles turn!
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return toolCallsStream([]wire.ModelToolCall{
					{ID: "c5", Name: tools.SubmitTurnOutputToolName, Arguments: `{"answer":"final-ok"}`},
				}, 200, 30), nil
			},
		},
	})

	adm := h.SendUserMessage(t, "main", "solve strictly", DirectiveFollowUp)
	h.WaitAllIdle(t, 5*time.Second)

	turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
	if got := strField(turn, "status"); got != "completed" {
		t.Fatalf("turn status = %q, want completed (err=%v)", got, turn["error"])
	}
	outMap := mapField(turn, "output")
	if got := strField(outMap, "answer"); got != "final-ok" {
		t.Fatalf("turn output.answer = %q, want final-ok", got)
	}

	msgs := h.GetMessages(t, "main")
	foundInvalidBatch := false
	for _, m := range msgs {
		if strField(m, "role") == "tool" && strings.Contains(strField(m, "content"), "invalid-tool-batch") {
			foundInvalidBatch = true
			break
		}
	}
	if !foundInvalidBatch {
		t.Fatalf("expected invalid-tool-batch receipt when mixing submit_turn_output with sibling tool")
	}
}

func TestReActLoop_EmptyInterruptWuntracedPausePreservesHostFollowUp(t *testing.T) {
	inStep1 := make(chan struct{})
	releaseStep1 := make(chan struct{})

	h := newTestHarness(t, testHarnessOpts{
		handlers: []streamHandler{
			func(ctx context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				close(inStep1)
				select {
				case <-releaseStep1:
					return textReplyStream("late", 50, 10), nil
				case <-ctx.Done():
					return nil, errors.NewService("cancelled", 499, "interrupted", nil)
				}
			},
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return textReplyStream("resumed-and-done", 60, 15), nil
			},
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return textReplyStream("followup-done", 60, 15), nil
			},
		},
	})

	adm := h.SendUserMessage(t, "main", "long task", DirectiveFollowUp)
	<-inStep1

	// Queue a normal host followUp AND an empty interrupt([])!
	hostFollowUpReqID := util.NewUUID()
	drv := h.DriverFor("main")
	var intLaunch func()
	err := h.core.WithState(t.Context(), func(st *host.SessionState) error {
		if _, err := drv.SubmitFollowUpLocked(st, DirectiveAdmissionOptions{
			RequestID: hostFollowUpReqID,
			Behaviors: []map[string]any{{"type": "message", "content": "keep me queued"}},
		}); err != nil {
			return err
		}
		intRes, err := drv.SubmitInterruptLocked(st, DirectiveAdmissionOptions{
			RequestID: util.NewUUID(),
			Behaviors: nil, // Empty interrupt([]) -> POSIX WUNTRACED pause!
		})
		if err != nil {
			return err
		}
		intLaunch = intRes.Launch
		return nil
	})
	if err != nil {
		t.Fatalf("queue followUp + interrupt: %v", err)
	}
	if intLaunch != nil {
		intLaunch()
	}

	h.WaitAllIdle(t, 5*time.Second)

	conv := h.GetConversation(t, "main")
	if got := strField(conv, "lifecycle"); got != string(records.LifecyclePaused) {
		t.Fatalf("lifecycle = %q, want paused", got)
	}
	if got := strField(conv, "pauseReason"); got != string(records.PauseReasonUserInterrupt) {
		t.Fatalf("pauseReason = %q, want user_interrupt", got)
	}

	// Host followUp MUST still be queued in workingSet (NOT reclaimed by WUNTRACED pause!).
	_ = h.core.WithState(t.Context(), func(st *host.SessionState) error {
		rawPD, _ := st.Journal.GetRecord(records.PendingDirectiveKey("main", hostFollowUpReqID))
		pd := asMap(rawPD)
		if pd == nil || strField(pd, "status") != string(records.PendingDirectiveQueued) {
			t.Fatalf("expected host followUp to remain queued after empty interrupt pause, got %v", pd)
		}
		return nil
	})

	// Resume via CommitPausedResumeLocked -> completes original turn, then post-turn drains preserved host followUp!
	var resOutcome ResumeOutcome
	err = h.core.WithState(t.Context(), func(st *host.SessionState) error {
		var rErr error
		resOutcome, rErr = drv.CommitPausedResumeLocked(st, ResumeOptions{RequestID: util.NewUUID()})
		return rErr
	})
	if err != nil {
		t.Fatalf("CommitPausedResumeLocked: %v", err)
	}
	if resOutcome.TurnID != adm.Outcome.TurnID {
		t.Fatalf("resumed turnId = %q, want original %q", resOutcome.TurnID, adm.Outcome.TurnID)
	}
	resOutcome.Launch()
	h.WaitAllIdle(t, 5*time.Second)

	convAfter := h.GetConversation(t, "main")
	if got := strField(convAfter, "lifecycle"); got != string(records.LifecycleIdle) {
		t.Fatalf("post-resume lifecycle = %q, want idle", got)
	}
	// Both resumed turn AND queued host followUp turn must have executed!
	if got := h.proto.RequestCount(); got != 3 {
		t.Fatalf("model request count = %d, want 3 (aborted + resumed + drained followUp)", got)
	}
}

func TestReActLoop_RouteHandoffSingleAtomicEventMidToolLoop(t *testing.T) {
	inTool := make(chan struct{})
	releaseTool := make(chan struct{})
	boolTrue := true
	gatedTool, err := definitions.DefineTool(definitions.ToolOptions{
		Name:        "gated_tool",
		Description: "Gated tool",
		Parameters:  map[string]any{"type": "object"},
		Idempotent:  &boolTrue,
		Execute: func(_ context.Context, _ any, _ definitions.ToolContext) (any, error) {
			close(inTool)
			<-releaseTool
			return map[string]any{"ok": true}, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool: %v", err)
	}

	h := newTestHarness(t, testHarnessOpts{
		extraTools: []*definitions.ToolDefinition{gatedTool},
		handlers: []streamHandler{
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return toolCallsStream([]wire.ModelToolCall{
					{ID: "tc1", Name: "gated_tool", Arguments: `{}`},
				}, 80, 10), nil
			},
			func(_ context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
				if req.ActiveModelKey != "p/m2" {
					return nil, errors.NewService("wrong-model", 500, "expected p/m2 after route handoff", nil)
				}
				return textReplyStream("switched to m2 cleanly", 90, 20), nil
			},
		},
	})

	adm := h.SendUserMessage(t, "main", "call tool then switch", DirectiveFollowUp)
	<-inTool

	// Stage pure config-only steer switching model p/m1 -> p/m2 mid-tool-loop!
	drv := h.DriverFor("main")
	err = h.core.WithState(t.Context(), func(st *host.SessionState) error {
		_, sErr := drv.SubmitSteerLocked(st, DirectiveAdmissionOptions{
			RequestID: util.NewUUID(),
			Behaviors: []map[string]any{{"type": "model", "model": "p/m2"}},
		})
		return sErr
	})
	if err != nil {
		t.Fatalf("SubmitSteerLocked model switch: %v", err)
	}
	close(releaseTool)
	h.WaitAllIdle(t, 5*time.Second)

	turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
	if got := strField(turn, "status"); got != "completed" {
		t.Fatalf("turn status = %q, want completed (turn=%#v)", got, turn)
	}

	msgs := h.GetMessages(t, "main")
	handoffCount := 0
	for _, m := range msgs {
		if strField(m, "role") == "event" && strField(m, "event") == records.EventRouteHandoff {
			handoffCount++
			meta := mapField(m, "meta")
			if strField(meta, "fromModel") != "p/m1" || strField(meta, "toModel") != "p/m2" {
				t.Fatalf("unexpected route_handoff meta: %v", meta)
			}
		}
	}
	if handoffCount != 1 {
		t.Fatalf("route_handoff event count = %d, want 1", handoffCount)
	}
}

func TestReActLoop_ModelRetryBackoffAndZeroGhostAttemptOnCancel(t *testing.T) {
	// Subtest 1: retryable 429 with partial usage -> attempt_retry strictly after failed attempt -> succeeds on attempt 2.
	t.Run("RetrySucceedsWithPartialUsage", func(t *testing.T) {
		var attempts atomic.Int32
		h := newTestHarness(t, testHarnessOpts{
			rootProfileOpts: func(o *definitions.ProfileOptions) {
				maxAtt := uint32(3)
				initMS := uint64(5)
				maxMS := uint64(10)
				o.Limits.ModelRetry = &definitions.ModelRetryOptions{
					MaxAttempts:    &maxAtt,
					InitialDelayMS: &initMS,
					MaxDelayMS:     &maxMS,
				}
			},
			handlers: []streamHandler{
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					attempts.Add(1)
					inTok := uint64(42)
					return &mockStream{
						events: []wire.ModelEvent{
							{Kind: wire.EventUsage, Usage: &wire.Usage{Input: &inTok}, FinalFields: []string{"input"}},
							{Kind: wire.EventError, Err: errors.NewModel("rate-limit", true, "slow down", nil)},
						},
					}, nil
				},
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					attempts.Add(1)
					return textReplyStream("recovered on attempt 2", 50, 12), nil
				},
			},
		})

		adm := h.SendUserMessage(t, "main", "retry me", DirectiveFollowUp)
		h.WaitAllIdle(t, 5*time.Second)

		if got := attempts.Load(); got != 2 {
			t.Fatalf("attempts = %d, want 2", got)
		}
		turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "completed" {
			t.Fatalf("turn status = %q, want completed", got)
		}
		retries := h.watch.TransientEventsOfType("attempt_retry")
		if len(retries) != 1 {
			t.Fatalf("attempt_retry count = %d, want 1", len(retries))
		}
	})

	// Subtest 2: Cancel during retry backoff -> 0ms abort, ZERO ghost attempt:2 written!
	t.Run("CancelDuringBackoffZeroGhostAttempt", func(t *testing.T) {
		failedAttempt1 := make(chan struct{})
		var attempts atomic.Int32

		h := newTestHarness(t, testHarnessOpts{
			rootProfileOpts: func(o *definitions.ProfileOptions) {
				maxAtt := uint32(3)
				initMS := uint64(10_000) // Long backoff so cancel races right inside sleep!
				maxMS := uint64(20_000)
				o.Limits.ModelRetry = &definitions.ModelRetryOptions{
					MaxAttempts:    &maxAtt,
					InitialDelayMS: &initMS,
					MaxDelayMS:     &maxMS,
				}
			},
			handlers: []streamHandler{
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					attempts.Add(1)
					defer close(failedAttempt1)
					retryAfter := uint64(10_000)
					me := errors.NewModel("rate-limit", true, "slow down", nil)
					me.RetryAfterMS = &retryAfter
					return nil, me
				},
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					attempts.Add(1)
					return textReplyStream("SHOULD NEVER RUN", 10, 5), nil
				},
			},
		})

		h.SendUserMessage(t, "main", "cancel in backoff", DirectiveFollowUp)
		<-failedAttempt1

		// Wait until attempt_retry is emitted (meaning we are sleeping in backoff).
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if len(h.watch.TransientEventsOfType("attempt_retry")) > 0 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}

		t0 := time.Now()
		if err := h.DriverFor("main").SubmitCancel(t.Context(), PendingCancelState{RequestID: util.NewUUID()}); err != nil {
			t.Fatalf("SubmitCancel: %v", err)
		}
		if elapsed := time.Since(t0); elapsed > 2*time.Second {
			t.Fatalf("cancel during 10s backoff took %v, expected immediate wakeup", elapsed)
		}
		if got := attempts.Load(); got != 1 {
			t.Fatalf("ghost attempt fired! attempts = %d, want 1", got)
		}
		// Persistent conversation MUST remain idle (NEVER closed on cancel!).
		conv := h.GetConversation(t, "main")
		if got := strField(conv, "lifecycle"); got != string(records.LifecycleIdle) {
			t.Fatalf("persistent lifecycle after cancel = %q, want idle", got)
		}
	})
}

func TestReActLoop_CancelPostDispatchNonIdempotentToolMarksEffectUncertain(t *testing.T) {
	started := make(chan struct{})
	boolFalse := false
	slowMutator, err := definitions.DefineTool(definitions.ToolOptions{
		Name:        "slow_mutate",
		Description: "Slow non-idempotent tool",
		Parameters:  map[string]any{"type": "object"},
		Idempotent:  &boolFalse,
		Execute: func(ctx context.Context, _ any, _ definitions.ToolContext) (any, error) {
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		},
	})
	if err != nil {
		t.Fatalf("DefineTool: %v", err)
	}

	h := newTestHarness(t, testHarnessOpts{
		extraTools: []*definitions.ToolDefinition{slowMutator},
		handlers: []streamHandler{
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return toolCallsStream([]wire.ModelToolCall{
					{ID: "m1", Name: "slow_mutate", Arguments: `{}`},
				}, 50, 10), nil
			},
		},
	})

	h.SendUserMessage(t, "main", "mutate now", DirectiveFollowUp)
	<-started

	if err := h.DriverFor("main").SubmitCancel(t.Context(), PendingCancelState{RequestID: util.NewUUID()}); err != nil {
		t.Fatalf("SubmitCancel: %v", err)
	}
	h.WaitAllIdle(t, 5*time.Second)

	// Persistent conversation stays idle; paired tool receipt carries result-unknown / effectUncertain.
	conv := h.GetConversation(t, "main")
	if got := strField(conv, "lifecycle"); got != string(records.LifecycleIdle) {
		t.Fatalf("lifecycle = %q, want idle", got)
	}
	msgs := h.GetMessages(t, "main")
	foundUnknown := false
	for _, m := range msgs {
		if strField(m, "role") == "tool" && strings.Contains(strField(m, "content"), "result-unknown") {
			foundUnknown = true
			break
		}
	}
	if !foundUnknown {
		t.Fatalf("expected result-unknown paired receipt for cancelled post-dispatch non-idempotent tool, msgs=%v", msgs)
	}
}

func TestReActLoop_UpstreamContextOverflowTriggersSingleBlockingCompactRetry(t *testing.T) {
	var callNum atomic.Int32
	h := newTestHarness(t, testHarnessOpts{
		rootProfileOpts: func(o *definitions.ProfileOptions) {
			o.Context = &definitions.ContextOptions{
				Compaction: &definitions.CompactionOptions{
					Prompt: "Compact carefully.",
				},
			}
		},
		handlers: []streamHandler{
			// Turn 1: creates a substantial closed unit [u1] so compaction achieves net token reduction.
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return textReplyStream(strings.Repeat("detailed historical turn one context payload ", 60), 100, 300), nil
			},
			// Turn 2 Attempt 1: upstream returns context-overflow (400)!
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				callNum.Add(1)
				return nil, errors.NewModel("context-overflow", false, "prompt too long", nil)
			},
			// Compaction sideband LLM call: compacts turn 1 (u_1..u_2) and keeps turn 2's user prompt (u_3).
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				plan := map[string]any{
					"spans": []any{
						map[string]any{
							"action":        "compact",
							"startUnitId":   "u_1",
							"endUnitId":     "u_2",
							"summary":       "Compacted turn 1 summary.",
							"preservedRefs": []any{},
						},
						map[string]any{
							"action":        "keep",
							"startUnitId":   "u_3",
							"endUnitId":     "u_3",
							"summary":       nil,
							"preservedRefs": nil,
						},
					},
				}
				raw, _ := json.Marshal(plan)
				return textReplyStream(string(raw), 80, 20), nil
			},
			// Turn 2 fresh request:<newRef>: succeeds after BlockingCompact!
			func(_ context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
				callNum.Add(1)
				// Verify the compacted anchor was projected into outbound messages.
				hasAnchor := slices.ContainsFunc(req.Messages, func(m map[string]any) bool {
					return strings.Contains(strField(m, "content"), "Compacted turn 1 summary.")
				})
				if !hasAnchor {
					return nil, errors.NewService("missing-anchor", 500, "expected compacted anchor after BlockingCompact", nil)
				}
				return textReplyStream("succeeded after blocking compact", 70, 15), nil
			},
		},
	})

	// Turn 1 builds closed unit u1.
	h.SendUserMessage(t, "main", "first message", DirectiveFollowUp)
	h.WaitAllIdle(t, 5*time.Second)

	// Turn 2 triggers upstream context-overflow -> BlockingCompact -> fresh request succeeds!
	adm2 := h.SendUserMessage(t, "main", "second message", DirectiveFollowUp)
	h.WaitAllIdle(t, 5*time.Second)

	turn2 := h.GetTurn(t, "main", adm2.Outcome.TurnID)
	if got := strField(turn2, "status"); got != "completed" {
		t.Fatalf("turn2 status = %q, want completed (err=%v)", got, turn2["error"])
	}
	if got := strField(turn2, "output"); got != "succeeded after blocking compact" {
		t.Fatalf("turn2 output = %q", got)
	}
	if got := callNum.Load(); got != 2 {
		t.Fatalf("foreground calls for turn2 = %d, want 2 (overflow + retry)", got)
	}
}
