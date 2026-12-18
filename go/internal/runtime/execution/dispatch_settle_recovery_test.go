package execution

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/interaction"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

func waitForPendingInteraction(t *testing.T, ch *interaction.InteractionChannel, cid string, kind records.InteractionKind, timeout time.Duration) records.InteractionRecord {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		list, err := ch.ListPending(t.Context(), interaction.PendingFilter{
			ConversationID: cid,
			Kind:           kind,
		})
		if err == nil && len(list) > 0 {
			return list[0]
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for pending %s interaction on %q", kind, cid)
	return records.InteractionRecord{}
}

func TestDispatch_ApprovalGateReleasesSlotAndPreDispatchRecheck(t *testing.T) {
	// Subtest 1: MaxParallelTools = 1! Tool A suspends for approval -> immediately releases
	// concurrency slot so sibling Tool B runs to completion BEFORE human approves Tool A!
	t.Run("ApprovalReleasesSlotForSiblingAndApproves", func(t *testing.T) {
		var toolARan atomic.Bool
		siblingDone := make(chan struct{})
		boolTrue := true

		gatedTool, err := definitions.DefineTool(definitions.ToolOptions{
			Name:           "guarded_tool",
			Description:    "Always requires approval",
			Parameters:     map[string]any{"type": "object"},
			ApprovalPolicy: definitions.ApprovalPolicyAlways,
			Idempotent:     &boolTrue,
			Execute: func(_ context.Context, _ any, _ definitions.ToolContext) (any, error) {
				toolARan.Store(true)
				return map[string]any{"approvedExec": true}, nil
			},
		})
		if err != nil {
			t.Fatalf("DefineTool guarded_tool: %v", err)
		}

		siblingTool, err := definitions.DefineTool(definitions.ToolOptions{
			Name:        "sibling_tool",
			Description: "Needs concurrency slot while guarded_tool waits",
			Parameters:  map[string]any{"type": "object"},
			Idempotent:  &boolTrue,
			Execute: func(_ context.Context, _ any, _ definitions.ToolContext) (any, error) {
				close(siblingDone)
				return map[string]any{"sibling": "ok"}, nil
			},
		})
		if err != nil {
			t.Fatalf("DefineTool sibling_tool: %v", err)
		}

		maxPar := uint64(1)
		h := newTestHarness(t, testHarnessOpts{
			extraTools: []*definitions.ToolDefinition{gatedTool, siblingTool},
			rootProfileOpts: func(o *definitions.ProfileOptions) {
				o.ToolScheduling = &definitions.ToolSchedulingOptions{MaxConcurrentTools: &maxPar}
			},
			handlers: []streamHandler{
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return toolCallsStream([]wire.ModelToolCall{
						{ID: "tc_guard", Name: "guarded_tool", Arguments: `{}`},
						{ID: "tc_sib", Name: "sibling_tool", Arguments: `{}`},
					}, 60, 15), nil
				},
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("both tools finished", 80, 15), nil
				},
			},
		})

		adm := h.SendUserMessage(t, "main", "run both tools", DirectiveFollowUp)

		// Wait for approval interaction to open AND verify sibling_tool finishes BEFORE we approve!
		appRec := waitForPendingInteraction(t, h.interactions, "main", records.InteractionKindToolApproval, 3*time.Second)
		select {
		case <-siblingDone:
		case <-time.After(3 * time.Second):
			t.Fatalf("sibling_tool deadlocked waiting for concurrency slot held by pending approval!")
		}
		if toolARan.Load() {
			t.Fatalf("guarded_tool executed before human approval!")
		}

		// Now approve guarded_tool!
		if _, err := h.interactions.Resolve(t.Context(), appRec.InteractionID, records.InteractionResolution{
			"approved": true,
		}); err != nil {
			t.Fatalf("Resolve approval: %v", err)
		}

		h.WaitAllIdle(t, 5*time.Second)
		if !toolARan.Load() {
			t.Fatalf("guarded_tool did not run after approval")
		}
		turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "completed" {
			t.Fatalf("turn status = %q, want completed (turn=%#v)", got, turn)
		}
	})

	// Subtest 2: Human denies approval -> tool handler NEVER executes; paired receipt carries approval-denied!
	t.Run("ApprovalDeniedBlocksExecution", func(t *testing.T) {
		var ran atomic.Bool
		gatedTool, err := definitions.DefineTool(definitions.ToolOptions{
			Name:           "danger_tool",
			Description:    "Always requires approval",
			Parameters:     map[string]any{"type": "object"},
			ApprovalPolicy: definitions.ApprovalPolicyAlways,
			Execute: func(_ context.Context, _ any, _ definitions.ToolContext) (any, error) {
				ran.Store(true)
				return "boom", nil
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
						{ID: "tc_deny", Name: "danger_tool", Arguments: `{}`},
					}, 50, 10), nil
				},
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("acknowledged denial", 70, 12), nil
				},
			},
		})

		adm := h.SendUserMessage(t, "main", "do danger", DirectiveFollowUp)
		appRec := waitForPendingInteraction(t, h.interactions, "main", records.InteractionKindToolApproval, 3*time.Second)
		if _, err := h.interactions.Resolve(t.Context(), appRec.InteractionID, records.InteractionResolution{
			"approved": false,
			"reason":   "not permitted",
		}); err != nil {
			t.Fatalf("Resolve deny: %v", err)
		}
		h.WaitAllIdle(t, 5*time.Second)

		if ran.Load() {
			t.Fatalf("denied tool MUST NOT execute")
		}
		turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "completed" {
			t.Fatalf("turn status = %q, want completed", got)
		}
		msgs := h.GetMessages(t, "main")
		foundDenied := false
		for _, m := range msgs {
			if strField(m, "role") == "tool" && strings.Contains(strField(m, "content"), "approval-denied") {
				foundDenied = true
				break
			}
		}
		if !foundDenied {
			t.Fatalf("expected approval-denied receipt in messages: %v", msgs)
		}
	})

	// Subtest 3: Point 3 pre-dispatch recheck -> tool disabled via memory override while awaiting approval ->
	// after human approves, Point 3 blocks execution with `tool-disabled`!
	t.Run("Point3RecheckBlocksDisabledToolAfterApproval", func(t *testing.T) {
		var ran atomic.Bool
		gatedTool, err := definitions.DefineTool(definitions.ToolOptions{
			Name:           "revocable_tool",
			Description:    "Requires approval",
			Parameters:     map[string]any{"type": "object"},
			ApprovalPolicy: definitions.ApprovalPolicyAlways,
			Execute: func(_ context.Context, _ any, _ definitions.ToolContext) (any, error) {
				ran.Store(true)
				return "should-not-run", nil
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
						{ID: "tc_rev", Name: "revocable_tool", Arguments: `{}`},
					}, 50, 10), nil
				},
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("tool was disabled before dispatch", 70, 12), nil
				},
			},
		})

		h.SendUserMessage(t, "main", "call revocable", DirectiveFollowUp)
		appRec := waitForPendingInteraction(t, h.interactions, "main", records.InteractionKindToolApproval, 3*time.Second)

		// Disable revocable_tool via memory override BEFORE approving!
		_ = h.core.WithState(t.Context(), func(st *host.SessionState) error {
			if st.MemoryOverrides.Tools == nil {
				st.MemoryOverrides.Tools = make(map[string]surface.ToolOverrideState)
			}
			st.MemoryOverrides.Tools["revocable_tool"] = surface.ToolOverrideDisabled
			return nil
		})

		if _, err := h.interactions.Resolve(t.Context(), appRec.InteractionID, records.InteractionResolution{
			"approved": true,
		}); err != nil {
			t.Fatalf("Resolve: %v", err)
		}
		h.WaitAllIdle(t, 5*time.Second)

		if ran.Load() {
			t.Fatalf("revocable_tool ran despite being disabled before Point 3 recheck!")
		}
		msgs := h.GetMessages(t, "main")
		foundDisabled := false
		for _, m := range msgs {
			if strField(m, "role") == "tool" && strings.Contains(strField(m, "content"), "tool-disabled") {
				foundDisabled = true
				break
			}
		}
		if !foundDisabled {
			t.Fatalf("expected tool-disabled receipt from Point 3 recheck, msgs=%v", msgs)
		}
	})
}

func TestDispatch_AskUserLane2SuspendAndHumanResolve(t *testing.T) {
	h := newTestHarness(t, testHarnessOpts{
		allowAskUser: true,
		handlers: []streamHandler{
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return toolCallsStream([]wire.ModelToolCall{
					{ID: "tc_ask", Name: interaction.AskUserToolName, Arguments: `{"question":"Which color?"}`},
				}, 50, 10), nil
			},
			func(_ context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
				// Confirm human answer arrived in tool receipt.
				found := false
				for _, m := range req.Messages {
					if strField(m, "role") == "tool" && strings.Contains(strField(m, "content"), "cerulean") {
						found = true
						break
					}
				}
				if !found {
					return textReplyStream("missing-answer", 10, 5), nil
				}
				return textReplyStream("You chose cerulean!", 80, 15), nil
			},
		},
	})

	adm := h.SendUserMessage(t, "main", "ask me", DirectiveFollowUp)
	askRec := waitForPendingInteraction(t, h.interactions, "main", records.InteractionKindAskUser, 3*time.Second)

	if _, err := h.interactions.Resolve(t.Context(), askRec.InteractionID, records.InteractionResolution{
		"answer": "cerulean",
	}); err != nil {
		t.Fatalf("Resolve ask_user: %v", err)
	}
	h.WaitAllIdle(t, 5*time.Second)

	turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
	if got := strField(turn, "status"); got != "completed" {
		t.Fatalf("turn status = %q, want completed (turn=%#v)", got, turn)
	}
	if got := strField(turn, "output"); got != "You chose cerulean!" {
		t.Fatalf("turn output = %q", got)
	}
}

func TestCompletionGate_StrictModeNudgeTaskBoardReminderAndSettlePolicy(t *testing.T) {
	// Subtest 1: CompletionModeStrict nudges plain text reply via native role:"event" strict_mode_nudge!
	t.Run("StrictModeNudge", func(t *testing.T) {
		h := newTestHarness(t, testHarnessOpts{
			rootProfileOpts: func(o *definitions.ProfileOptions) {
				o.Completion = definitions.CompletionPolicy{
					Mode: definitions.CompletionModeStrict,
					OutputSchema: map[string]any{
						"type": "object",
						"properties": map[string]any{
							"ok": map[string]any{"type": "boolean"},
						},
						"required": []any{"ok"},
					},
				}
			},
			handlers: []streamHandler{
				// Step 1: plain text reply violates strict mode -> triggers strict_mode_nudge!
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("oops forgot submit_turn_output", 50, 10), nil
				},
				// Step 2: model obeys nudge and calls submit_turn_output.
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return toolCallsStream([]wire.ModelToolCall{
						{ID: "tc_sub", Name: tools.SubmitTurnOutputToolName, Arguments: `{"ok":true}`},
					}, 70, 12), nil
				},
			},
		})

		adm := h.SendUserMessage(t, "main", "strict task", DirectiveFollowUp)
		h.WaitAllIdle(t, 5*time.Second)

		turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "completed" || strField(turn, "outputKind") != "contract" {
			t.Fatalf("unexpected turn: %#v", turn)
		}
		msgs := h.GetMessages(t, "main")
		nudgeFound := false
		for _, m := range msgs {
			if strField(m, "role") == "event" && strField(m, "event") == records.EventStrictModeNudge {
				nudgeFound = true
				break
			}
		}
		if !nudgeFound {
			t.Fatalf("expected native strict_mode_nudge event in messages: %v", msgs)
		}
	})

	// Subtest 2: task_board requireCleanOnSettle reminds AT MOST ONCE per board rev!
	t.Run("TaskBoardReminderAtMostOncePerRev", func(t *testing.T) {
		h := newTestHarness(t, testHarnessOpts{
			handlers: []streamHandler{
				// Step 1: create an open task on task_board.
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return toolCallsStream([]wire.ModelToolCall{
						{ID: "tc_tb", Name: "task_board", Arguments: `{"action":"update","items":[{"id":"t1","title":"unfinished item","status":"in_progress"}]}`},
					}, 50, 10), nil
				},
				// Step 2: try to settle -> Step ③b emits task_board_settle_reminder!
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("first settle attempt", 70, 10), nil
				},
				// Step 3: reply again without mutating board -> same rev already reminded -> settles cleanly!
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("confirmed intentional pending task", 90, 12), nil
				},
			},
		})

		adm := h.SendUserMessage(t, "main", "create task and settle", DirectiveFollowUp)
		h.WaitAllIdle(t, 5*time.Second)

		turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "completed" {
			t.Fatalf("turn status = %q, want completed (turn=%#v)", got, turn)
		}
		reminderCount := 0
		for _, m := range h.GetMessages(t, "main") {
			if strField(m, "role") == "event" && strField(m, "event") == records.EventTaskBoardSettleReminder {
				reminderCount++
			}
		}
		if reminderCount != 1 {
			t.Fatalf("task_board_settle_reminder count = %d, want 1", reminderCount)
		}
	})

	// Subtest 3: OnBeforeSettle -> Continue (feedback) -> Pause (Paused(host_pause)) -> Resume -> Settle(NormalizedOutput)!
	t.Run("OnBeforeSettleContinuePauseAndNormalizedSettle", func(t *testing.T) {
		var calls atomic.Int32
		h := newTestHarness(t, testHarnessOpts{
			rootProfileOpts: func(o *definitions.ProfileOptions) {
				o.Completion = definitions.CompletionPolicy{
					Mode: definitions.CompletionModeOpen,
					OnBeforeSettle: func(_ context.Context, sctx definitions.TurnSettleContext) (definitions.SettleDecision, error) {
						switch calls.Add(1) {
						case 1:
							return definitions.SettleDecision{
								Action:   definitions.SettleActionContinue,
								Feedback: "Please add verification notes.",
								Source:   "qa-gate",
							}, nil
						case 2:
							return definitions.SettleDecision{
								Action: definitions.SettleActionPause,
								Reason: "awaiting release window",
							}, nil
						default:
							return definitions.SettleDecision{
								Action:           definitions.SettleActionSettle,
								NormalizedOutput: "NORMALIZED: " + sctx.Candidate.Text,
							}, nil
						}
					},
				}
			},
			handlers: []streamHandler{
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("draft 1", 40, 10), nil
				},
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("draft 2 verified", 60, 15), nil
				},
			},
		})

		adm := h.SendUserMessage(t, "main", "ship release", DirectiveFollowUp)
		h.WaitAllIdle(t, 5*time.Second)

		// After call 2, conversation MUST be paused with pauseReason == host_pause!
		conv := h.GetConversation(t, "main")
		if got := strField(conv, "lifecycle"); got != string(records.LifecyclePaused) {
			t.Fatalf("lifecycle = %q, want paused", got)
		}
		if got := strField(conv, "pauseReason"); got != string(records.PauseReasonHostPause) {
			t.Fatalf("pauseReason = %q, want host_pause", got)
		}

		// Resume paused conversation -> re-enters CompletionGate on cached candidate -> call 3 settles with NormalizedOutput!
		var resOutcome ResumeOutcome
		if err := h.core.WithState(t.Context(), func(st *host.SessionState) error {
			var err error
			resOutcome, err = h.DriverFor("main").CommitPausedResumeLocked(st, ResumeOptions{RequestID: util.NewUUID()})
			return err
		}); err != nil {
			t.Fatalf("CommitPausedResumeLocked: %v", err)
		}
		resOutcome.Launch()
		h.WaitAllIdle(t, 5*time.Second)

		turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "completed" {
			t.Fatalf("turn status = %q, want completed (turn=%#v)", got, turn)
		}
		if got := strField(turn, "output"); got != "NORMALIZED: draft 2 verified" {
			t.Fatalf("turn output = %q, want NORMALIZED: draft 2 verified", got)
		}
		// Since NormalizedOutput differs from reply text, responseRef MUST NOT be set!
		if _, hasRef := turn["responseRef"]; hasRef {
			t.Fatalf("expected no responseRef when NormalizedOutput differs from raw reply text")
		}
	})

	// Subtest 4: OnBeforeSettle returning Continue with empty feedback -> 500 invalid-settle-decision!
	t.Run("EmptyContinueFeedbackFailsWithInvalidSettleDecision", func(t *testing.T) {
		h := newTestHarness(t, testHarnessOpts{
			rootProfileOpts: func(o *definitions.ProfileOptions) {
				o.Completion = definitions.CompletionPolicy{
					Mode: definitions.CompletionModeOpen,
					OnBeforeSettle: func(_ context.Context, _ definitions.TurnSettleContext) (definitions.SettleDecision, error) {
						return definitions.SettleDecision{
							Action:   definitions.SettleActionContinue,
							Feedback: "   ", // Empty!
						}, nil
					},
				}
			},
			handlers: []streamHandler{
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("draft", 40, 10), nil
				},
			},
		})

		adm := h.SendUserMessage(t, "main", "test empty feedback", DirectiveFollowUp)
		h.WaitAllIdle(t, 5*time.Second)

		turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "failed" {
			t.Fatalf("turn status = %q, want failed", got)
		}
		if code := strField(mapField(turn, "error"), "code"); code != "invalid-settle-decision" {
			t.Fatalf("error code = %q, want invalid-settle-decision (turn=%#v)", code, turn)
		}
	})
}

func TestCompletionGate_DelegationPrioritySigttinFreezeAndEphemeralAutoClose(t *testing.T) {
	// Subtest 1: Root delegates to ephemeral_worker -> CompletionGate Step ② waits for child ->
	// ephemeral child auto-closes preserving real delegation outcome `completed` (NOT "closed") ->
	// root receives delegation_settled and completes, root stays `idle`!
	t.Run("EphemeralAutoClosePreservesRealCompletedOutcome", func(t *testing.T) {
		childRelease := make(chan struct{})
		childStarted := make(chan struct{})
		var mainCalls atomic.Int32
		var childCID string

		h := newTestHarness(t, testHarnessOpts{
			handlers: []streamHandler{},
		})
		// Route by profile/instructions inside System prompt so main and child have deterministic scripts!
		h.proto.fallback = func(_ context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
			if strings.Contains(req.System, "Ephemeral worker.") {
				close(childStarted)
				<-childRelease
				return textReplyStream("ephemeral worker result 42", 40, 15), nil
			}
			// Root conversation script:
			switch mainCalls.Add(1) {
			case 1:
				return toolCallsStream([]wire.ModelToolCall{
					{ID: "tc_spawn", Name: "conversation_spawn", Arguments: `{"profileId":"ephemeral_worker","retention":"ephemeral"}`},
				}, 50, 12), nil
			case 2:
				// Extract spawned conversationId from previous tool receipt.
				for _, m := range req.Messages {
					if strField(m, "role") == "tool" {
						var parsed map[string]any
						if json.Unmarshal([]byte(strField(m, "content")), &parsed) == nil {
							if cid, ok := parsed["conversationId"].(string); ok && cid != "" {
								childCID = cid
							}
						}
					}
				}
				argsJSON, _ := json.Marshal(map[string]any{
					"targetId": childCID,
					"prompt":   "compute 42",
				})
				return toolCallsStream([]wire.ModelToolCall{
					{ID: "tc_del", Name: "conversation_delegate", Arguments: string(argsJSON)},
				}, 70, 12), nil
			case 3:
				// Premature reply while child is STILL running -> CompletionGate Step ② holds root!
				return textReplyStream("waiting for worker", 80, 10), nil
			default:
				return textReplyStream("final root reply incorporating worker 42", 100, 15), nil
			}
		}

		adm := h.SendUserMessage(t, "main", "delegate to ephemeral", DirectiveFollowUp)
		<-childStarted
		// Give root a brief moment to enter CompletionGate Step ② SuspendedWait.
		time.Sleep(40 * time.Millisecond)
		close(childRelease)
		h.WaitAllIdle(t, 5*time.Second)

		if childCID == "" {
			t.Fatalf("expected spawned ephemeral childCID")
		}
		// Ephemeral child MUST be auto-closed (`closed`)!
		childConv := h.GetConversation(t, childCID)
		if got := strField(childConv, "lifecycle"); got != string(records.LifecycleClosed) {
			t.Fatalf("ephemeral child lifecycle = %q, want closed", got)
		}
		// Root MUST stay `idle` (NEVER closed)!
		mainConv := h.GetConversation(t, "main")
		if got := strField(mainConv, "lifecycle"); got != string(records.LifecycleIdle) {
			t.Fatalf("root lifecycle = %q, want idle", got)
		}
		turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "completed" {
			t.Fatalf("root turn status = %q, want completed (turn=%#v)", got, turn)
		}

		// Verify delegation record preserved real `completed` outcome (NOT clobbered with `closed`)!
		foundCompletedDel := false
		_ = h.core.WithState(t.Context(), func(st *host.SessionState) error {
			for k, raw := range st.Journal.WorkingSet() {
				if !strings.HasPrefix(k, records.DelegationPrefix) {
					continue
				}
				if m, ok := raw.(map[string]any); ok && strField(m, "targetConversationId") == childCID {
					if strField(m, "status") == string(records.DelegationStatusCompleted) {
						foundCompletedDel = true
					} else {
						t.Errorf("ephemeral delegation status = %q, want completed (record=%#v)", strField(m, "status"), m)
					}
				}
			}
			return nil
		})
		if !foundCompletedDel {
			t.Fatalf("did not find completed delegation record for %q", childCID)
		}
	})

	// Subtest 2: POSIX SIGTTIN transitive HITL clock freeze!
	// Root has tight turnDurationMs=900ms; delegates to worker which calls ask_user;
	// root enters CompletionGate Step ② -> SIGTTIN freezes root's turnDurationMs while worker waits
	// > 1200ms for human answer -> resolve ask_user -> BOTH complete WITHOUT turn-timeout!
	t.Run("SigttinTransitiveHitlClockFreezeProtectsDelegator", func(t *testing.T) {
		rootDur := uint64(900)
		var mainCalls atomic.Int32
		var childCalls atomic.Int32
		var childCID string

		h := newTestHarness(t, testHarnessOpts{
			rootProfileOpts: func(o *definitions.ProfileOptions) {
				o.Limits.TurnDurationMS = &rootDur
			},
		})
		h.proto.fallback = func(_ context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
			if strings.Contains(req.System, "Persistent worker.") {
				if childCalls.Add(1) == 1 {
					return toolCallsStream([]wire.ModelToolCall{
						{ID: "tc_child_ask", Name: interaction.AskUserToolName, Arguments: `{"question":"Approve worker step?"}`},
					}, 30, 10), nil
				}
				return textReplyStream("worker done after human input", 50, 12), nil
			}
			switch mainCalls.Add(1) {
			case 1:
				return toolCallsStream([]wire.ModelToolCall{
					{ID: "tc_sp", Name: "conversation_spawn", Arguments: `{"profileId":"worker"}`},
				}, 40, 10), nil
			case 2:
				for _, m := range req.Messages {
					if strField(m, "role") == "tool" {
						var parsed map[string]any
						if json.Unmarshal([]byte(strField(m, "content")), &parsed) == nil {
							if cid, ok := parsed["conversationId"].(string); ok && cid != "" {
								childCID = cid
							}
						}
					}
				}
				argsJSON, _ := json.Marshal(map[string]any{
					"targetId": childCID,
					"prompt":   "ask user and finish",
				})
				return toolCallsStream([]wire.ModelToolCall{
					{ID: "tc_dl", Name: "conversation_delegate", Arguments: string(argsJSON)},
				}, 50, 10), nil
			case 3:
				return textReplyStream("waiting in gate", 60, 10), nil
			default:
				return textReplyStream("root completed despite long child HITL wait", 80, 12), nil
			}
		}

		adm := h.SendUserMessage(t, "main", "run worker with hitl", DirectiveFollowUp)

		// Wait until child opens pending ask_user interaction.
		askRec := waitForPendingInteraction(t, h.interactions, "", records.InteractionKindAskUser, 3*time.Second)

		// Sleep 1200ms (> root's 900ms turnDurationMs!) — SIGTTIN MUST freeze root's clock!
		time.Sleep(1200 * time.Millisecond)

		if _, err := h.interactions.Resolve(t.Context(), askRec.InteractionID, records.InteractionResolution{
			"answer": "yes proceed",
		}); err != nil {
			t.Fatalf("Resolve child ask_user: %v", err)
		}
		h.WaitAllIdle(t, 5*time.Second)

		turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "completed" {
			t.Fatalf("root turn failed despite SIGTTIN freeze! turn=%#v", turn)
		}
	})
}

func TestRecovery_TwoPhaseOrphansSubtreeCloseAndImplementationDrift(t *testing.T) {
	// Subtest 1: 3-state orphan call:*, orphan pending attempt:*, orphan running sideband:*,
	// paired receipts, and idle => stagedEvents == []!
	t.Run("ThreeStateOrphanCallsPendingAttemptAndStagedEvents", func(t *testing.T) {
		h := newTestHarness(t, testHarnessOpts{})
		stamp := util.NowISO()
		turnID := util.NewUUID()
		reqID := util.NewUUID()
		reqRef := util.NewUUID()

		// Simulate crashed mid-turn journal state directly.
		if err := h.core.WithState(t.Context(), func(st *host.SessionState) error {
			conv := st.GetConversation("main")
			conv["lifecycle"] = string(records.LifecycleActive)
			conv["activeTurnId"] = turnID
			conv["messageCount"] = uint64(2)
			conv["stagedEvents"] = []any{
				map[string]any{
					"role":      "event",
					"event":     records.EventRouteHandoff,
					"content":   "staged before crash",
					"createdAt": stamp,
				},
			}
			conv["updatedAt"] = stamp

			uMsg := map[string]any{"index": uint64(0), "role": "user", "content": "run 3 tools", "turnId": turnID, "requestId": reqID, "createdAt": stamp}
			aMsg := map[string]any{
				"index":     uint64(1),
				"role":      "assistant",
				"content":   "",
				"blocks":    []any{},
				"turnId":    turnID,
				"requestId": reqID,
				"createdAt": stamp,
				"toolCalls": []any{
					map[string]any{"id": "c1", "callRef": "ref_pre", "name": "mutate_tool", "arguments": `{}`},
					map[string]any{"id": "c2", "callRef": "ref_idem", "name": "echo_tool", "arguments": `{}`},
					map[string]any{"id": "c3", "callRef": "ref_mut", "name": "mutate_tool", "arguments": `{}`},
				},
			}
			turnRec := map[string]any{
				"turnId":         turnID,
				"conversationId": "main",
				"requestId":      reqID,
				"status":         "running",
				"createdAt":      stamp,
			}
			call1 := map[string]any{
				"callRef": "ref_pre", "callId": "c1", "conversationId": "main", "name": "mutate_tool",
				"status": "running", "replay": "unsafe", "dispatchStarted": false, "turnId": turnID, "requestId": reqID, "createdAt": stamp,
			}
			call2 := map[string]any{
				"callRef": "ref_idem", "callId": "c2", "conversationId": "main", "name": "echo_tool",
				"status": "running", "replay": "safe", "dispatchStarted": true, "turnId": turnID, "requestId": reqID, "createdAt": stamp,
			}
			call3 := map[string]any{
				"callRef": "ref_mut", "callId": "c3", "conversationId": "main", "name": "mutate_tool",
				"status": "running", "replay": "unsafe", "dispatchStarted": true, "turnId": turnID, "requestId": reqID, "createdAt": stamp,
			}
			attRec := map[string]any{
				"requestRef": reqRef, "number": uint64(1), "status": "pending",
				"conversationId": "main", "turnId": turnID, "purpose": "turn", "model": "p/m1", "createdAt": stamp,
			}
			sbRec := map[string]any{
				"runId": "sb1", "conversationId": "main", "purpose": "probe", "status": "running", "createdAt": stamp,
			}

			_, err := h.core.CommitWithTimelineLocked(st, []storage.Change{
				conversationChange(conv),
				turnChange("main", turnID, turnRec),
				messageChange("main", uMsg),
				messageChange("main", aMsg),
				tools.CallChange(call1),
				tools.CallChange(call2),
				tools.CallChange(call3),
				attemptChange(reqRef, 1, attRec),
				{ID: records.SidebandKey("main", "sb1"), Value: sbRec},
			}, host.CommitOptions{})
			return err
		}); err != nil {
			t.Fatalf("seed crashed session: %v", err)
		}

		recRes, err := RecoverSessionState(t.Context(), h)
		if err != nil {
			t.Fatalf("RecoverSessionState: %v", err)
		}
		if len(recRes.RecoveredConversations) == 0 || recRes.SettledCalls != 3 || recRes.SettledAttempts != 1 {
			t.Fatalf("unexpected RecoverResult: %+v", recRes)
		}
		h.WaitAllIdle(t, 5*time.Second)

		_ = h.core.WithState(t.Context(), func(st *host.SessionState) error {
			getRec := func(key string) map[string]any {
				v, err := st.Journal.GetRecord(key)
				if err != nil {
					t.Errorf("GetRecord(%q): %v", key, err)
					return nil
				}
				return asMap(v)
			}

			// Check 3-state call recovery (settled records are evicted from hot WorkingSet and persisted in Journal)!
			c1 := getRec(records.CallKey("ref_pre"))
			if strField(c1, "status") != string(CallStatusNotExecuted) {
				t.Errorf("call1 (!dispatchStarted) status = %q, want not-executed", strField(c1, "status"))
			}
			c2 := getRec(records.CallKey("ref_idem"))
			if strField(c2, "status") != string(CallStatusFailed) || strField(mapField(c2, "error"), "code") != "interrupted-by-crash" {
				t.Errorf("call2 (idempotent post-dispatch) = %#v, want failed(interrupted-by-crash)", c2)
			}
			if b, _ := c2["effectUncertain"].(bool); b {
				t.Errorf("idempotent call2 MUST NOT set effectUncertain")
			}
			c3 := getRec(records.CallKey("ref_mut"))
			if strField(c3, "status") != string(CallStatusFailed) || strField(mapField(c3, "error"), "code") != "interrupted-unknown" {
				t.Errorf("call3 (non-idempotent post-dispatch) = %#v, want failed(interrupted-unknown)", c3)
			}
			if b, _ := c3["effectUncertain"].(bool); !b {
				t.Errorf("non-idempotent post-dispatch call3 MUST set effectUncertain: true")
			}

			// Check orphan attempt and sideband settled!
			att := getRec(records.AttemptKey(reqRef, 1))
			if strField(att, "status") != "failed" {
				t.Errorf("orphan attempt status = %q, want failed", strField(att, "status"))
			}
			sb := getRec(records.SidebandKey("main", "sb1"))
			if strField(sb, "status") != "failed" {
				t.Errorf("orphan sideband status = %q, want failed", strField(sb, "status"))
			}

			// Check main returned to idle with stagedEvents == [] AND session is point-ready!
			conv := st.GetConversation("main")
			if strField(conv, "lifecycle") != string(records.LifecycleIdle) {
				t.Errorf("main lifecycle = %q, want idle", strField(conv, "lifecycle"))
			}
			if se, _ := conv["stagedEvents"].([]any); len(se) != 0 {
				t.Errorf("idle conversation MUST have empty stagedEvents, got %v", se)
			}
			if !h.core.IsPointReadyWithOverlayLocked(st, nil) {
				t.Errorf("expected session to be point-ready after full crash recovery")
			}
			return nil
		})
	})

	// Subtest 2: Incomplete subtree-close:<target> convergence closes explicit target subtree,
	// while an auto-closed ephemeral parent NEVER closes its persistent child!
	t.Run("SubtreeCloseConvergenceVsEphemeralPreservingPersistentChild", func(t *testing.T) {
		h := newTestHarness(t, testHarnessOpts{})
		stamp := util.NowISO()
		if err := h.core.WithState(t.Context(), func(st *host.SessionState) error {
			// Ephemeral parent `eph_closed` already auto-closed (no subtree-close record) with persistent child `pers_child`.
			ephClosed := map[string]any{
				"conversationId": "eph_closed", "parentId": "main", "depth": uint64(1),
				"profileKey": "ephemeral_worker", "retention": string(definitions.RetentionEphemeral),
				"lifecycle": string(records.LifecycleClosed), "activeTurnId": nil, "activeBranchId": "b1",
				"toolPool":      map[string]any{"mode": "locked", "tools": []string{"echo_tool"}},
				"activeBinding": map[string]any{"model": "p/m1", "loadedSkills": []string{}},
				"stagedEvents":  []any{}, "messageCount": uint64(0), "createdAt": stamp, "updatedAt": stamp, "closedAt": stamp,
			}
			persChild := map[string]any{
				"conversationId": "pers_child", "parentId": "eph_closed", "depth": uint64(2),
				"profileKey": "worker", "retention": string(definitions.RetentionPersistent),
				"lifecycle": string(records.LifecycleIdle), "activeTurnId": nil, "activeBranchId": "b1",
				"toolPool":      map[string]any{"mode": "locked", "tools": []string{"echo_tool"}},
				"activeBinding": map[string]any{"model": "p/m1", "loadedSkills": []string{}},
				"stagedEvents":  []any{}, "messageCount": uint64(0), "createdAt": stamp, "updatedAt": stamp,
			}
			// Separate explicit incomplete `subtree-close:term_root` with descendant `term_child`.
			termRoot := map[string]any{
				"conversationId": "term_root", "parentId": "main", "depth": uint64(1),
				"profileKey": "worker", "retention": string(definitions.RetentionPersistent),
				"lifecycle": string(records.LifecycleClosed), "activeTurnId": nil, "activeBranchId": "b1",
				"toolPool":      map[string]any{"mode": "locked", "tools": []string{"echo_tool"}},
				"activeBinding": map[string]any{"model": "p/m1", "loadedSkills": []string{}},
				"stagedEvents":  []any{}, "messageCount": uint64(0), "createdAt": stamp, "updatedAt": stamp, "closedAt": stamp,
			}
			termChild := map[string]any{
				"conversationId": "term_child", "parentId": "term_root", "depth": uint64(2),
				"profileKey": "worker", "retention": string(definitions.RetentionPersistent),
				"lifecycle": string(records.LifecycleIdle), "activeTurnId": nil, "activeBranchId": "b1",
				"toolPool":      map[string]any{"mode": "locked", "tools": []string{"echo_tool"}},
				"activeBinding": map[string]any{"model": "p/m1", "loadedSkills": []string{}},
				"stagedEvents":  []any{}, "messageCount": uint64(0), "createdAt": stamp, "updatedAt": stamp,
			}
			scRec := map[string]any{
				"targetConversationId": "term_root",
				"status":               string(records.SubtreeCloseClosing),
				"startedAt":            stamp,
			}
			_, err := h.core.CommitWithTimelineLocked(st, []storage.Change{
				conversationChange(ephClosed),
				conversationChange(persChild),
				conversationChange(termRoot),
				conversationChange(termChild),
				{ID: records.SubtreeCloseKey("term_root"), Value: scRec},
			}, host.CommitOptions{})
			return err
		}); err != nil {
			t.Fatalf("seed subtree-close scenario: %v", err)
		}

		if _, err := RecoverSessionState(t.Context(), h); err != nil {
			t.Fatalf("RecoverSessionState: %v", err)
		}
		h.WaitAllIdle(t, 5*time.Second)

		// `pers_child` (persistent child of auto-closed ephemeral parent) MUST STAY `idle`!
		if got := strField(h.GetConversation(t, "pers_child"), "lifecycle"); got != string(records.LifecycleIdle) {
			t.Fatalf("persistent child of auto-closed ephemeral parent was wrongly closed: %q", got)
		}
		// `term_child` (descendant of explicit subtree-close:term_root) MUST BE `closed`!
		if got := strField(h.GetConversation(t, "term_child"), "lifecycle"); got != string(records.LifecycleClosed) {
			t.Fatalf("explicit subtree-close descendant lifecycle = %q, want closed", got)
		}
		// `subtree-close:term_root` MUST be `completed` (persisted in Journal and evicted from hot WorkingSet)!
		_ = h.core.WithState(t.Context(), func(st *host.SessionState) error {
			rawSC, err := st.Journal.GetRecord(records.SubtreeCloseKey("term_root"))
			if err != nil {
				t.Fatalf("GetRecord subtree-close: %v", err)
			}
			sc := asMap(rawSC)
			if strField(sc, "status") != string(records.SubtreeCloseCompleted) {
				t.Fatalf("subtree-close status = %q, want completed", strField(sc, "status"))
			}
			return nil
		})
	})

	// Subtest 3: Implementation-drift parks active conversation with surviving pending HITL in
	// `paused(implementation-drift)` WITHOUT cancelling HITL, then restores `active` & resumes HITL once compatible!
	t.Run("ImplementationDriftParksAndRestoresSurvivingHitl", func(t *testing.T) {
		h := newTestHarness(t, testHarnessOpts{
			allowAskUser: true,
			handlers: []streamHandler{
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("resumed cleanly after drift resolved", 60, 12), nil
				},
			},
		})
		stamp := util.NowISO()
		turnID := util.NewUUID()
		reqID := util.NewUUID()
		callRef := util.NewUUID()
		iid := util.NewUUID()
		futureDeadline := util.DeadlineAfterMS(60_000)

		// Seed active conversation + unpaired ask_user + pending interaction + drifted binding hash!
		if err := h.core.WithState(t.Context(), func(st *host.SessionState) error {
			conv := st.GetConversation("main")
			conv["lifecycle"] = string(records.LifecycleActive)
			conv["activeTurnId"] = turnID
			conv["messageCount"] = uint64(2)
			conv["updatedAt"] = stamp

			uMsg := map[string]any{"index": uint64(0), "role": "user", "content": "need human", "turnId": turnID, "requestId": reqID, "createdAt": stamp}
			aMsg := map[string]any{
				"index": uint64(1), "role": "assistant", "content": "", "blocks": []any{}, "turnId": turnID, "requestId": reqID, "createdAt": stamp,
				"toolCalls": []any{
					map[string]any{"id": "tc_hitl", "callRef": callRef, "name": interaction.AskUserToolName, "arguments": `{"question":"Still there?"}`},
				},
			}
			turnRec := map[string]any{"turnId": turnID, "conversationId": "main", "requestId": reqID, "status": "running", "createdAt": stamp}
			callRec := map[string]any{
				"callRef": callRef, "callId": "tc_hitl", "conversationId": "main", "name": interaction.AskUserToolName,
				"rawArguments": `{"question":"Still there?"}`, "status": "running", "dispatchStarted": true,
				"interactionId": iid, "turnId": turnID, "requestId": reqID, "createdAt": stamp,
			}
			interRec := records.InteractionRecord{
				InteractionID:  iid,
				SessionID:      st.SessionID,
				ConversationID: "main",
				TurnID:         turnID,
				CallRef:        callRef,
				Kind:           records.InteractionKindAskUser,
				Status:         records.InteractionStatusPending,
				Payload:        map[string]any{"question": "Still there?"},
				ExpiresAt:      futureDeadline,
				CreatedAt:      stamp,
			}
			driftedBinding := records.BindingRecord{
				BoundHash:     "000000000000000000000000000000000000000000000000000000000000dead",
				AvailableHash: st.ImplementationInfo.Hash,
				BoundAt:       stamp,
			}
			_, err := h.core.CommitWithTimelineLocked(st, []storage.Change{
				conversationChange(conv),
				turnChange("main", turnID, turnRec),
				messageChange("main", uMsg),
				messageChange("main", aMsg),
				tools.CallChange(callRec),
				{ID: records.InteractionKey(iid), Value: interRec},
				{ID: records.BindingKey, Value: driftedBinding},
			}, host.CommitOptions{SkipBindingSync: true})
			return err
		}); err != nil {
			t.Fatalf("seed drift+HITL session: %v", err)
		}

		// Recovery 1 under drift -> parks in paused(implementation-drift) while keeping interaction pending!
		if _, err := RecoverSessionState(t.Context(), h); err != nil {
			t.Fatalf("RecoverSessionState (drifted): %v", err)
		}
		convDrifted := h.GetConversation(t, "main")
		if strField(convDrifted, "lifecycle") != string(records.LifecyclePaused) ||
			strField(convDrifted, "pauseReason") != string(records.PauseReasonImplementationDrift) {
			t.Fatalf("expected paused(implementation-drift), got lifecycle=%q pauseReason=%q",
				strField(convDrifted, "lifecycle"), strField(convDrifted, "pauseReason"))
		}
		pendingRec, err := h.interactions.Get(t.Context(), iid)
		if err != nil || pendingRec == nil || pendingRec.Status != records.InteractionStatusPending {
			t.Fatalf("pending HITL MUST survive drift parking, got %+v err=%v", pendingRec, err)
		}

		// Restore compatibility by updating binding.boundHash = availableHash, then run Recovery 2!
		if err := h.core.WithState(t.Context(), func(st *host.SessionState) error {
			info, err := h.core.RefreshImplementationInfoLocked(st)
			if err != nil {
				return err
			}
			_, err = h.core.CommitWithTimelineLocked(st, []storage.Change{
				{ID: records.BindingKey, Value: records.BindingRecord{
					BoundHash:     info.AvailableHash,
					AvailableHash: info.AvailableHash,
					BoundAt:       util.NowISO(),
				}},
			}, host.CommitOptions{SkipBindingSync: true})
			return err
		}); err != nil {
			t.Fatalf("restore binding compatibility: %v", err)
		}

		if _, err := RecoverSessionState(t.Context(), h); err != nil {
			t.Fatalf("RecoverSessionState (compatible): %v", err)
		}

		// Resolve surviving ask_user -> resumed driver completes turn!
		if _, err := h.interactions.Resolve(t.Context(), iid, records.InteractionResolution{
			"answer": "yes still here",
		}); err != nil {
			t.Fatalf("Resolve surviving HITL: %v", err)
		}
		h.WaitAllIdle(t, 5*time.Second)

		turn := h.GetTurn(t, "main", turnID)
		if got := strField(turn, "status"); got != "completed" {
			t.Fatalf("resumed turn status = %q, want completed (turn=%#v)", got, turn)
		}
		if got := strField(turn, "output"); got != "resumed cleanly after drift resolved" {
			t.Fatalf("resumed turn output = %q", got)
		}
	})
}

func TestRecoveryPersistedReplaySafetyAndLegacyMaxDepthCeilingFallback(t *testing.T) {
	ctx := t.Context()

	t.Run("PersistedReplayUnsafeAndLegacyHostToolNeverTrustPostRestartIdempotentTrue", func(t *testing.T) {
		h := newTestHarness(t, testHarnessOpts{})
		stamp := util.NowISO()
		turnID := "t-replay-crash"
		reqID := "req-replay-crash"

		if err := h.core.WithState(ctx, func(st *host.SessionState) error {
			conv := st.GetConversation("main")
			conv["lifecycle"] = string(records.LifecycleActive)
			conv["activeTurnId"] = turnID
			conv["messageCount"] = uint64(2)

			uMsg := map[string]any{
				"index": uint64(0), "role": "user", "content": "run tools",
				"turnId": turnID, "requestId": reqID, "createdAt": stamp,
			}
			aMsg := map[string]any{
				"index": uint64(1), "role": "assistant", "content": "",
				"turnId": turnID, "requestId": reqID, "createdAt": stamp,
				"toolCalls": []any{
					// `echo_tool` IS registered as Idempotent: true on current snap!
					map[string]any{"id": "c1", "callRef": "ref_persisted_unsafe", "name": "echo_tool", "arguments": `{}`},
					map[string]any{"id": "c2", "callRef": "ref_legacy_host", "name": "echo_tool", "arguments": `{}`},
					map[string]any{"id": "c3", "callRef": "ref_legacy_builtin", "name": "read_artifact", "arguments": `{}`},
					map[string]any{"id": "c4", "callRef": "ref_persisted_safe", "name": "mutate_tool", "arguments": `{}`},
				},
			}
			turnRec := map[string]any{
				"turnId": turnID, "conversationId": "main", "requestId": reqID, "status": "running", "createdAt": stamp,
			}
			c1 := map[string]any{
				"callRef": "ref_persisted_unsafe", "callId": "c1", "conversationId": "main", "name": "echo_tool",
				"status": "running", "replay": "unsafe", "dispatchStarted": true,
				"turnId": turnID, "requestId": reqID, "createdAt": stamp,
			}
			c2 := map[string]any{
				"callRef": "ref_legacy_host", "callId": "c2", "conversationId": "main", "name": "echo_tool",
				"status": "running", "dispatchStarted": true, // legacy record lacking `replay`!
				"turnId": turnID, "requestId": reqID, "createdAt": stamp,
			}
			c3 := map[string]any{
				"callRef": "ref_legacy_builtin", "callId": "c3", "conversationId": "main", "name": "read_artifact",
				"status": "running", "dispatchStarted": true, // legacy built-in lacking `replay`!
				"turnId": turnID, "requestId": reqID, "createdAt": stamp,
			}
			c4 := map[string]any{
				"callRef": "ref_persisted_safe", "callId": "c4", "conversationId": "main", "name": "mutate_tool",
				"status": "running", "replay": "safe", "dispatchStarted": true,
				"turnId": turnID, "requestId": reqID, "createdAt": stamp,
			}
			_, err := h.core.CommitWithTimelineLocked(st, []storage.Change{
				conversationChange(conv),
				turnChange("main", turnID, turnRec),
				messageChange("main", uMsg),
				messageChange("main", aMsg),
				tools.CallChange(c1),
				tools.CallChange(c2),
				tools.CallChange(c3),
				tools.CallChange(c4),
			}, host.CommitOptions{})
			return err
		}); err != nil {
			t.Fatalf("seed crashed calls: %v", err)
		}

		if _, err := RecoverSessionState(ctx, h); err != nil {
			t.Fatalf("RecoverSessionState: %v", err)
		}

		_ = h.core.WithState(ctx, func(st *host.SessionState) error {
			assertCall := func(ref, wantCode string, wantUncertain bool) {
				t.Helper()
				raw, err := st.Journal.GetRecord(records.CallKey(ref))
				if err != nil {
					t.Fatalf("GetRecord(%s): %v", ref, err)
				}
				m := asMap(raw)
				gotCode := strField(mapField(m, "error"), "code")
				gotUnc := boolField(m, "effectUncertain")
				if strField(m, "status") != string(CallStatusFailed) || gotCode != wantCode || gotUnc != wantUncertain {
					t.Errorf("%s = status:%q code:%q uncertain:%v, want failed/%q/%v",
						ref, strField(m, "status"), gotCode, gotUnc, wantCode, wantUncertain)
				}
			}
			assertCall("ref_persisted_unsafe", "interrupted-unknown", true)
			assertCall("ref_legacy_host", "interrupted-unknown", true)
			assertCall("ref_legacy_builtin", "interrupted-by-crash", false)
			assertCall("ref_persisted_safe", "interrupted-by-crash", false)
			return nil
		})
	})

	t.Run("LegacySubtreeReparentWithoutMaxDepthCeilingRestoresExactCeiling", func(t *testing.T) {
		h := newTestHarness(t, testHarnessOpts{})
		stamp := util.NowISO()
		if err := h.core.WithState(ctx, func(st *host.SessionState) error {
			mainConv := st.GetConversation("main")
			mainConv["depth"] = uint64(0)
			mainConv["remainingDepth"] = uint64(4)
			mainConv["maxDepthCeiling"] = uint64(4)

			p1 := map[string]any{
				"conversationId": "P1", "parentId": "main",
				"depth": uint64(1), "remainingDepth": uint64(3), "maxDepthCeiling": uint64(4),
				"profileKey": "root", "retention": "persistent", "lifecycle": "idle",
				"activeBinding": map[string]any{"model": "p/m1"}, "stagedEvents": []any{}, "messageCount": uint64(0),
				"createdAt": stamp, "updatedAt": stamp,
			}
			// Node A moved under P1 (newDepth=2, newRem=2, newCeiling should become 4),
			// but barrier is legacy (no maxDepthCeiling field) and child B still has stale 2/1/3.
			nodeA := map[string]any{
				"conversationId": "A", "parentId": "P1",
				"depth": uint64(2), "remainingDepth": uint64(2), "maxDepthCeiling": uint64(3),
				"profileKey": "root", "retention": "persistent", "lifecycle": "idle",
				"activeBinding": map[string]any{"model": "p/m1"}, "stagedEvents": []any{}, "messageCount": uint64(0),
				"createdAt": stamp, "updatedAt": stamp,
			}
			nodeB := map[string]any{
				"conversationId": "B", "parentId": "A",
				"depth": uint64(2), "remainingDepth": uint64(1), "maxDepthCeiling": uint64(3),
				"profileKey": "root", "retention": "persistent", "lifecycle": "idle",
				"activeBinding": map[string]any{"model": "p/m1"}, "stagedEvents": []any{}, "messageCount": uint64(0),
				"createdAt": stamp, "updatedAt": stamp,
			}
			legacyBarrier := map[string]any{
				"targetId":          "A",
				"newParentId":       "P1",
				"newDepth":          uint64(2),
				"newRemainingDepth": uint64(2),
				"status":            string(records.SubtreeReparentReparenting),
				"updatedAt":         stamp,
			}
			_, err := h.core.CommitWithTimelineLocked(st, []storage.Change{
				conversationChange(mainConv),
				conversationChange(p1),
				conversationChange(nodeA),
				conversationChange(nodeB),
				{ID: records.SubtreeReparentKey("A"), Value: legacyBarrier},
			}, host.CommitOptions{})
			return err
		}); err != nil {
			t.Fatalf("seed legacy reparent barrier: %v", err)
		}

		if _, err := RecoverSessionState(ctx, h); err != nil {
			t.Fatalf("RecoverSessionState: %v", err)
		}

		_ = h.core.WithState(ctx, func(st *host.SessionState) error {
			a := st.GetConversation("A")
			b := st.GetConversation("B")
			ad, _ := u64Field(a, "depth")
			ar, _ := u64Field(a, "remainingDepth")
			ac, _ := u64Field(a, "maxDepthCeiling")
			bd, _ := u64Field(b, "depth")
			br, _ := u64Field(b, "remainingDepth")
			bc, _ := u64Field(b, "maxDepthCeiling")
			if ad != 2 || ar != 2 || ac != 4 {
				t.Fatalf("recovered A = %d/%d/%d, want 2/2/4", ad, ar, ac)
			}
			if bd != 3 || br != 1 || bc != 4 {
				t.Fatalf("recovered B = %d/%d/%d, want 3/1/4", bd, br, bc)
			}
			if records.HasActiveSubtreeReparent(st.Journal.WorkingSet()) {
				t.Fatal("expected legacy subtree-reparent barrier tombstoned")
			}
			return nil
		})
	})
}
