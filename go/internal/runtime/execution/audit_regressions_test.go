package execution

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/collaboration"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/interaction"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/scheduler"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// ==================== P0-1: Panic Recovery in All Spawned Goroutines & User Callbacks ====================

func TestP0_1_PanicRecoveryAcrossExecuteParseProjectionValidateStreamCredential(t *testing.T) {
	boolTrue := true

	t.Run("ExecutePanicFailsOnlyOffendingCall", func(t *testing.T) {
		panicExecTool, err := definitions.DefineTool(definitions.ToolOptions{
			Name:        "panic_exec",
			Description: "Panics during Execute",
			Parameters:  map[string]any{"type": "object"},
			Idempotent:  &boolTrue,
			Execute: func(context.Context, any, definitions.ToolContext) (any, error) {
				panic("boom-execute")
			},
		})
		if err != nil {
			t.Fatalf("DefineTool: %v", err)
		}

		h := newTestHarness(t, testHarnessOpts{
			extraTools: []*definitions.ToolDefinition{panicExecTool},
			handlers: []streamHandler{
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					return toolCallsStream([]wire.ModelToolCall{
						{ID: "tc_panic", Name: "panic_exec", Arguments: `{}`},
						{ID: "tc_ok", Name: "echo_tool", Arguments: `{"value":"sibling-ok"}`},
					}, 30, 10), nil
				},
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("recovered-after-exec-panic", 20, 8), nil
				},
			},
		})

		adm := h.SendUserMessage(t, "main", "run panicking execute", DirectiveFollowUp)
		h.WaitAllIdle(t, 5*time.Second)

		turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "completed" {
			t.Fatalf("turn status = %q, want completed (turn=%v)", got, turn)
		}
		msgs := h.GetMessages(t, "main")
		var sawPanicErr, sawSiblingOK bool
		for _, m := range msgs {
			if strField(m, "role") != "tool" {
				continue
			}
			switch strField(m, "callId") {
			case "tc_panic":
				if isErr, _ := m["isError"].(bool); isErr && strings.Contains(strField(m, "content"), "boom-execute") {
					sawPanicErr = true
				}
			case "tc_ok":
				if isErr, _ := m["isError"].(bool); !isErr && strings.Contains(strField(m, "content"), "sibling-ok") {
					sawSiblingOK = true
				}
			}
		}
		if !sawPanicErr || !sawSiblingOK {
			t.Fatalf("expected panic_exec error receipt and echo_tool success receipt; sawPanicErr=%v sawSiblingOK=%v msgs=%v",
				sawPanicErr, sawSiblingOK, msgs)
		}
	})

	t.Run("ParsePanicFailsOnlyOffendingCallAndRunsSibling", func(t *testing.T) {
		panicParseTool, err := definitions.DefineTool(definitions.ToolOptions{
			Name:        "panic_parse",
			Description: "Panics during Parse",
			Parameters:  map[string]any{"type": "object"},
			Idempotent:  &boolTrue,
			Parse: func(any) (any, error) {
				panic("boom-parse")
			},
			Execute: func(context.Context, any, definitions.ToolContext) (any, error) {
				return "never", nil
			},
		})
		if err != nil {
			t.Fatalf("DefineTool: %v", err)
		}

		h := newTestHarness(t, testHarnessOpts{
			extraTools: []*definitions.ToolDefinition{panicParseTool},
			handlers: []streamHandler{
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					return toolCallsStream([]wire.ModelToolCall{
						{ID: "tc_parse_panic", Name: "panic_parse", Arguments: `{}`},
						{ID: "tc_sibling", Name: "echo_tool", Arguments: `{"value":"still-ran"}`},
					}, 30, 10), nil
				},
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("recovered-after-parse-panic", 20, 8), nil
				},
			},
		})

		adm := h.SendUserMessage(t, "main", "run panicking parse", DirectiveFollowUp)
		h.WaitAllIdle(t, 5*time.Second)

		turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "completed" {
			t.Fatalf("turn status = %q, want completed (turn=%v)", got, turn)
		}
		msgs := h.GetMessages(t, "main")
		var sawParseErr, sawSiblingOK bool
		for _, m := range msgs {
			if strField(m, "role") != "tool" {
				continue
			}
			switch strField(m, "callId") {
			case "tc_parse_panic":
				if isErr, _ := m["isError"].(bool); isErr && strings.Contains(strField(m, "content"), "invalid-arguments") {
					sawParseErr = true
				}
			case "tc_sibling":
				if isErr, _ := m["isError"].(bool); !isErr && strings.Contains(strField(m, "content"), "still-ran") {
					sawSiblingOK = true
				}
			}
		}
		if !sawParseErr || !sawSiblingOK {
			t.Fatalf("expected parse panic error receipt and sibling success; sawParseErr=%v sawSiblingOK=%v", sawParseErr, sawSiblingOK)
		}
	})

	t.Run("ToModelAndToModelPartsPanicFailOnlyOffendingCalls", func(t *testing.T) {
		panicToModel, err := definitions.DefineTool(definitions.ToolOptions{
			Name:        "panic_tomodel",
			Description: "Panics during ToModel",
			Parameters:  map[string]any{"type": "object"},
			Idempotent:  &boolTrue,
			Execute: func(context.Context, any, definitions.ToolContext) (any, error) {
				return map[string]any{"ok": true}, nil
			},
			ToModel: func(any) string { panic("boom-tomodel") },
		})
		if err != nil {
			t.Fatalf("DefineTool: %v", err)
		}
		panicToModelParts, err := definitions.DefineTool(definitions.ToolOptions{
			Name:        "panic_tomodelparts",
			Description: "Panics during ToModelParts",
			Parameters:  map[string]any{"type": "object"},
			Idempotent:  &boolTrue,
			Execute: func(context.Context, any, definitions.ToolContext) (any, error) {
				return map[string]any{"ok": true}, nil
			},
			ToModelParts: func(any) []definitions.ContentPart { panic("boom-tomodelparts") },
		})
		if err != nil {
			t.Fatalf("DefineTool: %v", err)
		}

		h := newTestHarness(t, testHarnessOpts{
			extraTools: []*definitions.ToolDefinition{panicToModel, panicToModelParts},
			handlers: []streamHandler{
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					return toolCallsStream([]wire.ModelToolCall{
						{ID: "tc_tm", Name: "panic_tomodel", Arguments: `{}`},
						{ID: "tc_tmp", Name: "panic_tomodelparts", Arguments: `{}`},
						{ID: "tc_ok", Name: "echo_tool", Arguments: `{"value":"ok-sibling"}`},
					}, 30, 10), nil
				},
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("all-projected-cleanly", 20, 8), nil
				},
			},
		})

		adm := h.SendUserMessage(t, "main", "test projection panics", DirectiveFollowUp)
		h.WaitAllIdle(t, 5*time.Second)

		turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "completed" {
			t.Fatalf("turn status = %q, want completed", got)
		}
		msgs := h.GetMessages(t, "main")
		var sawTM, sawTMP, sawOK bool
		for _, m := range msgs {
			if strField(m, "role") != "tool" {
				continue
			}
			switch strField(m, "callId") {
			case "tc_tm":
				if isErr, _ := m["isError"].(bool); isErr && strings.Contains(strField(m, "content"), "invalid-tool-projection") {
					sawTM = true
				}
			case "tc_tmp":
				if isErr, _ := m["isError"].(bool); isErr && strings.Contains(strField(m, "content"), "invalid-tool-projection") {
					sawTMP = true
				}
			case "tc_ok":
				if isErr, _ := m["isError"].(bool); !isErr && strings.Contains(strField(m, "content"), "ok-sibling") {
					sawOK = true
				}
			}
		}
		if !sawTM || !sawTMP || !sawOK {
			t.Fatalf("missing expected receipts: sawTM=%v sawTMP=%v sawOK=%v", sawTM, sawTMP, sawOK)
		}
	})

	t.Run("OutputValidatePanicFailsOnlyOffendingCallAndModelRetries", func(t *testing.T) {
		var calls atomic.Int32
		h := newTestHarness(t, testHarnessOpts{
			rootProfileOpts: func(o *definitions.ProfileOptions) {
				o.Completion = definitions.CompletionPolicy{
					Mode: definitions.CompletionModeStrict,
					OutputSchema: map[string]any{
						"type": "object",
						"properties": map[string]any{
							"answer": map[string]any{"type": "string"},
						},
						"required": []any{"answer"},
					},
					OutputValidate: func(context.Context, any, definitions.TurnValidationContext) (definitions.ValidationVerdict, error) {
						if calls.Add(1) == 1 {
							panic("boom-output-validate")
						}
						return definitions.ValidationVerdict{Accepted: true}, nil
					},
				}
			},
			handlers: []streamHandler{
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					return toolCallsStream([]wire.ModelToolCall{
						{ID: "tc_val1", Name: tools.SubmitTurnOutputToolName, Arguments: `{"answer":"first"}`},
					}, 20, 10), nil
				},
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					return toolCallsStream([]wire.ModelToolCall{
						{ID: "tc_val2", Name: tools.SubmitTurnOutputToolName, Arguments: `{"answer":"second"}`},
					}, 20, 10), nil
				},
			},
		})

		adm := h.SendUserMessage(t, "main", "submit output", DirectiveFollowUp)
		h.WaitAllIdle(t, 5*time.Second)

		turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "completed" {
			t.Fatalf("turn status = %q, want completed (turn=%v)", got, turn)
		}
		if calls.Load() != 2 {
			t.Fatalf("OutputValidate calls = %d, want 2", calls.Load())
		}
	})

	t.Run("ProtocolStreamPanicSettlesAttemptAndTurnCleanly", func(t *testing.T) {
		h := newTestHarness(t, testHarnessOpts{
			handlers: []streamHandler{
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					panic("boom-protocol-stream")
				},
			},
		})
		adm := h.SendUserMessage(t, "main", "trigger stream panic", DirectiveFollowUp)
		h.WaitAllIdle(t, 5*time.Second)

		turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "failed" {
			t.Fatalf("turn status = %q, want failed", got)
		}
		if code := strField(mapField(turn, "error"), "code"); code != "internal-error" {
			t.Fatalf("turn error code = %q, want internal-error", code)
		}
		conv := h.GetConversation(t, "main")
		if strField(conv, "lifecycle") != string(records.LifecycleIdle) {
			t.Fatalf("lifecycle = %q, want idle", strField(conv, "lifecycle"))
		}
	})

	t.Run("ResolveCredentialPanicSettlesTurnCleanly", func(t *testing.T) {
		h := newTestHarness(t, testHarnessOpts{
			resolveCred: func(context.Context, string) (string, error) {
				panic("boom-credential")
			},
		})
		adm := h.SendUserMessage(t, "main", "trigger cred panic", DirectiveFollowUp)
		h.WaitAllIdle(t, 5*time.Second)

		turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "failed" {
			t.Fatalf("turn status = %q, want failed", got)
		}
		if code := strField(mapField(turn, "error"), "code"); code != "invalid-credential" {
			t.Fatalf("turn error code = %q, want invalid-credential", code)
		}
		conv := h.GetConversation(t, "main")
		if strField(conv, "lifecycle") != string(records.LifecycleIdle) {
			t.Fatalf("lifecycle = %q, want idle", strField(conv, "lifecycle"))
		}
	})
}

// ==================== P0-2: Atomic Teardown Generation & Panic Post-Turn Drain ====================

type panicOnceWaitGraphHost struct {
	*testExecutionHost
	panicOnce *atomic.Bool
}

func (p *panicOnceWaitGraphHost) WaitGraph() *collaboration.DependencyWaitGraph {
	if p.panicOnce.CompareAndSwap(true, false) {
		panic("injected-turn-loop-panic")
	}
	return p.testExecutionHost.WaitGraph()
}

func TestP0_2_RapidConsecutiveTurnRestartsAndPanicPostTurnDrain(t *testing.T) {
	t.Run("RapidConsecutiveTurnRestartsUnderRace", func(t *testing.T) {
		var turnSeq atomic.Int32
		h := newTestHarness(t, testHarnessOpts{})
		h.proto.fallback = func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
			n := turnSeq.Add(1)
			return textReplyStream(fmt.Sprintf("reply-%d", n), 10, 5), nil
		}

		// Queue rapid back-to-back turns and concurrently race WaitUntilStopped + StartTurn!
		for i := range 20 {
			adm := h.SendUserMessage(t, "main", fmt.Sprintf("turn-%d", i), DirectiveFollowUp)
			drv := h.DriverFor("main")
			if err := drv.WaitUntilStopped(t.Context()); err != nil {
				t.Fatalf("WaitUntilStopped(%d): %v", i, err)
			}
			// Immediately after WaitUntilStopped, ActiveDrivers["main"] MUST already be cleared
			// (atomic teardown under SessionCore.mu -> driver.mu).
			_ = h.core.WithState(t.Context(), func(st *host.SessionState) error {
				if st.IsDriverActive("main") && !drv.IsRunning() {
					t.Errorf("iteration %d: ActiveDrivers[main]==true while drv.IsRunning()==false", i)
				}
				return nil
			})
			if adm.Outcome.TurnID != "" {
				// Concurrently invoke stale StartTurn(oldTurnID) to ensure it is a clean no-op!
				drv.StartTurn(adm.Outcome.TurnID, util.NewUUID())
			}
		}
		h.WaitAllIdle(t, 5*time.Second)

		if got := turnSeq.Load(); got != 20 {
			t.Fatalf("completed model turns = %d, want 20", got)
		}
		_ = h.core.WithState(t.Context(), func(st *host.SessionState) error {
			if st.IsDriverActive("main") {
				t.Fatalf("expected ActiveDrivers[main] cleared after all turns idle")
			}
			return nil
		})
	})

	t.Run("PanicRecoveryDrainsQueuedFollowUp", func(t *testing.T) {
		turn1Sampling := make(chan struct{})
		releaseTurn1 := make(chan struct{})
		var reqNum atomic.Int32

		h := newTestHarness(t, testHarnessOpts{
			handlers: []streamHandler{
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					reqNum.Add(1)
					close(turn1Sampling)
					<-releaseTurn1
					return textReplyStream("turn1-before-panic", 20, 5), nil
				},
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					reqNum.Add(1)
					return textReplyStream("followup-ran-after-panic", 20, 5), nil
				},
			},
		})

		var panicOnce atomic.Bool
		panicOnce.Store(true)
		wrappedHost := &panicOnceWaitGraphHost{testExecutionHost: h, panicOnce: &panicOnce}
		drv := NewConversationTurnDriver(h.core, wrappedHost, "main")
		h.mu.Lock()
		h.drivers["main"] = drv
		h.mu.Unlock()

		// Start Turn 1, wait until it is sampling, then queue a followUp directive!
		adm1 := h.SendUserMessage(t, "main", "turn 1 will panic", DirectiveFollowUp)
		<-turn1Sampling
		adm2 := h.SendUserMessage(t, "main", "queued followup survives panic", DirectiveFollowUp)
		if !adm2.Queued {
			t.Fatalf("expected followUp to be queued while Turn 1 is active")
		}

		// Release Turn 1 so it hits CompletionGate -> WaitGraph() -> panic inside runTurnLoop!
		close(releaseTurn1)
		h.WaitAllIdle(t, 5*time.Second)

		turn1 := h.GetTurn(t, "main", adm1.Outcome.TurnID)
		if got := strField(turn1, "status"); got != "failed" {
			t.Fatalf("turn1 status = %q, want failed", got)
		}
		if code := strField(mapField(turn1, "error"), "code"); code != "internal-error" {
			t.Fatalf("turn1 error code = %q, want internal-error", code)
		}

		// Verify the queued followUp was drained and completed as Turn 2!
		if got := reqNum.Load(); got != 2 {
			t.Fatalf("expected followUp turn to execute after panic recovery (reqNum=%d, want 2)", got)
		}
		msgs := h.GetMessages(t, "main")
		var sawFollowUpReply bool
		for _, m := range msgs {
			if strField(m, "role") == "assistant" && strField(m, "content") == "followup-ran-after-panic" {
				sawFollowUpReply = true
			}
		}
		if !sawFollowUpReply {
			t.Fatalf("expected queued followUp reply persisted after panic recovery; msgs=%v", msgs)
		}
	})
}

// ==================== P0-3: Preserve origMsgCount in Phase1CloseSeals During Chunked Recovery ====================

func TestP0_3_ChunkedCrashRecoveryPreservesOrigMsgCountInPhase1CloseSeals(t *testing.T) {
	h := newTestHarness(t, testHarnessOpts{})

	// Seed a crashed active non-root ephemeral child conversation with origMsgCount = 2
	// and enough unpaired tool calls + large error/name records to force CommitBoundedSettlementLocked
	// into multi-batch (> 512 KiB) chunked mode!
	const (
		childCID     = "eph-chunked-rec"
		origMsgCount = uint64(2)
		numCalls     = 40
	)
	bigTail := strings.Repeat("Z", 16*1024) // 40 * ~16 KiB > 640 KiB > 512 KiB!

	toolCalls := make([]any, 0, numCalls)
	seedChanges := make([]storage.Change, 0, numCalls+5)
	stamp := util.NowISO()

	for i := range numCalls {
		cref := fmt.Sprintf("cref-chunk-%03d", i)
		cidVal := fmt.Sprintf("tc-%03d", i)
		toolCalls = append(toolCalls, map[string]any{
			"id":        cidVal,
			"callRef":   cref,
			"name":      "echo_tool",
			"arguments": `{"value":"x"}`,
		})
		// Already-settled call with a ~16 KiB receiptContent missing its paired tool message
		// so buildRecoveryPairedReceiptsLocked emits 40 paired receipt messages totalling > 640 KiB!
		seedChanges = append(seedChanges, storage.Change{
			ID: records.CallKey(cref),
			Value: map[string]any{
				"callRef":         cref,
				"callId":          cidVal,
				"conversationId":  childCID,
				"name":            "echo_tool",
				"status":          "succeeded",
				"dispatchStarted": true,
				"receiptContent":  fmt.Sprintf("receipt-%03d-%s", i, bigTail),
				"receiptIsError":  false,
				"turnId":          "t-eph-crash",
				"requestId":       "r-eph-crash",
				"createdAt":       stamp,
				"finishedAt":      stamp,
			},
		})
	}

	seedChanges = append(seedChanges,
		storage.Change{
			ID: records.ConversationKey(childCID),
			Value: map[string]any{
				"conversationId": childCID,
				"parentId":       "main",
				"depth":          uint64(1),
				"profileKey":     "ephemeral_worker",
				"retention":      string(definitions.RetentionEphemeral),
				"lifecycle":      string(records.LifecycleActive),
				"activeTurnId":   "t-eph-crash",
				"messageCount":   origMsgCount,
				"stagedEvents":   []any{},
				"activeBinding":  map[string]any{"model": "p/m1"},
				"createdAt":      stamp,
				"updatedAt":      stamp,
			},
		},
		storage.Change{
			ID: records.TurnKey(childCID, "t-eph-crash"),
			Value: map[string]any{
				"turnId":         "t-eph-crash",
				"conversationId": childCID,
				"requestId":      "r-eph-crash",
				"status":         "running",
				"createdAt":      stamp,
			},
		},
		storage.Change{
			ID: records.MessageKey(childCID, 0),
			Value: map[string]any{
				"index":     uint64(0),
				"role":      "user",
				"content":   "start ephemeral",
				"turnId":    "t-eph-crash",
				"requestId": "r-eph-crash",
				"createdAt": stamp,
			},
		},
		storage.Change{
			ID: records.MessageKey(childCID, 1),
			Value: map[string]any{
				"index":     uint64(1),
				"role":      "assistant",
				"content":   "",
				"model":     "p/m1",
				"toolCalls": toolCalls,
				"turnId":    "t-eph-crash",
				"requestId": "r-eph-crash",
				"createdAt": stamp,
			},
		},
	)

	var preRecoverCommits int
	if err := h.core.WithState(t.Context(), func(st *host.SessionState) error {
		// Commit seed changes in chunks via CommitWithTimelineLocked (each under 1 MiB).
		for start := 0; start < len(seedChanges); start += 15 {
			end := min(start+15, len(seedChanges))
			if _, err := h.core.CommitWithTimelineLocked(st, seedChanges[start:end], host.CommitOptions{}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed crashed ephemeral: %v", err)
	}
	h.watch.mu.Lock()
	preRecoverCommits = len(h.watch.commits)
	h.watch.mu.Unlock()

	if _, err := RecoverSessionState(t.Context(), h); err != nil {
		t.Fatalf("RecoverSessionState: %v", err)
	}

	h.watch.mu.Lock()
	recoveryBatches := append([]*storage.CommitBatch(nil), h.watch.commits[preRecoverCommits:]...)
	h.watch.mu.Unlock()

	if len(recoveryBatches) < 3 {
		t.Fatalf("expected multi-batch (> 512 KiB) chunked recovery, got %d batches", len(recoveryBatches))
	}

	// Batch 1 (Phase1CloseSeals) MUST close childCID while retaining origMsgCount == 2!
	batch1 := recoveryBatches[0]
	var batch1Conv map[string]any
	for _, ch := range batch1.Changes {
		if ch.ID == records.ConversationKey(childCID) {
			batch1Conv, _ = ch.Value.(map[string]any)
		}
		if strings.HasPrefix(ch.ID, records.ConvPrefix+childCID+":msg:") {
			t.Fatalf("Batch 1 (Phase1CloseSeals) must not write paired receipt messages, found %q", ch.ID)
		}
	}
	if batch1Conv == nil {
		t.Fatalf("Batch 1 missing Phase1CloseSeal for %s", childCID)
	}
	if strField(batch1Conv, "lifecycle") != string(records.LifecycleClosed) {
		t.Fatalf("Batch 1 lifecycle = %q, want closed", strField(batch1Conv, "lifecycle"))
	}
	gotBatch1Count, ok := u64Field(batch1Conv, "messageCount")
	if !ok || gotBatch1Count != origMsgCount {
		t.Fatalf("Batch 1 (Phase1CloseSeals) messageCount = %d, want origMsgCount=%d (must NOT pre-bump before Phase 2!)",
			gotBatch1Count, origMsgCount)
	}

	// Verify each Phase 2 batch advances messageCount atomically to maxMsgIdxInBatch + 1!
	seenPhase2 := 0
	for bi := 1; bi < len(recoveryBatches); bi++ {
		var maxIdx uint64
		hasMsg := false
		var convCount uint64
		hasConv := false
		for _, ch := range recoveryBatches[bi].Changes {
			if cid, idx, ok := records.ParseMessageKey(ch.ID); ok && cid == childCID {
				if !hasMsg || idx > maxIdx {
					maxIdx = idx
					hasMsg = true
				}
			}
			if ch.ID == records.ConversationKey(childCID) {
				if m, ok := ch.Value.(map[string]any); ok {
					convCount, hasConv = u64Field(m, "messageCount")
				}
			}
		}
		if hasMsg {
			seenPhase2++
			if !hasConv || convCount != maxIdx+1 {
				t.Fatalf("Phase 2 batch %d wrote max msg index %d but conversation messageCount=%d (hasConv=%v), want %d",
					bi, maxIdx, convCount, hasConv, maxIdx+1)
			}
		}
	}
	if seenPhase2 < 2 {
		t.Fatalf("expected >= 2 Phase 2 receipt chunks, got %d", seenPhase2)
	}

	// Final converged conversation MUST have messageCount == origMsgCount + numCalls.
	finalConv := h.GetConversation(t, childCID)
	finalCount, _ := u64Field(finalConv, "messageCount")
	if finalCount != origMsgCount+numCalls {
		t.Fatalf("final messageCount = %d, want %d", finalCount, origMsgCount+numCalls)
	}
}

// ==================== P1-1: Canonical 408 turn-duration-exceeded Across CompletionGate ====================

func TestP1_1_CompletionGateExpiryReturnsCanonicalTurnDurationExceeded(t *testing.T) {
	t.Run("Step1_ScheduledToolGate", func(t *testing.T) {
		durMS := uint64(80)
		maxConc := uint64(2)
		toolReleased := make(chan struct{})
		slowAsyncTool, err := definitions.DefineTool(definitions.ToolOptions{
			Name:        "slow_deferred_tool",
			Description: "Runs slowly so Step 1 CompletionGate drains it",
			Parameters:  map[string]any{"type": "object"},
			Execute: func(ctx context.Context, _ any, _ definitions.ToolContext) (any, error) {
				select {
				case <-toolReleased:
				case <-ctx.Done():
				}
				return map[string]any{"done": true}, nil
			},
		})
		if err != nil {
			t.Fatalf("DefineTool: %v", err)
		}
		defer close(toolReleased)

		h := newTestHarness(t, testHarnessOpts{
			extraTools: []*definitions.ToolDefinition{slowAsyncTool},
			rootProfileOpts: func(o *definitions.ProfileOptions) {
				o.Limits.TurnDurationMS = &durMS
				o.ToolScheduling = &definitions.ToolSchedulingOptions{
					MaxConcurrentTools: &maxConc,
				}
			},
			handlers: []streamHandler{
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					return toolCallsStream([]wire.ModelToolCall{
						{ID: "tc_slow", Name: "slow_deferred_tool", Arguments: `{}`},
					}, 20, 10), nil
				},
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("candidate-while-tool-runs", 20, 10), nil
				},
			},
		})

		adm := h.SendUserMessage(t, "main", "trigger step 1 timeout", DirectiveFollowUp)
		h.WaitAllIdle(t, 5*time.Second)

		turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "failed" {
			t.Fatalf("turn status = %q, want failed", got)
		}
		if code := strField(mapField(turn, "error"), "code"); code != "turn-duration-exceeded" {
			t.Fatalf("Step 1 error code = %q, want turn-duration-exceeded (turn=%v)", code, turn)
		}
	})

	t.Run("Step2_DelegationGate", func(t *testing.T) {
		durMS := uint64(100)
		childRelease := make(chan struct{})
		defer close(childRelease)

		h := newTestHarness(t, testHarnessOpts{
			rootProfileOpts: func(o *definitions.ProfileOptions) {
				o.Limits.TurnDurationMS = &durMS
			},
			handlers: []streamHandler{
				// Parent spawns a child with a prompt (creates open running delegation).
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					return toolCallsStream([]wire.ModelToolCall{
						{
							ID:        "tc_sp",
							Name:      tools.ConversationSpawnToolName,
							Arguments: `{"conversationId":"slow-worker","profileId":"worker","prompt":"do slow work"}`,
						},
					}, 20, 10), nil
				},
			},
		})
		h.proto.fallback = func(ctx context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
			// Distinguish child conversation vs parent conversation by system prompt.
			if strings.Contains(req.System, "Persistent worker.") {
				select {
				case <-childRelease:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return textReplyStream("child-done", 10, 5), nil
			}
			// Parent replies immediately -> enters Step 2 DelegationGate while child is running (non-HITL-blocked)!
			return textReplyStream("parent-done-candidate", 10, 5), nil
		}

		adm := h.SendUserMessage(t, "main", "delegate and wait", DirectiveFollowUp)
		// Wait for parent turn to fail with turn-duration-exceeded.
		if err := h.DriverFor("main").WaitUntilStopped(t.Context()); err != nil {
			t.Fatalf("WaitUntilStopped(main): %v", err)
		}

		turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "failed" {
			t.Fatalf("parent turn status = %q, want failed", got)
		}
		if code := strField(mapField(turn, "error"), "code"); code != "turn-duration-exceeded" {
			t.Fatalf("Step 2 error code = %q, want turn-duration-exceeded (turn=%v)", code, turn)
		}
	})

	t.Run("Step3_SettlePolicy", func(t *testing.T) {
		durMS := uint64(80)
		h := newTestHarness(t, testHarnessOpts{
			rootProfileOpts: func(o *definitions.ProfileOptions) {
				o.Limits.TurnDurationMS = &durMS
				o.Completion = definitions.CompletionPolicy{
					Mode: definitions.CompletionModeOpen,
					OnBeforeSettle: func(ctx context.Context, _ definitions.TurnSettleContext) (definitions.SettleDecision, error) {
						<-ctx.Done()
						return definitions.SettleDecision{}, ctx.Err()
					},
				}
			},
			handlers: []streamHandler{
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("candidate-blocked-in-settle", 10, 5), nil
				},
			},
		})

		adm := h.SendUserMessage(t, "main", "trigger step 3 timeout", DirectiveFollowUp)
		h.WaitAllIdle(t, 5*time.Second)

		turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "failed" {
			t.Fatalf("turn status = %q, want failed", got)
		}
		if code := strField(mapField(turn, "error"), "code"); code != "turn-duration-exceeded" {
			t.Fatalf("Step 3 error code = %q, want turn-duration-exceeded (turn=%v)", code, turn)
		}
	})
}

// ==================== P1-6: Hydrate Offloaded CAS `prepared` Stubs on Recovered Approved Tools ====================

func TestP1_6_RecoveredApprovedToolHydratesOffloadedPreparedStub(t *testing.T) {
	bigPayload := strings.Repeat("H", 70*1024) // > 64 KiB -> offloaded to CAS stub!

	t.Run("HydratesFullArgumentsNotStub", func(t *testing.T) {
		var receivedPayload atomic.Value
		approvalOpened := make(chan string, 1)

		bigTool, err := definitions.DefineTool(definitions.ToolOptions{
			Name:           "big_approved_tool",
			Description:    "Approval-gated tool accepting >64 KiB args",
			ApprovalPolicy: definitions.ApprovalPolicyAlways,
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"blob": map[string]any{"type": "string"},
				},
				"required": []any{"blob"},
			},
			Execute: func(_ context.Context, args any, _ definitions.ToolContext) (any, error) {
				m, _ := args.(map[string]any)
				if _, isStub := m["artifactRef"]; isStub && len(m) == 2 {
					return nil, errors.NewService("stub-leaked", 500, "received raw CAS stub instead of hydrated args!", nil)
				}
				blob, _ := m["blob"].(string)
				receivedPayload.Store(blob)
				return map[string]any{"len": len(blob)}, nil
			},
		})
		if err != nil {
			t.Fatalf("DefineTool: %v", err)
		}

		rawArgsJSON, _ := json.Marshal(map[string]any{"blob": bigPayload})

		h := newTestHarness(t, testHarnessOpts{
			extraTools: []*definitions.ToolDefinition{bigTool},
			handlers: []streamHandler{
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					return toolCallsStream([]wire.ModelToolCall{
						{ID: "tc_big", Name: "big_approved_tool", Arguments: string(rawArgsJSON)},
					}, 30, 10), nil
				},
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("big-recovered-ok", 20, 8), nil
				},
			},
		})
		h.interactions = interaction.NewInteractionChannel(h.core, func(rec records.InteractionRecord) {
			if rec.Status == records.InteractionStatusPending {
				select {
				case approvalOpened <- rec.InteractionID:
				default:
				}
			}
		})

		adm := h.SendUserMessage(t, "main", "run big approval tool", DirectiveFollowUp)
		iid := <-approvalOpened

		// Verify the persisted call record holds an offloaded 2-key CAS stub!
		var callRef string
		_ = h.core.WithState(t.Context(), func(st *host.SessionState) error {
			for k, raw := range st.Journal.WorkingSet() {
				if strings.HasPrefix(k, records.CallPrefix) {
					m, _ := raw.(map[string]any)
					if strField(m, "interactionId") == iid {
						callRef = strField(m, "callRef")
						if _, _, isStub := records.ParseOffloadStub(m["prepared"]); !isStub {
							t.Errorf("expected offloaded CAS stub for >64 KiB prepared args, got %T", m["prepared"])
						}
					}
				}
			}
			return nil
		})
		if callRef == "" {
			t.Fatalf("failed to locate pending call for interaction %s", iid)
		}

		// Simulate crash/reopen: spin up a fresh host sharing the SAME core/journal/artifactsDir
		// after discarding the old in-memory driver (leaving durable pending HITL in workingSet!).
		// First pause via aborting the old driver's wait cleanly by cancelling only its context?
		// Better: seed directly onto a fresh testExecutionHost backed by a reopened journal over the same dir!
		// Wait: let's reopen the journal from disk just like a real process crash!
		dir := h.dir
		artDir := filepath.Join(dir, "artifacts")
		// Abort old driver? No, we want the durable state BEFORE any cancel! Copy dir to a fresh temp dir!
		crashDir := t.TempDir()
		copyDirTree(t, dir, crashDir)
		_ = artDir

		// Cleanly cancel the original harness so t.Cleanup finishes fast.
		_ = h.DriverFor("main").SubmitCancel(t.Context(), PendingCancelState{RequestID: util.NewUUID()})

		// Reopen from crashDir with a brand new Journal, SessionCore, InteractionChannel, and host!
		h2 := reopenTestHarnessFromDir(t, crashDir, testHarnessOpts{
			extraTools: []*definitions.ToolDefinition{bigTool},
			handlers: []streamHandler{
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("big-recovered-ok", 20, 8), nil
				},
			},
		})

		recRes, err := RecoverSessionState(t.Context(), h2)
		if err != nil {
			t.Fatalf("RecoverSessionState: %v", err)
		}
		if len(recRes.ResumedInteractions) != 1 || recRes.ResumedInteractions[0] != iid {
			t.Fatalf("expected resumed interaction %q, got %+v", iid, recRes)
		}

		// Approve the recovered pending interaction!
		if _, err := h2.interactions.Resolve(t.Context(), iid, map[string]any{"approved": true}); err != nil {
			t.Fatalf("Resolve(approve): %v", err)
		}
		h2.WaitAllIdle(t, 5*time.Second)

		gotBlob, _ := receivedPayload.Load().(string)
		if len(gotBlob) != len(bigPayload) || gotBlob != bigPayload {
			t.Fatalf("Execute received blob len=%d, want full hydrated len=%d", len(gotBlob), len(bigPayload))
		}
		turn := h2.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "completed" {
			t.Fatalf("recovered turn status = %q, want completed (turn=%v)", got, turn)
		}
	})

	t.Run("MissingCASArtifactFailsCallCleanlyWithPairedErrorReceipt", func(t *testing.T) {
		var executed atomic.Bool
		approvalOpened := make(chan string, 1)

		bigTool, err := definitions.DefineTool(definitions.ToolOptions{
			Name:           "big_missing_art_tool",
			Description:    "Approval-gated tool whose CAS artifact disappears",
			ApprovalPolicy: definitions.ApprovalPolicyAlways,
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"blob": map[string]any{"type": "string"},
				},
				"required": []any{"blob"},
			},
			Execute: func(context.Context, any, definitions.ToolContext) (any, error) {
				executed.Store(true)
				return "should-not-run", nil
			},
		})
		if err != nil {
			t.Fatalf("DefineTool: %v", err)
		}
		rawArgsJSON, _ := json.Marshal(map[string]any{"blob": bigPayload})

		h := newTestHarness(t, testHarnessOpts{
			extraTools: []*definitions.ToolDefinition{bigTool},
			handlers: []streamHandler{
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					return toolCallsStream([]wire.ModelToolCall{
						{ID: "tc_big_missing", Name: "big_missing_art_tool", Arguments: string(rawArgsJSON)},
					}, 30, 10), nil
				},
			},
		})
		h.interactions = interaction.NewInteractionChannel(h.core, func(rec records.InteractionRecord) {
			if rec.Status == records.InteractionStatusPending {
				select {
				case approvalOpened <- rec.InteractionID:
				default:
				}
			}
		})

		adm := h.SendUserMessage(t, "main", "run big tool", DirectiveFollowUp)
		iid := <-approvalOpened

		var stubRef string
		_ = h.core.WithState(t.Context(), func(st *host.SessionState) error {
			for k, raw := range st.Journal.WorkingSet() {
				if strings.HasPrefix(k, records.CallPrefix) {
					m, _ := raw.(map[string]any)
					if strField(m, "interactionId") == iid {
						stubRef, _, _ = records.ParseOffloadStub(m["prepared"])
					}
				}
			}
			return nil
		})
		if stubRef == "" {
			t.Fatalf("expected offloaded prepared stub ref")
		}

		crashDir := t.TempDir()
		copyDirTree(t, h.dir, crashDir)
		// Delete the CAS prepared artifact file in the crash copy!
		if err := os.Remove(filepath.Join(crashDir, "artifacts", stubRef+".json")); err != nil {
			t.Fatalf("remove CAS artifact: %v", err)
		}

		_ = h.DriverFor("main").SubmitCancel(t.Context(), PendingCancelState{RequestID: util.NewUUID()})

		h2 := reopenTestHarnessFromDir(t, crashDir, testHarnessOpts{
			extraTools: []*definitions.ToolDefinition{bigTool},
			handlers: []streamHandler{
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("handled-missing-artifact", 20, 8), nil
				},
			},
		})
		if _, err := RecoverSessionState(t.Context(), h2); err != nil {
			t.Fatalf("RecoverSessionState: %v", err)
		}
		if _, err := h2.interactions.Resolve(t.Context(), iid, map[string]any{"approved": true}); err != nil {
			t.Fatalf("Resolve(approve): %v", err)
		}
		h2.WaitAllIdle(t, 5*time.Second)

		if executed.Load() {
			t.Fatalf("tool Execute MUST NOT run when CAS prepared hydration fails")
		}
		turn := h2.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "completed" {
			t.Fatalf("turn status = %q, want completed after paired error receipt", got)
		}
		msgs := h2.GetMessages(t, "main")
		var sawArtErr bool
		for _, m := range msgs {
			if strField(m, "role") == "tool" && strings.Contains(strField(m, "content"), "artifact-unavailable") {
				sawArtErr = true
			}
		}
		if !sawArtErr {
			t.Fatalf("expected paired artifact-unavailable tool error receipt, msgs=%v", msgs)
		}
	})
}

// ==================== P1-7: Recovered Pending `tool_approval` Survives Steer & Non-Tool-Cancelling Interrupt ====================

func TestP1_7_RecoveredToolApprovalSurvivesSteerAndNonToolCancellingInterrupt(t *testing.T) {
	t.Run("SurvivesPlainSteerAndNonToolCancellingInterruptThenSucceeds", func(t *testing.T) {
		approvalOpened := make(chan string, 1)
		var toolRan atomic.Bool

		gatedTool, err := definitions.DefineTool(definitions.ToolOptions{
			Name:           "gated_tool",
			Description:    "Approval-gated tool",
			ApprovalPolicy: definitions.ApprovalPolicyAlways,
			Parameters: map[string]any{
				"type":       "object",
				"properties": map[string]any{"msg": map[string]any{"type": "string"}},
			},
			Execute: func(_ context.Context, args any, _ definitions.ToolContext) (any, error) {
				toolRan.Store(true)
				m, _ := args.(map[string]any)
				return map[string]any{"ok": m["msg"]}, nil
			},
		})
		if err != nil {
			t.Fatalf("DefineTool: %v", err)
		}

		h := newTestHarness(t, testHarnessOpts{
			extraTools: []*definitions.ToolDefinition{gatedTool},
			handlers: []streamHandler{
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					return toolCallsStream([]wire.ModelToolCall{
						{ID: "tc_gate", Name: "gated_tool", Arguments: `{"msg":"hi"}`},
					}, 20, 10), nil
				},
			},
		})
		h.interactions = interaction.NewInteractionChannel(h.core, func(rec records.InteractionRecord) {
			if rec.Status == records.InteractionStatusPending {
				select {
				case approvalOpened <- rec.InteractionID:
				default:
				}
			}
		})

		adm := h.SendUserMessage(t, "main", "call gated tool", DirectiveFollowUp)
		iid := <-approvalOpened

		crashDir := t.TempDir()
		copyDirTree(t, h.dir, crashDir)
		_ = h.DriverFor("main").SubmitCancel(t.Context(), PendingCancelState{RequestID: util.NewUUID()})

		h2 := reopenTestHarnessFromDir(t, crashDir, testHarnessOpts{
			extraTools: []*definitions.ToolDefinition{gatedTool},
			handlers: []streamHandler{
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("approved-after-steer-and-interrupt", 20, 8), nil
				},
			},
		})

		if _, err := RecoverSessionState(t.Context(), h2); err != nil {
			t.Fatalf("RecoverSessionState: %v", err)
		}

		// Wait briefly until recovered driver is running and suspended on tool_approval.
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if h2.DriverFor("main").Phase() == PhaseSuspendedWait {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}

		// 1. Send a plain Steer (with user message!) -> MUST NOT cancel recovered tool_approval!
		h2.SendUserMessage(t, "main", "plain steer while waiting approval", DirectiveSteer)
		time.Sleep(40 * time.Millisecond)
		interRec, err := h2.interactions.Get(t.Context(), iid)
		if err != nil || interRec.Status != records.InteractionStatusPending {
			t.Fatalf("plain Steer MUST NOT cancel recovered tool_approval; got status=%v err=%v", interRec, err)
		}

		// 2. Send a non-tool-cancelling Interrupt (CancelRunningTools: false) -> MUST NOT cancel recovered tool_approval!
		var intRes DirectiveAdmissionResult
		if err := h2.core.WithState(t.Context(), func(st *host.SessionState) error {
			var err error
			intRes, err = h2.DriverFor("main").SubmitInterruptLocked(st, DirectiveAdmissionOptions{
				RequestID:          util.NewUUID(),
				Behaviors:          []map[string]any{{"type": "message", "content": "soft interrupt no tool cancel"}},
				CancelRunningTools: false,
			})
			return err
		}); err != nil {
			t.Fatalf("SubmitInterruptLocked(cancelRunningTools=false): %v", err)
		}
		if intRes.Launch != nil {
			intRes.Launch()
		}
		time.Sleep(40 * time.Millisecond)
		interRec, err = h2.interactions.Get(t.Context(), iid)
		if err != nil || interRec.Status != records.InteractionStatusPending {
			t.Fatalf("non-tool-cancelling Interrupt MUST NOT cancel recovered tool_approval; got status=%v err=%v", interRec, err)
		}

		// 3. Now approve the interaction -> tool MUST execute and succeed, and turn completes!
		if _, err := h2.interactions.Resolve(t.Context(), iid, map[string]any{"approved": true}); err != nil {
			t.Fatalf("Resolve(approve): %v", err)
		}
		h2.WaitAllIdle(t, 5*time.Second)

		if !toolRan.Load() {
			t.Fatalf("expected approved tool to execute after surviving steer & soft interrupt")
		}
		turn := h2.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "completed" {
			t.Fatalf("turn status = %q, want completed", got)
		}
	})

	t.Run("CancelRunningToolsInterruptStillCancelsRecoveredToolApproval", func(t *testing.T) {
		approvalOpened := make(chan string, 1)
		var toolRan atomic.Bool

		gatedTool, err := definitions.DefineTool(definitions.ToolOptions{
			Name:           "gated_tool_cancel",
			Description:    "Approval-gated tool cancelled by cancelRunningTools=true",
			ApprovalPolicy: definitions.ApprovalPolicyAlways,
			Parameters:     map[string]any{"type": "object"},
			Execute: func(context.Context, any, definitions.ToolContext) (any, error) {
				toolRan.Store(true)
				return "should-not-run", nil
			},
		})
		if err != nil {
			t.Fatalf("DefineTool: %v", err)
		}

		h := newTestHarness(t, testHarnessOpts{
			extraTools: []*definitions.ToolDefinition{gatedTool},
			handlers: []streamHandler{
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					return toolCallsStream([]wire.ModelToolCall{
						{ID: "tc_gate_c", Name: "gated_tool_cancel", Arguments: `{}`},
					}, 20, 10), nil
				},
			},
		})
		h.interactions = interaction.NewInteractionChannel(h.core, func(rec records.InteractionRecord) {
			if rec.Status == records.InteractionStatusPending {
				select {
				case approvalOpened <- rec.InteractionID:
				default:
				}
			}
		})

		h.SendUserMessage(t, "main", "call gated tool", DirectiveFollowUp)
		iid := <-approvalOpened

		crashDir := t.TempDir()
		copyDirTree(t, h.dir, crashDir)
		_ = h.DriverFor("main").SubmitCancel(t.Context(), PendingCancelState{RequestID: util.NewUUID()})

		h2 := reopenTestHarnessFromDir(t, crashDir, testHarnessOpts{
			extraTools: []*definitions.ToolDefinition{gatedTool},
			handlers: []streamHandler{
				func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("continued-after-hard-interrupt", 20, 8), nil
				},
			},
		})
		if _, err := RecoverSessionState(t.Context(), h2); err != nil {
			t.Fatalf("RecoverSessionState: %v", err)
		}
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if h2.DriverFor("main").Phase() == PhaseSuspendedWait {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}

		var intRes DirectiveAdmissionResult
		if err := h2.core.WithState(t.Context(), func(st *host.SessionState) error {
			var err error
			intRes, err = h2.DriverFor("main").SubmitInterruptLocked(st, DirectiveAdmissionOptions{
				RequestID:          util.NewUUID(),
				Behaviors:          []map[string]any{{"type": "message", "content": "hard interrupt cancel tools"}},
				CancelRunningTools: true,
			})
			return err
		}); err != nil {
			t.Fatalf("SubmitInterruptLocked(cancelRunningTools=true): %v", err)
		}
		if intRes.Launch != nil {
			intRes.Launch()
		}
		h2.WaitAllIdle(t, 5*time.Second)

		if toolRan.Load() {
			t.Fatalf("tool MUST NOT execute when cancelled by cancelRunningTools=true interrupt")
		}
		interRec, err := h2.interactions.Get(t.Context(), iid)
		if err != nil || interRec.Status != records.InteractionStatusCancelled {
			t.Fatalf("expected interaction status=cancelled, got %+v err=%v", interRec, err)
		}
	})
}

// ==================== Crash-Copy & Reopen Helpers ====================

func copyDirTree(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.Walk(src, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, info.Mode())
	})
	if err != nil {
		t.Fatalf("copyDirTree(%s -> %s): %v", src, dst, err)
	}
}

func reopenTestHarnessFromDir(t *testing.T, dir string, opts testHarnessOpts) *testExecutionHost {
	t.Helper()
	// Build identical surface snapshot as newTestHarness via a throwaway harness, then bind reopened journal.
	template := newTestHarness(t, opts)
	var snap = template.core.SurfaceSnapshot()

	artDir := filepath.Join(dir, "artifacts")
	j, err := storage.OpenJournal(filepath.Join(dir, "journal.jsonl"), storage.JournalOpenOptions{
		SessionID:    "sess-exec",
		ArtifactsDir: artDir,
		IndexDir:     filepath.Join(dir, "index"),
	})
	if err != nil {
		t.Fatalf("reopen OpenJournal: %v", err)
	}
	proto := newScriptProtocol(opts.handlers...)
	watch := &recordingWatchSink{}
	resolveCred := opts.resolveCred
	if resolveCred == nil {
		resolveCred = func(context.Context, string) (string, error) { return "test-secret", nil }
	}
	core, err := host.NewSessionCore(host.SessionCoreConfig{
		SessionID:         "sess-exec",
		DataDir:           dir,
		ArtifactsDir:      artDir,
		Journal:           j,
		Surface:           snap,
		BindingFallback:   surface.DefaultBindingFallbackPolicy(),
		Protocol:          proto,
		ResolveCredential: resolveCred,
		WatchSink:         watch,
	})
	if err != nil {
		t.Fatalf("reopen NewSessionCore: %v", err)
	}
	ic := interaction.NewInteractionChannel(core, nil)
	wg := collaboration.NewDependencyWaitGraph()
	wg.SetNotifyHook(core.NotifyStateChange)

	h := &testExecutionHost{
		t:            t,
		dir:          dir,
		core:         core,
		interactions: ic,
		waitGraph:    wg,
		proto:        proto,
		watch:        watch,
		drivers:      make(map[string]*ConversationTurnDriver),
		idleB:        scheduler.NewBroadcaster(),
	}
	h.compactor = NewConversationCompactor(h.OnIdleChange)

	t.Cleanup(func() {
		h.mu.Lock()
		drvs := make([]*ConversationTurnDriver, 0, len(h.drivers))
		for _, d := range h.drivers {
			drvs = append(drvs, d)
		}
		h.mu.Unlock()
		for _, d := range drvs {
			_ = d.AbortForClose(context.Background())
		}
		h.compactor.Close()
		ic.Close()
		core.BeginShutdown(errors.NewService("session-closed", 503, "", nil))
		core.WaitBackground()
		core.FinalizeClosed()
		_ = j.Close()
	})
	return h
}

// ==================== P1-2: CompletionGate Drains Live Scheduled Parallel Tools ====================

func TestP1_2_CompletionGateDrainsLiveScheduledParallelToolWithoutCancelling(t *testing.T) {
	t.Run("DrainsSlowParallelToolAndResamplesWithLateResult", func(t *testing.T) {
		boolTrue := true
		maxConc := uint64(2)

		slowStarted := make(chan struct{})
		slowRelease := make(chan struct{})
		prematureSent := make(chan struct{})
		var slowCancelled atomic.Bool
		var sawAckRunning atomic.Bool
		var sawLateResultInModelReq atomic.Bool
		var modelStep atomic.Int32

		fastTool, err := definitions.DefineTool(definitions.ToolOptions{
			Name:        "fast_sched_tool",
			Description: "Completes immediately to trigger coalescing window",
			Parameters:  map[string]any{"type": "object"},
			Idempotent:  &boolTrue,
			Execute: func(_ context.Context, _ any, _ definitions.ToolContext) (any, error) {
				return map[string]any{"fast": "ok"}, nil
			},
		})
		if err != nil {
			t.Fatalf("DefineTool fast_sched_tool: %v", err)
		}

		slowTool, err := definitions.DefineTool(definitions.ToolOptions{
			Name:        "slow_sched_tool",
			Description: "Runs beyond coalesce window and settles while CompletionGate drains",
			Parameters:  map[string]any{"type": "object"},
			Idempotent:  &boolTrue,
			Execute: func(ctx context.Context, _ any, _ definitions.ToolContext) (any, error) {
				close(slowStarted)
				select {
				case <-slowRelease:
					return map[string]any{"secret": "slow-secret-42"}, nil
				case <-ctx.Done():
					slowCancelled.Store(true)
					return nil, ctx.Err()
				}
			},
		})
		if err != nil {
			t.Fatalf("DefineTool slow_sched_tool: %v", err)
		}

		h := newTestHarness(t, testHarnessOpts{
			extraTools: []*definitions.ToolDefinition{fastTool, slowTool},
			rootProfileOpts: func(o *definitions.ProfileOptions) {
				o.ToolScheduling = &definitions.ToolSchedulingOptions{
					MaxConcurrentTools: &maxConc,
				}
			},
			handlers: []streamHandler{
				// Step 1: emit fast + slow parallel tools together.
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					modelStep.Add(1)
					return toolCallsStream([]wire.ModelToolCall{
						{ID: "tc_fast", Name: "fast_sched_tool", Arguments: `{}`},
						{ID: "tc_slow", Name: "slow_sched_tool", Arguments: `{}`},
					}, 30, 10), nil
				},
				// Step 2: receives interim {"status":"running"} ACK for tc_slow and emits a premature text reply!
				func(_ context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
					modelStep.Add(1)
					for _, m := range req.Messages {
						if strField(m, "role") == "tool" && strField(m, "content") == `{"status":"running"}` {
							sawAckRunning.Store(true)
						}
					}
					close(prematureSent)
					return textReplyStream("premature-reply-before-slow-done", 25, 10), nil
				},
				// Step 3: re-sampled AFTER CompletionGate drained slow_sched_tool and BoundaryCommit materialized tool_scheduling_results!
				func(_ context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
					modelStep.Add(1)
					raw, _ := json.Marshal(req.Messages)
					if strings.Contains(string(raw), "slow-secret-42") {
						sawLateResultInModelReq.Store(true)
					}
					return textReplyStream("final-answer-with-slow-secret-42", 25, 10), nil
				},
			},
		})

		adm := h.SendUserMessage(t, "main", "run parallel tools", DirectiveFollowUp)

		// Wait until slow_sched_tool has started AND Step 2 emitted its premature reply.
		select {
		case <-slowStarted:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for slow_sched_tool to start")
		}
		select {
		case <-prematureSent:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for Step 2 premature reply")
		}

		// Wait for CompletionGate Step 1 to enter PhaseSuspendedWait draining slow_sched_tool.
		drv := h.DriverFor("main")
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if drv.Phase() == PhaseSuspendedWait {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if drv.Phase() != PhaseSuspendedWait {
			t.Fatalf("expected CompletionGate to enter PhaseSuspendedWait draining slow_sched_tool, got phase=%v (slowCancelled=%v)",
				drv.Phase(), slowCancelled.Load())
		}
		if slowCancelled.Load() {
			t.Fatalf("CompletionGate MUST NOT cancel live slow_sched_tool while draining!")
		}

		// Release slow_sched_tool so it completes cleanly and wakes CompletionGate!
		close(slowRelease)
		h.WaitAllIdle(t, 5*time.Second)

		if slowCancelled.Load() {
			t.Fatalf("slow_sched_tool was cancelled instead of drained cleanly")
		}
		if !sawAckRunning.Load() {
			t.Fatalf("Step 2 model request did not receive interim {\"status\":\"running\"} ACK for slow_sched_tool")
		}
		if got := modelStep.Load(); got != 3 {
			t.Fatalf("model steps = %d, want 3 (batch -> premature reply -> re-sample with tool_scheduling_results)", got)
		}
		if !sawLateResultInModelReq.Load() {
			t.Fatalf("Step 3 model request did not include late tool_scheduling_results payload (slow-secret-42)")
		}

		turn := h.GetTurn(t, "main", adm.Outcome.TurnID)
		if got := strField(turn, "status"); got != "completed" {
			t.Fatalf("turn status = %q, want completed (turn=%v)", got, turn)
		}

		msgs := h.GetMessages(t, "main")
		var sawSchedEvent, sawFinalReply bool
		for _, m := range msgs {
			if strField(m, "role") == "event" &&
				strField(m, "event") == records.EventToolSchedulingResults &&
				strings.Contains(strField(m, "content"), "slow-secret-42") {
				sawSchedEvent = true
			}
			if strField(m, "role") == "assistant" && strField(m, "content") == "final-answer-with-slow-secret-42" {
				sawFinalReply = true
			}
		}
		if !sawSchedEvent {
			t.Fatalf("missing persisted tool_scheduling_results event with slow-secret-42; msgs=%v", msgs)
		}
		if !sawFinalReply {
			t.Fatalf("missing final assistant reply after late tool delivery; msgs=%v", msgs)
		}
	})

	t.Run("CommitBatchReceiptsInitializesNilScheduleOnInterimAck", func(t *testing.T) {
		h := newTestHarness(t, testHarnessOpts{})
		drv := h.DriverFor("main")

		// Seed a running call record WITHOUT a "schedule" sub-object.
		const callRef = "cref-nil-sched"
		if err := h.core.WithState(t.Context(), func(st *host.SessionState) error {
			_, err := h.core.CommitWithTimelineLocked(st, []storage.Change{
				tools.CallChange(map[string]any{
					"callRef":         callRef,
					"callId":          "tc_nil_sched",
					"conversationId":  "main",
					"name":            "echo_tool",
					"rawArguments":    `{}`,
					"status":          string(CallStatusRunning),
					"dispatchStarted": true,
					"turnId":          "turn-ack-nil",
					"requestId":       "req-ack-nil",
					"createdAt":       util.NowISO(),
				}),
			}, host.CommitOptions{})
			return err
		}); err != nil {
			t.Fatalf("seed call without schedule: %v", err)
		}

		bctx := &batchDispatchContext{
			driver:            drv,
			turnID:            "turn-ack-nil",
			requestID:         "req-ack-nil",
			responseRef:       "resp-ack-nil",
			schedulingEnabled: true,
			terminal:          map[string]TerminalReceipt{},
			nonAckRefs:        map[string]struct{}{},
		}
		entries := []BatchEntry{{
			CallRef: callRef,
			CallID:  "tc_nil_sched",
			Name:    "echo_tool",
		}}
		if err := drv.commitBatchReceipts(t.Context(), "turn-ack-nil", "req-ack-nil", entries, bctx, true); err != nil {
			t.Fatalf("commitBatchReceipts: %v", err)
		}

		_ = h.core.WithState(t.Context(), func(st *host.SessionState) error {
			raw, _ := st.Journal.GetRecord(tools.CallKey(callRef))
			rec := asMap(raw)
			sched := mapField(rec, "schedule")
			if sched == nil || strField(sched, "ack") != "running" ||
				strField(sched, "batchRef") != "resp-ack-nil" ||
				strField(sched, "callId") != "tc_nil_sched" {
				t.Fatalf("expected initialized schedule with ack=running, got %#v", sched)
			}
			return nil
		})
	})
}

type chanModelStream struct {
	ch            <-chan wire.ModelEvent
	onWaitResult  func()
	waitSignaled  bool
	eventsRead    int
	closed        chan struct{}
	closeOnce     sync.Once
}

func (s *chanModelStream) Next(ctx context.Context) (wire.ModelEvent, error) {
	// Once both deltas (reasoning + text) have been returned AND their synchronous onDelta
	// callbacks (including EmitTransientIfOpen -> SessionCore.mu) have completed, RunModelAttempt
	// enters this 3rd Next() call. Signaling here guarantees zero deadlock when the test locks
	// SessionCore.mu to park Commit 1.
	if s.eventsRead == 2 && !s.waitSignaled && s.onWaitResult != nil {
		s.waitSignaled = true
		s.onWaitResult()
	}
	select {
	case ev, ok := <-s.ch:
		if !ok {
			return wire.ModelEvent{}, io.EOF
		}
		s.eventsRead++
		return ev, nil
	case <-ctx.Done():
		return wire.ModelEvent{}, ctx.Err()
	}
}

func (s *chanModelStream) Close() error {
	if s.closed != nil {
		s.closeOnce.Do(func() { close(s.closed) })
	}
	return nil
}

func TestV150_ReviewP1_2_Commit1CancelRacePreservesPartialOutputAndUsage(t *testing.T) {
	deltaReady := make(chan struct{})
	releaseResult := make(chan struct{})
	streamClosed := make(chan struct{})

	h := newTestHarness(t, testHarnessOpts{
		handlers: []streamHandler{
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				ch := make(chan wire.ModelEvent, 4)
				go func() {
					defer close(ch)
					ch <- wire.ModelEvent{Kind: wire.EventReasoningDelta, BlockIndex: 0, Text: "Pre-commit reasoning."}
					ch <- wire.ModelEvent{Kind: wire.EventTextDelta, BlockIndex: 1, Text: "Commit1 race draft."}
					<-releaseResult
					inTok := uint64(41)
					outTok := uint64(19)
					ch <- wire.ModelEvent{
						Kind:        wire.EventDone,
						Text:        "Commit1 race draft.",
						Blocks:      []map[string]any{{"type": "reasoning", "text": "Pre-commit reasoning."}, {"type": "text", "text": "Commit1 race draft."}},
						StopReason:  "stop",
						Usage:       &wire.Usage{Input: &inTok, Output: &outTok},
						FinalFields: []string{"input", "output"},
					}
				}()
				return &chanModelStream{
					ch:           ch,
					onWaitResult: func() { close(deltaReady) },
					closed:       streamClosed,
				}, nil
			},
		},
	})

	_ = h.SendUserMessage(t, "main", "Trigger Commit 1 cancel race", DirectiveFollowUp)
	select {
	case <-deltaReady:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for deltaReady")
	}

	// Hold SessionCore state lock so Commit 1 in sampling.go blocks right after RunModelAttempt succeeds.
	lockHeld := make(chan struct{})
	releaseLock := make(chan struct{})
	lockDone := make(chan struct{})
	go func() {
		defer close(lockDone)
		_ = h.core.WithState(context.Background(), func(_ *host.SessionState) error {
			close(lockHeld)
			<-releaseLock
			return nil
		})
	}()
	<-lockHeld

	// Release model stream result and wait deterministically until RunModelAttempt has consumed
	// EventDone + io.EOF and closed the stream (guarantees confirmed usage {41, 19} is captured
	// before SubmitCancel arms cancelCh, while sampling remains parked on the held SessionCore lock).
	close(releaseResult)
	select {
	case <-streamClosed:
	case <-time.After(5 * time.Second):
		close(releaseLock)
		t.Fatal("timed out waiting for RunModelAttempt stream close")
	}
	time.Sleep(5 * time.Millisecond)

	// Arm cancel via SubmitCancel (sets pendingCancel + closes cancelCh BEFORE waiting for loopDone).
	drv := h.DriverFor("main")
	cancelDone := make(chan error, 1)
	reclaim := true
	go func() {
		cancelDone <- drv.SubmitCancel(t.Context(), PendingCancelState{
			RequestID:           util.NewUUID(),
			ReclaimQueuedInputs: &reclaim,
		})
	}()

	deadline := time.Now().Add(3 * time.Second)
	for !drv.isCancelled() {
		if time.Now().After(deadline) {
			close(releaseLock)
			t.Fatal("timed out waiting for drv.isCancelled()")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Release SessionCore state lock -> Commit 1 MUST abort, preserve partialOutput + confirmed usage,
	// and write ZERO assistant message.
	close(releaseLock)
	<-lockDone
	if err := <-cancelDone; err != nil {
		t.Fatalf("SubmitCancel: %v", err)
	}
	h.WaitAllIdle(t, 5*time.Second)

	_ = h.core.WithState(t.Context(), func(st *host.SessionState) error {
		msgs, err := st.Journal.LoadConversationMessages("main")
		if err != nil {
			t.Fatalf("LoadConversationMessages: %v", err)
		}
		if len(msgs) != 1 || strField(msgs[0], "role") != "user" {
			t.Fatalf("expected only user message (no assistant commit on Commit-1 cancel race), got %#v", msgs)
		}
		turns, err := st.Journal.LoadConversationTurns("main")
		if err != nil || len(turns) != 1 {
			t.Fatalf("LoadConversationTurns: (%d, err=%v)", len(turns), err)
		}
		if strField(turns[0], "status") != "cancelled" {
			t.Fatalf("expected cancelled turn, got %#v", turns[0])
		}
		po := mapField(turns[0], "partialOutput")
		if po == nil || strField(po, "text") != "Commit1 race draft." {
			t.Fatalf("expected partialOutput preserved on Commit-1 cancel race, got %#v", turns[0])
		}
		if afterIdx, ok := util.ParseSafeNonNegInt(po["afterMessageIndex"]); !ok || afterIdx != 0 {
			t.Fatalf("expected afterMessageIndex=0, got %#v", po["afterMessageIndex"])
		}
		reqRef := strField(po, "requestRef")
		rawAtt, err := st.Journal.GetRecord(records.AttemptKey(reqRef, 1))
		if err != nil {
			t.Fatalf("GetRecord(attempt): %v", err)
		}
		att := asMap(rawAtt)
		if strField(att, "status") != "cancelled" {
			t.Fatalf("expected attempt status=cancelled, got %#v", att)
		}
		usageMap := mapField(att, "usage")
		inTok, okIn := util.ParseSafeNonNegInt(usageMap["input"])
		outTok, okOut := util.ParseSafeNonNegInt(usageMap["output"])
		if !okIn || !okOut || inTok != 41 || outTok != 19 {
			t.Fatalf("expected confirmed usage (41, 19) preserved on cancelled attempt, got %#v", usageMap)
		}
		return nil
	})
}
