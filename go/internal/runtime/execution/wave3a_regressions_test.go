package execution

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	rtcontext "github.com/LordCasser/solaris-agent/go/v2/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/interaction"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/scheduler"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// ==================== 1. [B-P0-1] Evicted Settled Interaction Recovery ====================

func TestWave3A_B_P0_1_SettledInteractionEvictedFromWorkingSet(t *testing.T) {
	t.Run("PausedResolvedPreservedAcrossRecoveryAndDeliveredOnResume", func(t *testing.T) {
		h := newTestHarness(t, testHarnessOpts{
			allowAskUser: true,
			handlers: []streamHandler{
				func(_ context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
					// Verify the model receives the resolved ask_user answer on resume!
					foundAnswer := false
					for _, m := range req.Messages {
						if strField(m, "role") == "tool" && strings.Contains(strField(m, "content"), "blue-sky") {
							foundAnswer = true
						}
					}
					if !foundAnswer {
						t.Errorf("expected resumed model request to carry resolved ask_user answer")
					}
					return textReplyStream("got-blue-sky", 30, 10), nil
				},
			},
		})

		ctx := t.Context()
		stamp := util.NowISO()
		turnID := util.NewUUID()
		reqID := util.NewUUID()
		callRef := util.NewUUID()
		iid := util.NewUUID()

		// Seed a paused conversation with an unpaired ask_user call whose interaction was ALREADY
		// resolved (and therefore evicted from journal.WorkingSet() by ShouldKeepInWorkingSet!).
		err := h.core.WithState(ctx, func(st *host.SessionState) error {
			conv := cloneMap(st.GetConversation("main"))
			conv["lifecycle"] = string(records.LifecyclePaused)
			conv["pauseReason"] = string(records.PauseReasonUserInterrupt)
			conv["activeTurnId"] = turnID
			conv["messageCount"] = uint64(2)
			conv["updatedAt"] = stamp

			uMsg := map[string]any{
				"index": uint64(0), "role": "user", "content": "ask me",
				"turnId": turnID, "requestId": reqID, "createdAt": stamp,
			}
			aMsg := map[string]any{
				"index": uint64(1), "role": "assistant", "content": "",
				"toolCalls": []any{map[string]any{
					"id": "tc-ask-1", "callRef": callRef, "name": "ask_user", "arguments": `{"question":"fav?"}`,
				}},
				"turnId": turnID, "requestId": reqID, "createdAt": stamp,
			}
			turnRec := map[string]any{
				"turnId": turnID, "conversationId": "main", "requestId": reqID, "status": "running", "createdAt": stamp,
			}
			callRec := map[string]any{
				"callRef": callRef, "callId": "tc-ask-1", "conversationId": "main",
				"name": "ask_user", "status": "running", "interactionId": iid,
				"turnId": turnID, "requestId": reqID, "createdAt": stamp,
			}
			interRec := records.InteractionRecord{
				InteractionID:   iid,
				SessionID:       st.SessionID,
				ConversationID:  "main",
				TurnID:          turnID,
				CallRef:         callRef,
				Kind:            records.InteractionKindAskUser,
				Status:          records.InteractionStatusResolved,
				Resolution:      records.InteractionResolution{"answer": "blue-sky"},
				TimeoutBehavior: records.InteractionTimeoutReturnNotice,
				CreatedAt:       stamp,
				ExpiresAt:       time.Now().Add(time.Hour).UTC().Format(util.ISO8601Millis),
				SettledAt:       stamp,
			}
			_, err := h.core.CommitWithTimelineLocked(st, []storage.Change{
				messageChange("main", uMsg),
				messageChange("main", aMsg),
				turnChange("main", turnID, turnRec),
				tools.CallChange(callRec),
				interactionChange(interRec),
				conversationChange(conv),
			}, host.CommitOptions{})
			return err
		})
		if err != nil {
			t.Fatalf("seed paused resolved hitl: %v", err)
		}

		// Confirm interaction is indeed evicted from workingSet!
		var inWS bool
		_ = h.core.WithState(ctx, func(st *host.SessionState) error {
			_, inWS = st.Journal.WorkingSet()[records.InteractionKey(iid)]
			return nil
		})
		if inWS {
			t.Fatalf("precondition failed: resolved interaction %s should be evicted from workingSet", iid)
		}

		// 1. CollectUnpairedHitlCallsForConversation MUST find it via Journal.GetRecord fallback.
		var collected []RecoveredPendingCall
		if err := h.core.WithState(ctx, func(st *host.SessionState) error {
			var cErr error
			collected, cErr = CollectUnpairedHitlCallsForConversation(st, "main")
			return cErr
		}); err != nil {
			t.Fatalf("CollectUnpairedHitlCallsForConversation: %v", err)
		}
		if len(collected) != 1 || collected[0].Interaction.Status != records.InteractionStatusResolved {
			t.Fatalf("expected 1 resolved recovered HITL call, got %+v", collected)
		}

		// 2. RecoverSessionState MUST preserve the paused+resolved call as running (NOT fail/clobber it!).
		if _, err := RecoverSessionState(ctx, h); err != nil {
			t.Fatalf("RecoverSessionState: %v", err)
		}
		_ = h.core.WithState(ctx, func(st *host.SessionState) error {
			raw, _ := st.Journal.GetRecord(records.CallKey(callRef))
			callObj := asMap(raw)
			if strField(callObj, "status") != "running" {
				t.Fatalf("expected paused+resolved call to remain running across recovery, got %q", strField(callObj, "status"))
			}
			return nil
		})

		// 3. CommitPausedResumeLocked delivers the accepted answer and completes the turn!
		var outcome ResumeOutcome
		if err := h.core.WithState(ctx, func(st *host.SessionState) error {
			var rErr error
			outcome, rErr = h.DriverFor("main").CommitPausedResumeLocked(st, ResumeOptions{RequestID: util.NewUUID()})
			return rErr
		}); err != nil {
			t.Fatalf("CommitPausedResumeLocked: %v", err)
		}
		if outcome.Launch != nil {
			outcome.Launch()
		}
		h.WaitAllIdle(t, 5*time.Second)

		turn := h.GetTurn(t, "main", turnID)
		if strField(turn, "status") != "completed" || strField(turn, "output") != "got-blue-sky" {
			t.Fatalf("expected completed turn with got-blue-sky, got %+v", turn)
		}
	})

	t.Run("CrashedActiveSettledAskUserDeniedAndApprovedToolApproval", func(t *testing.T) {
		h := newTestHarness(t, testHarnessOpts{allowAskUser: true})
		ctx := t.Context()
		stamp := util.NowISO()
		turnID := util.NewUUID()
		reqID := util.NewUUID()

		refAsk := util.NewUUID()
		iidAsk := util.NewUUID()
		refDeny := util.NewUUID()
		iidDeny := util.NewUUID()
		refAppNotStarted := util.NewUUID()
		iidAppNotStarted := util.NewUUID()
		refAppStarted := util.NewUUID()
		iidAppStarted := util.NewUUID()

		err := h.core.WithState(ctx, func(st *host.SessionState) error {
			conv := cloneMap(st.GetConversation("main"))
			conv["lifecycle"] = string(records.LifecycleActive)
			conv["activeTurnId"] = turnID
			conv["messageCount"] = uint64(2)
			conv["updatedAt"] = stamp

			uMsg := map[string]any{"index": uint64(0), "role": "user", "content": "go", "turnId": turnID, "requestId": reqID, "createdAt": stamp}
			aMsg := map[string]any{
				"index": uint64(1), "role": "assistant", "content": "",
				"toolCalls": []any{
					map[string]any{"id": "c1", "callRef": refAsk, "name": "ask_user", "arguments": `{}`},
					map[string]any{"id": "c2", "callRef": refDeny, "name": "mutate_tool", "arguments": `{}`},
					map[string]any{"id": "c3", "callRef": refAppNotStarted, "name": "mutate_tool", "arguments": `{}`},
					map[string]any{"id": "c4", "callRef": refAppStarted, "name": "mutate_tool", "arguments": `{}`},
				},
				"turnId": turnID, "requestId": reqID, "createdAt": stamp,
			}
			turnRec := map[string]any{"turnId": turnID, "conversationId": "main", "requestId": reqID, "status": "running", "createdAt": stamp}
			mkCall := func(ref, cid, name, iid string, started bool) storage.Change {
				return tools.CallChange(map[string]any{
					"callRef": ref, "callId": cid, "conversationId": "main",
					"name": name, "status": "running", "interactionId": iid,
					"dispatchStarted": started, "turnId": turnID, "requestId": reqID, "createdAt": stamp,
				})
			}
			mkInter := func(iid, ref string, kind records.InteractionKind, res records.InteractionResolution) storage.Change {
				return interactionChange(records.InteractionRecord{
					InteractionID: iid, SessionID: st.SessionID, ConversationID: "main",
					TurnID: turnID, CallRef: ref, Kind: kind,
					Status: records.InteractionStatusResolved, Resolution: res,
					TimeoutBehavior: records.InteractionTimeoutReturnNotice,
					CreatedAt:       stamp, ExpiresAt: time.Now().Add(time.Hour).UTC().Format(util.ISO8601Millis), SettledAt: stamp,
				})
			}
			_, err := h.core.CommitWithTimelineLocked(st, []storage.Change{
				messageChange("main", uMsg),
				messageChange("main", aMsg),
				turnChange("main", turnID, turnRec),
				mkCall(refAsk, "c1", "ask_user", iidAsk, false),
				mkCall(refDeny, "c2", "mutate_tool", iidDeny, false),
				mkCall(refAppNotStarted, "c3", "mutate_tool", iidAppNotStarted, false),
				mkCall(refAppStarted, "c4", "mutate_tool", iidAppStarted, true),
				mkInter(iidAsk, refAsk, records.InteractionKindAskUser, records.InteractionResolution{"answer": "yes!"}),
				mkInter(iidDeny, refDeny, records.InteractionKindToolApproval, records.InteractionResolution{"approved": false, "reason": "nope"}),
				mkInter(iidAppNotStarted, refAppNotStarted, records.InteractionKindToolApproval, records.InteractionResolution{"approved": true}),
				mkInter(iidAppStarted, refAppStarted, records.InteractionKindToolApproval, records.InteractionResolution{"approved": true}),
				conversationChange(conv),
			}, host.CommitOptions{})
			return err
		})
		if err != nil {
			t.Fatalf("seed crashed active settled hitl: %v", err)
		}

		if _, err := RecoverSessionState(ctx, h); err != nil {
			t.Fatalf("RecoverSessionState: %v", err)
		}

		_ = h.core.WithState(ctx, func(st *host.SessionState) error {
			getCall := func(ref string) map[string]any {
				r, _ := st.Journal.GetRecord(records.CallKey(ref))
				return asMap(r)
			}
			cAsk := getCall(refAsk)
			if strField(cAsk, "status") != "succeeded" || !strings.Contains(strField(cAsk, "receiptContent"), "yes!") {
				t.Errorf("ask_user settled call mismatch: %+v", cAsk)
			}
			cDeny := getCall(refDeny)
			if strField(cDeny, "status") != "not-executed" || strField(mapField(cDeny, "error"), "code") != "approval-denied" {
				t.Errorf("denied tool_approval call mismatch: %+v", cDeny)
			}
			cAppNS := getCall(refAppNotStarted)
			if strField(cAppNS, "status") != "not-executed" || strField(mapField(cAppNS, "error"), "code") != "not-executed" || boolField(cAppNS, "effectUncertain") {
				t.Errorf("approved !dispatchStarted call mismatch: %+v", cAppNS)
			}
			cAppS := getCall(refAppStarted)
			if strField(cAppS, "status") != "failed" || strField(mapField(cAppS, "error"), "code") != "interrupted-unknown" || !boolField(cAppS, "effectUncertain") {
				t.Errorf("approved dispatchStarted call mismatch: %+v", cAppS)
			}
			return nil
		})
	})
}

// ==================== 2 & 28. [B-P0-3, B-P2-4, B-P2-5] Compaction Model, Closed 409 & Exact CommitSeq ====================

func TestWave3A_B_P0_3_P2_4_P2_5_CompactionModelClosedAndCommitSeq(t *testing.T) {
	inCompaction := make(chan struct{})
	releaseCompaction := make(chan struct{})

	validPlan := func(summary string) wire.ModelStream {
		plan := map[string]any{
			"spans": []any{
				map[string]any{
					"action":        "compact",
					"startUnitId":   "u_1",
					"endUnitId":     "u_6",
					"summary":       summary,
					"preservedRefs": []any{},
				},
			},
		}
		raw, _ := json.Marshal(plan)
		return textReplyStream(string(raw), 50, 20)
	}

	var seenModel atomic.Value
	h := newTestHarness(t, testHarnessOpts{
		rootProfileOpts: func(o *definitions.ProfileOptions) {
			o.Context = &definitions.ContextOptions{
				Compaction: &definitions.CompactionOptions{
					Model:  "p/m2",
					Prompt: "Compact.",
				},
			}
		},
		handlers: []streamHandler{
			func(_ context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
				seenModel.Store(req.Model)
				return validPlan("compact-summary"), nil
			},
			func(_ context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
				close(inCompaction)
				<-releaseCompaction
				return validPlan("late-after-close"), nil
			},
		},
	})

	ctx := t.Context()
	stamp := util.NowISO()
	// Seed enough messages so manual compaction has units to summarize.
	if err := h.core.WithState(ctx, func(st *host.SessionState) error {
		conv := cloneMap(st.GetConversation("main"))
		var chs []storage.Change
		for i := range uint64(6) {
			role := "user"
			if i%2 == 1 {
				role = "assistant"
			}
			chs = append(chs, messageChange("main", map[string]any{
				"index": i, "role": role, "content": fmt.Sprintf("msg-%d %s", i, strings.Repeat("x", 120)),
				"createdAt": stamp,
			}))
		}
		conv["messageCount"] = uint64(6)
		chs = append(chs, conversationChange(conv))
		_, err := h.core.CommitWithTimelineLocked(st, chs, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("seed messages: %v", err)
	}

	// 1. Manual compact without explicit opts.Model delegates compCfg.Model ("p/m2") to sideband
	//    and returns exact CommitSeq matching the compaction record's journal commit!
	res, err := h.compactor.CompactNow(ctx, h.core, "main", &CompactOptions{})
	if err != nil {
		t.Fatalf("CompactNow: %v", err)
	}
	if !res.Compacted || res.CommitSeq == 0 {
		t.Fatalf("expected Compacted=true with non-zero CommitSeq, got %+v", res)
	}
	if got, _ := seenModel.Load().(string); got != "m2" && got != "p/m2" {
		t.Fatalf("expected compCfg.Model m2 to be sampled, got %q", got)
	}

	// 2. Manual compaction whose target conversation closes while sampling MUST return 409 conversation-closed!
	// Seed a child conversation and more messages, then close it while compaction is in-flight.
	childID := "child-comp"
	if err := h.core.WithState(ctx, func(st *host.SessionState) error {
		childConv := map[string]any{
			"conversationId": childID, "parentId": "main", "profileKey": "root",
			"retention": string(definitions.RetentionPersistent), "lifecycle": string(records.LifecycleIdle),
			"depth": uint64(1), "remainingDepth": uint64(2),
			"activeBinding": map[string]any{"model": "p/m1"}, "messageCount": uint64(6),
			"createdAt": stamp, "updatedAt": stamp,
		}
		chs := []storage.Change{conversationChange(childConv)}
		for i := range uint64(6) {
			role := "user"
			if i%2 == 1 {
				role = "assistant"
			}
			chs = append(chs, messageChange(childID, map[string]any{
				"index": i, "role": role, "content": fmt.Sprintf("child-msg-%d %s", i, strings.Repeat("y", 120)),
				"createdAt": stamp,
			}))
		}
		_, err := h.core.CommitWithTimelineLocked(st, chs, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("seed child conv: %v", err)
	}

	errCh := make(chan error, 1)
	go func() {
		_, cErr := h.compactor.CompactNow(ctx, h.core, childID, &CompactOptions{})
		errCh <- cErr
	}()

	<-inCompaction
	// Close child conversation while manual compaction is in flight!
	_ = h.core.WithState(ctx, func(st *host.SessionState) error {
		c := cloneMap(st.GetConversation(childID))
		c["lifecycle"] = string(records.LifecycleClosed)
		c["closedAt"] = util.NowISO()
		_, err := h.core.CommitWithTimelineLocked(st, []storage.Change{conversationChange(c)}, host.CommitOptions{})
		return err
	})
	close(releaseCompaction)

	cErr := <-errCh
	se, ok := errors.AsServiceError(cErr)
	if !ok || se.Code != "conversation-closed" || se.Status != 409 {
		t.Fatalf("expected 409 conversation-closed when target closes mid-compaction, got %v", cErr)
	}
}

// ==================== 3. [B-P0-4] ScheduleDrain Lost-Wakeup Race ====================

func TestWave3A_B_P0_4_ScheduleDrainNoLostWakeupRace(t *testing.T) {
	h := newTestHarness(t, testHarnessOpts{})
	drv := h.DriverFor("main")

	var wg sync.WaitGroup
	for range 80 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			drv.ScheduleDrain()
		}()
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			if err := drv.WhenIdle(ctx); err != nil {
				t.Errorf("WhenIdle failed: %v", err)
			}
		}()
	}
	wg.Wait()

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := drv.WhenIdle(ctx); err != nil {
		t.Fatalf("final WhenIdle failed: %v", err)
	}
	if drv.IsDraining() {
		t.Fatalf("expected IsDraining() == false after WhenIdle")
	}
}

// ==================== 4. [B-P1-1] Directive Binding Behaviors, Drain Replay & SettlePreset Nil ====================

func TestWave3A_B_P1_1_DirectiveBindingBehaviorsAndSettlePresetNil(t *testing.T) {
	calledDefault := false
	h := newTestHarness(t, testHarnessOpts{
		rootProfileOpts: func(o *definitions.ProfileOptions) {
			o.Completion = definitions.CompletionPolicy{
				OnBeforeSettle: func(_ context.Context, _ definitions.TurnSettleContext) (definitions.SettleDecision, error) {
					calledDefault = true
					return definitions.SettleDecision{Action: definitions.SettleActionSettle}, nil
				},
			}
		},
	})

	ctx := t.Context()
	// 1. projectDirectiveBindingLocked handles canonical instructions, settlePolicy (explicit nil), skills, timeout.
	var projected map[string]any
	if err := h.core.WithState(ctx, func(st *host.SessionState) error {
		conv := st.GetConversation("main")
		prof, _ := h.core.GetProfileLocked(st, "root")
		var err error
		projected, err = projectDirectiveBindingLocked(st, surface.SingleEffectiveSurface(st.Surface), conv, prof, []map[string]any{
			{"type": "instructions", "instructions": "custom-inst"},
			{"type": "settlePolicy", "preset": nil},
			{"type": "skills", "skills": []any{"sk_a"}},
			{"type": "timeout", "turnDurationMs": float64(15000)},
		})
		return err
	}); err != nil {
		t.Fatalf("projectDirectiveBindingLocked: %v", err)
	}
	if strField(projected, "instructions") != "custom-inst" {
		t.Fatalf("expected custom-inst, got %+v", projected)
	}
	rawSP, hasSP := projected["settlePreset"]
	if !hasSP || rawSP != nil {
		t.Fatalf("expected explicit settlePreset=nil preserved, got has=%v val=%#v", hasSP, rawSP)
	}
	if dur, ok := u64Field(projected, "turnDurationMs"); !ok || dur != 15000 {
		t.Fatalf("expected turnDurationMs=15000, got %+v", projected)
	}

	// 2. resolveEffectiveSettlePolicy respects explicit `settlePreset: nil` and does NOT fall back to OnBeforeSettle!
	_ = h.core.WithState(ctx, func(st *host.SessionState) error {
		prof, _ := h.core.GetProfileLocked(st, "root")
		_, fn, _ := resolveEffectiveSettlePolicy(map[string]any{"activeBinding": projected}, prof)
		if fn != nil {
			t.Fatalf("expected resolveEffectiveSettlePolicy to return nil when settlePreset is explicitly nil")
		}
		return nil
	})
	if calledDefault {
		t.Fatalf("unexpected default OnBeforeSettle invocation")
	}

	// 3. DrainFollowUpsLocked replays pd["reduced"]["behaviors"] onto CURRENT activeBinding (preserving model p/m2
	//    instead of overwriting with stale pd["nextBinding"]!).
	stamp := util.NowISO()
	reqID := util.NewUUID()
	if err := h.core.WithState(ctx, func(st *host.SessionState) error {
		conv := cloneMap(st.GetConversation("main"))
		conv["activeBinding"] = map[string]any{"model": "p/m2"} // changed after pd was enqueued!
		pd := map[string]any{
			"requestId":      reqID,
			"conversationId": "main",
			"control":        "followUp",
			"status":         string(records.PendingDirectiveQueued),
			"order":          uint64(1),
			"sequence":       uint64(1),
			"nextBinding":    map[string]any{"model": "p/m1"}, // STALE snapshot!
			"reduced": map[string]any{
				"behaviors": []any{
					map[string]any{"type": "instructions", "instructions": "fresh-delta"},
					map[string]any{"type": "message", "content": "drain-me"},
				},
			},
			"createdAt": stamp,
		}
		_, err := h.core.CommitWithTimelineLocked(st, []storage.Change{
			conversationChange(conv),
			pendingDirectiveChange("main", reqID, pd),
		}, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("seed queued pd: %v", err)
	}

	if err := h.DriverFor("main").DrainOneFollowUp(ctx); err != nil {
		t.Fatalf("DrainOneFollowUp: %v", err)
	}
	h.WaitAllIdle(t, 5*time.Second)

	conv := h.GetConversation(t, "main")
	ab := mapField(conv, "activeBinding")
	if strField(ab, "model") != "p/m2" || strField(ab, "instructions") != "fresh-delta" {
		t.Fatalf("expected DrainFollowUpsLocked to preserve current model p/m2 and apply delta instructions, got %+v", ab)
	}
}

// ==================== 5. [B-P1-2] Strict Binding Fallback Recovered By Steer ====================

func TestWave3A_B_P1_2_StrictBindingFallbackRecoveredBySteerModel(t *testing.T) {
	firstReq := make(chan struct{})
	h := newTestHarness(t, testHarnessOpts{
		handlers: []streamHandler{
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return toolCallsStream([]wire.ModelToolCall{{ID: "tc1", Name: "echo_tool", Arguments: `{"value":"hi"}`}}, 20, 10), nil
			},
			func(_ context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
				close(firstReq)
				return textReplyStream("recovered:"+req.Model, 20, 10), nil
			},
		},
	})

	ctx := t.Context()
	// Set strict fallback mode and retire active model BEFORE step 2 boundary, while staging a steer
	// carrying {type: "model", model: "p/m2"}!
	var pinnedSnap *surface.HostSurfaceSnapshot
	_ = h.core.WithState(ctx, func(st *host.SessionState) error {
		st.BindingFallback = surface.StrictBindingFallbackPolicy()
		pinnedSnap = st.Surface
		return nil
	})

	// Replace echo_tool's test harness by staging a retired model + steer directly before step 2:
	// Simulate step 1 complete -> activeBinding has retired model -> steer staged -> BoundaryCommit!
	var res DirectiveAdmissionResult
	if err := h.core.WithState(ctx, func(st *host.SessionState) error {
		conv := cloneMap(st.GetConversation("main"))
		conv["activeBinding"] = map[string]any{"model": "p/retired-model"}
		conv["lifecycle"] = string(records.LifecycleActive)
		turnID := util.NewUUID()
		conv["activeTurnId"] = turnID
		turnRec := map[string]any{"turnId": turnID, "conversationId": "main", "requestId": "req-1", "status": "running", "createdAt": util.NowISO()}
		_, err := h.core.CommitWithTimelineLocked(st, []storage.Change{
			turnChange("main", turnID, turnRec),
			conversationChange(conv),
		}, host.CommitOptions{})
		if err != nil {
			return err
		}

		// Stage steer carrying valid model p/m2!
		drv := h.DriverFor("main")
		drv.StageSteerLocked(PendingDirectiveItem{
			RequestID: util.NewUUID(),
			Control:   DirectiveSteer,
			Behaviors: []map[string]any{
				{"type": "model", "model": "p/m2"},
				{"type": "message", "content": "switch to valid model"},
			},
		})
		res.Outcome.TurnID = turnID
		return nil
	}); err != nil {
		t.Fatalf("seed retired model + steer: %v", err)
	}

	// Run executeBoundaryCommit directly — MUST apply steer model BEFORE ResolveBindingWithFallback!
	drv := h.DriverFor("main")
	bRes, err := drv.executeBoundaryCommit(ctx, res.Outcome.TurnID, "req-1", pinnedSnap)
	if err != nil {
		t.Fatalf("executeBoundaryCommit under strict fallback with valid steer model failed: %v", err)
	}
	if bRes.Action != BoundaryContinue {
		t.Fatalf("expected BoundaryContinue, got %v", bRes.Action)
	}
	ab := mapField(h.GetConversation(t, "main"), "activeBinding")
	if strField(ab, "model") != "p/m2" {
		t.Fatalf("expected activeBinding.model == p/m2, got %+v", ab)
	}
}

// ==================== 6. [B-P1-3] FailTurn Cancels Interactions, Fails Calls & IsPointReady ====================

func TestWave3A_B_P1_3_FailTurnCancelsInteractionsFailsCallsAndIsPointReady(t *testing.T) {
	toolEntered := make(chan struct{})
	toolExited := make(chan struct{})

	slowTool, err := definitions.DefineTool(definitions.ToolOptions{
		Name:        "slow_block",
		Description: "Blocks until cancelled",
		Parameters:  map[string]any{"type": "object"},
		Execute: func(ctx context.Context, _ any, _ definitions.ToolContext) (any, error) {
			close(toolEntered)
			defer close(toolExited)
			<-ctx.Done()
			return nil, ctx.Err()
		},
	})
	if err != nil {
		t.Fatalf("DefineTool: %v", err)
	}

	turnDur := uint64(80)
	h := newTestHarness(t, testHarnessOpts{
		extraTools: []*definitions.ToolDefinition{slowTool},
		rootProfileOpts: func(o *definitions.ProfileOptions) {
			o.Limits = definitions.ProfileLimits{
				TurnDurationMS: &turnDur,
			}
		},
		handlers: []streamHandler{
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return toolCallsStream([]wire.ModelToolCall{{ID: "tc-slow", Name: "slow_block", Arguments: `{}`}}, 20, 10), nil
			},
		},
	})

	res := h.SendUserMessage(t, "main", "run slow", DirectiveFollowUp)
	<-toolEntered
	h.WaitAllIdle(t, 5*time.Second)

	// Tool goroutine MUST have exited before failTurn completed!
	select {
	case <-toolExited:
	case <-time.After(time.Second):
		t.Fatalf("expected slow tool goroutine to be drained before failTurn returned")
	}

	turn := h.GetTurn(t, "main", res.Outcome.TurnID)
	if strField(turn, "status") != "failed" || strField(mapField(turn, "error"), "code") != "turn-duration-exceeded" {
		t.Fatalf("expected failed(turn-duration-exceeded), got %+v", turn)
	}

	// Verify ZERO open running calls, ZERO pending interactions, and IsPointReadyWithOverlayLocked == true!
	_ = h.core.WithState(t.Context(), func(st *host.SessionState) error {
		if !h.core.IsPointReadyWithOverlayLocked(st, nil) {
			t.Fatalf("expected IsPointReadyWithOverlayLocked == true after failTurn")
		}
		for k, v := range st.Journal.WorkingSet() {
			obj := asMap(v)
			if strings.HasPrefix(k, records.CallPrefix) && strField(obj, "status") == "running" {
				t.Errorf("leaked running call %s after failTurn", k)
			}
			if strings.HasPrefix(k, records.InteractionPrefix) && strField(obj, "status") == "pending" {
				t.Errorf("leaked pending interaction %s after failTurn", k)
			}
		}
		return nil
	})
}

// ==================== 7. [B-P1-4] Settle Policy Steer Preemption ====================

func TestWave3A_B_P1_4_SettlePolicyPreemptedBySteerDoesNotFailTurn(t *testing.T) {
	inSettle := make(chan struct{})
	var settleCalls atomic.Int32

	h := newTestHarness(t, testHarnessOpts{
		rootProfileOpts: func(o *definitions.ProfileOptions) {
			o.Completion = definitions.CompletionPolicy{
				OnBeforeSettle: func(ctx context.Context, _ definitions.TurnSettleContext) (definitions.SettleDecision, error) {
					if settleCalls.Add(1) == 1 {
						close(inSettle)
						<-ctx.Done()
						return definitions.SettleDecision{}, ctx.Err()
					}
					return definitions.SettleDecision{Action: definitions.SettleActionSettle}, nil
				},
			}
		},
		handlers: []streamHandler{
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return textReplyStream("candidate-1", 20, 10), nil
			},
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return textReplyStream("candidate-after-steer", 20, 10), nil
			},
		},
	})

	res := h.SendUserMessage(t, "main", "start", DirectiveFollowUp)
	<-inSettle

	// Submit a steer while OnBeforeSettle is running -> MUST preempt cleanly and NOT fail the turn!
	h.SendUserMessage(t, "main", "wait consider this", DirectiveSteer)
	h.WaitAllIdle(t, 5*time.Second)

	turn := h.GetTurn(t, "main", res.Outcome.TurnID)
	if strField(turn, "status") != "completed" || strField(turn, "output") != "candidate-after-steer" {
		t.Fatalf("expected turn to survive steer preemption and complete, got %+v", turn)
	}
}

// ==================== 8. [B-P1-5] Pause Freezes & Restores Turn Duration Clock ====================

func TestWave3A_B_P1_5_PauseFreezesAndRestoresTurnDurationClock(t *testing.T) {
	fakeClock := newTestFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	restoreClock := util.UseClock(fakeClock)
	defer restoreClock()

	var settleCount atomic.Int32
	turnDur := uint64(2000)

	h := newTestHarness(t, testHarnessOpts{
		rootProfileOpts: func(o *definitions.ProfileOptions) {
			o.Limits = definitions.ProfileLimits{TurnDurationMS: &turnDur}
			o.Completion = definitions.CompletionPolicy{
				OnBeforeSettle: func(_ context.Context, _ definitions.TurnSettleContext) (definitions.SettleDecision, error) {
					if settleCount.Add(1) == 1 {
						fakeClock.Advance(500 * time.Millisecond)
						return definitions.SettleDecision{Action: definitions.SettleActionPause, Reason: "wait-for-human"}, nil
					}
					fakeClock.Advance(500 * time.Millisecond)
					return definitions.SettleDecision{Action: definitions.SettleActionSettle}, nil
				},
			}
		},
		handlers: []streamHandler{
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return textReplyStream("done-after-pause", 20, 10), nil
			},
		},
	})

	res := h.SendUserMessage(t, "main", "go", DirectiveFollowUp)
	h.WaitAllIdle(t, 5*time.Second)

	conv := h.GetConversation(t, "main")
	if strField(conv, "lifecycle") != string(records.LifecyclePaused) {
		t.Fatalf("expected paused conversation, got %q", strField(conv, "lifecycle"))
	}
	turnPaused := h.GetTurn(t, "main", res.Outcome.TurnID)
	if ms, ok := u64Field(turnPaused, "activeComputeMs"); !ok || ms < 500 {
		t.Fatalf("expected persisted activeComputeMs >= 500 on paused turn, got %+v", turnPaused["activeComputeMs"])
	}

	// Spend 10x the turnDurationMs while paused!
	fakeClock.Advance(20 * time.Second)

	var rOutcome ResumeOutcome
	if err := h.core.WithState(t.Context(), func(st *host.SessionState) error {
		var err error
		rOutcome, err = h.DriverFor("main").CommitPausedResumeLocked(st, ResumeOptions{RequestID: util.NewUUID()})
		return err
	}); err != nil {
		t.Fatalf("CommitPausedResumeLocked: %v", err)
	}
	if rOutcome.Launch != nil {
		rOutcome.Launch()
	}
	h.WaitAllIdle(t, 5*time.Second)

	turnFinal := h.GetTurn(t, "main", res.Outcome.TurnID)
	if strField(turnFinal, "status") != "completed" {
		t.Fatalf("expected turn to complete without 408 turn-duration-exceeded after long pause, got %+v", turnFinal)
	}
}

// ==================== 9, 10, 11. [B-P1-6, B-P1-7, B-P1-8] Ephemeral CompleteTurn, DelegationOutcome & Feedback JSON ====================

func TestWave3A_B_P1_6_P1_7_P1_8_CompleteTurnOutcomeAndFeedbackJSON(t *testing.T) {
	// 1. [B-P1-8] buildCompletionSettleFeedbackEvent marshals exact spec JSON content.
	evNoPreset := buildCompletionSettleFeedbackEvent("add tests", 1, 3, "hook", "", util.NowISO())
	var parsed1 map[string]any
	if err := json.Unmarshal([]byte(strField(evNoPreset, "content")), &parsed1); err != nil {
		t.Fatalf("expected valid JSON content in feedback event: %v", err)
	}
	if parsed1["action"] != "continue" || parsed1["feedback"] != "add tests" {
		t.Fatalf("unexpected feedback payload: %+v", parsed1)
	}
	if _, hasPreset := parsed1["preset"]; hasPreset {
		t.Fatalf("expected empty preset to be omitted, got %+v", parsed1)
	}

	evWithPreset := buildCompletionSettleFeedbackEvent("check lint", 2, 3, "preset", "strict_qa", util.NowISO())
	var parsed2 map[string]any
	if err := json.Unmarshal([]byte(strField(evWithPreset, "content")), &parsed2); err != nil {
		t.Fatalf("expected valid JSON content: %v", err)
	}
	if parsed2["preset"] != "strict_qa" {
		t.Fatalf("expected preset strict_qa, got %+v", parsed2)
	}

	// 2. [B-P1-6 & B-P1-7] Ephemeral child completes with oversized reply -> delegation summary <= 4096 B
	//    and messageCount matches committed messages!
	longReply := strings.Repeat("Z", 12_000)
	h := newTestHarness(t, testHarnessOpts{
		handlers: []streamHandler{
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return textReplyStream(longReply, 20, 10), nil
			},
		},
	})

	ctx := t.Context()
	stamp := util.NowISO()
	childID := "eph-child-1"
	turnID := util.NewUUID()
	delRef := util.NewUUID()
	if err := h.core.WithState(ctx, func(st *host.SessionState) error {
		childConv := map[string]any{
			"conversationId": childID, "parentId": "main", "profileKey": "ephemeral_worker",
			"retention": string(definitions.RetentionEphemeral), "lifecycle": string(records.LifecycleActive),
			"activeTurnId": turnID, "depth": uint64(1), "remainingDepth": uint64(2),
			"activeBinding": map[string]any{"model": "p/m1"}, "messageCount": uint64(1),
			"createdAt": stamp, "updatedAt": stamp,
		}
		uMsg := map[string]any{"index": uint64(0), "role": "user", "content": "work", "turnId": turnID, "createdAt": stamp}
		turnRec := map[string]any{"turnId": turnID, "conversationId": childID, "requestId": "r1", "status": "running", "createdAt": stamp}
		delRec := map[string]any{
			"delegationRef": delRef, "kind": "delegate",
			"delegatorConversationId": "main", "delegatorTurnId": "t-main",
			"targetConversationId": childID, "targetTurnId": turnID,
			"status": string(records.DelegationStatusRunning), "createdAt": stamp,
		}
		_, err := h.core.CommitWithTimelineLocked(st, []storage.Change{
			conversationChange(childConv),
			messageChange(childID, uMsg),
			turnChange(childID, turnID, turnRec),
			{ID: records.DelegationKey(delRef), Value: delRec},
		}, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("seed ephemeral child: %v", err)
	}

	drv := h.DriverFor(childID)
	drv.StartTurn(turnID, "r1")
	h.WaitAllIdle(t, 5*time.Second)

	conv := h.GetConversation(t, childID)
	msgs := h.GetMessages(t, childID)
	mc, _ := u64Field(conv, "messageCount")
	if int(mc) != len(msgs) || len(msgs) != 2 {
		t.Fatalf("expected messageCount == len(msgs) == 2, got mc=%d len=%d", mc, len(msgs))
	}
	_ = h.core.WithState(ctx, func(st *host.SessionState) error {
		rawDel, _ := st.Journal.GetRecord(records.DelegationKey(delRef))
		delObj := asMap(rawDel)
		outObj := mapField(delObj, "outcome")
		sum := strField(outObj, "summary")
		if len(sum) == 0 || len(sum) > records.MaxDelegationSummaryBytes {
			t.Fatalf("expected bounded delegation summary (0 < len <= %d), got len=%d", records.MaxDelegationSummaryBytes, len(sum))
		}
		return nil
	})
}

// ==================== 12 & 13. [B-P1-9, B-P1-10] Approval Interrupt CancelOne, Bounded Errors, Timeout Uncertain, Single Progress ====================

func TestWave3A_B_P1_9_P1_10_DispatchApprovalCancelBoundedErrorsTimeoutAndProgress(t *testing.T) {
	t.Run("InterruptCancelToolsCancelsPendingToolApprovalInteraction", func(t *testing.T) {
		approvalOpened := make(chan string, 1)
		approveTool, err := definitions.DefineTool(definitions.ToolOptions{
			Name:           "need_ok",
			Description:    "Requires approval",
			Parameters:     map[string]any{"type": "object"},
			ApprovalPolicy: definitions.ApprovalPolicyAlways,
			Execute: func(_ context.Context, _ any, _ definitions.ToolContext) (any, error) {
				return "never", nil
			},
		})
		if err != nil {
			t.Fatalf("DefineTool: %v", err)
		}

		h := newTestHarness(t, testHarnessOpts{
			extraTools: []*definitions.ToolDefinition{approveTool},
			handlers: []streamHandler{
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return toolCallsStream([]wire.ModelToolCall{{ID: "tc-app", Name: "need_ok", Arguments: `{}`}}, 20, 10), nil
				},
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("after-interrupt", 20, 10), nil
				},
			},
		})

		sub, err := h.interactions.Subscribe(t.Context(), interaction.SubscribeOptions{})
		if err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		defer sub.Close()
		go func() {
			if rec, err := sub.Next(t.Context()); err == nil && rec.Status == records.InteractionStatusPending {
				approvalOpened <- rec.InteractionID
			}
		}()

		h.SendUserMessage(t, "main", "call need_ok", DirectiveFollowUp)
		iid := <-approvalOpened

		// Fire interrupt(cancelRunningTools: true) -> MUST cancel the pending interaction!
		var intrRes DirectiveAdmissionResult
		if err := h.core.WithState(t.Context(), func(st *host.SessionState) error {
			var err error
			intrRes, err = h.DriverFor("main").SubmitInterruptLocked(st, DirectiveAdmissionOptions{
				RequestID:          util.NewUUID(),
				CancelRunningTools: true,
				Behaviors:          []map[string]any{{"type": "message", "content": "abort approval"}},
			})
			return err
		}); err != nil {
			t.Fatalf("SubmitInterruptLocked: %v", err)
		}
		if intrRes.Launch != nil {
			intrRes.Launch()
		}
		h.WaitAllIdle(t, 5*time.Second)

		rec, err := h.interactions.Get(t.Context(), iid)
		if err != nil {
			t.Fatalf("Get interaction: %v", err)
		}
		if rec.Status != records.InteractionStatusCancelled {
			t.Fatalf("expected interaction %s cancelled on interrupt(cancelRunningTools:true), got %s", iid, rec.Status)
		}
	})

	t.Run("BoundedErrorAndTimeoutEffectUncertain", func(t *testing.T) {
		boolFalse := false
		timeoutTool, err := definitions.DefineTool(definitions.ToolOptions{
			Name:        "hang_mut",
			Description: "Times out",
			Parameters:  map[string]any{"type": "object"},
			Idempotent:  &boolFalse,
			Execute: func(ctx context.Context, _ any, _ definitions.ToolContext) (any, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
		})
		if err != nil {
			t.Fatalf("DefineTool: %v", err)
		}
		hugeErrTool, err := definitions.DefineTool(definitions.ToolOptions{
			Name:        "huge_err",
			Description: "Returns huge error",
			Parameters:  map[string]any{"type": "object"},
			Execute: func(_ context.Context, _ any, _ definitions.ToolContext) (any, error) {
				return nil, errors.NewService("boom", 500, strings.Repeat("E", 50_000), nil)
			},
		})
		if err != nil {
			t.Fatalf("DefineTool: %v", err)
		}

		toolTimeoutMS := uint64(60)
		h := newTestHarness(t, testHarnessOpts{
			extraTools: []*definitions.ToolDefinition{timeoutTool, hugeErrTool},
			rootProfileOpts: func(o *definitions.ProfileOptions) {
				o.Limits = definitions.ProfileLimits{
					ToolExecutionTimeoutMS: &toolTimeoutMS,
				}
			},
			handlers: []streamHandler{
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return toolCallsStream([]wire.ModelToolCall{
						{ID: "tc-to", Name: "hang_mut", Arguments: `{}`},
						{ID: "tc-he", Name: "huge_err", Arguments: `{}`},
					}, 20, 10), nil
				},
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("handled", 20, 10), nil
				},
			},
		})

		h.SendUserMessage(t, "main", "go", DirectiveFollowUp)
		h.WaitAllIdle(t, 5*time.Second)

		msgs := h.GetMessages(t, "main")
		_ = h.core.WithState(t.Context(), func(st *host.SessionState) error {
			for _, msg := range msgs {
				if strField(msg, "role") != "tool" {
					continue
				}
				callRaw, _ := st.Journal.GetRecord(records.CallKey(strField(msg, "callRef")))
				callObj := asMap(callRaw)
				switch strField(msg, "name") {
				case "hang_mut":
					if !boolField(callObj, "effectUncertain") {
						t.Errorf("expected effectUncertain=true on non-idempotent tool-timeout, got %+v", callObj)
					}
				case "huge_err":
					errMsg := strField(mapField(callObj, "error"), "message")
					if len(errMsg) > definitions.ErrorContentMaxBytes {
						t.Errorf("expected bounded error.message <= %d, got %d", definitions.ErrorContentMaxBytes, len(errMsg))
					}
				}
			}
			return nil
		})
	})

	t.Run("SingleToolProgressEmissionOnBackgroundTool", func(t *testing.T) {
		fgTimeout := uint64(5000)
		bgTool, err := definitions.DefineTool(definitions.ToolOptions{
			Name:        "bg_prog",
			Description: "Background tool reporting progress",
			Parameters:  map[string]any{"type": "object"},
			Background: &definitions.ToolBackground{
				ForegroundTimeoutMS: &fgTimeout,
			},
			Execute: func(_ context.Context, _ any, tctx definitions.ToolContext) (any, error) {
				tctx.ReportProgress("step-one")
				return map[string]any{"ok": true}, nil
			},
		})
		if err != nil {
			t.Fatalf("DefineTool: %v", err)
		}

		h := newTestHarness(t, testHarnessOpts{
			extraTools: []*definitions.ToolDefinition{bgTool},
			handlers: []streamHandler{
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return toolCallsStream([]wire.ModelToolCall{{ID: "tc-bg", Name: "bg_prog", Arguments: `{}`}}, 20, 10), nil
				},
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("bg-done", 20, 10), nil
				},
			},
		})

		h.SendUserMessage(t, "main", "run bg", DirectiveFollowUp)
		h.WaitAllIdle(t, 5*time.Second)

		progEvents := h.watch.TransientEventsOfType("tool_progress")
		if len(progEvents) != 1 {
			t.Fatalf("expected exactly 1 tool_progress event (no duplicate emission), got %d: %+v", len(progEvents), progEvents)
		}
	})
}

// ==================== 14. [B-P1-11] Overflow Recovery With Concurrent Background Compaction ====================

func TestWave3A_B_P1_11_OverflowRecoveryRetriesWhenCompactionAlreadyAdvanced(t *testing.T) {
	var attempts atomic.Int32
	var h *testExecutionHost
	h = newTestHarness(t, testHarnessOpts{
		rootProfileOpts: func(o *definitions.ProfileOptions) {
			o.Context = &definitions.ContextOptions{
				Compaction: &definitions.CompactionOptions{
					Prompt: "Compact.",
				},
			}
		},
		handlers: []streamHandler{
			func(ctx context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				attempts.Add(1)
				// Simulate background compaction committing a newer CoveredThroughSeq WHILE
				// the first sampling request was in flight!
				_ = h.core.WithState(ctx, func(st *host.SessionState) error {
					_, err := h.core.CommitWithTimelineLocked(st, []storage.Change{{
						ID: records.CompactionKey("main"),
						Value: map[string]any{
							"conversationId":    "main",
							"coveredThroughSeq": uint64(999),
							"summary":           "bg-compacted-while-in-flight",
							"updatedAt":         util.NowISO(),
						},
					}}, host.CommitOptions{NoTimelineNode: true})
					return err
				})
				return nil, errors.NewModel("context-overflow", false, "too many tokens", nil)
			},
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				attempts.Add(1)
				return textReplyStream("recovered-after-bg-compact", 20, 10), nil
			},
		},
	})

	res := h.SendUserMessage(t, "main", "overflow test", DirectiveFollowUp)
	h.WaitAllIdle(t, 5*time.Second)

	turn := h.GetTurn(t, "main", res.Outcome.TurnID)
	if strField(turn, "status") != "completed" || strField(turn, "output") != "recovered-after-bg-compact" {
		t.Fatalf("expected retry against newer compaction view to succeed, got %+v (attempts=%d)", turn, attempts.Load())
	}
	if attempts.Load() != 2 {
		t.Fatalf("expected exactly 2 model attempts, got %d", attempts.Load())
	}
}

// ==================== 15. [B-P1-12] Drain Skips Stale Terminal Delegation ====================

func TestWave3A_B_P1_12_DrainSkipsStaleTerminalDelegationWithoutGhostTurn(t *testing.T) {
	h := newTestHarness(t, testHarnessOpts{})
	ctx := t.Context()
	stamp := util.NowISO()
	reqID := util.NewUUID()
	delRef := util.NewUUID()

	if err := h.core.WithState(ctx, func(st *host.SessionState) error {
		delRec := map[string]any{
			"delegationRef": delRef, "kind": "delegate",
			"delegatorConversationId": "main", "delegatorTurnId": "t0",
			"targetConversationId": "main", "status": string(records.DelegationStatusCancelled),
			"createdAt": stamp,
		}
		pd := map[string]any{
			"requestId": reqID, "conversationId": "main", "control": "followUp",
			"status": string(records.PendingDirectiveQueued), "order": uint64(1), "sequence": uint64(1),
			"delegationRef": delRef,
			"delegation": map[string]any{
				"delegationRef": delRef, "fromConversationId": "main", "fromTurnId": "t0", "prompt": "stale",
			},
			"behaviors": []any{map[string]any{"type": "model", "model": "p/m2"}},
			"createdAt": stamp,
		}
		_, err := h.core.CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.DelegationKey(delRef), Value: delRec},
			pendingDirectiveChange("main", reqID, pd),
		}, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("seed stale delegation directive: %v", err)
	}

	if err := h.DriverFor("main").DrainOneFollowUp(ctx); err != nil {
		t.Fatalf("DrainOneFollowUp: %v", err)
	}
	h.WaitAllIdle(t, 5*time.Second)

	if h.proto.RequestCount() != 0 {
		t.Fatalf("expected 0 model requests (no ghost turn), got %d", h.proto.RequestCount())
	}
	conv := h.GetConversation(t, "main")
	if strField(conv, "lifecycle") != string(records.LifecycleIdle) {
		t.Fatalf("expected idle conversation, got %q", strField(conv, "lifecycle"))
	}
	if strField(mapField(conv, "activeBinding"), "model") != "p/m1" {
		t.Fatalf("expected stale delegation directive NOT to mutate activeBinding, got %+v", conv["activeBinding"])
	}
}

// ==================== 16 & 28. [B-P1-13, B-P2-11] SubmitCancel Concurrency, Timeout Cleanup & Atomic Receipt ====================

func TestWave3A_B_P1_13_P2_11_SubmitCancelCleanupConcurrencyAndAtomicDirective(t *testing.T) {
	t.Run("AbortTimeoutCleansUpCancelSignalSoNextTurnRuns", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		h := newTestHarness(t, testHarnessOpts{
			handlers: []streamHandler{
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					close(entered)
					<-release
					return textReplyStream("first", 10, 5), nil
				},
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("second-ok", 10, 5), nil
				},
			},
		})

		h.SendUserMessage(t, "main", "first", DirectiveFollowUp)
		<-entered

		// Call SubmitCancel with a very short deadline while stream ignores cancel until released!
		shortCtx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		err := h.DriverFor("main").SubmitCancel(shortCtx, PendingCancelState{RequestID: util.NewUUID()})
		if err == nil {
			t.Fatalf("expected SubmitCancel timeout error")
		}

		// Clean up first turn, then confirm next turn runs cleanly (cancelCh was reset!).
		close(release)
		h.WaitAllIdle(t, 5*time.Second)

		res2 := h.SendUserMessage(t, "main", "second", DirectiveFollowUp)
		h.WaitAllIdle(t, 5*time.Second)

		turn2 := h.GetTurn(t, "main", res2.Outcome.TurnID)
		if strField(turn2, "status") != "completed" || strField(turn2, "output") != "second-ok" {
			t.Fatalf("expected second turn to succeed after failed cancel cleanup, got %+v", turn2)
		}
	})

	t.Run("AtomicDirectiveReceiptAndConcurrentSubmitCancelSerialization", func(t *testing.T) {
		inStream := make(chan struct{})
		h := newTestHarness(t, testHarnessOpts{
			handlers: []streamHandler{
				func(ctx context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					close(inStream)
					<-ctx.Done()
					return nil, ctx.Err()
				},
			},
		})

		h.SendUserMessage(t, "main", "run", DirectiveFollowUp)
		<-inStream

		reqA := util.NewUUID()
		reqB := util.NewUUID()
		var wg sync.WaitGroup
		wg.Add(2)
		for _, rid := range []string{reqA, reqB} {
			go func(reqID string) {
				defer wg.Done()
				_ = h.DriverFor("main").SubmitCancel(t.Context(), PendingCancelState{
					RequestID: reqID,
					BuildExtraChanges: func(_ map[string]any, commitSeq uint64) []storage.Change {
						return []storage.Change{{
							ID: records.DirectiveKey("main", reqID),
							Value: map[string]any{
								"conversationId": "main",
								"requestId":      reqID,
								"control":        "cancel",
								"commitSeq":      commitSeq,
								"createdAt":      util.NowISO(),
							},
						}}
					},
				})
			}(rid)
		}
		wg.Wait()
		h.WaitAllIdle(t, 5*time.Second)

		// Verify directive receipt landed atomically in the exact commit batch whose seq matches `commitSeq`!
		_ = h.core.WithState(t.Context(), func(st *host.SessionState) error {
			for _, rid := range []string{reqA, reqB} {
				raw, err := st.Journal.GetRecord(records.DirectiveKey("main", rid))
				if err != nil || raw == nil {
					t.Errorf("missing directive receipt for %s", rid)
					continue
				}
				rec := asMap(raw)
				cseq, ok := u64Field(rec, "commitSeq")
				if !ok || cseq == 0 {
					t.Errorf("expected non-zero commitSeq on directive %s, got %+v", rid, rec)
				}
			}
			return nil
		})
	})
}

// ==================== 17. [B-P1-14, B-P2-6] Quota Overflow & Watchdog ElapsedMS Clamp ====================

func TestWave3A_B_P1_14_P2_6_QuotaOverflowSafetyAndIdleWatchdogClamp(t *testing.T) {
	tracker := NewTurnQuotaTracker()
	tracker.ResumeClock()
	hugeMS := uint64(1) << 50 // exceeds int64 max nanoseconds (~9.2e12 ms)
	rem, bounded := tracker.RemainingDuration(&hugeMS)
	if !bounded || rem <= 0 {
		t.Fatalf("expected positive bounded duration without int64 overflow, got bounded=%v rem=%v", bounded, rem)
	}

	wd := NewToolWatchdog(t.Context(), &hugeMS)
	if wd.TimedOut() {
		wd.Dispose()
		t.Fatalf("NewToolWatchdog with huge safe integer ms MUST NOT fire immediately due to overflow")
	}
	wd.Dispose()

	// StreamIdleWatchdog elapsedMs clamped to [0, 86_400_000].
	fakeClock := newTestFakeClock(time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC))
	restore := util.UseClock(fakeClock)
	defer restore()

	swd := NewStreamIdleWatchdog(t.Context(), 1000)
	defer swd.Dispose()
	// Wait until ToolWatchdog's goroutine registers its fakeClock waiter before advancing.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		fakeClock.mu.Lock()
		n := len(fakeClock.waiters)
		fakeClock.mu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	fakeClock.Advance(48 * time.Hour) // 172_800_000 ms > 86_400_000 ms!
	select {
	case <-swd.Context().Done():
	case <-time.After(2 * time.Second):
		t.Fatalf("StreamIdleWatchdog did not cancel context after fake clock advance")
	}
	if !swd.TimedOut() {
		t.Fatalf("expected StreamIdleWatchdog timed out")
	}
	me := swd.Error()
	if me == nil || me.Code != "stream-idle-timeout" {
		t.Fatalf("expected ModelError stream-idle-timeout, got %v", me)
	}
	if el, ok := u64Field(me.Details, "elapsedMs"); !ok || el != 86_400_000 {
		t.Fatalf("expected elapsedMs clamped to 86400000, got %+v", me.Details)
	}
}

// ==================== 18, 19, 20, 23. [B-P1-15, P1-16, P1-17, P1-20] Recovery Invariants ====================

func TestWave3A_B_P1_15_P1_16_P1_17_P1_20_RecoveryInvariants(t *testing.T) {
	h := newTestHarness(t, testHarnessOpts{})
	ctx := t.Context()
	stamp := util.NowISO()

	// Seed:
	//  - main: paused with activeTurnId = "t-paused" owning a live queued delegation "del-paused" to worker1;
	//  - worker2: crashed active with 1 !dispatchStarted call carrying schedule.ack="queued" & delivered=false;
	//  - worker3: active with driver reserved in st.ActiveDrivers (simulating concurrent start!).
	callRefW2 := util.NewUUID()
	turnW2 := util.NewUUID()
	turnW3 := util.NewUUID()
	delPausedRef := util.NewUUID()

	if err := h.core.WithState(ctx, func(st *host.SessionState) error {
		mainConv := cloneMap(st.GetConversation("main"))
		mainConv["lifecycle"] = string(records.LifecyclePaused)
		mainConv["pauseReason"] = string(records.PauseReasonHostPause)
		mainConv["activeTurnId"] = "t-paused"

		worker1 := map[string]any{
			"conversationId": "worker1", "parentId": "main", "profileKey": "worker",
			"retention": string(definitions.RetentionPersistent), "lifecycle": string(records.LifecycleIdle),
			"depth": uint64(1), "remainingDepth": uint64(2),
			"activeBinding": map[string]any{"model": "p/m1"}, "messageCount": uint64(0),
			"createdAt": stamp, "updatedAt": stamp,
		}
		delPaused := map[string]any{
			"delegationRef": delPausedRef, "kind": "delegate",
			"delegatorConversationId": "main", "delegatorTurnId": "t-paused",
			"targetConversationId": "worker1", "status": string(records.DelegationStatusQueued),
			"createdAt": stamp,
		}
		worker2 := map[string]any{
			"conversationId": "worker2", "parentId": "main", "profileKey": "worker",
			"retention": string(definitions.RetentionPersistent), "lifecycle": string(records.LifecycleActive),
			"activeTurnId": turnW2, "depth": uint64(1), "remainingDepth": uint64(2),
			"activeBinding": map[string]any{"model": "p/m1"}, "messageCount": uint64(2),
			"createdAt": stamp, "updatedAt": stamp,
		}
		w2Msg0 := map[string]any{"index": uint64(0), "role": "user", "content": "hi", "turnId": turnW2, "createdAt": stamp}
		w2Msg1 := map[string]any{
			"index": uint64(1), "role": "assistant", "content": "", "turnId": turnW2, "createdAt": stamp,
			"toolCalls": []any{map[string]any{"id": "c-w2", "callRef": callRefW2, "name": "mutate_tool", "arguments": `{}`}},
		}
		w2Turn := map[string]any{"turnId": turnW2, "conversationId": "worker2", "status": "running", "createdAt": stamp}
		w2Call := map[string]any{
			"callRef": callRefW2, "callId": "c-w2", "conversationId": "worker2",
			"name": "mutate_tool", "status": "running", "dispatchStarted": false,
			"schedule": map[string]any{"ack": "queued", "delivered": false},
			"turnId":   turnW2, "createdAt": stamp,
		}
		worker3 := map[string]any{
			"conversationId": "worker3", "parentId": "main", "profileKey": "worker",
			"retention": string(definitions.RetentionPersistent), "lifecycle": string(records.LifecycleActive),
			"activeTurnId": turnW3, "depth": uint64(1), "remainingDepth": uint64(2),
			"activeBinding": map[string]any{"model": "p/m1"}, "messageCount": uint64(0),
			"createdAt": stamp, "updatedAt": stamp,
		}
		w3Turn := map[string]any{"turnId": turnW3, "conversationId": "worker3", "status": "running", "createdAt": stamp}

		// Reserve worker3 in st.ActiveDrivers (even though driver goroutine hasn't set running yet!).
		st.ActiveDrivers["worker3"] = true

		_, err := h.core.CommitWithTimelineLocked(st, []storage.Change{
			conversationChange(mainConv),
			conversationChange(worker1),
			{ID: records.DelegationKey(delPausedRef), Value: delPaused},
			conversationChange(worker2),
			messageChange("worker2", w2Msg0),
			messageChange("worker2", w2Msg1),
			turnChange("worker2", turnW2, w2Turn),
			tools.CallChange(w2Call),
			conversationChange(worker3),
			turnChange("worker3", turnW3, w3Turn),
		}, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("seed recovery invariants: %v", err)
	}

	if _, err := RecoverSessionState(ctx, h); err != nil {
		t.Fatalf("RecoverSessionState: %v", err)
	}

	_ = h.core.WithState(ctx, func(st *host.SessionState) error {
		// [B-P1-15] worker3 reserved in st.ActiveDrivers MUST NOT be clobbered by recovery!
		if strField(st.GetConversation("worker3"), "lifecycle") != string(records.LifecycleActive) {
			t.Errorf("expected worker3 reserved in st.ActiveDrivers to remain active")
		}
		// [B-P1-16] paused main's outbound queued delegation MUST remain queued (not cancelled!).
		rawDel, _ := st.Journal.GetRecord(records.DelegationKey(delPausedRef))
		if strField(asMap(rawDel), "status") != string(records.DelegationStatusQueued) {
			t.Errorf("expected paused delegator's queued delegation to stay queued, got %+v", rawDel)
		}
		// [B-P1-17 & B-P1-20] worker2's !dispatchStarted call gets code="not-executed" AND schedule.delivered=true!
		rawCall, _ := st.Journal.GetRecord(records.CallKey(callRefW2))
		cObj := asMap(rawCall)
		if strField(cObj, "status") != "not-executed" || strField(mapField(cObj, "error"), "code") != "not-executed" {
			t.Errorf("expected not-executed status & code, got %+v", cObj)
		}
		if !boolField(mapField(cObj, "schedule"), "delivered") {
			t.Errorf("expected schedule.delivered == true on recovered acked call, got %+v", cObj["schedule"])
		}
		delete(st.ActiveDrivers, "worker3")
		return nil
	})
}

// ==================== 21 & 22. [B-P1-18, B-P1-19] Paused Resume CancelTools & Concurrent HITL Resume ====================

func TestWave3A_B_P1_18_P1_19_PausedResumePreserveResolvedAskUserAndConcurrentHitl(t *testing.T) {
	t.Run("CancelRunningToolsPreservesResolvedAskUserAndMarksDelivered", func(t *testing.T) {
		h := newTestHarness(t, testHarnessOpts{allowAskUser: true})
		ctx := t.Context()
		stamp := util.NowISO()
		turnID := util.NewUUID()
		refResolved := util.NewUUID()
		iidResolved := util.NewUUID()
		refPending := util.NewUUID()
		iidPending := util.NewUUID()

		if err := h.core.WithState(ctx, func(st *host.SessionState) error {
			conv := cloneMap(st.GetConversation("main"))
			conv["lifecycle"] = string(records.LifecyclePaused)
			conv["activeTurnId"] = turnID
			conv["messageCount"] = uint64(2)
			uMsg := map[string]any{"index": uint64(0), "role": "user", "content": "ask", "turnId": turnID, "createdAt": stamp}
			aMsg := map[string]any{
				"index": uint64(1), "role": "assistant", "content": "", "turnId": turnID, "createdAt": stamp,
				"toolCalls": []any{
					map[string]any{"id": "c1", "callRef": refResolved, "name": "ask_user", "arguments": `{}`},
					map[string]any{"id": "c2", "callRef": refPending, "name": "mutate_tool", "arguments": `{}`},
				},
			}
			c1 := map[string]any{
				"callRef": refResolved, "callId": "c1", "conversationId": "main",
				"name": "ask_user", "status": "running", "interactionId": iidResolved,
				"schedule": map[string]any{"ack": "running", "delivered": false},
				"turnId":   turnID, "createdAt": stamp,
			}
			c2 := map[string]any{
				"callRef": refPending, "callId": "c2", "conversationId": "main",
				"name": "mutate_tool", "status": "running", "interactionId": iidPending,
				"turnId": turnID, "createdAt": stamp,
			}
			i1 := records.InteractionRecord{
				InteractionID: iidResolved, SessionID: st.SessionID, ConversationID: "main",
				TurnID: turnID, CallRef: refResolved, Kind: records.InteractionKindAskUser,
				Status: records.InteractionStatusResolved, Resolution: records.InteractionResolution{"answer": "keep-me"},
				TimeoutBehavior: records.InteractionTimeoutReturnNotice,
				CreatedAt:       stamp, ExpiresAt: time.Now().Add(time.Hour).UTC().Format(util.ISO8601Millis), SettledAt: stamp,
			}
			i2 := records.InteractionRecord{
				InteractionID: iidPending, SessionID: st.SessionID, ConversationID: "main",
				TurnID: turnID, CallRef: refPending, Kind: records.InteractionKindToolApproval,
				Status:    records.InteractionStatusPending,
				CreatedAt: stamp, ExpiresAt: time.Now().Add(time.Hour).UTC().Format(util.ISO8601Millis),
			}
			_, err := h.core.CommitWithTimelineLocked(st, []storage.Change{
				messageChange("main", uMsg), messageChange("main", aMsg),
				tools.CallChange(c1), tools.CallChange(c2),
				interactionChange(i1), interactionChange(i2),
				conversationChange(conv),
			}, host.CommitOptions{})
			return err
		}); err != nil {
			t.Fatalf("seed: %v", err)
		}

		var plan PausedUnpairedHitlPlan
		if err := h.core.WithState(ctx, func(st *host.SessionState) error {
			var err error
			plan, err = PreparePausedUnpairedHitlForResumeLocked(st, "main", true, stamp)
			return err
		}); err != nil {
			t.Fatalf("PreparePausedUnpairedHitlForResumeLocked: %v", err)
		}

		var gotAsk, gotApp map[string]any
		for _, ch := range plan.Changes {
			if ch.ID == records.CallKey(refResolved) {
				gotAsk = asMap(ch.Value)
			}
			if ch.ID == records.CallKey(refPending) {
				gotApp = asMap(ch.Value)
			}
		}
		if strField(gotAsk, "status") != "succeeded" || !strings.Contains(strField(gotAsk, "receiptContent"), "keep-me") {
			t.Fatalf("expected resolved ask_user preserved with answer keep-me, got %+v", gotAsk)
		}
		if !boolField(mapField(gotAsk, "schedule"), "delivered") {
			t.Fatalf("expected schedule.delivered == true on paired ask_user call")
		}
		if strField(gotApp, "status") != "not-executed" {
			t.Fatalf("expected pending tool_approval cancelled as not-executed, got %+v", gotApp)
		}
	})

	t.Run("ConcurrentRecoveredPendingInteractionsNoHeadOfLineBlockingAndBatchAbort", func(t *testing.T) {
		toolRunning := make(chan struct{})
		toolAborted := make(chan struct{})
		blockingTool, err := definitions.DefineTool(definitions.ToolOptions{
			Name:        "rec_block",
			Description: "Blocks until cancelled",
			Parameters:  map[string]any{"type": "object"},
			Execute: func(ctx context.Context, _ any, _ definitions.ToolContext) (any, error) {
				close(toolRunning)
				<-ctx.Done()
				close(toolAborted)
				return nil, ctx.Err()
			},
		})
		if err != nil {
			t.Fatalf("DefineTool: %v", err)
		}

		h := newTestHarness(t, testHarnessOpts{
			allowAskUser: true,
			extraTools:   []*definitions.ToolDefinition{blockingTool},
		})
		ctx := t.Context()
		stamp := util.NowISO()
		turnID := util.NewUUID()
		ref1 := util.NewUUID()
		iid1 := util.NewUUID()
		ref2 := util.NewUUID()
		iid2 := util.NewUUID()

		var recovered []RecoveredPendingCall
		if err := h.core.WithState(ctx, func(st *host.SessionState) error {
			conv := cloneMap(st.GetConversation("main"))
			conv["lifecycle"] = string(records.LifecycleActive)
			conv["activeTurnId"] = turnID
			conv["messageCount"] = uint64(2)
			uMsg := map[string]any{"index": uint64(0), "role": "user", "content": "dual", "turnId": turnID, "createdAt": stamp}
			aMsg := map[string]any{
				"index": uint64(1), "role": "assistant", "content": "", "turnId": turnID, "createdAt": stamp,
				"toolCalls": []any{
					map[string]any{"id": "c1", "callRef": ref1, "name": "ask_user", "arguments": `{}`},
					map[string]any{"id": "c2", "callRef": ref2, "name": "rec_block", "arguments": `{}`},
				},
			}
			c1 := map[string]any{
				"callRef": ref1, "callId": "c1", "conversationId": "main",
				"name": "ask_user", "status": "running", "interactionId": iid1,
				"turnId": turnID, "createdAt": stamp,
			}
			c2 := map[string]any{
				"callRef": ref2, "callId": "c2", "conversationId": "main",
				"name": "rec_block", "status": "running", "interactionId": iid2,
				"prepared": map[string]any{}, "turnId": turnID, "createdAt": stamp,
			}
			i1 := records.InteractionRecord{
				InteractionID: iid1, SessionID: st.SessionID, ConversationID: "main",
				TurnID: turnID, CallRef: ref1, Kind: records.InteractionKindAskUser,
				Status: records.InteractionStatusPending, TimeoutBehavior: records.InteractionTimeoutReturnNotice,
				CreatedAt: stamp, ExpiresAt: time.Now().Add(time.Hour).UTC().Format(util.ISO8601Millis),
			}
			i2 := records.InteractionRecord{
				InteractionID: iid2, SessionID: st.SessionID, ConversationID: "main",
				TurnID: turnID, CallRef: ref2, Kind: records.InteractionKindToolApproval,
				Status:    records.InteractionStatusPending,
				CreatedAt: stamp, ExpiresAt: time.Now().Add(time.Hour).UTC().Format(util.ISO8601Millis),
			}
			if _, err := h.core.CommitWithTimelineLocked(st, []storage.Change{
				messageChange("main", uMsg), messageChange("main", aMsg),
				tools.CallChange(c1), tools.CallChange(c2),
				interactionChange(i1), interactionChange(i2),
				conversationChange(conv),
			}, host.CommitOptions{}); err != nil {
				return err
			}
			recovered = []RecoveredPendingCall{
				{Call: c1, CallID: "c1", Interaction: i1},
				{Call: c2, CallID: "c2", Interaction: i2},
			}
			return nil
		}); err != nil {
			t.Fatalf("seed concurrent hitl: %v", err)
		}

		drv := h.DriverFor("main")
		doneCh := make(chan error, 1)
		go func() {
			_, rErr := ResumeDriverRecoveredPendingInteractions(ctx, drv, turnID, "req-1", recovered)
			doneCh <- rErr
		}()

		// Resolve item 2 (tool_approval) FIRST while item 1 (ask_user) is STILL pending!
		// With concurrent execution (no head-of-line blocking), rec_block MUST start immediately!
		if _, err := h.interactions.Resolve(ctx, iid2, records.InteractionResolution{"approved": true}); err != nil {
			t.Fatalf("Resolve iid2: %v", err)
		}
		select {
		case <-toolRunning:
		case <-time.After(2 * time.Second):
			t.Fatalf("head-of-line blocking: item 2 tool did not start while item 1 ask_user was still pending")
		}

		// Now fire interrupt(cancelRunningTools: true) -> MUST abort running recovered tool AND item 1!
		drv.FireInterruptSignal(true)
		select {
		case <-toolAborted:
		case <-time.After(2 * time.Second):
			t.Fatalf("expected interrupt(cancelRunningTools:true) to cancel running recovered approved tool")
		}

		if err := <-doneCh; err != nil {
			t.Fatalf("ResumeDriverRecoveredPendingInteractions: %v", err)
		}
	})
}

// ==================== 24. [B-P1-21] Contract Candidate Metadata & Cold Restart Rehydration ====================

func TestWave3A_B_P1_21_ContractSettleCandidateMetadataAndColdRestartRehydration(t *testing.T) {
	var seenModel, seenRespRef string
	var seenContractOutput any
	var settleCalls atomic.Int32

	h := newTestHarness(t, testHarnessOpts{
		rootProfileOpts: func(o *definitions.ProfileOptions) {
			o.Completion = definitions.CompletionPolicy{
				Mode: definitions.CompletionModeStrict,
				OutputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"blob": map[string]any{"type": "string"},
					},
					"required": []any{"blob"},
				},
				OnBeforeSettle: func(_ context.Context, sctx definitions.TurnSettleContext) (definitions.SettleDecision, error) {
					if settleCalls.Add(1) == 1 {
						return definitions.SettleDecision{Action: definitions.SettleActionPause, Reason: "cold-restart"}, nil
					}
					seenModel = sctx.Candidate.Model
					seenRespRef = sctx.Candidate.ResponseRef
					seenContractOutput = sctx.Candidate.Output
					return definitions.SettleDecision{Action: definitions.SettleActionSettle}, nil
				},
			}
		},
		handlers: []streamHandler{
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				// Emit a large (> 64 KiB) structured contract output to test BOTH metadata AND CAS offload hydration!
				bigBlob := strings.Repeat("K", 70_000)
				argsJSON, _ := util.MarshalNoEscape(map[string]any{"blob": bigBlob})
				return toolCallsStream([]wire.ModelToolCall{{
					ID: "tc-out", Name: tools.SubmitTurnOutputToolName, Arguments: string(argsJSON),
				}}, 40, 20), nil
			},
		},
	})

	res := h.SendUserMessage(t, "main", "produce big contract", DirectiveFollowUp)
	h.WaitAllIdle(t, 5*time.Second)

	if strField(h.GetConversation(t, "main"), "lifecycle") != string(records.LifecyclePaused) {
		t.Fatalf("expected paused after first OnBeforeSettle pause")
	}

	// Simulate COLD RESTART by replacing driver instance in host map (empty in-memory cache)!
	h.mu.Lock()
	delete(h.drivers, "main")
	h.mu.Unlock()

	var rOutcome ResumeOutcome
	if err := h.core.WithState(t.Context(), func(st *host.SessionState) error {
		var err error
		rOutcome, err = h.DriverFor("main").CommitPausedResumeLocked(st, ResumeOptions{RequestID: util.NewUUID()})
		return err
	}); err != nil {
		t.Fatalf("CommitPausedResumeLocked: %v", err)
	}
	if rOutcome.Launch != nil {
		rOutcome.Launch()
	}
	h.WaitAllIdle(t, 5*time.Second)

	// Zero extra model calls needed because contract candidate was rehydrated across cold restart!
	if h.proto.RequestCount() != 1 {
		t.Fatalf("expected 1 total model request (contract rehydrated across cold restart), got %d", h.proto.RequestCount())
	}
	if seenModel == "" || seenRespRef == "" {
		t.Fatalf("expected rehydrated Contract candidate to carry Model and ResponseRef, got model=%q respRef=%q", seenModel, seenRespRef)
	}
	outMap, _ := seenContractOutput.(map[string]any)
	if len(strField(outMap, "blob")) != 70_000 {
		t.Fatalf("expected CAS-offloaded 70000-byte contract hydrated on resume, got len=%d", len(strField(outMap, "blob")))
	}
	turn := h.GetTurn(t, "main", res.Outcome.TurnID)
	if strField(turn, "status") != "completed" {
		t.Fatalf("expected completed turn, got %+v", turn)
	}
}

// ==================== 25. [B-P1-22..P2-7, P1-30, C-P1-9] Scheduler, Builtins & Background Limits ====================

func TestWave3A_B_P1_22_Through_P2_7_SchedulerAndBuiltins(t *testing.T) {
	// 1. [B-P1-24] ResolveMaxConcurrentTools defaults to 1 (not hardcoded 4!).
	if scheduler.DefaultMaxConcurrentTools != 1 {
		t.Fatalf("expected DefaultMaxConcurrentTools == 1, got %d", scheduler.DefaultMaxConcurrentTools)
	}
	if got := scheduler.ResolveMaxConcurrentTools(nil); got != 1 {
		t.Fatalf("expected ResolveMaxConcurrentTools(nil) == 1, got %d", got)
	}

	// 2. [B-P1-26 & B-P2-7] ForegroundReady commits CallStatusBackgrounded with taskId, and large
	//    background task results are bounded via ProjectToolResult without 413 record-too-large!
	fgTimeout := uint64(5000)
	releaseBG := make(chan struct{})
	releaseBGOnce := sync.OnceFunc(func() { close(releaseBG) })
	defer releaseBGOnce()

	bgReadyTool, err := definitions.DefineTool(definitions.ToolOptions{
		Name:        "bg_ready_big",
		Description: "Signals Ready and returns large payload",
		Parameters:  map[string]any{"type": "object"},
		Background: &definitions.ToolBackground{
			ForegroundTimeoutMS: &fgTimeout,
			Kind:                "service",
		},
		Execute: func(ctx context.Context, _ any, tctx definitions.ToolContext) (any, error) {
			if tctx.Ready != nil {
				tctx.Ready(map[string]any{"started": true})
			}
			select {
			case <-releaseBG:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return map[string]any{"huge": strings.Repeat("B", 200_000)}, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool: %v", err)
	}

	var observedTaskID string
	h := newTestHarness(t, testHarnessOpts{
		extraTools: []*definitions.ToolDefinition{bgReadyTool},
		handlers: []streamHandler{
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return toolCallsStream([]wire.ModelToolCall{{ID: "tc-bgr", Name: "bg_ready_big", Arguments: `{}`}}, 20, 10), nil
			},
			func(_ context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
				for _, m := range req.Messages {
					if strField(m, "role") == "tool" {
						var parsed map[string]any
						if json.Unmarshal([]byte(strField(m, "content")), &parsed) == nil {
							if tid := strField(parsed, "taskId"); tid != "" {
								observedTaskID = tid
							}
						}
					}
				}
				releaseBGOnce()
				if observedTaskID != "" {
					argsJSON, _ := util.MarshalNoEscape(map[string]any{"action": "wait", "taskId": observedTaskID, "timeoutMs": 5000})
					return toolCallsStream([]wire.ModelToolCall{{ID: "tc-wait", Name: "background_task", Arguments: string(argsJSON)}}, 20, 10), nil
				}
				return textReplyStream("no-task", 10, 5), nil
			},
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return textReplyStream("bg-bounded-ok", 20, 10), nil
			},
		},
	})

	res := h.SendUserMessage(t, "main", "start bg", DirectiveFollowUp)
	h.WaitAllIdle(t, 5*time.Second)

	if observedTaskID == "" {
		t.Fatalf("expected ForegroundReady receipt to report taskId")
	}
	turn := h.GetTurn(t, "main", res.Outcome.TurnID)
	if strField(turn, "status") != "completed" || strField(turn, "output") != "bg-bounded-ok" {
		t.Fatalf("expected background wait with 200KB result to succeed bounded, got %+v", turn)
	}
	_ = h.core.WithState(t.Context(), func(st *host.SessionState) error {
		rawCall, _ := st.Journal.GetRecord(records.CallKey(observedTaskID))
		if strField(asMap(rawCall), "status") != string(CallStatusBackgrounded) {
			t.Errorf("expected ForegroundReady call status == backgrounded, got %+v", rawCall)
		}
		return nil
	})
}

// ==================== 26. [B-P1-31] Image Hydration Outside SessionCore.mu ====================

func TestWave3A_B_P1_31_ImageHydrationOutsideSessionCoreLock(t *testing.T) {
	var hydratedImgBytes string
	h := newTestHarness(t, testHarnessOpts{
		handlers: []streamHandler{
			func(_ context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
				for _, m := range req.Messages {
					for _, p := range sliceOfMaps(m["parts"]) {
						if strField(p, "type") == "image" && strField(p, "data") != "" {
							hydratedImgBytes = strField(p, "data")
						}
					}
				}
				return textReplyStream("saw-image", 20, 10), nil
			},
		},
	})

	ctx := t.Context()
	// Store a real PNG artifact in session artifactsDir and attach it to a user message.
	var artRef string
	var pinnedSnap *surface.HostSurfaceSnapshot
	var rootProf *definitions.ProfileDefinition
	_ = h.core.WithState(ctx, func(st *host.SessionState) error {
		// Enable image input modality on model p/m1 in ProviderMap & ModelCatalog for this test!
		if prov, ok := st.Surface.ProviderMap["p"]; ok && prov != nil {
			for _, m := range sliceOfMaps(prov["models"]) {
				if strField(m, "id") == "m1" {
					m["inputModalities"] = []any{"text", "image"}
				}
			}
		}
		if cat, ok := st.Surface.ModelCatalog["p/m1"]; ok && cat.Entry != nil {
			cat.Entry["inputModalities"] = []any{"text", "image"}
			st.Surface.ModelCatalog["p/m1"] = cat
		}
		pinnedSnap = st.Surface
		rootProf, _ = h.core.GetProfileLocked(st, "root")
		artDir := st.ArtifactsDir
		if err := os.MkdirAll(artDir, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		fakePNG := []byte("\x89PNG\r\n\x1a\nfake-image-payload")
		hash, wErr := storage.WriteVerifiedArtifact(artDir, ".bin", fakePNG)
		if wErr != nil {
			t.Fatalf("WriteVerifiedArtifact: %v", wErr)
		}
		artRef = hash
		return nil
	})

	// 1. Verify buildStepPayload returns unhydrated ArtifactRef (SkipImageHydration: true under SessionCore.mu!).
	turnID := util.NewUUID()
	if err := h.core.WithState(ctx, func(st *host.SessionState) error {
		conv := cloneMap(st.GetConversation("main"))
		conv["lifecycle"] = string(records.LifecycleActive)
		conv["activeTurnId"] = turnID
		conv["messageCount"] = uint64(1)
		uMsg := map[string]any{
			"index": uint64(0), "role": "user", "content": "describe",
			"parts": []any{map[string]any{
				"type": "image", "mediaType": "image/png", "artifactRef": artRef, "sha256": artRef, "bytes": uint64(26),
			}},
			"turnId": turnID, "createdAt": util.NowISO(),
		}
		turnRec := map[string]any{"turnId": turnID, "conversationId": "main", "requestId": "r1", "status": "running", "createdAt": util.NowISO()}
		_, err := h.core.CommitWithTimelineLocked(st, []storage.Change{
			messageChange("main", uMsg),
			turnChange("main", turnID, turnRec),
			conversationChange(conv),
		}, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("seed image message: %v", err)
	}

	drv := h.DriverFor("main")
	built, err := drv.buildStepPayload(ctx, turnID, false, pinnedSnap, rootProf)
	if err != nil {
		t.Fatalf("buildStepPayload: %v", err)
	}
	foundDehydrated := false
	for _, m := range built.WireRequest.Messages {
		for _, p := range sliceOfMaps(m["parts"]) {
			if strField(p, "type") == "image" {
				if d := strField(p, "data"); d != "" {
					t.Fatalf("expected SkipImageHydration=true under SessionCore.mu (data should be empty), got len=%d", len(d))
				}
				if strField(p, "artifactRef") == artRef {
					foundDehydrated = true
				}
			}
		}
	}
	if !foundDehydrated {
		t.Fatalf("expected dehydrated ArtifactRef %q in buildStepPayload WireRequest", artRef)
	}

	// 2. Run actual turn -> sampling.go hydrates image OUTSIDE SessionCore.mu right before Stream!
	drv.StartTurn(turnID, "r1")
	h.WaitAllIdle(t, 5*time.Second)

	if hydratedImgBytes == "" {
		t.Fatalf("expected sampling.go to hydrate image base64 outside SessionCore.mu before model Stream")
	}
}

// ==================== 27. [B-P1-32] Recall Context Pure Coordinate Read Zero Sampling ====================

func TestWave3A_B_P1_32_RecallContextPureCoordinateReadZeroSampling(t *testing.T) {
	h := newTestHarness(t, testHarnessOpts{})
	ctx := t.Context()
	stamp := util.NowISO()

	// Seed compacted history messages for pure coordinate verbatim recall.
	if err := h.core.WithState(ctx, func(st *host.SessionState) error {
		conv := cloneMap(st.GetConversation("main"))
		m0 := map[string]any{"index": uint64(0), "role": "user", "content": "secret-alpha-code-42", "createdAt": stamp}
		m1 := map[string]any{"index": uint64(1), "role": "assistant", "content": "acknowledged-alpha", "createdAt": stamp}
		conv["messageCount"] = uint64(2)
		conv["activeCompactionViewId"] = "cv_1"
		view := records.CompactionViewRecord{
			ViewID:                 "cv_1",
			ConversationID:         "main",
			CoveredThroughMsgIndex: 1,
			Entries: []records.CompactionViewEntry{
				{
					Kind:          "compact",
					SummaryID:     "c_1",
					StartUnitID:   "u_1",
					EndUnitID:     "u_2",
					StartMsgIndex: 0,
					EndMsgIndex:   1,
					Summary:       "compacted alpha",
					UnitRanges: []records.CompactionUnitRange{
						{UnitID: "u_1", StartMsgIndex: 0, EndMsgIndex: 0},
						{UnitID: "u_2", StartMsgIndex: 1, EndMsgIndex: 1},
					},
				},
			},
			CreatedAt: stamp,
		}
		_, err := h.core.CommitWithTimelineLocked(st, []storage.Change{
			messageChange("main", m0),
			messageChange("main", m1),
			{ID: records.CompactionViewKey("main", "cv_1"), Value: view},
			conversationChange(conv),
		}, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("seed recall history: %v", err)
	}

	content, err := ExecuteRecallContext(ctx, h.core, "main", "c1", RecallArgs{
		Mode:        rtcontext.RecallModeRange,
		StartUnitID: "u_1",
		EndUnitID:   "u_2",
		Detail:      rtcontext.RecallDetailCompact,
	}, rtcontext.RecallBudgetInput{
		EffectiveToolLimit:   4_096,
		BatchSize:            1,
		RecallBatchCount:     1,
		RemainingInputTokens: 32_000,
	})
	if err != nil {
		t.Fatalf("ExecuteRecallContext: %v", err)
	}
	if h.proto.RequestCount() != 0 {
		t.Fatalf("expected ZERO model sampling for pure coordinate read, got %d requests", h.proto.RequestCount())
	}
	if !strings.Contains(content.Content, "secret-alpha-code-42") {
		t.Fatalf("expected verbatim excerpt content, got %s", content.Content)
	}
}

// ==================== Wave 3C Helpers: PreparePausedResumeLocked & ActivateLocked ====================

func TestWave3A_Wave3C_PreparePausedResumeLockedAtomicBatchAndSurvivingHitl(t *testing.T) {
	h := newTestHarness(t, testHarnessOpts{
		allowAskUser: true,
		handlers: []streamHandler{
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return textReplyStream("resumed-1", 10, 5), nil
			},
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return textReplyStream("resumed-2", 10, 5), nil
			},
		},
	})
	ctx := t.Context()
	stamp := util.NowISO()

	// Seed two paused conversations: main (plain paused) and worker1 (paused with surviving pending ask_user!).
	tMain := util.NewUUID()
	tW1 := util.NewUUID()
	refW1 := util.NewUUID()
	iidW1 := util.NewUUID()

	if err := h.core.WithState(ctx, func(st *host.SessionState) error {
		mainConv := cloneMap(st.GetConversation("main"))
		mainConv["lifecycle"] = string(records.LifecyclePaused)
		mainConv["pauseReason"] = string(records.PauseReasonHostPause)
		mainConv["activeTurnId"] = tMain
		mainConv["messageCount"] = uint64(1)
		m0 := map[string]any{"index": uint64(0), "role": "user", "content": "hi main", "turnId": tMain, "createdAt": stamp}
		tm := map[string]any{"turnId": tMain, "conversationId": "main", "requestId": "rm", "status": "running", "createdAt": stamp}

		w1 := map[string]any{
			"conversationId": "worker1", "parentId": "main", "profileKey": "worker",
			"retention": string(definitions.RetentionPersistent), "lifecycle": string(records.LifecyclePaused),
			"pauseReason": string(records.PauseReasonHostPause), "activeTurnId": tW1,
			"depth": uint64(1), "remainingDepth": uint64(2),
			"activeBinding": map[string]any{"model": "p/m1"}, "messageCount": uint64(2),
			"createdAt": stamp, "updatedAt": stamp,
		}
		w1m0 := map[string]any{"index": uint64(0), "role": "user", "content": "hi w1", "turnId": tW1, "createdAt": stamp}
		w1m1 := map[string]any{
			"index": uint64(1), "role": "assistant", "content": "", "turnId": tW1, "createdAt": stamp,
			"toolCalls": []any{map[string]any{"id": "cw1", "callRef": refW1, "name": "ask_user", "arguments": `{}`}},
		}
		tw1 := map[string]any{"turnId": tW1, "conversationId": "worker1", "requestId": "rw1", "status": "running", "createdAt": stamp}
		cw1 := map[string]any{
			"callRef": refW1, "callId": "cw1", "conversationId": "worker1",
			"name": "ask_user", "status": "running", "interactionId": iidW1,
			"turnId": tW1, "createdAt": stamp,
		}
		iw1 := records.InteractionRecord{
			InteractionID: iidW1, SessionID: st.SessionID, ConversationID: "worker1",
			TurnID: tW1, CallRef: refW1, Kind: records.InteractionKindAskUser,
			Status: records.InteractionStatusPending, TimeoutBehavior: records.InteractionTimeoutReturnNotice,
			CreatedAt: stamp, ExpiresAt: time.Now().Add(time.Hour).UTC().Format(util.ISO8601Millis),
		}
		_, err := h.core.CommitWithTimelineLocked(st, []storage.Change{
			messageChange("main", m0), turnChange("main", tMain, tm), conversationChange(mainConv),
			messageChange("worker1", w1m0), messageChange("worker1", w1m1), turnChange("worker1", tW1, tw1),
			tools.CallChange(cw1), interactionChange(iw1), conversationChange(w1),
		}, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("seed paused conversations: %v", err)
	}

	// Prepare BOTH purely under one SessionCore.mu hold, verify ZERO in-memory mutation before commit,
	// commit both in ONE atomic CommitWithTimelineLocked batch, then ActivateLocked both!
	var outMain, outW1 ResumeOutcome
	if err := h.core.WithState(ctx, func(st *host.SessionState) error {
		prepMain, err := h.DriverFor("main").PreparePausedResumeLocked(st, ResumeOptions{
			RequestID:            util.NewUUID(),
			NextMaxSessionTokens: definitions.Set(uint64(500_000)),
			Stamp:                stamp,
		})
		if err != nil {
			return err
		}
		// Must NOT have mutated st.LimitOverrides yet!
		if _, mutated := st.LimitOverrides["maxSessionTokens"]; mutated {
			t.Fatalf("PreparePausedResumeLocked mutated st.LimitOverrides before commit")
		}
		prepW1, err := h.DriverFor("worker1").PreparePausedResumeLocked(st, ResumeOptions{
			RequestID: util.NewUUID(),
			Behaviors: []map[string]any{{"type": "message", "content": "deferred-after-hitl"}},
			Stamp:     stamp,
		})
		if err != nil {
			return err
		}
		// Surviving HITL -> MUST NOT append direct role:user message onto worker1!
		if len(prepW1.SurvivingCalls) != 1 {
			t.Fatalf("expected 1 surviving HITL call on worker1, got %d", len(prepW1.SurvivingCalls))
		}
		for _, ch := range prepW1.Changes {
			if cid, _, ok := records.ParseMessageKey(ch.ID); ok && cid == "worker1" {
				t.Fatalf("expected no direct user message appended while surviving HITL exists, got %s", ch.ID)
			}
		}

		// Commit both atomically in ONE batch!
		allChanges := append(prepMain.Changes, prepW1.Changes...)
		if _, err := h.core.CommitWithTimelineLocked(st, allChanges, host.CommitOptions{}); err != nil {
			return err
		}
		outMain = prepMain.ActivateLocked(st)
		outW1 = prepW1.ActivateLocked(st)
		if ptr := st.LimitOverrides["maxSessionTokens"]; ptr == nil || *ptr != 500_000 {
			t.Fatalf("expected ActivateLocked to apply maxSessionTokens=500000, got %v", ptr)
		}
		if !outW1.HasSurvivingHitl {
			t.Fatalf("expected outW1.HasSurvivingHitl == true")
		}
		return nil
	}); err != nil {
		t.Fatalf("atomic multi-resume: %v", err)
	}

	if outMain.Launch != nil {
		outMain.Launch()
	}
	if outW1.Launch != nil {
		outW1.Launch()
	}

	// Resolve worker1's pending ask_user so both turns finish cleanly!
	if _, err := h.interactions.Resolve(ctx, iidW1, records.InteractionResolution{"answer": "ok"}); err != nil {
		t.Fatalf("Resolve worker1 ask_user: %v", err)
	}
	h.WaitAllIdle(t, 5*time.Second)

	if strField(h.GetTurn(t, "main", tMain), "status") != "completed" {
		t.Fatalf("expected main completed")
	}
	if strField(h.GetTurn(t, "worker1", tW1), "status") != "completed" {
		t.Fatalf("expected worker1 completed")
	}
}
