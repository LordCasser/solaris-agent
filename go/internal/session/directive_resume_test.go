package session

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/execution"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
)

func makeTinyPNGBase64(t *testing.T) string {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 2, 2))
	img.Set(0, 0, color.RGBA{R: 255, A: 255})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("png.Encode: %v", err)
	}
	return base64.StdEncoding.EncodeToString(buf.Bytes())
}

func TestDirectiveValidationRejectsCloseConversationAndConflictingSlots(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{})

	// 1. JSON unmarshal rejects removed `closeConversation` with 400 invalid-input!
	var opts DirectiveOptions
	err := json.Unmarshal([]byte(`{"control":"cancel","closeConversation":true}`), &opts)
	assertServiceErr(t, err, "invalid-input", 400)

	// 2. ParseDirectiveOptions rejects `closeConversation` with 400 invalid-input!
	_, err = ParseDirectiveOptions(map[string]any{
		"control":           "cancel",
		"closeConversation": false,
	})
	assertServiceErr(t, err, "invalid-input", 400)

	// 3. Programmatic ExtraFields rejects `closeConversation` with 400 invalid-input!
	_, err = env.session.Directive(t.Context(), "main", DirectiveOptions{
		Control:     execution.DirectiveCancel,
		ExtraFields: map[string]any{"closeConversation": true},
	})
	assertServiceErr(t, err, "invalid-input", 400)

	// 4. Duplicate behavior slots fail with 400 conflicting-behaviors!
	_, err = env.session.Directive(t.Context(), "main", DirectiveOptions{
		Control: execution.DirectiveFollowUp,
		Behaviors: []DirectiveBehavior{
			BehaviorModel("p/m1"),
			BehaviorModel("p/m2"),
		},
	})
	se := assertServiceErr(t, err, "conflicting-behaviors", 400)
	if se.Details["slot"] != "model" {
		t.Fatalf("expected conflicting slot=model, got %v", se.Details)
	}

	// 5. Control constraints:
	// - cancel forbids behaviors
	_, err = env.session.Directive(t.Context(), "main", DirectiveOptions{
		Control:   execution.DirectiveCancel,
		Behaviors: []DirectiveBehavior{BehaviorMessage("nope")},
	})
	assertServiceErr(t, err, "invalid-directive", 400)

	// - followUp forbids empty behaviors
	_, err = env.session.Directive(t.Context(), "main", DirectiveOptions{
		Control: execution.DirectiveFollowUp,
	})
	assertServiceErr(t, err, "invalid-directive", 400)

	// - interrupt forbids cascadeChildren
	boolTrue := true
	_, err = env.session.Directive(t.Context(), "main", DirectiveOptions{
		Control:         execution.DirectiveInterrupt,
		CascadeChildren: &boolTrue,
	})
	assertServiceErr(t, err, "invalid-input", 400)

	// - invalid requestId syntax -> 400 invalid-request-id
	_, err = env.session.Directive(t.Context(), "main", DirectiveOptions{
		Control:   execution.DirectiveFollowUp,
		RequestID: "bad request id!",
		Behaviors: []DirectiveBehavior{BehaviorMessage("hi")},
	})
	assertServiceErr(t, err, "invalid-request-id", 400)
}

func TestDirectiveCommutativeFingerprintAndSingleflightIdempotency(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{})

	// Order A: [model, effort] with requestId "idem-1"
	r1, err := env.session.Directive(t.Context(), "main", DirectiveOptions{
		Control:   execution.DirectiveFollowUp,
		RequestID: "idem-1",
		Behaviors: []DirectiveBehavior{
			BehaviorModel("p/m2"),
			BehaviorEffort(definitions.Set("high")),
		},
	})
	if err != nil {
		t.Fatalf("Directive 1: %v", err)
	}
	if r1.Replayed || strField(r1.Binding, "model") != "p/m2" {
		t.Fatalf("unexpected r1: %+v", r1)
	}

	// Order B: [effort, model] (REORDERED!) with same requestId -> commutative fingerprint matches -> Replayed=true!
	r2, err := env.session.Directive(t.Context(), "main", DirectiveOptions{
		Control:   execution.DirectiveFollowUp,
		RequestID: "idem-1",
		Behaviors: []DirectiveBehavior{
			BehaviorEffort(definitions.Set("high")),
			BehaviorModel("p/m2"),
		},
	})
	if err != nil {
		t.Fatalf("Directive 2 replay: %v", err)
	}
	if !r2.Replayed || r2.RequestID != "idem-1" {
		t.Fatalf("expected commutative idempotent replay, got %+v", r2)
	}

	// Different payload with same requestId -> 409 request-id-conflict!
	_, err = env.session.Directive(t.Context(), "main", DirectiveOptions{
		Control:   execution.DirectiveFollowUp,
		RequestID: "idem-1",
		Behaviors: []DirectiveBehavior{
			BehaviorModel("p/m1"),
		},
	})
	assertServiceErr(t, err, "request-id-conflict", 409)

	// Concurrent singleflight identical requestId under -race!
	const workers = 6
	var wg sync.WaitGroup
	results := make([]*DirectiveResult, workers)
	errs := make([]error, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = env.session.Directive(t.Context(), "main", DirectiveOptions{
				Control:   execution.DirectiveFollowUp,
				RequestID: "sf-concurrent-1",
				Behaviors: []DirectiveBehavior{BehaviorMessage("concurrent hello")},
			})
		}(i)
	}
	wg.Wait()

	nonReplayed := 0
	var firstTurnID string
	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("worker %d failed: %v", i, errs[i])
		}
		if !results[i].Replayed {
			nonReplayed++
		}
		if firstTurnID == "" {
			firstTurnID = results[i].TurnID
		} else if results[i].TurnID != firstTurnID {
			t.Fatalf("singleflight returned different turnIds: %q vs %q", firstTurnID, results[i].TurnID)
		}
	}
	if nonReplayed != 1 {
		t.Fatalf("expected exactly 1 non-replayed leader, got %d", nonReplayed)
	}
	if err := env.session.WhenIdle(t.Context()); err != nil {
		t.Fatalf("WhenIdle: %v", err)
	}
}

func TestDirectiveIdleFIFOReplayPausedDriftAndMultimodalImage(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{})

	// Seed a queued pending-directive on idle `main` that switches model from p/m1 -> p/m2
	// (m1 does NOT support effort=high, ONLY m2 supports effort=high!).
	if err := env.session.Core().WithState(t.Context(), func(st *host.SessionState) error {
		st.PendingDirectiveSeq++
		_, err := env.session.Core().CommitWithTimelineLocked(st, []storage.Change{{
			ID: records.PendingDirectiveKey("main", "queued-model-m2"),
			Value: map[string]any{
				"requestId":      "queued-model-m2",
				"conversationId": "main",
				"control":        "followUp",
				"status":         string(records.PendingDirectiveQueued),
				"order":          st.PendingDirectiveSeq,
				"sequence":       st.PendingDirectiveSeq,
				"behaviors":      []any{map[string]any{"type": "model", "model": "p/m2"}},
				"nextBinding": map[string]any{
					"model":        "p/m2",
					"allowAskUser": true,
					"loadedSkills": []any{},
				},
				"createdAt": "2026-01-01T00:00:00.000Z",
			},
		}}, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("seed queued pending directive: %v", err)
	}

	// Now send a followUp setting effort=high on idle `main`.
	// Because idle replays queued pending-directives in strict persisted FIFO order,
	// preflight sees projected model=p/m2 and accepts effort=high!
	res, err := env.session.Directive(t.Context(), "main", DirectiveOptions{
		Control:   execution.DirectiveFollowUp,
		RequestID: "fifo-effort-high",
		Behaviors: []DirectiveBehavior{
			BehaviorEffort(definitions.Set("high")),
		},
	})
	if err != nil {
		t.Fatalf("expected FIFO idle replay to accept effort=high after queued p/m2: %v", err)
	}
	if !res.Queued {
		t.Fatalf("expected queued behind existing backlog, got %+v", res)
	}
	if err := env.session.WhenIdle(t.Context()); err != nil {
		t.Fatalf("WhenIdle after FIFO drain: %v", err)
	}

	// Verify final activeBinding absorbed BOTH queued directives (p/m2 + high)!
	mainH, _ := env.session.Conversation("main")
	snap, err := mainH.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	ab := mapField(snap, "activeBinding")
	if strField(ab, "model") != "p/m2" || strField(ab, "effort") != "high" {
		t.Fatalf("expected drained binding {model:p/m2, effort:high}, got %v", ab)
	}

	// Off-lock multimodal image validation & persistence.
	pngB64 := makeTinyPNGBase64(t)
	if _, err := mainH.SubmitParts(t.Context(), []definitions.ContentPart{
		definitions.TextPart("inspect image"),
		definitions.ImagePart("image/png", pngB64),
	}); err != nil {
		t.Fatalf("SubmitParts valid PNG: %v", err)
	}
	if err := mainH.WhenIdle(t.Context()); err != nil {
		t.Fatalf("WhenIdle after SubmitParts: %v", err)
	}
	// Invalid image payload must fail with 400 invalid-image!
	_, err = mainH.SubmitParts(t.Context(), []definitions.ContentPart{
		definitions.ImagePart("image/png", "bm90LWEtcG5n"),
	})
	assertServiceErr(t, err, "invalid-image", 400)

	// Empty interrupt([]) on paused(implementation-drift) converts pauseReason -> user_interrupt & clears pauseNote!
	if err := env.session.Core().WithState(t.Context(), func(st *host.SessionState) error {
		conv := st.GetConversation("main")
		conv["lifecycle"] = string(records.LifecyclePaused)
		conv["pauseReason"] = string(records.PauseReasonImplementationDrift)
		conv["pauseNote"] = "drifted note"
		_, err := env.session.Core().CommitWithTimelineLocked(st, []storage.Change{{
			ID:    records.ConversationKey("main"),
			Value: conv,
		}}, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("set paused(implementation-drift): %v", err)
	}
	intRes, err := mainH.Interrupt(t.Context(), InterruptOptions{RequestID: "clear-drift-pause"})
	if err != nil {
		t.Fatalf("empty interrupt on paused(implementation-drift): %v", err)
	}
	if intRes.Lifecycle != string(records.LifecyclePaused) || intRes.PauseReason != string(records.PauseReasonUserInterrupt) {
		t.Fatalf("expected lifecycle=paused, pauseReason=user_interrupt; got %+v", intRes)
	}
	snapAfter, _ := mainH.Snapshot()
	if _, hasNote := snapAfter["pauseNote"]; hasNote {
		t.Fatalf("expected pauseNote cleared, got %v", snapAfter["pauseNote"])
	}
}

func TestConfigureReceiptsAcrossActivePausedIdle(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	env := newTestSessionEnv(t, testSessionOpts{
		handlers: []streamHandler{blockingStreamHandler(started, release, "done")},
	})
	mainH, _ := env.session.Conversation("main")

	// 1. Idle -> immediate safe-point update without ghost turn!
	idleCfg, err := mainH.Configure(t.Context(), ConfigureConversationPatch{
		Model:  "p/m2",
		Effort: definitions.Set("high"),
	})
	if err != nil {
		t.Fatalf("Configure idle: %v", err)
	}
	if idleCfg.Applied != "immediate" || idleCfg.Model != "p/m2" || idleCfg.Effort != "high" || idleCfg.Lifecycle != string(records.LifecycleIdle) {
		t.Fatalf("unexpected idle configure receipt: %+v", idleCfg)
	}

	// 2. Active -> queued non-interruptive config steer!
	if _, err := mainH.Submit(t.Context(), "run slow"); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	<-started

	activeCfg, err := mainH.Configure(t.Context(), ConfigureConversationPatch{
		Model:  "p/m1",
		Effort: definitions.Set("low"),
	})
	if err != nil {
		t.Fatalf("Configure active: %v", err)
	}
	if activeCfg.Applied != "queued" || activeCfg.Lifecycle != string(records.LifecycleActive) || activeCfg.Model != "p/m1" {
		t.Fatalf("unexpected active configure receipt: %+v", activeCfg)
	}

	close(release)
	if err := mainH.WhenIdle(t.Context()); err != nil {
		t.Fatalf("WhenIdle: %v", err)
	}

	// 3. Paused -> immediate silent non-waking update preserving pauseReason!
	if err := env.session.Core().WithState(t.Context(), func(st *host.SessionState) error {
		conv := st.GetConversation("main")
		conv["lifecycle"] = string(records.LifecyclePaused)
		conv["pauseReason"] = string(records.PauseReasonUserInterrupt)
		_, err := env.session.Core().CommitWithTimelineLocked(st, []storage.Change{{
			ID:    records.ConversationKey("main"),
			Value: conv,
		}}, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("set paused: %v", err)
	}
	pausedCfg, err := mainH.Configure(t.Context(), ConfigureConversationPatch{
		Model:  "p/m2",
		Effort: definitions.Clear[string](),
	})
	if err != nil {
		t.Fatalf("Configure paused: %v", err)
	}
	if pausedCfg.Applied != "immediate" || pausedCfg.Lifecycle != string(records.LifecyclePaused) || pausedCfg.Model != "p/m2" || pausedCfg.Effort != "" {
		t.Fatalf("unexpected paused configure receipt: %+v", pausedCfg)
	}
	snap, _ := mainH.Snapshot()
	if strField(snap, "lifecycle") != string(records.LifecyclePaused) || strField(snap, "pauseReason") != string(records.PauseReasonUserInterrupt) {
		t.Fatalf("paused configure must NOT wake conversation; got %v", snap)
	}
}

func TestResumeForegroundDefaultAndSingleLockAtomicResumeAll(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{
		handlers: []streamHandler{
			// First turn consumes 80 tokens (> quota_worker's 50-token Profile cap!).
			func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
				return textReplyStream("burn tokens", 60, 20), nil
			},
		},
	})
	reg := env.session.Conversations()

	// Run one turn on main so confirmed session tokens = 80.
	mainH, _ := reg.Get("main")
	if _, err := mainH.Submit(t.Context(), "consume tokens"); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if err := env.session.WhenIdle(t.Context()); err != nil {
		t.Fatalf("WhenIdle: %v", err)
	}

	// Create 3 children: conv_a (worker, unlimited), conv_b (quota_worker, cap=50), conv_c (worker, unlimited).
	for _, spec := range []struct {
		id   string
		prof string
	}{
		{"conv_c", "worker"},
		{"conv_a", "worker"},
		{"conv_b", "quota_worker"},
	} {
		if _, err := reg.Create(t.Context(), CreateConversationOptions{
			ConversationID: spec.id,
			ParentID:       "main",
			ProfileID:      spec.prof,
		}); err != nil {
			t.Fatalf("Create %s: %v", spec.id, err)
		}
	}

	// Pause all 3 children (`conv_a` & `conv_c` via user_interrupt, `conv_b` via quota_paused).
	if err := env.session.Core().WithState(t.Context(), func(st *host.SessionState) error {
		var changes []storage.Change
		for _, cid := range []string{"conv_a", "conv_b", "conv_c"} {
			conv := st.GetConversation(cid)
			conv["lifecycle"] = string(records.LifecyclePaused)
			if cid == "conv_b" {
				conv["pauseReason"] = string(records.PauseReasonQuotaPaused)
			} else {
				conv["pauseReason"] = string(records.PauseReasonUserInterrupt)
			}
			changes = append(changes, storage.Change{ID: records.ConversationKey(cid), Value: conv})
		}
		_, err := env.session.Core().CommitWithTimelineLocked(st, changes, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("pause children: %v", err)
	}

	// ALL-OR-NOTHING PREFLIGHT: conv_b hits its OWN Profile maxSessionTokens (80 >= 50)!
	// ResumeAll MUST fail with 429 session-token-quota-reached AND leave conv_a, conv_b, conv_c ALL paused!
	_, err := env.session.ResumeAll(t.Context())
	assertServiceErr(t, err, "session-token-quota-reached", 429)

	for _, cid := range []string{"conv_a", "conv_b", "conv_c"} {
		h, _ := reg.Get(cid)
		snap, _ := h.Snapshot()
		if strField(snap, "lifecycle") != string(records.LifecyclePaused) {
			t.Fatalf("ResumeAll preflight failure MUST leave %s paused, got %q", cid, strField(snap, "lifecycle"))
		}
	}

	// Raise session-wide maxSessionTokens to 10_000 via UpdateLimits -> now all 3 pass preflight!
	if _, err := env.session.UpdateLimits(t.Context(), map[string]any{"maxSessionTokens": uint64(10_000)}); err != nil {
		t.Fatalf("UpdateLimits: %v", err)
	}

	// Set foreground to conv_a and test Session.Resume(ctx, "") defaulting to current foreground!
	if err := reg.SetForeground(t.Context(), "conv_a"); err != nil {
		t.Fatalf("SetForeground(conv_a): %v", err)
	}
	resOne, err := env.session.Resume(t.Context(), "")
	if err != nil {
		t.Fatalf("Resume(\"\"): %v", err)
	}
	if resOne.ConversationID != "conv_a" || resOne.Lifecycle != string(records.LifecycleActive) {
		t.Fatalf("expected Resume(\"\") to resume foreground conv_a, got %+v", resOne)
	}
	if err := env.session.WhenIdle(t.Context()); err != nil {
		t.Fatalf("WhenIdle after Resume(conv_a): %v", err)
	}

	// Now ResumeAll resumes remaining paused conversations (`conv_b`, `conv_c`) in strict ASCII ascending order!
	resAll, err := env.session.ResumeAll(t.Context())
	if err != nil {
		t.Fatalf("ResumeAll: %v", err)
	}
	if len(resAll) != 2 || resAll[0].ConversationID != "conv_b" || resAll[1].ConversationID != "conv_c" {
		t.Fatalf("expected ASCII-ordered [conv_b, conv_c], got %+v", resAll)
	}
	if err := env.session.WhenIdle(t.Context()); err != nil {
		t.Fatalf("WhenIdle after ResumeAll: %v", err)
	}
}

func TestP1_3_DirectiveOversizedMaxOutputTokensReturnsInvalidSampling(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{})

	// Model p/m1 has maxOutputTokens == 2048 in test harness -> 999_999 MUST return 400 invalid-sampling!
	_, err := env.session.Directive(t.Context(), "main", DirectiveOptions{
		Control: execution.DirectiveFollowUp,
		Behaviors: []DirectiveBehavior{
			BehaviorMaxOutputTokens(definitions.Set[uint64](999_999)),
		},
	})
	assertServiceErr(t, err, "invalid-sampling", 400)
	se, ok := errors.AsServiceError(err)
	if !ok || se.Details["field"] != "maxOutputTokens" || se.Details["maxOutputTokens"] != uint64(999_999) || se.Details["limit"] != uint64(2_048) {
		t.Fatalf("unexpected invalid-sampling details: %+v", se)
	}

	// Zero maxOutputTokens MUST ALSO return 400 invalid-sampling!
	_, err = env.session.Directive(t.Context(), "main", DirectiveOptions{
		Control: execution.DirectiveFollowUp,
		Behaviors: []DirectiveBehavior{
			BehaviorMaxOutputTokens(definitions.Set[uint64](0)),
		},
	})
	assertServiceErr(t, err, "invalid-sampling", 400)
}

func TestP2_1_ResumeAndResumeAllDrainIdleDirectivesAndWakeableInbox(t *testing.T) {
	t.Run("SingleResumeDrainsIdlePendingDirectiveAndWakeableInbox", func(t *testing.T) {
		env := newTestSessionEnv(t, testSessionOpts{
			handlers: []streamHandler{
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("drained-directive-reply", 20, 8), nil
				},
				func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
					return textReplyStream("drained-inbox-reply", 20, 8), nil
				},
			},
		})
		reg := env.session.Conversations()

		// 1. Plain idle conversation with no queued work -> 409 not-paused.
		_, err := env.session.Resume(t.Context(), "main")
		assertServiceErr(t, err, "not-paused", 409)

		// 2. Idle conversation with queued pending-directive -> Resume returns Status="draining", Lifecycle="idle" and drains it!
		if err := env.session.Core().WithState(t.Context(), func(st *host.SessionState) error {
			_, cErr := env.session.Core().CommitWithTimelineLocked(st, []storage.Change{
				{
					ID: records.PendingDirectiveKey("main", "req-idle-dir-1"),
					Value: map[string]any{
						"conversationId": "main",
						"requestId":      "req-idle-dir-1",
						"control":        string(execution.DirectiveFollowUp),
						"sequence":       uint64(1),
						"status":         string(records.PendingDirectiveQueued),
						"behaviors": []any{
							map[string]any{"type": "message", "content": "queued directive on idle"},
						},
						"createdAt": "2026-01-01T00:00:00.000Z",
					},
				},
			}, host.CommitOptions{})
			return cErr
		}); err != nil {
			t.Fatalf("seed queued pending-directive: %v", err)
		}

		resDir, err := env.session.Resume(t.Context(), "main")
		if err != nil {
			t.Fatalf("Resume on idle with pending-directive: %v", err)
		}
		if resDir.ConversationID != "main" || resDir.Status != "draining" || resDir.Lifecycle != string(records.LifecycleIdle) {
			t.Fatalf("unexpected Resume draining result: %+v", resDir)
		}
		if m := resDir.ToMap(); m["status"] != "draining" || m["lifecycle"] != "idle" || m["conversationId"] != "main" {
			t.Fatalf("unexpected ToMap for draining result: %+v", m)
		}
		if err := env.session.WhenIdle(t.Context()); err != nil {
			t.Fatalf("WhenIdle after draining directive: %v", err)
		}
		mainH, _ := reg.Get("main")
		resp, err := mainH.Response()
		if err != nil || resp["output"] != "drained-directive-reply" {
			t.Fatalf("expected drained-directive-reply, got %v err=%v", resp, err)
		}

		// 3. Idle conversation with wake=="always" inbox AND pending ask_user -> 409 not-paused!
		if _, err := reg.Create(t.Context(), CreateConversationOptions{
			ConversationID: "idle_ask_blocked",
			ParentID:       "main",
			ProfileID:      "worker",
		}); err != nil {
			t.Fatalf("Create idle_ask_blocked: %v", err)
		}
		if err := env.session.Core().WithState(t.Context(), func(st *host.SessionState) error {
			_, cErr := env.session.Core().CommitWithTimelineLocked(st, []storage.Change{
				{
					ID: records.InboxKey("idle_ask_blocked", "inb-blocked"),
					Value: map[string]any{
						"messageId":      "inb-blocked",
						"conversationId": "idle_ask_blocked",
						"source":         "host",
						"content":        "wake me if not blocked by ask_user",
						"wake":           string(records.PostToInboxWakeAlways),
						"status":         "queued",
						"createdAt":      "2026-01-01T00:00:00.000Z",
					},
				},
				{
					ID: records.InteractionKey("int-ask-block"),
					Value: map[string]any{
						"interactionId":   "int-ask-block",
						"conversationId":  "idle_ask_blocked",
						"turnId":          "turn-old",
						"callRef":         "cref-old",
						"kind":            string(records.InteractionKindAskUser),
						"status":          string(records.InteractionStatusPending),
						"timeoutBehavior": string(records.InteractionTimeoutReturnNotice),
						"createdAt":       "2026-01-01T00:00:00.000Z",
						"expiresAt":       "2099-01-01T00:00:00.000Z",
					},
				},
			}, host.CommitOptions{})
			return cErr
		}); err != nil {
			t.Fatalf("seed blocked inbox + ask_user: %v", err)
		}
		_, err = env.session.Resume(t.Context(), "idle_ask_blocked")
		assertServiceErr(t, err, "not-paused", 409)

		// 4. Idle conversation with wake=="always" inbox (no pending ask_user) -> Status="draining" and drains!
		if _, err := reg.Create(t.Context(), CreateConversationOptions{
			ConversationID: "idle_inbox",
			ParentID:       "main",
			ProfileID:      "worker",
		}); err != nil {
			t.Fatalf("Create idle_inbox: %v", err)
		}
		if err := env.session.Core().WithState(t.Context(), func(st *host.SessionState) error {
			_, cErr := env.session.Core().CommitWithTimelineLocked(st, []storage.Change{
				{
					ID: records.InboxKey("idle_inbox", "inb-wake-1"),
					Value: map[string]any{
						"messageId":      "inb-wake-1",
						"conversationId": "idle_inbox",
						"source":         "host",
						"content":        "wake idle_inbox",
						"wake":           string(records.PostToInboxWakeAlways),
						"status":         "queued",
						"createdAt":      "2026-01-01T00:00:00.000Z",
					},
				},
			}, host.CommitOptions{})
			return cErr
		}); err != nil {
			t.Fatalf("seed idle_inbox: %v", err)
		}
		resInbox, err := env.session.Resume(t.Context(), "idle_inbox")
		if err != nil {
			t.Fatalf("Resume on idle_inbox: %v", err)
		}
		if resInbox.ConversationID != "idle_inbox" || resInbox.Status != "draining" || resInbox.Lifecycle != string(records.LifecycleIdle) {
			t.Fatalf("unexpected idle_inbox Resume result: %+v", resInbox)
		}
		if err := env.session.WhenIdle(t.Context()); err != nil {
			t.Fatalf("WhenIdle after idle_inbox drain: %v", err)
		}
		inboxH, _ := reg.Get("idle_inbox")
		respInbox, err := inboxH.Response()
		if err != nil || respInbox["output"] != "drained-inbox-reply" {
			t.Fatalf("expected drained-inbox-reply, got %v err=%v", respInbox, err)
		}
	})

	t.Run("ResumeAllIncludesPausedAndDrainableIdleInASCIIOrder", func(t *testing.T) {
		env := newTestSessionEnv(t, testSessionOpts{})
		env.proto.fallback = func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
			return textReplyStream("resumed-or-drained", 15, 5), nil
		}
		reg := env.session.Conversations()

		for _, cid := range []string{"conv_d", "conv_b", "conv_a", "conv_c"} {
			if _, err := reg.Create(t.Context(), CreateConversationOptions{
				ConversationID: cid,
				ParentID:       "main",
				ProfileID:      "worker",
			}); err != nil {
				t.Fatalf("Create %s: %v", cid, err)
			}
		}

		// Seed:
		// - conv_a: idle + queued pending-directive (drainable)
		// - conv_b: paused(user_interrupt) (resumable)
		// - conv_c: idle + wake=="always" inbox (drainable)
		// - conv_d: idle + wake=="always" inbox + pending ask_user (NOT drainable -> skipped)
		// - main:   plain idle (skipped)
		if err := env.session.Core().WithState(t.Context(), func(st *host.SessionState) error {
			convB := st.GetConversation("conv_b")
			convB["lifecycle"] = string(records.LifecyclePaused)
			convB["pauseReason"] = string(records.PauseReasonUserInterrupt)

			_, cErr := env.session.Core().CommitWithTimelineLocked(st, []storage.Change{
				{ID: records.ConversationKey("conv_b"), Value: convB},
				{
					ID: records.PendingDirectiveKey("conv_a", "req-a-1"),
					Value: map[string]any{
						"conversationId": "conv_a",
						"requestId":      "req-a-1",
						"control":        string(execution.DirectiveFollowUp),
						"sequence":       uint64(1),
						"status":         string(records.PendingDirectiveQueued),
						"behaviors": []any{
							map[string]any{"type": "message", "content": "drain conv_a"},
						},
						"createdAt": "2026-01-01T00:00:00.000Z",
					},
				},
				{
					ID: records.InboxKey("conv_c", "inb-c-1"),
					Value: map[string]any{
						"messageId":      "inb-c-1",
						"conversationId": "conv_c",
						"source":         "host",
						"content":        "drain conv_c",
						"wake":           string(records.PostToInboxWakeAlways),
						"status":         "queued",
						"createdAt":      "2026-01-01T00:00:00.000Z",
					},
				},
				{
					ID: records.InboxKey("conv_d", "inb-d-1"),
					Value: map[string]any{
						"messageId":      "inb-d-1",
						"conversationId": "conv_d",
						"source":         "host",
						"content":        "blocked by ask_user",
						"wake":           string(records.PostToInboxWakeAlways),
						"status":         "queued",
						"createdAt":      "2026-01-01T00:00:00.000Z",
					},
				},
				{
					ID: records.InteractionKey("int-d-ask"),
					Value: map[string]any{
						"interactionId":   "int-d-ask",
						"conversationId":  "conv_d",
						"turnId":          "t-d",
						"callRef":         "c-d",
						"kind":            string(records.InteractionKindAskUser),
						"status":          string(records.InteractionStatusPending),
						"timeoutBehavior": string(records.InteractionTimeoutReturnNotice),
						"createdAt":       "2026-01-01T00:00:00.000Z",
						"expiresAt":       "2099-01-01T00:00:00.000Z",
					},
				},
			}, host.CommitOptions{})
			return cErr
		}); err != nil {
			t.Fatalf("seed mixed ResumeAll states: %v", err)
		}

		resAll, err := env.session.ResumeAll(t.Context())
		if err != nil {
			t.Fatalf("ResumeAll: %v", err)
		}
		if len(resAll) != 3 {
			t.Fatalf("ResumeAll len = %d, want 3 ([conv_a, conv_b, conv_c]): %+v", len(resAll), resAll)
		}
		if resAll[0].ConversationID != "conv_a" || resAll[0].Status != "draining" || resAll[0].Lifecycle != string(records.LifecycleIdle) {
			t.Fatalf("resAll[0] = %+v, want conv_a draining/idle", resAll[0])
		}
		if resAll[1].ConversationID != "conv_b" || resAll[1].Status != "resumed" || resAll[1].Lifecycle != string(records.LifecycleActive) || resAll[1].TurnID == "" {
			t.Fatalf("resAll[1] = %+v, want conv_b resumed/active", resAll[1])
		}
		if resAll[2].ConversationID != "conv_c" || resAll[2].Status != "draining" || resAll[2].Lifecycle != string(records.LifecycleIdle) {
			t.Fatalf("resAll[2] = %+v, want conv_c draining/idle", resAll[2])
		}

		if err := env.session.WhenIdle(t.Context()); err != nil {
			t.Fatalf("WhenIdle after ResumeAll: %v", err)
		}
		for _, cid := range []string{"conv_a", "conv_b", "conv_c"} {
			h, _ := reg.Get(cid)
			resp, rErr := h.Response()
			if rErr != nil || resp["output"] != "resumed-or-drained" {
				t.Fatalf("conversation %s expected output=resumed-or-drained, got %v err=%v", cid, resp, rErr)
			}
		}
	})
}

func TestP2_2_ResumeAndResumeAllCheckQuotaOnlyWhenQuotaPaused(t *testing.T) {
	capTokens := uint64(50)
	var hostPauseActive atomic.Bool
	hostPauseActive.Store(true)

	hostPauseQuotaProf, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID:           "host_pause_quota_worker",
		Instructions: "Worker with maxSessionTokens=50 and OnBeforeSettle host_pause.",
		Models: definitions.ProfileModelsOptions{
			Default: "p/m1",
			Allowed: []string{"p/m1"},
		},
		Tools: []string{"echo_tool"},
		Limits: definitions.ProfileLimits{
			MaxSessionTokens: &capTokens,
		},
		Completion: definitions.CompletionPolicy{
			Mode: definitions.CompletionModeOpen,
			OnBeforeSettle: func(_ context.Context, _ definitions.TurnSettleContext) (definitions.SettleDecision, error) {
				if hostPauseActive.Load() {
					return definitions.SettleDecision{
						Action: definitions.SettleActionPause,
						Reason: "await host check",
					}, nil
				}
				return definitions.SettleDecision{Action: definitions.SettleActionSettle}, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile host_pause_quota_worker: %v", err)
	}

	intEntered := make(chan struct{}, 1)
	intRelease := make(chan struct{})
	var step atomic.Int32

	env := newTestSessionEnv(t, testSessionOpts{
		rootProfileOpts: func(o *definitions.ProfileOptions) {
			o.Delegation.AllowedProfiles = append(o.Delegation.AllowedProfiles, "host_pause_quota_worker")
		},
		extraProfiles: []*definitions.ProfileDefinition{hostPauseQuotaProf},
		handlers: []streamHandler{
			// 1. Trigger host_pause on conv_host BEFORE burning tokens (burns 30 tokens < 50 cap).
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				step.Add(1)
				return textReplyStream("host-pause-candidate", 20, 10), nil
			},
			// 2. Start conv_int (which will be interrupted via empty Interrupt into user_interrupt while tokens < 50).
			func(ctx context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				step.Add(1)
				select {
				case intEntered <- struct{}{}:
				default:
				}
				select {
				case <-intRelease:
					return textReplyStream("int-aborted", 10, 5), nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			},
			// 3. Burn 80 tokens on main -> total confirmed session tokens now >= 110 > 50 cap!
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				step.Add(1)
				return textReplyStream("burn-over-quota", 60, 20), nil
			},
		},
	})
	env.proto.fallback = func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
		return textReplyStream("resumed-reply", 10, 5), nil
	}

	reg := env.session.Conversations()
	convHost, err := reg.Create(t.Context(), CreateConversationOptions{
		ConversationID: "conv_host",
		ParentID:       "main",
		ProfileID:      "host_pause_quota_worker",
	})
	if err != nil {
		t.Fatalf("Create conv_host: %v", err)
	}
	convInt, err := reg.Create(t.Context(), CreateConversationOptions{
		ConversationID: "conv_int",
		ParentID:       "main",
		ProfileID:      "quota_worker",
	})
	if err != nil {
		t.Fatalf("Create conv_int: %v", err)
	}
	convQuota, err := reg.Create(t.Context(), CreateConversationOptions{
		ConversationID: "conv_quota",
		ParentID:       "main",
		ProfileID:      "quota_worker",
	})
	if err != nil {
		t.Fatalf("Create conv_quota: %v", err)
	}

	// Step A: Pause conv_host genuinely via OnBeforeSettle (`pauseReason == "host_pause"`).
	if _, err := convHost.Submit(t.Context(), "trigger host_pause"); err != nil {
		t.Fatalf("convHost.Submit: %v", err)
	}
	if err := convHost.WhenIdle(t.Context()); err != nil {
		t.Fatalf("convHost.WhenIdle: %v", err)
	}
	snapHost, _ := convHost.Snapshot()
	if strField(snapHost, "lifecycle") != string(records.LifecyclePaused) || strField(snapHost, "pauseReason") != string(records.PauseReasonHostPause) {
		t.Fatalf("expected conv_host paused(host_pause), got %v", snapHost)
	}

	// Step B: Pause conv_int genuinely via empty Interrupt (`pauseReason == "user_interrupt"`).
	if _, err := convInt.Submit(t.Context(), "trigger user_interrupt"); err != nil {
		t.Fatalf("convInt.Submit: %v", err)
	}
	select {
	case <-intEntered:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for conv_int stream")
	}
	if _, err := convInt.Interrupt(t.Context(), InterruptOptions{}); err != nil {
		t.Fatalf("convInt.Interrupt: %v", err)
	}
	close(intRelease)
	if err := convInt.WhenIdle(t.Context()); err != nil {
		t.Fatalf("convInt.WhenIdle: %v", err)
	}
	snapInt, _ := convInt.Snapshot()
	if strField(snapInt, "lifecycle") != string(records.LifecyclePaused) || strField(snapInt, "pauseReason") != string(records.PauseReasonUserInterrupt) {
		t.Fatalf("expected conv_int paused(user_interrupt), got %v", snapInt)
	}

	// Step C: Burn tokens on main so confirmed session tokens > 50 (`maxSessionTokens` of both profiles!).
	mainH, _ := reg.Get("main")
	if _, err := mainH.Submit(t.Context(), "burn tokens over 50"); err != nil {
		t.Fatalf("main.Submit: %v", err)
	}
	if err := mainH.WhenIdle(t.Context()); err != nil {
		t.Fatalf("main.WhenIdle: %v", err)
	}

	// Step D: Trigger genuine `quota_paused` on conv_quota (BoundaryCommit checks quota -> pauses immediately!).
	if _, err := convQuota.Submit(t.Context(), "hit quota"); err != nil {
		t.Fatalf("convQuota.Submit: %v", err)
	}
	if err := convQuota.WhenIdle(t.Context()); err != nil {
		t.Fatalf("convQuota.WhenIdle: %v", err)
	}
	snapQuota, _ := convQuota.Snapshot()
	if strField(snapQuota, "lifecycle") != string(records.LifecyclePaused) || strField(snapQuota, "pauseReason") != string(records.PauseReasonQuotaPaused) {
		t.Fatalf("expected conv_quota paused(quota_paused), got %v", snapQuota)
	}

	// 1. Single Resume on `quota_paused` MUST still reject with 429 session-token-quota-reached!
	_, qErr := env.session.Resume(t.Context(), "conv_quota")
	assertServiceErr(t, qErr, "session-token-quota-reached", 429)

	// 2. Single Resume on `user_interrupt` MUST NOT reject with 429 even though session tokens >= 50!
	resInt, err := env.session.Resume(t.Context(), "conv_int")
	if err != nil {
		t.Fatalf("Resume(user_interrupt) MUST NOT fail with quota error, got: %v", err)
	}
	if resInt.Status != "resumed" || resInt.Lifecycle != string(records.LifecycleActive) {
		t.Fatalf("unexpected Resume(conv_int): %+v", resInt)
	}
	if err := convInt.WhenIdle(t.Context()); err != nil {
		t.Fatalf("convInt.WhenIdle after resume: %v", err)
	}

	// 3. Single Resume on `host_pause` MUST NOT reject with 429 even though session tokens >= 50!
	// (Note: BoundaryCommit skips re-sampling when cached settle candidate settles via OnBeforeSettle!)
	hostPauseActive.Store(false)
	resHost, err := env.session.Resume(t.Context(), "conv_host")
	if err != nil {
		t.Fatalf("Resume(host_pause) MUST NOT fail with quota error, got: %v", err)
	}
	if resHost.Status != "resumed" || resHost.Lifecycle != string(records.LifecycleActive) {
		t.Fatalf("unexpected Resume(conv_host): %+v", resHost)
	}
	if err := convHost.WhenIdle(t.Context()); err != nil {
		t.Fatalf("convHost.WhenIdle after resume: %v", err)
	}

	// 4. ResumeAll with ONLY `user_interrupt` + `host_pause` (no `quota_paused`) MUST SUCCEED
	//    even while confirmed session tokens exceed `maxSessionTokens`!
	// First clear conv_quota back to idle (cancel) so only user_interrupt + host_pause are paused.
	if _, err := convQuota.Cancel(t.Context()); err != nil {
		t.Fatalf("convQuota.Cancel: %v", err)
	}
	if err := env.session.Core().WithState(t.Context(), func(st *host.SessionState) error {
		c1 := st.GetConversation("conv_int")
		c1["lifecycle"] = string(records.LifecyclePaused)
		c1["pauseReason"] = string(records.PauseReasonUserInterrupt)
		c2 := st.GetConversation("conv_host")
		c2["lifecycle"] = string(records.LifecyclePaused)
		c2["pauseReason"] = string(records.PauseReasonHostPause)
		_, cErr := env.session.Core().CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.ConversationKey("conv_int"), Value: c1},
			{ID: records.ConversationKey("conv_host"), Value: c2},
		}, host.CommitOptions{})
		return cErr
	}); err != nil {
		t.Fatalf("re-pause conv_int and conv_host: %v", err)
	}

	allRes, err := env.session.ResumeAll(t.Context())
	if err != nil {
		t.Fatalf("ResumeAll on user_interrupt + host_pause MUST NOT fail with 429, got: %v", err)
	}
	if len(allRes) != 2 || allRes[0].ConversationID != "conv_host" || allRes[1].ConversationID != "conv_int" ||
		allRes[0].Status != "resumed" || allRes[1].Status != "resumed" {
		t.Fatalf("unexpected ResumeAll result: %+v", allRes)
	}
	if err := env.session.WhenIdle(t.Context()); err != nil {
		t.Fatalf("WhenIdle after ResumeAll: %v", err)
	}
}
