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
	"testing"

	"github.com/LordCasser/solaris-agent/go/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/internal/errors"
	"github.com/LordCasser/solaris-agent/go/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/internal/records"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/execution"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/internal/storage"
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

	// Pause all 3 children (`conv_a`, `conv_b`, `conv_c`).
	if err := env.session.Core().WithState(t.Context(), func(st *host.SessionState) error {
		var changes []storage.Change
		for _, cid := range []string{"conv_a", "conv_b", "conv_c"} {
			conv := st.GetConversation(cid)
			conv["lifecycle"] = string(records.LifecyclePaused)
			conv["pauseReason"] = string(records.PauseReasonUserInterrupt)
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
