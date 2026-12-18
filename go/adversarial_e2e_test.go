package solarisagent_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	solarisagent "github.com/LordCasser/solaris-agent/go/v2"
)

// ==================== Local Deterministic Protocol Helpers ====================

type advStaticStream struct {
	events []solarisagent.ModelEvent
	idx    int
}

func (s *advStaticStream) Next(context.Context) (solarisagent.ModelEvent, error) {
	if s.idx >= len(s.events) {
		return solarisagent.ModelEvent{}, io.EOF
	}
	ev := s.events[s.idx]
	s.idx++
	return ev, nil
}

func (s *advStaticStream) Close() error { return nil }

type advFuncProtocol struct {
	fn func(ctx context.Context, req solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error)
}

func (p *advFuncProtocol) Stream(ctx context.Context, req solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
	evs, err := p.fn(ctx, req)
	if err != nil {
		return nil, err
	}
	return &advStaticStream{events: evs}, nil
}

func textEvents(text string, inTok, outTok uint64) []solarisagent.ModelEvent {
	return []solarisagent.ModelEvent{
		{Kind: solarisagent.EventTextDelta, Text: text, BlockIndex: 0},
		{
			Kind:        solarisagent.EventDone,
			Text:        text,
			StopReason:  "stop",
			Blocks:      []map[string]any{{"type": "text", "text": text}},
			Usage:       &solarisagent.Usage{Input: &inTok, Output: &outTok},
			FinalFields: []string{"input", "output"},
		},
	}
}

func toolCallEvents(calls []solarisagent.ModelToolCall, inTok, outTok uint64) []solarisagent.ModelEvent {
	evs := make([]solarisagent.ModelEvent, 0, len(calls)+1)
	for i := range calls {
		tc := calls[i]
		evs = append(evs, solarisagent.ModelEvent{
			Kind:       solarisagent.EventToolCall,
			BlockIndex: -1,
			ToolCall:   &tc,
		})
	}
	evs = append(evs, solarisagent.ModelEvent{
		Kind:        solarisagent.EventDone,
		Text:        "",
		StopReason:  "tools",
		Blocks:      []map[string]any{},
		ToolCalls:   calls,
		Usage:       &solarisagent.Usage{Input: &inTok, Output: &outTok},
		FinalFields: []string{"input", "output"},
	})
	return evs
}

func findFirstUserText(req solarisagent.ModelRequest) string {
	for _, m := range req.Messages {
		if m["role"] == "user" {
			if s, ok := m["content"].(string); ok {
				return s
			}
		}
	}
	return ""
}

func findLastMessageText(req solarisagent.ModelRequest) (role, content string) {
	if len(req.Messages) == 0 {
		return "", ""
	}
	last := req.Messages[len(req.Messages)-1]
	role, _ = last["role"].(string)
	content, _ = last["content"].(string)
	return role, content
}

func waitChan(t *testing.T, ctx context.Context, ch <-chan struct{}, label string) {
	t.Helper()
	select {
	case <-ch:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for %s: %v", label, ctx.Err())
	}
}

func standardProvider(models ...map[string]any) map[string]any {
	rawModels := make([]any, len(models))
	for i, m := range models {
		rawModels[i] = m
	}
	return map[string]any{
		"id":      "prov",
		"type":    "chat-completions",
		"baseUrl": "https://example.invalid/v1",
		"auth": map[string]any{
			"scheme":        "bearer",
			"credentialRef": "TEST_KEY",
		},
		"models": rawModels,
	}
}

// ==================== Golden Freeze Test G1 ====================

func TestGoldenG1SingleEffortOmitsWireEffortAndReportsFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	var (
		mu              sync.Mutex
		capturedEfforts []string
	)
	proto := &advFuncProtocol{
		fn: func(_ context.Context, req solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
			mu.Lock()
			capturedEfforts = append(capturedEfforts, req.ReasoningEffort)
			mu.Unlock()
			return textEvents("g1-ok", 10, 4), nil
		},
	}

	provider := standardProvider(map[string]any{
		"id":               "single-high",
		"contextTokens":    32_000,
		"maxOutputTokens":  4_096,
		"reasoningEfforts": []any{"high"},
	})
	profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "main",
		Instructions: "Golden G1 single effort test.",
		Models:       solarisagent.ProfileModelsOptions{Default: "prov/single-high"},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	dataDir := filepath.Join(t.TempDir(), "golden-g1")
	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          dataDir,
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID: "main",
		Protocol:         proto,
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-g1", nil
		},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}

	// Verify server.ModelDefaults() exposes defaultEffort == nil AND fallbackEffort == "high"!
	md, err := srv.ModelDefaults()
	if err != nil {
		t.Fatalf("ModelDefaults: %v", err)
	}
	mainMD, ok := md.Profiles["main"]
	if !ok {
		t.Fatalf("ModelDefaults missing profile 'main': %+v", md.Profiles)
	}
	if mainMD.DefaultEffort != nil {
		t.Fatalf("ModelDefaults.Profiles[main].DefaultEffort = %v, want nil", *mainMD.DefaultEffort)
	}
	if mainMD.FallbackEffort == nil || *mainMD.FallbackEffort != "high" {
		t.Fatalf("ModelDefaults.Profiles[main].FallbackEffort = %v, want 'high'", mainMD.FallbackEffort)
	}

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "g1-sess"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	mainConv, err := sess.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main): %v", err)
	}
	snap, err := mainConv.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	ab, _ := snap["activeBinding"].(map[string]any)
	if _, hasEffort := ab["effort"]; hasEffort {
		t.Fatalf("CreateSession MUST omit activeBinding.effort when defaultEffort unset, got %v", ab)
	}

	if _, err := mainConv.Submit(ctx, "hello g1 turn 1"); err != nil {
		t.Fatalf("Submit Turn 1: %v", err)
	}
	if err := mainConv.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle Turn 1: %v", err)
	}

	if err := sess.Close(ctx); err != nil {
		t.Fatalf("Session.Close: %v", err)
	}
	if err := srv.Close(ctx); err != nil {
		t.Fatalf("AgentServer.Close: %v", err)
	}

	// Cold reopen + Turn 2: effort MUST STILL be omitted both in persisted binding and on the wire!
	srv2, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          dataDir,
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID: "main",
		Protocol:         proto,
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-g1", nil
		},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer reopen: %v", err)
	}
	defer func() { _ = srv2.Close(context.Background()) }()

	sess2, err := srv2.OpenSession(ctx, "g1-sess", solarisagent.OpenSessionOptions{})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	defer func() { _ = sess2.Close(context.Background()) }()

	mainConv2, err := sess2.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main) reopen: %v", err)
	}
	snap2, err := mainConv2.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot reopen: %v", err)
	}
	if ab2, _ := snap2["activeBinding"].(map[string]any); ab2["effort"] != nil {
		t.Fatalf("cold reopen MUST NOT auto-inject activeBinding.effort, got %v", ab2)
	}
	if _, err := mainConv2.Submit(ctx, "hello g1 turn 2"); err != nil {
		t.Fatalf("Submit Turn 2: %v", err)
	}
	if err := mainConv2.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle Turn 2: %v", err)
	}

	mu.Lock()
	effs := slices.Clone(capturedEfforts)
	mu.Unlock()
	if len(effs) != 2 || effs[0] != "" || effs[1] != "" {
		t.Fatalf("wire ReasoningEffort across 2 turns = %q, want [\"\" \"\"] (omitted)", effs)
	}
}

// ==================== Golden Freeze Test G2 ====================

func TestGoldenG2ResumeForegroundDefaultAndAtomicResumeAll(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	mainEntered := make(chan struct{})
	mainRelease := make(chan struct{})
	wAEntered := make(chan struct{})
	wARelease := make(chan struct{})

	var mainCalls, wACalls, wBCalls atomic.Int64

	gateTool, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:        "pause_gate",
		Description: "Signals entry and waits for release",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"who": map[string]any{"type": "string"},
			},
		},
		Execute: func(tctx context.Context, args any, _ solarisagent.ToolContext) (any, error) {
			m, _ := args.(map[string]any)
			switch m["who"] {
			case "main":
				close(mainEntered)
				select {
				case <-mainRelease:
				case <-tctx.Done():
					return nil, tctx.Err()
				}
			case "worker_a":
				close(wAEntered)
				select {
				case <-wARelease:
				case <-tctx.Done():
					return nil, tctx.Err()
				}
			}
			return map[string]any{"done": true}, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool pause_gate: %v", err)
	}
	fastTool, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:        "fast_step",
		Description: "Immediate step tool",
		Parameters:  map[string]any{"type": "object"},
		Execute: func(context.Context, any, solarisagent.ToolContext) (any, error) {
			return map[string]any{"step": 1}, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool fast_step: %v", err)
	}

	proto := &advFuncProtocol{
		fn: func(_ context.Context, req solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
			first := findFirstUserText(req)
			switch {
			case first == "RUN_MAIN":
				if mainCalls.Add(1) == 1 {
					return toolCallEvents([]solarisagent.ModelToolCall{
						{ID: "cm1", Name: "pause_gate", Arguments: `{"who":"main"}`},
					}, 30, 10), nil
				}
				return textEvents("main-resumed-done", 15, 5), nil
			case first == "RUN_WA":
				if wACalls.Add(1) == 1 {
					return toolCallEvents([]solarisagent.ModelToolCall{
						{ID: "ca1", Name: "pause_gate", Arguments: `{"who":"worker_a"}`},
					}, 30, 10), nil
				}
				return textEvents("worker_a-resumed-done", 15, 5), nil
			case first == "RUN_WB":
				if wBCalls.Add(1) == 1 {
					// Consumes 1100 confirmed tokens -> breaches worker_b's MaxSessionTokens=1000!
					return toolCallEvents([]solarisagent.ModelToolCall{
						{ID: "cb1", Name: "fast_step", Arguments: `{}`},
					}, 800, 300), nil
				}
				return textEvents("worker_b-resumed-done", 20, 5), nil
			default:
				return textEvents("ok", 5, 2), nil
			}
		},
	}

	provider := standardProvider(
		map[string]any{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096},
		map[string]any{"id": "alt", "contextTokens": 32_000, "maxOutputTokens": 4_096},
	)
	pMain, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "main",
		Instructions: "Main profile",
		Models:       solarisagent.ProfileModelsOptions{Default: "prov/fast"},
		Tools:        []string{"pause_gate", "fast_step"},
		Delegation: &solarisagent.DelegationOptions{
			AllowedProfiles: []string{"worker_host", "worker_quota"},
			MaxDepth:        2,
			MaxOpenChildren: 4,
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile main: %v", err)
	}
	pWorkerHost, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "worker_host",
		Instructions: "Worker host pause",
		Models: solarisagent.ProfileModelsOptions{
			Default: "prov/fast",
			Allowed: []string{"prov/fast", "prov/alt"},
		},
		Tools: []string{"pause_gate"},
	})
	if err != nil {
		t.Fatalf("DefineProfile worker_host: %v", err)
	}
	pWorkerQuota, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "worker_quota",
		Instructions: "Worker quota pause",
		Models: solarisagent.ProfileModelsOptions{
			Default: "prov/fast",
			Allowed: []string{"prov/fast", "prov/alt"},
		},
		Tools:  []string{"fast_step"},
		Limits: solarisagent.ProfileLimits{MaxSessionTokens: u64Ptr(1_000)},
	})
	if err != nil {
		t.Fatalf("DefineProfile worker_quota: %v", err)
	}

	var rejectExecFallback atomic.Bool
	customPolicy := solarisagent.CustomBindingFallbackPolicy(func(fbCtx solarisagent.BindingFallbackContext) (solarisagent.BindingFallbackDecision, error) {
		if fbCtx.Phase == solarisagent.PhaseExecution && rejectExecFallback.Load() {
			return solarisagent.RejectDecision(), nil
		}
		return solarisagent.FallbackDecision(), nil
	})
	dataDir := filepath.Join(t.TempDir(), "golden-g2")
	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          dataDir,
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{pMain, pWorkerHost, pWorkerQuota},
		DefaultProfileID: "main",
		RegisteredTools:  []*solarisagent.ToolDefinition{gateTool, fastTool},
		Protocol:         proto,
		BindingFallback:  &customPolicy,
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-g2", nil
		},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "g2-sess"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	mainConv, err := sess.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main): %v", err)
	}
	workerA, err := sess.Conversations().Create(ctx, solarisagent.CreateConversationOptions{
		ConversationID: "worker_a",
		ParentID:       "main",
		ProfileID:      "worker_host",
	})
	if err != nil {
		t.Fatalf("Create worker_a: %v", err)
	}
	workerB, err := sess.Conversations().Create(ctx, solarisagent.CreateConversationOptions{
		ConversationID: "worker_b",
		ParentID:       "main",
		ProfileID:      "worker_quota",
	})
	if err != nil {
		t.Fatalf("Create worker_b: %v", err)
	}

	// Pause worker_a via empty interrupt (`user_interrupt`).
	if _, err := workerA.Submit(ctx, "RUN_WA"); err != nil {
		t.Fatalf("workerA.Submit: %v", err)
	}
	waitChan(t, ctx, wAEntered, "wAEntered")
	if _, err := workerA.Interrupt(ctx, solarisagent.InterruptOptions{}); err != nil {
		t.Fatalf("workerA.Interrupt: %v", err)
	}
	close(wARelease)
	if err := workerA.WhenIdle(ctx); err != nil {
		t.Fatalf("workerA.WhenIdle: %v", err)
	}

	// Pause worker_b via `quota_paused`.
	if _, err := workerB.Submit(ctx, "RUN_WB"); err != nil {
		t.Fatalf("workerB.Submit: %v", err)
	}
	if err := workerB.WhenIdle(ctx); err != nil {
		t.Fatalf("workerB.WhenIdle: %v", err)
	}
	wbSnap, err := workerB.Snapshot()
	if err != nil || wbSnap["lifecycle"] != string(solarisagent.LifecyclePaused) || wbSnap["pauseReason"] != string(solarisagent.PauseReasonQuotaPaused) {
		t.Fatalf("expected worker_b paused(quota_paused), got %v err=%v", wbSnap, err)
	}

	// 1. When foreground `main` is idle and workers are paused, `session.Resume(ctx, "")` MUST inspect ONLY foreground
	//    and return `409 not-paused { conversationId: "main", lifecycle: "idle" }` without touching workers!
	if _, err := sess.Resume(ctx, ""); err == nil {
		t.Fatalf("expected 409 not-paused when foreground main is idle")
	} else if se, ok := solarisagent.AsServiceError(err); !ok || se.Status != 409 || se.Code != "not-paused" || se.Details["conversationId"] != "main" {
		t.Fatalf("unexpected error for Resume(\"\") on idle foreground: %#v", err)
	}

	// 2. Now pause foreground `main` too -> `session.Resume(ctx, "")` MUST resume ONLY foreground `main`,
	//    returning *ResumeResult and leaving BOTH `worker_a` and `worker_b` paused!
	if _, err := mainConv.Submit(ctx, "RUN_MAIN"); err != nil {
		t.Fatalf("mainConv.Submit: %v", err)
	}
	waitChan(t, ctx, mainEntered, "mainEntered")
	if _, err := mainConv.Interrupt(ctx, solarisagent.InterruptOptions{}); err != nil {
		t.Fatalf("mainConv.Interrupt: %v", err)
	}
	close(mainRelease)
	if err := mainConv.WhenIdle(ctx); err != nil {
		t.Fatalf("mainConv.WhenIdle: %v", err)
	}

	fgRes, err := sess.Resume(ctx, "")
	if err != nil {
		t.Fatalf("Resume(\"\") on paused foreground main: %v", err)
	}
	if fgRes.ConversationID != "main" || fgRes.Lifecycle != "active" || fgRes.TurnID == "" {
		t.Fatalf("unexpected Resume(\"\") result: %+v", fgRes)
	}
	if err := mainConv.WhenIdle(ctx); err != nil {
		t.Fatalf("mainConv.WhenIdle after resume: %v", err)
	}
	if resp, err := mainConv.Response(); err != nil || resp["output"] != "main-resumed-done" {
		t.Fatalf("mainConv Response = %v err=%v", resp, err)
	}
	// Verify worker_a and worker_b remained untouched (`paused`).
	for _, h := range []*solarisagent.ConversationHandle{workerA, workerB} {
		s, err := h.Snapshot()
		if err != nil || s["lifecycle"] != string(solarisagent.LifecyclePaused) {
			t.Fatalf("Resume(\"\") must leave %s paused, got %v err=%v", h.ID(), s, err)
		}
	}

	// 3. Atomic `ResumeAll(ctx)` FAILURE case (quota): `worker_b` breaches quota (1000) ->
	//    ENTIRE batch fails with `429 session-token-quota-reached`, and ZERO conversations are mutated!
	if _, err := sess.ResumeAll(ctx); err == nil {
		t.Fatalf("expected ResumeAll to fail with 429 session-token-quota-reached")
	} else if se, ok := solarisagent.AsServiceError(err); !ok || se.Status != 429 || se.Code != "session-token-quota-reached" {
		t.Fatalf("unexpected ResumeAll quota error: %#v", err)
	}
	for _, h := range []*solarisagent.ConversationHandle{workerA, workerB} {
		s, err := h.Snapshot()
		if err != nil || s["lifecycle"] != string(solarisagent.LifecyclePaused) {
			t.Fatalf("atomic ResumeAll failure MUST leave %s paused, got %v err=%v", h.ID(), s, err)
		}
	}

	// 4. Atomic `ResumeAll(ctx)` FAILURE case (`bindingFallback` rejection):
	//    Raise quota, configure paused `worker_b` non-waking to `prov/alt`, shrink `worker_quota` allowed models
	//    back to `["prov/fast"]`, then reject `bindingFallback` on `PhaseExecution` -> MUST fail atomically leaving
	//    BOTH `worker_a` and `worker_b` paused!
	if _, err := sess.UpdateLimits(ctx, map[string]any{"maxSessionTokens": 100_000}); err != nil {
		t.Fatalf("UpdateLimits: %v", err)
	}
	cfgWB, err := workerB.Configure(ctx, solarisagent.ConfigureConversationPatch{Model: "prov/alt"})
	if err != nil || cfgWB.Applied != "immediate" || cfgWB.Lifecycle != string(solarisagent.LifecyclePaused) {
		t.Fatalf("non-waking Configure on paused worker_b failed: %+v err=%v", cfgWB, err)
	}
	pWorkerQuotaShrunk, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "worker_quota",
		Instructions: "Worker quota pause",
		Models: solarisagent.ProfileModelsOptions{
			Default: "prov/fast",
			Allowed: []string{"prov/fast"},
		},
		Tools:  []string{"fast_step"},
		Limits: solarisagent.ProfileLimits{MaxSessionTokens: u64Ptr(1_000)},
	})
	if err != nil {
		t.Fatalf("DefineProfile worker_quota shrunk: %v", err)
	}
	if _, err := srv.UpdateSurface(ctx, solarisagent.UpdateSurfacePatch{
		HasProfiles: true,
		Profiles:    []*solarisagent.ProfileDefinition{pMain, pWorkerHost, pWorkerQuotaShrunk},
	}); err != nil {
		t.Fatalf("UpdateSurface shrink worker_quota: %v", err)
	}

	rejectExecFallback.Store(true)
	if _, err := sess.ResumeAll(ctx); err == nil {
		t.Fatalf("expected ResumeAll to fail atomically when worker_b bindingFallback rejects")
	}
	for _, h := range []*solarisagent.ConversationHandle{workerA, workerB} {
		s, err := h.Snapshot()
		if err != nil || s["lifecycle"] != string(solarisagent.LifecyclePaused) {
			t.Fatalf("atomic ResumeAll bindingFallback failure MUST leave %s paused, got %v err=%v", h.ID(), s, err)
		}
	}

	// 5. Allow bindingFallback -> `ResumeAll(ctx)` atomically falls back `worker_b` to `prov/fast` AND
	//    resumes BOTH `worker_a` and `worker_b` in strict ASCII ascending order!
	rejectExecFallback.Store(false)
	allRes, err := sess.ResumeAll(ctx)
	if err != nil {
		t.Fatalf("ResumeAll success case: %v", err)
	}
	if len(allRes) != 2 || allRes[0].ConversationID != "worker_a" || allRes[1].ConversationID != "worker_b" {
		t.Fatalf("ResumeAll expected strict ASCII order [worker_a, worker_b], got %+v", allRes)
	}
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle after ResumeAll: %v", err)
	}
	if rA, err := workerA.Response(); err != nil || rA["output"] != "worker_a-resumed-done" {
		t.Fatalf("worker_a Response = %v err=%v", rA, err)
	}
	if rB, err := workerB.Response(); err != nil || rB["output"] != "worker_b-resumed-done" {
		t.Fatalf("worker_b Response = %v err=%v", rB, err)
	}
	// Idempotent second ResumeAll with 0 paused targets returns empty slice `[]`.
	emptyRes, err := sess.ResumeAll(ctx)
	if err != nil || len(emptyRes) != 0 {
		t.Fatalf("second ResumeAll expected [], got %+v err=%v", emptyRes, err)
	}
}

// ==================== Golden Freeze Test G3 ====================

func TestGoldenG3CancelPreservesPersistentAndTerminateFreesMaxOpenChildren(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	gcEntered := make(chan struct{})
	gcBlocked := make(chan struct{})

	slowTool, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:        "slow_work",
		Description: "Blocks until cancelled",
		Parameters:  map[string]any{"type": "object"},
		Execute: func(tctx context.Context, _ any, _ solarisagent.ToolContext) (any, error) {
			select {
			case <-gcEntered:
			default:
				close(gcEntered)
			}
			select {
			case <-tctx.Done():
				return nil, tctx.Err()
			case <-gcBlocked:
				return map[string]any{"done": true}, nil
			}
		},
	})
	if err != nil {
		t.Fatalf("DefineTool: %v", err)
	}

	proto := &advFuncProtocol{
		fn: func(_ context.Context, req solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
			_, last := findLastMessageText(req)
			if strings.Contains(last, "BLOCK_NOW") {
				return toolCallEvents([]solarisagent.ModelToolCall{
					{ID: "sw1", Name: "slow_work", Arguments: `{}`},
				}, 10, 5), nil
			}
			return textEvents("reply:"+last, 10, 5), nil
		},
	}

	provider := standardProvider(map[string]any{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096})
	pMain, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "main",
		Instructions: "Root",
		Models:       solarisagent.ProfileModelsOptions{Default: "prov/fast"},
		Tools:        []string{"slow_work"},
		Delegation: &solarisagent.DelegationOptions{
			AllowedProfiles: []string{"worker"},
			MaxDepth:        3,
			MaxOpenChildren: 1,
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile main: %v", err)
	}
	pWorker, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "worker",
		Instructions: "Persistent worker",
		Models:       solarisagent.ProfileModelsOptions{Default: "prov/fast"},
		Tools:        []string{"slow_work"},
		Retention:    solarisagent.RetentionPersistent,
		Delegation: &solarisagent.DelegationOptions{
			AllowedProfiles: []string{"worker"},
			MaxDepth:        2,
			MaxOpenChildren: 2,
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile worker: %v", err)
	}

	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(t.TempDir(), "golden-g3"),
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{pMain, pWorker},
		DefaultProfileID: "main",
		RegisteredTools:  []*solarisagent.ToolDefinition{slowTool},
		Protocol:         proto,
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-g3", nil
		},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	// Verify reserved tool names and built-in tool ordering (`conversation_terminate` right after `conversation_cancel`).
	if !solarisagent.IsReservedToolName("conversation_terminate") || !solarisagent.IsReservedToolName("conversation_close") {
		t.Fatalf("expected both conversation_terminate and historical conversation_close to be reserved")
	}

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "g3-sess"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	mainTools, err := sess.ListTools("main", nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	toolNames := make([]string, len(mainTools))
	for i, entry := range mainTools {
		toolNames[i] = entry.Name
	}
	if slices.Contains(toolNames, "conversation_close") {
		t.Fatalf("legacy tool conversation_close MUST NOT be mounted: %v", toolNames)
	}
	cancelIdx := slices.Index(toolNames, "conversation_cancel")
	if cancelIdx < 0 || cancelIdx+1 >= len(toolNames) || toolNames[cancelIdx+1] != "conversation_terminate" {
		t.Fatalf("expected conversation_terminate immediately after conversation_cancel, got %v", toolNames)
	}

	// Create persistent child `c1` under `main` (fills MaxOpenChildren = 1) and grandchild `gc1` under `c1`.
	c1, err := sess.Conversations().Create(ctx, solarisagent.CreateConversationOptions{
		ConversationID: "c1",
		ParentID:       "main",
		ProfileID:      "worker",
	})
	if err != nil {
		t.Fatalf("Create c1: %v", err)
	}
	gc1, err := sess.Conversations().Create(ctx, solarisagent.CreateConversationOptions{
		ConversationID: "gc1",
		ParentID:       "c1",
		ProfileID:      "worker",
	})
	if err != nil {
		t.Fatalf("Create gc1: %v", err)
	}

	// Attempting to create `c2` under `main` MUST fail with `409 max-open-children { parentId: "main", limit: 1 }`.
	if _, err := sess.Conversations().Create(ctx, solarisagent.CreateConversationOptions{
		ConversationID: "c2",
		ParentID:       "main",
		ProfileID:      "worker",
	}); err == nil {
		t.Fatalf("expected 409 max-open-children for c2")
	} else if se, ok := solarisagent.AsServiceError(err); !ok || se.Status != 409 || se.Code != "max-open-children" {
		t.Fatalf("unexpected max-open-children error: %#v", err)
	}

	// Start active blocking work on `gc1`, then `c1.Cancel(ctx, CascadeChildren: true)`:
	// MUST stop `gc1` without closing persistent `c1` or `gc1`!
	if _, err := gc1.Submit(ctx, "BLOCK_NOW"); err != nil {
		t.Fatalf("gc1.Submit: %v", err)
	}
	select {
	case <-gcEntered:
	case <-ctx.Done():
		turns, _ := gc1.Turns()
		facts, _ := gc1.ToolFacts()
		t.Fatalf("timed out waiting for gcEntered; turns=%v facts=%v", turns, facts)
	}
	if _, err := c1.Cancel(ctx, solarisagent.CancelOptions{CascadeChildren: boolPtr(true)}); err != nil {
		t.Fatalf("c1.Cancel: %v", err)
	}
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle after Cancel: %v", err)
	}
	c1Snap, err := c1.Snapshot()
	if err != nil || c1Snap["lifecycle"] != string(solarisagent.LifecycleIdle) {
		t.Fatalf("Cancel MUST preserve persistent c1 as idle, got %v err=%v", c1Snap, err)
	}
	gc1Snap, err := gc1.Snapshot()
	if err != nil || gc1Snap["lifecycle"] != string(solarisagent.LifecycleIdle) {
		t.Fatalf("Cancel cascade MUST preserve persistent gc1 as idle, got %v err=%v", gc1Snap, err)
	}

	// Persistent `c1` can still accept new submissions after Cancel!
	if _, err := c1.Submit(ctx, "alive-after-cancel"); err != nil {
		t.Fatalf("c1.Submit after Cancel: %v", err)
	}
	if err := c1.WhenIdle(ctx); err != nil {
		t.Fatalf("c1.WhenIdle after resubmit: %v", err)
	}
	if r, err := c1.Response(); err != nil || r["output"] != "reply:alive-after-cancel" {
		t.Fatalf("c1 Response after Cancel = %v err=%v", r, err)
	}

	// Calling `Terminate` on root `"main"` MUST return `409 cannot-close-root`!
	mainConv, err := sess.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main): %v", err)
	}
	if _, err := mainConv.Terminate(ctx); err == nil {
		t.Fatalf("expected 409 cannot-close-root on main.Terminate")
	} else if se, ok := solarisagent.AsServiceError(err); !ok || se.Status != 409 || se.Code != "cannot-close-root" {
		t.Fatalf("unexpected root Terminate error: %#v", err)
	}

	// `c1.Terminate(ctx)` closes the entire subtree (`c1` + `gc1`), rejects future submit,
	// AND frees `maxOpenChildren` slot so `c2` immediately spawns!
	termRes, err := c1.Terminate(ctx)
	if err != nil {
		t.Fatalf("c1.Terminate: %v", err)
	}
	if termRes.Lifecycle != "closed" || termRes.ClosedSubtreeCount != 2 || termRes.ClosedAt == "" || termRes.AlreadyClosed {
		t.Fatalf("unexpected TerminateResult: %+v", termRes)
	}
	if _, err := c1.Submit(ctx, "after-terminate"); err == nil {
		t.Fatalf("expected 409 conversation-closed on Submit after Terminate")
	} else if se, ok := solarisagent.AsServiceError(err); !ok || se.Status != 409 || se.Code != "conversation-closed" {
		t.Fatalf("unexpected Submit-after-Terminate error: %#v", err)
	}

	c2, err := sess.Conversations().Create(ctx, solarisagent.CreateConversationOptions{
		ConversationID: "c2",
		ParentID:       "main",
		ProfileID:      "worker",
	})
	if err != nil {
		t.Fatalf("Create c2 after Terminate freed slot: %v", err)
	}
	if c2.ID() != "c2" {
		t.Fatalf("c2.ID() = %q, want c2", c2.ID())
	}
	close(gcBlocked)
}

// ==================== Multi-Conversation Collaboration Suite ====================

var p1RefRegex = regexp.MustCompile(`p1\.[0-9a-f]{64}`)

func TestE2EMultiConversationCollaborationFullSuite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	var (
		mu              sync.Mutex
		artifactRefSeen string
		mainSteps       atomic.Int64
		idleChildSteps  atomic.Int64
		cancelEntered   = make(chan struct{})
		wIdleAskDone    = make(chan struct{})
		cyc1Entered     = make(chan struct{})
		cyc2Entered     = make(chan struct{})
		cycDeadlockSeen atomic.Bool
	)

	bigTool, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:        "emit_large_report",
		Description: "Produces an oversized report offloaded to p1.<sha256> artifact",
		Parameters:  map[string]any{"type": "object"},
		Execute: func(context.Context, any, solarisagent.ToolContext) (any, error) {
			return map[string]any{
				"a_marker": "SECRET_ARTIFACT_PAYLOAD_MARKER_999",
				"body":     strings.Repeat("0123456789abcdef", 1200), // ~19.2 KiB > 12,800 B limit on 32k model!
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool emit_large_report: %v", err)
	}
	blockTool, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:        "hold_for_cancel",
		Description: "Blocks until cancelled by conversation_cancel",
		Parameters:  map[string]any{"type": "object"},
		Execute: func(tctx context.Context, _ any, _ solarisagent.ToolContext) (any, error) {
			select {
			case <-cancelEntered:
			default:
				close(cancelEntered)
			}
			<-tctx.Done()
			return nil, tctx.Err()
		},
	})
	if err != nil {
		t.Fatalf("DefineTool hold_for_cancel: %v", err)
	}

	proto := &advFuncProtocol{
		fn: func(_ context.Context, req solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
			firstUser := findFirstUserText(req)
			lastRole, lastContent := findLastMessageText(req)
			allJSON := mustJSON(t, req.Messages)

			// Detect sideband `conversation_ask` calls strictly by the peer consultation prompt envelope.
			if strings.Contains(lastContent, "<peer_consultation") && strings.Contains(lastContent, "ASK_MAIN_CONTEXT") {
				return textEvents("MAIN_ANSWER_FROM_SIDEBAND", 10, 5), nil
			}

			switch {
			// Orchestrator (`main`) driving spawn (with & without prompt), configure, delegate, observe, send+artifact, cancel, terminate.
			case strings.Contains(firstUser, "ORCHESTRATE_ALL"):
				n := mainSteps.Add(1)
				switch n {
				case 1:
					// Produce oversized report -> p1.<sha256>, spawn idle child `w_idle` (no prompt), and spawn prompted child `w_prompt`.
					return toolCallEvents([]solarisagent.ModelToolCall{
						{ID: "tc_big", Name: "emit_large_report", Arguments: `{}`},
						{ID: "tc_sp_idle", Name: "conversation_spawn", Arguments: `{"profileId":"worker","conversationId":"w_idle","retention":"persistent"}`},
						{ID: "tc_sp_prompt", Name: "conversation_spawn", Arguments: `{"profileId":"worker","conversationId":"w_prompt","retention":"persistent","prompt":"PROMPTED_CHILD_TASK"}`},
					}, 20, 10), nil
				case 2:
					// Extract the p1.<sha256> ref from the tool receipt of `emit_large_report`.
					ref := p1RefRegex.FindString(allJSON)
					if ref == "" {
						return textEvents("ERROR_NO_P1_REF", 10, 5), nil
					}
					mu.Lock()
					artifactRefSeen = ref
					mu.Unlock()
					// Configure `w_idle`, formally delegate a task to `w_idle` (which will ask `main` without deadlock!),
					// and observe `w_prompt` (wait=true).
					return toolCallEvents([]solarisagent.ModelToolCall{
						{ID: "tc_cfg", Name: "conversation_configure", Arguments: `{"targetId":"w_idle","model":"prov/alt","effort":"low"}`},
						{ID: "tc_del", Name: "conversation_delegate", Arguments: `{"targetId":"w_idle","prompt":"DELEGATED_ASK_PARENT"}`},
						{ID: "tc_obs_p", Name: "conversation_observe", Arguments: `{"conversationIds":["w_prompt"],"wait":true,"timeoutMs":5000}`},
					}, 20, 10), nil
				case 3:
					// Wait until w_idle has completed its read-only conversation_ask on main (releasing ask lease),
					// then observe w_idle (wait=true) to confirm delegated turn settlement cleanly!
					select {
					case <-wIdleAskDone:
					case <-time.After(3 * time.Second):
					}
					return toolCallEvents([]solarisagent.ModelToolCall{
						{ID: "tc_obs_i", Name: "conversation_observe", Arguments: `{"conversationIds":["w_idle"],"wait":true,"timeoutMs":5000}`},
					}, 20, 10), nil
				case 4:
					// Transfer `p1.<sha256>` artifact to `w_idle` via `conversation_send(autoWake: true)`,
					// AND spawn `w_cancel` to test `conversation_cancel` & `conversation_terminate`.
					mu.Lock()
					ref := artifactRefSeen
					mu.Unlock()
					return toolCallEvents([]solarisagent.ModelToolCall{
						{ID: "tc_send", Name: "conversation_send", Arguments: fmt.Sprintf(`{"targetId":"w_idle","content":"READ_THE_ARTIFACT %s","autoWake":true,"artifactRefs":[%q]}`, ref, ref)},
						{ID: "tc_sp_cancel", Name: "conversation_spawn", Arguments: `{"profileId":"worker","conversationId":"w_cancel","retention":"persistent","prompt":"BLOCK_FOR_CANCEL"}`},
					}, 20, 10), nil
				case 5:
					// Wait until w_cancel enters hold_for_cancel, then call conversation_cancel followed by wait for w_idle!
					select {
					case <-cancelEntered:
					case <-time.After(3 * time.Second):
					}
					return toolCallEvents([]solarisagent.ModelToolCall{
						{ID: "tc_can", Name: "conversation_cancel", Arguments: `{"targetId":"w_cancel"}`},
						{ID: "tc_obs2", Name: "conversation_observe", Arguments: `{"conversationIds":["w_idle"],"wait":true,"timeoutMs":5000}`},
					}, 20, 10), nil
				case 6:
					// Terminate `w_prompt` permanently via `conversation_terminate`!
					return toolCallEvents([]solarisagent.ModelToolCall{
						{ID: "tc_term", Name: "conversation_terminate", Arguments: `{"targetId":"w_prompt"}`},
					}, 20, 10), nil
				default:
					return textEvents("ORCHESTRATION_COMPLETE", 15, 5), nil
				}

			case strings.Contains(firstUser, "PROMPTED_CHILD_TASK"):
				return textEvents("PROMPTED_CHILD_DONE", 10, 5), nil

			case strings.Contains(firstUser, "BLOCK_FOR_CANCEL"):
				if lastRole == "tool" {
					return textEvents("CANCEL_STOPPED", 5, 2), nil
				}
				return toolCallEvents([]solarisagent.ModelToolCall{
					{ID: "tc_blk", Name: "hold_for_cancel", Arguments: `{}`},
				}, 10, 5), nil

			// `w_idle`: Turn 1 is delegated (`DELEGATED_ASK_PARENT`) -> calls `conversation_ask` on `main` without deadlock!
			//           Turn 2 is inbox wake (`READ_THE_ARTIFACT p1.<sha256>`) -> calls `read_artifact` on transferred ref!
			case strings.Contains(allJSON, "READ_THE_ARTIFACT"):
				if lastRole == "tool" && strings.Contains(lastContent, "SECRET_ARTIFACT_PAYLOAD_MARKER_999") {
					return textEvents("ARTIFACT_VERIFIED_OK", 10, 5), nil
				}
				ref := p1RefRegex.FindString(allJSON)
				return toolCallEvents([]solarisagent.ModelToolCall{
					{ID: "tc_ra", Name: "read_artifact", Arguments: fmt.Sprintf(`{"artifactRef":%q,"offset":0,"limit":256}`, ref)},
				}, 10, 5), nil

			case strings.Contains(allJSON, "DELEGATED_ASK_PARENT"):
				if idleChildSteps.Add(1) == 1 {
					return toolCallEvents([]solarisagent.ModelToolCall{
						{ID: "tc_ask", Name: "conversation_ask", Arguments: `{"targetId":"main","question":"ASK_MAIN_CONTEXT"}`},
					}, 10, 5), nil
				}
				select {
				case <-wIdleAskDone:
				default:
					close(wIdleAskDone)
				}
				if strings.Contains(allJSON, "MAIN_ANSWER_FROM_SIDEBAND") {
					return textEvents("DELEGATED_GOT_MAIN_ANSWER", 10, 5), nil
				}
				return textEvents("DELEGATED_MISSING_ANSWER", 10, 5), nil

			// Deadlock cycle test: `w_cyc1` and `w_cyc2` mutually call `conversation_observe(wait=true)`.
			case strings.Contains(firstUser, "CYCLE_1"):
				if lastRole == "tool" {
					if strings.Contains(lastContent, "deadlock-detected") {
						cycDeadlockSeen.Store(true)
					}
					return textEvents("CYCLE_1_DONE", 5, 2), nil
				}
				select {
				case <-cyc1Entered:
				default:
					close(cyc1Entered)
				}
				<-cyc2Entered
				return toolCallEvents([]solarisagent.ModelToolCall{
					{ID: "tc_c1", Name: "conversation_observe", Arguments: `{"conversationIds":["w_cyc2"],"wait":true,"timeoutMs":5000}`},
				}, 10, 5), nil

			case strings.Contains(firstUser, "CYCLE_2"):
				if lastRole == "tool" {
					if strings.Contains(lastContent, "deadlock-detected") {
						cycDeadlockSeen.Store(true)
					}
					return textEvents("CYCLE_2_DONE", 5, 2), nil
				}
				select {
				case <-cyc2Entered:
				default:
					close(cyc2Entered)
				}
				<-cyc1Entered
				return toolCallEvents([]solarisagent.ModelToolCall{
					{ID: "tc_c2", Name: "conversation_observe", Arguments: `{"conversationIds":["w_cyc1"],"wait":true,"timeoutMs":5000}`},
				}, 10, 5), nil

			default:
				return textEvents("fallback-ok", 5, 2), nil
			}
		},
	}

	// 32,000-token context window: ResolveSingleToolOutputLimit == 12,800 bytes -> 19.2 KiB report offloads cleanly to p1.<sha256>.
	provider := standardProvider(
		map[string]any{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096, "reasoningEfforts": []any{"low", "high"}},
		map[string]any{"id": "alt", "contextTokens": 32_000, "maxOutputTokens": 4_096, "reasoningEfforts": []any{"low", "high"}},
	)
	pMain, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "main",
		Instructions: "Collaboration orchestrator",
		Models:       solarisagent.ProfileModelsOptions{Default: "prov/fast", Allowed: []string{"prov/fast", "prov/alt"}},
		Tools:        []string{"emit_large_report", "hold_for_cancel"},
		Delegation: &solarisagent.DelegationOptions{
			AllowedProfiles:    []string{"worker"},
			MaxDepth:           3,
			MaxOpenChildren:    6,
			AllowCommunication: boolPtr(true),
			AllowConfigure:     boolPtr(true),
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile main: %v", err)
	}
	pWorker, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "worker",
		Instructions: "Collaboration worker",
		Models:       solarisagent.ProfileModelsOptions{Default: "prov/fast", Allowed: []string{"prov/fast", "prov/alt"}},
		Tools:        []string{"hold_for_cancel"},
		Retention:    solarisagent.RetentionPersistent,
		Delegation: &solarisagent.DelegationOptions{
			AllowedProfiles:    []string{"worker"},
			MaxDepth:           2,
			MaxOpenChildren:    4,
			AllowCommunication: boolPtr(true),
			AllowConfigure:     boolPtr(true),
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile worker: %v", err)
	}

	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(t.TempDir(), "collab-e2e"),
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{pMain, pWorker},
		DefaultProfileID: "main",
		RegisteredTools:  []*solarisagent.ToolDefinition{bigTool, blockTool},
		Protocol:         proto,
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-collab", nil
		},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "collab-1"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	if _, err := sess.Submit(ctx, "main", "ORCHESTRATE_ALL"); err != nil {
		t.Fatalf("Submit ORCHESTRATE_ALL: %v", err)
	}
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle ORCHESTRATE_ALL: %v", err)
	}

	// Verify main orchestration completed cleanly.
	mainResp, err := sess.LastResponse("main")
	if err != nil || mainResp["output"] != "ORCHESTRATION_COMPLETE" {
		turns, _ := sess.Turns("main")
		facts, _ := sess.ToolFacts("main")
		t.Fatalf("main LastResponse = %v err=%v\nturns=%v\nfacts=%v", mainResp, err, turns, facts)
	}

	// Verify `w_idle` got configured to `prov/alt` + `low`, executed dedicated delegated Turn 1 (asking parent without deadlock!)
	// AND inbox-woken Turn 2 reading transferred `p1.<sha256>` artifact!
	wIdle, err := sess.Conversation("w_idle")
	if err != nil {
		t.Fatalf("Conversation(w_idle): %v", err)
	}
	wIdleSnap, err := wIdle.Snapshot()
	if err != nil {
		t.Fatalf("w_idle Snapshot: %v", err)
	}
	wIdleBinding, _ := wIdleSnap["activeBinding"].(map[string]any)
	if wIdleBinding["model"] != "prov/alt" || wIdleBinding["effort"] != "low" {
		t.Fatalf("w_idle activeBinding after conversation_configure = %v", wIdleBinding)
	}
	wIdleTurns, err := wIdle.Turns()
	if err != nil || len(wIdleTurns) < 2 {
		mainFacts, _ := sess.ToolFacts("main")
		wIdleMsgs, _ := wIdle.Messages()
		t.Fatalf("expected >= 2 dedicated turns on w_idle (1 delegation + 1 inbox wake), got %d err=%v\nmainFacts=%v\nwIdleTurns=%v\nwIdleMsgs=%v",
			len(wIdleTurns), err, mainFacts, wIdleTurns, wIdleMsgs)
	}
	if wIdleTurns[0]["output"] != "DELEGATED_GOT_MAIN_ANSWER" {
		t.Fatalf("w_idle delegated Turn 0 output = %v, want DELEGATED_GOT_MAIN_ANSWER", wIdleTurns[0]["output"])
	}
	if wIdleTurns[len(wIdleTurns)-1]["output"] != "ARTIFACT_VERIFIED_OK" {
		wIdleFacts, _ := wIdle.ToolFacts()
		t.Fatalf("w_idle artifact read Turn output = %v, want ARTIFACT_VERIFIED_OK\nwIdleTurns=%v\nwIdleFacts=%v",
			wIdleTurns[len(wIdleTurns)-1]["output"], wIdleTurns, wIdleFacts)
	}

	// Verify `w_cancel` was cancelled without being closed (remains persistent `idle`).
	wCancel, err := sess.Conversation("w_cancel")
	if err != nil {
		t.Fatalf("Conversation(w_cancel): %v", err)
	}
	if s, err := wCancel.Snapshot(); err != nil || s["lifecycle"] != string(solarisagent.LifecycleIdle) {
		t.Fatalf("w_cancel after conversation_cancel = %v err=%v, want idle", s, err)
	}

	// Verify `w_prompt` was permanently terminated via `conversation_terminate` (`lifecycle == "closed"`).
	wPrompt, err := sess.Conversation("w_prompt")
	if err != nil {
		t.Fatalf("Conversation(w_prompt): %v", err)
	}
	if s, err := wPrompt.Snapshot(); err != nil || s["lifecycle"] != string(solarisagent.LifecycleClosed) {
		t.Fatalf("w_prompt after conversation_terminate = %v err=%v, want closed", s, err)
	}

	// Now verify mutual `conversation_observe(wait=true)` cycle triggers `409 deadlock-detected`!
	wCyc1, err := sess.Conversations().Create(ctx, solarisagent.CreateConversationOptions{
		ConversationID: "w_cyc1",
		ParentID:       "main",
		ProfileID:      "worker",
	})
	if err != nil {
		t.Fatalf("Create w_cyc1: %v", err)
	}
	wCyc2, err := sess.Conversations().Create(ctx, solarisagent.CreateConversationOptions{
		ConversationID: "w_cyc2",
		ParentID:       "main",
		ProfileID:      "worker",
	})
	if err != nil {
		t.Fatalf("Create w_cyc2: %v", err)
	}
	if _, err := wCyc1.Submit(ctx, "CYCLE_1"); err != nil {
		t.Fatalf("wCyc1.Submit: %v", err)
	}
	if _, err := wCyc2.Submit(ctx, "CYCLE_2"); err != nil {
		t.Fatalf("wCyc2.Submit: %v", err)
	}
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle after deadlock cycle: %v", err)
	}
	if !cycDeadlockSeen.Load() {
		t.Fatalf("expected mutual conversation_observe(wait=true) cycle to fail with deadlock-detected")
	}
}

// ==================== HITL ask_user + tool_approval & Zero-Polling WhenIdle ====================

func TestE2EHITLInteractionsAndZeroPollingWhenIdle(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	var (
		approvedRan atomic.Int64
		mainSteps   atomic.Int64
		busyEntered = make(chan struct{})
		busyRelease = make(chan struct{})
	)

	riskyTool, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:           "deploy_prod",
		Description:    "Requires human approval",
		Parameters:     map[string]any{"type": "object"},
		ApprovalPolicy: solarisagent.ApprovalPolicyAlways,
		Execute: func(context.Context, any, solarisagent.ToolContext) (any, error) {
			approvedRan.Add(1)
			return map[string]any{"deployed": "v1.0.0"}, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool deploy_prod: %v", err)
	}
	busyTool, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:        "busy_sibling_tool",
		Description: "Holds sibling busy while main checks WhenIdle",
		Parameters:  map[string]any{"type": "object"},
		Execute: func(tctx context.Context, _ any, _ solarisagent.ToolContext) (any, error) {
			close(busyEntered)
			select {
			case <-busyRelease:
				return map[string]any{"ok": true}, nil
			case <-tctx.Done():
				return nil, tctx.Err()
			}
		},
	})
	if err != nil {
		t.Fatalf("DefineTool busy_sibling_tool: %v", err)
	}

	proto := &advFuncProtocol{
		fn: func(_ context.Context, req solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
			first := findFirstUserText(req)
			if first == "BUSY_SIBLING" {
				lastRole, _ := findLastMessageText(req)
				if lastRole == "tool" {
					return textEvents("sibling-done", 10, 5), nil
				}
				return toolCallEvents([]solarisagent.ModelToolCall{
					{ID: "sb1", Name: "busy_sibling_tool", Arguments: `{}`},
				}, 10, 5), nil
			}
			n := mainSteps.Add(1)
			switch n {
			case 1:
				return toolCallEvents([]solarisagent.ModelToolCall{
					{ID: "au1", Name: "ask_user", Arguments: `{"question":"Proceed with deploy?"}`},
				}, 10, 5), nil
			case 2:
				return toolCallEvents([]solarisagent.ModelToolCall{
					{ID: "dp1", Name: "deploy_prod", Arguments: `{}`},
				}, 10, 5), nil
			default:
				all := mustJSON(t, req.Messages)
				if strings.Contains(all, "YES_SHIP_IT") && strings.Contains(all, "v1.0.0") {
					return textEvents("HITL_BOTH_RESOLVED", 10, 5), nil
				}
				return textEvents("HITL_MISSING_DATA", 10, 5), nil
			}
		},
	}

	provider := standardProvider(map[string]any{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096})
	pMain, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "main",
		Instructions: "HITL test",
		Models:       solarisagent.ProfileModelsOptions{Default: "prov/fast"},
		Tools:        []string{"deploy_prod", "busy_sibling_tool"},
		HumanInteraction: &solarisagent.HumanInteractionOptions{
			AllowAskUser:      true,
			AskTimeoutMS:      u64Ptr(30_000),
			ApprovalTimeoutMS: u64Ptr(30_000),
		},
		Delegation: &solarisagent.DelegationOptions{
			AllowedProfiles: []string{"main"},
			MaxDepth:        2,
			MaxOpenChildren: 2,
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(t.TempDir(), "hitl-e2e"),
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{pMain},
		DefaultProfileID: "main",
		RegisteredTools:  []*solarisagent.ToolDefinition{riskyTool, busyTool},
		Protocol:         proto,
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-hitl", nil
		},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "hitl-1"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	// Subscribe to InteractionChannel using Go 1.24 `Events(ctx)` iter.Seq2 and resolve both `ask_user` & `tool_approval`!
	sub, err := sess.Interactions().Subscribe(ctx, solarisagent.InteractionSubscribeOptions{ReplayPending: true})
	if err != nil {
		t.Fatalf("Interactions.Subscribe: %v", err)
	}
	var (
		resolvedCount atomic.Int64
		subErrCh      = make(chan error, 1)
	)
	subCtx, subCancel := context.WithCancel(ctx)
	defer subCancel()
	go func() {
		for rec, err := range sub.Events(subCtx) {
			if err != nil {
				if subCtx.Err() == nil {
					subErrCh <- err
				}
				return
			}
			if rec.Status != solarisagent.InteractionStatusPending {
				continue
			}
			switch rec.Kind {
			case solarisagent.InteractionKindAskUser:
				if _, rErr := sess.Interactions().Resolve(ctx, rec.InteractionID, solarisagent.InteractionResolution{
					"answer": "YES_SHIP_IT",
				}); rErr != nil {
					subErrCh <- rErr
					return
				}
				resolvedCount.Add(1)
			case solarisagent.InteractionKindToolApproval:
				if _, rErr := sess.Interactions().Resolve(ctx, rec.InteractionID, solarisagent.InteractionResolution{
					"approved": true,
				}); rErr != nil {
					subErrCh <- rErr
					return
				}
				resolvedCount.Add(1)
			}
		}
	}()

	if _, err := sess.Submit(ctx, "main", "Run ask_user and deploy_prod"); err != nil {
		t.Fatalf("Submit HITL turn: %v", err)
	}
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle HITL turn: %v", err)
	}
	subCancel()
	_ = sub.Close()
	select {
	case sErr := <-subErrCh:
		t.Fatalf("interaction subscriber error: %v", sErr)
	default:
	}

	if resolvedCount.Load() != 2 || approvedRan.Load() != 1 {
		t.Fatalf("expected 2 HITL resolutions and 1 approved tool run, got resolved=%d ran=%d", resolvedCount.Load(), approvedRan.Load())
	}
	if r, err := sess.LastResponse("main"); err != nil || r["output"] != "HITL_BOTH_RESOLVED" {
		t.Fatalf("HITL LastResponse = %v err=%v", r, err)
	}

	// Zero-polling `WhenIdle` timeout (`408 timeout` wrapping `context.DeadlineExceeded`) + sibling isolation!
	busyChild, err := sess.Conversations().Create(ctx, solarisagent.CreateConversationOptions{
		ConversationID: "worker_busy",
		ParentID:       "main",
		ProfileID:      "main",
	})
	if err != nil {
		t.Fatalf("Create worker_busy: %v", err)
	}
	if _, err := busyChild.Submit(ctx, "BUSY_SIBLING"); err != nil {
		t.Fatalf("busyChild.Submit: %v", err)
	}
	waitChan(t, ctx, busyEntered, "busyEntered")

	// 1. Session-wide WhenIdle with short timeout MUST return `408 timeout` wrapping `context.DeadlineExceeded`!
	shortCtx, shortCancel := context.WithTimeout(ctx, 40*time.Millisecond)
	defer shortCancel()
	waitErr := sess.WhenIdle(shortCtx)
	if waitErr == nil {
		t.Fatalf("expected WhenIdle timeout error while worker_busy is running")
	}
	if !errors.Is(waitErr, context.DeadlineExceeded) {
		t.Fatalf("expected WhenIdle timeout error to wrap context.DeadlineExceeded, got %v", waitErr)
	}
	if se, ok := solarisagent.AsServiceError(waitErr); !ok || se.Status != 408 || se.Code != "timeout" {
		t.Fatalf("expected 408 timeout ServiceError, got %#v", waitErr)
	}

	// 2. Per-conversation `mainConv.WhenIdle` & `sess.WhenConversationIdle("main")` MUST return IMMEDIATELY
	//    despite busy sibling `worker_busy`!
	mainConv, err := sess.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main): %v", err)
	}
	fastCtx, fastCancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer fastCancel()
	if err := mainConv.WhenIdle(fastCtx); err != nil {
		t.Fatalf("mainConv.WhenIdle blocked by busy sibling: %v", err)
	}
	if err := sess.WhenConversationIdle(fastCtx, "main"); err != nil {
		t.Fatalf("WhenConversationIdle(main) blocked by busy sibling: %v", err)
	}

	close(busyRelease)
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle after releasing sibling: %v", err)
	}
}

// ==================== SkillLoader Live Reload + Surface Shrink & BindingFallback ====================

func writeSkillMD(t *testing.T, root, relDir, name, desc, body string) {
	t.Helper()
	dir := filepath.Join(root, relDir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir skill dir: %v", err)
	}
	content := fmt.Sprintf("---\nname: %s\ndescription: %s\n---\n\n%s\n", name, desc, body)
	if err := os.WriteFile(filepath.Join(dir, "SKILL.md"), []byte(content), 0o644); err != nil {
		t.Fatalf("write SKILL.md: %v", err)
	}
}

func TestE2ESkillLoaderLiveReloadAndSurfaceShrinkBindingFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	// --- Part A: SkillLoader live directory reload + 409 skill-loader-managed + search_skills / load_skill ---
	skillRoot := filepath.Join(t.TempDir(), "skills")
	writeSkillMD(t, skillRoot, "ops-deploy", "ops-deploy", "Production deployment checklist", "Step 1: Verify smoke tests.")

	loader, err := solarisagent.CreateSkillLoader(solarisagent.SkillLoaderOptions{
		Roots: []string{skillRoot},
	})
	if err != nil {
		t.Fatalf("CreateSkillLoader: %v", err)
	}
	defer func() { _ = loader.Close(context.Background()) }()

	var skillSteps atomic.Int64
	skillProto := &advFuncProtocol{
		fn: func(_ context.Context, req solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
			switch skillSteps.Add(1) {
			case 1:
				return toolCallEvents([]solarisagent.ModelToolCall{
					{ID: "ss1", Name: "search_skills", Arguments: `{"query":"deployment"}`},
				}, 10, 5), nil
			case 2:
				return toolCallEvents([]solarisagent.ModelToolCall{
					{ID: "ls1", Name: "load_skill", Arguments: `{"id":"ops-deploy"}`},
				}, 10, 5), nil
			default:
				all := mustJSON(t, req.Messages)
				if strings.Contains(all, "Step 1: Verify smoke tests.") {
					return textEvents("SKILL_LOADED_OK", 10, 5), nil
				}
				return textEvents("SKILL_MISSING_BODY", 10, 5), nil
			}
		},
	}

	provider := standardProvider(
		map[string]any{"id": "primary", "contextTokens": 32_000, "maxOutputTokens": 4_096},
		map[string]any{"id": "secondary", "contextTokens": 32_000, "maxOutputTokens": 4_096},
	)
	pSkill, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "main",
		Instructions: "Skill loader test",
		Models:       solarisagent.ProfileModelsOptions{Default: "prov/primary"},
		Knowledge: &solarisagent.KnowledgeOptions{
			AllowedSkills: []string{"*"},
			Disclosure:    solarisagent.SkillDisclosureSearchOnly,
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile skill: %v", err)
	}

	srvLoader, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(t.TempDir(), "skill-loader-srv"),
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{pSkill},
		DefaultProfileID: "main",
		SkillLoader:      loader,
		Protocol:         skillProto,
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-skill", nil
		},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer with SkillLoader: %v", err)
	}
	defer func() { _ = srvLoader.Close(context.Background()) }()

	// External UpdateSurface patching Skills MUST fail with `409 skill-loader-managed`!
	if _, err := srvLoader.UpdateSurface(ctx, solarisagent.UpdateSurfacePatch{
		HasSkills: true,
		Skills:    []solarisagent.SkillDefinition{{ID: "external-sk", Description: "nope", Body: "nope"}},
	}); err == nil {
		t.Fatalf("expected 409 skill-loader-managed on external Skills patch")
	} else if se, ok := solarisagent.AsServiceError(err); !ok || se.Status != 409 || se.Code != "skill-loader-managed" {
		t.Fatalf("unexpected skill-loader-managed error: %#v", err)
	}

	sessLoader, err := srvLoader.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "skill-1"})
	if err != nil {
		t.Fatalf("CreateSession skill-1: %v", err)
	}
	defer func() { _ = sessLoader.Close(context.Background()) }()

	watchSkill, err := sessLoader.Watch(ctx, solarisagent.WatchOptions{})
	if err != nil {
		t.Fatalf("Watch skill-1: %v", err)
	}
	skillWC := startWatchCollector(ctx, watchSkill)

	// Run `search_skills` + `load_skill` live in a turn!
	if _, err := sessLoader.Submit(ctx, "main", "Find and load deploy skill"); err != nil {
		t.Fatalf("Submit skill turn: %v", err)
	}
	if err := sessLoader.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle skill turn: %v", err)
	}
	if r, err := sessLoader.LastResponse("main"); err != nil || r["output"] != "SKILL_LOADED_OK" {
		t.Fatalf("skill turn LastResponse = %v err=%v", r, err)
	}

	// Add a brand-new SKILL.md on disk and live reload!
	writeSkillMD(t, skillRoot, "ops-rollback", "ops-rollback", "Emergency rollback guide", "Revert immediately.")
	reloadRes, err := loader.Reload(ctx)
	if err != nil {
		t.Fatalf("SkillLoader.Reload: %v", err)
	}
	if !reloadRes.Changed || !slices.Contains(reloadRes.Added, "ops-rollback") {
		t.Fatalf("unexpected SkillReloadResult: %+v", reloadRes)
	}
	if list, err := srvLoader.ListSkills(""); err != nil || len(list) != 2 {
		t.Fatalf("ListSkills after reload = %+v err=%v", list, err)
	}

	skillWC.waitUntil(ctx, func(evs []solarisagent.WatchEvent) bool {
		for _, ev := range evs {
			if ev["type"] == solarisagent.WatchEventTypeSkillsChanged {
				return true
			}
		}
		return false
	})
	skillEvents, wErr := skillWC.stop()
	if wErr != nil {
		t.Fatalf("WatchStream error: %v", wErr)
	}
	var sawLoaderSkillsChanged bool
	for _, ev := range skillEvents {
		if ev["type"] == solarisagent.WatchEventTypeSkillsChanged {
			sawLoaderSkillsChanged = true
		}
	}
	if !sawLoaderSkillsChanged {
		t.Fatalf("expected skills_changed WatchEvent on SkillLoader.Reload, got %d events", len(skillEvents))
	}

	// --- Part B: Non-loader UpdateSurface live shrink + BindingFallback (Fallback vs Strict) + tools_changed & skills_changed ---
	t1, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:        "tool_keep",
		Description: "Kept tool",
		Parameters:  map[string]any{"type": "object"},
		Execute: func(context.Context, any, solarisagent.ToolContext) (any, error) {
			return map[string]any{"ok": true}, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool tool_keep: %v", err)
	}
	t2, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:        "tool_drop",
		Description: "Dropped tool",
		Parameters:  map[string]any{"type": "object"},
		Execute: func(context.Context, any, solarisagent.ToolContext) (any, error) {
			return map[string]any{"ok": true}, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool tool_drop: %v", err)
	}

	makeShrinkProfile := func(allowed []string, toolNames []string) *solarisagent.ProfileDefinition {
		p, pErr := solarisagent.DefineProfile(solarisagent.ProfileOptions{
			ID:           "main",
			Instructions: "Shrink test",
			Models: solarisagent.ProfileModelsOptions{
				Default: "prov/primary",
				Allowed: allowed,
			},
			Tools: toolNames,
			Knowledge: &solarisagent.KnowledgeOptions{
				AllowedSkills: []string{"*"},
			},
		})
		if pErr != nil {
			t.Fatalf("DefineProfile shrink: %v", pErr)
		}
		return p
	}

	// 1. Strict policy rejects shrinking away `prov/secondary` while open session conversation is bound to `prov/secondary`!
	strictPol := solarisagent.StrictBindingFallbackPolicy()
	srvStrict, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(t.TempDir(), "shrink-strict"),
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{makeShrinkProfile([]string{"prov/primary", "prov/secondary"}, []string{"tool_keep", "tool_drop"})},
		DefaultProfileID: "main",
		RegisteredTools:  []*solarisagent.ToolDefinition{t1, t2},
		BindingFallback:  &strictPol,
		Protocol: &advFuncProtocol{fn: func(context.Context, solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
			return textEvents("ok", 5, 2), nil
		}},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer strict: %v", err)
	}
	defer func() { _ = srvStrict.Close(context.Background()) }()

	sessStrict, err := srvStrict.CreateSession(ctx, solarisagent.CreateSessionOptions{
		SessionID: "strict-1",
		Model:     "prov/secondary",
		HasModel:  true,
	})
	if err != nil {
		t.Fatalf("CreateSession strict-1: %v", err)
	}
	defer func() { _ = sessStrict.Close(context.Background()) }()

	genBefore := srvStrict.Generation()
	if _, err := srvStrict.UpdateSurface(ctx, solarisagent.UpdateSurfacePatch{
		HasProfiles: true,
		Profiles:    []*solarisagent.ProfileDefinition{makeShrinkProfile([]string{"prov/primary"}, []string{"tool_keep", "tool_drop"})},
	}); err == nil {
		t.Fatalf("Strict UpdateSurface shrinking bound model MUST fail")
	} else if se, ok := solarisagent.AsServiceError(err); !ok || se.Status != 409 {
		t.Fatalf("expected 409 error on strict surface shrink, got %#v", err)
	}
	if srvStrict.Generation() != genBefore {
		t.Fatalf("failed strict UpdateSurface mutated generation from %d to %d", genBefore, srvStrict.Generation())
	}

	// 2. Fallback policy permits shrinking `prov/secondary` + removing `tool_drop` & `sk-drop`,
	//    emits BOTH `tools_changed` & `skills_changed` on `WatchStream.Events(ctx)`, and falls back binding cleanly!
	var observedModel atomic.Value
	fallbackPol := solarisagent.DefaultBindingFallbackPolicy()
	srvFB, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(t.TempDir(), "shrink-fallback"),
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{makeShrinkProfile([]string{"prov/primary", "prov/secondary"}, []string{"tool_keep", "tool_drop"})},
		DefaultProfileID: "main",
		RegisteredTools:  []*solarisagent.ToolDefinition{t1, t2},
		Skills: []solarisagent.SkillDefinition{
			{ID: "sk-keep", Description: "keep", Body: "keep body"},
			{ID: "sk-drop", Description: "drop", Body: "drop body"},
		},
		HasSkills:       true,
		BindingFallback: &fallbackPol,
		Protocol: &advFuncProtocol{
			fn: func(_ context.Context, req solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
				observedModel.Store(req.Model)
				return textEvents("fell-back-ok", 5, 2), nil
			},
		},
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-fb", nil
		},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer fallback: %v", err)
	}
	defer func() { _ = srvFB.Close(context.Background()) }()

	sessFB, err := srvFB.CreateSession(ctx, solarisagent.CreateSessionOptions{
		SessionID: "fb-1",
		Model:     "prov/secondary",
		HasModel:  true,
	})
	if err != nil {
		t.Fatalf("CreateSession fb-1: %v", err)
	}
	defer func() { _ = sessFB.Close(context.Background()) }()

	watchFB, err := sessFB.Watch(ctx, solarisagent.WatchOptions{})
	if err != nil {
		t.Fatalf("Watch fb-1: %v", err)
	}
	fbWC := startWatchCollector(ctx, watchFB)

	upRes, err := srvFB.UpdateSurface(ctx, solarisagent.UpdateSurfacePatch{
		HasProfiles:        true,
		Profiles:           []*solarisagent.ProfileDefinition{makeShrinkProfile([]string{"prov/primary"}, []string{"tool_keep"})},
		HasRegisteredTools: true,
		RegisteredTools:    []*solarisagent.ToolDefinition{t1},
		HasSkills:          true,
		Skills:             []solarisagent.SkillDefinition{{ID: "sk-keep", Description: "keep", Body: "keep body"}},
	})
	if err != nil || !upRes.Changed {
		t.Fatalf("Fallback UpdateSurface failed: res=%+v err=%v", upRes, err)
	}

	// Executing a turn on the session whose binding was `prov/secondary` MUST fall back cleanly to `prov/primary`!
	if _, err := sessFB.Submit(ctx, "main", "run after fallback shrink"); err != nil {
		t.Fatalf("Submit after fallback shrink: %v", err)
	}
	if err := sessFB.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle after fallback shrink: %v", err)
	}
	if gotModel, _ := observedModel.Load().(string); gotModel != "primary" {
		t.Fatalf("fallback model = %q, want 'primary'", gotModel)
	}

	fbWC.waitUntil(ctx, func(evs []solarisagent.WatchEvent) bool {
		var tc, sc bool
		for _, ev := range evs {
			switch ev["type"] {
			case solarisagent.WatchEventTypeToolsChanged:
				tc = true
			case solarisagent.WatchEventTypeSkillsChanged:
				sc = true
			}
		}
		return tc && sc
	})
	fbEvents, fbWatchErr := fbWC.stop()
	if fbWatchErr != nil {
		t.Fatalf("WatchStream fb-1 error: %v", fbWatchErr)
	}
	var sawToolsChanged, sawSkillsChanged bool
	for _, ev := range fbEvents {
		switch ev["type"] {
		case solarisagent.WatchEventTypeToolsChanged:
			sawToolsChanged = true
		case solarisagent.WatchEventTypeSkillsChanged:
			sawSkillsChanged = true
		}
	}
	if !sawToolsChanged || !sawSkillsChanged {
		t.Fatalf("expected BOTH tools_changed=%v and skills_changed=%v on WatchStream", sawToolsChanged, sawSkillsChanged)
	}
}

// ==================== Metadata, Limits, Rewind, Rebind, Summaries, Inspector, UsageQuery & Cold Reopen ====================

func TestE2EMetadataLimitsRewindRebindInspectionSummariesUsageAndColdReopen(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	var turnSeq atomic.Int64
	proto := &advFuncProtocol{
		fn: func(_ context.Context, req solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
			n := turnSeq.Add(1)
			_, last := findLastMessageText(req)
			return textEvents(fmt.Sprintf("turn-%d:%s", n, last), 300, 100), nil
		},
	}

	provider := standardProvider(map[string]any{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096})
	makeProfile := func(instructions string) *solarisagent.ProfileDefinition {
		p, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
			ID:           "main",
			Instructions: instructions,
			Models:       solarisagent.ProfileModelsOptions{Default: "prov/fast"},
			Limits:       solarisagent.ProfileLimits{MaxSessionTokens: u64Ptr(500)},
		})
		if err != nil {
			t.Fatalf("DefineProfile: %v", err)
		}
		return p
	}

	dataDir := filepath.Join(t.TempDir(), "state-e2e")
	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          dataDir,
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{makeProfile("Version 1 instructions")},
		DefaultProfileID: "main",
		Protocol:         proto,
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-meta", nil
		},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "sess-ok"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	// 1. UpdateMetadata: top-level merge-patch, top-level null delete (nested null preserved),
	//    > 16_384 B rejection, and ZERO WatchStream events!
	metaWatch, err := sess.Watch(ctx, solarisagent.WatchOptions{})
	if err != nil {
		t.Fatalf("Watch meta: %v", err)
	}
	// Consume initial snapshot frame before running UpdateMetadata.
	snapEv, err := metaWatch.Next(ctx)
	if err != nil || snapEv["type"] != solarisagent.WatchEventTypeSnapshot {
		t.Fatalf("expected initial snapshot, got %v err=%v", snapEv, err)
	}
	metaWC := startWatchCollector(ctx, metaWatch)

	m1, err := sess.UpdateMetadata(ctx, map[string]any{
		"env":  "prod",
		"drop": "remove-me",
		"nested": map[string]any{
			"keepNull": nil,
			"tag":      "v1",
		},
	})
	if err != nil || m1["env"] != "prod" || m1["drop"] != "remove-me" {
		t.Fatalf("UpdateMetadata 1 = %v err=%v", m1, err)
	}
	m2, err := sess.UpdateMetadata(ctx, map[string]any{"drop": nil})
	if err != nil {
		t.Fatalf("UpdateMetadata delete top-level null: %v", err)
	}
	if _, stillHasDrop := m2["drop"]; stillHasDrop {
		t.Fatalf("top-level null MUST delete key 'drop', got %v", m2)
	}
	if nested, ok := m2["nested"].(map[string]any); !ok {
		t.Fatalf("nested object missing: %v", m2)
	} else if val, exists := nested["keepNull"]; !exists || val != nil {
		t.Fatalf("nested null MUST be preserved verbatim, got %v", nested)
	}

	// Oversized metadata (> 16_384 B) MUST fail with 400 invalid-input.
	if _, err := sess.UpdateMetadata(ctx, map[string]any{"huge": strings.Repeat("x", solarisagent.MaxSessionMetadataBytes+10)}); err == nil {
		t.Fatalf("expected 400 invalid-input for oversized metadata")
	} else if se, ok := solarisagent.AsServiceError(err); !ok || se.Status != 400 || se.Code != "invalid-input" {
		t.Fatalf("unexpected oversized metadata error: %#v", err)
	}

	metaEvents, mWatchErr := metaWC.stop()
	if mWatchErr != nil {
		t.Fatalf("meta WatchStream err: %v", mWatchErr)
	}
	if len(metaEvents) != 0 {
		t.Fatalf("UpdateMetadata MUST emit ZERO WatchStream events, got %d: %v", len(metaEvents), metaEvents)
	}

	// 2. UpdateLimits(`maxSessionTokens: nil`) clears profile quota (500) AND persists across cold reopen!
	if _, err := sess.UpdateLimits(ctx, map[string]any{"maxSessionTokens": nil}); err != nil {
		t.Fatalf("UpdateLimits(maxSessionTokens: nil): %v", err)
	}

	// Run Turn 1 (400 tokens) and Turn 2 (400 tokens -> total 800 > old profile limit 500, must NOT pause!).
	if _, err := sess.Submit(ctx, "main", "ALPHA"); err != nil {
		t.Fatalf("Submit Turn 1: %v", err)
	}
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle Turn 1: %v", err)
	}
	spAfterT1, err := sess.ListSafePoints(solarisagent.SafePointsOptions{})
	if err != nil || len(spAfterT1.Items) < 2 {
		t.Fatalf("ListSafePoints after Turn 1 = %+v err=%v", spAfterT1, err)
	}
	turn1PointID := spAfterT1.Items[len(spAfterT1.Items)-1].PointID

	if _, err := sess.Submit(ctx, "main", "BETA"); err != nil {
		t.Fatalf("Submit Turn 2: %v", err)
	}
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle Turn 2: %v", err)
	}
	if r, err := sess.LastResponse("main"); err != nil || r["output"] != "turn-2:BETA" {
		t.Fatalf("Turn 2 LastResponse = %v err=%v", r, err)
	}

	// 3. Rewind to SafePoint 1 -> creates new branch without Turn 2, preserving original branch!
	rewindRes, err := sess.Rewind(ctx, solarisagent.RewindOptions{PointID: turn1PointID})
	if err != nil {
		t.Fatalf("Rewind to Turn 1 SafePoint: %v", err)
	}
	if rewindRes.PointID != turn1PointID || rewindRes.BranchID == "" {
		t.Fatalf("unexpected RewindResult: %+v", rewindRes)
	}
	branches, err := sess.Branches()
	if err != nil || len(branches) != 2 {
		t.Fatalf("expected 2 branches after Rewind, got %d err=%v", len(branches), err)
	}
	if rAfterRewind, err := sess.LastResponse("main"); err != nil || rAfterRewind["output"] != "turn-1:ALPHA" {
		t.Fatalf("LastResponse after Rewind = %v err=%v", rAfterRewind, err)
	}

	// 4. Lock-free InspectSession (EXACT 11-field view omitting `implementation`) + UsageQuery!
	ins, err := srv.InspectSession(ctx, "sess-ok")
	if err != nil {
		t.Fatalf("InspectSession: %v", err)
	}
	insView, err := ins.View()
	if err != nil {
		t.Fatalf("SessionInspector.View: %v", err)
	}
	insMap := insView.ToMap()
	if len(insMap) != 11 {
		t.Fatalf("InspectorSessionView MUST have exactly 11 fields, got %d: %v", len(insMap), insMap)
	}
	if _, hasImpl := insMap["implementation"]; hasImpl {
		t.Fatalf("InspectorSessionView MUST omit 'implementation'")
	}

	// UsageQuery filtered by conversationId & purpose on BOTH live Session and lock-free SessionInspector.
	liveTurns, err := sess.Turns("main")
	if err != nil || len(liveTurns) != 1 {
		t.Fatalf("expected 1 turn on rewound branch, got %d err=%v", len(liveTurns), err)
	}
	tid1, _ := liveTurns[0]["turnId"].(string)
	uq := solarisagent.UsageQuery{ConversationID: "main", TurnID: tid1, Purpose: "turn"}
	uSess, err := sess.UsageQuery(uq)
	if err != nil {
		t.Fatalf("Session.UsageQuery: %v", err)
	}
	uIns, err := ins.UsageQuery(uq)
	if err != nil {
		t.Fatalf("SessionInspector.UsageQuery: %v", err)
	}
	if uSess.Totals.Attempts != 1 || uIns.Totals.Attempts != 1 ||
		uSess.Totals.Tokens.Total == nil || *uSess.Totals.Tokens.Total != 400 ||
		uIns.Totals.Tokens.Total == nil || *uIns.Totals.Tokens.Total != 400 {
		t.Fatalf("unexpected UsageQuery mismatch: live=%+v ins=%+v", uSess.Totals, uIns.Totals)
	}
	if err := ins.Close(); err != nil {
		t.Fatalf("SessionInspector.Close: %v", err)
	}

	// 5. Fault-tolerant ListSessionSummaries (`ok`, `unsupported_schema`, `corrupt`)!
	// Craft synthetic unsupported_schema (schemaVersion: 99) and corrupt JSONL session directories on disk.
	unsupDir := filepath.Join(dataDir, "sessions", "sess-unsup")
	if err := os.MkdirAll(unsupDir, 0o755); err != nil {
		t.Fatalf("mkdir sess-unsup: %v", err)
	}
	unsupLine := `{"version":1,"seq":1,"changes":[{"id":"session:meta","value":{"sessionId":"sess-unsup","schemaVersion":99,"createdAt":"2026-01-01T00:00:00.000Z"}}]}` + "\n"
	if err := os.WriteFile(filepath.Join(unsupDir, "journal.jsonl"), []byte(unsupLine), 0o644); err != nil {
		t.Fatalf("write sess-unsup journal: %v", err)
	}
	corruptDir := filepath.Join(dataDir, "sessions", "sess-corrupt")
	if err := os.MkdirAll(corruptDir, 0o755); err != nil {
		t.Fatalf("mkdir sess-corrupt: %v", err)
	}
	if err := os.WriteFile(filepath.Join(corruptDir, "journal.jsonl"), []byte("{not-valid-json\n"), 0o644); err != nil {
		t.Fatalf("write sess-corrupt journal: %v", err)
	}

	summaries, err := srv.ListSessionSummaries(ctx)
	if err != nil {
		t.Fatalf("ListSessionSummaries: %v", err)
	}
	statusByID := make(map[string]solarisagent.SessionSummaryStatus, len(summaries))
	for _, sm := range summaries {
		statusByID[sm.SessionID] = sm.Status
	}
	if statusByID["sess-ok"] != solarisagent.SessionSummaryStatusOK ||
		statusByID["sess-unsup"] != solarisagent.SessionSummaryStatusUnsupportedSchema ||
		statusByID["sess-corrupt"] != solarisagent.SessionSummaryStatusCorrupt {
		t.Fatalf("ListSessionSummaries statuses = %v, want ok/unsupported_schema/corrupt", statusByID)
	}

	// Close server & session, then cold reopen against a structurally drifted provider baseUrl
	// -> verify metadata, `maxSessionTokens: null`, branches, AND Rebind!
	if err := sess.Close(ctx); err != nil {
		t.Fatalf("Session.Close: %v", err)
	}
	if err := srv.Close(ctx); err != nil {
		t.Fatalf("AgentServer.Close: %v", err)
	}

	driftedProvider := standardProvider(map[string]any{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096})
	driftedProvider["baseUrl"] = "https://drifted.example.invalid/v2"
	srv2, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          dataDir,
		Providers:        []map[string]any{driftedProvider},
		Profiles:         []*solarisagent.ProfileDefinition{makeProfile("Version 1 instructions")},
		DefaultProfileID: "main",
		Protocol:         proto,
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-meta", nil
		},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer reopen: %v", err)
	}
	defer func() { _ = srv2.Close(context.Background()) }()

	sess2, err := srv2.OpenSession(ctx, "sess-ok", solarisagent.OpenSessionOptions{})
	if err != nil {
		t.Fatalf("OpenSession cold reopen: %v", err)
	}
	defer func() { _ = sess2.Close(context.Background()) }()

	// Verify metadata & `maxSessionTokens: null` survived cold reopen verbatim!
	view2, err := sess2.View()
	if err != nil {
		t.Fatalf("View after cold reopen: %v", err)
	}
	if view2.MaxSessionTokens != nil {
		t.Fatalf("maxSessionTokens: null MUST survive cold reopen, got %d", *view2.MaxSessionTokens)
	}
	if view2.Metadata["env"] != "prod" {
		t.Fatalf("metadata.env lost across cold reopen: %v", view2.Metadata)
	}
	if _, hasDrop := view2.Metadata["drop"]; hasDrop {
		t.Fatalf("deleted metadata key 'drop' reappeared after cold reopen: %v", view2.Metadata)
	}
	if br2, err := sess2.Branches(); err != nil || len(br2) != 2 {
		t.Fatalf("branches after cold reopen = %d err=%v, want 2", len(br2), err)
	}

	// Verify drifted implementation blocks Submit until Rebind, then Rebind restores compatibility and allows Turn 3!
	implBefore, err := sess2.ImplementationInfo()
	if err != nil || implBefore.Compatible {
		t.Fatalf("expected Compatible=false on drifted cold reopen, got %+v err=%v", implBefore, err)
	}
	implAfter, err := sess2.Rebind(ctx, solarisagent.RebindOptions{})
	if err != nil || !implAfter.Compatible {
		t.Fatalf("Rebind expected Compatible=true, got %+v err=%v", implAfter, err)
	}
	// Turn 3 after Rebind consumes another 400 tokens (well past old 500 profile limit) -> MUST complete cleanly (proving maxSessionTokens: null persisted!).
	if _, err := sess2.Submit(ctx, "main", "GAMMA"); err != nil {
		t.Fatalf("Submit Turn 3 after Rebind: %v", err)
	}
	if err := sess2.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle Turn 3 after Rebind: %v", err)
	}
	if r3, err := sess2.LastResponse("main"); err != nil || r3["output"] != "turn-3:GAMMA" {
		t.Fatalf("Turn 3 LastResponse = %v err=%v", r3, err)
	}
}

// ==================== Golden Pillar 1 / Pillar 2 / Pillar 3 Parity ====================

func TestGoldenP1P2P3VerbsConfigureInboxAndEstimateInputTokens(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	holdEntered := make(chan struct{})
	holdRelease := make(chan struct{})
	var modelCalls atomic.Int64

	holdTool, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:        "hold_p1",
		Description: "Holds turn open for Steer/SteerMessage verification",
		Parameters:  map[string]any{"type": "object"},
		Execute: func(tctx context.Context, _ any, _ solarisagent.ToolContext) (any, error) {
			close(holdEntered)
			select {
			case <-holdRelease:
				return map[string]any{"ok": true}, nil
			case <-tctx.Done():
				return nil, tctx.Err()
			}
		},
	})
	if err != nil {
		t.Fatalf("DefineTool: %v", err)
	}

	proto := &advFuncProtocol{
		fn: func(_ context.Context, req solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
			if modelCalls.Add(1) == 1 {
				return toolCallEvents([]solarisagent.ModelToolCall{
					{ID: "hp1", Name: "hold_p1", Arguments: `{}`},
				}, 10, 5), nil
			}
			_, last := findLastMessageText(req)
			return textEvents("saw:"+last, 10, 5), nil
		},
	}

	provider := standardProvider(
		map[string]any{"id": "a", "contextTokens": 32_000, "maxOutputTokens": 4_096, "reasoningEfforts": []any{"low", "high"}},
		map[string]any{"id": "b", "contextTokens": 32_000, "maxOutputTokens": 2_048, "reasoningEfforts": []any{"low", "high"}},
	)
	pNoMax, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "no_max",
		Instructions: "P1/P2 no max",
		Models: solarisagent.ProfileModelsOptions{
			Default:       "prov/a",
			Allowed:       []string{"prov/a", "prov/b"},
			DefaultEffort: "low",
		},
		Tools: []string{"hold_p1"},
	})
	if err != nil {
		t.Fatalf("DefineProfile no_max: %v", err)
	}
	pWithMax, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "with_max",
		Instructions: "P2 with max",
		Models: solarisagent.ProfileModelsOptions{
			Default:         "prov/a",
			Allowed:         []string{"prov/a", "prov/b"},
			MaxOutputTokens: u64Ptr(4_096),
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile with_max: %v", err)
	}

	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(t.TempDir(), "golden-p123"),
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{pWithMax, pNoMax},
		DefaultProfileID: "no_max",
		RegisteredTools:  []*solarisagent.ToolDefinition{holdTool},
		Protocol:         proto,
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-p123", nil
		},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	// Pillar 2: AgentServer.Profiles() returns deep-cloned profiles sorted ascending by ASCII ID.
	profs, err := srv.Profiles()
	if err != nil || len(profs) != 2 || profs[0].ID != "no_max" || profs[1].ID != "with_max" {
		t.Fatalf("Profiles() sorted ascending = %+v err=%v", profs, err)
	}
	if srv.IsClosed() {
		t.Fatalf("expected live server IsClosed() == false")
	}

	// Pillar 1: ConversationHandle 5 verbs (Submit, SteerMessage, Steer, Interrupt, Directive, Cancel) + PostToInbox idempotency!
	s1, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "p1-s1", ProfileID: "no_max"})
	if err != nil {
		t.Fatalf("CreateSession p1-s1: %v", err)
	}
	defer func() { _ = s1.Close(context.Background()) }()

	mainH, err := s1.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main): %v", err)
	}

	if _, err := mainH.Submit(ctx, "start-p1"); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	waitChan(t, ctx, holdEntered, "holdEntered")

	stMsgRes, err := mainH.SteerMessage(ctx, "focus-delta", solarisagent.SteerOptions{RequestID: "steer-msg-1"})
	if err != nil || stMsgRes.Control != solarisagent.DirectiveSteer {
		t.Fatalf("SteerMessage = %+v err=%v", stMsgRes, err)
	}
	stCfgRes, err := mainH.Steer(ctx, solarisagent.SteerOptions{
		RequestID: "steer-cfg-1",
		Behaviors: []solarisagent.DirectiveBehavior{solarisagent.BehaviorEffort(solarisagent.Set("high"))},
	})
	if err != nil || stCfgRes.Control != solarisagent.DirectiveSteer {
		t.Fatalf("Steer = %+v err=%v", stCfgRes, err)
	}
	close(holdRelease)
	if err := mainH.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle after steer: %v", err)
	}
	if snap, err := mainH.Snapshot(); err != nil {
		t.Fatalf("Snapshot: %v", err)
	} else if ab, _ := snap["activeBinding"].(map[string]any); ab["effort"] != "high" {
		t.Fatalf("expected activeBinding.effort='high' after Steer, got %v", ab)
	}
	if r, err := mainH.Response(); err != nil || r["output"] != "saw:focus-delta" {
		t.Fatalf("Response after SteerMessage = %v err=%v", r, err)
	}

	// PostToInbox idempotency via ConversationHandle.
	inbOpts := solarisagent.PostToInboxOptions{
		Source:    "webhook",
		Content:   "deploy-ready",
		RequestID: "inb-req-1",
		Wake:      solarisagent.PostToInboxWakeNever,
	}
	p1, err := mainH.PostToInbox(ctx, inbOpts)
	if err != nil || p1.Delivery != solarisagent.PostToInboxDeliveryQueuedIdle || p1.Replayed || p1.Status != "queued" || p1.Woke || p1.CommitSeq == 0 {
		t.Fatalf("PostToInbox 1 = %+v err=%v", p1, err)
	}
	p2, err := mainH.PostToInbox(ctx, inbOpts)
	if err != nil || !p2.Replayed || p2.MessageID != p1.MessageID {
		t.Fatalf("PostToInbox 2 idempotent replay = %+v err=%v", p2, err)
	}

	// Pillar 2: Host Configure() omit-on-none vs clamped integer rules!
	cfgSet, err := mainH.Configure(ctx, solarisagent.ConfigureConversationPatch{
		MaxOutputTokens: solarisagent.Set[uint64](1_024),
	})
	if err != nil || cfgSet.Applied != "immediate" || cfgSet.MaxOutputTokens == nil || *cfgSet.MaxOutputTokens != 1_024 || cfgSet.Effort != "high" {
		t.Fatalf("Configure set = %+v err=%v", cfgSet, err)
	}
	cfgClear, err := mainH.Configure(ctx, solarisagent.ConfigureConversationPatch{
		Effort:          solarisagent.Clear[string](),
		MaxOutputTokens: solarisagent.Clear[uint64](),
	})
	if err != nil {
		t.Fatalf("Configure clear: %v", err)
	}
	clearMap := cfgClear.ToMap()
	if _, hasEff := clearMap["effort"]; hasEff {
		t.Fatalf("cleared effort MUST be omitted (never null): %v", clearMap)
	}
	if _, hasMax := clearMap["maxOutputTokens"]; hasMax {
		t.Fatalf("cleared maxOutputTokens without profile default MUST be omitted: %v", clearMap)
	}

	// Profile WITH maxOutputTokens=4096 switched to `prov/b` (entry max 2048): Clear MUST return clamped 2048!
	s2, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "p2-s2", ProfileID: "with_max"})
	if err != nil {
		t.Fatalf("CreateSession p2-s2: %v", err)
	}
	defer func() { _ = s2.Close(context.Background()) }()
	m2, err := s2.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main) s2: %v", err)
	}
	if _, err := m2.Configure(ctx, solarisagent.ConfigureConversationPatch{
		Model:           "prov/b",
		MaxOutputTokens: solarisagent.Set[uint64](512),
	}); err != nil {
		t.Fatalf("Configure prov/b 512: %v", err)
	}
	cfgClamped, err := m2.Configure(ctx, solarisagent.ConfigureConversationPatch{
		MaxOutputTokens: solarisagent.Clear[uint64](),
	})
	if err != nil || cfgClamped.MaxOutputTokens == nil || *cfgClamped.MaxOutputTokens != 2_048 {
		t.Fatalf("Configure clear clamped = %+v err=%v, want 2048", cfgClamped, err)
	}

	// Pillar 3: Protocol-aware EstimateInputTokens (`openai-responses` `reasoningSummary` growth)!
	respEntry := map[string]any{"id": "o4-mini", "contextTokens": 128_000, "maxOutputTokens": 4_096}
	respProv := map[string]any{"id": "oai", "type": "openai-responses", "baseUrl": "https://example.invalid/v1", "models": []any{respEntry}}
	hResp, err := solarisagent.ModelBindingHash("oai/o4-mini", respProv, respEntry)
	if err != nil {
		t.Fatalf("ModelBindingHash: %v", err)
	}
	baseReq := solarisagent.ModelRequest{
		Provider:               respProv,
		Entry:                  respEntry,
		Model:                  "o4-mini",
		ActiveModelKey:         "oai/o4-mini",
		ActiveModelBindingHash: hResp,
		MaxOutputTokens:        4_096,
		Messages: []map[string]any{
			{"role": "user", "content": "Solve step by step"},
			{
				"role":             "assistant",
				"content":          "Done",
				"model":            "oai/o4-mini",
				"modelBindingHash": hResp,
				"blocks": []any{
					map[string]any{
						"type":            "reasoning",
						"text":            "short reasoning",
						"reasoningFormat": solarisagent.ReasoningFormatContent,
					},
					map[string]any{"type": "text", "text": "Done"},
				},
			},
			{"role": "user", "content": "Next question"},
		},
	}
	estShort, err := solarisagent.EstimateInputTokens(baseReq)
	if err != nil {
		t.Fatalf("EstimateInputTokens short: %v", err)
	}
	bigSummaryReq := baseReq
	bigSummaryReq.Messages = []map[string]any{
		{"role": "user", "content": "Solve step by step"},
		{
			"role":             "assistant",
			"content":          "Done",
			"model":            "oai/o4-mini",
			"modelBindingHash": hResp,
			"blocks": []any{
				map[string]any{
					"type":             "reasoning",
					"text":             "short reasoning",
					"reasoningFormat":  solarisagent.ReasoningFormatContent,
					"reasoningSummary": strings.Repeat("detailed reasoning summary token growth; ", 60),
				},
				map[string]any{"type": "text", "text": "Done"},
			},
		},
		{"role": "user", "content": "Next question"},
	}
	estLong, err := solarisagent.EstimateInputTokens(bigSummaryReq)
	if err != nil {
		t.Fatalf("EstimateInputTokens long: %v", err)
	}
	if estLong <= estShort+200 {
		t.Fatalf("protocol-aware EstimateInputTokens did not reflect openai-responses reasoningSummary growth: short=%d long=%d", estShort, estLong)
	}
}

// ==================== P1-2: CancelOptions{ReclaimQueuedInputs: false} ====================

func TestP1_2_CancelWithReclaimQueuedInputsFalseExecutesQueuedFollowUp(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	turn1Entered := make(chan struct{})
	var (
		mu              sync.Mutex
		seenUserPrompts []string
		callCount       int
	)
	proto := &advFuncProtocol{
		fn: func(reqCtx context.Context, req solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
			mu.Lock()
			callCount++
			n := callCount
			_, lastContent := findLastMessageText(req)
			seenUserPrompts = append(seenUserPrompts, lastContent)
			mu.Unlock()
			if n == 1 {
				close(turn1Entered)
				<-reqCtx.Done()
				return nil, reqCtx.Err()
			}
			return textEvents("followup-executed-after-cancel", 15, 6), nil
		},
	}

	provider := standardProvider(map[string]any{
		"id":              "m1",
		"contextTokens":   32_000,
		"maxOutputTokens": 2_048,
	})
	prof, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "main",
		Instructions: "Cancel reclaimQueuedInputs=false test.",
		Models:       solarisagent.ProfileModelsOptions{Default: "prov/m1"},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:           filepath.Join(t.TempDir(), "p1-2"),
		Providers:         []map[string]any{provider},
		Profiles:          []*solarisagent.ProfileDefinition{prof},
		DefaultProfileID:  "main",
		Protocol:          proto,
		ResolveCredential: func(context.Context, string) (string, error) { return "sk-test", nil },
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "sess-p1-2"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	conv, err := sess.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main): %v", err)
	}

	// Start Turn 1 and wait until it blocks inside the model stream.
	r1, err := conv.Submit(ctx, "turn-1-to-cancel")
	if err != nil {
		t.Fatalf("Submit turn 1: %v", err)
	}
	waitChan(t, ctx, turn1Entered, "turn 1 model stream")

	// Queue a followUp directive AND a steer directive while Turn 1 is active!
	rFollowUp, err := conv.Submit(ctx, "queued-followup-must-run")
	if err != nil {
		t.Fatalf("Submit followUp: %v", err)
	}
	if !rFollowUp.Queued {
		t.Fatalf("expected followUp to be queued while Turn 1 is active")
	}
	if _, err := conv.Steer(ctx, solarisagent.SteerOptions{
		Behaviors: []solarisagent.DirectiveBehavior{solarisagent.BehaviorMessage("queued-steer-must-be-reclaimed")},
	}); err != nil {
		t.Fatalf("Steer: %v", err)
	}

	// Cancel Turn 1 with ReclaimQueuedInputs = false!
	boolFalse := false
	if _, err := conv.Cancel(ctx, solarisagent.CancelOptions{
		ReclaimQueuedInputs: &boolFalse,
	}); err != nil {
		t.Fatalf("Cancel(reclaimQueuedInputs=false): %v", err)
	}

	if err := conv.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle: %v", err)
	}

	// Inspect turns & messages: Turn 1 MUST be cancelled; queued followUp MUST have run & completed; steer MUST NOT appear!
	turns, err := conv.Turns()
	if err != nil {
		t.Fatalf("Turns: %v", err)
	}
	var turn1Status, turn2Status string
	for _, tm := range turns {
		tid, _ := tm["turnId"].(string)
		st, _ := tm["status"].(string)
		if tid == r1.TurnID {
			turn1Status = st
		} else {
			turn2Status = st
		}
	}
	if turn1Status != "cancelled" {
		t.Fatalf("Turn 1 status = %q, want cancelled (turns=%v)", turn1Status, turns)
	}
	if turn2Status != "completed" {
		t.Fatalf("Queued followUp Turn 2 status = %q, want completed (turns=%v)", turn2Status, turns)
	}

	msgs, err := conv.Messages()
	if err != nil {
		t.Fatalf("Messages: %v", err)
	}
	var sawFollowUpReply, sawReclaimedSteer bool
	for _, m := range msgs {
		content, _ := m["content"].(string)
		if m["role"] == "assistant" && content == "followup-executed-after-cancel" {
			sawFollowUpReply = true
		}
		if strings.Contains(content, "queued-steer-must-be-reclaimed") {
			sawReclaimedSteer = true
		}
	}
	if !sawFollowUpReply {
		t.Fatalf("expected queued followUp reply persisted in messages; msgs=%v", msgs)
	}
	if sawReclaimedSteer {
		t.Fatalf("queued steer MUST be reclaimed on cancel(reclaimQueuedInputs=false), found in msgs=%v", msgs)
	}
}

func TestP1_2b_CascadedCancelWithReclaimQueuedInputsFalsePreservesActiveChildFollowUp(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	parentBlocked := make(chan struct{})
	childBlocked := make(chan struct{})
	var parentOnce, childOnce sync.Once

	proto := &advFuncProtocol{
		fn: func(callCtx context.Context, req solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
			_, last := findLastMessageText(req)
			switch {
			case strings.Contains(last, "parent-active-turn"):
				parentOnce.Do(func() { close(parentBlocked) })
				<-callCtx.Done()
				return nil, callCtx.Err()
			case strings.Contains(last, "child-active-turn"):
				childOnce.Do(func() { close(childBlocked) })
				<-callCtx.Done()
				return nil, callCtx.Err()
			case strings.Contains(last, "child-queued-followup"):
				return textEvents("child-followup-ran-after-cascade-cancel", 10, 5), nil
			case strings.Contains(last, "child-post-cancel-turn"):
				return textEvents("child-post-cancel-ok", 10, 4), nil
			default:
				return textEvents("ok:"+last, 10, 4), nil
			}
		},
	}

	provider := standardProvider(map[string]any{
		"id":              "m1",
		"contextTokens":   32_000,
		"maxOutputTokens": 2_048,
	})
	rootProf, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "main",
		Instructions: "Parent root.",
		Models:       solarisagent.ProfileModelsOptions{Default: "prov/m1"},
	})
	if err != nil {
		t.Fatalf("DefineProfile root: %v", err)
	}
	workerProf, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "worker",
		Instructions: "Persistent worker child.",
		Models:       solarisagent.ProfileModelsOptions{Default: "prov/m1"},
	})
	if err != nil {
		t.Fatalf("DefineProfile worker: %v", err)
	}

	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:           filepath.Join(t.TempDir(), "p1-2b"),
		Providers:         []map[string]any{provider},
		Profiles:          []*solarisagent.ProfileDefinition{rootProf, workerProf},
		DefaultProfileID:  "main",
		Protocol:          proto,
		ResolveCredential: func(context.Context, string) (string, error) { return "sk-test", nil },
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "sess-p1-2b"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	parentConv, err := sess.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main): %v", err)
	}
	childConv, err := sess.Conversations().Create(ctx, solarisagent.CreateConversationOptions{
		ParentID:  "main",
		ProfileID: "worker",
		Retention: string(solarisagent.RetentionPersistent),
	})
	if err != nil {
		t.Fatalf("Conversations().Create child: %v", err)
	}

	// Start active blocking turns on BOTH parent and persistent child.
	if _, err := parentConv.Submit(ctx, "parent-active-turn"); err != nil {
		t.Fatalf("Submit parent: %v", err)
	}
	childTurn1, err := childConv.Submit(ctx, "child-active-turn")
	if err != nil {
		t.Fatalf("Submit child turn 1: %v", err)
	}
	waitChan(t, ctx, parentBlocked, "parent blocked")
	waitChan(t, ctx, childBlocked, "child blocked")

	// Queue BOTH a followUp (MUST survive) and a steer (MUST be reclaimed) on active child!
	childFollowUp, err := childConv.Submit(ctx, "child-queued-followup")
	if err != nil || !childFollowUp.Queued {
		t.Fatalf("Submit child queued followUp: res=%+v err=%v", childFollowUp, err)
	}
	if _, err := childConv.Steer(ctx, solarisagent.SteerOptions{
		Behaviors: []solarisagent.DirectiveBehavior{solarisagent.BehaviorMessage("child-steer-must-be-reclaimed")},
	}); err != nil {
		t.Fatalf("Steer child: %v", err)
	}

	// Cascaded cancel from parent with ReclaimQueuedInputs = false!
	boolTrue := true
	boolFalse := false
	if _, err := parentConv.Cancel(ctx, solarisagent.CancelOptions{
		CascadeChildren:     &boolTrue,
		ReclaimQueuedInputs: &boolFalse,
	}); err != nil {
		t.Fatalf("parent.Cancel(cascade=true, reclaim=false): %v", err)
	}

	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("sess.WhenIdle: %v", err)
	}

	// Verify child's Turn 1 was cancelled AND queued followUp executed & completed!
	childTurns, err := childConv.Turns()
	if err != nil {
		t.Fatalf("child.Turns: %v", err)
	}
	var cTurn1Status, cTurn2Status string
	for _, tm := range childTurns {
		tid, _ := tm["turnId"].(string)
		st, _ := tm["status"].(string)
		if tid == childTurn1.TurnID {
			cTurn1Status = st
		} else {
			cTurn2Status = st
		}
	}
	if cTurn1Status != "cancelled" {
		t.Fatalf("child Turn 1 status = %q, want cancelled (turns=%v)", cTurn1Status, childTurns)
	}
	if cTurn2Status != "completed" {
		t.Fatalf("child queued followUp Turn 2 status = %q, want completed (turns=%v)", cTurn2Status, childTurns)
	}

	childMsgs, err := childConv.Messages()
	if err != nil {
		t.Fatalf("child.Messages: %v", err)
	}
	var sawChildFollowUpReply, sawChildSteer bool
	for _, m := range childMsgs {
		content, _ := m["content"].(string)
		if m["role"] == "assistant" && content == "child-followup-ran-after-cascade-cancel" {
			sawChildFollowUpReply = true
		}
		if strings.Contains(content, "child-steer-must-be-reclaimed") {
			sawChildSteer = true
		}
	}
	if !sawChildFollowUpReply {
		t.Fatalf("expected active child's queued followUp to run after cascaded cancel; msgs=%v", childMsgs)
	}
	if sawChildSteer {
		t.Fatalf("expected active child's queued steer to be reclaimed; msgs=%v", childMsgs)
	}

	// Verify child driver's cancel signal was cleanly reset by submitting another turn afterwards!
	if _, err := childConv.Submit(ctx, "child-post-cancel-turn"); err != nil {
		t.Fatalf("Submit post-cancel turn on child: %v", err)
	}
	if err := childConv.WhenIdle(ctx); err != nil {
		t.Fatalf("child.WhenIdle after post-cancel turn: %v", err)
	}
	childMsgsAfter, err := childConv.Messages()
	if err != nil {
		t.Fatalf("child.Messages after: %v", err)
	}
	var sawPostCancel bool
	for _, m := range childMsgsAfter {
		if m["role"] == "assistant" && m["content"] == "child-post-cancel-ok" {
			sawPostCancel = true
		}
	}
	if !sawPostCancel {
		t.Fatalf("child failed to complete turn after cascaded cancel (cancel signal not reset?); msgs=%v", childMsgsAfter)
	}
}

// ==================== P1-4: execLease Held Until Hung Timed-Out Execute Returns ====================

func TestP1_4_UpdateSurfaceRetiredWaitsUntilHungTimedOutExecuteReturns(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	toolStarted := make(chan struct{})
	releaseHungTool := make(chan struct{})
	defer func() {
		select {
		case <-releaseHungTool:
		default:
			close(releaseHungTool)
		}
	}()

	boolTrue := true
	stubbornV1, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:        "stubborn_tool",
		Description: "Ignores ctx cancellation briefly while timing out",
		Parameters:  map[string]any{"type": "object"},
		Idempotent:  &boolTrue,
		Execute: func(_ context.Context, _ any, _ solarisagent.ToolContext) (any, error) {
			close(toolStarted)
			// Intentionally ignore ctx.Done() until test releases us!
			<-releaseHungTool
			return map[string]any{"late": true}, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool v1: %v", err)
	}
	stubbornV2, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:        "stubborn_tool",
		Description: "Replacement v2 implementation",
		Parameters:  map[string]any{"type": "object"},
		Idempotent:  &boolTrue,
		Execute: func(_ context.Context, _ any, _ solarisagent.ToolContext) (any, error) {
			return map[string]any{"v": 2}, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool v2: %v", err)
	}

	var step atomic.Int32
	proto := &advFuncProtocol{
		fn: func(_ context.Context, _ solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
			if step.Add(1) == 1 {
				return toolCallEvents([]solarisagent.ModelToolCall{
					{ID: "tc_stubborn", Name: "stubborn_tool", Arguments: `{}`},
				}, 15, 8), nil
			}
			return textEvents("after-timeout", 15, 6), nil
		},
	}

	timeoutMS := uint64(60)
	provider := standardProvider(map[string]any{
		"id":              "m1",
		"contextTokens":   32_000,
		"maxOutputTokens": 2_048,
	})
	prof, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "main",
		Instructions: "P1-4 execLease test.",
		Models:       solarisagent.ProfileModelsOptions{Default: "prov/m1"},
		Tools:        []string{"stubborn_tool"},
		Limits:       solarisagent.ProfileLimits{ToolExecutionTimeoutMS: &timeoutMS},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:           filepath.Join(t.TempDir(), "p1-4"),
		Providers:         []map[string]any{provider},
		Profiles:          []*solarisagent.ProfileDefinition{prof},
		DefaultProfileID:  "main",
		RegisteredTools:   []*solarisagent.ToolDefinition{stubbornV1},
		Protocol:          proto,
		ResolveCredential: func(context.Context, string) (string, error) { return "sk-test", nil },
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "sess-p1-4"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	conv, err := sess.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation: %v", err)
	}
	if _, err := conv.Submit(ctx, "call stubborn tool"); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	waitChan(t, ctx, toolStarted, "stubborn_tool started")

	// Wait for turn to finish (tool timed out with tool-timeout while stubbornV1 goroutine is STILL hung!).
	if err := conv.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle: %v", err)
	}

	// Replace stubborn_tool via UpdateSurface while hung Execute goroutine is STILL running!
	updRes, err := srv.UpdateSurface(ctx, solarisagent.UpdateSurfacePatch{
		RegisteredTools:    []*solarisagent.ToolDefinition{stubbornV2},
		HasRegisteredTools: true,
	})
	if err != nil {
		t.Fatalf("UpdateSurface: %v", err)
	}

	// Retired MUST NOT resolve while stubbornV1's goroutine has not yet returned!
	select {
	case <-updRes.Retired:
		t.Fatalf("UpdateSurfaceResult.Retired resolved prematurely while hung Execute goroutine is still running!")
	case <-time.After(100 * time.Millisecond):
	}

	// Now release the hung goroutine -> Retired MUST resolve promptly!
	close(releaseHungTool)
	waitChan(t, ctx, updRes.Retired, "UpdateSurfaceResult.Retired after hung Execute returns")
}

// ==================== P1-5: Typed `[]map[string]any` Provider Mutation Isolation Under -race ====================

func TestP1_5_ProviderTypedModelsSliceMutationIsolationUnderRace(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// Pass typed `[]map[string]any` directly for "models" (common Go caller idiom!).
	callerModels := []map[string]any{
		{
			"id":               "m1",
			"contextTokens":    32_000,
			"maxOutputTokens":  2_048,
			"reasoningEfforts": []string{"low", "high"},
		},
	}
	callerProvider := map[string]any{
		"id":      "prov",
		"type":    "chat-completions",
		"baseUrl": "https://example.invalid/v1",
		"auth": map[string]any{
			"scheme":        "bearer",
			"credentialRef": "TEST_KEY",
		},
		"models": callerModels,
	}

	prof, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "main",
		Instructions: "P1-5 mutation isolation.",
		Models:       solarisagent.ProfileModelsOptions{Default: "prov/m1"},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(t.TempDir(), "p1-5"),
		Providers:        []map[string]any{callerProvider},
		Profiles:         []*solarisagent.ProfileDefinition{prof},
		DefaultProfileID: "main",
		Protocol: &advFuncProtocol{
			fn: func(_ context.Context, _ solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
				return textEvents("ok", 10, 4), nil
			},
		},
		ResolveCredential: func(context.Context, string) (string, error) { return "sk-test", nil },
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	// Concurrently mutate caller's input AND srv.Providers() output while reading srv.Providers()!
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := range 50 {
			callerModels[0]["id"] = fmt.Sprintf("caller-corrupted-%d", i)
			callerModels[0]["maxOutputTokens"] = i
			callerModels[0]["reasoningEfforts"].([]string)[0] = "corrupted"
		}
	}()
	go func() {
		defer wg.Done()
		for i := range 50 {
			provs, pErr := srv.Providers()
			if pErr != nil || len(provs) == 0 {
				continue
			}
			switch ms := provs[0]["models"].(type) {
			case []map[string]any:
				ms[0]["id"] = fmt.Sprintf("out-corrupted-%d", i)
			case []any:
				if m, ok := ms[0].(map[string]any); ok {
					m["id"] = fmt.Sprintf("out-corrupted-%d", i)
				}
			}
		}
	}()
	go func() {
		defer wg.Done()
		for range 50 {
			provs, pErr := srv.Providers()
			if pErr != nil {
				t.Errorf("Providers(): %v", pErr)
				return
			}
			var gotID any
			switch ms := provs[0]["models"].(type) {
			case []map[string]any:
				gotID = ms[0]["id"]
			case []any:
				gotID = ms[0].(map[string]any)["id"]
			}
			if gotID != "m1" {
				t.Errorf("live HostSurfaceSnapshot mutated! model id = %v, want m1", gotID)
				return
			}
		}
	}()
	wg.Wait()

	// Also verify UpdateSurface with typed []map[string]any isolates caller mutations!
	updModels := []map[string]any{
		{"id": "m1", "contextTokens": 64_000, "maxOutputTokens": 4_096},
	}
	updProv := map[string]any{
		"id":      "prov",
		"type":    "chat-completions",
		"baseUrl": "https://example.invalid/v1",
		"auth":    map[string]any{"scheme": "bearer", "credentialRef": "TEST_KEY"},
		"models":  updModels,
	}
	if _, err := srv.UpdateSurface(ctx, solarisagent.UpdateSurfacePatch{
		Providers:    []map[string]any{updProv},
		HasProviders: true,
	}); err != nil {
		t.Fatalf("UpdateSurface: %v", err)
	}
	updModels[0]["id"] = "MUTATED-AFTER-UPDATE"

	provs, err := srv.Providers()
	if err != nil {
		t.Fatalf("Providers after update: %v", err)
	}
	var gotID any
	switch ms := provs[0]["models"].(type) {
	case []map[string]any:
		gotID = ms[0]["id"]
	case []any:
		gotID = ms[0].(map[string]any)["id"]
	}
	if gotID != "m1" {
		t.Fatalf("UpdateSurface failed to clone typed []map[string]any: got %v, want m1", gotID)
	}
}

// ==================== P2-1: Typed-Nil / Zero-Value *DefaultProtocol ====================

func TestP2_1_CreateAgentServerHandlesTypedNilAndZeroDefaultProtocol(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// Minimal chat-completions SSE server so we verify the fallback default protocol actually works end-to-end!
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, "data: {\"id\":\"cmpl-1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"default-proto-ok\"},\"finish_reason\":null}]}\n\n")
		_, _ = io.WriteString(w, "data: {\"id\":\"cmpl-1\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":4}}\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}))
	defer ts.Close()

	provider := map[string]any{
		"id":      "prov",
		"type":    "chat-completions",
		"baseUrl": ts.URL + "/v1",
		"auth":    map[string]any{"scheme": "bearer", "credentialRef": "TEST_KEY"},
		"models": []any{
			map[string]any{"id": "m1", "contextTokens": 32_000, "maxOutputTokens": 2_048},
		},
	}
	prof, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "main",
		Instructions: "P2-1 default protocol fallback.",
		Models:       solarisagent.ProfileModelsOptions{Default: "prov/m1"},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	cases := []struct {
		name  string
		proto solarisagent.Protocol
	}{
		{name: "TypedNilDefaultProtocol", proto: (*solarisagent.DefaultProtocol)(nil)},
		{name: "ZeroValueDefaultProtocol", proto: &solarisagent.DefaultProtocol{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
				DataDir:           filepath.Join(t.TempDir(), tc.name),
				Providers:         []map[string]any{provider},
				Profiles:          []*solarisagent.ProfileDefinition{prof},
				DefaultProfileID:  "main",
				Protocol:          tc.proto,
				ResolveCredential: func(context.Context, string) (string, error) { return "sk-test", nil },
			})
			if err != nil {
				t.Fatalf("CreateAgentServer(%s): %v", tc.name, err)
			}
			defer func() { _ = srv.Close(context.Background()) }()

			sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-" + tc.name})
			if err != nil {
				t.Fatalf("CreateSession: %v", err)
			}
			defer func() { _ = sess.Close(context.Background()) }()

			conv, err := sess.Conversation("main")
			if err != nil {
				t.Fatalf("Conversation: %v", err)
			}
			if _, err := conv.Submit(ctx, "ping default protocol"); err != nil {
				t.Fatalf("Submit: %v", err)
			}
			if err := conv.WhenIdle(ctx); err != nil {
				t.Fatalf("WhenIdle: %v", err)
			}
			msgs, err := conv.Messages()
			if err != nil {
				t.Fatalf("Messages: %v", err)
			}
			var sawReply bool
			for _, m := range msgs {
				if m["role"] == "assistant" && m["content"] == "default-proto-ok" {
					sawReply = true
				}
			}
			if !sawReply {
				t.Fatalf("%s: expected real SSE reply via fallback default protocol, got msgs=%v", tc.name, msgs)
			}
		})
	}
}

// ==================== v1.0.0 Review Parity Regressions (Items #1, #9, #10) ====================

func asU64(t *testing.T, v any) uint64 {
	t.Helper()
	switch n := v.(type) {
	case uint64:
		return n
	case int64:
		if n < 0 {
			t.Fatalf("unexpected negative int64 %d", n)
		}
		return uint64(n)
	case int:
		if n < 0 {
			t.Fatalf("unexpected negative int %d", n)
		}
		return uint64(n)
	case float64:
		if n < 0 {
			t.Fatalf("unexpected negative float64 %v", n)
		}
		return uint64(n)
	case json.Number:
		u, err := n.Int64()
		if err != nil || u < 0 {
			t.Fatalf("unexpected json.Number %q: %v", n, err)
		}
		return uint64(u)
	default:
		t.Fatalf("unexpected numeric type %T (%v)", v, v)
		return 0
	}
}

func TestV1_0_0ReviewItem1_CancelReplayPreservesCommitSeqAndProtectsActiveTurn(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	streamStarted := make(chan struct{})
	streamRelease := make(chan struct{})
	var streamCancelled atomic.Bool

	proto := &advFuncProtocol{
		fn: func(sctx context.Context, _ solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
			close(streamStarted)
			select {
			case <-streamRelease:
				return textEvents("active-turn-survived", 12, 6), nil
			case <-sctx.Done():
				streamCancelled.Store(true)
				return nil, sctx.Err()
			}
		},
	}

	provider := standardProvider(map[string]any{
		"id":              "m1",
		"contextTokens":   64_000,
		"maxOutputTokens": 4_096,
	})
	prof, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "main",
		Instructions: "Cancel replay parity test.",
		Models:       solarisagent.ProfileModelsOptions{Default: "prov/m1"},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	dataDir := filepath.Join(t.TempDir(), "item1-cancel-replay")
	buildSrv := func(p solarisagent.Protocol) *solarisagent.AgentServer {
		srv, sErr := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:           dataDir,
			Providers:         []map[string]any{provider},
			Profiles:          []*solarisagent.ProfileDefinition{prof},
			DefaultProfileID:  "main",
			Protocol:          p,
			ResolveCredential: func(context.Context, string) (string, error) { return "sk-item1", nil },
		})
		if sErr != nil {
			t.Fatalf("CreateAgentServer: %v", sErr)
		}
		return srv
	}

	srv := buildSrv(proto)
	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-cancel-replay"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	conv, err := sess.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main): %v", err)
	}

	// 1. Cancel on idle conversation with fixed requestId -> record exact CommitSeq (> 0).
	firstRes, err := conv.Cancel(ctx, solarisagent.CancelOptions{RequestID: "cancel-req-1"})
	if err != nil {
		t.Fatalf("first Cancel: %v", err)
	}
	if firstRes.Replayed {
		t.Fatalf("first Cancel must not be Replayed")
	}
	if firstRes.CommitSeq == 0 {
		t.Fatalf("first Cancel CommitSeq = 0, want > 0")
	}

	// 2. Start a brand-new active turn blocking inside the model stream.
	if _, err := conv.Submit(ctx, "do important work"); err != nil {
		t.Fatalf("Submit active turn: %v", err)
	}
	waitChan(t, ctx, streamStarted, "model stream started")

	// 3. Replay identical Cancel(RequestID: "cancel-req-1") while active turn is in-flight:
	//    MUST return Replayed == true AND identical CommitSeq, without cancelling the active turn!
	replayRes, err := conv.Cancel(ctx, solarisagent.CancelOptions{RequestID: "cancel-req-1"})
	if err != nil {
		t.Fatalf("replay Cancel: %v", err)
	}
	if !replayRes.Replayed {
		t.Fatalf("replay Cancel Replayed = false, want true")
	}
	if replayRes.CommitSeq != firstRes.CommitSeq {
		t.Fatalf("replay Cancel CommitSeq = %d, want %d", replayRes.CommitSeq, firstRes.CommitSeq)
	}
	if streamCancelled.Load() {
		t.Fatalf("replayed Cancel must NOT cancel the later active turn")
	}

	// 4. Replay same requestId with DIFFERENT options -> MUST fail with 409 request-id-conflict!
	boolFalse := false
	_, conflictErr := conv.Cancel(ctx, solarisagent.CancelOptions{
		RequestID:           "cancel-req-1",
		ReclaimQueuedInputs: &boolFalse,
	})
	se, ok := solarisagent.AsServiceError(conflictErr)
	if !ok || se.Status != 409 || se.Code != "request-id-conflict" {
		t.Fatalf("conflicting replay Cancel err = %v, want 409 request-id-conflict", conflictErr)
	}

	// 5. Release the blocked active turn -> MUST complete cleanly with real assistant output!
	close(streamRelease)
	if err := conv.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle active turn: %v", err)
	}
	if streamCancelled.Load() {
		t.Fatalf("active turn stream was cancelled unexpectedly")
	}
	resp, err := conv.Response()
	if err != nil || resp["output"] != "active-turn-survived" {
		t.Fatalf("active turn Response = %v err=%v, want active-turn-survived", resp, err)
	}

	// 6. Cold reopen MUST preserve persisted commitSeq on replay!
	if err := sess.Close(ctx); err != nil {
		t.Fatalf("sess.Close: %v", err)
	}
	if err := srv.Close(ctx); err != nil {
		t.Fatalf("srv.Close: %v", err)
	}

	srv2 := buildSrv(&advFuncProtocol{
		fn: func(_ context.Context, _ solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
			return nil, errors.New("unexpected model call after cold reopen")
		},
	})
	defer func() { _ = srv2.Close(context.Background()) }()

	sess2, err := srv2.OpenSession(ctx, "s-cancel-replay", solarisagent.OpenSessionOptions{})
	if err != nil {
		t.Fatalf("OpenSession cold: %v", err)
	}
	defer func() { _ = sess2.Close(context.Background()) }()

	conv2, err := sess2.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main) cold: %v", err)
	}
	coldReplay, err := conv2.Cancel(ctx, solarisagent.CancelOptions{RequestID: "cancel-req-1"})
	if err != nil {
		t.Fatalf("cold replay Cancel: %v", err)
	}
	if !coldReplay.Replayed || coldReplay.CommitSeq != firstRes.CommitSeq {
		t.Fatalf("cold replay Cancel = %+v, want Replayed=true CommitSeq=%d", coldReplay, firstRes.CommitSeq)
	}
}

func TestV1_0_0ReviewItem9_ReparentRejectsSubtreeWithClosedDescendant(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	provider := standardProvider(map[string]any{
		"id":              "m1",
		"contextTokens":   64_000,
		"maxOutputTokens": 4_096,
	})
	prof, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "worker",
		Instructions: "Reparent closed-descendant validation test.",
		Models:       solarisagent.ProfileModelsOptions{Default: "prov/m1"},
		Delegation: &solarisagent.DelegationOptions{
			MaxDepth:        5,
			MaxOpenChildren: 16,
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(t.TempDir(), "item9-reparent-closed"),
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{prof},
		DefaultProfileID: "worker",
		Protocol: &advFuncProtocol{fn: func(context.Context, solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
			return textEvents("ok", 5, 2), nil
		}},
		ResolveCredential: func(context.Context, string) (string, error) { return "sk-item9", nil },
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-item9"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	reg := sess.Conversations()
	pH, err := reg.Create(ctx, solarisagent.CreateConversationOptions{ConversationID: "P", ParentID: "main", ProfileID: "worker"})
	if err != nil {
		t.Fatalf("Create P: %v", err)
	}
	p2H, err := reg.Create(ctx, solarisagent.CreateConversationOptions{ConversationID: "P2", ParentID: "main", ProfileID: "worker"})
	if err != nil {
		t.Fatalf("Create P2: %v", err)
	}
	cH, err := reg.Create(ctx, solarisagent.CreateConversationOptions{ConversationID: "C", ParentID: pH.ID(), ProfileID: "worker"})
	if err != nil {
		t.Fatalf("Create C: %v", err)
	}

	// Terminate leaf descendant C while P and P2 remain open.
	if _, err := reg.Terminate(ctx, cH.ID()); err != nil {
		t.Fatalf("Terminate C: %v", err)
	}

	// Reparent P -> P2 MUST fail with 409 invalid-reparent (subtree-contains-closed).
	_, repErr := reg.Reparent(ctx, pH.ID(), p2H.ID())
	se, ok := solarisagent.AsServiceError(repErr)
	if !ok || se.Status != 409 || se.Code != "invalid-reparent" {
		t.Fatalf("Reparent(P, P2) err = %v, want 409 invalid-reparent", repErr)
	}
	if se.Details["reason"] != "subtree-contains-closed" || se.Details["closedDescendantId"] != "C" {
		t.Fatalf("Reparent(P, P2) details = %v, want reason=subtree-contains-closed closedDescendantId=C", se.Details)
	}

	// Same-parent Reparent(P, main) MUST ALSO reject closed descendant!
	_, sameErr := reg.Reparent(ctx, pH.ID(), "main")
	seSame, ok := solarisagent.AsServiceError(sameErr)
	if !ok || seSame.Status != 409 || seSame.Code != "invalid-reparent" {
		t.Fatalf("Reparent(P, main) err = %v, want 409 invalid-reparent", sameErr)
	}

	// Tree state MUST be completely untouched: P.parentId == "main", P.depth == 1, C.depth == 2.
	pSnap, err := pH.Snapshot()
	if err != nil {
		t.Fatalf("P.Snapshot: %v", err)
	}
	if pSnap["parentId"] != "main" || asU64(t, pSnap["depth"]) != 1 {
		t.Fatalf("P mutated after rejected reparent: parentId=%v depth=%v", pSnap["parentId"], pSnap["depth"])
	}
	cSnap, err := cH.Snapshot()
	if err != nil {
		t.Fatalf("C.Snapshot: %v", err)
	}
	if cSnap["parentId"] != "P" || asU64(t, cSnap["depth"]) != 2 || cSnap["lifecycle"] != "closed" {
		t.Fatalf("C mutated after rejected reparent: parentId=%v depth=%v lifecycle=%v", cSnap["parentId"], cSnap["depth"], cSnap["lifecycle"])
	}
}

func TestV1_0_0ReviewItem10_WideSubtreeChunkedReparentAndBatch1CrashRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	provider := standardProvider(map[string]any{
		"id":              "m1",
		"contextTokens":   64_000,
		"maxOutputTokens": 4_096,
	})
	prof, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "worker",
		Instructions: "Wide subtree chunked reparent test.",
		Models:       solarisagent.ProfileModelsOptions{Default: "prov/m1"},
		Delegation: &solarisagent.DelegationOptions{
			MaxDepth:        5,
			MaxOpenChildren: 100,
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	proto := &advFuncProtocol{
		fn: func(_ context.Context, _ solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
			return textEvents("ready", 10, 4), nil
		},
	}

	makeServer := func(t *testing.T, dataDir string) *solarisagent.AgentServer {
		t.Helper()
		srv, sErr := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:           dataDir,
			Providers:         []map[string]any{provider},
			Profiles:          []*solarisagent.ProfileDefinition{prof},
			DefaultProfileID:  "worker",
			Protocol:          proto,
			ResolveCredential: func(context.Context, string) (string, error) { return "sk-item10", nil },
		})
		if sErr != nil {
			t.Fatalf("CreateAgentServer: %v", sErr)
		}
		return srv
	}

	const childCount = 75
	const maxRowBytes = 524_288
	blob15K := strings.Repeat("x", 15*1024)

	t.Run("NormalSmallReparentWritesZeroSubtreeReparentBarrier", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "small-reparent")
		srv := makeServer(t, dataDir)
		defer func() { _ = srv.Close(context.Background()) }()

		sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-small"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		reg := sess.Conversations()
		if _, err := reg.Create(ctx, solarisagent.CreateConversationOptions{ConversationID: "P", ParentID: "main", ProfileID: "worker"}); err != nil {
			t.Fatalf("Create P: %v", err)
		}
		if _, err := reg.Create(ctx, solarisagent.CreateConversationOptions{ConversationID: "P2", ParentID: "main", ProfileID: "worker"}); err != nil {
			t.Fatalf("Create P2: %v", err)
		}
		if _, err := reg.Create(ctx, solarisagent.CreateConversationOptions{ConversationID: "C1", ParentID: "P", ProfileID: "worker"}); err != nil {
			t.Fatalf("Create C1: %v", err)
		}

		if _, err := reg.Reparent(ctx, "P", "P2"); err != nil {
			t.Fatalf("Reparent small: %v", err)
		}
		journalRaw, err := os.ReadFile(filepath.Join(dataDir, "sessions", "s-small", "journal.jsonl"))
		if err != nil {
			t.Fatalf("ReadFile journal.jsonl: %v", err)
		}
		if strings.Contains(string(journalRaw), "subtree-reparent:") {
			t.Fatalf("normal <=512KiB reparent MUST NOT write subtree-reparent:* barrier")
		}
	})

	t.Run("WideOpenSubtree75x15KiBChunkedReparentAndFork", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "wide-reparent")
		srv := makeServer(t, dataDir)

		sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-wide"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		reg := sess.Conversations()
		if _, err := reg.Create(ctx, solarisagent.CreateConversationOptions{ConversationID: "P", ParentID: "main", ProfileID: "worker"}); err != nil {
			t.Fatalf("Create P: %v", err)
		}
		if _, err := reg.Create(ctx, solarisagent.CreateConversationOptions{ConversationID: "P2", ParentID: "main", ProfileID: "worker"}); err != nil {
			t.Fatalf("Create P2: %v", err)
		}
		for i := range childCount {
			cid := fmt.Sprintf("c%02d", i)
			if _, err := reg.Create(ctx, solarisagent.CreateConversationOptions{
				ConversationID: cid,
				ParentID:       "P",
				ProfileID:      "worker",
				Metadata:       map[string]any{"payload": blob15K, "idx": i},
			}); err != nil {
				t.Fatalf("Create %s: %v", cid, err)
			}
		}

		// Wide reparent (> 1.125 MiB) MUST succeed via <= 512 KiB chunks with zero 413 record-too-large!
		updP, err := reg.Reparent(ctx, "P", "P2")
		if err != nil {
			t.Fatalf("wide Reparent(P, P2) failed: %v", err)
		}
		if updP["parentId"] != "P2" || asU64(t, updP["depth"]) != 2 || asU64(t, updP["remainingDepth"]) != 3 {
			t.Fatalf("reparented P = parentId:%v depth:%v rem:%v, want P2/2/3", updP["parentId"], updP["depth"], updP["remainingDepth"])
		}

		// Verify all 75 children updated cleanly in-process.
		for i := range childCount {
			cid := fmt.Sprintf("c%02d", i)
			ch, gErr := reg.Get(cid)
			if gErr != nil {
				t.Fatalf("Get(%s): %v", cid, gErr)
			}
			snap, sErr := ch.Snapshot()
			if sErr != nil {
				t.Fatalf("Snapshot(%s): %v", cid, sErr)
			}
			if asU64(t, snap["depth"]) != 3 || asU64(t, snap["remainingDepth"]) != 2 {
				t.Fatalf("child %s = depth:%v rem:%v, want 3/2", cid, snap["depth"], snap["remainingDepth"])
			}
		}

		// Verify every JSONL row <= 512 KiB AND subtree-reparent barrier was written and tombstoned.
		journalPath := filepath.Join(dataDir, "sessions", "s-wide", "journal.jsonl")
		rawBytes, err := os.ReadFile(journalPath)
		if err != nil {
			t.Fatalf("ReadFile journal: %v", err)
		}
		sawOpenBarrier := false
		sawTombstone := false
		for idx, line := range strings.Split(strings.TrimSpace(string(rawBytes)), "\n") {
			if len(line) > maxRowBytes {
				t.Fatalf("journal line %d exceeded 512 KiB: %d bytes", idx+1, len(line))
			}
			if strings.Contains(line, `"id":"subtree-reparent:P"`) {
				if strings.Contains(line, `"status":"reparenting"`) {
					sawOpenBarrier = true
				}
				if strings.Contains(line, `"value":null`) {
					sawTombstone = true
				}
			}
		}
		if !sawOpenBarrier || !sawTombstone {
			t.Fatalf("expected chunked reparent barrier open+tombstone in journal, sawOpen=%v sawTomb=%v", sawOpenBarrier, sawTombstone)
		}

		// Verify IsPointReady == true (head ForkSession succeeds cleanly & fork is also point-ready!).
		forked, err := srv.ForkSession(ctx, "s-wide", solarisagent.ForkSessionOptions{NewSessionID: "s-wide-fork"})
		if err != nil {
			t.Fatalf("ForkSession head after wide reparent (verifies IsPointReady): %v", err)
		}
		fc, err := forked.Conversations().Get("c74")
		if err != nil {
			t.Fatalf("forked Get(c74): %v", err)
		}
		if fSnap, err := fc.Snapshot(); err != nil || asU64(t, fSnap["depth"]) != 3 || asU64(t, fSnap["remainingDepth"]) != 2 {
			t.Fatalf("forked c74 snapshot = %v err=%v, want depth=3 rem=2", fSnap, err)
		}
		if err := forked.Close(ctx); err != nil {
			t.Fatalf("forked.Close: %v", err)
		}
		// Deleting forked session also requires IsPointReady() == true (proving fork didn't leak active barrier)!
		if err := srv.DeleteSession(ctx, "s-wide-fork"); err != nil {
			t.Fatalf("DeleteSession(s-wide-fork) failed (must be point-ready): %v", err)
		}

		if err := sess.Close(ctx); err != nil {
			t.Fatalf("sess.Close: %v", err)
		}
		if err := srv.Close(ctx); err != nil {
			t.Fatalf("srv.Close: %v", err)
		}

		// Cold reopen MUST preserve all 75 children's converged depth/remainingDepth and point readiness!
		srv2 := makeServer(t, dataDir)
		defer func() { _ = srv2.Close(context.Background()) }()
		sess2, err := srv2.OpenSession(ctx, "s-wide", solarisagent.OpenSessionOptions{})
		if err != nil {
			t.Fatalf("cold OpenSession: %v", err)
		}
		defer func() { _ = sess2.Close(context.Background()) }()
		for i := range childCount {
			cid := fmt.Sprintf("c%02d", i)
			ch, gErr := sess2.Conversations().Get(cid)
			if gErr != nil {
				t.Fatalf("cold Get(%s): %v", cid, gErr)
			}
			if snap, sErr := ch.Snapshot(); sErr != nil || asU64(t, snap["depth"]) != 3 || asU64(t, snap["remainingDepth"]) != 2 {
				t.Fatalf("cold child %s = depth:%v rem:%v err=%v, want 3/2", cid, snap["depth"], snap["remainingDepth"], sErr)
			}
		}
	})

	t.Run("SimulatedBatch1CrashBlocksRewindUntilRecoverConvergesIdentically", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "batch1-crash")
		srv := makeServer(t, dataDir)

		sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-crash"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		mainConv, err := sess.Conversation("main")
		if err != nil {
			t.Fatalf("Conversation(main): %v", err)
		}
		if _, err := mainConv.Submit(ctx, "establish safe point"); err != nil {
			t.Fatalf("Submit: %v", err)
		}
		if err := mainConv.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle: %v", err)
		}
		sps, err := sess.SafePoints("")
		if err != nil || len(sps) == 0 {
			t.Fatalf("SafePoints = %v err=%v, want >= 1", sps, err)
		}
		safePointID := sps[len(sps)-1].PointID

		reg := sess.Conversations()
		if _, err := reg.Create(ctx, solarisagent.CreateConversationOptions{ConversationID: "P", ParentID: "main", ProfileID: "worker"}); err != nil {
			t.Fatalf("Create P: %v", err)
		}
		if _, err := reg.Create(ctx, solarisagent.CreateConversationOptions{ConversationID: "P2", ParentID: "main", ProfileID: "worker"}); err != nil {
			t.Fatalf("Create P2: %v", err)
		}
		for i := range childCount {
			cid := fmt.Sprintf("c%02d", i)
			if _, err := reg.Create(ctx, solarisagent.CreateConversationOptions{
				ConversationID: cid,
				ParentID:       "P",
				ProfileID:      "worker",
				Metadata:       map[string]any{"payload": blob15K, "idx": i},
			}); err != nil {
				t.Fatalf("Create %s: %v", cid, err)
			}
		}

		// Execute real chunked Reparent, then close and truncate journal right after Batch 1!
		if _, err := reg.Reparent(ctx, "P", "P2"); err != nil {
			t.Fatalf("Reparent: %v", err)
		}
		if err := sess.Close(ctx); err != nil {
			t.Fatalf("sess.Close: %v", err)
		}
		if err := srv.Close(ctx); err != nil {
			t.Fatalf("srv.Close: %v", err)
		}

		sessionDir := filepath.Join(dataDir, "sessions", "s-crash")
		journalPath := filepath.Join(sessionDir, "journal.jsonl")
		rawBytes, err := os.ReadFile(journalPath)
		if err != nil {
			t.Fatalf("ReadFile journal: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(string(rawBytes)), "\n")
		batch1Idx := -1
		for i, line := range lines {
			if strings.Contains(line, `"id":"subtree-reparent:P"`) && strings.Contains(line, `"status":"reparenting"`) {
				batch1Idx = i
				break
			}
		}
		if batch1Idx < 0 || batch1Idx >= len(lines)-1 {
			t.Fatalf("expected Batch-1 subtree-reparent:P line before final batch, found idx=%d total=%d", batch1Idx, len(lines))
		}
		truncated := strings.Join(lines[:batch1Idx+1], "\n") + "\n"
		if err := os.WriteFile(journalPath, []byte(truncated), 0o600); err != nil {
			t.Fatalf("WriteFile truncated journal: %v", err)
		}
		_ = os.RemoveAll(filepath.Join(sessionDir, "index"))

		// Cold reopen into the post-Batch-1 crashed state!
		srv2 := makeServer(t, dataDir)
		defer func() { _ = srv2.Close(context.Background()) }()
		sess2, err := srv2.OpenSession(ctx, "s-crash", solarisagent.OpenSessionOptions{})
		if err != nil {
			t.Fatalf("OpenSession post-crash: %v", err)
		}
		defer func() { _ = sess2.Close(context.Background()) }()

		// Verify pre-Recover state: P is updated (depth 2 under P2), children still stale (depth 2).
		pSnap, err := func() (map[string]any, error) {
			h, hErr := sess2.Conversations().Get("P")
			if hErr != nil {
				return nil, hErr
			}
			return h.Snapshot()
		}()
		if err != nil || pSnap["parentId"] != "P2" || asU64(t, pSnap["depth"]) != 2 {
			t.Fatalf("post-crash P = %v err=%v, want parentId=P2 depth=2", pSnap, err)
		}
		c0H, err := sess2.Conversations().Get("c00")
		if err != nil {
			t.Fatalf("post-crash Get(c00): %v", err)
		}
		if c0Snap, err := c0H.Snapshot(); err != nil || asU64(t, c0Snap["depth"]) != 2 {
			t.Fatalf("expected stale pre-Recover child c00 depth==2, got %v err=%v", c0Snap, err)
		}

		// Rewind BEFORE Recover() MUST reject with 409 rewind-busy!
		_, rwErr := sess2.Rewind(ctx, solarisagent.RewindOptions{PointID: safePointID})
		seRW, ok := solarisagent.AsServiceError(rwErr)
		if !ok || seRW.Status != 409 || seRW.Code != "rewind-busy" {
			t.Fatalf("Rewind before Recover() err = %v, want 409 rewind-busy", rwErr)
		}

		// Nested Reparent BEFORE Recover() MUST reject with 409 session-busy!
		_, nestedRepErr := sess2.Conversations().Reparent(ctx, "P", "main")
		seNR, ok := solarisagent.AsServiceError(nestedRepErr)
		if !ok || seNR.Status != 409 || seNR.Code != "session-busy" {
			t.Fatalf("Reparent before Recover() err = %v, want 409 session-busy", nestedRepErr)
		}

		// Head ForkSession BEFORE Recover() MUST reject (not point-ready)!
		if _, forkErr := srv2.ForkSession(ctx, "s-crash", solarisagent.ForkSessionOptions{NewSessionID: "s-crash-fork-denied"}); forkErr == nil {
			t.Fatalf("ForkSession head before Recover() unexpectedly succeeded")
		}

		// Explicit Recover() converges every descendant identically and tombstones subtree-reparent:P!
		recRes, err := sess2.Recover(ctx)
		if err != nil {
			t.Fatalf("Recover() failed: %v", err)
		}
		if len(recRes.RecoveredConversations) != childCount {
			t.Fatalf("Recover() RecoveredConversations len = %d, want %d", len(recRes.RecoveredConversations), childCount)
		}
		for i := range childCount {
			cid := fmt.Sprintf("c%02d", i)
			ch, gErr := sess2.Conversations().Get(cid)
			if gErr != nil {
				t.Fatalf("post-Recover Get(%s): %v", cid, gErr)
			}
			snap, sErr := ch.Snapshot()
			if sErr != nil {
				t.Fatalf("post-Recover Snapshot(%s): %v", cid, sErr)
			}
			if asU64(t, snap["depth"]) != 3 || asU64(t, snap["remainingDepth"]) != 2 {
				t.Fatalf("post-Recover child %s = depth:%v rem:%v, want 3/2", cid, snap["depth"], snap["remainingDepth"])
			}
		}

		// Second Recover() is a 100% idempotent no-op!
		recRes2, err := sess2.Recover(ctx)
		if err != nil {
			t.Fatalf("second Recover(): %v", err)
		}
		if len(recRes2.RecoveredConversations) != 0 {
			t.Fatalf("second Recover() should be idempotent no-op, got %v", recRes2.RecoveredConversations)
		}

		// Every journal line written during recovery must stay strictly <= 512 KiB!
		postRaw, err := os.ReadFile(journalPath)
		if err != nil {
			t.Fatalf("ReadFile post-Recover journal: %v", err)
		}
		for idx, line := range strings.Split(strings.TrimSpace(string(postRaw)), "\n") {
			if len(line) > maxRowBytes {
				t.Fatalf("post-Recover journal line %d exceeded 512 KiB: %d bytes", idx+1, len(line))
			}
		}

		// Rewind AFTER Recover() MUST succeed cleanly (barrier removed & IsPointReady == true)!
		rwRes, err := sess2.Rewind(ctx, solarisagent.RewindOptions{PointID: safePointID})
		if err != nil || rwRes.PointID != safePointID {
			t.Fatalf("Rewind after Recover() = %+v err=%v, want success", rwRes, err)
		}
	})
}

// ==================== v1.1.0 Upstream Error Diagnostics & Overflow Parity E2E ====================

func TestV1_1_0_UpstreamErrorDiagnosticsAndOverflowParity(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	sseReply := func(w http.ResponseWriter, content string) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		chunk1, _ := json.Marshal(map[string]any{
			"id": "chatcmpl-v110",
			"choices": []any{map[string]any{
				"index": 0,
				"delta": map[string]any{"role": "assistant", "content": content},
			}},
		})
		chunk2, _ := json.Marshal(map[string]any{
			"id": "chatcmpl-v110",
			"choices": []any{map[string]any{
				"index":         0,
				"delta":         map[string]any{},
				"finish_reason": "stop",
			}},
			"usage": map[string]any{"prompt_tokens": 20, "completion_tokens": 8, "total_tokens": 28},
		})
		_, _ = fmt.Fprintf(w, "data: %s\n\ndata: %s\n\ndata: [DONE]\n\n", chunk1, chunk2)
	}

	makeServer := func(t *testing.T, dataDir, baseURL string, withCompaction bool) *solarisagent.AgentServer {
		t.Helper()
		pOpts := solarisagent.ProfileOptions{
			ID:           "main",
			Instructions: "v1.1.0 E2E assistant.",
			Models:       solarisagent.ProfileModelsOptions{Default: "live/gpt-v110"},
			Limits: solarisagent.ProfileLimits{
				ModelRetry: &solarisagent.ModelRetryOptions{
					MaxAttempts:    u32Ptr(3),
					InitialDelayMS: u64Ptr(10),
					MaxDelayMS:     u64Ptr(50),
				},
			},
		}
		if withCompaction {
			pOpts.Context = &solarisagent.ContextOptions{
				Compaction: &solarisagent.CompactionOptions{
					BackgroundTriggerRatio: f64Ptr(0.70),
					BlockingLimitRatio:     f64Ptr(0.90),
				},
			}
		}
		prof, err := solarisagent.DefineProfile(pOpts)
		if err != nil {
			t.Fatalf("DefineProfile: %v", err)
		}
		srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir: dataDir,
			Providers: []map[string]any{{
				"id":      "live",
				"type":    "chat-completions",
				"baseUrl": baseURL,
				"auth":    map[string]any{"scheme": "bearer", "credentialRef": "LIVE_KEY"},
				"models": []any{map[string]any{
					"id":              "gpt-v110",
					"contextTokens":   32_000,
					"maxOutputTokens": 4_096,
				}},
			}},
			Profiles:         []*solarisagent.ProfileDefinition{prof},
			DefaultProfileID: "main",
			Protocol:         solarisagent.NewDefaultProtocol(),
			ResolveCredential: func(context.Context, string) (string, error) {
				return "sk-v110", nil
			},
		})
		if err != nil {
			t.Fatalf("CreateAgentServer: %v", err)
		}
		return srv
	}

	t.Run("HTTP400InvalidRequestPersistedLiveColdAndInspectorUnredacted", func(t *testing.T) {
		rawMsg := "Invalid schema for function foo; raw Bearer sk-live-secret-999 https://internal.example/v1 " + strings.Repeat("d", 1500)
		httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error": map[string]any{
					"type":    "invalid_request_error",
					"code":    "invalid_schema",
					"message": "  " + rawMsg + "  ",
				},
			})
		}))
		defer httpSrv.Close()

		dataDir := filepath.Join(t.TempDir(), "v110-http400")
		srv := makeServer(t, dataDir, httpSrv.URL, false)
		sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-400"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}

		watch, err := sess.Watch(ctx, solarisagent.WatchOptions{})
		if err != nil {
			t.Fatalf("Watch: %v", err)
		}
		wc := startWatchCollector(ctx, watch)

		if _, err := sess.Submit(ctx, "", "trigger 400"); err != nil {
			t.Fatalf("Submit: %v", err)
		}
		if err := sess.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle: %v", err)
		}

		wc.waitUntil(ctx, func(evs []solarisagent.WatchEvent) bool {
			for _, ev := range evs {
				if ev["type"] == solarisagent.WatchEventTypeTurnFailed {
					return true
				}
			}
			return false
		})
		events, watchErr := wc.stop()
		if watchErr != nil {
			t.Fatalf("watchErr: %v", watchErr)
		}

		checkDetails := func(label string, det map[string]any) {
			t.Helper()
			if det == nil {
				t.Fatalf("%s: details is nil", label)
			}
			if st, ok := asNumUint64(det["status"]); !ok || st != 400 {
				t.Fatalf("%s: status = %v, want 400", label, det["status"])
			}
			up, _ := det["upstream"].(map[string]any)
			if up["type"] != "invalid_request_error" || up["code"] != "invalid_schema" || up["message"] != rawMsg {
				t.Fatalf("%s: unexpected upstream = %#v", label, up)
			}
		}

		// 1. Live WatchStream turn_failed event.
		var sawTurnFailed bool
		for _, ev := range events {
			if ev["type"] == solarisagent.WatchEventTypeTurnFailed {
				sawTurnFailed = true
				if ev["code"] != "invalid-request" {
					t.Fatalf("turn_failed code = %v, want invalid-request", ev["code"])
				}
				det, _ := ev["details"].(map[string]any)
				checkDetails("watch.turn_failed.details", det)
				errObj, _ := ev["error"].(map[string]any)
				errDet, _ := errObj["details"].(map[string]any)
				checkDetails("watch.turn_failed.error.details", errDet)
			}
		}
		if !sawTurnFailed {
			t.Fatal("missing turn_failed WatchEvent")
		}

		// 2. Live Session.Turns().
		turns, err := sess.Turns("main")
		if err != nil || len(turns) != 1 {
			t.Fatalf("live Turns: len=%d err=%v", len(turns), err)
		}
		if turns[0]["retryable"] != false {
			t.Fatalf("expected retryable=false, got %v", turns[0]["retryable"])
		}
		checkDetails("live.turns.details", turns[0]["details"].(map[string]any))
		checkDetails("live.turns.error.details", turns[0]["error"].(map[string]any)["details"].(map[string]any))

		// 3. Lock-free SessionInspector.Turns().
		ins, err := srv.InspectSession(ctx, "s-400")
		if err != nil {
			t.Fatalf("InspectSession: %v", err)
		}
		insTurns, err := ins.Turns("main")
		if err != nil || len(insTurns) != 1 {
			t.Fatalf("inspector Turns: len=%d err=%v", len(insTurns), err)
		}
		checkDetails("inspector.turns.details", insTurns[0]["details"].(map[string]any))
		if err := ins.Close(); err != nil {
			t.Fatalf("ins.Close: %v", err)
		}

		// 4. Persisted journal.jsonl: verify attempt.error.details and turn.error.details (and zero persisted retryable).
		if err := sess.Close(ctx); err != nil {
			t.Fatalf("sess.Close: %v", err)
		}
		if err := srv.Close(ctx); err != nil {
			t.Fatalf("srv.Close: %v", err)
		}
		journalPath := filepath.Join(dataDir, "sessions", "s-400", "journal.jsonl")
		rawJournal, err := os.ReadFile(journalPath)
		if err != nil {
			t.Fatalf("ReadFile journal: %v", err)
		}
		var sawAttemptDetails, sawTurnDetails bool
		for _, line := range strings.Split(strings.TrimSpace(string(rawJournal)), "\n") {
			var row map[string]any
			if err := json.Unmarshal([]byte(line), &row); err != nil {
				continue
			}
			changes, _ := row["changes"].([]any)
			for _, rawCh := range changes {
				ch, _ := rawCh.(map[string]any)
				id, _ := ch["id"].(string)
				val, _ := ch["value"].(map[string]any)
				if strings.HasPrefix(id, "attempt:") && val["status"] == "failed" {
					errObj, _ := val["error"].(map[string]any)
					det, _ := errObj["details"].(map[string]any)
					checkDetails("journal.attempt.error.details", det)
					sawAttemptDetails = true
				}
				if strings.HasPrefix(id, "conv:main:turn:") && val["status"] == "failed" {
					if _, hasRetryable := val["retryable"]; hasRetryable {
						t.Fatalf("persisted turn record must NOT store retryable: %#v", val)
					}
					errObj, _ := val["error"].(map[string]any)
					det, _ := errObj["details"].(map[string]any)
					checkDetails("journal.turn.error.details", det)
					sawTurnDetails = true
				}
			}
		}
		if !sawAttemptDetails || !sawTurnDetails {
			t.Fatalf("expected persisted attempt & turn error details: attempt=%v turn=%v", sawAttemptDetails, sawTurnDetails)
		}

		// 5. Cold reopen via OpenSession -> Turns().
		srv2 := makeServer(t, dataDir, httpSrv.URL, false)
		defer func() { _ = srv2.Close(context.Background()) }()
		reopened, err := srv2.OpenSession(ctx, "s-400", solarisagent.OpenSessionOptions{})
		if err != nil {
			t.Fatalf("OpenSession cold: %v", err)
		}
		defer func() { _ = reopened.Close(context.Background()) }()
		coldTurns, err := reopened.Turns("main")
		if err != nil || len(coldTurns) != 1 {
			t.Fatalf("cold Turns: len=%d err=%v", len(coldTurns), err)
		}
		if coldTurns[0]["retryable"] != false {
			t.Fatalf("cold retryable = %v, want false", coldTurns[0]["retryable"])
		}
		checkDetails("cold.turns.details", coldTurns[0]["details"].(map[string]any))
	})

	t.Run("HTTP502TransportRetryIncludesUpstreamInAttemptRetry", func(t *testing.T) {
		var calls atomic.Int32
		httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if calls.Add(1) == 1 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadGateway)
				_, _ = io.WriteString(w, `{"error":{"type":"bad_gateway","message":"upstream overloaded: try again"}}`)
				return
			}
			sseReply(w, "recovered-after-502")
		}))
		defer httpSrv.Close()

		dataDir := filepath.Join(t.TempDir(), "v110-http502")
		srv := makeServer(t, dataDir, httpSrv.URL, false)
		defer func() { _ = srv.Close(context.Background()) }()
		sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-502"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		watch, err := sess.Watch(ctx, solarisagent.WatchOptions{})
		if err != nil {
			t.Fatalf("Watch: %v", err)
		}
		wc := startWatchCollector(ctx, watch)

		if _, err := sess.Submit(ctx, "", "hello 502"); err != nil {
			t.Fatalf("Submit: %v", err)
		}
		if err := sess.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle: %v", err)
		}
		resp, err := sess.LastResponse("main")
		if err != nil || resp["output"] != "recovered-after-502" {
			t.Fatalf("LastResponse = %v err=%v", resp, err)
		}

		wc.waitUntil(ctx, func(evs []solarisagent.WatchEvent) bool {
			for _, ev := range evs {
				if ev["type"] == solarisagent.WatchEventTypeAttemptRetry {
					return true
				}
			}
			return false
		})
		events, watchErr := wc.stop()
		if watchErr != nil {
			t.Fatalf("watchErr: %v", watchErr)
		}
		var sawRetry bool
		for _, ev := range events {
			if ev["type"] == solarisagent.WatchEventTypeAttemptRetry {
				sawRetry = true
				det, _ := ev["details"].(map[string]any)
				tr, _ := det["transport"].(map[string]any)
				up, _ := det["upstream"].(map[string]any)
				if st, ok := asNumUint64(tr["status"]); !ok || st != 502 || tr["source"] != "http-response-5xx" {
					t.Fatalf("unexpected attempt_retry transport: %#v", tr)
				}
				if up["type"] != "bad_gateway" || up["message"] != "upstream overloaded: try again" {
					t.Fatalf("unexpected attempt_retry upstream: %#v", up)
				}
			}
		}
		if !sawRetry {
			t.Fatal("expected attempt_retry WatchEvent on HTTP 502")
		}
	})

	t.Run("HTTP400InvalidRequestOverflowTriggersBlockingCompaction", func(t *testing.T) {
		var (
			overflowInjected atomic.Bool
			compactionCalls  atomic.Int32
		)
		httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rawBody, _ := io.ReadAll(r.Body)
			var payload map[string]any
			_ = json.Unmarshal(rawBody, &payload)

			// Selective compaction request uses strict JSON schema response_format.
			if rf, ok := payload["response_format"].(map[string]any); ok && rf["type"] == "json_schema" {
				compactionCalls.Add(1)
				startU, endU := extractCompactionUnitSpan(payload)
				var endNum int
				_, _ = fmt.Sscanf(endU, "u_%d", &endNum)
				var spans []map[string]any
				if endNum >= 2 {
					spans = []map[string]any{
						{
							"action":        "compact",
							"startUnitId":   startU,
							"endUnitId":     fmt.Sprintf("u_%d", endNum-1),
							"summary":       "Compacted summary for invalid_request overflow.",
							"preservedRefs": nil,
						},
						{
							"action":        "keep",
							"startUnitId":   endU,
							"endUnitId":     endU,
							"summary":       nil,
							"preservedRefs": nil,
						},
					}
				} else {
					spans = []map[string]any{{
						"action":        "compact",
						"startUnitId":   startU,
						"endUnitId":     endU,
						"summary":       "Compacted summary for invalid_request overflow.",
						"preservedRefs": nil,
					}}
				}
				planBytes, _ := json.Marshal(map[string]any{"spans": spans})
				sseReply(w, string(planBytes))
				return
			}

			msgs, _ := payload["messages"].([]any)
			var lastContent string
			if len(msgs) > 0 {
				if lastMsg, ok := msgs[len(msgs)-1].(map[string]any); ok {
					lastContent, _ = lastMsg["content"].(string)
				}
			}
			switch {
			case strings.Contains(lastContent, "TRIGGER_INVALID_REQUEST_OVERFLOW"):
				if overflowInjected.CompareAndSwap(false, true) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusBadRequest)
					_, _ = io.WriteString(w, `{"error":{"type":"invalid_request","message":"prompt is too long: 150000 tokens > 128000 maximum"}}`)
					return
				}
				if !strings.Contains(string(rawBody), "Compacted summary for invalid_request overflow.") {
					sseReply(w, "MISSING_COMPACTION_ANCHOR")
					return
				}
				sseReply(w, "Recovered after invalid_request overflow compaction!")
			case strings.Contains(lastContent, "TURN2_SEED"):
				sseReply(w, "Seeded turn 2 history.")
			case strings.Contains(lastContent, "TURN1_SEED"):
				sseReply(w, "Seeded turn 1 history.")
			default:
				w.WriteHeader(http.StatusInternalServerError)
			}
		}))
		defer httpSrv.Close()

		dataDir := filepath.Join(t.TempDir(), "v110-overflow")
		srv := makeServer(t, dataDir, httpSrv.URL, true)
		defer func() { _ = srv.Close(context.Background()) }()
		sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-ovf"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		pad := strings.Repeat("verbose context history payload entry; ", 35)
		if _, err := sess.Submit(ctx, "", "TURN1_SEED: "+pad); err != nil {
			t.Fatalf("Submit turn 1: %v", err)
		}
		if err := sess.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle turn 1: %v", err)
		}
		if _, err := sess.Submit(ctx, "", "TURN2_SEED: "+pad); err != nil {
			t.Fatalf("Submit turn 2: %v", err)
		}
		if err := sess.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle turn 2: %v", err)
		}

		if _, err := sess.Submit(ctx, "", "TRIGGER_INVALID_REQUEST_OVERFLOW: run compaction now"); err != nil {
			t.Fatalf("Submit turn 3: %v", err)
		}
		if err := sess.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle turn 3: %v", err)
		}
		resp, err := sess.LastResponse("main")
		if err != nil || resp["output"] != "Recovered after invalid_request overflow compaction!" {
			t.Fatalf("Turn 3 LastResponse = %v err=%v", resp, err)
		}
		if compactionCalls.Load() != 1 {
			t.Fatalf("expected exactly 1 automatic blocking compaction, got compactionCalls=%d", compactionCalls.Load())
		}

		// Verify persisted failed attempt recorded context-overflow with status 400 + upstream.
		rawJournal, err := os.ReadFile(filepath.Join(dataDir, "sessions", "s-ovf", "journal.jsonl"))
		if err != nil {
			t.Fatalf("ReadFile journal: %v", err)
		}
		var sawOverflowAttempt bool
		for _, line := range strings.Split(strings.TrimSpace(string(rawJournal)), "\n") {
			var row map[string]any
			if err := json.Unmarshal([]byte(line), &row); err != nil {
				continue
			}
			changes, _ := row["changes"].([]any)
			for _, rawCh := range changes {
				ch, _ := rawCh.(map[string]any)
				id, _ := ch["id"].(string)
				val, _ := ch["value"].(map[string]any)
				if strings.HasPrefix(id, "attempt:") && val["status"] == "failed" {
					errObj, _ := val["error"].(map[string]any)
					if errObj["code"] == "context-overflow" {
						det, _ := errObj["details"].(map[string]any)
						up, _ := det["upstream"].(map[string]any)
						if st, ok := asNumUint64(det["status"]); ok && st == 400 &&
							det["retryAfterMs"] == nil && det["transport"] == nil &&
							up["type"] == "invalid_request" &&
							strings.Contains(fmt.Sprint(up["message"]), "prompt is too long") {
							sawOverflowAttempt = true
						}
					}
				}
			}
		}
		if !sawOverflowAttempt {
			t.Fatal("expected persisted failed attempt with context-overflow status=400 and upstream.type=invalid_request")
		}
	})

	t.Run("SSEModelErrorMultiByteTruncationEndToEnd", func(t *testing.T) {
		overMsg := "Bearer sk-sse-raw " + strings.Repeat("汉🚀", 800) // 18 + 800*7 = 5618 UTF-8 bytes
		httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			frame, _ := json.Marshal(map[string]any{
				"error": map[string]any{
					"type":    "api_error",
					"code":    "output_budget",
					"message": overMsg,
				},
			})
			_, _ = fmt.Fprintf(w, "data: %s\n\n", frame)
		}))
		defer httpSrv.Close()

		dataDir := filepath.Join(t.TempDir(), "v110-sse-trunc")
		srv := makeServer(t, dataDir, httpSrv.URL, false)
		defer func() { _ = srv.Close(context.Background()) }()
		sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-sse"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if _, err := sess.Submit(ctx, "", "trigger sse error"); err != nil {
			t.Fatalf("Submit: %v", err)
		}
		if err := sess.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle: %v", err)
		}

		turns, err := sess.Turns("main")
		if err != nil || len(turns) != 1 {
			t.Fatalf("Turns: len=%d err=%v", len(turns), err)
		}
		det, _ := turns[0]["details"].(map[string]any)
		up, _ := det["upstream"].(map[string]any)
		msg, _ := up["message"].(string)
		if turns[0]["retryable"] != false || up["type"] != "api_error" || up["code"] != "output_budget" ||
			!utf8.ValidString(msg) || len(msg) > solarisagent.MaxUpstreamMessageBytes || len(msg) < 4090 ||
			!strings.HasPrefix(msg, "Bearer sk-sse-raw 汉🚀") {
			t.Fatalf("unexpected SSE truncated diagnostics: up=%#v len=%d valid=%v", up, len(msg), utf8.ValidString(msg))
		}
	})
}

type e2eBoundToolReceiver struct {
	tag       string
	onEnter   func()
	releaseCh <-chan struct{}
}

func (r *e2eBoundToolReceiver) Run(ctx context.Context, _ any, _ solarisagent.ToolContext) (any, error) {
	if r.onEnter != nil {
		r.onEnter()
	}
	if r.releaseCh != nil {
		select {
		case <-r.releaseCh:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return map[string]any{"receiver": r.tag}, nil
}

// TestV110PreReleaseReviewRegressions proves all 7 verified v1.1.0 pre-release review fixes
// end-to-end through the public `package solarisagent` API.
func TestV110PreReleaseReviewRegressions(t *testing.T) {
	ctx := t.Context()
	singleProv := func(pid, mid string) map[string]any {
		return map[string]any{
			"id":      pid,
			"type":    "chat-completions",
			"baseUrl": "https://example.invalid/v1",
			"auth": map[string]any{
				"scheme":        "bearer",
				"credentialRef": "TEST_KEY",
			},
			"models": []any{
				map[string]any{
					"id":              mid,
					"contextTokens":   uint64(128_000),
					"maxOutputTokens": uint64(4_096),
				},
			},
		}
	}

	// 1. P1: Persisted `call.replay` prevents post-restart `Idempotent: true` from relaxing
	//    crash recovery classification of an already-dispatched non-idempotent call.
	t.Run("P1_NonIdempotentCrashRecoveryIgnoresPostRestartIdempotentTrue", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "p1-replay")
		inTool := make(chan struct{})
		releaseTool := make(chan struct{})
		var toolEnteredOnce sync.Once

		makeOpts := func(idempotent bool) solarisagent.AgentServerOptions {
			idem := idempotent
			tool, err := solarisagent.DefineTool(solarisagent.ToolOptions{
				Name:        "charge_card",
				Description: "Non-idempotent payment action",
				Parameters:  map[string]any{"type": "object"},
				Idempotent:  &idem,
				Execute: func(_ context.Context, _ any, _ solarisagent.ToolContext) (any, error) {
					toolEnteredOnce.Do(func() { close(inTool) })
					<-releaseTool
					return map[string]any{"charged": true}, nil
				},
			})
			if err != nil {
				t.Fatalf("DefineTool: %v", err)
			}
			prof, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
				ID:           "root",
				Instructions: "Test root",
				Models:       solarisagent.ProfileModelsOptions{Default: "p/m1", Allowed: []string{"p/m1"}},
				Tools:        []string{"charge_card"},
				Retention:    solarisagent.RetentionPersistent,
				Completion:   solarisagent.CompletionPolicy{Mode: solarisagent.CompletionModeOpen},
			})
			if err != nil {
				t.Fatalf("DefineProfile: %v", err)
			}
			var step atomic.Int32
			proto := &advFuncProtocol{
				fn: func(_ context.Context, _ solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
					if step.Add(1) == 1 {
						return toolCallEvents([]solarisagent.ModelToolCall{
							{ID: "tc_charge", Name: "charge_card", Arguments: `{}`},
						}, 10, 5), nil
					}
					return textEvents("done", 10, 5), nil
				},
			}
			return solarisagent.AgentServerOptions{
				DataDir:           dataDir,
				Providers:         []map[string]any{singleProv("p", "m1")},
				Profiles:          []*solarisagent.ProfileDefinition{prof},
				RegisteredTools:   []*solarisagent.ToolDefinition{tool},
				ResolveCredential: func(context.Context, string) (string, error) { return "k", nil },
				Protocol:          proto,
			}
		}

		// Run 1: dispatch non-idempotent tool, snapshot journal right after dispatchStarted=true is durably written!
		srv1, err := solarisagent.CreateAgentServer(ctx, makeOpts(false))
		if err != nil {
			t.Fatalf("CreateAgentServer 1: %v", err)
		}
		sess1, err := srv1.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-replay"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		if _, err := sess1.Submit(ctx, "", "charge once"); err != nil {
			t.Fatalf("Submit: %v", err)
		}
		select {
		case <-inTool:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for charge_card to enter Execute")
		}

		// Snapshot the live journal bytes mid-execution (simulating an abrupt crash while charge_card is dispatched!).
		jPath := filepath.Join(dataDir, "sessions", "s-replay", "journal.jsonl")
		crashedJournal, err := os.ReadFile(jPath)
		if err != nil {
			t.Fatalf("ReadFile journal mid-dispatch: %v", err)
		}
		if !strings.Contains(string(crashedJournal), `"replay":"unsafe"`) {
			t.Fatalf("expected persisted \"replay\":\"unsafe\" in journal mid-dispatch")
		}

		// Finish cleanly so srv1 closes and releases locks, then restore the crashed journal bytes!
		close(releaseTool)
		if err := sess1.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle: %v", err)
		}
		if err := sess1.Close(ctx); err != nil {
			t.Fatalf("sess1.Close: %v", err)
		}
		if err := srv1.Close(ctx); err != nil {
			t.Fatalf("srv1.Close: %v", err)
		}
		if err := os.WriteFile(jPath, crashedJournal, 0o600); err != nil {
			t.Fatalf("restore crashed journal: %v", err)
		}
		_ = os.RemoveAll(filepath.Join(dataDir, "sessions", "s-replay", "index"))

		// Run 2: Re-register charge_card with Idempotent: true, reopen, and Recover!
		srv2, err := solarisagent.CreateAgentServer(ctx, makeOpts(true))
		if err != nil {
			t.Fatalf("CreateAgentServer 2: %v", err)
		}
		defer func() { _ = srv2.Close(context.Background()) }()
		sess2, err := srv2.OpenSession(ctx, "s-replay", solarisagent.OpenSessionOptions{})
		if err != nil {
			t.Fatalf("OpenSession 2: %v", err)
		}
		defer func() { _ = sess2.Close(context.Background()) }()

		if _, err := sess2.Recover(ctx); err != nil {
			t.Fatalf("Recover: %v", err)
		}
		facts, err := sess2.ToolFacts("main")
		if err != nil || len(facts) != 1 {
			t.Fatalf("ToolFacts = %v err=%v, want 1 fact", facts, err)
		}
		f := facts[0]
		errObj, _ := f["error"].(map[string]any)
		if f["status"] != "failed" || errObj["code"] != "interrupted-unknown" || f["effectUncertain"] != true {
			t.Fatalf("post-restart Idempotent:true MUST NOT relax persisted replay=unsafe: got %#v", f)
		}
	})

	// 2. P1: Failed 413 record-too-large commit carrying `maxSessionTokens=1` MUST NOT mutate
	//    in-memory `st.LimitOverrides` (subsequent normal Submit still succeeds without quota_paused).
	t.Run("P1_Failed413DirectiveDoesNotMutateInMemoryMaxSessionTokens", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "p1-limit-rollback")
		prof, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
			ID:           "root",
			Instructions: "Root",
			Models:       solarisagent.ProfileModelsOptions{Default: "p/m1", Allowed: []string{"p/m1"}},
			Retention:    solarisagent.RetentionPersistent,
			Completion:   solarisagent.CompletionPolicy{Mode: solarisagent.CompletionModeOpen},
		})
		if err != nil {
			t.Fatalf("DefineProfile: %v", err)
		}
		proto := &advFuncProtocol{
			fn: func(_ context.Context, _ solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
				return textEvents("ok reply", 20, 10), nil
			},
		}
		srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:           dataDir,
			Providers:         []map[string]any{singleProv("p", "m1")},
			Profiles:          []*solarisagent.ProfileDefinition{prof},
			ResolveCredential: func(context.Context, string) (string, error) { return "k", nil },
			Protocol:          proto,
		})
		if err != nil {
			t.Fatalf("CreateAgentServer: %v", err)
		}
		defer func() { _ = srv.Close(context.Background()) }()

		sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-413"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		// First normal turn produces 30 confirmed tokens (> 1).
		if _, err := sess.Submit(ctx, "", "warmup"); err != nil {
			t.Fatalf("warmup Submit: %v", err)
		}
		if err := sess.WhenIdle(ctx); err != nil {
			t.Fatalf("warmup WhenIdle: %v", err)
		}

		// Submit > 1 MiB message paired with maxSessionTokens=1 -> MUST fail with 413 record-too-large!
		hugeMsg := strings.Repeat("A", 1_050_000)
		_, dirErr := sess.Directive(ctx, "", solarisagent.DirectiveOptions{
			Control: solarisagent.DirectiveFollowUp,
			Behaviors: []solarisagent.DirectiveBehavior{
				solarisagent.BehaviorMessage(hugeMsg),
				solarisagent.BehaviorMaxSessionTokens(solarisagent.Set[uint64](1)),
			},
		})
		se, ok := solarisagent.AsServiceError(dirErr)
		if !ok || se.Status != 413 || se.Code != "record-too-large" {
			t.Fatalf("expected 413 record-too-large, got %v", dirErr)
		}

		// Subsequent normal Submit MUST complete normally (NOT pause with quota_paused from leaked LimitOverrides=1)!
		if _, err := sess.Submit(ctx, "", "normal follow-up"); err != nil {
			t.Fatalf("subsequent Submit after failed 413: %v", err)
		}
		if err := sess.WhenIdle(ctx); err != nil {
			t.Fatalf("subsequent WhenIdle: %v", err)
		}
		mainH, err := sess.Conversation("main")
		if err != nil {
			t.Fatalf("Conversation(main): %v", err)
		}
		snap, err := mainH.Snapshot()
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		if snap["lifecycle"] != "idle" || snap["pauseReason"] != nil {
			t.Fatalf("leaked LimitOverrides caused unexpected pause: lifecycle=%v pauseReason=%v", snap["lifecycle"], snap["pauseReason"])
		}
	})

	// 3. P2: Reusing the same `*ToolDefinition` struct and swapping `Execute` to another receiver's
	//    bound method MUST swap cleanly AND `Retired` MUST wait for V1 across an intervening
	//    `WorkspaceInstructions` update.
	t.Run("P2_ReusedToolDefBoundMethodSwapAndRetiredAcrossWorkspaceUpdate", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "p2-bound-method")
		v1Entered := make(chan struct{})
		v1Release := make(chan struct{})
		var v1Once sync.Once

		recv1 := &e2eBoundToolReceiver{
			tag:       "v1-receiver",
			onEnter:   func() { v1Once.Do(func() { close(v1Entered) }) },
			releaseCh: v1Release,
		}
		recv2 := &e2eBoundToolReceiver{tag: "v2-receiver"}

		reusedDef, err := solarisagent.DefineTool(solarisagent.ToolOptions{
			Name:        "ping_receiver",
			Description: "Returns receiver tag",
			Parameters:  map[string]any{"type": "object"},
			Execute:     recv1.Run,
		})
		if err != nil {
			t.Fatalf("DefineTool: %v", err)
		}
		prof, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
			ID:           "root",
			Instructions: "Root",
			Models:       solarisagent.ProfileModelsOptions{Default: "p/m1", Allowed: []string{"p/m1"}},
			Tools:        []string{"ping_receiver"},
			Retention:    solarisagent.RetentionPersistent,
			Completion:   solarisagent.CompletionPolicy{Mode: solarisagent.CompletionModeOpen},
		})
		if err != nil {
			t.Fatalf("DefineProfile: %v", err)
		}

		var observedToolOutput atomic.Value
		var callCount atomic.Int32
		proto := &advFuncProtocol{
			fn: func(_ context.Context, req solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
				if len(req.Messages) > 0 && req.Messages[len(req.Messages)-1]["role"] == "tool" {
					observedToolOutput.Store(fmt.Sprint(req.Messages[len(req.Messages)-1]["content"]))
					return textEvents("saw tool result", 10, 5), nil
				}
				n := callCount.Add(1)
				return toolCallEvents([]solarisagent.ModelToolCall{
					{ID: fmt.Sprintf("tc_%d", n), Name: "ping_receiver", Arguments: `{}`},
				}, 10, 5), nil
			},
		}
		srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:           dataDir,
			Providers:         []map[string]any{singleProv("p", "m1")},
			Profiles:          []*solarisagent.ProfileDefinition{prof},
			RegisteredTools:   []*solarisagent.ToolDefinition{reusedDef},
			ResolveCredential: func(context.Context, string) (string, error) { return "k", nil },
			Protocol:          proto,
		})
		if err != nil {
			t.Fatalf("CreateAgentServer: %v", err)
		}
		defer func() { _ = srv.Close(context.Background()) }()

		sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-bound"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		// Turn 1: starts V1 in-flight inside recv1.Run!
		if _, err := sess.Submit(ctx, "", "turn 1"); err != nil {
			t.Fatalf("Submit 1: %v", err)
		}
		select {
		case <-v1Entered:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for recv1.Run")
		}

		// Intervening unrelated WorkspaceInstructions update MUST NOT break V1 Retired tracking!
		wsRes, err := srv.UpdateSurface(ctx, solarisagent.UpdateSurfacePatch{
			WorkspaceInstructions: solarisagent.Set("updated workspace note"),
		})
		if err != nil || !wsRes.Changed || wsRes.Generation != 2 {
			t.Fatalf("WorkspaceInstructions UpdateSurface = (%+v, %v)", wsRes, err)
		}
		select {
		case <-wsRes.Retired:
		case <-time.After(time.Second):
			t.Fatal("WorkspaceInstructions update must not retire unchanged ping_receiver")
		}

		// Mutate the SAME *ToolDefinition pointer to bind recv2.Run (identical code PC & sourcePtr!).
		reusedDef.Execute = recv2.Run
		swapRes, err := srv.UpdateSurface(ctx, solarisagent.UpdateSurfacePatch{
			RegisteredTools:    []*solarisagent.ToolDefinition{reusedDef},
			HasRegisteredTools: true,
		})
		if err != nil {
			t.Fatalf("bound-method UpdateSurface: %v", err)
		}
		if swapRes.Changed || swapRes.Generation != 2 {
			t.Fatalf("bound-method swap = %+v, want Changed=false Generation=2", swapRes)
		}

		// Retired MUST wait while V1 is still executing!
		select {
		case <-swapRes.Retired:
			t.Fatal("Retired closed prematurely while recv1.Run was still running")
		default:
		}

		// Release V1 -> Retired closes and Turn 1 completes with v1-receiver!
		close(v1Release)
		select {
		case <-swapRes.Retired:
		case <-time.After(5 * time.Second):
			t.Fatal("Retired did not close after recv1.Run finished")
		}
		if err := sess.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle turn 1: %v", err)
		}
		if got, _ := observedToolOutput.Load().(string); !strings.Contains(got, "v1-receiver") {
			t.Fatalf("turn 1 tool output = %q, want v1-receiver", got)
		}

		// Turn 2 MUST invoke recv2.Run (v2-receiver)!
		if _, err := sess.Submit(ctx, "", "turn 2"); err != nil {
			t.Fatalf("Submit 2: %v", err)
		}
		if err := sess.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle turn 2: %v", err)
		}
		if got, _ := observedToolOutput.Load().(string); !strings.Contains(got, "v2-receiver") {
			t.Fatalf("turn 2 tool output = %q, want v2-receiver (stale receiver invoked!)", got)
		}
	})

	// 4 & 7. P2: Interrupted chunked reparent recovery restores exact `depth / remainingDepth / maxDepthCeiling = 3 / 1 / 4`
	//        (allowing child creation under descendant B), AND `conversations.Create` is rejected with
	//        `409 invalid-reparent { reason: "reparent-recovery-pending" }` prior to `Recover`.
	t.Run("P2_InterruptedReparentRestoresMaxDepthCeilingAndBlocksCreateBeforeRecover", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "p2-reparent-ceiling")
		makeSrv := func() *solarisagent.AgentServer {
			profD4, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
				ID:           "worker_d4",
				Instructions: "Depth 4 worker",
				Models:       solarisagent.ProfileModelsOptions{Default: "p/m1", Allowed: []string{"p/m1"}},
				Retention:    solarisagent.RetentionPersistent,
				Completion:   solarisagent.CompletionPolicy{Mode: solarisagent.CompletionModeOpen},
				Delegation: &solarisagent.DelegationOptions{
					AllowedProfiles: []string{"worker_d4", "worker_d2"},
					MaxDepth:        4,
					MaxOpenChildren: 200,
				},
			})
			if err != nil {
				t.Fatalf("DefineProfile worker_d4: %v", err)
			}
			profD2, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
				ID:           "worker_d2",
				Instructions: "Depth 2 worker",
				Models:       solarisagent.ProfileModelsOptions{Default: "p/m1", Allowed: []string{"p/m1"}},
				Retention:    solarisagent.RetentionPersistent,
				Completion:   solarisagent.CompletionPolicy{Mode: solarisagent.CompletionModeOpen},
				Delegation: &solarisagent.DelegationOptions{
					AllowedProfiles: []string{"worker_d4", "worker_d2"},
					MaxDepth:        2,
					MaxOpenChildren: 200,
				},
			})
			if err != nil {
				t.Fatalf("DefineProfile worker_d2: %v", err)
			}
			srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
				DataDir:           dataDir,
				Providers:         []map[string]any{singleProv("p", "m1")},
				Profiles:          []*solarisagent.ProfileDefinition{profD4, profD2},
				ResolveCredential: func(context.Context, string) (string, error) { return "k", nil },
				Protocol: &advFuncProtocol{
					fn: func(_ context.Context, _ solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
						return textEvents("ok", 5, 5), nil
					},
				},
			})
			if err != nil {
				t.Fatalf("CreateAgentServer: %v", err)
			}
			return srv
		}

		srv1 := makeSrv()
		sess1, err := srv1.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-ceil"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		reg := sess1.Conversations()
		// main (d4): 0/4/4
		// P1 (d4 under main): 1/3/4
		// A (d2 under main): 1/2/3
		// B (d4 under A) + 40 large siblings (15 KiB each -> > 512 KiB chunked reparent!): B starts at 2/1/3.
		if _, err := reg.Create(ctx, solarisagent.CreateConversationOptions{ConversationID: "P1", ParentID: "main", ProfileID: "worker_d4"}); err != nil {
			t.Fatalf("Create P1: %v", err)
		}
		if _, err := reg.Create(ctx, solarisagent.CreateConversationOptions{ConversationID: "A", ParentID: "main", ProfileID: "worker_d2"}); err != nil {
			t.Fatalf("Create A: %v", err)
		}
		if _, err := reg.Create(ctx, solarisagent.CreateConversationOptions{ConversationID: "B", ParentID: "A", ProfileID: "worker_d4"}); err != nil {
			t.Fatalf("Create B: %v", err)
		}
		blob15K := strings.Repeat("y", 15*1024)
		for i := range 40 {
			if _, err := reg.Create(ctx, solarisagent.CreateConversationOptions{
				ConversationID: fmt.Sprintf("sib%02d", i),
				ParentID:       "A",
				ProfileID:      "worker_d4",
				Metadata:       map[string]any{"pad": blob15K},
			}); err != nil {
				t.Fatalf("Create sib%02d: %v", i, err)
			}
		}

		// Chunked Reparent(A, P1): A becomes 2/2/4, B becomes 3/1/4!
		if _, err := reg.Reparent(ctx, "A", "P1"); err != nil {
			t.Fatalf("Reparent(A, P1): %v", err)
		}
		if err := sess1.Close(ctx); err != nil {
			t.Fatalf("sess1.Close: %v", err)
		}
		if err := srv1.Close(ctx); err != nil {
			t.Fatalf("srv1.Close: %v", err)
		}

		// Truncate journal right after Batch 1 (`subtree-reparent:A` with status=reparenting) to simulate crash!
		sessionDir := filepath.Join(dataDir, "sessions", "s-ceil")
		jPath := filepath.Join(sessionDir, "journal.jsonl")
		rawBytes, err := os.ReadFile(jPath)
		if err != nil {
			t.Fatalf("ReadFile journal: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(string(rawBytes)), "\n")
		batch1Idx := -1
		for i, line := range lines {
			if strings.Contains(line, `"id":"subtree-reparent:A"`) && strings.Contains(line, `"status":"reparenting"`) {
				batch1Idx = i
				break
			}
		}
		if batch1Idx < 0 || batch1Idx >= len(lines)-1 {
			t.Fatalf("expected Batch 1 subtree-reparent:A line before tombstone, idx=%d total=%d", batch1Idx, len(lines))
		}
		if err := os.WriteFile(jPath, []byte(strings.Join(lines[:batch1Idx+1], "\n")+"\n"), 0o600); err != nil {
			t.Fatalf("truncate journal: %v", err)
		}
		_ = os.RemoveAll(filepath.Join(sessionDir, "index"))

		// Cold reopen post-crash!
		srv2 := makeSrv()
		defer func() { _ = srv2.Close(context.Background()) }()
		sess2, err := srv2.OpenSession(ctx, "s-ceil", solarisagent.OpenSessionOptions{})
		if err != nil {
			t.Fatalf("OpenSession post-crash: %v", err)
		}
		defer func() { _ = sess2.Close(context.Background()) }()

		// [Fix 7] Create BEFORE Recover MUST reject with 409 invalid-reparent { reason: "reparent-recovery-pending" }!
		_, createBlockedErr := sess2.Conversations().Create(ctx, solarisagent.CreateConversationOptions{
			ConversationID: "blocked-before-recover",
			ParentID:       "B",
			ProfileID:      "worker_d4",
		})
		seBlocked, ok := solarisagent.AsServiceError(createBlockedErr)
		if !ok || seBlocked.Status != 409 || seBlocked.Code != "invalid-reparent" ||
			seBlocked.Details["reason"] != "reparent-recovery-pending" || seBlocked.Details["conversationId"] != "B" {
			t.Fatalf("Create before Recover err = %v, want 409 invalid-reparent {conversationId:B, reason:reparent-recovery-pending}", createBlockedErr)
		}

		// [Fix 4] Recover MUST restore B to exact depth=3, remainingDepth=1, maxDepthCeiling=4!
		if _, err := sess2.Recover(ctx); err != nil {
			t.Fatalf("Recover: %v", err)
		}
		bH, err := sess2.Conversations().Get("B")
		if err != nil {
			t.Fatalf("Get(B): %v", err)
		}
		bSnap, err := bH.Snapshot()
		if err != nil {
			t.Fatalf("Snapshot(B): %v", err)
		}
		if asU64(t, bSnap["depth"]) != 3 || asU64(t, bSnap["remainingDepth"]) != 1 || asU64(t, bSnap["maxDepthCeiling"]) != 4 {
			t.Fatalf("post-Recover B = depth:%v rem:%v ceiling:%v, want 3/1/4",
				bSnap["depth"], bSnap["remainingDepth"], bSnap["maxDepthCeiling"])
		}

		// Creating child C under B MUST NOW SUCCEED (previously failed with 409 max-depth-exceeded)!
		cH, err := sess2.Conversations().Create(ctx, solarisagent.CreateConversationOptions{
			ConversationID: "C",
			ParentID:       "B",
			ProfileID:      "worker_d4",
		})
		if err != nil {
			t.Fatalf("Create(C under recovered B) failed: %v", err)
		}
		cSnap, err := cH.Snapshot()
		if err != nil {
			t.Fatalf("Snapshot(C): %v", err)
		}
		if asU64(t, cSnap["depth"]) != 4 || asU64(t, cSnap["remainingDepth"]) != 0 || asU64(t, cSnap["maxDepthCeiling"]) != 4 {
			t.Fatalf("child C = depth:%v rem:%v ceiling:%v, want 4/0/4",
				cSnap["depth"], cSnap["remainingDepth"], cSnap["maxDepthCeiling"])
		}
	})

	// 6. P2: Leaf reparent with 650 KB & ~950 KB `instructions` commits directly in ONE atomic batch
	//    with ZERO `subtree-reparent:*` written to `journal.jsonl` and ZERO `413 record-too-large`.
	t.Run("P2_LargeLeafReparent650KBAnd950KBSingleBatchNoBarrier", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "p2-large-leaf")
		prof, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
			ID:           "worker",
			Instructions: "Worker",
			Models:       solarisagent.ProfileModelsOptions{Default: "p/m1", Allowed: []string{"p/m1"}},
			Retention:    solarisagent.RetentionPersistent,
			Completion:   solarisagent.CompletionPolicy{Mode: solarisagent.CompletionModeOpen},
			Delegation: &solarisagent.DelegationOptions{
				AllowedProfiles: []string{"worker"},
				MaxDepth:        4,
				MaxOpenChildren: 20,
			},
		})
		if err != nil {
			t.Fatalf("DefineProfile: %v", err)
		}
		srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:           dataDir,
			Providers:         []map[string]any{singleProv("p", "m1")},
			Profiles:          []*solarisagent.ProfileDefinition{prof},
			ResolveCredential: func(context.Context, string) (string, error) { return "k", nil },
			Protocol: &advFuncProtocol{
				fn: func(_ context.Context, _ solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
					return textEvents("ok", 5, 5), nil
				},
			},
		})
		if err != nil {
			t.Fatalf("CreateAgentServer: %v", err)
		}
		defer func() { _ = srv.Close(context.Background()) }()

		sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-leaf"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		reg := sess.Conversations()
		if _, err := reg.Create(ctx, solarisagent.CreateConversationOptions{ConversationID: "P1", ParentID: "main", ProfileID: "worker"}); err != nil {
			t.Fatalf("Create P1: %v", err)
		}
		if _, err := reg.Create(ctx, solarisagent.CreateConversationOptions{ConversationID: "P2", ParentID: "main", ProfileID: "worker"}); err != nil {
			t.Fatalf("Create P2: %v", err)
		}
		if _, err := reg.Create(ctx, solarisagent.CreateConversationOptions{
			ConversationID:  "leaf650",
			ParentID:        "P1",
			ProfileID:       "worker",
			Instructions:    strings.Repeat("K", 650*1024),
			HasInstructions: true,
		}); err != nil {
			t.Fatalf("Create leaf650: %v", err)
		}
		if _, err := reg.Create(ctx, solarisagent.CreateConversationOptions{
			ConversationID:  "leaf950",
			ParentID:        "P1",
			ProfileID:       "worker",
			Instructions:    strings.Repeat("M", 950*1024),
			HasInstructions: true,
		}); err != nil {
			t.Fatalf("Create leaf950: %v", err)
		}

		if upd, err := reg.Reparent(ctx, "leaf650", "P2"); err != nil || upd["parentId"] != "P2" {
			t.Fatalf("Reparent(leaf650, P2) = (%v, %v)", upd, err)
		}
		if upd, err := reg.Reparent(ctx, "leaf950", "P2"); err != nil || upd["parentId"] != "P2" {
			t.Fatalf("Reparent(leaf950, P2) = (%v, %v)", upd, err)
		}

		jRaw, err := os.ReadFile(filepath.Join(dataDir, "sessions", "s-leaf", "journal.jsonl"))
		if err != nil {
			t.Fatalf("ReadFile journal: %v", err)
		}
		if strings.Contains(string(jRaw), "subtree-reparent:") {
			t.Fatal("large leaf reparent MUST NOT write subtree-reparent:* intent")
		}
	})

	// 5. P2: End-to-end HTTP 400 JSON > 8 KiB parses overflow cleanly, while > 64 KiB truncated JSON
	//    echoing overflow text NEVER falls back to plain-text context-overflow or populates upstream.message.
	t.Run("P2_Non2xxJSONOver8KiBAndOver64KiBTruncatedEcho", func(t *testing.T) {
		var mode atomic.Int32 // 1 = 12 KiB JSON overflow; 2 = 70 KiB truncated JSON with overflow echo
		pad12K := strings.Repeat("p", 12*1024)
		pad70K := strings.Repeat("q", 70*1024)
		httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(http.StatusBadRequest)
			if mode.Load() == 1 {
				_, _ = io.WriteString(w, `{"pad":"`+pad12K+`","error":{"type":"invalid_request","message":"prompt is too long: 150000 tokens > 128000 maximum"}}`)
			} else {
				_, _ = io.WriteString(w, `{"error":{"type":"invalid_request_error","code":"invalid_schema","message":"prompt is too long in user echo","echo":"`+pad70K+`"}}`)
			}
		}))
		defer httpSrv.Close()

		prof, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
			ID:           "root",
			Instructions: "Root",
			Models:       solarisagent.ProfileModelsOptions{Default: "p/m1", Allowed: []string{"p/m1"}},
			Retention:    solarisagent.RetentionPersistent,
			Completion:   solarisagent.CompletionPolicy{Mode: solarisagent.CompletionModeOpen},
		})
		if err != nil {
			t.Fatalf("DefineProfile: %v", err)
		}
		prov := singleProv("p", "m1")
		prov["baseUrl"] = httpSrv.URL

		srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:           filepath.Join(t.TempDir(), "p2-http400"),
			Providers:         []map[string]any{prov},
			Profiles:          []*solarisagent.ProfileDefinition{prof},
			ResolveCredential: func(context.Context, string) (string, error) { return "k", nil },
		})
		if err != nil {
			t.Fatalf("CreateAgentServer: %v", err)
		}
		defer func() { _ = srv.Close(context.Background()) }()

		sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-http400"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		// Case 1: 12 KiB (> 8 KiB, <= 64 KiB) valid JSON overflow -> context-overflow + upstream!
		mode.Store(1)
		if _, err := sess.Submit(ctx, "", "turn 12k"); err != nil {
			t.Fatalf("Submit 1: %v", err)
		}
		if err := sess.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle 1: %v", err)
		}

		// Case 2: 70 KiB (> 64 KiB) truncated JSON echoing overflow text -> invalid-request, NO upstream!
		mode.Store(2)
		if _, err := sess.Submit(ctx, "", "turn 70k"); err != nil {
			t.Fatalf("Submit 2: %v", err)
		}
		if err := sess.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle 2: %v", err)
		}

		turns, err := sess.Turns("main")
		if err != nil || len(turns) != 2 {
			t.Fatalf("Turns = len %d err=%v, want 2", len(turns), err)
		}
		// Turn 1: context-overflow with status=400 & upstream.type=invalid_request.
		err1, _ := turns[0]["error"].(map[string]any)
		det1, _ := turns[0]["details"].(map[string]any)
		up1, _ := det1["upstream"].(map[string]any)
		if err1["code"] != "context-overflow" || up1["type"] != "invalid_request" {
			t.Fatalf("turn 1 (12 KiB JSON) = err:%#v details:%#v, want context-overflow + upstream", err1, det1)
		}
		// Turn 2: invalid-request with status=400 & NO upstream!
		err2, _ := turns[1]["error"].(map[string]any)
		det2, _ := turns[1]["details"].(map[string]any)
		if err2["code"] != "invalid-request" || det2["upstream"] != nil {
			t.Fatalf("turn 2 (70 KiB truncated JSON) = err:%#v details:%#v, want invalid-request with nil upstream", err2, det2)
		}
	})
}

func TestE2EDeferredToolDiscoverySelectionAndReopen(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	var executions atomic.Int32
	define := func(name, description, usage string) *solarisagent.ToolDefinition {
		t.Helper()
		tool, err := solarisagent.DefineTool(solarisagent.ToolOptions{
			Name: name, Description: description, UsagePrompt: usage,
			Parameters: map[string]any{"type": "object"},
			Execute: func(context.Context, any, solarisagent.ToolContext) (any, error) {
				executions.Add(1)
				return map[string]any{"called": name}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		return tool
	}

	alpha := define("mcp__a__fetch", strings.Repeat("界", 100)+" needle", "alpha usage instructions")
	beta := define("mcp__b__fetch", "find a needle", "")
	zeta := define("zeta_clean", "cleans a needle", "")
	profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID: "main", Instructions: "Search tools.", Retention: solarisagent.RetentionPersistent,
		Models: solarisagent.ProfileModelsOptions{Default: "prov/test"},
		ToolPool: &solarisagent.ToolPoolConfig{
			Mode: solarisagent.ToolPoolDynamic, Groups: []string{"*"},
			DynamicDelivery: solarisagent.ToolDeliveryDeferred,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	opts := solarisagent.AgentServerOptions{
		DataDir: t.TempDir(), DefaultProfileID: "main", Profiles: []*solarisagent.ProfileDefinition{profile},
		Providers: []map[string]any{standardProvider(map[string]any{"id": "test", "contextTokens": 32_000, "maxOutputTokens": 4_096})},
		ToolGroups: map[string]solarisagent.ToolGroupUpdate{
			"a": {Tools: []*solarisagent.ToolDefinition{alpha}, Kind: "mcp"},
			"b": {Tools: []*solarisagent.ToolDefinition{beta}, Kind: "mcp"},
			"z": {Tools: []*solarisagent.ToolDefinition{zeta}},
		},
		ResolveCredential: func(context.Context, string) (string, error) { return "test", nil },
	}
	calls := []solarisagent.ModelToolCall{
		{ID: "fuzzy", Name: "search_tools", Arguments: `{"query":"needle","limit":1}`},
		{ID: "not-mounted", Name: alpha.Name, Arguments: `{}`},
		{ID: "ambiguous", Name: "search_tools", Arguments: `{"query":"fetch","limit":1}`},
		{ID: "rejected-batch", Name: "search_tools", Arguments: `{"names":["zeta_clean","missing"]}`},
		{ID: "scoped", Name: "search_tools", Arguments: `{"query":"fetch","group":"b","limit":1}`},
		{ID: "selected", Name: "search_tools", Arguments: `{"names":["zeta_clean","mcp__a__fetch","zeta_clean"]}`},
		{ID: "repeat", Name: "search_tools", Arguments: `{"names":["zeta_clean"]}`},
		{ID: "dispatched", Name: alpha.Name, Arguments: `{}`},
	}
	requests := make(chan solarisagent.ModelRequest, len(calls)+1)
	var step atomic.Int32
	opts.Protocol = &advFuncProtocol{fn: func(_ context.Context, req solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
		i := int(step.Add(1)) - 1
		requests <- req
		if i < len(calls) {
			return toolCallEvents([]solarisagent.ModelToolCall{calls[i]}, 10, 5), nil
		}
		return textEvents("done", 10, 5), nil
	}}
	srv, err := solarisagent.CreateAgentServer(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close(context.Background())
	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "discovery"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Submit(ctx, "main", "Start discovery."); err != nil {
		t.Fatal(err)
	}
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatal(err)
	}
	if len(requests) != len(calls)+1 {
		t.Fatalf("received %d requests; want %d", len(requests), len(calls)+1)
	}
	all := make([]solarisagent.ModelRequest, len(calls)+1)
	for i := range all {
		all[i] = <-requests
	}
	domainNames := func(req solarisagent.ModelRequest) []string {
		var names []string
		for _, tool := range req.Tools {
			if slices.Contains([]string{alpha.Name, beta.Name, zeta.Name}, tool.Name) {
				names = append(names, tool.Name)
			}
		}
		return names
	}
	for i, req := range all[:5] {
		if got := domainNames(req); len(got) != 0 {
			t.Fatalf("request %d mounted %v before selection", i, got)
		}
	}
	if got := domainNames(all[5]); !slices.Equal(got, []string{beta.Name}) {
		t.Fatalf("scoped exact query mounted %v", got)
	}
	wantOrder := []string{beta.Name, zeta.Name, alpha.Name}
	if got := domainNames(all[8]); !slices.Equal(got, wantOrder) || executions.Load() != 1 {
		t.Fatalf("ordered admissions=%v, executions=%d", got, executions.Load())
	}
	if all[0].System != all[5].System || !strings.Contains(all[0].System, "- [a] mcp__a__fetch:") ||
		strings.Contains(all[0].System, "alpha usage instructions") || !strings.Contains(all[6].System, "alpha usage instructions") {
		t.Fatal("the catalog changed on admission or disclosed a deferred usage prompt")
	}
	for i, want := range map[int]string{2: "unknown-tool", 4: "invalid-arguments", 8: `"called":"mcp__a__fetch"`} {
		_, content := findLastMessageText(all[i])
		if !strings.Contains(content, want) {
			t.Fatalf("request %d did not contain %q in its last receipt: %s", i, want, content)
		}
	}
	{
		_, rejectedContent := findLastMessageText(all[4])
		var parsed struct {
			Error struct {
				Code    string         `json:"code"`
				Details map[string]any `json:"details"`
			} `json:"error"`
		}
		if err := json.Unmarshal([]byte(rejectedContent), &parsed); err != nil {
			t.Fatalf("decode rejected-batch receipt JSON: %v (raw=%s)", err, rejectedContent)
		}
		if parsed.Error.Code != "invalid-arguments" ||
			parsed.Error.Details["field"] != "names" ||
			parsed.Error.Details["name"] != "missing" {
			t.Fatalf("expected structured search_tools error details in model receipt, got %#v", parsed.Error)
		}
	}
	type receipt struct {
		Tools []struct {
			Name        string
			Description string
		}
		Admitted     []string
		TotalMatched int
	}
	for _, want := range []struct {
		i     int
		first string
		names []string
		total int
	}{
		{1, alpha.Name, []string{}, 3},
		{3, alpha.Name, []string{}, 2},
		{5, beta.Name, []string{beta.Name}, 1},
		{6, zeta.Name, []string{zeta.Name, alpha.Name}, 2},
		{7, zeta.Name, []string{zeta.Name}, 1},
	} {
		_, content := findLastMessageText(all[want.i])
		var got receipt
		if err := json.Unmarshal([]byte(content), &got); err != nil {
			t.Fatalf("request %d has invalid search receipt %q: %v", want.i, content, err)
		}
		if len(got.Tools) == 0 || got.Tools[0].Name != want.first || got.Admitted == nil ||
			!slices.Equal(got.Admitted, want.names) || got.TotalMatched != want.total {
			t.Fatalf("request %d has unexpected search receipt %+v", want.i, got)
		}
		if want.i == 1 && got.Tools[0].Description != strings.Repeat("界", 85) {
			t.Fatal("search result did not retain a bounded UTF-8 description after ranking the full description")
		}
	}
	if err := srv.Close(ctx); err != nil {
		t.Fatal(err)
	}

	reopenRequests := make(chan solarisagent.ModelRequest, 2)
	opts.Protocol = &advFuncProtocol{fn: func(_ context.Context, req solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
		reopenRequests <- req
		return textEvents("reopened", 10, 5), nil
	}}
	reopenedServer, err := solarisagent.CreateAgentServer(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopenedServer.Close(context.Background())
	reopened, err := reopenedServer.OpenSession(ctx, "discovery", solarisagent.OpenSessionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	submit := func(prompt string) solarisagent.ModelRequest {
		t.Helper()
		if _, err := reopened.Submit(ctx, "main", prompt); err != nil {
			t.Fatal(err)
		}
		if err := reopened.WhenIdle(ctx); err != nil {
			t.Fatal(err)
		}
		select {
		case req := <-reopenRequests:
			return req
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return solarisagent.ModelRequest{}
	}
	if req := submit("Check resumed order."); !slices.Equal(domainNames(req), wantOrder) {
		t.Fatalf("reopened order=%v, want %v", domainNames(req), wantOrder)
	}
	if _, err := reopened.SetOverrides(ctx, solarisagent.SessionOverridesPatch{
		ToolGroups: map[string]solarisagent.ToolOverrideState{"a": solarisagent.ToolOverrideDisabled},
	}); err != nil {
		t.Fatal(err)
	}
	if req := submit("Check removed group."); strings.Contains(req.System, "mcp__a__fetch") ||
		!slices.Equal(domainNames(req), wantOrder[:2]) {
		t.Fatalf("disabled group is still visible in tools %v or system prompt %s", domainNames(req), req.System)
	}
}
