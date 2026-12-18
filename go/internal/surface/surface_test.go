package surface

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// ==================== Test Fixtures ====================

func dummyExec(_ context.Context, _ any, _ definitions.ToolContext) (any, error) {
	return map[string]any{"ok": true}, nil
}

func altExec(_ context.Context, _ any, _ definitions.ToolContext) (any, error) {
	return map[string]any{"ok": "alt"}, nil
}

func makeFactoryExec(tag string) definitions.ToolExecuteFn {
	return func(_ context.Context, _ any, _ definitions.ToolContext) (any, error) {
		return map[string]any{"tag": tag}, nil
	}
}

func mustTool(t *testing.T, opts definitions.ToolOptions) *definitions.ToolDefinition {
	t.Helper()
	if opts.Description == "" {
		opts.Description = "Tool " + opts.Name
	}
	if opts.Parameters == nil {
		opts.Parameters = map[string]any{"type": "object"}
	}
	if opts.Execute == nil {
		opts.Execute = dummyExec
	}
	td, err := definitions.DefineTool(opts)
	if err != nil {
		t.Fatalf("DefineTool(%q): %v", opts.Name, err)
	}
	return td
}

func mustProfile(t *testing.T, opts definitions.ProfileOptions) *definitions.ProfileDefinition {
	t.Helper()
	p, err := definitions.DefineProfile(opts)
	if err != nil {
		t.Fatalf("DefineProfile(%q): %v", opts.ID, err)
	}
	return p
}

func baseProvider(id string, models ...map[string]any) map[string]any {
	if len(models) == 0 {
		models = []map[string]any{
			{
				"id":               "m1",
				"contextTokens":    32768,
				"maxOutputTokens":  4096,
				"reasoningEfforts": []any{"low", "medium", "high"},
			},
			{
				"id":               "m2",
				"contextTokens":    65536,
				"maxOutputTokens":  8192,
				"reasoningEfforts": []any{"high"},
			},
		}
	}
	rawModels := make([]any, len(models))
	for i, m := range models {
		rawModels[i] = m
	}
	return map[string]any{
		"id":      id,
		"type":    "chat-completions",
		"baseUrl": "https://example.invalid/v1",
		"auth": map[string]any{
			"scheme":        "bearer",
			"credentialRef": "secret-key",
		},
		"models": rawModels,
	}
}

func u64Ptr(v uint64) *uint64 { return &v }
func u32Ptr(v uint32) *uint32 { return &v }
func intPtr(v int) *int       { return &v }
func boolPtr(v bool) *bool    { return &v }
func strPtr(v string) *string { return &v }
func f64Ptr(v float64) *float64 {
	return &v
}

// ==================== 1. Reentrancy Guard Tests ====================

func TestReentrancyGuardContextAndGoroutineBackstop(t *testing.T) {
	ctx := t.Context()
	if err := CheckNotReentrant(ctx); err != nil {
		t.Fatalf("expected clean ctx, got %v", err)
	}

	// Context token fast path.
	lockedCtx := WithCommitLock(ctx)
	err := CheckNotReentrant(lockedCtx)
	if !errors.IsCode(err, "reentrant-surface-update") {
		t.Fatalf("expected reentrant-surface-update, got %v", err)
	}
	if se, ok := errors.AsServiceError(err); !ok || se.Status != 409 {
		t.Fatalf("expected status 409, got %+v", se)
	}

	// WithoutCommitLock strips lock while keeping cancellation/values.
	type key struct{}
	valCtx := context.WithValue(lockedCtx, key{}, "keep-me")
	unlockedCtx := WithoutCommitLock(valCtx)
	if err := CheckNotReentrant(unlockedCtx); err != nil {
		t.Fatalf("expected unlocked ctx to pass, got %v", err)
	}
	if unlockedCtx.Value(key{}) != "keep-me" {
		t.Fatalf("WithoutCommitLock lost unrelated context value")
	}

	// Goroutine-ID backstop catches context.Background() on same goroutine,
	// while NOT blocking an unrelated concurrent goroutine.
	exit1 := EnterCommitCallbackScope()
	exit2 := EnterCommitCallbackScope() // nested

	if err := CheckNotReentrant(context.Background()); !errors.IsCode(err, "reentrant-surface-update") {
		t.Fatalf("expected goroutine backstop to catch context.Background(), got %v", err)
	}

	otherErrCh := make(chan error, 1)
	go func() {
		otherErrCh <- CheckNotReentrant(context.Background())
	}()
	if otherErr := <-otherErrCh; otherErr != nil {
		t.Fatalf("unrelated goroutine must NOT be blocked by callback scope, got %v", otherErr)
	}

	// Exiting once still keeps nested scope active; idempotent double exit must not underflow.
	exit2()
	exit2()
	if err := CheckNotReentrant(context.Background()); !errors.IsCode(err, "reentrant-surface-update") {
		t.Fatalf("nested scope should still be active after single exit, got %v", err)
	}
	exit1()
	exit1()
	if err := CheckNotReentrant(context.Background()); err != nil {
		t.Fatalf("expected clean state after all exits, got %v", err)
	}
}

// ==================== 2. Snapshot, Canonical Normalization, Shrink & Diff Tests ====================

func TestBuildSurfaceSnapshotValidationAndIsolation(t *testing.T) {
	prov := baseProvider("p")
	tCore := mustTool(t, definitions.ToolOptions{Name: "alpha"})
	tDyn := mustTool(t, definitions.ToolOptions{Name: "dyn_tool", Kind: "mcp"})
	pMain := mustProfile(t, definitions.ProfileOptions{
		ID:           "main",
		Instructions: "sys",
		Models:       definitions.ProfileModelsOptions{Default: "p/m1", Allowed: []string{"p/m1", "p/m2"}},
		Tools:        []string{"alpha"},
	})

	// Unknown defaultProfileId -> 404 profile-not-found.
	_, err := BuildSurfaceSnapshot(BuildSurfaceOptions{
		Providers:        []map[string]any{prov},
		Profiles:         []*definitions.ProfileDefinition{pMain},
		DefaultProfileID: "missing",
		RegisteredTools:  []*definitions.ToolDefinition{tCore},
	})
	if se, ok := errors.AsServiceError(err); !ok || se.Code != "profile-not-found" || se.Status != 404 {
		t.Fatalf("expected 404 profile-not-found, got %v", err)
	}

	// Reserved tool name & conversation_* namespace collision -> 400 reserved-tool-name.
	for _, badName := range []string{"submit_turn_output", "task_board_notice", "conversation_custom_xyz"} {
		_, err := BuildSurfaceSnapshot(BuildSurfaceOptions{
			Providers: []map[string]any{prov},
			Profiles:  []*definitions.ProfileDefinition{mustProfile(t, definitions.ProfileOptions{ID: "main", Models: definitions.ProfileModelsOptions{Default: "p/m1"}})},
			RegisteredTools: []*definitions.ToolDefinition{{
				Name:        badName,
				Description: "bad",
				Parameters:  map[string]any{"type": "object"},
				Execute:     dummyExec,
			}},
		})
		if se, ok := errors.AsServiceError(err); !ok || se.Code != "reserved-tool-name" || se.Status != 400 {
			t.Fatalf("expected 400 reserved-tool-name for %q, got %v", badName, err)
		}
	}

	// Core vs dynamic tool name collision -> 409 tool-name-conflict.
	_, err = BuildSurfaceSnapshot(BuildSurfaceOptions{
		Providers:       []map[string]any{prov},
		Profiles:        []*definitions.ProfileDefinition{pMain},
		RegisteredTools: []*definitions.ToolDefinition{tCore},
		ToolGroups: map[string]definitions.ToolGroupUpdate{
			"mcp:g1": {Tools: []*definitions.ToolDefinition{mustTool(t, definitions.ToolOptions{Name: "alpha"})}},
		},
	})
	if se, ok := errors.AsServiceError(err); !ok || se.Code != "tool-name-conflict" || se.Status != 409 {
		t.Fatalf("expected 409 tool-name-conflict, got %v", err)
	}

	// Profile referencing dynamic group tool in core Profile.Tools -> 400 tool-not-registered.
	pRefDyn := mustProfile(t, definitions.ProfileOptions{
		ID:     "main",
		Models: definitions.ProfileModelsOptions{Default: "p/m1"},
		Tools:  []string{"dyn_tool"},
	})
	_, err = BuildSurfaceSnapshot(BuildSurfaceOptions{
		Providers: []map[string]any{prov},
		Profiles:  []*definitions.ProfileDefinition{pRefDyn},
		ToolGroups: map[string]definitions.ToolGroupUpdate{
			"mcp:g1": {Tools: []*definitions.ToolDefinition{tDyn}},
		},
	})
	if !errors.IsCode(err, "tool-not-registered") {
		t.Fatalf("expected tool-not-registered, got %v", err)
	}

	// Double-gating catches raw mutated ModelRetry & ContextOptions.
	badRetry := CloneProfile(pMain)
	badRetry.Limits.ModelRetry = &definitions.ModelRetryOptions{MaxAttempts: u32Ptr(99)}
	if _, err := BuildSurfaceSnapshot(BuildSurfaceOptions{
		Providers:       []map[string]any{prov},
		Profiles:        []*definitions.ProfileDefinition{badRetry},
		RegisteredTools: []*definitions.ToolDefinition{tCore},
	}); !errors.IsCode(err, "invalid-profile") {
		t.Fatalf("expected invalid-profile on bad modelRetry, got %v", err)
	}

	// Build valid snapshot and verify mutation isolation!
	snap, err := BuildSurfaceSnapshot(BuildSurfaceOptions{
		Providers:       []map[string]any{prov},
		Profiles:        []*definitions.ProfileDefinition{pMain},
		RegisteredTools: []*definitions.ToolDefinition{tCore},
		ToolGroups: map[string]definitions.ToolGroupUpdate{
			"mcp:g1": {Tools: []*definitions.ToolDefinition{tDyn}},
		},
	})
	if err != nil {
		t.Fatalf("BuildSurfaceSnapshot: %v", err)
	}
	// Mutate caller inputs after construction.
	prov["baseUrl"] = "https://corrupted.invalid"
	pMain.Instructions = "corrupted"
	tCore.Description = "corrupted"
	// Mutate returned clones.
	clonedProfs := snap.CloneProfilesSorted()
	clonedProfs[0].Instructions = "mutated-clone"
	clonedProvs := snap.CloneProviders()
	clonedProvs[0]["baseUrl"] = "https://mutated-clone.invalid"
	md := snap.ModelDefaults()
	md.DefaultProfileID = "hacked"
	md.Profiles["main"] = ProfileModelDefaults{ProfileID: "hacked"}

	if snap.ProviderMap["p"]["baseUrl"] != "https://example.invalid/v1" {
		t.Fatalf("provider mutated inside snapshot")
	}
	if snap.ProfileMap["main"].Instructions != "sys" {
		t.Fatalf("profile mutated inside snapshot")
	}
	if snap.CoreTools["alpha"].Description != "Tool alpha" {
		t.Fatalf("tool mutated inside snapshot")
	}
	if snap.ModelDefaults().DefaultProfileID != "main" {
		t.Fatalf("ModelDefaults cache mutated")
	}
}

func TestCanonicalNormalizationHeaderCaseAndCallableHotSwap(t *testing.T) {
	makeProv := func(hdrName, authHdr string) map[string]any {
		return map[string]any{
			"id":      "p",
			"type":    "chat-completions",
			"baseUrl": "https://example.invalid/v1",
			"endpoint": map[string]any{
				"headers": map[string]any{hdrName: "v1"},
			},
			"auth": map[string]any{
				"scheme":        "x-api-key",
				"credentialRef": "k",
				"header":        authHdr,
			},
			"models": []any{
				map[string]any{
					"id":              "m1",
					"contextTokens":   32768,
					"maxOutputTokens": 4096,
					"endpoint": map[string]any{
						"headers": map[string]any{"X-Model-Trace": "yes"},
					},
				},
			},
		}
	}

	toolV1 := mustTool(t, definitions.ToolOptions{Name: "echo", Execute: makeFactoryExec("v1")})
	profOmitted := mustProfile(t, definitions.ProfileOptions{
		ID:     "main",
		Models: definitions.ProfileModelsOptions{Default: "p/m1"},
		Tools:  []string{"echo"},
		Delegation: &definitions.DelegationOptions{
			MaxOpenChildren: 2,
		},
	})

	snap1, err := BuildSurfaceSnapshot(BuildSurfaceOptions{
		Generation:      1,
		Providers:       []map[string]any{makeProv("X-Custom-Header", "X-Custom-Key")},
		Profiles:        []*definitions.ProfileDefinition{profOmitted},
		RegisteredTools: []*definitions.ToolDefinition{toolV1},
	})
	if err != nil {
		t.Fatalf("snap1: %v", err)
	}

	// Same provider with lowercase headers + explicit defaults for modelRetry, context, delegation.allowConfigure=false,
	// AND same tool pointer -> Changed == false AND CallbacksChanged == false!
	profExplicitDefaults := mustProfile(t, definitions.ProfileOptions{
		ID:     "main",
		Models: definitions.ProfileModelsOptions{Default: "p/m1"},
		Tools:  []string{"echo"},
		Delegation: &definitions.DelegationOptions{
			MaxOpenChildren: 2,
			AllowConfigure:  boolPtr(false),
		},
		Context: &definitions.ContextOptions{
			ToolOutputContextRatio: f64Ptr(definitions.DefaultToolOutputContextRatio),
			MaxToolOutputBytes:     intPtr(definitions.MaxToolOutputBytes),
		},
		Limits: definitions.ProfileLimits{
			ModelRetry: &definitions.ModelRetryOptions{
				MaxAttempts:      u32Ptr(definitions.DefaultModelRetryMaxAttempts),
				InitialDelayMS:   u64Ptr(definitions.DefaultModelRetryInitialDelayMS),
				MaxDelayMS:       u64Ptr(definitions.DefaultModelRetryMaxDelayMS),
				RetryOnMidStream: boolPtr(definitions.DefaultModelRetryOnMidStream),
			},
		},
	})
	provLower := makeProv("x-custom-header", "x-custom-key")
	provLower["models"].([]any)[0].(map[string]any)["endpoint"].(map[string]any)["headers"] = map[string]any{"x-model-trace": "yes"}

	snap2, err := BuildSurfaceSnapshot(BuildSurfaceOptions{
		Generation:      1,
		Providers:       []map[string]any{provLower},
		Profiles:        []*definitions.ProfileDefinition{profExplicitDefaults},
		RegisteredTools: []*definitions.ToolDefinition{toolV1},
		Prev:            snap1,
	})
	if err != nil {
		t.Fatalf("snap2: %v", err)
	}
	diffNoop := DiffSnapshots(snap1, snap2)
	if diffNoop.Changed || diffNoop.CallbacksChanged || diffNoop.NextGeneration != 1 || len(diffNoop.RetiredToolNames) != 0 {
		t.Fatalf("expected pure no-op diff on header-case/default-normalization, got %+v", diffNoop)
	}

	// Callable-only hot swap (same canonical descriptor, new factory closure!) -> Changed: false,
	// preserves Generation, CallbacksChanged: true, returns retired tool key & drains tracker!
	toolV2 := mustTool(t, definitions.ToolOptions{Name: "echo", Execute: makeFactoryExec("v2")})
	snap3, err := BuildSurfaceSnapshot(BuildSurfaceOptions{
		Generation:      1,
		Providers:       []map[string]any{provLower},
		Profiles:        []*definitions.ProfileDefinition{profExplicitDefaults},
		RegisteredTools: []*definitions.ToolDefinition{toolV2},
		Prev:            snap2,
	})
	if err != nil {
		t.Fatalf("snap3: %v", err)
	}
	diffSwap := DiffSnapshots(snap2, snap3)
	if diffSwap.Changed {
		t.Fatalf("callable-only swap must have Changed == false")
	}
	if !diffSwap.CallbacksChanged {
		t.Fatalf("callable-only swap must detect CallbacksChanged == true")
	}
	if diffSwap.NextGeneration != 1 {
		t.Fatalf("callable-only swap must preserve Generation 1, got %d", diffSwap.NextGeneration)
	}
	if !slices.Equal(diffSwap.RetiredToolNames, []string{"echo"}) {
		t.Fatalf("expected retired [echo], got %v", diffSwap.RetiredToolNames)
	}

	// Verify InFlightToolTracker drains lease started on snap1 across snap2 (token preserved!) -> snap3.
	tracker := NewInFlightToolTracker()
	lease := tracker.Register("echo", snap1.ToolExecToken("echo"))
	retiredCh := tracker.RetireMatching(diffSwap.RetiredToolTargets)
	select {
	case <-retiredCh:
		t.Fatalf("retired channel closed while lease still active")
	default:
	}
	lease.Release()
	select {
	case <-retiredCh:
	case <-time.After(time.Second):
		t.Fatalf("retired channel did not close after lease release")
	}
}

func TestIsSurfaceShrunkCoversAllDimensionsIncludingReasoningEfforts(t *testing.T) {
	settleFn := func(_ context.Context, _ definitions.TurnSettleContext) (definitions.SettleDecision, error) {
		return definitions.SettleDecision{Action: definitions.SettleActionSettle}, nil
	}
	build := func(models []map[string]any, allowed []string, instPresets map[string]string, settlePresets map[string]definitions.SettlePolicyFn, extraProfile bool) *HostSurfaceSnapshot {
		profs := []*definitions.ProfileDefinition{
			mustProfile(t, definitions.ProfileOptions{
				ID:                 "main",
				Models:             definitions.ProfileModelsOptions{Default: "p/m1", Allowed: allowed},
				InstructionPresets: instPresets,
				Completion:         definitions.CompletionPolicy{Mode: definitions.CompletionModeOpen, SettlePresets: settlePresets},
			}),
		}
		if extraProfile {
			profs = append(profs, mustProfile(t, definitions.ProfileOptions{
				ID:     "helper",
				Models: definitions.ProfileModelsOptions{Default: "p/m1"},
			}))
		}
		snap, err := BuildSurfaceSnapshot(BuildSurfaceOptions{
			Providers: []map[string]any{baseProvider("p", models...)},
			Profiles:  profs,
		})
		if err != nil {
			t.Fatalf("build: %v", err)
		}
		return snap
	}

	m1Full := map[string]any{"id": "m1", "contextTokens": 32768, "maxOutputTokens": 4096, "reasoningEfforts": []any{"low", "medium", "high"}}
	m1Narrow := map[string]any{"id": "m1", "contextTokens": 32768, "maxOutputTokens": 4096, "reasoningEfforts": []any{"low", "medium"}}
	m2 := map[string]any{"id": "m2", "contextTokens": 32768, "maxOutputTokens": 4096}
	m3 := map[string]any{"id": "m3", "contextTokens": 32768, "maxOutputTokens": 4096}

	base := build([]map[string]any{m1Full, m2}, []string{"p/m1", "p/m2"}, map[string]string{"concise": "be brief"}, map[string]definitions.SettlePolicyFn{"strict_s": settleFn}, true)

	// Purely additive -> false!
	additive := build([]map[string]any{m1Full, m2, m3}, []string{"p/m1", "p/m2", "p/m3"}, map[string]string{"concise": "be brief", "verbose": "more"}, map[string]definitions.SettlePolicyFn{"strict_s": settleFn, "s2": settleFn}, true)
	if IsSurfaceShrunk(base, additive) {
		t.Fatalf("purely additive update must NOT be considered shrunk")
	}

	// Narrowed reasoningEfforts on same-key model -> true!
	narrowEff := build([]map[string]any{m1Narrow, m2}, []string{"p/m1", "p/m2"}, map[string]string{"concise": "be brief"}, map[string]definitions.SettlePolicyFn{"strict_s": settleFn}, true)
	if !IsSurfaceShrunk(base, narrowEff) {
		t.Fatalf("narrowed reasoningEfforts on same-key model MUST mark shrunk")
	}

	// Removed profile -> true!
	noHelper := build([]map[string]any{m1Full, m2}, []string{"p/m1", "p/m2"}, map[string]string{"concise": "be brief"}, map[string]definitions.SettlePolicyFn{"strict_s": settleFn}, false)
	if !IsSurfaceShrunk(base, noHelper) {
		t.Fatalf("removed profile MUST mark shrunk")
	}

	// Narrowed models.allowed -> true!
	narrowAllowed := build([]map[string]any{m1Full, m2}, []string{"p/m1"}, map[string]string{"concise": "be brief"}, map[string]definitions.SettlePolicyFn{"strict_s": settleFn}, true)
	if !IsSurfaceShrunk(base, narrowAllowed) {
		t.Fatalf("narrowed models.allowed MUST mark shrunk")
	}

	// Removed instruction preset -> true!
	noInst := build([]map[string]any{m1Full, m2}, []string{"p/m1", "p/m2"}, nil, map[string]definitions.SettlePolicyFn{"strict_s": settleFn}, true)
	if !IsSurfaceShrunk(base, noInst) {
		t.Fatalf("removed instruction preset MUST mark shrunk")
	}

	// Removed settle preset -> true!
	noSettle := build([]map[string]any{m1Full, m2}, []string{"p/m1", "p/m2"}, map[string]string{"concise": "be brief"}, nil, true)
	if !IsSurfaceShrunk(base, noSettle) {
		t.Fatalf("removed settle preset MUST mark shrunk")
	}
}

// ==================== 3. ModelDefaults & 3-Tier ResolveFallbackEffort Tests ====================

func TestModelDefaultsSnapshotAndThreeTierFallbackEffort(t *testing.T) {
	prov := baseProvider("p",
		map[string]any{"id": "multi", "contextTokens": 32768, "maxOutputTokens": 4096, "reasoningEfforts": []any{"low", "medium", "high"}},
		map[string]any{"id": "sole", "contextTokens": 32768, "maxOutputTokens": 4096, "reasoningEfforts": []any{"low"}},
		map[string]any{"id": "none", "contextTokens": 32768, "maxOutputTokens": 4096},
	)
	pTier1 := mustProfile(t, definitions.ProfileOptions{
		ID:     "p_tier1",
		Models: definitions.ProfileModelsOptions{Default: "p/multi", DefaultEffort: "high"},
	})
	pTier2 := mustProfile(t, definitions.ProfileOptions{
		ID:     "p_tier2",
		Models: definitions.ProfileModelsOptions{Default: "p/sole"},
	})
	pTier3Multi := mustProfile(t, definitions.ProfileOptions{
		ID:     "p_tier3_multi",
		Models: definitions.ProfileModelsOptions{Default: "p/multi"},
	})
	pTier3None := mustProfile(t, definitions.ProfileOptions{
		ID:     "p_tier3_none",
		Models: definitions.ProfileModelsOptions{Default: "p/none"},
	})

	snap, err := BuildSurfaceSnapshot(BuildSurfaceOptions{
		Generation: 3,
		Providers:  []map[string]any{prov},
		Profiles:   []*definitions.ProfileDefinition{pTier1, pTier2, pTier3Multi, pTier3None},
	})
	if err != nil {
		t.Fatalf("BuildSurfaceSnapshot: %v", err)
	}

	md := snap.ModelDefaults()
	if md.Generation != 3 || md.DefaultProfileID != "p_tier1" {
		t.Fatalf("unexpected header: %+v", md)
	}
	if md.Profiles["p_tier1"].FallbackEffort == nil || *md.Profiles["p_tier1"].FallbackEffort != "high" {
		t.Fatalf("Tier 1 fallbackEffort want high, got %v", md.Profiles["p_tier1"].FallbackEffort)
	}
	// Tier 2: single supported effort -> fallbackEffort = "low", while defaultEffort remains nil!
	if md.Profiles["p_tier2"].DefaultEffort != nil {
		t.Fatalf("Tier 2 defaultEffort must remain nil (never auto-bind on birth)")
	}
	if md.Profiles["p_tier2"].FallbackEffort == nil || *md.Profiles["p_tier2"].FallbackEffort != "low" {
		t.Fatalf("Tier 2 fallbackEffort want low, got %v", md.Profiles["p_tier2"].FallbackEffort)
	}
	// Tier 3: >1 efforts and no defaultEffort -> fallbackEffort = nil!
	if md.Profiles["p_tier3_multi"].FallbackEffort != nil {
		t.Fatalf("Tier 3 multi-effort without defaultEffort must return nil, got %q", *md.Profiles["p_tier3_multi"].FallbackEffort)
	}
	if md.Profiles["p_tier3_none"].FallbackEffort != nil {
		t.Fatalf("Tier 3 zero-effort must return nil")
	}

	// JSON marshaling emits "fallbackEffort" (zero legacy alias) and leaks zero secrets!
	raw, err := json.Marshal(md)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	text := string(raw)
	if !strings.Contains(text, `"fallbackEffort"`) {
		t.Fatalf("expected fallbackEffort key in JSON: %s", text)
	}
	for _, forbidden := range []string{"secret-key", "example.invalid", "authorization", "effectiveEffort"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("forbidden string %q leaked into ModelDefaultsSnapshot JSON: %s", forbidden, text)
		}
	}
}

// ==================== 4. BindingFallbackPolicy Tests ====================

func TestBindingFallbackAllThreeModesPanicAndReentrancy(t *testing.T) {
	prov := baseProvider("p",
		map[string]any{"id": "m1", "contextTokens": 32768, "maxOutputTokens": 2048, "reasoningEfforts": []any{"low", "medium"}},
		map[string]any{"id": "m2", "contextTokens": 32768, "maxOutputTokens": 4096, "reasoningEfforts": []any{"low"}},
	)
	prof := mustProfile(t, definitions.ProfileOptions{
		ID:     "main",
		Models: definitions.ProfileModelsOptions{Default: "p/m1", Allowed: []string{"p/m1", "p/m2"}},
	})
	snap, err := BuildSurfaceSnapshot(BuildSurfaceOptions{
		Providers: []map[string]any{prov},
		Profiles:  []*definitions.ProfileDefinition{prof},
	})
	if err != nil {
		t.Fatalf("snap: %v", err)
	}

	// 1. Built-in Fallback on removed model: falls back to default p/m1, clamps maxOutputTokens 9000 -> 2048, effort -> nil (multi-effort no default).
	staleModelBinding := map[string]any{"model": "p/removed", "effort": "high", "maxOutputTokens": uint64(9000)}
	res, err := ResolveBindingWithFallback(snap, DefaultBindingFallbackPolicy(), PhaseSurfaceUpdate, "s1", "main", prof, staleModelBinding)
	if err != nil {
		t.Fatalf("fallback failed: %v", err)
	}
	if res.Model != "p/m1" || res.Effort != nil || res.StoredMaxOutputTokens == nil || *res.StoredMaxOutputTokens != 2048 {
		t.Fatalf("unexpected fallback result: %+v", res)
	}
	if res.FallbackReason == nil || *res.FallbackReason != ReasonModelUnavailable {
		t.Fatalf("expected model-unavailable reason, got %v", res.FallbackReason)
	}

	// Built-in Fallback on unsupported effort on single-effort model p/m2: keeps p/m2, picks sole effort "low".
	staleEffortBinding := map[string]any{"model": "p/m2", "effort": "xhigh"}
	res2, err := ResolveBindingWithFallback(snap, DefaultBindingFallbackPolicy(), PhaseExecution, "s1", "main", prof, staleEffortBinding)
	if err != nil {
		t.Fatalf("effort fallback failed: %v", err)
	}
	if res2.Model != "p/m2" || res2.Effort == nil || *res2.Effort != "low" || *res2.FallbackReason != ReasonEffortUnsupported {
		t.Fatalf("unexpected effort fallback result: %+v", res2)
	}

	// 2. Strict mode returns phase-accurate error codes.
	for _, tc := range []struct {
		phase   BindingFallbackPhase
		binding map[string]any
		code    string
		status  int
	}{
		{PhaseSurfaceUpdate, staleModelBinding, "model-in-use", 409},
		{PhaseSurfaceUpdate, staleEffortBinding, "effort-in-use", 409},
		{PhaseRebind, staleModelBinding, "invalid-model", 400},
		{PhaseRebind, staleEffortBinding, "effort-not-allowed", 400},
		{PhaseExecution, staleModelBinding, "implementation-incompatible", 409},
		{PhaseOpen, staleEffortBinding, "implementation-incompatible", 409},
	} {
		_, err := ResolveBindingWithFallback(snap, StrictBindingFallbackPolicy(), tc.phase, "s1", "main", prof, tc.binding)
		se, ok := errors.AsServiceError(err)
		if !ok || se.Code != tc.code || se.Status != tc.status {
			t.Fatalf("Strict phase=%s: want %d %s, got %v", tc.phase, tc.status, tc.code, err)
		}
	}

	// 3. Custom mode: explicit override + reentrancy guard catches context.Background()!
	var reentrantErr error
	customOK := CustomBindingFallbackPolicy(func(fbCtx BindingFallbackContext) (BindingFallbackDecision, error) {
		reentrantErr = CheckNotReentrant(context.Background())
		if fbCtx.LiveDefaults == nil || fbCtx.LiveDefaults.DefaultProfileID != "main" {
			t.Errorf("expected LiveDefaults in custom callback")
		}
		return FallbackDecision().WithModel("p/m1").WithEffort("medium").WithMaxOutputTokens(1024), nil
	})
	res3, err := ResolveBindingWithFallback(snap, customOK, PhaseSurfaceUpdate, "s1", "main", prof, staleModelBinding)
	if err != nil {
		t.Fatalf("custom fallback failed: %v", err)
	}
	if !errors.IsCode(reentrantErr, "reentrant-surface-update") {
		t.Fatalf("custom callback must run inside goroutine-ID reentrancy scope, got %v", reentrantErr)
	}
	if res3.Model != "p/m1" || res3.Effort == nil || *res3.Effort != "medium" || *res3.StoredMaxOutputTokens != 1024 {
		t.Fatalf("unexpected custom result: %+v", res3)
	}

	// 4. Custom mode panic recovery -> 400 invalid-fallback-binding AND cleans up reentrancy scope!
	customPanic := CustomBindingFallbackPolicy(func(_ BindingFallbackContext) (BindingFallbackDecision, error) {
		panic("boom")
	})
	_, err = ResolveBindingWithFallback(snap, customPanic, PhaseExecution, "s1", "main", prof, staleModelBinding)
	if se, ok := errors.AsServiceError(err); !ok || se.Code != "invalid-fallback-binding" || se.Status != 400 {
		t.Fatalf("expected 400 invalid-fallback-binding on panic, got %v", err)
	}
	if err := CheckNotReentrant(context.Background()); err != nil {
		t.Fatalf("reentrancy scope leaked after panic recovery: %v", err)
	}

	// 5. Custom illegal model -> 400 invalid-fallback-binding, and PhaseOpen integrity marks compatible=false!
	customBad := CustomBindingFallbackPolicy(func(_ BindingFallbackContext) (BindingFallbackDecision, error) {
		return FallbackDecision().WithModel("p/nonexistent"), nil
	})
	_, err = ResolveBindingWithFallback(snap, customBad, PhaseSurfaceUpdate, "s1", "main", prof, staleModelBinding)
	if !errors.IsCode(err, "invalid-fallback-binding") {
		t.Fatalf("expected invalid-fallback-binding, got %v", err)
	}

	branchRecords := map[string]any{
		records.SessionMetaKey: map[string]any{"rootProfileId": "main"},
		"conversation:main": map[string]any{
			"conversationId": "main",
			"profileKey":     "main",
			"lifecycle":      "idle",
			"activeBinding":  staleModelBinding,
		},
	}
	report := CheckActiveBranchReferentialIntegrity(branchRecords, snap, customBad, "s1", PhaseOpen)
	if report.IsOK() || len(report.InvalidFallbackBindings) != 1 {
		t.Fatalf("PhaseOpen must mark report incompatible with invalidFallbackBindings, got %+v", report)
	}
}

// ==================== 5. Skill Parser & Live SkillLoader Tests ====================

func TestParseSkillMarkdownBOMCRLFBlockScalarMetadataAndAllowedTools(t *testing.T) {
	raw := "\xEF\xBB\xBF---\r\n" +
		"name: jvm-audit\r\n" +
		"description: |\r\n" +
		"  Use this skill when: auditing JVM.\r\n" +
		"  ---\r\n" +
		"  Still inside description!\r\n" +
		"license: 'MIT ''custom'''\r\n" +
		"compatibility: \"Requires JDK >= 17\\nLinux/macOS\"\r\n" +
		"metadata:\r\n" +
		"  author: alice\r\n" +
		"  tier: \"prod\"\r\n" +
		"  active: yes\r\n" +
		"allowed-tools: Bash(git status) Read Write(src/*.go)\r\n" +
		"---\r\n" +
		"# JVM Audit\r\n" +
		"Check bytecode.\r\n"

	res, err := ParseSkillMarkdown([]byte(raw), definitions.ParseSkillOptions{})
	if err != nil {
		t.Fatalf("ParseSkillMarkdown err: %v", err)
	}
	if len(res.Diagnostics) != 0 {
		t.Fatalf("unexpected diagnostics: %+v", res.Diagnostics)
	}
	sk := res.Skill
	if sk == nil {
		t.Fatalf("expected parsed skill")
	}
	if sk.Name != "jvm-audit" {
		t.Fatalf("name = %q", sk.Name)
	}
	if !strings.Contains(sk.Description, "\n---\nStill inside description!") {
		t.Fatalf("block scalar indented --- broke frontmatter: %q", sk.Description)
	}
	if sk.License != "MIT 'custom'" {
		t.Fatalf("license = %q", sk.License)
	}
	if sk.Metadata["author"] != "alice" || sk.Metadata["tier"] != "prod" || sk.Metadata["active"] != "yes" {
		t.Fatalf("metadata = %+v", sk.Metadata)
	}
	if !slices.Equal(sk.AllowedTools, []string{"Bash(git status)", "Read", "Write(src/*.go)"}) {
		t.Fatalf("allowed-tools = %v", sk.AllowedTools)
	}
	if sk.Body != "# JVM Audit\nCheck bytecode." {
		t.Fatalf("body = %q", sk.Body)
	}

	// Non-scalar metadata rejected with invalid-metadata (warning in lenient keeping good keys, error in strict).
	badMeta := "---\nname: test\ndescription: ok\nmetadata:\n  nested:\n    a: 1\n  flow: [1, 2]\n  good: yes\n---\nBody\n"
	rLenient, _ := ParseSkillMarkdown([]byte(badMeta), definitions.ParseSkillOptions{Validation: definitions.SkillValidationLenient})
	if rLenient.Skill == nil || rLenient.Skill.Metadata["good"] != "yes" {
		t.Fatalf("lenient should keep good metadata key, got %+v", rLenient)
	}
	rStrict, _ := ParseSkillMarkdown([]byte(badMeta), definitions.ParseSkillOptions{Validation: definitions.SkillValidationStrict})
	if rStrict.Skill != nil {
		t.Fatalf("strict must reject non-scalar metadata")
	}

	// Body byte limit enforcement.
	oversized := "---\nname: big\ndescription: ok\n---\n" + strings.Repeat("a", definitions.MaxSkillBodyBytes+1)
	rBig, _ := ParseSkillMarkdown([]byte(oversized), definitions.ParseSkillOptions{})
	if rBig.Skill != nil {
		t.Fatalf("body > MaxSkillBodyBytes must be rejected")
	}
}

func TestParseSkillDirCaseSensitiveAndZeroSymlinksAndResources(t *testing.T) {
	tmp := t.TempDir()

	// Exact case-sensitive "SKILL.md" check (even on macOS APFS case-insensitive FS!).
	lowerDir := filepath.Join(tmp, "lower-only")
	if err := os.MkdirAll(lowerDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(lowerDir, "skill.md"), []byte("---\nname: lower-only\ndescription: nope\n---\nBody\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	rLower, err := ParseSkillDir(lowerDir, definitions.ParseSkillOptions{})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if rLower.Skill != nil {
		t.Fatalf("lowercase skill.md MUST NOT match exact SKILL.md")
	}

	// Real skill dir with 4 resource kinds + symlinked resource + truncation.
	skDir := filepath.Join(tmp, "audit")
	for _, sub := range []string{"scripts", "references", "assets", "extra"} {
		if err := os.MkdirAll(filepath.Join(skDir, sub), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(skDir, "SKILL.md"), []byte("---\nname: audit\ndescription: Audit skill\n---\nDo audit.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(skDir, "scripts", "run.sh"), []byte("#!/bin/sh\n"), 0o644)
	_ = os.WriteFile(filepath.Join(skDir, "references", "doc.md"), []byte("# Doc\n"), 0o644)
	_ = os.WriteFile(filepath.Join(skDir, "assets", "logo.txt"), []byte("logo"), 0o644)
	_ = os.WriteFile(filepath.Join(skDir, "extra", "notes.txt"), []byte("notes"), 0o644)

	outside := filepath.Join(tmp, "secret.txt")
	_ = os.WriteFile(outside, []byte("secret"), 0o644)
	_ = os.Symlink(outside, filepath.Join(skDir, "references", "leak.md"))

	// Symlinked skill dir itself -> 400 invalid-skill.
	symDir := filepath.Join(tmp, "sym-audit")
	_ = os.Symlink(skDir, symDir)
	if _, err := ParseSkillDir(symDir, definitions.ParseSkillOptions{}); !errors.IsCode(err, "invalid-skill") {
		t.Fatalf("symlinked skill dir must return invalid-skill, got %v", err)
	}

	res, err := ParseSkillDir(skDir, definitions.ParseSkillOptions{MaxResourcesPerSkill: 3})
	if err != nil {
		t.Fatalf("ParseSkillDir: %v", err)
	}
	if res.Skill == nil {
		t.Fatalf("expected parsed dir skill, diags: %+v", res.Diagnostics)
	}
	if !res.Skill.ResourcesTruncated || len(res.Skill.Resources) != 3 {
		t.Fatalf("expected truncated 3 resources, got len=%d truncated=%v", len(res.Skill.Resources), res.Skill.ResourcesTruncated)
	}
	// Verify symlink was skipped with warning and NEVER appears in resources.
	sawSymWarn := false
	for _, d := range res.Diagnostics {
		if d.Code == "symlink-skipped" {
			sawSymWarn = true
		}
	}
	if !sawSymWarn {
		t.Fatalf("expected symlink-skipped warning diagnostic")
	}
	for _, r := range res.Skill.Resources {
		if strings.Contains(r.Path, "leak.md") {
			t.Fatalf("symlinked resource leaked into resource list")
		}
	}
}

type barrierSkillSink struct {
	entered   chan struct{}
	release   chan struct{}
	applied   atomic.Int32
	gen       uint64
	changed   bool
	enterOnce sync.Once
}

func (b *barrierSkillSink) ApplySkills(_ context.Context, _ []definitions.SkillDefinition) (SkillSurfaceApplyResult, error) {
	if b.entered != nil {
		b.enterOnce.Do(func() { close(b.entered) })
	}
	if b.release != nil {
		<-b.release
	}
	b.applied.Add(1)
	return SkillSurfaceApplyResult{Changed: b.changed, Generation: b.gen}, nil
}

func TestSkillLoaderLiveWatchSingleflightBindAndClose(t *testing.T) {
	ctx := t.Context()

	// PollIntervalMS < 50 -> 400 invalid-server-config.
	if _, err := CreateSkillLoader(SkillLoaderOptions{
		Watch: SkillWatchOptions{Enabled: true, PollIntervalMS: u64Ptr(10)},
	}); !errors.IsCode(err, "invalid-server-config") {
		t.Fatalf("expected invalid-server-config for pollIntervalMs < 50, got %v", err)
	}

	root := filepath.Join(t.TempDir(), "skills")
	skDir := filepath.Join(root, "team", "alpha")
	if err := os.MkdirAll(skDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(skDir, "SKILL.md"), []byte("---\nname: alpha\ndescription: V1\n---\nBODY_V1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	reloadEvents := make(chan SkillReloadEvent, 16)
	loader, err := CreateSkillLoader(SkillLoaderOptions{
		Roots: []string{root},
		StaticSkills: []definitions.SkillDefinition{{
			ID:          "static/pinned",
			Description: "Static skill",
			Body:        "STATIC_BODY",
		}},
		Watch: SkillWatchOptions{
			Enabled:        true,
			PollIntervalMS: u64Ptr(50),
			DebounceMS:     u64Ptr(50),
		},
		OnReload: func(ev SkillReloadEvent) {
			reloadEvents <- ev
			// Panic in user callback MUST be safely recovered!
			panic("observer boom")
		},
	})
	if err != nil {
		t.Fatalf("CreateSkillLoader: %v", err)
	}
	defer func() { _ = loader.Close(context.Background()) }()

	if def, ok := loader.Get("team/alpha"); !ok || def.Body != "BODY_V1" {
		t.Fatalf("initial load failed: %+v %v", def, ok)
	}
	if def, ok := loader.Get("static/pinned"); !ok || def.Body != "STATIC_BODY" {
		t.Fatalf("static skill missing: %+v %v", def, ok)
	}

	// Edit SKILL.md on disk and wait for debounced watcher to fire OnReload!
	time.Sleep(20 * time.Millisecond)
	if err := os.WriteFile(filepath.Join(skDir, "SKILL.md"), []byte("---\nname: alpha\ndescription: V2\n---\nBODY_V2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	select {
	case ev := <-reloadEvents:
		if !ev.Changed || !slices.Equal(ev.Updated, []string{"team/alpha"}) {
			t.Fatalf("unexpected watcher reload event: %+v", ev)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("watcher did not trigger reload on SKILL.md edit")
	}

	// Bind + double-bind rejection + reentrant reload rejection + singleflight coalescing + close racing succeeded sink!
	sink := &barrierSkillSink{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		gen:     42,
		changed: true,
	}
	snapOnBind, err := loader.Bind(sink)
	if err != nil || len(snapOnBind) != 2 {
		t.Fatalf("Bind failed: len=%d err=%v", len(snapOnBind), err)
	}
	if _, err := loader.Bind(sink); !errors.IsCode(err, "invalid-server-config") {
		t.Fatalf("double Bind must fail with invalid-server-config, got %v", err)
	}

	if err := os.WriteFile(filepath.Join(skDir, "SKILL.md"), []byte("---\nname: alpha\ndescription: V3\n---\nBODY_V3\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	var r1 *SkillReloadResult
	var err1 error
	wg.Add(1)
	go func() {
		defer wg.Done()
		r1, err1 = loader.Reload(ctx)
	}()

	<-sink.entered

	// Reentrant Reload from inside a commit lock MUST fail fast with 409 without deadlocking!
	if _, err := loader.Reload(WithCommitLock(ctx)); !errors.IsCode(err, "reentrant-surface-update") {
		t.Fatalf("reentrant Reload must fail fast with 409, got %v", err)
	}

	// Start concurrent Close while sink.ApplySkills is in flight.
	closeDone := make(chan error, 1)
	go func() {
		closeDone <- loader.Close(ctx)
	}()
	time.Sleep(20 * time.Millisecond)

	// Allow sink.ApplySkills to succeed!
	close(sink.release)
	wg.Wait()
	if err := <-closeDone; err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if err1 != nil || r1 == nil || !r1.Changed || r1.Generation == nil || *r1.Generation != 42 {
		t.Fatalf("reload racing succeeded sink failed: res=%+v err=%v", r1, err1)
	}
	if def, ok := loader.Get("team/alpha"); !ok || def.Body != "BODY_V3" {
		t.Fatalf("post-close frozen snapshot must commit already-applied V3, got %+v", def)
	}

	// Reload after Close -> 503 loader-closed.
	if _, err := loader.Reload(ctx); !errors.IsCode(err, "loader-closed") {
		t.Fatalf("Reload after Close must return 503 loader-closed, got %v", err)
	}
	// Bind after Close -> 400 invalid-server-config.
	if _, err := loader.Bind(sink); !errors.IsCode(err, "invalid-server-config") {
		t.Fatalf("Bind after Close must return invalid-server-config, got %v", err)
	}
}

// ==================== 6. ToolPool Evaluation, 4-Segment Order & 3-Tier Sticky Mounting Tests ====================

func TestEvaluateConversationToolsOverridesFourSegmentsAndStickyDelegation(t *testing.T) {
	if !MatchGroupPattern("mcp:github", "mcp:*") || MatchGroupPattern("default", "*") {
		t.Fatalf("MatchGroupPattern mismatch")
	}

	prov := baseProvider("p")
	tCoreB := mustTool(t, definitions.ToolOptions{Name: "core_b"})
	tCoreA := mustTool(t, definitions.ToolOptions{Name: "core_a"})
	tCoreDef := mustTool(t, definitions.ToolOptions{Name: "core_def"})
	tDynEager := mustTool(t, definitions.ToolOptions{Name: "dyn_eager", Kind: "mcp", Delivery: definitions.ToolDeliveryEager})
	tDynDef1 := mustTool(t, definitions.ToolOptions{Name: "dyn_def_1", Kind: "mcp"})
	tDynDef2 := mustTool(t, definitions.ToolOptions{Name: "dyn_def_2", Kind: "mcp"})
	tStandby := mustTool(t, definitions.ToolOptions{Name: "standby_tool", Kind: "mcp", Delivery: definitions.ToolDeliveryEager})
	tOutside := mustTool(t, definitions.ToolOptions{Name: "outside_tool", Kind: "custom"})

	prof := mustProfile(t, definitions.ProfileOptions{
		ID:            "main",
		Models:        definitions.ProfileModelsOptions{Default: "p/m1"},
		Tools:         []string{"core_b", "core_a", "core_def"}, // intentional reverse alpha to verify declaration order!
		DeferredTools: []string{"core_def"},
		ToolPool: &definitions.ToolPoolConfig{
			Mode:            definitions.ToolPoolDynamic,
			Groups:          []string{"mcp:*"},
			DynamicDelivery: definitions.ToolDeliveryDeferred,
			Discovery:       definitions.ToolDiscoveryAuto,
		},
		Completion: definitions.CompletionPolicy{
			Mode:         definitions.CompletionModeStrict,
			OutputSchema: map[string]any{"type": "object"},
		},
		Delegation: &definitions.DelegationOptions{
			AllowedProfiles: []string{"main"},
			MaxDepth:        2,
			MaxOpenChildren: 2,
			AllowConfigure:  boolPtr(true),
		},
		Knowledge: &definitions.KnowledgeOptions{
			AllowedSkills: []string{"*"},
			Disclosure:    definitions.SkillDisclosureSearchOnly,
		},
		TaskBoard: &definitions.TaskBoardConfig{},
	})

	snap, err := BuildSurfaceSnapshot(BuildSurfaceOptions{
		Providers:       []map[string]any{prov},
		Profiles:        []*definitions.ProfileDefinition{prof},
		RegisteredTools: []*definitions.ToolDefinition{tCoreB, tCoreA, tCoreDef},
		ToolGroups: map[string]definitions.ToolGroupUpdate{
			"mcp:g1":      {Tools: []*definitions.ToolDefinition{tDynEager, tDynDef1, tDynDef2}},
			"mcp:standby": {Tools: []*definitions.ToolDefinition{tStandby}, Enabled: boolPtr(false)},
			"other:grp":   {Tools: []*definitions.ToolDefinition{tOutside}},
		},
		Skills: []definitions.SkillDefinition{{
			ID:          "ops/audit",
			Description: "Audit skill",
			Body:        "Body",
		}},
	})
	if err != nil {
		t.Fatalf("snap: %v", err)
	}

	conv := &records.ConversationRecord{
		ConversationID:  "main",
		Depth:           0,
		RemainingDepth:  2,
		MaxDepthCeiling: 2,
		ProfileKey:      "main",
		ToolPool:        records.ConversationToolPool{Mode: "dynamic"},
		ActiveBinding: records.ActiveBinding{
			Model:        "p/m1",
			AllowAskUser: true,
			LoadedSkills: []string{},
		},
	}

	// Memory enables standby group; Session disables core_a, Memory re-enables core_a (Memory > Session!).
	sessionOv := EmptyOverridesLayer()
	sessionOv.Tools["core_a"] = ToolOverrideDisabled
	memOv := EmptyOverridesLayer()
	memOv.Tools["core_a"] = ToolOverrideEnabled
	memOv.ToolGroups["mcp:standby"] = ToolOverrideEnabled

	// Admitted deferred calls out of alphabetical order -> Segment 4 MUST preserve physical (CommitSeq, ChangeIdx) order!
	eval := EvaluateConversationTools(ToolPoolEvalInput{
		Snapshot:         snap,
		Profile:          prof,
		Conversation:     conv,
		SessionOverrides: sessionOv,
		MemoryOverrides:  memOv,
		AdmittedSearchCalls: []AdmittedSearchCall{
			{CommitSeq: 20, ChangeIdx: 1, CallRef: "c2", AdmittedNames: []string{"core_def"}},
			{CommitSeq: 10, ChangeIdx: 0, CallRef: "c1", AdmittedNames: []string{"dyn_def_2"}},
		},
		HasCompactionView: true,
		HasActiveBGTask:   true,
	})

	// Segment 1: core_b then core_a (Profile.Tools declaration order!).
	seg1Names := toolNames(eval.Segment1CoreEager)
	if !slices.Equal(seg1Names, []string{"core_b", "core_a"}) {
		t.Fatalf("Segment 1 mismatch: got %v", seg1Names)
	}

	// Segment 2: ALL 17 canonical built-in tools in exact canonical order!
	seg2Names := toolNames(eval.Segment2Builtins)
	if !slices.Equal(seg2Names, CanonicalBuiltinToolOrder) {
		t.Fatalf("Segment 2 mismatch:\ngot:  %v\nwant: %v", seg2Names, CanonicalBuiltinToolOrder)
	}

	// Segment 3: eager dynamic in ASCII (group, name) order (`mcp:g1/dyn_eager`, `mcp:standby/standby_tool`).
	seg3Names := toolNames(eval.Segment3DynamicEager)
	if !slices.Equal(seg3Names, []string{"dyn_eager", "standby_tool"}) {
		t.Fatalf("Segment 3 mismatch: got %v", seg3Names)
	}

	// Segment 4: admitted deferred strictly in physical commitSeq order (`dyn_def_2` at seq 10, `core_def` at seq 20).
	seg4Names := toolNames(eval.Segment4AdmittedDeferred)
	if !slices.Equal(seg4Names, []string{"dyn_def_2", "core_def"}) {
		t.Fatalf("Segment 4 mismatch: got %v", seg4Names)
	}

	// Verify 6 statuses across SessionEntries!
	statusOf := make(map[string]SessionToolEntry, len(eval.SessionEntries))
	for _, e := range eval.SessionEntries {
		statusOf[e.Name] = e
	}
	if statusOf["dyn_def_1"].Status != definitions.ToolStatusDeferred || statusOf["dyn_def_1"].Admitted {
		t.Fatalf("dyn_def_1 should be deferred unadmitted: %+v", statusOf["dyn_def_1"])
	}
	if statusOf["dyn_def_2"].Status != definitions.ToolStatusActive || !statusOf["dyn_def_2"].Admitted {
		t.Fatalf("dyn_def_2 should be active admitted: %+v", statusOf["dyn_def_2"])
	}
	if statusOf["outside_tool"].Status != definitions.ToolStatusOutsidePool {
		t.Fatalf("outside_tool should be outside_pool: %+v", statusOf["outside_tool"])
	}
	if statusOf["standby_tool"].OverrideScope != OverrideScopeMemory {
		t.Fatalf("standby_tool should carry memory overrideScope: %+v", statusOf["standby_tool"])
	}

	// Verify monotonic 3-tier sticky mounting when RemainingDepth == 0 (cannot spawn) + HasAnyDescendants == true!
	leafConv := *conv
	leafConv.RemainingDepth = 0
	leafConv.Depth = 2
	leafEval := EvaluateConversationTools(ToolPoolEvalInput{
		Snapshot:          snap,
		Profile:           prof,
		Conversation:      &leafConv,
		HasAnyDescendants: true,
	})
	if leafEval.CanSpawn {
		t.Fatalf("leaf at remainingDepth=0 must have CanSpawn=false")
	}
	if !leafEval.CanManageChildren || !leafEval.CanConfigure || !leafEval.CanComm {
		t.Fatalf("sticky descendants must keep CanManageChildren, CanConfigure, CanComm mounted: %+v", leafEval)
	}
}

func toolNames(defs []*definitions.ToolDefinition) []string {
	out := make([]string, len(defs))
	for i, d := range defs {
		out[i] = d.Name
	}
	return out
}

// ==================== 7. Implementation Hash v7 Tests ====================

func TestImplementationHashV7DriftVsZeroDriftExclusions(t *testing.T) {
	settleFn := func(_ context.Context, _ definitions.TurnSettleContext) (definitions.SettleDecision, error) {
		return definitions.SettleDecision{Action: definitions.SettleActionSettle}, nil
	}

	buildSnap := func(
		instructions string,
		wsInstr *string,
		toolDesc string,
		toolUsage string,
		toolParamType string,
		maxOpenChildren uint32,
		allowConfigure bool,
		extraUnusedProfile bool,
		withDynamicGroup bool,
		withSkill bool,
	) *HostSurfaceSnapshot {
		tCore := mustTool(t, definitions.ToolOptions{
			Name:        "calc",
			Description: toolDesc,
			UsagePrompt: toolUsage,
			Parameters:  map[string]any{"type": "object", "properties": map[string]any{"x": map[string]any{"type": toolParamType}}},
		})
		profs := []*definitions.ProfileDefinition{
			mustProfile(t, definitions.ProfileOptions{
				ID:                 "main",
				Instructions:       instructions,
				InstructionPresets: map[string]string{"p1": instructions},
				Models: definitions.ProfileModelsOptions{
					Default:         "p/m1",
					Allowed:         []string{"p/m1", "p/m2"},
					DefaultEffort:   "low",
					MaxOutputTokens: u64Ptr(1024),
				},
				Tools: []string{"calc"},
				Completion: definitions.CompletionPolicy{
					Mode:             definitions.CompletionModeOpen,
					SettlePresets:    map[string]definitions.SettlePolicyFn{"sp": settleFn},
					MaxSettleBounces: intPtr(3),
				},
				Delegation: &definitions.DelegationOptions{
					AllowedProfiles: []string{"main"},
					MaxDepth:        2,
					MaxOpenChildren: maxOpenChildren,
					AllowConfigure:  boolPtr(allowConfigure),
				},
				Context: &definitions.ContextOptions{
					ToolOutputContextRatio: f64Ptr(0.15),
				},
				Limits: definitions.ProfileLimits{
					MaxTurnSteps: u64Ptr(20),
				},
			}),
		}
		if extraUnusedProfile {
			profs = append(profs, mustProfile(t, definitions.ProfileOptions{
				ID:     "unused_prof",
				Models: definitions.ProfileModelsOptions{Default: "p/m2"},
			}))
		}
		var groups map[string]definitions.ToolGroupUpdate
		if withDynamicGroup {
			groups = map[string]definitions.ToolGroupUpdate{
				"mcp:ext": {Tools: []*definitions.ToolDefinition{mustTool(t, definitions.ToolOptions{Name: "ext_tool"})}},
			}
		}
		var skills []definitions.SkillDefinition
		if withSkill {
			skills = []definitions.SkillDefinition{{ID: "s1", Description: "d", Body: "body"}}
		}
		snap, err := BuildSurfaceSnapshot(BuildSurfaceOptions{
			Providers:             []map[string]any{baseProvider("p")},
			Profiles:              profs,
			RegisteredTools:       []*definitions.ToolDefinition{tCore},
			ToolGroups:            groups,
			Skills:                skills,
			WorkspaceInstructions: wsInstr,
		})
		if err != nil {
			t.Fatalf("buildSnap: %v", err)
		}
		return snap
	}

	seed := ActiveBranchSeeds{
		RootProfileID:  "main",
		SeedProfileIDs: []string{"main"},
		BoundModelKeys: []string{"p/m1"},
	}

	snapA := buildSnap("instr A", strPtr("ws A"), "desc A", "usage A", "string", 3, false, false, false, false)
	infoA, err := ComputeImplementationHash(snapA, seed)
	if err != nil {
		t.Fatalf("ComputeImplementationHash A: %v", err)
	}
	if infoA.Version != ImplementationDescriptorVersion || len(infoA.Hash) != 64 {
		t.Fatalf("unexpected ImplementationInfo: %+v", infoA)
	}

	// Zero-drift mutations: soft prose, workspaceInstructions, tool description/usagePrompt,
	// allowConfigure, unused profile, dynamic toolGroups, skills -> MUST yield IDENTICAL hash!
	snapB := buildSnap("instr B totally different", strPtr("ws B"), "desc B", "usage B", "string", 3, true, true, true, true)
	infoB, err := ComputeImplementationHash(snapB, seed)
	if err != nil {
		t.Fatalf("ComputeImplementationHash B: %v", err)
	}
	if infoA.Hash != infoB.Hash {
		t.Fatalf("zero-drift changes altered v8 implementationHash: %s != %s", infoA.Hash, infoB.Hash)
	}

	// Structural drift 1: changing core tool parameters MUST change hash!
	snapDriftParam := buildSnap("instr A", strPtr("ws A"), "desc A", "usage A", "number", 3, false, false, false, false)
	infoParam, _ := ComputeImplementationHash(snapDriftParam, seed)
	if infoParam.Hash == infoA.Hash {
		t.Fatalf("changing core tool parameter schema MUST change v8 implementationHash")
	}

	// Structural drift 2: changing Delegation.MaxOpenChildren (encoded as internal v8 key "maxOpenChildren") MUST change hash!
	snapDriftChildren := buildSnap("instr A", strPtr("ws A"), "desc A", "usage A", "string", 5, false, false, false, false)
	infoChildren, _ := ComputeImplementationHash(snapDriftChildren, seed)
	if infoChildren.Hash == infoA.Hash {
		t.Fatalf("changing Delegation.MaxOpenChildren MUST change v8 implementationHash")
	}
}

func TestTopLevelFunctionSwapAndDiscoverSkillsAndDisclosure(t *testing.T) {
	// 1. Top-level function hot-swap (dummyExec -> altExec) triggers CallbacksChanged without bumping Generation.
	prov := baseProvider("p")
	t1 := mustTool(t, definitions.ToolOptions{Name: "op", Execute: dummyExec})
	t2 := mustTool(t, definitions.ToolOptions{Name: "op", Execute: altExec})
	p := mustProfile(t, definitions.ProfileOptions{ID: "main", Models: definitions.ProfileModelsOptions{Default: "p/m1"}, Tools: []string{"op"}})
	s1, err := BuildSurfaceSnapshot(BuildSurfaceOptions{Generation: 5, Providers: []map[string]any{prov}, Profiles: []*definitions.ProfileDefinition{p}, RegisteredTools: []*definitions.ToolDefinition{t1}})
	if err != nil {
		t.Fatal(err)
	}
	s2, err := BuildSurfaceSnapshot(BuildSurfaceOptions{Generation: 5, Providers: []map[string]any{prov}, Profiles: []*definitions.ProfileDefinition{p}, RegisteredTools: []*definitions.ToolDefinition{t2}, Prev: s1})
	if err != nil {
		t.Fatal(err)
	}
	diff := DiffSnapshots(s1, s2)
	if diff.Changed || !diff.CallbacksChanged || diff.NextGeneration != 5 || !slices.Equal(diff.RetiredToolNames, []string{"op"}) {
		t.Fatalf("top-level func swap diff mismatch: %+v", diff)
	}

	// 2. DiscoverSkills: multi-root, root SKILL.md ignored, custom IgnoreDirs propagated to resources, duplicate policies.
	root1 := filepath.Join(t.TempDir(), "r1")
	root2 := filepath.Join(t.TempDir(), "r2")
	_ = os.MkdirAll(filepath.Join(root1, "team", "alpha", "vendor"), 0o755)
	_ = os.MkdirAll(filepath.Join(root1, "team", "alpha", ".git"), 0o755)
	_ = os.MkdirAll(filepath.Join(root2, "team", "alpha"), 0o755)
	_ = os.WriteFile(filepath.Join(root1, "SKILL.md"), []byte("---\nname: root-bad\ndescription: root\n---\nbody\n"), 0o644)
	_ = os.WriteFile(filepath.Join(root1, "team", "alpha", "SKILL.md"), []byte("---\nname: alpha\ndescription: R1\n---\nBODY1\n"), 0o644)
	_ = os.WriteFile(filepath.Join(root1, "team", "alpha", "vendor", "skip.txt"), []byte("skip"), 0o644)
	_ = os.WriteFile(filepath.Join(root1, "team", "alpha", ".git", "cfg"), []byte("keep"), 0o644)
	_ = os.WriteFile(filepath.Join(root2, "team", "alpha", "SKILL.md"), []byte("---\nname: alpha\ndescription: R2\n---\nBODY2\n"), 0o644)

	dFirst, err := DiscoverSkills([]string{root1 + string(filepath.Separator), root2}, definitions.DiscoverSkillsOptions{
		IDPrefix:    "org",
		OnDuplicate: definitions.SkillDuplicateFirstWins,
		IgnoreDirs:  []string{"vendor"},
	})
	if err != nil {
		t.Fatalf("DiscoverSkills first_wins: %v", err)
	}
	if len(dFirst.Skills) != 1 || dFirst.Skills[0].ID != "org/team/alpha" || dFirst.Skills[0].Body != "BODY1" {
		t.Fatalf("unexpected first_wins result: %+v", dFirst.Skills)
	}
	// Custom IgnoreDirs must skip vendor/ while including .git/cfg!
	resPaths := make([]string, len(dFirst.Skills[0].Resources))
	for i, r := range dFirst.Skills[0].Resources {
		resPaths[i] = r.Path
	}
	if slices.Contains(resPaths, "vendor/skip.txt") || !slices.Contains(resPaths, ".git/cfg") {
		t.Fatalf("custom IgnoreDirs propagation mismatch: %v", resPaths)
	}

	dLast, err := DiscoverSkills([]string{root1, root2}, definitions.DiscoverSkillsOptions{
		OnDuplicate: definitions.SkillDuplicateLastWins,
	})
	if err != nil || len(dLast.Skills) != 1 || dLast.Skills[0].Body != "BODY2" {
		t.Fatalf("last_wins mismatch: %+v err=%v", dLast, err)
	}

	dErr, err := DiscoverSkills([]string{root1, root2}, definitions.DiscoverSkillsOptions{
		OnDuplicate: definitions.SkillDuplicateError,
	})
	if err != nil || len(dErr.Skills) != 0 {
		t.Fatalf("duplicate error policy must drop colliding skill: %+v err=%v", dErr, err)
	}

	// 3. Skill disclosure (inline vs search with (root) & namespace counts) + SearchAllowedSkills.
	skMap := map[string]*NormalizedSkill{}
	for _, sd := range []definitions.SkillDefinition{
		{ID: "flat", Description: "Root skill", Body: "body"},
		{ID: "ops/deploy", Description: "Deploy service", WhenToUse: "releasing", Body: "body"},
		{ID: "ops/rollback", Description: "Rollback release", Body: "body"},
	} {
		ns, err := NormalizeSkillDefinition(sd)
		if err != nil {
			t.Fatal(err)
		}
		skMap[ns.ID] = ns
	}
	pSearch := mustProfile(t, definitions.ProfileOptions{
		ID:     "p_s",
		Models: definitions.ProfileModelsOptions{Default: "p/m1"},
		Knowledge: &definitions.KnowledgeOptions{
			AllowedSkills:       []string{"*"},
			Disclosure:          definitions.SkillDisclosureAuto,
			CatalogBudgetTokens: definitions.Set(5), // tiny budget -> forces search mode
		},
	})
	disc := EvaluateSkillDisclosure(pSearch, nil, skMap)
	if !disc.MountLoadSkill || !disc.MountSearchSkills || !strings.Contains(disc.CatalogText, "(root) (1)") || !strings.Contains(disc.CatalogText, "ops/* (2)") {
		t.Fatalf("unexpected search disclosure: %+v", disc)
	}
	searchRes, err := SearchAllowedSkills(pSearch, nil, skMap, "deploy", "ops/", 10)
	if err != nil {
		t.Fatalf("SearchAllowedSkills: %v", err)
	}
	if searchRes["totalMatched"] != 1 {
		t.Fatalf("expected 1 match, got %+v", searchRes)
	}
}

func TestSkillLoaderCoalescingSingleflight(t *testing.T) {
	ctx := t.Context()
	root := filepath.Join(t.TempDir(), "skills")
	skDir := filepath.Join(root, "alpha")
	_ = os.MkdirAll(skDir, 0o755)
	_ = os.WriteFile(filepath.Join(skDir, "SKILL.md"), []byte("---\nname: alpha\ndescription: V1\n---\nBODY1\n"), 0o644)

	var transformCalls atomic.Int32
	entered := make(chan struct{})
	release := make(chan struct{})
	var enterOnce sync.Once

	loader, err := CreateSkillLoader(SkillLoaderOptions{
		Roots: []string{root},
		Transform: func(discovered []definitions.DiscoveredSkill, _ []definitions.SkillDiscoveryDiagnostic) ([]definitions.SkillDefinition, error) {
			n := transformCalls.Add(1)
			if n == 2 { // first reload pass blocks here while 4 concurrent Reloads arrive
				enterOnce.Do(func() { close(entered) })
				<-release
			}
			out := make([]definitions.SkillDefinition, len(discovered))
			for i, d := range discovered {
				out[i] = d.ToDefinition()
			}
			return out, nil
		},
	})
	if err != nil {
		t.Fatalf("CreateSkillLoader: %v", err)
	}
	defer func() { _ = loader.Close(context.Background()) }()

	// Launch leader reload + 4 concurrent callers -> must coalesce into at most 2 reload scans (transformCalls <= 3 including initial load).
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = loader.Reload(ctx)
	}()
	<-entered

	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = loader.Reload(ctx)
		}()
	}
	time.Sleep(30 * time.Millisecond)
	close(release)
	wg.Wait()

	// Initial load (1) + active reload (2) + at most 1 coalesced trailing rescan (3).
	if got := transformCalls.Load(); got > 3 {
		t.Fatalf("expected coalescing to bound transformCalls <= 3, got %d", got)
	}
}

func TestOverridesValidationToolsChangedAndPendingDirectiveIntegrity(t *testing.T) {
	// Strict override validation: reject "default" group and reserved tool names.
	if err := ValidateOverridesPatch(SessionOverridesPatch{ToolGroups: map[string]ToolOverrideState{"default": ToolOverrideDisabled}}); !errors.IsCode(err, "invalid-override") {
		t.Fatalf("expected invalid-override for default group, got %v", err)
	}
	if err := ValidateOverridesPatch(SessionOverridesPatch{Tools: map[string]ToolOverrideState{"tool_changes_notice": ToolOverrideDisabled}}); !errors.IsCode(err, "invalid-override") {
		t.Fatalf("expected invalid-override for reserved tool, got %v", err)
	}
	if _, err := OverridesLayerFromJSON(map[string]any{"toolGroups": map[string]any{"default": "disabled"}}); !errors.IsCode(err, "corrupt-session") {
		t.Fatalf("expected corrupt-session for persisted default group override, got %v", err)
	}

	// Non-delegated profile NEVER mounts collaboration tools even if HasAnyDescendants == true,
	// and empty non-nil activeBinding.Tools narrows all in-pool tools to narrowed_by_binding.
	prov := baseProvider("p")
	tCore := mustTool(t, definitions.ToolOptions{Name: "echo"})
	pNoDeleg := mustProfile(t, definitions.ProfileOptions{
		ID:     "main",
		Models: definitions.ProfileModelsOptions{Default: "p/m1"},
		Tools:  []string{"echo"},
	})
	snap, err := BuildSurfaceSnapshot(BuildSurfaceOptions{
		Providers:       []map[string]any{prov},
		Profiles:        []*definitions.ProfileDefinition{pNoDeleg},
		RegisteredTools: []*definitions.ToolDefinition{tCore},
	})
	if err != nil {
		t.Fatal(err)
	}
	conv := &records.ConversationRecord{
		ConversationID: "main",
		ProfileKey:     "main",
		ToolPool:       records.ConversationToolPool{Mode: "locked", Tools: []string{"echo"}},
		ActiveBinding:  records.ActiveBinding{Model: "p/m1", Tools: []string{}},
	}
	eval := EvaluateConversationTools(ToolPoolEvalInput{
		Snapshot:          snap,
		Profile:           pNoDeleg,
		Conversation:      conv,
		HasAnyDescendants: true,
	})
	if eval.CanSpawn || eval.CanManageChildren || eval.CanConfigure || eval.CanComm {
		t.Fatalf("non-delegated profile leaked collaboration flags: %+v", eval)
	}
	foundNarrowed := false
	for _, se := range eval.SessionEntries {
		if se.Name == "echo" && se.Status == definitions.ToolStatusNarrowedByBinding {
			foundNarrowed = true
		}
	}
	if !foundNarrowed {
		t.Fatalf("empty non-nil activeBinding.Tools must mark echo as narrowed_by_binding")
	}

	// ComputeToolsChangedEvent diffing.
	before := ConversationToolsSnapshot{
		PoolGroupEnabled:   map[string]bool{"mcp:a": true},
		EffectivePoolNames: map[string]struct{}{"t1": {}},
	}
	after := ConversationToolsSnapshot{
		PoolGroupEnabled:   map[string]bool{"mcp:a": false, "mcp:b": true},
		EffectivePoolNames: map[string]struct{}{"t2": {}},
	}
	ev := ComputeToolsChangedEvent("main", 2, 1, before, after)
	if ev == nil || !slices.Equal(ev["disabledGroups"].([]string), []string{"mcp:a"}) ||
		!slices.Equal(ev["addedGroups"].([]string), []string{"mcp:b"}) ||
		!slices.Equal(ev["addedTools"].([]string), []string{"t2"}) ||
		!slices.Equal(ev["removedTools"].([]string), []string{"t1"}) {
		t.Fatalf("unexpected tools_changed event: %+v", ev)
	}

	// CheckActiveBranchReferentialIntegrity: closed conversations stay immutable (NOT added to FallbackUpdates),
	// while non-closed conversations get FallbackUpdates; queued pending-directive missing preset triggers error!
	branchRecords := map[string]any{
		records.SessionMetaKey: map[string]any{"rootProfileId": "main"},
		"conversation:main": map[string]any{
			"conversationId": "main",
			"profileKey":     "main",
			"lifecycle":      "idle",
			"activeBinding":  map[string]any{"model": "p/removed"},
		},
		"conversation:closed_child": map[string]any{
			"conversationId": "closed_child",
			"profileKey":     "main",
			"lifecycle":      "closed",
			"activeBinding":  map[string]any{"model": "p/removed"},
		},
		"conv:main:pending-directive:req1": map[string]any{
			"requestId":      "req1",
			"conversationId": "main",
			"control":        "followUp",
			"status":         "queued",
			"sequence":       uint64(1),
			"behaviors": []any{
				map[string]any{"type": "instructions", "preset": "missing_preset"},
			},
		},
	}
	rep := CheckActiveBranchReferentialIntegrity(branchRecords, snap, DefaultBindingFallbackPolicy(), "s1", PhaseRebind)
	if _, hasMain := rep.FallbackUpdates["main"]; !hasMain {
		t.Fatalf("expected non-closed main in FallbackUpdates")
	}
	if _, hasClosed := rep.FallbackUpdates["closed_child"]; hasClosed {
		t.Fatalf("closed conversation must NEVER appear in FallbackUpdates")
	}
	if rep.EffectiveModels["closed_child"] != "p/m1" {
		t.Fatalf("closed conversation must still resolve effective model in memory, got %q", rep.EffectiveModels["closed_child"])
	}
	if fe := rep.FirstError(); fe == nil || fe.Code != "invalid-instruction-preset" {
		t.Fatalf("expected FirstError invalid-instruction-preset, got %v", fe)
	}
	if ie := rep.IntoIncompatibleError(); ie == nil || ie.Code != "implementation-incompatible" || ie.Status != 409 {
		t.Fatalf("expected 409 implementation-incompatible, got %v", ie)
	}
}

func TestA_P1_1_CheckActiveBranchReferentialIntegrityQueuedDirectives(t *testing.T) {
	prov := baseProvider("p",
		map[string]any{
			"id":               "m1",
			"contextTokens":    32768,
			"maxOutputTokens":  4096,
			"reasoningEfforts": []any{"low", "high"},
		},
		map[string]any{
			"id":               "m2",
			"contextTokens":    32768,
			"maxOutputTokens":  4096,
			"reasoningEfforts": []any{"low"},
		},
	)
	prof := mustProfile(t, definitions.ProfileOptions{
		ID:           "main",
		Instructions: "base",
		InstructionPresets: map[string]string{
			"ok_inst": "ok",
		},
		Models: definitions.ProfileModelsOptions{
			Default: "p/m1",
			Allowed: []string{"p/m1", "p/m2"},
		},
		Completion: definitions.CompletionPolicy{
			Mode: definitions.CompletionModeOpen,
			SettlePresets: map[string]definitions.SettlePolicyFn{
				"ok_settle": func(context.Context, definitions.TurnSettleContext) (definitions.SettleDecision, error) {
					return definitions.SettleDecision{Action: definitions.SettleActionSettle}, nil
				},
			},
		},
	})
	snap, err := BuildSurfaceSnapshot(BuildSurfaceOptions{
		Providers:        []map[string]any{prov},
		Profiles:         []*definitions.ProfileDefinition{prof},
		DefaultProfileID: "main",
	})
	if err != nil {
		t.Fatalf("BuildSurfaceSnapshot: %v", err)
	}

	strict := BindingFallbackPolicy{Mode: BindingFallbackModeStrict}

	// 1. Reduced behaviors missing instructionPreset & settlePreset MUST be caught.
	t.Run("reduced-behaviors-missing-presets", func(t *testing.T) {
		branch := map[string]any{
			records.SessionMetaKey: map[string]any{"rootProfileId": "main"},
			"conversation:main": map[string]any{
				"conversationId": "main",
				"profileKey":     "main",
				"lifecycle":      "active",
				"activeBinding":  map[string]any{"model": "p/m1"},
			},
			"conv:main:pending-directive:r1": map[string]any{
				"requestId":      "r1",
				"conversationId": "main",
				"control":        "followUp",
				"status":         "queued",
				"sequence":       uint64(1),
				"reduced": map[string]any{
					"behaviors": []any{
						map[string]any{"type": "instructions", "preset": "gone_inst"},
						map[string]any{"type": "settlePolicy", "preset": "gone_settle"},
					},
				},
			},
		}
		rep := CheckActiveBranchReferentialIntegrity(branch, snap, strict, "s1", PhaseOpen)
		if len(rep.MissingInstructionPresets) != 1 || rep.MissingInstructionPresets[0]["preset"] != "gone_inst" {
			t.Fatalf("expected missing instruction preset gone_inst, got %+v", rep.MissingInstructionPresets)
		}
		if len(rep.MissingSettlePresets) != 1 || rep.MissingSettlePresets[0]["preset"] != "gone_settle" {
			t.Fatalf("expected missing settle preset gone_settle, got %+v", rep.MissingSettlePresets)
		}
	})

	// 2. nextBinding missing instructionPreset & settlePreset (even with no behaviors) MUST be caught.
	t.Run("nextBinding-missing-presets", func(t *testing.T) {
		branch := map[string]any{
			records.SessionMetaKey: map[string]any{"rootProfileId": "main"},
			"conversation:main": map[string]any{
				"conversationId": "main",
				"profileKey":     "main",
				"lifecycle":      "active",
				"activeBinding":  map[string]any{"model": "p/m1"},
			},
			"conv:main:pending-directive:r1": map[string]any{
				"requestId":      "r1",
				"conversationId": "main",
				"control":        "steer",
				"status":         "queued",
				"sequence":       uint64(1),
				"nextBinding": map[string]any{
					"model":             "p/m1",
					"instructionPreset": "nb_missing_inst",
					"settlePreset":      "nb_missing_settle",
				},
			},
		}
		rep := CheckActiveBranchReferentialIntegrity(branch, snap, strict, "s1", PhaseOpen)
		if len(rep.MissingInstructionPresets) != 1 || rep.MissingInstructionPresets[0]["preset"] != "nb_missing_inst" {
			t.Fatalf("expected missing instruction preset from nextBinding, got %+v", rep.MissingInstructionPresets)
		}
		if len(rep.MissingSettlePresets) != 1 || rep.MissingSettlePresets[0]["preset"] != "nb_missing_settle" {
			t.Fatalf("expected missing settle preset from nextBinding, got %+v", rep.MissingSettlePresets)
		}
	})

	// 3. Queued conversation_configure (reduced.behaviors switching p/m1 -> p/m2) followed by queued
	//    followUp (effort: "high") MUST project effort: "high" against p/m2 (NOT stale p/m1).
	t.Run("reduced-behaviors-model-switch-projects-subsequent-effort", func(t *testing.T) {
		branch := map[string]any{
			records.SessionMetaKey: map[string]any{"rootProfileId": "main"},
			"conversation:main": map[string]any{
				"conversationId": "main",
				"profileKey":     "main",
				"lifecycle":      "active",
				"activeBinding":  map[string]any{"model": "p/m1"},
			},
			"conv:main:pending-directive:cfg1": map[string]any{
				"requestId":      "cfg1",
				"conversationId": "main",
				"control":        "steer",
				"status":         "queued",
				"sequence":       uint64(1),
				"reduced": map[string]any{
					"behaviors": []any{
						map[string]any{"type": "model", "model": "p/m2"},
					},
				},
				"nextBinding": map[string]any{"model": "p/m2"},
			},
			"conv:main:pending-directive:fu2": map[string]any{
				"requestId":      "fu2",
				"conversationId": "main",
				"control":        "followUp",
				"status":         "queued",
				"sequence":       uint64(2),
				"reduced": map[string]any{
					"behaviors": []any{
						map[string]any{"type": "effort", "effort": "high"},
					},
				},
			},
		}
		rep := CheckActiveBranchReferentialIntegrity(branch, snap, strict, "s1", PhaseOpen)
		if len(rep.InvalidEfforts) != 1 {
			t.Fatalf("expected 1 invalid effort on p/m2, got %+v", rep.InvalidEfforts)
		}
		if rep.InvalidEfforts[0]["model"] != "p/m2" || rep.InvalidEfforts[0]["effort"] != "high" {
			t.Fatalf("unexpected invalid effort entry: %+v", rep.InvalidEfforts[0])
		}
	})

	// 4. Queued directive with ONLY nextBinding (no explicit delta behaviors) advances projected
	//    binding to p/m2 so subsequent effort: "high" projects against p/m2, NOT stale p/m1.
	t.Run("nextBinding-only-advances-projected-for-subsequent-directive", func(t *testing.T) {
		branch := map[string]any{
			records.SessionMetaKey: map[string]any{"rootProfileId": "main"},
			"conversation:main": map[string]any{
				"conversationId": "main",
				"profileKey":     "main",
				"lifecycle":      "active",
				"activeBinding":  map[string]any{"model": "p/m1"},
			},
			"conv:main:pending-directive:nb1": map[string]any{
				"requestId":      "nb1",
				"conversationId": "main",
				"control":        "steer",
				"status":         "queued",
				"sequence":       uint64(1),
				"nextBinding":    map[string]any{"model": "p/m2"},
			},
			"conv:main:pending-directive:fu2": map[string]any{
				"requestId":      "fu2",
				"conversationId": "main",
				"control":        "followUp",
				"status":         "queued",
				"sequence":       uint64(2),
				"behaviors": []any{
					map[string]any{"type": "effort", "effort": "high"},
				},
			},
		}
		rep := CheckActiveBranchReferentialIntegrity(branch, snap, strict, "s1", PhaseOpen)
		if len(rep.InvalidEfforts) != 1 {
			t.Fatalf("expected 1 invalid effort projected against nextBinding p/m2, got %+v", rep.InvalidEfforts)
		}
		if rep.InvalidEfforts[0]["model"] != "p/m2" || rep.InvalidEfforts[0]["effort"] != "high" {
			t.Fatalf("unexpected invalid effort entry: %+v", rep.InvalidEfforts[0])
		}
	})
}

func TestA_P2_6_SkillWatcherTracksBundledResourcesAtMaxDepth(t *testing.T) {
	root := t.TempDir()
	alphaDir := filepath.Join(root, "alpha")
	refDir := filepath.Join(alphaDir, "references")
	if err := os.MkdirAll(refDir, 0o755); err != nil {
		t.Fatal(err)
	}
	skillMD := "---\nname: alpha\ndescription: Alpha skill\n---\nAlpha body.\n"
	if err := os.WriteFile(filepath.Join(alphaDir, "SKILL.md"), []byte(skillMD), 0o644); err != nil {
		t.Fatal(err)
	}
	guidePath := filepath.Join(refDir, "guide.md")
	if err := os.WriteFile(guidePath, []byte("v1 guide"), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. Fingerprint MUST change when bundled resources change even when alpha is at depth == MaxDepth == 1.
	discOpts, err := resolveDiscoverOptions(definitions.DiscoverSkillsOptions{MaxDepth: 1})
	if err != nil {
		t.Fatal(err)
	}
	fp1 := computeRootsFingerprint([]string{root}, discOpts)
	if err := os.WriteFile(guidePath, []byte("v2 guide with extra content"), 0o644); err != nil {
		t.Fatal(err)
	}
	fp2 := computeRootsFingerprint([]string{root}, discOpts)
	if fp1 == fp2 {
		t.Fatalf("computeRootsFingerprint ignored edit to references/guide.md at depth == MaxDepth == 1")
	}

	// 2. End-to-end watcher MUST detect adding a new bundled resource under MaxDepth: 1.
	reloaded := make(chan SkillReloadEvent, 4)
	loader, err := CreateSkillLoader(SkillLoaderOptions{
		Roots:           []string{root},
		DiscoverOptions: definitions.DiscoverSkillsOptions{MaxDepth: 1},
		Watch: SkillWatchOptions{
			Enabled:        true,
			PollIntervalMS: u64Ptr(50),
			DebounceMS:     u64Ptr(10),
		},
		OnReload: func(ev SkillReloadEvent) {
			if ev.Changed {
				select {
				case reloaded <- ev:
				default:
				}
			}
		},
	})
	if err != nil {
		t.Fatalf("CreateSkillLoader: %v", err)
	}
	t.Cleanup(func() {
		_ = loader.Close(context.Background())
	})

	extraPath := filepath.Join(refDir, "extra.md")
	if err := os.WriteFile(extraPath, []byte("extra ref"), 0o644); err != nil {
		t.Fatal(err)
	}

	select {
	case ev := <-reloaded:
		if !slices.Contains(ev.Updated, "alpha") {
			t.Fatalf("expected alpha in Updated, got %+v", ev)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("watcher failed to detect bundled resource addition at depth == MaxDepth == 1")
	}

	sk, ok := loader.Get("alpha")
	if !ok {
		t.Fatalf("expected alpha in loader")
	}
	foundExtra := false
	for _, r := range sk.Resources {
		if r.Path == "references/extra.md" {
			foundExtra = true
			break
		}
	}
	if !foundExtra {
		t.Fatalf("expected references/extra.md in alpha resources, got %+v", sk.Resources)
	}
}

type shutdownTestSink struct {
	entered     chan struct{}
	release     chan struct{}
	ctxErrSeen  atomic.Value // stores string ("<nil>" or err.Error())
	returnErr   error
	enteredOnce sync.Once
}

func (s *shutdownTestSink) ApplySkills(ctx context.Context, _ []definitions.SkillDefinition) (SkillSurfaceApplyResult, error) {
	s.enteredOnce.Do(func() { close(s.entered) })
	<-s.release
	if err := ctx.Err(); err != nil {
		s.ctxErrSeen.Store(err.Error())
		return SkillSurfaceApplyResult{}, errors.NewService("operation-cancelled", 499, "", nil)
	}
	s.ctxErrSeen.Store("<nil>")
	if s.returnErr != nil {
		return SkillSurfaceApplyResult{}, s.returnErr
	}
	return SkillSurfaceApplyResult{Changed: true, Generation: 2}, nil
}

func TestA_P2_7_SkillWatcherShutdownNoSpuriousCancelledOnReload(t *testing.T) {
	runCase := func(t *testing.T, mode string) {
		root := t.TempDir()
		alphaDir := filepath.Join(root, "alpha")
		if err := os.MkdirAll(alphaDir, 0o755); err != nil {
			t.Fatal(err)
		}
		mdPath := filepath.Join(alphaDir, "SKILL.md")
		if err := os.WriteFile(mdPath, []byte("---\nname: alpha\ndescription: v1\n---\nBody v1\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		var errEvents []error
		var evMu sync.Mutex
		loader, err := CreateSkillLoader(SkillLoaderOptions{
			Roots: []string{root},
			Watch: SkillWatchOptions{
				Enabled:        true,
				PollIntervalMS: u64Ptr(50),
				DebounceMS:     u64Ptr(10),
			},
			OnReload: func(ev SkillReloadEvent) {
				if ev.Error != nil {
					evMu.Lock()
					errEvents = append(errEvents, ev.Error)
					evMu.Unlock()
				}
			},
		})
		if err != nil {
			t.Fatalf("CreateSkillLoader: %v", err)
		}
		t.Cleanup(func() {
			_ = loader.Close(context.Background())
		})

		retErr := errors.NewService("server-closed", 503, "", nil)
		if mode == "loader-close" {
			retErr = errors.NewService("storage-failed", 503, "boom during close", nil)
		}
		sink := &shutdownTestSink{
			entered:   make(chan struct{}),
			release:   make(chan struct{}),
			returnErr: retErr,
		}
		if _, err := loader.Bind(sink); err != nil {
			t.Fatalf("Bind: %v", err)
		}

		// Trigger watcher reload.
		if err := os.WriteFile(mdPath, []byte("---\nname: alpha\ndescription: v2\n---\nBody v2 modified\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		select {
		case <-sink.entered:
		case <-time.After(3 * time.Second):
			t.Fatalf("watcher did not invoke sink.ApplySkills")
		}

		// Concurrently initiate shutdown (which cancels watchCtx) while ApplySkills is in flight!
		closeDone := make(chan error, 1)
		go func() {
			if mode == "server-close" {
				closeDone <- loader.StopAndDrainForServerClose(context.Background())
			} else {
				closeDone <- loader.Close(context.Background())
			}
		}()

		// Give shutdown goroutine time to cancel watchCtx before releasing ApplySkills.
		time.Sleep(40 * time.Millisecond)
		close(sink.release)

		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatalf("shutdown returned error: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("shutdown timed out")
		}

		if got, _ := sink.ctxErrSeen.Load().(string); got != "<nil>" {
			t.Fatalf("ApplySkills received cancelled watchCtx (%s); watcher reloads must pass non-watcher ctx", got)
		}
		evMu.Lock()
		gotErrs := slices.Clone(errEvents)
		evMu.Unlock()
		if len(gotErrs) != 0 {
			t.Fatalf("expected zero OnReload error events during %s shutdown, got %+v", mode, gotErrs)
		}
	}

	t.Run("StopAndDrainForServerClose", func(t *testing.T) {
		runCase(t, "server-close")
	})
	t.Run("LoaderClose", func(t *testing.T) {
		runCase(t, "loader-close")
	})
}

func TestB_P1_24_ToolPoolSchedulingLimitDefaults(t *testing.T) {
	prov := baseProvider("p")
	toolA := mustTool(t, definitions.ToolOptions{Name: "tool_a"})

	evalFor := func(t *testing.T, sched *definitions.ToolSchedulingOptions) ToolPoolEvalResult {
		t.Helper()
		prof := mustProfile(t, definitions.ProfileOptions{
			ID:             "main",
			Instructions:   "base",
			Models:         definitions.ProfileModelsOptions{Default: "p/m1"},
			Tools:          []string{"tool_a"},
			ToolScheduling: sched,
		})
		snap, err := BuildSurfaceSnapshot(BuildSurfaceOptions{
			Providers:        []map[string]any{prov},
			Profiles:         []*definitions.ProfileDefinition{prof},
			RegisteredTools:  []*definitions.ToolDefinition{toolA},
			DefaultProfileID: "main",
		})
		if err != nil {
			t.Fatalf("BuildSurfaceSnapshot: %v", err)
		}
		conv := &records.ConversationRecord{
			ConversationID: "main",
			ProfileKey:     "main",
			Lifecycle:      records.LifecycleIdle,
			ActiveBinding:  records.ActiveBinding{Model: "p/m1"},
			ToolPool: records.ConversationToolPool{
				Mode:  "locked",
				Tools: []string{"tool_a"},
			},
		}
		return EvaluateConversationTools(ToolPoolEvalInput{
			Snapshot:     snap,
			Profile:      prof,
			Conversation: conv,
		})
	}

	// 1. ToolScheduling == nil -> SchedulingLimit is nil (serial = 1, no <tool_scheduling> prompt).
	resNil := evalFor(t, nil)
	if resNil.SchedulingLimit != nil {
		t.Fatalf("ToolScheduling==nil => SchedulingLimit=%d, want nil", *resNil.SchedulingLimit)
	}

	// 2. ToolScheduling != nil && MaxConcurrentTools == nil -> canonical spec default = 1.
	resDefault := evalFor(t, &definitions.ToolSchedulingOptions{})
	if resDefault.SchedulingLimit == nil || *resDefault.SchedulingLimit != 1 {
		var got any
		if resDefault.SchedulingLimit != nil {
			got = *resDefault.SchedulingLimit
		}
		t.Fatalf("ToolScheduling!=nil with nil MaxConcurrentTools => SchedulingLimit=%v, want 1", got)
	}

	// 3. Explicit MaxConcurrentTools = 5 -> SchedulingLimit = 5.
	resExplicit := evalFor(t, &definitions.ToolSchedulingOptions{MaxConcurrentTools: u64Ptr(5)})
	if resExplicit.SchedulingLimit == nil || *resExplicit.SchedulingLimit != 5 {
		var got any
		if resExplicit.SchedulingLimit != nil {
			got = *resExplicit.SchedulingLimit
		}
		t.Fatalf("explicit MaxConcurrentTools=5 => SchedulingLimit=%v, want 5", got)
	}
}

func TestDeferredToolDiscoverySelectorsAndRanking(t *testing.T) {
	pool := []*definitions.ToolDefinition{
		{Name: "mcp__b__fetch", Description: "observation alpha", Group: "b", Kind: "mcp"},
		{Name: "mcp__a__fetch", Description: "observation alpha beta", Group: "a", Kind: "mcp"},
		{Name: "FETCH_LOGS", Description: "alpha", Group: "b"},
		{Name: "fetch_logs", Description: "beta", Group: "a"},
		{Name: "other", Description: "fetch logs", Group: "a"},
		{Name: "z_alpha_beta", Description: "observation", Group: "a"},
	}
	tests := []struct {
		args     string
		tools    []string
		admitted []string
		total    int
	}{
		{`{"query":"fetch","limit":1}`, []string{"mcp__a__fetch"}, nil, 5},
		{`{"query":"fetch","group":"b","limit":1}`, []string{"mcp__b__fetch"}, []string{"mcp__b__fetch"}, 2},
		{`{"query":"FETCH","limit":1}`, []string{"mcp__a__fetch"}, nil, 5},
		{`{"query":"fetch_logs","limit":1}`, []string{"fetch_logs"}, []string{"fetch_logs"}, 2},
		{`{"query":"mcp__b__fetch","limit":1}`, []string{"mcp__b__fetch"}, []string{"mcp__b__fetch"}, 1},
		{`{"query":"alpha alpha beta","limit":3}`, []string{"z_alpha_beta", "mcp__a__fetch", "FETCH_LOGS"}, nil, 5},
		{`{"query":"observation","limit":2}`, []string{"mcp__a__fetch", "mcp__b__fetch"}, nil, 3},
		{`{"query":"*","group":"missing"}`, nil, nil, 0},
		{`{"query":"*","limit":2}`, []string{"FETCH_LOGS", "fetch_logs"}, nil, 6},
		{`{"names":["fetch_logs","mcp__b__fetch","fetch_logs"]}`, []string{"fetch_logs", "mcp__b__fetch"}, []string{"fetch_logs", "mcp__b__fetch"}, 2},
	}
	for _, tt := range tests {
		t.Run(tt.args, func(t *testing.T) {
			raw, err := util.DecodeStrictJSON([]byte(tt.args))
			if err != nil {
				t.Fatal(err)
			}
			got, err := SearchDeferredTools(pool, raw)
			if err != nil {
				t.Fatal(err)
			}
			names := make([]string, 0, len(got.Tools))
			for _, tool := range got.Tools {
				names = append(names, tool.Name)
			}
			if !slices.Equal(names, tt.tools) || got.Admitted == nil || !slices.Equal(got.Admitted, tt.admitted) || got.TotalMatched != tt.total {
				t.Fatalf("search returned %v, admitted %v, total %d", names, got.Admitted, got.TotalMatched)
			}
		})
	}

	for _, args := range []string{
		`{}`, `{"query":null}`, `{"query":" "}`, `{"query":"a","group":""}`,
		`{"query":"a","group":null}`, `{"query":"a","limit":null}`, `{"query":"a","limit":0}`,
		`{"query":"a","limit":21}`, `{"query":"a","limit":1.5}`, `{"query":"a","extra":true}`,
		`{"names":[]}`, `{"names":[" "]}`, `{"names":["fetch_logs","unknown"]}`,
		`{"names":[" fetch_logs "]}`, `{"names":["Fetch_Logs"]}`, `{"names":["fetch"]}`,
		`{"query":"fetch","names":["fetch_logs"]}`, `{"group":"a","names":["fetch_logs"]}`,
		`{"limit":1,"names":["fetch_logs"]}`, `{"names":[true]}`,
	} {
		raw, err := util.DecodeStrictJSON([]byte(args))
		if err != nil {
			t.Fatal(err)
		}
		got, err := SearchDeferredTools(pool, raw)
		se, ok := errors.AsServiceError(err)
		if !ok || se.Code != "invalid-arguments" || len(got.Tools) != 0 || len(got.Admitted) != 0 {
			t.Fatalf("search %s returned %+v, err %v; want atomic invalid-arguments", args, got, err)
		}
	}

	// Verify structured diagnostics on mutually exclusive / unexpected / unknown search_tools errors.
	_, err := SearchDeferredTools(pool, map[string]any{"names": []any{"fetch_logs"}, "query": "fetch", "limit": int64(1)})
	se, ok := errors.AsServiceError(err)
	if !ok || se.Details["field"] != "names" || se.Details["reason"] != "mutually-exclusive" {
		t.Fatalf("expected mutually-exclusive details, got %#v", se)
	}
	if keys, _ := se.Details["unexpectedKeys"].([]string); !slices.Equal(keys, []string{"limit", "query"}) {
		t.Fatalf("expected sorted unexpectedKeys [limit query], got %#v", se.Details["unexpectedKeys"])
	}
	_, err = SearchDeferredTools(pool, map[string]any{"query": "fetch", "extra": true})
	se, ok = errors.AsServiceError(err)
	if !ok || se.Details["reason"] != "unexpected-keys" {
		t.Fatalf("expected unexpected-keys details, got %#v", se)
	}
	_, err = SearchDeferredTools(pool, map[string]any{"names": []any{"fetch_logs", "missing"}})
	se, ok = errors.AsServiceError(err)
	if !ok || se.Details["field"] != "names" || se.Details["name"] != "missing" {
		t.Fatalf("expected missing tool name details, got %#v", se)
	}
}

func TestSkillDiscoveryRanksExactIDBeforeLimit(t *testing.T) {
	profile := &definitions.ProfileDefinition{Knowledge: &definitions.KnowledgeOptions{AllowedSkills: []string{"*"}}}
	entries := map[string]*NormalizedSkill{
		"a-related": {ID: "a-related", Name: "a-related", Description: "z-tool", WhenToUse: "z-tool"},
		"b-short":   {ID: "b-short", Name: "z-tool", Description: "z-tool"},
		"z-tool":    {ID: "z-tool", Name: "other", Description: "anything"},
		"unicode":   {ID: "unicode", Name: "unicode", Description: "Über"},
	}
	for _, test := range []struct {
		query string
		id    string
		total int
	}{
		{"  Z-TOOL  ", "z-tool", 3},
		{"über", "", 0},
		{"Über", "unicode", 1},
	} {
		got, err := SearchAllowedSkills(profile, nil, entries, test.query, "", 1)
		if err != nil {
			t.Fatal(err)
		}
		matches := got["matches"].([]any)
		if got["totalMatched"] != test.total || len(matches) != min(1, test.total) ||
			(len(matches) == 1 && matches[0].(map[string]any)["id"] != test.id) {
			t.Fatalf("skill search %q returned %v; want %q, total %d", test.query, got, test.id, test.total)
		}
	}
}
