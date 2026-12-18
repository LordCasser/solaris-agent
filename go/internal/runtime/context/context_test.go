package rtcontext_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"testing"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/estimate"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	rtcontext "github.com/LordCasser/solaris-agent/go/v2/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/prompts"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

func testSurfaceAndProfiles(t *testing.T) (*surface.HostSurfaceSnapshot, *definitions.ProfileDefinition, *definitions.ProfileDefinition) {
	t.Helper()

	provider := map[string]any{
		"id":      "acme",
		"type":    "openai-responses",
		"baseUrl": "https://api.acme.example/v1",
		"auth": map[string]any{
			"scheme":        "bearer",
			"credentialRef": "acme-key",
		},
		"models": []any{
			map[string]any{
				"id":               "single-effort",
				"contextTokens":    128_000,
				"maxOutputTokens":  16_384,
				"reasoningEfforts": []any{"high"},
			},
			map[string]any{
				"id":               "multi-effort",
				"contextTokens":    200_000,
				"maxOutputTokens":  32_768,
				"reasoningEfforts": []any{"low", "medium", "high"},
				"inputModalities":  []any{"text", "image"},
			},
			map[string]any{
				"id":              "no-effort",
				"contextTokens":   64_000,
				"maxOutputTokens": 4_096,
			},
		},
	}

	echoTool, err := definitions.DefineTool(definitions.ToolOptions{
		Name:        "echo_tool",
		Description: "Echo input",
		Parameters:  map[string]any{"type": "object"},
		UsagePrompt: "Always pass clean UTF-8 text to echo_tool.",
		Execute: func(ctx context.Context, args any, toolCtx definitions.ToolContext) (any, error) {
			return args, nil
		},
	})
	if err != nil {
		t.Fatalf("define echo_tool: %v", err)
	}

	maxOut10k := uint64(10_000)
	profSingle, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID:           "single",
		Instructions: "Default single instructions.",
		InstructionPresets: map[string]string{
			"concise": "Live concise preset instructions.",
		},
		Models: definitions.ProfileModelsOptions{
			Default:         "acme/single-effort",
			Allowed:         []string{"acme/single-effort", "acme/multi-effort", "acme/no-effort"},
			MaxOutputTokens: &maxOut10k,
		},
		Tools: []string{"echo_tool"},
	})
	if err != nil {
		t.Fatalf("define profSingle: %v", err)
	}

	profWithDefaultEffort, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID:           "with-default-effort",
		Instructions: "Default effort profile.",
		Models: definitions.ProfileModelsOptions{
			Default:       "acme/multi-effort",
			Allowed:       []string{"acme/multi-effort", "acme/no-effort"},
			DefaultEffort: "medium",
		},
		Tools: []string{"echo_tool"},
	})
	if err != nil {
		t.Fatalf("define profWithDefaultEffort: %v", err)
	}

	ws := "Global workspace rules."
	snap, err := surface.BuildSurfaceSnapshot(surface.BuildSurfaceOptions{
		Providers:             []map[string]any{provider},
		Profiles:              []*definitions.ProfileDefinition{profSingle, profWithDefaultEffort},
		RegisteredTools:       []*definitions.ToolDefinition{echoTool},
		WorkspaceInstructions: &ws,
		Skills: []definitions.SkillDefinition{
			{ID: "domain/alpha", Description: "Alpha skill", Body: "Alpha instructions body."},
			{ID: "domain/beta", Description: "Beta skill", WhenToUse: "when testing beta", Body: "Beta instructions body."},
			{ID: "other/secret", Description: "Secret skill", Body: "Should not be exposed."},
		},
	})
	if err != nil {
		t.Fatalf("build surface: %v", err)
	}
	return snap, snap.ProfileMap["single"], snap.ProfileMap["with-default-effort"]
}

func TestResolveInitialBindingGoldenG1AndEffectiveEffort(t *testing.T) {
	snap, profSingle, profDefEff := testSurfaceAndProfiles(t)

	// Golden G1: model supports a single effort tier ["high"], profile.Models.DefaultEffort == ""
	// -> fresh birth MUST leave Effort == nil (NEVER auto-bind fallbackEffort!).
	b, err := rtcontext.ResolveInitialBinding(snap, profSingle, rtcontext.InitialBindingInput{})
	if err != nil {
		t.Fatalf("ResolveInitialBinding fresh single-effort failed: %v", err)
	}
	if b.Model != "acme/single-effort" {
		t.Fatalf("got model %q, want acme/single-effort", b.Model)
	}
	if b.Effort != nil {
		t.Fatalf("Golden G1 violated: expected Effort == nil on fresh birth, got %q", *b.Effort)
	}
	if b.MaxOutputTokens == nil || *b.MaxOutputTokens != 10_000 {
		t.Fatalf("expected inherited MaxOutputTokens=10000, got %v", b.MaxOutputTokens)
	}
	// ResolveEffectiveEffort MUST also return nil even when entry supports only 1 tier or profile has defaultEffort.
	entrySingle := snap.ModelCatalog["acme/single-effort"].Entry
	if eff := rtcontext.ResolveEffectiveEffort(b, profDefEff, entrySingle); eff != nil {
		t.Fatalf("ResolveEffectiveEffort must not fall back to profile/entry, got %q", *eff)
	}

	// Profile with DefaultEffort="medium": default model adopts "medium"; non-default model lacking "medium" gets nil!
	bMed, err := rtcontext.ResolveInitialBinding(snap, profDefEff, rtcontext.InitialBindingInput{})
	if err != nil {
		t.Fatalf("ResolveInitialBinding default effort failed: %v", err)
	}
	if bMed.Effort == nil || *bMed.Effort != "medium" {
		t.Fatalf("expected adopted DefaultEffort=medium, got %v", bMed.Effort)
	}
	if eff := rtcontext.ResolveEffectiveEffort(bMed, profDefEff, snap.ModelCatalog["acme/multi-effort"].Entry); eff == nil || *eff != "medium" {
		t.Fatalf("ResolveEffectiveEffort got %v, want medium", eff)
	}

	bNoEff, err := rtcontext.ResolveInitialBinding(snap, profDefEff, rtcontext.InitialBindingInput{
		Model: "acme/no-effort",
	})
	if err != nil {
		t.Fatalf("ResolveInitialBinding non-default model without defaultEffort failed: %v", err)
	}
	if bNoEff.Effort != nil {
		t.Fatalf("expected nil effort for non-default model lacking DefaultEffort, got %q", *bNoEff.Effort)
	}

	// Clamping profile.Models.MaxOutputTokens (10000) to acme/no-effort's entry limit (4096).
	bClamped, err := rtcontext.ResolveInitialBinding(snap, profSingle, rtcontext.InitialBindingInput{
		Model: "acme/no-effort",
	})
	if err != nil {
		t.Fatalf("ResolveInitialBinding clamped maxOutputTokens failed: %v", err)
	}
	if bClamped.MaxOutputTokens == nil || *bClamped.MaxOutputTokens != 4_096 {
		t.Fatalf("expected clamped MaxOutputTokens=4096, got %v", bClamped.MaxOutputTokens)
	}

	// Explicit Set & Clear overrides + strict NO .TrimSpace() validation.
	bExplicit, err := rtcontext.ResolveInitialBinding(snap, profSingle, rtcontext.InitialBindingInput{
		Model:           "acme/multi-effort",
		Effort:          definitions.Set("low"),
		MaxOutputTokens: definitions.Set[uint64](2048),
	})
	if err != nil {
		t.Fatalf("ResolveInitialBinding explicit set failed: %v", err)
	}
	if bExplicit.Effort == nil || *bExplicit.Effort != "low" || bExplicit.MaxOutputTokens == nil || *bExplicit.MaxOutputTokens != 2048 {
		t.Fatalf("unexpected explicit binding: %+v", bExplicit)
	}

	bCleared, err := rtcontext.ResolveInitialBinding(snap, profDefEff, rtcontext.InitialBindingInput{
		Effort: definitions.Clear[string](),
	})
	if err != nil {
		t.Fatalf("ResolveInitialBinding clear effort failed: %v", err)
	}
	if bCleared.Effort != nil {
		t.Fatalf("expected nil effort on Clear, got %q", *bCleared.Effort)
	}

	// Whitespace model MUST NOT be trimmed -> 400 model-not-allowed with allowedModels.
	_, err = rtcontext.ResolveInitialBinding(snap, profSingle, rtcontext.InitialBindingInput{
		Model: " acme/single-effort ",
	})
	se, ok := errors.AsServiceError(err)
	if !ok || se.Code != "model-not-allowed" || se.Status != 400 {
		t.Fatalf("expected 400 model-not-allowed for whitespace model, got %v", err)
	}
	if _, hasAllowed := se.Details["allowedModels"]; !hasAllowed {
		t.Fatalf("expected allowedModels in details, got %+v", se.Details)
	}

	// Explicit empty model string -> 400 invalid-arguments.
	_, err = rtcontext.ResolveInitialBinding(snap, profSingle, rtcontext.InitialBindingInput{
		Model:    "",
		HasModel: true,
	})
	if !errors.IsCode(err, "invalid-arguments") {
		t.Fatalf("expected invalid-arguments for explicit empty model, got %v", err)
	}

	// Whitespace effort -> NO .TrimSpace() -> 400 effort-not-allowed with supportedEfforts.
	_, err = rtcontext.ResolveInitialBinding(snap, profSingle, rtcontext.InitialBindingInput{
		Effort: definitions.Set(" high "),
	})
	se, ok = errors.AsServiceError(err)
	if !ok || se.Code != "effort-not-allowed" || se.Status != 400 {
		t.Fatalf("expected 400 effort-not-allowed for whitespace effort, got %v", err)
	}
	if _, hasSup := se.Details["supportedEfforts"]; !hasSup {
		t.Fatalf("expected supportedEfforts in details, got %+v", se.Details)
	}

	// Invalid MaxOutputTokens (0 or > entry limit) -> 400 invalid-sampling.
	for _, badMax := range []uint64{0, 16_385} {
		_, err = rtcontext.ResolveInitialBinding(snap, profSingle, rtcontext.InitialBindingInput{
			MaxOutputTokens: definitions.Set(badMax),
		})
		if !errors.IsCode(err, "invalid-sampling") {
			t.Fatalf("expected invalid-sampling for maxOutputTokens=%d, got %v", badMax, err)
		}
	}

	// Adaptive tool output limit delegation.
	singleLim := rtcontext.ResolveConversationToolOutputLimit(profSingle, entrySingle, 1)
	batchLim := rtcontext.ResolveConversationToolOutputLimit(profSingle, entrySingle, 4)
	wantSingle := definitions.ResolveToolOutputLimit(128_000, profSingle.Context, 1)
	wantBatch := definitions.ResolveToolOutputLimit(128_000, profSingle.Context, 4)
	if singleLim != wantSingle || batchLim != wantBatch {
		t.Fatalf("tool output limits mismatch: got (%d, %d), want (%d, %d)", singleLim, batchLim, wantSingle, wantBatch)
	}
}

func TestL4InputTokenCalibrationPolicy(t *testing.T) {
	dir := t.TempDir()
	jPath := filepath.Join(dir, "journal.jsonl")
	j, err := storage.OpenJournal(jPath, storage.JournalOpenOptions{
		SessionID:    "sess_cal",
		ArtifactsDir: filepath.Join(dir, "artifacts"),
	})
	if err != nil {
		t.Fatalf("open journal: %v", err)
	}
	t.Cleanup(func() { _ = j.Close() })

	// Bootstrap session:meta + branch current.
	_, err = j.Append([]storage.Change{
		{ID: records.SessionMetaKey, Value: map[string]any{"sessionId": "sess_cal", "schemaVersion": 7, "rootConversationId": "main", "foregroundConversationId": "main", "createdAt": "2026-01-01T00:00:00.000Z"}},
		{ID: records.NodePrefix + "n1", Value: map[string]any{"nodeId": "n1", "parent": nil, "seq": 1, "depth": 1}},
		{ID: records.BranchPrefix + "b1", Value: map[string]any{"branchId": "b1", "head": "n1", "baseHead": "n1", "createdSeq": 1}},
		{ID: records.CurrentKey, Value: map[string]any{"branchId": "b1", "head": "n1"}},
	})
	if err != nil {
		t.Fatalf("bootstrap journal: %v", err)
	}

	// 1. No sample yet -> 1.0.
	if r := rtcontext.ResolveInputTokenCalibrationRatio(j, "b1", "main", "acme/m1", "hashA", 0); r != 1.0 {
		t.Fatalf("expected 1.0 with no samples, got %v", r)
	}

	appendTurnSample := func(reqRef string, rawEst, actualInput uint64, model, bhash string) uint64 {
		b, err := j.Append([]storage.Change{
			{
				ID: records.RequestKey(reqRef),
				Value: map[string]any{
					"requestRef":           reqRef,
					"conversationId":       "main",
					"model":                model,
					"modelBindingHash":     bhash,
					"purpose":              "turn",
					"estimatedInputTokens": rawEst,
					"createdAt":            "2026-01-01T00:00:01.000Z",
				},
			},
			{
				ID: records.AttemptKey(reqRef, 1),
				Value: map[string]any{
					"requestRef":     reqRef,
					"number":         1,
					"conversationId": "main",
					"model":          model,
					"purpose":        "turn",
					"status":         "succeeded",
					"usage":          map[string]any{"input": actualInput, "output": 50},
					"finalFields":    []any{"input", "output"},
					"createdAt":      "2026-01-01T00:00:01.000Z",
				},
			},
		})
		if err != nil {
			t.Fatalf("append sample %s: %v", reqRef, err)
		}
		return b.Seq
	}

	// 2. rawEst < 4096 (4095) MUST be ignored even if actual/raw = 2.0!
	appendTurnSample("req_small", 4_095, 8_190, "acme/m1", "hashA")
	if r := rtcontext.ResolveInputTokenCalibrationRatio(j, "b1", "main", "acme/m1", "hashA", 0); r != 1.0 {
		t.Fatalf("expected rawEst < 4096 to be ignored (1.0), got %v", r)
	}

	// 3. Valid sample rawEst = 4096, actual = 6144 -> ratio = 1.5; hash mismatch -> 1.0; model mismatch -> 1.0.
	seqGood := appendTurnSample("req_good", 4_096, 6_144, "acme/m1", "hashA")
	if r := rtcontext.ResolveInputTokenCalibrationRatio(j, "b1", "main", "acme/m1", "hashA", 0); math.Abs(r-1.5) > 1e-9 {
		t.Fatalf("expected ratio 1.5, got %v", r)
	}
	if r := rtcontext.ResolveInputTokenCalibrationRatio(j, "b1", "main", "acme/m1", "hashB", 0); r != 1.0 {
		t.Fatalf("expected 1.0 on modelBindingHash mismatch, got %v", r)
	}
	if r := rtcontext.ResolveInputTokenCalibrationRatio(j, "b1", "main", "acme/other", "hashA", 0); r != 1.0 {
		t.Fatalf("expected 1.0 on model mismatch, got %v", r)
	}

	// 4. Stale pre-compaction attempt immunity (both activeCompactionCoveredThroughSeq and journal ActiveCompactionCommitSeq).
	if r := rtcontext.ResolveInputTokenCalibrationRatio(j, "b1", "main", "acme/m1", "hashA", seqGood); r != 1.0 {
		t.Fatalf("expected 1.0 when sample RequestCommitSeq <= activeCompactionCoveredThroughSeq, got %v", r)
	}
	// Commit a compaction view AFTER seqGood -> ActiveCompactionCommitSeq blocks seqGood even if coveredThroughSeq==0!
	if _, err := j.Append([]storage.Change{
		{
			ID: records.CompactionKey("main"),
			Value: map[string]any{
				"viewId":                 "cv_1",
				"coveredThroughSeq":      seqGood,
				"coveredThroughMsgIndex": 1,
				"entries":                []any{},
			},
		},
	}); err != nil {
		t.Fatalf("append compaction view: %v", err)
	}
	if r := rtcontext.ResolveInputTokenCalibrationRatio(j, "b1", "main", "acme/m1", "hashA", 0); r != 1.0 {
		t.Fatalf("expected 1.0 when sample predates ActiveCompactionCommitSeq, got %v", r)
	}

	// 5. Post-compaction sample with huge ratio clamped to MaxCalibrationRatio (2.5).
	appendTurnSample("req_huge", 5_000, 50_000, "acme/m1", "hashA")
	if r := rtcontext.ResolveInputTokenCalibrationRatio(j, "b1", "main", "acme/m1", "hashA", seqGood); r != rtcontext.MaxCalibrationRatio {
		t.Fatalf("expected clamped ratio 2.5, got %v", r)
	}

	// 6. ApplyInputCalibration rounds up via ceil when ratio > 1.0, exact raw when <= 1.0.
	if got := rtcontext.ApplyInputCalibration(1001, 1.5); got != 1502 {
		t.Fatalf("ApplyInputCalibration(1001, 1.5) = %d, want 1502", got)
	}
	if got := rtcontext.ApplyInputCalibration(1001, 1.0); got != 1001 {
		t.Fatalf("ApplyInputCalibration(1001, 1.0) = %d, want 1001", got)
	}
}

func TestAssembleSystemPromptEightLayersAndThreeTierCollab(t *testing.T) {
	snap, profSingle, _ := testSurfaceAndProfiles(t)
	staticKnowledge := "Static workspace knowledge."
	prof := surface.CloneProfile(profSingle)
	prof.Knowledge = &definitions.KnowledgeOptions{
		StaticText:    &staticKnowledge,
		DefaultSkills: []string{"domain/alpha"},
		AllowedSkills: []string{"domain/*"},
		Disclosure:    definitions.SkillDisclosureInline,
	}
	prof.TaskBoard = &definitions.TaskBoardConfig{}

	binding := &records.ActiveBinding{
		Model:             "acme/single-effort",
		InstructionPreset: "concise",
		// Includes one valid allowed skill, one missing skill, and one disallowed skill (other/secret).
		LoadedSkills: []string{"domain/alpha", "domain/missing", "other/secret"},
	}

	// No tools -> Layer 1 uses Baseline().
	basePrompt := rtcontext.AssembleSystemPrompt(rtcontext.SystemPromptInput{
		Profile:               prof,
		WorkspaceInstructions: "Workspace rule X.",
		ActiveBinding:         binding,
		SurfaceSkills:         snap.SkillMap,
	})
	if !strings.Contains(basePrompt, prompts.Baseline()) || strings.Contains(basePrompt, prompts.Guard()) {
		t.Fatalf("expected Baseline() when ActiveTools is empty")
	}
	if !strings.Contains(basePrompt, "Workspace rule X.") {
		t.Fatalf("expected workspace instructions")
	}
	if !strings.Contains(basePrompt, `<skill id="domain/alpha">`) {
		t.Fatalf("expected allowed pinned skill domain/alpha")
	}
	if strings.Contains(basePrompt, "domain/missing") || strings.Contains(basePrompt, "other/secret") {
		t.Fatalf("revoked or missing skills leaked into prompt: %s", basePrompt)
	}
	if !strings.Contains(basePrompt, "<available_skills>") || !strings.Contains(basePrompt, "domain/beta") {
		t.Fatalf("expected inline <available_skills> catalog with domain/beta")
	}
	if !strings.Contains(basePrompt, "Live concise preset instructions.") {
		t.Fatalf("expected live InstructionPreset resolution")
	}
	// ActiveBinding.LoadedSkills was NOT mutated!
	if len(binding.LoadedSkills) != 3 {
		t.Fatalf("AssembleSystemPrompt mutated ActiveBinding.LoadedSkills")
	}

	// Search-only skill disclosure renders `<available_skills mode="search" total="1">`.
	profSearch := surface.CloneProfile(prof)
	profSearch.Knowledge.Disclosure = definitions.SkillDisclosureSearchOnly
	searchPrompt := rtcontext.AssembleSystemPrompt(rtcontext.SystemPromptInput{
		Profile:       profSearch,
		ActiveBinding: binding,
		SurfaceSkills: snap.SkillMap,
	})
	if !strings.Contains(searchPrompt, `<available_skills mode="search" total="1">`) {
		t.Fatalf("expected search mode <available_skills>, got: %s", searchPrompt)
	}

	// Layer 4a 3-tier collaboration isolation + Layer 4b tool usagePrompt + Guard + SchedulingBase.
	echoTool := snap.CoreTools["echo_tool"]
	schedLim := uint64(6)

	// Tier 1: canSpawn == true
	pSpawn := rtcontext.AssembleSystemPrompt(rtcontext.SystemPromptInput{
		Profile:         prof,
		ActiveBinding:   binding,
		SurfaceSkills:   snap.SkillMap,
		ActiveTools:     []*definitions.ToolDefinition{echoTool},
		CanSpawn:        true,
		CanConfigure:    true,
		HasSubmitOutput: true,
		HasAskUser:      true,
		HasSearchTools:  true,
		HasTaskBoard:    true,
		SchedulingLimit: &schedLim,
	})
	for _, want := range []string{
		prompts.Guard(),
		"conversation_spawn",
		"conversation_configure",
		"conversation_terminate",
		"Parallel calls are capped at 6.",
		prompts.SubmitOutput(),
		prompts.AskUser(),
		prompts.TaskBoard(),
		`<tool_usage name="echo_tool">`,
		"Always pass clean UTF-8 text to echo_tool.",
	} {
		if !strings.Contains(pSpawn, want) {
			t.Fatalf("Tier 1 prompt missing %q", want)
		}
	}

	// Tier 2: !canSpawn && canManageChildren (without configure) -> ZERO mention of conversation_spawn or conversation_configure!
	pManage := rtcontext.AssembleSystemPrompt(rtcontext.SystemPromptInput{
		Profile:           prof,
		ActiveBinding:     binding,
		SurfaceSkills:     snap.SkillMap,
		ActiveTools:       []*definitions.ToolDefinition{echoTool},
		CanManageChildren: true,
	})
	if strings.Contains(pManage, "conversation_spawn") {
		t.Fatalf("Tier 2 prompt MUST NOT mention conversation_spawn")
	}
	if strings.Contains(pManage, "conversation_configure") {
		t.Fatalf("Tier 2 prompt without CanConfigure MUST NOT mention conversation_configure")
	}
	if !strings.Contains(pManage, "conversation_cancel") || !strings.Contains(pManage, "conversation_terminate") {
		t.Fatalf("Tier 2 prompt must include cancel and terminate")
	}

	// Tier 3: !canSpawn && !canManageChildren && canComm -> ZERO mention of spawn/cancel/terminate/configure!
	pComm := rtcontext.AssembleSystemPrompt(rtcontext.SystemPromptInput{
		Profile:       prof,
		ActiveBinding: binding,
		SurfaceSkills: snap.SkillMap,
		ActiveTools:   []*definitions.ToolDefinition{echoTool},
		CanComm:       true,
	})
	for _, forbidden := range []string{"conversation_spawn", "conversation_cancel", "conversation_terminate", "conversation_configure"} {
		if strings.Contains(pComm, forbidden) {
			t.Fatalf("Tier 3 pure-comm prompt MUST NOT mention %q", forbidden)
		}
	}
	for _, want := range []string{"conversation_observe", "conversation_ask", "conversation_delegate", "conversation_send"} {
		if !strings.Contains(pComm, want) {
			t.Fatalf("Tier 3 pure-comm prompt missing %q", want)
		}
	}
}

func TestFoldToolHistoryToTextStripsReasoningAndProjectsTools(t *testing.T) {
	msgs := []map[string]any{
		{"role": "user", "content": "check status"},
		{
			"role":    "assistant",
			"content": "calling tool",
			"model":   "acme/multi-effort",
			"blocks": []map[string]any{
				{
					"type":             "reasoning",
					"text":             "secret chain of thought",
					"signature":        "sig_123",
					"encryptedContent": "enc_123",
				},
				{"type": "text", "text": "calling tool"},
			},
			"toolCalls": []map[string]any{
				{"id": "tc_1", "name": "echo_tool", "arguments": `{"msg":"hi"}`},
			},
		},
		{
			"role":    "tool",
			"callId":  "tc_1",
			"content": `{"ok":true}`,
			"isError": false,
			"parts": []map[string]any{
				{"type": "text", "text": `{"ok":true}`},
				{"type": "image", "mediaType": "image/png", "data": "AAAA"},
			},
		},
	}

	folded := rtcontext.FoldToolHistoryToText(msgs)
	if len(folded) != 3 {
		t.Fatalf("expected 3 messages, got %d", len(folded))
	}

	asst := folded[1]
	if _, hasTC := asst["toolCalls"]; hasTC {
		t.Fatalf("folded assistant must not retain toolCalls")
	}
	if !strings.Contains(asst["content"].(string), `[tool_call name=echo_tool id=tc_1] {"msg":"hi"}`) {
		t.Fatalf("unexpected folded assistant content: %q", asst["content"])
	}
	blocks := asst["blocks"].([]map[string]any)
	for _, b := range blocks {
		if b["type"] == "reasoning" {
			t.Fatalf("FoldToolHistoryToText MUST strip ALL type:reasoning blocks on folded assistant tool-call steps, found %+v", b)
		}
	}

	toolUser := folded[2]
	if toolUser["role"] != "user" {
		t.Fatalf("folded tool message must become role:user, got %v", toolUser["role"])
	}
	if !strings.Contains(toolUser["content"].(string), "[tool_result id=tc_1]") {
		t.Fatalf("unexpected folded tool content: %q", toolUser["content"])
	}
	parts := toolUser["parts"].([]map[string]any)
	if len(parts) != 2 || parts[1]["type"] != "image" {
		t.Fatalf("expected image part preserved on folded tool message, got %+v", parts)
	}
}

func TestFormatToolChangesNoticeBoundsEscapingAndWholeGroups(t *testing.T) {
	prev := &surface.AnnouncedToolPool{
		Standalone: []string{"core_a", "core_b<old>"},
		Groups: map[string]surface.AnnouncedToolGroup{
			"mcp:github": {Kind: "mcp", Tools: []string{"gh_a", "gh_b"}},
			"mcp:old&co": {Kind: "mcp", Tools: []string{"old_1"}},
		},
	}
	curr := surface.AnnouncedToolPool{
		Standalone: []string{"core_a", "core_c&new"},
		Groups: map[string]surface.AnnouncedToolGroup{
			"mcp:github": {Kind: "mcp", Tools: []string{"gh_a", "gh_c"}},
			"mcp:jira":   {Kind: "mcp", Tools: []string{"jira_1", "jira_2"}},
		},
	}

	// First turn (prev == nil) MUST be suppressed!
	if notice, ok := rtcontext.FormatToolChangesFromPools(nil, curr, true); ok || notice != "" {
		t.Fatalf("expected first-turn tool_changes notice suppressed, got %q", notice)
	}

	notice, ok := rtcontext.FormatToolChangesFromPools(prev, curr, true)
	if !ok {
		t.Fatalf("expected non-empty tool_changes notice")
	}
	for _, want := range []string{
		"Added groups: mcp:jira [mcp]",
		"Removed groups: mcp:old&amp;co [mcp]",
		"Added tools: core_c&amp;new, gh_c",
		"Removed tools: core_b&lt;old&gt;, gh_b",
		"Use search_tools({ query, group?, limit? }) to discover deferred tools, or search_tools({ names }) to admit exact canonical names.",
	} {
		if !strings.Contains(notice, want) {
			t.Fatalf("expected %q in notice:\n%s", want, notice)
		}
	}
	// Whole-group add/remove MUST NOT expand individual tools!
	if strings.Contains(notice, "jira_1") || strings.Contains(notice, "old_1") {
		t.Fatalf("whole-group add/remove must not expand tools:\n%s", notice)
	}

	// Without searchToolsMounted, search_tools hint MUST be omitted!
	noticeNoHint, ok := rtcontext.FormatToolChangesFromPools(prev, curr, false)
	if !ok || strings.Contains(noticeNoHint, "search_tools") {
		t.Fatalf("hint must be omitted when searchToolsMounted=false:\n%s", noticeNoHint)
	}

	// 2048 UTF-8 byte cap with entry-boundary truncation.
	hugeStandalone := make([]string, 300)
	for i := range 300 {
		hugeStandalone[i] = "extremely_long_tool_identifier_" + strings.Repeat("a", 20) + string(rune('a'+(i%26))) + "_" + util.NewUUID()[:8]
	}
	hugeCurr := surface.AnnouncedToolPool{
		Standalone: hugeStandalone,
		Groups:     map[string]surface.AnnouncedToolGroup{},
	}
	bounded, ok := rtcontext.FormatToolChangesFromPools(&surface.AnnouncedToolPool{Groups: map[string]surface.AnnouncedToolGroup{}}, hugeCurr, true)
	if !ok {
		t.Fatalf("expected bounded notice")
	}
	if len(bounded) > rtcontext.MaxToolChangesBytes {
		t.Fatalf("tool_changes exceeded 2048 bytes: got %d", len(bounded))
	}
	if !strings.Contains(bounded, "... and ") || !strings.HasSuffix(bounded, "</tool_changes>") {
		t.Fatalf("expected entry-boundary truncation and closing tag:\n%s", bounded)
	}
}

func TestPartitionContextUnitsAllFiveKindsAndClosedExchanges(t *testing.T) {
	anchor := rtcontext.BuildCompactedContextAnchorEvent(records.CompactionViewEntry{
		Kind:          "compact",
		SummaryID:     "c_1",
		StartUnitID:   "u_1",
		EndUnitID:     "u_2",
		StartMsgIndex: 0,
		EndMsgIndex:   0,
		Summary:       "prior summary",
		PreservedRefs: []string{"ref1"},
	}, nil, definitions.DefaultRecallSpineMaxBytes)
	msgs := []rtcontext.IndexedMessage{
		{Index: 0, CommitSeq: 2, Message: anchor},
		{Index: 1, CommitSeq: 3, Message: map[string]any{"index": 1, "role": "user", "content": "hi"}},
		{Index: 2, CommitSeq: 4, Message: map[string]any{"index": 2, "role": "assistant", "content": "hello"}},
		{Index: 3, CommitSeq: 5, Message: map[string]any{"index": 3, "role": "event", "event": records.EventRouteHandoff, "content": records.RouteHandoffMessage}},
		{Index: 4, CommitSeq: 6, Message: map[string]any{
			"index": 4, "role": "assistant", "content": "",
			"toolCalls": []map[string]any{
				{"id": "call_1", "callRef": "ref_1", "name": "echo", "arguments": "{}"},
				{"id": "call_2", "callRef": "ref_2", "name": "echo", "arguments": "{}"},
			},
		}},
		{Index: 5, CommitSeq: 7, Message: map[string]any{"index": 5, "role": "tool", "callId": "call_1", "callRef": "ref_1", "content": "ok1"}},
		{Index: 6, CommitSeq: 8, Message: map[string]any{"index": 6, "role": "tool", "callId": "call_2", "callRef": "ref_2", "content": "ok2"}},
		// Unpaired trailing tool call MUST NOT be emitted as a partial unit!
		{Index: 7, CommitSeq: 9, Message: map[string]any{
			"index": 7, "role": "assistant", "content": "",
			"toolCalls": []map[string]any{
				{"id": "call_open", "callRef": "ref_open", "name": "slow", "arguments": "{}"},
			},
		}},
	}

	units := rtcontext.PartitionContextUnits(msgs)
	if len(units) != 5 {
		t.Fatalf("expected 5 closed units (stopping before open tool call), got %d: %+v", len(units), units)
	}
	want := []struct {
		id       string
		kind     rtcontext.ContextUnitKind
		startIdx uint64
		endIdx   uint64
		startSeq uint64
		endSeq   uint64
		msgCount int
	}{
		{"c_1", rtcontext.UnitKindCompaction, 0, 0, 2, 2, 1},
		{"u_1", rtcontext.UnitKindUser, 1, 1, 3, 3, 1},
		{"u_2", rtcontext.UnitKindAssistant, 2, 2, 4, 4, 1},
		{"u_3", rtcontext.UnitKindEvent, 3, 3, 5, 5, 1},
		{"u_4", rtcontext.UnitKindToolExchange, 4, 6, 6, 8, 3},
	}
	for i, w := range want {
		u := units[i]
		if u.UnitID != w.id || u.Kind != w.kind || u.StartMsgIndex != w.startIdx || u.EndMsgIndex != w.endIdx ||
			u.StartSeq != w.startSeq || u.EndSeq != w.endSeq || len(u.Messages) != w.msgCount {
			t.Fatalf("unit[%d] mismatch:\ngot:  %+v\nwant: %+v", i, u, w)
		}
		if u.EstimatedTokens == 0 {
			t.Fatalf("unit[%d] EstimatedTokens must be > 0", i)
		}
	}
}

func TestCompactionPlanSchemaPrefixSearchAndMaterialization(t *testing.T) {
	// 1. Validate OpenAI strict: true JSON Schema invariants.
	schema := rtcontext.CompactionPlanSchema()
	if schema["additionalProperties"] != false {
		t.Fatalf("root schema must set additionalProperties: false")
	}
	props := schema["properties"].(map[string]any)
	spansSchema := props["spans"].(map[string]any)
	itemSchema := spansSchema["items"].(map[string]any)
	if itemSchema["additionalProperties"] != false {
		t.Fatalf("span item schema must set additionalProperties: false")
	}
	itemProps := itemSchema["properties"].(map[string]any)
	itemReq := itemSchema["required"].([]any)
	if len(itemReq) != len(itemProps) {
		t.Fatalf("strict: true requires ALL %d properties in required, got %d", len(itemProps), len(itemReq))
	}
	// Validate sample plans against CompactionPlanSchema using tools.ValidateAgainstSchema (jsonschema/v6).
	validPlan := map[string]any{
		"spans": []any{
			map[string]any{
				"action":        "compact",
				"startUnitId":   "u_1",
				"endUnitId":     "u_2",
				"summary":       "Early exploration summarized.",
				"preservedRefs": []any{"ref_1"},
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
	if err := tools.ValidateAgainstSchema(schema, validPlan); err != nil {
		t.Fatalf("valid compaction plan failed JSON Schema validation: %v", err)
	}
	// Extra unknown key rejected by additionalProperties: false.
	badExtra := map[string]any{
		"spans": []any{
			map[string]any{
				"action":        "keep",
				"startUnitId":   "u_1",
				"endUnitId":     "u_1",
				"summary":       nil,
				"preservedRefs": nil,
				"extra":         true,
			},
		},
	}
	if err := tools.ValidateAgainstSchema(schema, badExtra); err == nil {
		t.Fatalf("expected schema rejection for unknown span property")
	}

	// 2. DefaultCompactionMaxOutputTokens formula (NO 4096 hard lock!).
	if got := rtcontext.DefaultCompactionMaxOutputTokens(map[string]any{"contextTokens": 200_000, "maxOutputTokens": 64_000}); got != 32_768 {
		t.Fatalf("200k/64k -> got %d, want 32768", got)
	}
	if got := rtcontext.DefaultCompactionMaxOutputTokens(map[string]any{"contextTokens": 32_000, "maxOutputTokens": 16_000}); got != 8_000 {
		t.Fatalf("32k/16k -> got %d, want 8000", got)
	}
	if got := rtcontext.DefaultCompactionMaxOutputTokens(map[string]any{"contextTokens": 2_000, "maxOutputTokens": 512}); got != 512 {
		t.Fatalf("2k/512 -> got %d, want 512", got)
	}

	// 3. O(log N) FindLongestFittingPrefix.
	nUnits := 64
	synthUnits := make([]rtcontext.ContextUnit, nUnits)
	for i := range nUnits {
		synthUnits[i] = rtcontext.ContextUnit{
			UnitID:          "u_" + string(rune('1'+(i%9))),
			EstimatedTokens: 100,
		}
	}
	calls := 0
	k, err := rtcontext.FindLongestFittingPrefix(synthUnits, 3750, func(prefix []rtcontext.ContextUnit) (uint64, error) {
		calls++
		return uint64(len(prefix)) * 100, nil
	})
	if err != nil {
		t.Fatalf("FindLongestFittingPrefix error: %v", err)
	}
	if k != 37 {
		t.Fatalf("expected largest fitting prefix k=37, got %d", k)
	}
	if calls > 10 {
		t.Fatalf("expected O(log N) calls <= 10 for N=64, got %d", calls)
	}
	// Even [u_1] exceeds budget -> returns 0 with zero model call!
	k0, err := rtcontext.FindLongestFittingPrefix(synthUnits, 50, func(prefix []rtcontext.ContextUnit) (uint64, error) {
		return uint64(len(prefix)) * 100, nil
	})
	if err != nil || k0 != 0 {
		t.Fatalf("expected k=0 when [u_1] exceeds budget, got (%d, %v)", k0, err)
	}

	// 4. ValidateAndMaterializeCompactionPlanForPrefix anchors CoveredThroughSeq strictly to u_k.EndSeq.
	bigText := strings.Repeat("verbose historical output line\n", 40)
	prefix := rtcontext.PartitionContextUnits([]rtcontext.IndexedMessage{
		{Index: 0, CommitSeq: 10, Message: map[string]any{"index": 0, "role": "user", "content": bigText}},
		{Index: 1, CommitSeq: 14, Message: map[string]any{"index": 1, "role": "assistant", "content": bigText}},
		{Index: 2, CommitSeq: 19, Message: map[string]any{"index": 2, "role": "user", "content": "keep this exact final constraint"}},
	})
	mat, err := rtcontext.ValidateAndMaterializeCompactionPlanForPrefix(validPlan, prefix)
	if err != nil {
		t.Fatalf("ValidateAndMaterializeCompactionPlanForPrefix failed: %v", err)
	}
	if mat.View.CoveredThroughSeq != 19 || mat.View.CoveredThroughMsgIndex != 2 {
		t.Fatalf("expected CoveredThroughSeq=19, MsgIndex=2; got (%d, %d)", mat.View.CoveredThroughSeq, mat.View.CoveredThroughMsgIndex)
	}
	if len(mat.AnchorMessages) != 1 || mat.AnchorMessages[0]["role"] != "event" || mat.AnchorMessages[0]["event"] != records.EventCompactedContextAnchor {
		t.Fatalf("expected 1 transient compacted_context_anchor event, got %+v", mat.AnchorMessages)
	}
	if mat.AfterTokens >= mat.BeforeTokens {
		t.Fatalf("expected net token reduction, got before=%d after=%d", mat.BeforeTokens, mat.AfterTokens)
	}

	// Reject span referencing unit outside prefix [u_1..u_k].
	outOfPrefix := map[string]any{
		"spans": []any{
			map[string]any{"action": "compact", "startUnitId": "u_1", "endUnitId": "u_99", "summary": "bad", "preservedRefs": nil},
		},
	}
	if _, err := rtcontext.ValidateAndMaterializeCompactionPlanForPrefix(outOfPrefix, prefix); !errors.IsCode(err, "unknown-unit-id") {
		t.Fatalf("expected unknown-unit-id for out-of-prefix unit, got %v", err)
	}
}

func TestRequestAssemblyAndBudgetProjection(t *testing.T) {
	// Headroom formula check: override ?? min(ctx/4, max(1024, ceil(ctx*0.05))).
	if h := rtcontext.ComputeHeadroomTokens(128_000, nil); h != 6_400 {
		t.Fatalf("ComputeHeadroomTokens(128k) = %d, want 6400", h)
	}
	if h := rtcontext.ComputeHeadroomTokens(8_000, nil); h != 1_024 {
		t.Fatalf("ComputeHeadroomTokens(8k) = %d, want 1024", h)
	}
	if h := rtcontext.ComputeHeadroomTokens(2_048, nil); h != 512 {
		t.Fatalf("ComputeHeadroomTokens(2048) = %d, want 512", h)
	}
	ov := uint64(3_000)
	if h := rtcontext.ComputeHeadroomTokens(128_000, &ov); h != 3_000 {
		t.Fatalf("ComputeHeadroomTokens override = %d, want 3000", h)
	}

	// ProjectContextBudget threshold flags.
	proj := rtcontext.ProjectContextBudget(rtcontext.ContextBudgetInput{
		ContextTokens:    100_000,
		MaxOutputTokens:  10_000,
		RawEstimate:      60_000,
		CalibrationRatio: 1.5, // calibrated = 90_000 > avail(85_000)
	})
	if proj.HeadroomTokens != 5_000 || proj.AvailableInputBudget != 85_000 {
		t.Fatalf("unexpected budget window: %+v", proj)
	}
	if proj.CalibratedEstimate != 90_000 || !proj.ShouldBackgroundCompact || !proj.ShouldBlockingCompact || !proj.IsOverBudget {
		t.Fatalf("unexpected calibrated flags: %+v", proj)
	}

	// AssembleModelRequest end-to-end with 4-segment tools, CompactionView, Layer 7 notice, and L2 estimate.
	snap, profSingle, _ := testSurfaceAndProfiles(t)
	conv := &records.ConversationRecord{
		ConversationID: "main",
		ProfileKey:     profSingle.ID,
		ToolPool:       records.ConversationToolPool{Mode: "locked", Tools: []string{"echo_tool"}},
		ActiveBinding:  records.ActiveBinding{Model: "acme/multi-effort", LoadedSkills: []string{"domain/alpha"}},
		ActiveBranchID: "b1",
	}
	eval := surface.EvaluateConversationTools(surface.ToolPoolEvalInput{
		Snapshot:     snap,
		Profile:      profSingle,
		Conversation: conv,
		BuiltinTools: tools.BuiltinToolCatalog(nil),
	})
	req, budget, err := rtcontext.AssembleModelRequest(rtcontext.AssembleRequestInput{
		Snapshot:     snap,
		Profile:      profSingle,
		Conversation: conv,
		ToolEval:     &eval,
		ToolChoice:   "auto",
		RawMessages: []map[string]any{
			{"index": 0, "role": "user", "content": "Hello Solaris!"},
		},
		Layer7Notices: []rtcontext.Layer7Notice{
			{Event: records.EventToolChangesNotice, Content: "<tool_changes>\nAdded tools: echo_tool\n</tool_changes>"},
		},
	})
	if err != nil {
		t.Fatalf("AssembleModelRequest failed: %v", err)
	}
	if req.Model != "multi-effort" || req.ActiveModelKey != "acme/multi-effort" || req.ActiveModelBindingHash == "" {
		t.Fatalf("unexpected wire request identity: model=%q key=%q hash=%q", req.Model, req.ActiveModelKey, req.ActiveModelBindingHash)
	}
	if req.ReasoningEffort != "" {
		t.Fatalf("expected empty ReasoningEffort when activeBinding.Effort is nil, got %q", req.ReasoningEffort)
	}
	if len(req.Tools) != len(eval.Tools) || req.ToolChoice != "auto" {
		t.Fatalf("expected %d wire tools and toolChoice=auto, got %d / %q", len(eval.Tools), len(req.Tools), req.ToolChoice)
	}
	if budget.RawEstimate == 0 || budget.CalibratedEstimate != budget.RawEstimate {
		t.Fatalf("expected positive uncalibrated estimate, got %+v", budget)
	}

	// SidebandToolsDisabled strips tools & toolChoice and folds tool history.
	reqDisabled, _, err := rtcontext.AssembleModelRequest(rtcontext.AssembleRequestInput{
		Snapshot:     snap,
		Profile:      profSingle,
		Conversation: conv,
		ToolEval:     &eval,
		ToolChoice:   "auto",
		ToolsMode:    definitions.SidebandToolsDisabled,
		RawMessages: []map[string]any{
			{"index": 0, "role": "user", "content": "run"},
			{
				"index": 1, "role": "assistant", "content": "",
				"blocks":    []map[string]any{{"type": "reasoning", "text": "think"}},
				"toolCalls": []map[string]any{{"id": "c1", "name": "echo_tool", "arguments": "{}"}},
			},
			{"index": 2, "role": "tool", "callId": "c1", "content": "done"},
		},
	})
	if err != nil {
		t.Fatalf("AssembleModelRequest disabled mode failed: %v", err)
	}
	if len(reqDisabled.Tools) != 0 || reqDisabled.ToolChoice != "" {
		t.Fatalf("SidebandToolsDisabled must omit tools and toolChoice")
	}
	if reqDisabled.Messages[2]["role"] != "user" {
		t.Fatalf("SidebandToolsDisabled must fold role:tool to role:user")
	}
}

func TestSelectBoundedLateSettledAndMaterialize(t *testing.T) {
	// 4 escape-heavy items (~195 KiB serialized each) MUST split cleanly within 768 KiB!
	big := strings.Repeat("\"\\\n\x00x", 15_000)
	if util.SerializedInnerJSONBytes(big) > definitions.MaxToolOutputBytes {
		t.Fatalf("test fixture unexpectedly exceeded MaxToolOutputBytes")
	}
	candidates := make([]rtcontext.LateSettledCandidate, 4)
	for i := range 4 {
		candidates[i] = rtcontext.LateSettledCandidate{
			CallRef:       "c_" + string(rune('0'+i)),
			CallID:        "id_" + string(rune('0'+i)),
			Name:          "slow",
			Status:        "completed",
			Content:       big,
			IsError:       false,
			TerminalOrder: uint64(i + 1),
			ReceiptParts: []records.StoredMessagePart{
				{Type: "text", Text: "preview"},
				{Type: "image", MediaType: "image/png", Bytes: 128, ArtifactRef: strings.Repeat("a", 64)},
			},
		}
	}

	selected := rtcontext.SelectBoundedLateSettled(candidates, 0)
	if len(selected) == 0 || len(selected) >= 4 {
		t.Fatalf("expected budgeted split (1..3 items), got %d", len(selected))
	}

	ev := rtcontext.MaterializeLateSchedulingResults(selected)
	if ev.Event != records.EventToolSchedulingResults {
		t.Fatalf("unexpected event kind %q", ev.Event)
	}
	// Image parts preserved alongside leading text payload!
	if len(ev.Parts) != 1+len(selected) || ev.Parts[0].Type != "text" || ev.Parts[1].Type != "image" {
		t.Fatalf("expected text + %d preserved image parts, got %+v", len(selected), ev.Parts)
	}
	rawEv, err := util.MarshalNoEscape(ev)
	if err != nil {
		t.Fatalf("marshal event: %v", err)
	}
	if len(rawEv) > rtcontext.MaxLateSettledRowBytes {
		t.Fatalf("materialized event alone exceeded 768 KiB: %d", len(rawEv))
	}

	// Single-item forward progress guarantee even when 1 candidate alone exceeds 768 KiB.
	huge := []rtcontext.LateSettledCandidate{
		{
			CallRef: "c_huge",
			CallID:  "id_huge",
			Name:    "slow",
			Status:  "completed",
			Content: strings.Repeat("x", 600_000),
		},
	}
	selHuge := rtcontext.SelectBoundedLateSettled(huge, 0)
	if len(selHuge) != 1 {
		t.Fatalf("expected single-item forward progress, got %d items", len(selHuge))
	}
}

func TestRecallSearchReadAndReceiptFormatting(t *testing.T) {
	rawMsgs := []map[string]any{
		{"index": uint64(0), "role": "user", "content": "Investigate database deadlock in checkout service"},
		{"index": uint64(1), "role": "assistant", "content": "Found row lock contention in checkout service"},
		{"index": uint64(2), "role": "user", "content": "Check payment timeout logs"},
		{"index": uint64(3), "role": "assistant", "content": strings.Repeat("archived verbatim database trace line 0123456789\n", 500)},
		{"index": uint64(4), "role": "event", "event": records.EventDelegationSettled, "content": "payment timeout resolved"},
	}
	indexed := make([]rtcontext.IndexedMessage, len(rawMsgs))
	for i, m := range rawMsgs {
		indexed[i] = rtcontext.IndexedMessage{Index: uint64(i), CommitSeq: uint64(i + 2), Message: m}
	}
	compView := &records.CompactionViewRecord{
		ViewID:                 "cv_1",
		ConversationID:         "main",
		CoveredThroughSeq:      5,
		CoveredThroughMsgIndex: 3,
		Entries: []records.CompactionViewEntry{
			{
				Kind:          "compact",
				SummaryID:     "c_1",
				StartUnitID:   "u_1",
				EndUnitID:     "u_4",
				StartMsgIndex: 0,
				EndMsgIndex:   3,
				Summary:       "Investigated database deadlock in checkout service",
				PreservedRefs: []string{"call_db_42"},
				UnitRanges: []records.CompactionUnitRange{
					{UnitID: "u_1", StartMsgIndex: 0, EndMsgIndex: 0},
					{UnitID: "u_2", StartMsgIndex: 1, EndMsgIndex: 1},
					{UnitID: "u_3", StartMsgIndex: 2, EndMsgIndex: 2},
					{UnitID: "u_4", StartMsgIndex: 3, EndMsgIndex: 3},
				},
			},
		},
	}

	env := rtcontext.RecallExecutionEnv{
		ConversationID: "main",
		ArtifactsDir:   filepath.Join(t.TempDir(), "artifacts"),
		RawMessages:    rawMsgs,
		Indexed:        indexed,
		CompactionView: compView,
		BudgetBytes:    2_048,
	}

	// 1. Search mode finds deadlock checkout with BM25F and fits strictly inside 2048 B budget.
	sPayload, sEncoded, err := rtcontext.ExecuteRecall(env, rtcontext.RecallArgs{
		Mode:  rtcontext.RecallModeSearch,
		Query: "deadlock checkout",
	})
	if err != nil {
		t.Fatalf("ExecuteRecall(search): %v", err)
	}
	if util.SerializedInnerJSONBytes(sEncoded) > 2_048 {
		t.Fatalf("search receipt exceeded budget 2048: got %d", util.SerializedInnerJSONBytes(sEncoded))
	}
	hits, _ := sPayload["hits"].([]map[string]any)
	if len(hits) == 0 || hits[0]["unitId"] != "u_1" {
		t.Fatalf("expected top search hit u_1, got %#v", sPayload["hits"])
	}

	// Wildcard "*" honors limit=1 and issues watermark cursor rc1.*.
	lim1 := 1
	wPayload, wEncoded, err := rtcontext.ExecuteRecall(env, rtcontext.RecallArgs{
		Mode:  rtcontext.RecallModeSearch,
		Query: "*",
		Limit: &lim1,
	})
	if err != nil {
		t.Fatalf("ExecuteRecall(wildcard): %v", err)
	}
	if util.SerializedInnerJSONBytes(wEncoded) > 2_048 {
		t.Fatalf("wildcard receipt exceeded budget 2048: got %d", util.SerializedInnerJSONBytes(wEncoded))
	}
	wHits, _ := wPayload["hits"].([]map[string]any)
	if len(wHits) != 1 || wPayload["hasMore"] != true {
		t.Fatalf("expected 1 wildcard hit with hasMore=true, got %#v", wPayload)
	}
	nextCur, _ := wPayload["nextCursor"].(string)
	if !strings.HasPrefix(nextCur, "rc1.") {
		t.Fatalf("expected rc1.* nextCursor, got %q", nextCur)
	}

	// 2. Range mode folds huge message u_4 cleanly inside 2048 B with zero p1. wrapping.
	rPayload, rEncoded, err := rtcontext.ExecuteRecall(env, rtcontext.RecallArgs{
		Mode:        rtcontext.RecallModeRange,
		StartUnitID: "c_1",
		EndUnitID:   "c_1",
		Detail:      rtcontext.RecallDetailCompact,
	})
	if err != nil {
		t.Fatalf("ExecuteRecall(range): %v", err)
	}
	if util.SerializedInnerJSONBytes(rEncoded) > 2_048 {
		t.Fatalf("range receipt exceeded budget 2048: got %d", util.SerializedInnerJSONBytes(rEncoded))
	}
	if _, hasTrunc := rPayload["truncated"]; hasTrunc {
		t.Fatalf("v2.0.0 recall_context MUST NOT emit legacy truncated/p1. overflow envelope: %#v", rPayload)
	}
	if _, hasArt := rPayload["artifactRef"]; hasArt {
		t.Fatalf("v2.0.0 recall_context MUST NOT emit secondary p1. artifactRef: %#v", rPayload)
	}

	// 3. MessageSlice mode slices huge archived message #3 losslessly within budget.
	idx3 := uint64(3)
	off0 := 0
	mPayload, mEncoded, err := rtcontext.ExecuteRecall(env, rtcontext.RecallArgs{
		Mode:         rtcontext.RecallModeSlice,
		MessageIndex: &idx3,
		Offset:       &off0,
	})
	if err != nil {
		t.Fatalf("ExecuteRecall(messageSlice): %v", err)
	}
	if util.SerializedInnerJSONBytes(mEncoded) > 2_048 {
		t.Fatalf("messageSlice receipt exceeded budget 2048: got %d", util.SerializedInnerJSONBytes(mEncoded))
	}
	if mPayload["done"] != false {
		t.Fatalf("expected done=false slicing huge message under 2048 B budget, got %#v", mPayload)
	}
}

func TestProjectMessagesForModelSameOriginAndImagePlaceholder(t *testing.T) {
	msgs := []map[string]any{
		{
			"role":             "assistant",
			"model":            "acme/other",
			"modelBindingHash": "hash_foreign",
			"content":          "foreign reply",
			"blocks": []map[string]any{
				{
					"type":             "reasoning",
					"text":             "foreign thought",
					"signature":        "sig_f",
					"redactedData":     "red_f",
					"encryptedContent": "enc_f",
					"reasoningId":      "rs_f",
					"reasoningFormat":  "content",
					"reasoningSummary": "sum_f",
				},
				{"type": "reasoning", "text": "", "redactedData": "empty_red"},
				{"type": "text", "text": "foreign reply"},
			},
		},
		{
			"role":             "assistant",
			"model":            "acme/multi-effort",
			"modelBindingHash": "hash_same",
			"content":          "same reply",
			"blocks": []map[string]any{
				{
					"type":             "reasoning",
					"text":             "same thought",
					"signature":        "sig_s",
					"encryptedContent": "enc_s",
					"reasoningId":      "rs_s",
					"reasoningFormat":  "summary",
					"reasoningSummary": "sum_s",
				},
				{"type": "text", "text": "same reply"},
			},
		},
		{
			"role":    "event",
			"event":   records.EventRouteHandoff,
			"content": records.RouteHandoffMessage,
			"meta":    map[string]any{"fromModel": "acme/other"},
		},
		{
			"role":    "user",
			"content": "look at image",
			"parts": []map[string]any{
				{"type": "text", "text": "look at image"},
				{"type": "image", "mediaType": "image/png", "bytes": 256, "artifactRef": strings.Repeat("b", 64)},
			},
		},
	}

	projected, err := rtcontext.ProjectMessagesForModel(msgs, "", false, "acme/multi-effort", "hash_same")
	if err != nil {
		t.Fatalf("ProjectMessagesForModel failed: %v", err)
	}

	// Foreign assistant strips all origin-bound fields and drops empty reasoning block.
	fBlocks := projected[0]["blocks"].([]map[string]any)
	if len(fBlocks) != 2 || fBlocks[0]["text"] != "foreign thought" {
		t.Fatalf("unexpected foreign blocks: %+v", fBlocks)
	}
	for _, forbidden := range []string{"signature", "redactedData", "encryptedContent", "reasoningId", "reasoningFormat", "reasoningSummary"} {
		if _, exists := fBlocks[0][forbidden]; exists {
			t.Fatalf("foreign reasoning block leaked %q", forbidden)
		}
	}

	// Same-origin assistant preserves all reasoning metadata.
	sBlocks := projected[1]["blocks"].([]map[string]any)
	if sBlocks[0]["signature"] != "sig_s" || sBlocks[0]["encryptedContent"] != "enc_s" || sBlocks[0]["reasoningSummary"] != "sum_s" {
		t.Fatalf("same-origin reasoning metadata lost: %+v", sBlocks[0])
	}

	// Event strips meta.
	if _, hasMeta := projected[2]["meta"]; hasMeta {
		t.Fatalf("projected role:event must strip meta")
	}

	// Non-image model replaces image part with deterministic omitted placeholder.
	if !strings.Contains(projected[3]["content"].(string), "[Image omitted: image/png, 256 bytes, ref=bbbbbbbbbbbb") {
		t.Fatalf("expected omitted image placeholder, got %q", projected[3]["content"])
	}
	if _, hasParts := projected[3]["parts"]; hasParts {
		t.Fatalf("text-only projection must omit parts")
	}
}

func TestMultiGenCompactionPlanErrorsAndBuildLayer7Notices(t *testing.T) {
	// Multi-gen compaction plan validation error matrix & gen-2 rollup.
	longA := strings.Repeat("detailed log line A\n", 35)
	longB := strings.Repeat("detailed log line B\n", 35)
	msgs := []rtcontext.IndexedMessage{
		{Index: 0, CommitSeq: 2, Message: map[string]any{"index": 0, "role": "user", "content": longA}},
		{Index: 1, CommitSeq: 3, Message: map[string]any{"index": 1, "role": "assistant", "content": longB}},
		{Index: 2, CommitSeq: 4, Message: map[string]any{"index": 2, "role": "user", "content": "active constraint"}},
	}
	gen1Units := rtcontext.PartitionContextUnits(msgs)

	// Error matrix
	errCases := []struct {
		name string
		plan any
		code string
	}{
		{"invalid-span-action", map[string]any{"spans": []any{map[string]any{"action": "drop", "startUnitId": "u_1", "endUnitId": "u_3", "summary": nil, "preservedRefs": nil}}}, "invalid-span-action"},
		{"gap", map[string]any{"spans": []any{map[string]any{"action": "compact", "startUnitId": "u_2", "endUnitId": "u_3", "summary": "s", "preservedRefs": nil}}}, "non-contiguous-or-overlapping-span"},
		{"incomplete", map[string]any{"spans": []any{map[string]any{"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "s", "preservedRefs": nil}}}, "incomplete-partition"},
		{"all-keep", map[string]any{"spans": []any{map[string]any{"action": "keep", "startUnitId": "u_1", "endUnitId": "u_3", "summary": nil, "preservedRefs": nil}}}, "no-compact-span"},
		{"empty-summary", map[string]any{"spans": []any{map[string]any{"action": "compact", "startUnitId": "u_1", "endUnitId": "u_3", "summary": "   ", "preservedRefs": nil}}}, "empty-compact-summary"},
		{"no-reduction", map[string]any{"spans": []any{
			map[string]any{"action": "keep", "startUnitId": "u_1", "endUnitId": "u_2", "summary": nil, "preservedRefs": nil},
			map[string]any{"action": "compact", "startUnitId": "u_3", "endUnitId": "u_3", "summary": strings.Repeat("inflated summary ", 40), "preservedRefs": nil},
		}}, "no-net-token-reduction"},
	}
	for _, tc := range errCases {
		if _, err := rtcontext.ValidateAndMaterializeCompactionPlanForPrefix(tc.plan, gen1Units); !errors.IsCode(err, tc.code) {
			t.Errorf("%s: expected error code %q, got %v", tc.name, tc.code, err)
		}
	}

	// Gen 1 valid compaction -> [c_1 (u_1..u_2), keep u_3]
	gen1Plan := map[string]any{
		"spans": []any{
			map[string]any{"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Gen 1 summary", "preservedRefs": []any{"ref_a"}},
			map[string]any{"action": "keep", "startUnitId": "u_3", "endUnitId": "u_3", "summary": nil, "preservedRefs": nil},
		},
	}
	mat1, err := rtcontext.ValidateAndMaterializeCompactionPlanForPrefix(gen1Plan, gen1Units)
	if err != nil {
		t.Fatalf("gen1 compaction failed: %v", err)
	}

	// Append tail messages & run BuildLogicalUnits + Gen 2 compaction rolling up c_1 + u_3 -> c_2.
	msgsGen2 := append(msgs,
		rtcontext.IndexedMessage{Index: 3, CommitSeq: 7, Message: map[string]any{"index": 3, "role": "assistant", "content": longA}},
		rtcontext.IndexedMessage{Index: 4, CommitSeq: 8, Message: map[string]any{"index": 4, "role": "user", "content": "final ask"}},
	)
	gen2Units, nextU, nextC := rtcontext.BuildLogicalUnits(msgsGen2, &mat1.View)
	if len(gen2Units) != 4 || gen2Units[0].UnitID != "c_1" || gen2Units[1].UnitID != "u_3" || gen2Units[2].UnitID != "u_4" || gen2Units[3].UnitID != "u_5" {
		t.Fatalf("unexpected gen2 units (nextU=%d, nextC=%d): %+v", nextU, nextC, gen2Units)
	}
	gen2Plan := map[string]any{
		"spans": []any{
			map[string]any{"action": "compact", "startUnitId": "c_1", "endUnitId": "u_4", "summary": "Gen 2 rolled up", "preservedRefs": nil},
			map[string]any{"action": "keep", "startUnitId": "u_5", "endUnitId": "u_5", "summary": nil, "preservedRefs": nil},
		},
	}
	mat2, err := rtcontext.MaterializeCompactionPlanWithContext(gen2Plan, gen2Units, rtcontext.CompactionMaterializeOptions{
		ConversationID: "main",
		BranchID:       "b1",
		ParentView:     &mat1.View,
	})
	if err != nil {
		t.Fatalf("gen2 compaction failed: %v", err)
	}
	if mat2.View.Entries[0].SummaryID != "c_2" || mat2.View.Entries[0].Kind != "compact" {
		t.Fatalf("expected monotonic summaryId c_2, got %+v", mat2.View.Entries[0])
	}
	// ResolveUnitPhysicalRange resolves historical nested u_1 through gen 2 view!
	sIdx, eIdx, ok := rtcontext.ResolveUnitPhysicalRange("u_1", msgsGen2, &mat2.View)
	if !ok || sIdx != 0 || eIdx != 0 {
		t.Fatalf("ResolveUnitPhysicalRange(u_1) through gen2 view failed: (%d, %d, %v)", sIdx, eIdx, ok)
	}

	// BuildLayer7Notices: fixed order [task_board_notice, tool_changes_notice].
	dir := t.TempDir()
	j, err := storage.OpenJournal(filepath.Join(dir, "journal.jsonl"), storage.JournalOpenOptions{
		SessionID:    "sess_l7",
		ArtifactsDir: filepath.Join(dir, "artifacts"),
	})
	if err != nil {
		t.Fatalf("open journal: %v", err)
	}
	t.Cleanup(func() { _ = j.Close() })

	_, profSingle, _ := testSurfaceAndProfiles(t)
	profTB := surface.CloneProfile(profSingle)
	tbCfg := definitions.DefaultTaskBoardConfig()
	profTB.TaskBoard = &tbCfg

	_, err = j.Append([]storage.Change{
		{ID: records.SessionMetaKey, Value: map[string]any{"sessionId": "sess_l7", "schemaVersion": records.SessionSchemaVersion, "rootConversationId": "main", "foregroundConversationId": "main", "createdAt": "2026-01-01T00:00:00.000Z"}},
		{ID: records.TaskBoardKey("main"), Value: map[string]any{
			"conversationId":       "main",
			"rev":                  1,
			"updatedAt":            "2026-01-01T00:00:00.000Z",
			"lastUpdatedStep":      0,
			"lastUpdatedCommitSeq": 1,
			"lastUpdatedMsgIndex":  -1,
			"activeHeadline":       "Step 1",
			"summary":              map[string]any{"rev": 1, "total": 1, "pending": 0, "inProgress": 1, "done": 0, "blocked": 0, "skipped": 0},
			"items": []any{
				map[string]any{"id": "t1", "title": "Step 1", "status": "in_progress", "updatedAt": "2026-01-01T00:00:00.000Z"},
			},
		}},
		{ID: records.RequestKey("req_prev"), Value: map[string]any{
			"requestRef":        "req_prev",
			"conversationId":    "main",
			"owner":             map[string]any{"conversationId": "main", "turnId": "t1"},
			"model":             "acme/single-effort",
			"purpose":           "turn",
			"announcedToolPool": map[string]any{"standalone": []any{"echo_tool"}, "groups": map[string]any{}},
			"result": map[string]any{
				"text":   "hi",
				"blocks": []any{map[string]any{"type": "text", "text": "hi"}},
				"stop":   "stop",
			},
			"createdAt": "2026-01-01T00:00:01.000Z",
		}},
		{ID: records.MessageKey("main", 0), Value: map[string]any{
			"index":       0,
			"role":        "assistant",
			"content":     "hi",
			"blocks":      []any{map[string]any{"type": "text", "text": "hi"}},
			"responseRef": "req_prev",
			"createdAt":   "2026-01-01T00:00:01.000Z",
		}},
	})
	if err != nil {
		t.Fatalf("seed journal: %v", err)
	}

	currPool := surface.AnnouncedToolPool{
		Standalone: []string{"echo_tool", "new_tool"},
		Groups:     map[string]surface.AnnouncedToolGroup{},
	}
	notices, err := rtcontext.BuildLayer7Notices(j, "main", profTB, nil, currPool, true)
	if err != nil {
		t.Fatalf("BuildLayer7Notices failed: %v", err)
	}
	if len(notices) != 2 || notices[0].Event != records.EventTaskBoardNotice || notices[1].Event != records.EventToolChangesNotice {
		t.Fatalf("expected [task_board_notice, tool_changes_notice], got %+v", notices)
	}
	if !strings.Contains(notices[1].Content, "Added tools: new_tool") {
		t.Fatalf("expected Added tools: new_tool in notice, got %q", notices[1].Content)
	}
}

func TestCollectUndeliveredLateSettledAndDeliveryPreview(t *testing.T) {
	ws := map[string]any{
		"call:c2": map[string]any{
			"callRef":        "c2",
			"callId":         "id2",
			"conversationId": "main",
			"turnId":         "t1",
			"name":           "tool_b",
			"status":         "failed",
			"receiptContent": "err msg",
			"receiptIsError": true,
			"receiptParts":   []any{map[string]any{"type": "image", "mediaType": "image/png", "bytes": 64}},
			"schedule":       map[string]any{"ack": "running", "terminalOrder": 2},
		},
		"call:c1": map[string]any{
			"callRef":        "c1",
			"callId":         "id1",
			"conversationId": "main",
			"turnId":         "t1",
			"name":           "tool_a",
			"status":         "completed",
			"receiptContent": "new-receipt",
			"receiptIsError": false,
			"schedule":       map[string]any{"ack": "queued", "terminalOrder": 1, "content": "legacy-content"},
		},
		"call:c3": map[string]any{
			"callRef":         "c3",
			"callId":          "id3",
			"conversationId":  "main",
			"turnId":          "t1",
			"name":            "tool_c",
			"status":          "running",
			"dispatchStarted": true,
			"receiptContent":  "must-ignore-running",
			"schedule":        map[string]any{"ack": "running"},
		},
	}

	undelivered := rtcontext.CollectUndeliveredLateSettled(ws, "main", "t1")
	if len(undelivered) != 2 || undelivered[0].CallRef != "c1" || undelivered[1].CallRef != "c2" {
		t.Fatalf("expected [c1, c2] ordered by terminalOrder, got %+v", undelivered)
	}
	if undelivered[0].Content != "legacy-content" {
		t.Fatalf("expected legacy schedule.content preference, got %q", undelivered[0].Content)
	}

	// Error item images MUST NOT be copied into materialized event parts!
	ev := rtcontext.MaterializeLateSchedulingResults(undelivered)
	if len(ev.Parts) != 0 {
		t.Fatalf("expected error item images excluded from parts, got %+v", ev.Parts)
	}

	// BuildSchedulingDeliveryMessage includes both settled and active items!
	preview, ok := rtcontext.BuildSchedulingDeliveryMessage(ws, "main", "t1")
	if !ok || preview["role"] != "event" || preview["event"] != records.EventToolSchedulingResults {
		t.Fatalf("unexpected delivery preview: ok=%v msg=%+v", ok, preview)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(preview["content"].(string)), &payload); err != nil {
		t.Fatalf("invalid preview content JSON: %v", err)
	}
	if len(payload["settled"].([]any)) != 2 || len(payload["active"].([]any)) != 1 {
		t.Fatalf("expected 2 settled and 1 active in preview, got %+v", payload)
	}
}

func makeLargeTestPNG(width, height uint32, padBytes int) []byte {
	var buf bytes.Buffer
	buf.Write([]byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'})
	_ = binary.Write(&buf, binary.BigEndian, uint32(13))
	buf.WriteString("IHDR")
	_ = binary.Write(&buf, binary.BigEndian, width)
	_ = binary.Write(&buf, binary.BigEndian, height)
	buf.Write([]byte{8, 2, 0, 0, 0})
	_ = binary.Write(&buf, binary.BigEndian, uint32(0))
	if padBytes > 0 {
		buf.Write(bytes.Repeat([]byte{'X'}, padBytes))
	}
	return buf.Bytes()
}

func TestB_P1_31_ImageTokenEstimationAndUnlockedHydration(t *testing.T) {
	// 1. EstimateMessagesTokens preserves ALL non-image text parts across messages AND counts BOTH
	//    inline `data` and offloaded `artifactRef` images via dimensions/fallback with ZERO disk I/O.
	companionText1 := strings.Repeat("companion-text-one ", 40)
	otherMsgText := strings.Repeat("other-message-text-part ", 40)
	toolNoteText := strings.Repeat("tool-companion-note ", 30)

	withImages := []map[string]any{
		{
			"role":    "user",
			"content": "",
			"parts": []map[string]any{
				{"type": "text", "text": companionText1},
				{"type": "image", "mediaType": "image/png", "data": strings.Repeat("A", 100_000), "width": 1024, "height": 1024},
			},
		},
		{
			"role":    "user",
			"content": "",
			"parts": []map[string]any{
				{"type": "text", "text": otherMsgText},
			},
		},
		{
			"role":    "tool",
			"callId":  "c1",
			"content": "ok",
			"parts": []map[string]any{
				{"type": "text", "text": toolNoteText},
				{"type": "image", "mediaType": "image/png", "artifactRef": strings.Repeat("a", 64), "width": 512, "height": 512},
			},
		},
		{
			"role":    "event",
			"event":   records.EventToolSchedulingResults,
			"content": "event body",
			"parts": []map[string]any{
				{"type": "image", "mediaType": "image/png", "artifactRef": strings.Repeat("b", 64)},
			},
		},
	}

	textOnlyBaseline := []map[string]any{
		{
			"role":    "user",
			"content": "",
			"parts":   []map[string]any{{"type": "text", "text": companionText1}},
		},
		{
			"role":    "user",
			"content": "",
			"parts":   []map[string]any{{"type": "text", "text": otherMsgText}},
		},
		{
			"role":    "tool",
			"callId":  "c1",
			"content": "ok",
			"parts":   []map[string]any{{"type": "text", "text": toolNoteText}},
		},
		{
			"role":    "event",
			"event":   records.EventToolSchedulingResults,
			"content": "event body",
		},
	}

	expectedVision := estimate.EstimateImagePartTokens(map[string]any{"width": 1024, "height": 1024}) +
		estimate.EstimateImagePartTokens(map[string]any{"width": 512, "height": 512}) +
		estimate.DefaultVisionFallbackTokens // 765 + 255 + 1600 = 2620
	gotWithImages := rtcontext.EstimateMessagesTokens(withImages)
	gotBaseline := rtcontext.EstimateMessagesTokens(textOnlyBaseline)
	if gotWithImages != gotBaseline+expectedVision {
		t.Fatalf("EstimateMessagesTokens = %d, want baseline(%d) + vision(%d) = %d",
			gotWithImages, gotBaseline, expectedVision, gotBaseline+expectedVision)
	}
	// Dropping otherMsgText must reduce the estimate (proving text parts on non-image messages were NOT stripped!).
	reducedBaseline := append([]map[string]any(nil), textOnlyBaseline...)
	reducedBaseline[1] = map[string]any{"role": "user", "content": ""}
	if rtcontext.EstimateMessagesTokens(reducedBaseline) >= gotBaseline {
		t.Fatalf("expected non-image message text parts to contribute to EstimateMessagesTokens")
	}

	// 2. AssembleModelRequest(SkipImageHydration: true) performs ZERO disk I/O while accurately
	//    estimating vision tokens, and HydrateModelMessages hydrates outside lock identically to eager mode.
	artifactsDir := filepath.Join(t.TempDir(), "artifacts")
	rawPNG := makeLargeTestPNG(1024, 512, 10_000) // > 8 KiB -> offloads to <sha256>.bin
	expectedB64 := base64.StdEncoding.EncodeToString(rawPNG)
	storedImg, err := tools.PersistImagePart(artifactsDir, definitions.ContentPart{
		Type:      "image",
		MediaType: "image/png",
		Data:      expectedB64,
	})
	if err != nil {
		t.Fatalf("PersistImagePart: %v", err)
	}
	if storedImg.ArtifactRef == "" || storedImg.Data != "" {
		t.Fatalf("expected >8 KiB image offloaded to artifactRef, got %+v", storedImg)
	}

	visionProvider := map[string]any{
		"id":      "vis",
		"type":    "chat-completions",
		"baseUrl": "https://api.vis.example/v1",
		"auth":    map[string]any{"scheme": "bearer", "credentialRef": "vis-key"},
		"models": []any{
			map[string]any{
				"id":              "vision-1",
				"contextTokens":   128_000,
				"maxOutputTokens": 4_096,
				"inputModalities": []any{"text", "image"},
			},
		},
	}
	prof, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID:           "vis-prof",
		Instructions: "Vision helper.",
		Models: definitions.ProfileModelsOptions{
			Default: "vis/vision-1",
			Allowed: []string{"vis/vision-1"},
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}
	snap, err := surface.BuildSurfaceSnapshot(surface.BuildSurfaceOptions{
		Generation: 1,
		Providers:  []map[string]any{visionProvider},
		Profiles:   []*definitions.ProfileDefinition{prof},
	})
	if err != nil {
		t.Fatalf("BuildSurfaceSnapshot: %v", err)
	}

	rawMsgs := []map[string]any{
		{
			"index":   uint64(0),
			"role":    "user",
			"content": "inspect screenshot",
			"parts": []map[string]any{
				{"type": "text", "text": "inspect screenshot"},
				{
					"type":        "image",
					"mediaType":   storedImg.MediaType,
					"bytes":       storedImg.Bytes,
					"artifactRef": storedImg.ArtifactRef,
					"width":       storedImg.Width,
					"height":      storedImg.Height,
				},
			},
		},
	}
	textOnlyMsgs := []map[string]any{
		{
			"index":   uint64(0),
			"role":    "user",
			"content": "inspect screenshot",
		},
	}

	// Point SkipImageHydration at a NON-EXISTENT artifactsDir -> MUST succeed with zero disk I/O!
	missingDir := filepath.Join(t.TempDir(), "does-not-exist")
	reqDeferred, budgetDeferred, err := rtcontext.AssembleModelRequest(rtcontext.AssembleRequestInput{
		Snapshot:           snap,
		Profile:            prof,
		ModelKey:           "vis/vision-1",
		RawMessages:        rawMsgs,
		ArtifactsDir:       missingDir,
		SkipImageHydration: true,
	})
	if err != nil {
		t.Fatalf("AssembleModelRequest(SkipImageHydration=true) must not touch disk: %v", err)
	}
	_, budgetTextOnly, err := rtcontext.AssembleModelRequest(rtcontext.AssembleRequestInput{
		Snapshot:           snap,
		Profile:            prof,
		ModelKey:           "vis/vision-1",
		RawMessages:        textOnlyMsgs,
		ArtifactsDir:       missingDir,
		SkipImageHydration: true,
	})
	if err != nil {
		t.Fatalf("AssembleModelRequest(text-only): %v", err)
	}
	wantImgTok := estimate.EstimateImagePartTokens(map[string]any{"width": 1024, "height": 512})
	if budgetDeferred.RawEstimate != budgetTextOnly.RawEstimate+wantImgTok {
		t.Fatalf("deferred estimate %d != textOnly(%d) + vision(%d)",
			budgetDeferred.RawEstimate, budgetTextOnly.RawEstimate, wantImgTok)
	}

	// Unlocked HydrateModelMessages must produce byte-for-byte identical messages to eager assembly
	// and must not mutate reqDeferred.Messages in place.
	hydrated, err := rtcontext.HydrateModelMessages(reqDeferred.Messages, artifactsDir)
	if err != nil {
		t.Fatalf("HydrateModelMessages: %v", err)
	}
	reqEager, budgetEager, err := rtcontext.AssembleModelRequest(rtcontext.AssembleRequestInput{
		Snapshot:           snap,
		Profile:            prof,
		ModelKey:           "vis/vision-1",
		RawMessages:        rawMsgs,
		ArtifactsDir:       artifactsDir,
		SkipImageHydration: false,
	})
	if err != nil {
		t.Fatalf("AssembleModelRequest(eager): %v", err)
	}
	if budgetDeferred.RawEstimate != budgetEager.RawEstimate {
		t.Fatalf("deferred RawEstimate(%d) != eager RawEstimate(%d)", budgetDeferred.RawEstimate, budgetEager.RawEstimate)
	}
	hydratedJSON, _ := util.MarshalNoEscape(hydrated)
	eagerJSON, _ := util.MarshalNoEscape(reqEager.Messages)
	if string(hydratedJSON) != string(eagerJSON) {
		t.Fatalf("hydrated messages differ from eager messages:\nhydrated=%s\neager=%s", hydratedJSON, eagerJSON)
	}
	// Original deferred message still retains artifactRef and empty data (zero in-place mutation).
	origImgPart := reqDeferred.Messages[0]["parts"].([]map[string]any)[1]
	if origImgPart["artifactRef"] != storedImg.ArtifactRef || origImgPart["data"] != nil {
		t.Fatalf("HydrateModelMessages mutated original deferred part: %+v", origImgPart)
	}

	// Missing artifact during unlocked hydration fails cleanly with 503 artifact-unavailable.
	if _, err := rtcontext.HydrateModelMessages(reqDeferred.Messages, missingDir); !errors.IsCode(err, "artifact-unavailable") {
		t.Fatalf("expected 503 artifact-unavailable on missing artifact, got %v", err)
	}

	// Also verify toolsMode == disabled preserves offloaded artifactRef through FoldToolHistoryToText
	// and hydrates cleanly outside lock!
	toolImgMsgs := []map[string]any{
		{
			"index": uint64(0),
			"role":  "assistant",
			"toolCalls": []any{
				map[string]any{"id": "tc1", "callRef": "cr1", "name": "screenshot", "arguments": "{}"},
			},
		},
		{
			"index":   uint64(1),
			"role":    "tool",
			"callId":  "tc1",
			"callRef": "cr1",
			"content": "captured",
			"parts": []map[string]any{
				{"type": "text", "text": "captured"},
				{
					"type":        "image",
					"mediaType":   storedImg.MediaType,
					"bytes":       storedImg.Bytes,
					"artifactRef": storedImg.ArtifactRef,
					"width":       storedImg.Width,
					"height":      storedImg.Height,
				},
			},
		},
	}
	reqDisabled, _, err := rtcontext.AssembleModelRequest(rtcontext.AssembleRequestInput{
		Snapshot:           snap,
		Profile:            prof,
		ModelKey:           "vis/vision-1",
		ToolsMode:          definitions.SidebandToolsDisabled,
		RawMessages:        toolImgMsgs,
		ArtifactsDir:       missingDir,
		SkipImageHydration: true,
	})
	if err != nil {
		t.Fatalf("AssembleModelRequest(disabled, SkipImageHydration=true): %v", err)
	}
	hydratedDisabled, err := rtcontext.HydrateModelMessages(reqDisabled.Messages, artifactsDir)
	if err != nil {
		t.Fatalf("HydrateModelMessages(disabled): %v", err)
	}
	foldedToolParts := hydratedDisabled[1]["parts"].([]map[string]any)
	if foldedToolParts[1]["data"] != expectedB64 {
		t.Fatalf("expected hydrated base64 in disabled folded tool result, got %+v", foldedToolParts[1])
	}
}

func TestB_P1_32_RecallArgumentsValidationAndBuildVerbatimExcerpt(t *testing.T) {
	// 1. ParseRecallArguments accepts flat 3-mode args and strictly rejects conflicts, removed fields, and unknown keys.
	parsedRange, err := rtcontext.ParseRecallArguments(map[string]any{
		"startUnitId": "u_1",
		"endUnitId":   "u_3",
	})
	if err != nil || parsedRange.Mode != rtcontext.RecallModeRange || parsedRange.StartUnitID != "u_1" || parsedRange.EndUnitID != "u_3" || parsedRange.Detail != rtcontext.RecallDetailCompact {
		t.Fatalf("unexpected range parse result: %+v err=%v", parsedRange, err)
	}

	parsedSingle, err := rtcontext.ParseRecallArguments(map[string]any{
		"startUnitId": "c_1",
		"detail":      "full",
	})
	if err != nil || parsedSingle.Mode != rtcontext.RecallModeRange || parsedSingle.StartUnitID != "c_1" || parsedSingle.EndUnitID != "c_1" || parsedSingle.Detail != rtcontext.RecallDetailFull {
		t.Fatalf("unexpected single-unit range parse: %+v err=%v", parsedSingle, err)
	}

	parsedSearch, err := rtcontext.ParseRecallArguments(map[string]any{
		"query": "  deadlock  ",
	})
	if err != nil || parsedSearch.Mode != rtcontext.RecallModeSearch || parsedSearch.Query != "deadlock" {
		t.Fatalf("unexpected search parse: %+v err=%v", parsedSearch, err)
	}

	parsedSlice, err := rtcontext.ParseRecallArguments(map[string]any{
		"messageIndex": 2,
		"callId":       "call_1",
		"offset":       0,
		"limit":        1024,
	})
	if err != nil || parsedSlice.Mode != rtcontext.RecallModeSlice || parsedSlice.MessageIndex == nil || *parsedSlice.MessageIndex != 2 || parsedSlice.CallID != "call_1" {
		t.Fatalf("unexpected messageSlice parse: %+v err=%v", parsedSlice, err)
	}

	for _, bad := range []struct {
		name string
		raw  map[string]any
	}{
		{"nil", nil},
		{"empty", map[string]any{}},
		{"blank_start", map[string]any{"startUnitId": "   ", "endUnitId": "u_2"}},
		{"blank_end", map[string]any{"startUnitId": "u_1", "endUnitId": ""}},
		{"removed_question", map[string]any{"startUnitId": "u_1", "endUnitId": "u_2", "question": "what?"}},
		{"conflict_query_and_range", map[string]any{"startUnitId": "u_1", "query": "foo"}},
		{"conflict_query_and_slice", map[string]any{"query": "foo", "messageIndex": 0}},
		{"unknown_summaryId", map[string]any{"startUnitId": "u_1", "endUnitId": "u_2", "summaryId": "c_1"}},
		{"unknown_extra_key", map[string]any{"startUnitId": "u_1", "endUnitId": "u_2", "extra": true}},
	} {
		t.Run("Reject_"+bad.name, func(t *testing.T) {
			if _, err := rtcontext.ParseRecallArguments(bad.raw); !errors.IsCode(err, "invalid-arguments") {
				t.Fatalf("%s: expected 400 invalid-arguments, got %v", bad.name, err)
			}
		})
	}

	// 2. Range mode extracts deterministic verbatim excerpts across u_* and c_* coordinates
	//    with ZERO model sampling, preserving native role:"event" + event and toolCalls.
	rawMsgs := []map[string]any{
		{"index": uint64(0), "role": "user", "content": "first prompt"},
		{"index": uint64(1), "role": "assistant", "content": "first answer"},
		{"index": uint64(2), "role": "event", "event": records.EventDelegationSettled, "content": `{"ok":true}`},
		{"index": uint64(3), "role": "user", "content": "second prompt"},
	}
	indexed := []rtcontext.IndexedMessage{
		{Index: 2, CommitSeq: 4, Message: rawMsgs[2]},
		{Index: 0, CommitSeq: 2, Message: rawMsgs[0]},
		{Index: 1, CommitSeq: 3, Message: rawMsgs[1]},
		{Index: 3, CommitSeq: 5, Message: rawMsgs[3]},
	}
	compView := &records.CompactionViewRecord{
		ViewID:                 "cv_1",
		CoveredThroughSeq:      4,
		CoveredThroughMsgIndex: 2,
		Entries: []records.CompactionViewEntry{
			{
				Kind:          "compact",
				StartUnitID:   "u_1",
				EndUnitID:     "u_3",
				SummaryID:     "c_1",
				StartMsgIndex: 0,
				EndMsgIndex:   2,
				Summary:       "folded u_1..u_3",
				UnitRanges: []records.CompactionUnitRange{
					{UnitID: "u_1", StartMsgIndex: 0, EndMsgIndex: 0},
					{UnitID: "u_2", StartMsgIndex: 1, EndMsgIndex: 1},
					{UnitID: "u_3", StartMsgIndex: 2, EndMsgIndex: 2},
				},
			},
		},
	}

	env := rtcontext.RecallExecutionEnv{
		ConversationID: "main",
		RawMessages:    rawMsgs,
		Indexed:        indexed,
		CompactionView: compView,
		BudgetBytes:    definitions.DefaultRecallMaxPageBytes,
	}

	res, serialized, err := rtcontext.ExecuteRecall(env, rtcontext.RecallArgs{
		Mode:        rtcontext.RecallModeRange,
		StartUnitID: "u_1",
		EndUnitID:   "u_3",
		Detail:      rtcontext.RecallDetailCompact,
	})
	if err != nil {
		t.Fatalf("ExecuteRecall(u_1..u_3): %v", err)
	}
	if res["mode"] != "range" || res["detail"] != "compact" || res["remainingUnits"] != 0 {
		t.Fatalf("unexpected range result metadata: %+v", res)
	}
	unitsSlice, _ := res["units"].([]map[string]any)
	if len(unitsSlice) != 3 {
		t.Fatalf("expected 3 units in ascending order, got %d: %#v", len(unitsSlice), res["units"])
	}
	if serialized == "" || !strings.Contains(serialized, "delegation_settled") {
		t.Fatalf("unexpected serialized range excerpt: %q", serialized)
	}

	// Inverted physical range rejected with 400 invalid-arguments (inverted-unit-range).
	_, _, err = rtcontext.ExecuteRecall(env, rtcontext.RecallArgs{
		Mode:        rtcontext.RecallModeRange,
		StartUnitID: "u_3",
		EndUnitID:   "u_1",
		Detail:      rtcontext.RecallDetailCompact,
	})
	se, ok := errors.AsServiceError(err)
	if !ok || se.Code != "invalid-arguments" || se.Details["reason"] != "inverted-unit-range" {
		t.Fatalf("expected 400 invalid-arguments(inverted-unit-range), got %v", err)
	}

	// Unknown unit ID rejected with 404 recall-not-found.
	if _, _, err := rtcontext.ExecuteRecall(env, rtcontext.RecallArgs{
		Mode:        rtcontext.RecallModeRange,
		StartUnitID: "u_1",
		EndUnitID:   "u_99",
		Detail:      rtcontext.RecallDetailCompact,
	}); !errors.IsCode(err, "recall-not-found") {
		t.Fatalf("expected 404 recall-not-found, got %v", err)
	}
}

func TestDeferredToolCatalogBoundAndAlwaysPrefix(t *testing.T) {
	searchTool := tools.BuildSearchToolsTool()
	if searchTool.Parameters["type"] != "object" || searchTool.Parameters["additionalProperties"] != false {
		t.Fatalf("unexpected search_tools schema root: %#v", searchTool.Parameters)
	}
	for _, forbidden := range []string{"oneOf", "anyOf", "not"} {
		if _, exists := searchTool.Parameters[forbidden]; exists {
			t.Fatalf("search_tools schema must not include top-level %q for LLM provider compatibility", forbidden)
		}
	}

	active := []*definitions.ToolDefinition{searchTool}
	pool := []*definitions.ToolDefinition{
		{Name: "tool_b", Group: "b", Description: "later description"},
		{Name: "tool_a", Group: "a", Description: "describe <&>\n- [fake] bad", UsagePrompt: "hidden prompt"},
	}
	input := rtcontext.SystemPromptInput{
		Profile:               &definitions.ProfileDefinition{},
		ActiveTools:           active,
		HasSearchTools:        true,
		EffectiveDeferredPool: pool,
	}
	inline := rtcontext.AssembleSystemPrompt(input)
	a := strings.Index(inline, "- [a] tool_a: describe &lt;&amp;&gt; - [fake] bad")
	b := strings.Index(inline, "- [b] tool_b: later description")
	if a < 0 || b < a || strings.Contains(inline, "hidden prompt") || strings.Contains(inline, "\n- [fake]") || !strings.Contains(inline, `<deferred_tools mode="inline" total="2">`) {
		t.Fatalf("unexpected inline catalog: %s", inline)
	}

	// One verbose tool description (6 KiB+) is bounded to 256 UTF-8 bytes and stays inline.
	long := strings.Repeat("界", 2_048)
	input.EffectiveDeferredPool = []*definitions.ToolDefinition{
		{Name: "verbose_tool", Group: "b", Description: long},
		{Name: "other", Group: "a", Description: "other"},
		{Name: "second", Group: "b", Description: "second"},
	}
	inlineVerbose := rtcontext.AssembleSystemPrompt(input)
	if !strings.Contains(inlineVerbose, `<deferred_tools mode="inline" total="3">`) || !strings.Contains(inlineVerbose, "verbose_tool") {
		t.Fatalf("single verbose tool should stay inline after 256B truncation: %s", inlineVerbose)
	}

	// Thirty tools with 256B descriptions overflow 6144 bytes and degrade to sorted group counts.
	oversized := make([]*definitions.ToolDefinition, 30)
	for i := range oversized {
		group := "b"
		if i%3 == 0 {
			group = "a"
		}
		oversized[i] = &definitions.ToolDefinition{
			Name:        fmt.Sprintf("hidden_by_size_%02d", i),
			Group:       group,
			Description: strings.Repeat("d", 256),
		}
	}
	input.EffectiveDeferredPool = oversized
	summary := rtcontext.AssembleSystemPrompt(input)
	if !strings.Contains(summary, "<deferred_tools mode=\"search\" total=\"30\">\nGroups: a (10), b (20)") || strings.Contains(summary, "hidden_by_size") {
		t.Fatalf("unexpected group counts: %s", summary)
	}

	largePool := make([]*definitions.ToolDefinition, 1_000)
	for i := range largePool {
		largePool[i] = &definitions.ToolDefinition{Name: "tool", Group: fmt.Sprintf("group-%04d", i), Description: "item"}
	}
	input.EffectiveDeferredPool = largePool
	overflow := rtcontext.AssembleSystemPrompt(input)
	start := strings.Index(overflow, "<deferred_tools ")
	stop := strings.Index(overflow, "</deferred_tools>")
	if start < 0 || stop < start || stop+len("</deferred_tools>")-start > 6_144 ||
		!strings.Contains(overflow, "... and ") || !strings.Contains(overflow, " more") || !strings.Contains(overflow, `total="1000"`) {
		t.Fatalf("group summary not bounded or missing the total/omission: %s", overflow)
	}

	input.Profile.ToolPool = &definitions.ToolPoolConfig{Discovery: definitions.ToolDiscoveryAlways}
	before := rtcontext.AssembleSystemPrompt(input)
	input.EffectiveDeferredPool = nil
	after := rtcontext.AssembleSystemPrompt(input)
	if before != after || !strings.Contains(after, "<deferred_tools>") {
		t.Fatal("always discovery prompt must be constant when the pool changes")
	}
}

func TestDeferredCatalogIncludedInRequestBudget(t *testing.T) {
	snap, profile, _ := testSurfaceAndProfiles(t)
	search := tools.BuildSearchToolsTool()
	deferred := &definitions.ToolDefinition{Name: "available_tool", Description: "Short description"}
	eval := surface.ToolPoolEvalResult{
		Tools: []*definitions.ToolDefinition{search}, HasSearchTools: true,
		EffectiveDeferredPool: []*definitions.ToolDefinition{deferred},
	}
	input := rtcontext.AssembleRequestInput{
		Snapshot: snap, Profile: profile,
		ModelKey: "acme/multi-effort", ToolEval: &eval,
	}
	req, short, err := rtcontext.AssembleModelRequest(input)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(req.System, "Short description") {
		t.Fatal("sampling request omitted the disclosed catalog")
	}
	eval.EffectiveDeferredPool = []*definitions.ToolDefinition{
		{Name: deferred.Name, Description: strings.Repeat("Available description. ", 200)},
	}
	req, long, err := rtcontext.AssembleModelRequest(input)
	if err != nil {
		t.Fatal(err)
	}
	estimated, err := estimate.EstimateInputTokens(req)
	if err != nil {
		t.Fatal(err)
	}
	if long.RawEstimate <= short.RawEstimate || long.RawEstimate != estimated || len(req.Tools) != 1 ||
		req.Tools[0].Name != "search_tools" {
		t.Fatalf("catalog sizing mismatch: short=%d long=%d estimated=%d tools=%v", short.RawEstimate, long.RawEstimate, estimated, req.Tools)
	}
}
