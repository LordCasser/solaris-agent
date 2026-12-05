package sideband

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	stderrors "errors"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LordCasser/solaris-agent/go/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/internal/errors"
	"github.com/LordCasser/solaris-agent/go/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/internal/records"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/internal/storage"
	"github.com/LordCasser/solaris-agent/go/internal/surface"
	"github.com/LordCasser/solaris-agent/go/internal/util"
)

// ==================== Test Infrastructure ====================

type orderedWatchEvent struct {
	kind  string // "commit_usage" | "transient"
	event map[string]any
}

type recordingWatchSink struct {
	mu      sync.Mutex
	ordered []orderedWatchEvent
	notify  chan map[string]any
}

func newRecordingWatchSink() *recordingWatchSink {
	return &recordingWatchSink{
		notify: make(chan map[string]any, 64),
	}
}

func (s *recordingWatchSink) EmitFromCommit(_ *storage.CommitBatch, _ host.WatchCommitSnapshot, next host.WatchCommitSnapshot) {
	s.mu.Lock()
	for _, u := range next.UsageEvents {
		cp, _ := util.DeepCloneJSON(u).(map[string]any)
		s.ordered = append(s.ordered, orderedWatchEvent{kind: "commit_usage", event: cp})
		select {
		case s.notify <- cp:
		default:
		}
	}
	s.mu.Unlock()
}

func (s *recordingWatchSink) EmitTransient(ev map[string]any) {
	cp, _ := util.DeepCloneJSON(ev).(map[string]any)
	s.mu.Lock()
	s.ordered = append(s.ordered, orderedWatchEvent{kind: "transient", event: cp})
	select {
	case s.notify <- cp:
	default:
	}
	s.mu.Unlock()
}

func (s *recordingWatchSink) Close() {}

func (s *recordingWatchSink) snapshotOrdered() []orderedWatchEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]orderedWatchEvent, len(s.ordered))
	copy(out, s.ordered)
	return out
}

type sliceStream struct {
	events []wire.ModelEvent
	idx    int
	err    error
}

func (s *sliceStream) Next(ctx context.Context) (wire.ModelEvent, error) {
	if ctx.Err() != nil {
		return wire.ModelEvent{}, ctx.Err()
	}
	if s.idx < len(s.events) {
		ev := s.events[s.idx]
		s.idx++
		return ev, nil
	}
	if s.err != nil {
		err := s.err
		s.err = nil
		return wire.ModelEvent{}, err
	}
	return wire.ModelEvent{}, io.EOF
}

func (s *sliceStream) Close() error { return nil }

type scriptedProtocol struct {
	mu       sync.Mutex
	requests []wire.ModelRequest
	handler  func(ctx context.Context, callIdx int, req wire.ModelRequest) (wire.ModelStream, error)
}

func (p *scriptedProtocol) Stream(ctx context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
	p.mu.Lock()
	callIdx := len(p.requests)
	p.requests = append(p.requests, req)
	fn := p.handler
	p.mu.Unlock()
	return fn(ctx, callIdx, req)
}

func (p *scriptedProtocol) calls() []wire.ModelRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.requests)
}

func u64ptr(v uint64) *uint64 { return &v }
func u32ptr(v uint32) *uint32 { return &v }

func simpleDoneStream(text string, inputTok, outputTok uint64) wire.ModelStream {
	return &sliceStream{
		events: []wire.ModelEvent{
			{
				Kind:        wire.EventDone,
				Text:        text,
				StopReason:  "stop",
				Usage:       &wire.Usage{Input: u64ptr(inputTok), Output: u64ptr(outputTok)},
				FinalFields: []string{"input", "output"},
			},
		},
	}
}

func makeProvider(id string, models ...map[string]any) map[string]any {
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
			"credentialRef": "api-key",
		},
		"models": rawModels,
	}
}

type harnessOpts struct {
	models        []map[string]any
	profileOpts   *definitions.ProfileOptions
	tools         []*definitions.ToolDefinition
	policy        surface.BindingFallbackPolicy
	protocol      wire.Protocol
	resolveCred   func(ctx context.Context, ref string) (string, error)
	convLifecycle records.ConversationLifecycle
	convModel     string
	convEffort    *string
	convToolPool  map[string]any
	convStaged    []any
	seedMessages  []map[string]any
}

func buildTestHarness(t *testing.T, opts harnessOpts) (*host.SessionCore, *recordingWatchSink, *scriptedProtocol) {
	t.Helper()

	models := opts.models
	if len(models) == 0 {
		models = []map[string]any{
			{
				"id":               "m1",
				"contextTokens":    32_768,
				"maxOutputTokens":  4_096,
				"reasoningEfforts": []any{"low", "medium", "high"},
				"inputModalities":  []any{"text", "image"},
			},
			{
				"id":               "m2",
				"contextTokens":    65_536,
				"maxOutputTokens":  8_192,
				"reasoningEfforts": []any{"high"},
			},
			{
				"id":              "compact-small",
				"contextTokens":   16_384,
				"maxOutputTokens": 4_096,
			},
		}
	}

	pOpts := definitions.ProfileOptions{
		ID:           "default",
		Instructions: "You are a helpful assistant.",
		Models: definitions.ProfileModelsOptions{
			Default: "p/m1",
			Allowed: []string{"p/m1", "p/m2"},
		},
	}
	if opts.profileOpts != nil {
		pOpts = *opts.profileOpts
	}
	prof, err := definitions.DefineProfile(pOpts)
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	snap, err := surface.BuildSurfaceSnapshot(surface.BuildSurfaceOptions{
		Generation:      1,
		Providers:       []map[string]any{makeProvider("p", models...)},
		Profiles:        []*definitions.ProfileDefinition{prof},
		RegisteredTools: opts.tools,
	})
	if err != nil {
		t.Fatalf("BuildSurfaceSnapshot: %v", err)
	}

	dir := t.TempDir()
	jPath := filepath.Join(dir, "journal.jsonl")
	artDir := filepath.Join(dir, "artifacts")
	j, err := storage.OpenJournal(jPath, storage.JournalOpenOptions{
		SessionID:    "sess-sb",
		ArtifactsDir: artDir,
		IndexDir:     filepath.Join(dir, "index"),
	})
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}
	t.Cleanup(func() { _ = j.Close() })

	var proto *scriptedProtocol
	wireProto := opts.protocol
	if wireProto == nil {
		proto = &scriptedProtocol{
			handler: func(_ context.Context, _ int, _ wire.ModelRequest) (wire.ModelStream, error) {
				return simpleDoneStream("default-reply", 100, 20), nil
			},
		}
		wireProto = proto
	}

	resolveCred := opts.resolveCred
	if resolveCred == nil {
		resolveCred = func(_ context.Context, _ string) (string, error) {
			return "test-secret", nil
		}
	}

	sink := newRecordingWatchSink()
	policy := opts.policy
	if policy.Mode == "" {
		policy = surface.DefaultBindingFallbackPolicy()
	}

	core, err := host.NewSessionCore(host.SessionCoreConfig{
		SessionID:         "sess-sb",
		DataDir:           dir,
		ArtifactsDir:      artDir,
		Journal:           j,
		Surface:           snap,
		BindingFallback:   policy,
		Protocol:          wireProto,
		ResolveCredential: resolveCred,
		WatchSink:         sink,
	})
	if err != nil {
		t.Fatalf("NewSessionCore: %v", err)
	}

	convModel := opts.convModel
	if convModel == "" {
		convModel = prof.Models.Default
	}
	lc := opts.convLifecycle
	if lc == "" {
		lc = records.LifecycleIdle
	}
	toolPool := opts.convToolPool
	if toolPool == nil {
		toolNames := make([]any, 0, len(opts.tools))
		for _, td := range opts.tools {
			toolNames = append(toolNames, td.Name)
		}
		toolPool = map[string]any{"mode": "locked", "tools": toolNames}
	}
	staged := opts.convStaged
	if staged == nil {
		staged = []any{}
	}

	ab := map[string]any{
		"model":        convModel,
		"allowAskUser": false,
		"loadedSkills": []any{},
	}
	if opts.convEffort != nil {
		ab["effort"] = *opts.convEffort
	}

	stamp := util.NowISO()
	conv := map[string]any{
		"conversationId":  "main",
		"parentId":        nil,
		"depth":           uint32(0),
		"remainingDepth":  uint32(2),
		"maxDepthCeiling": uint32(2),
		"profileKey":      prof.ID,
		"createdBy":       map[string]any{"kind": "host"},
		"toolPool":        toolPool,
		"retention":       "persistent",
		"activeBinding":   ab,
		"lifecycle":       string(lc),
		"activeTurnId":    nil,
		"activeBranchId":  "b-init",
		"messageCount":    uint64(len(opts.seedMessages)),
		"stagedEvents":    staged,
		"createdAt":       stamp,
	}
	meta := map[string]any{
		"sessionId":                "sess-sb",
		"schemaVersion":            records.SessionSchemaVersion,
		"rootConversationId":       "main",
		"rootProfileId":            prof.ID,
		"foregroundConversationId": "main",
		"createdAt":                stamp,
	}

	// Build initial binding hash using effective models so EnsureCompatibleLocked passes.
	candidateWS := map[string]any{
		records.SessionMetaKey:          meta,
		records.ConversationKey("main"): conv,
	}
	integrity := surface.CheckActiveBranchReferentialIntegrity(candidateWS, snap, policy, "sess-sb", surface.PhaseExecution)
	seeds := surface.ExtractActiveBranchSeeds(candidateWS, prof.ID, integrity.EffectiveModels)
	initInfo, err := surface.ComputeImplementationHash(snap, seeds)
	if err != nil {
		t.Fatalf("ComputeImplementationHash: %v", err)
	}

	changes := []storage.Change{
		{ID: records.SessionMetaKey, Value: meta},
		{ID: records.ConversationKey("main"), Value: conv},
		{
			ID: records.BindingKey,
			Value: records.BindingRecord{
				BoundHash:     initInfo.Hash,
				AvailableHash: initInfo.Hash,
				BoundAt:       stamp,
			},
		},
	}
	for i, m := range opts.seedMessages {
		msgCopy, _ := util.DeepCloneJSON(m).(map[string]any)
		msgCopy["index"] = uint64(i)
		if _, hasTS := msgCopy["createdAt"]; !hasTS {
			msgCopy["createdAt"] = stamp
		}
		changes = append(changes, storage.Change{
			ID:    records.MessageKey("main", uint64(i)),
			Value: msgCopy,
		})
	}

	if err := core.WithState(t.Context(), func(st *host.SessionState) error {
		_, err := core.CommitWithTimelineLocked(st, changes, host.CommitOptions{
			EmitSafePoint:   true,
			PointReason:     records.PointKindSessionStart,
			InitialBranchID: "b-init",
			SkipBindingSync: true,
		})
		if err != nil {
			return err
		}
		_, err = core.RefreshImplementationInfoLocked(st)
		return err
	}); err != nil {
		t.Fatalf("seed commit: %v", err)
	}

	return core, sink, proto
}

func makeDummyTool(t *testing.T, name string) *definitions.ToolDefinition {
	t.Helper()
	td, err := definitions.DefineTool(definitions.ToolOptions{
		Name:        name,
		Description: "Test lookup tool " + name,
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"q": map[string]any{"type": "string"},
			},
		},
		Execute: func(_ context.Context, _ any, _ definitions.ToolContext) (any, error) {
			return "ok", nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool: %v", err)
	}
	return td
}

func makeValidPNG1x1Base64() string {
	// Minimal valid PNG header (24 bytes >= magic + IHDR with 1x1 dimensions) passes VerifyImageHeader.
	buf := make([]byte, 33)
	copy(buf[0:8], []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'})
	binary.BigEndian.PutUint32(buf[8:12], 13)
	copy(buf[12:16], []byte("IHDR"))
	binary.BigEndian.PutUint32(buf[16:20], 1)
	binary.BigEndian.PutUint32(buf[20:24], 1)
	buf[24] = 8 // bit depth
	buf[25] = 2 // RGB
	return base64.StdEncoding.EncodeToString(buf)
}

// ==================== Tests ====================

func TestSidebandToolsModeInheritAndDisabled(t *testing.T) {
	lookupTool := makeDummyTool(t, "lookup")
	tbCfg := definitions.DefaultTaskBoardConfig()
	profOpts := &definitions.ProfileOptions{
		ID:           "default",
		Instructions: "Main role instructions.",
		Models: definitions.ProfileModelsOptions{
			Default: "p/m1",
			Allowed: []string{"p/m1", "p/m2"},
		},
		Tools:     []string{"lookup"},
		TaskBoard: &tbCfg,
	}

	seedMsgs := []map[string]any{
		{"role": "user", "content": "Find info"},
		{
			"role":    "assistant",
			"model":   "p/m1",
			"content": "Checking tool",
			"blocks": []any{
				map[string]any{"type": "reasoning", "text": "internal thought", "signature": "sig-1"},
				map[string]any{"type": "text", "text": "Checking tool"},
			},
			"toolCalls": []any{
				map[string]any{"callRef": "cr-1", "id": "call-1", "name": "lookup", "arguments": `{"q":"go"}`},
			},
		},
		{
			"role":    "tool",
			"callRef": "cr-1",
			"callId":  "call-1",
			"name":    "lookup",
			"content": "result-data",
		},
		{
			"role":    "assistant",
			"model":   "p/m1",
			"content": "Done finding info.",
			"blocks":  []any{map[string]any{"type": "text", "text": "Done finding info."}},
		},
		// Trailing UNPAIRED assistant tool call — MUST be excluded from closed boundary snapshot!
		{
			"role":    "assistant",
			"model":   "p/m1",
			"content": "Starting open call",
			"blocks":  []any{map[string]any{"type": "text", "text": "Starting open call"}},
			"toolCalls": []any{
				map[string]any{"callRef": "cr-open", "id": "call-open", "name": "lookup", "arguments": `{"q":"open"}`},
			},
		},
	}

	core, _, proto := buildTestHarness(t, harnessOpts{
		profileOpts:  profOpts,
		tools:        []*definitions.ToolDefinition{lookupTool},
		seedMessages: seedMsgs,
	})

	// 1. Default toolsMode ("inherit"): retains locked tools + tool_choice="none", excludes unpaired call, zero Layer 7 notices.
	resInherit, err := RunSideband(t.Context(), core, SidebandOptions{
		ConversationID: "main",
		Prompt:         "Summarize closed progress",
	})
	if err != nil {
		t.Fatalf("RunSideband(inherit): %v", err)
	}
	if resInherit.Output.Text != "default-reply" || resInherit.OverBudget {
		t.Fatalf("unexpected inherit result: %+v", resInherit)
	}

	calls := proto.calls()
	if len(calls) != 1 {
		t.Fatalf("expected 1 model call, got %d", len(calls))
	}
	inheritReq := calls[0]
	if inheritReq.ToolChoice != "none" {
		t.Fatalf("inherit mode must set ToolChoice='none', got %q", inheritReq.ToolChoice)
	}
	hasLookup := false
	for _, td := range inheritReq.Tools {
		if td.Name == "lookup" {
			hasLookup = true
		}
	}
	if !hasLookup {
		t.Fatalf("inherit mode must retain locked tool 'lookup', got %+v", inheritReq.Tools)
	}
	// Verify unpaired trailing tool call (msg 4) excluded AND zero Layer 7 notices attached.
	sawToolRole := false
	for _, m := range inheritReq.Messages {
		if m["role"] == "tool" {
			sawToolRole = true
		}
		if m["role"] == "event" && (m["event"] == records.EventTaskBoardNotice || m["event"] == records.EventToolChangesNotice) {
			t.Fatalf("sideband must NEVER attach Layer 7 notices, found %v", m)
		}
		if content, _ := m["content"].(string); strings.Contains(content, "Starting open call") {
			t.Fatalf("sideband snapshot must exclude unpaired trailing tool call step")
		}
	}
	if !sawToolRole {
		t.Fatalf("inherit mode must preserve historical role='tool' receipt for KV cache parity")
	}

	// 2. toolsMode: "disabled": omits Tools & ToolChoice, folds tool history without orphan reasoning.
	resDisabled, err := RunSideband(t.Context(), core, SidebandOptions{
		ConversationID: "main",
		Prompt:         "Summarize closed progress",
		ToolsMode:      definitions.SidebandToolsDisabled,
	})
	if err != nil {
		t.Fatalf("RunSideband(disabled): %v", err)
	}

	calls = proto.calls()
	if len(calls) != 2 {
		t.Fatalf("expected 2 model calls, got %d", len(calls))
	}
	disReq := calls[1]
	if len(disReq.Tools) != 0 {
		t.Fatalf("disabled mode must omit Tools, got %d tools", len(disReq.Tools))
	}
	if disReq.ToolChoice != "" {
		t.Fatalf("disabled mode must omit ToolChoice, got %q", disReq.ToolChoice)
	}

	sawFoldedCall := false
	sawFoldedResult := false
	for _, m := range disReq.Messages {
		if m["role"] == "tool" {
			t.Fatalf("disabled mode must fold all role='tool' messages, found %v", m)
		}
		if _, hasTCs := m["toolCalls"]; hasTCs {
			t.Fatalf("disabled mode must strip all toolCalls, found %v", m)
		}
		content, _ := m["content"].(string)
		if strings.Contains(content, "[tool_call name=lookup id=call-1]") {
			sawFoldedCall = true
			// Verify ZERO orphan type:"reasoning" blocks remain on the folded assistant message!
			if blocks, ok := m["blocks"].([]map[string]any); ok {
				for _, b := range blocks {
					if b["type"] == "reasoning" {
						t.Fatalf("disabled mode must strip reasoning blocks on folded tool-call step, found %v", b)
					}
				}
			}
		}
		if m["role"] == "user" && strings.Contains(content, "[tool_result id=call-1]") && strings.Contains(content, "result-data") {
			sawFoldedResult = true
		}
	}
	if !sawFoldedCall || !sawFoldedResult {
		t.Fatalf("expected folded tool call and tool result in disabled mode: call=%v result=%v", sawFoldedCall, sawFoldedResult)
	}

	// Verify budget estimate for disabled mode excludes tool schemas (strictly smaller than inherit).
	var estInherit, estDisabled uint64
	if err := core.WithState(t.Context(), func(st *host.SessionState) error {
		r1, err := st.Journal.GetRecord(records.RequestKey(resInherit.RequestRef))
		if err != nil {
			return err
		}
		r2, err := st.Journal.GetRecord(records.RequestKey(resDisabled.RequestRef))
		if err != nil {
			return err
		}
		estInherit, _ = util.ParseSafeNonNegInt(r1.(map[string]any)["estimatedInputTokens"])
		estDisabled, _ = util.ParseSafeNonNegInt(r2.(map[string]any)["estimatedInputTokens"])
		return nil
	}); err != nil {
		t.Fatalf("inspect requests: %v", err)
	}
	if estDisabled >= estInherit {
		t.Fatalf("expected disabled estimatedInputTokens (%d) < inherit (%d)", estDisabled, estInherit)
	}
}

func TestSidebandOrderingUnlockedOnCompleteSealAndPanicRecovery(t *testing.T) {
	core, _, _ := buildTestHarness(t, harnessOpts{})

	// 1. Verify attempt(succeeded) + request.result + sideband(completed) committed BEFORE OnComplete,
	// OnComplete executes OUTSIDE commit lock, and late calls on escaped commit fail with 409 sideband-sealed.
	var escapedCommit *SidebandCommit
	res, err := RunSideband(t.Context(), core, SidebandOptions{
		ConversationID: "main",
		Prompt:         "Check ordering",
		OnComplete: func(cbCtx context.Context, out SidebandOutput, commit *SidebandCommit) error {
			escapedCommit = commit
			if surface.IsInCommitLock(cbCtx) {
				t.Errorf("OnComplete MUST execute outside commit lock (IsInCommitLock returned true)")
			}
			if err := surface.CheckNotReentrant(cbCtx); err != nil {
				t.Errorf("OnComplete MUST allow reentrant surface checks: %v", err)
			}
			// Verify request.result and attempt(succeeded) are ALREADY persisted before OnComplete runs!
			if err := core.WithState(cbCtx, func(st *host.SessionState) error {
				reqVal, err := st.Journal.GetRecord(records.RequestKey(out.RequestRef))
				if err != nil {
					return err
				}
				reqObj, _ := reqVal.(map[string]any)
				if reqObj == nil || reqObj["result"] == nil {
					t.Errorf("request.result MUST be committed BEFORE OnComplete runs")
				}
				attKey := records.AttemptKey(out.RequestRef, out.Attempt)
				status, ok := st.Journal.LatestAttemptStatus(attKey)
				if !ok || status != "succeeded" {
					t.Errorf("attempt(succeeded) MUST be committed BEFORE OnComplete runs; got ok=%v status=%q", ok, status)
				}
				// Verify no running sideband remains in workingSet so idle RecordEvent can emit safePoint!
				for k := range st.Journal.WorkingSet() {
					if strings.HasPrefix(k, records.SidebandPrefix) {
						t.Errorf("sideband record %q should already be settled out of workingSet before OnComplete", k)
					}
				}
				return nil
			}); err != nil {
				return err
			}
			return commit.SetConversationMeta(map[string]any{"checked": true})
		},
	})
	if err != nil {
		t.Fatalf("RunSideband: %v", err)
	}
	if !res.Committed {
		t.Fatalf("expected Committed=true")
	}
	if escapedCommit == nil {
		t.Fatalf("expected escapedCommit captured")
	}

	// Late calls on sealed handle MUST fail with 409 sideband-sealed!
	for _, tc := range []struct {
		name string
		call func() error
	}{
		{
			name: "RecordEvent",
			call: func() error {
				return escapedCommit.RecordEvent(records.RuntimeEventSpec{
					Event:   records.EventConversationConsulted,
					Content: "late",
				})
			},
		},
		{
			name: "CommitCompactionView",
			call: func() error {
				return escapedCommit.CommitCompactionView(records.CompactionViewRecord{ViewID: "late"})
			},
		},
		{
			name: "SetConversationMeta",
			call: func() error {
				return escapedCommit.SetConversationMeta(map[string]any{"late": 1})
			},
		},
	} {
		err := tc.call()
		se, ok := errors.AsServiceError(err)
		if !ok || se.Code != "sideband-sealed" || se.Status != 409 {
			t.Fatalf("%s on sealed commit: expected 409 sideband-sealed, got %v", tc.name, err)
		}
	}

	// 2. Verify OnComplete panic recovery seals commit, settles sideband to failed, keeps attempt(succeeded).
	var panicCommit *SidebandCommit
	var panicReqRef string
	_, err = RunSideband(t.Context(), core, SidebandOptions{
		ConversationID: "main",
		Prompt:         "Trigger panic",
		OnComplete: func(_ context.Context, out SidebandOutput, commit *SidebandCommit) error {
			panicCommit = commit
			panicReqRef = out.RequestRef
			panic("boom inside onComplete")
		},
	})
	if err == nil {
		t.Fatalf("expected error from panicked OnComplete")
	}
	if panicCommit == nil {
		t.Fatalf("expected panicCommit captured")
	}
	if lateErr := panicCommit.SetConversationMeta(map[string]any{"x": 1}); !errors.IsCode(lateErr, "sideband-sealed") {
		t.Fatalf("expected 409 sideband-sealed after panic, got %v", lateErr)
	}
	if err := core.WithState(t.Context(), func(st *host.SessionState) error {
		status, ok := st.Journal.LatestAttemptStatus(records.AttemptKey(panicReqRef, 1))
		if !ok || status != "succeeded" {
			t.Errorf("expected succeeded attempt preserved after OnComplete panic, got ok=%v status=%q", ok, status)
		}
		for k := range st.Journal.WorkingSet() {
			if strings.HasPrefix(k, records.SidebandPrefix) {
				t.Errorf("expected zero running sideband residue after panic, found %q", k)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("inspect after panic: %v", err)
	}
}

func TestSidebandCommitRecordEventWhitelistAndLifecycleInvariants(t *testing.T) {
	// 1. Validate all 9 persistent kinds accepted and all 3 transient + unknown rejected on idle conv.
	core, _, _ := buildTestHarness(t, harnessOpts{
		convLifecycle: records.LifecycleIdle,
	})

	_, err := RunSideband(t.Context(), core, SidebandOptions{
		ConversationID: "main",
		Prompt:         "Test whitelist",
		OnComplete: func(_ context.Context, _ SidebandOutput, commit *SidebandCommit) error {
			// Reject all 3 transient kinds + unknown + empty with 400 invalid-input.
			rejected := append(slices.Clone(records.TransientRuntimeEventKinds), "unknown_kind", "")
			for _, bad := range rejected {
				err := commit.RecordEvent(records.RuntimeEventSpec{
					Event:   bad,
					Content: "should fail",
				})
				se, ok := errors.AsServiceError(err)
				if !ok || se.Code != "invalid-input" || se.Status != 400 {
					t.Errorf("expected 400 invalid-input for event %q, got %v", bad, err)
				}
			}

			// Accept all 9 persistent kinds on idle conversation -> materialize directly to history!
			for _, kind := range records.PersistentRuntimeEventKinds {
				if err := commit.RecordEvent(records.RuntimeEventSpec{
					Event:   kind,
					Content: "body:" + kind,
					Meta:    map[string]any{"kind": kind},
				}); err != nil {
					t.Errorf("expected persistent event %q accepted, got %v", kind, err)
				}
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("RunSideband(whitelist): %v", err)
	}

	// Verify idle => stagedEvents == [], all 9 materialized as role:"event", zero legacy keys, safePoint emitted!
	if err := core.WithState(t.Context(), func(st *host.SessionState) error {
		conv := st.GetConversation("main")
		cnt, _ := util.ParseSafeNonNegInt(conv["messageCount"])
		if cnt != uint64(len(records.PersistentRuntimeEventKinds)) {
			t.Fatalf("expected messageCount=%d, got %d", len(records.PersistentRuntimeEventKinds), cnt)
		}
		if staged, _ := conv["stagedEvents"].([]any); len(staged) != 0 {
			t.Fatalf("idle invariant violated: expected stagedEvents==[], got %v", staged)
		}
		msgs, err := st.Journal.LoadConversationMessages("main")
		if err != nil {
			return err
		}
		if len(msgs) != len(records.PersistentRuntimeEventKinds) {
			t.Fatalf("expected %d durable messages, got %d", len(records.PersistentRuntimeEventKinds), len(msgs))
		}
		for i, kind := range records.PersistentRuntimeEventKinds {
			m := msgs[i]
			if m["role"] != "event" || m["event"] != kind || m["content"] != "body:"+kind {
				t.Fatalf("msg[%d] mismatch: %v", i, m)
			}
			for _, forbidden := range []string{"synthetic", "toolCalls", "callId", "callRef", "name", "isError"} {
				if _, exists := m[forbidden]; exists {
					t.Fatalf("msg[%d] must not carry forbidden legacy key %q", i, forbidden)
				}
			}
		}
		// Verify safePoint emitted at head!
		tl, err := st.Journal.Timeline()
		if err != nil {
			return err
		}
		headHasPoint := false
		for _, pt := range tl.Points {
			if pt.NodeID == tl.Current.Head {
				headHasPoint = true
				break
			}
		}
		if !headHasPoint {
			t.Fatalf("expected safe point emitted at timeline head %q after idle RecordEvent", tl.Current.Head)
		}
		return nil
	}); err != nil {
		t.Fatalf("verify idle materialization: %v", err)
	}

	// 2. Test active and paused conversations: RecordEvent appends to stagedEvents and subsequent sideband sees it!
	for _, lc := range []records.ConversationLifecycle{records.LifecycleActive, records.LifecyclePaused} {
		t.Run(string(lc), func(t *testing.T) {
			c2, _, proto2 := buildTestHarness(t, harnessOpts{
				convLifecycle: lc,
			})
			_, err := RunSideband(t.Context(), c2, SidebandOptions{
				ConversationID: "main",
				Prompt:         "First consult",
				OnComplete: func(_ context.Context, _ SidebandOutput, commit *SidebandCommit) error {
					return commit.RecordEvent(records.RuntimeEventSpec{
						Event:   records.EventConversationConsulted,
						Content: `{"q":"status","a":"working"}`,
						Meta:    map[string]any{"fromConversationId": "peer-1"},
					})
				},
			})
			if err != nil {
				t.Fatalf("RunSideband(%s #1): %v", lc, err)
			}

			if err := c2.WithState(t.Context(), func(st *host.SessionState) error {
				conv := st.GetConversation("main")
				cnt, _ := util.ParseSafeNonNegInt(conv["messageCount"])
				if cnt != 0 {
					t.Fatalf("active/paused must NOT materialize directly to messages; messageCount=%d", cnt)
				}
				staged, _ := conv["stagedEvents"].([]any)
				if len(staged) != 1 {
					t.Fatalf("expected 1 stagedEvent on %s conv, got %d", lc, len(staged))
				}
				return nil
			}); err != nil {
				t.Fatalf("inspect stagedEvents: %v", err)
			}

			// Second sideband immediately observes the staged event via snapshot overlay!
			_, err = RunSideband(t.Context(), c2, SidebandOptions{
				ConversationID: "main",
				Prompt:         "Second consult",
			})
			if err != nil {
				t.Fatalf("RunSideband(%s #2): %v", lc, err)
			}
			calls := proto2.calls()
			if len(calls) != 2 {
				t.Fatalf("expected 2 calls, got %d", len(calls))
			}
			sawStaged := false
			for _, m := range calls[1].Messages {
				if m["role"] == "event" && m["event"] == records.EventConversationConsulted && m["content"] == `{"q":"status","a":"working"}` {
					sawStaged = true
					// Meta must be stripped on outbound projection!
					if _, hasMeta := m["meta"]; hasMeta {
						t.Fatalf("outbound projected role:event must strip meta")
					}
				}
			}
			if !sawStaged {
				t.Fatalf("second sideband on %s conv must immediately see stagedEvents overlay, got %+v", lc, calls[1].Messages)
			}
		})
	}

	// 3. Closed target conversation: AllowClosed=false rejected in Phase 1; AllowClosed=true allows read-only
	//    sampling while SidebandCommit writeback rejects with 409 conversation-closed!
	cClosed, _, protoClosed := buildTestHarness(t, harnessOpts{
		convLifecycle: records.LifecycleClosed,
	})
	_, err = RunSideband(t.Context(), cClosed, SidebandOptions{
		ConversationID: "main",
		Prompt:         "Should fail when AllowClosed=false",
	})
	if se, ok := errors.AsServiceError(err); !ok || se.Code != "conversation-closed" || se.Status != 409 {
		t.Fatalf("expected 409 conversation-closed with AllowClosed=false, got %v", err)
	}
	if len(protoClosed.calls()) != 0 {
		t.Fatalf("expected 0 model calls on rejected closed conversation")
	}

	_, err = RunSideband(t.Context(), cClosed, SidebandOptions{
		ConversationID: "main",
		Prompt:         "Read-only on closed",
		AllowClosed:    true,
		OnComplete: func(_ context.Context, _ SidebandOutput, commit *SidebandCommit) error {
			if e := commit.RecordEvent(records.RuntimeEventSpec{Event: records.EventConversationConsulted, Content: "x"}); !errors.IsCode(e, "conversation-closed") {
				t.Errorf("RecordEvent on closed must return 409 conversation-closed, got %v", e)
			}
			if e := commit.SetConversationMeta(map[string]any{"k": "v"}); !errors.IsCode(e, "conversation-closed") {
				t.Errorf("SetConversationMeta on closed must return 409 conversation-closed, got %v", e)
			}
			if e := commit.CommitCompactionView(records.CompactionViewRecord{ViewID: "cv1", CoveredThroughSeq: 1}); !errors.IsCode(e, "conversation-closed") {
				t.Errorf("CommitCompactionView on closed must return 409 conversation-closed, got %v", e)
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("read-only AllowClosed=true sideband should succeed, got %v", err)
	}
	if len(protoClosed.calls()) != 1 {
		t.Fatalf("expected 1 read-only model call on closed conversation")
	}
}

func TestSidebandCommitCompactionViewAndSetConversationMeta(t *testing.T) {
	seedMsgs := []map[string]any{
		{"role": "user", "content": "turn 1 user"},
		{"role": "assistant", "model": "p/m1", "content": "turn 1 reply", "blocks": []any{map[string]any{"type": "text", "text": "turn 1 reply"}}},
		{"role": "user", "content": "turn 2 user"},
		{"role": "assistant", "model": "p/m1", "content": "turn 2 reply", "blocks": []any{map[string]any{"type": "text", "text": "turn 2 reply"}}},
	}
	core, _, proto := buildTestHarness(t, harnessOpts{
		seedMessages: seedMsgs,
	})

	// Simulate concurrent tail message appended while compaction sideband is running!
	var committedViewID string
	var snapSeq uint64
	res, err := RunSideband(t.Context(), core, SidebandOptions{
		ConversationID: "main",
		Purpose:        "compaction",
		Prompt:         "Compact units 0..3",
		OnComplete: func(cbCtx context.Context, out SidebandOutput, commit *SidebandCommit) error {
			snapSeq = out.SnapshotSeq
			// Append a concurrent tail message (index 4) before CommitCompactionView runs!
			if err := core.WithState(cbCtx, func(st *host.SessionState) error {
				live := st.GetConversation("main")
				live["messageCount"] = uint64(5)
				tailMsg := map[string]any{
					"index":     uint64(4),
					"role":      "user",
					"content":   "concurrent tail message",
					"createdAt": util.NowISO(),
				}
				_, err := core.CommitWithTimelineLocked(st, []storage.Change{
					{ID: records.MessageKey("main", 4), Value: tailMsg},
					{ID: records.ConversationKey("main"), Value: live},
				}, host.CommitOptions{})
				return err
			}); err != nil {
				return err
			}

			committedViewID = "cv_gen1"
			return commit.CommitCompactionView(records.CompactionViewRecord{
				ViewID:                 committedViewID,
				ConversationID:         "main",
				BranchID:               commit.BranchID(),
				CoveredThroughSeq:      snapSeq,
				CoveredThroughMsgIndex: 3,
				Entries: []records.CompactionViewEntry{
					{
						Action:        "compact",
						FromUnitID:    "u_1",
						ToUnitID:      "u_4",
						SummaryUnitID: "c_1",
						StartMsgIndex: 0,
						EndMsgIndex:   3,
						Summary:       "Compacted turns 1 and 2.",
					},
				},
				BeforeTokens: 200,
				AfterTokens:  40,
			})
		},
	})
	if err != nil {
		t.Fatalf("RunSideband(compaction): %v", err)
	}
	if !res.Committed {
		t.Fatalf("expected Committed=true for compaction view")
	}

	// Verify conv:main:compaction:cv_gen1 and conversation:main.activeCompactionViewId committed, tail preserved!
	if err := core.WithState(t.Context(), func(st *host.SessionState) error {
		conv := st.GetConversation("main")
		if conv["activeCompactionViewId"] != committedViewID {
			t.Fatalf("expected activeCompactionViewId=%q, got %v", committedViewID, conv["activeCompactionViewId"])
		}
		if cnt, _ := util.ParseSafeNonNegInt(conv["messageCount"]); cnt != 5 {
			t.Fatalf("expected concurrent tail preserved (messageCount=5), got %d", cnt)
		}
		if _, ok := st.Journal.WorkingSet()[records.CompactionViewKey("main", committedViewID)]; !ok {
			t.Fatalf("expected %s present in workingSet", records.CompactionViewKey("main", committedViewID))
		}
		return nil
	}); err != nil {
		t.Fatalf("verify compaction view: %v", err)
	}

	// Next sideband MUST see compacted_context_anchor + preserved concurrent tail message!
	// Also test stale compaction candidate CAS discard (CoveredThroughSeq <= existing).
	resStale, err := RunSideband(t.Context(), core, SidebandOptions{
		ConversationID: "main",
		Prompt:         "Check compacted projection",
		OnComplete: func(_ context.Context, _ SidebandOutput, commit *SidebandCommit) error {
			return commit.CommitCompactionView(records.CompactionViewRecord{
				ViewID:                 "cv_stale",
				ConversationID:         "main",
				BranchID:               commit.BranchID(),
				CoveredThroughSeq:      snapSeq, // <= existing CoveredThroughSeq -> stale CAS discard!
				CoveredThroughMsgIndex: 3,
			})
		},
	})
	if err != nil {
		t.Fatalf("RunSideband(post-compaction): %v", err)
	}
	if resStale.Committed {
		t.Fatalf("stale compaction view with CoveredThroughSeq <= existing must be discarded (Committed=false)")
	}
	calls := proto.calls()
	lastMsgs := calls[len(calls)-1].Messages
	sawAnchor := false
	sawTail := false
	for _, m := range lastMsgs {
		if m["role"] == "event" && m["event"] == records.EventCompactedContextAnchor {
			sawAnchor = true
		}
		if m["role"] == "user" && m["content"] == "concurrent tail message" {
			sawTail = true
		}
	}
	if !sawAnchor || !sawTail {
		t.Fatalf("expected compacted_context_anchor AND concurrent tail preserved: anchor=%v tail=%v msgs=%+v", sawAnchor, sawTail, lastMsgs)
	}

	// Test SetConversationMeta merge-patch + 16_384 B bound!
	_, err = RunSideband(t.Context(), core, SidebandOptions{
		ConversationID: "main",
		Prompt:         "Meta patch",
		OnComplete: func(_ context.Context, _ SidebandOutput, commit *SidebandCommit) error {
			if err := commit.SetConversationMeta(map[string]any{
				"a":      "alpha",
				"nested": map[string]any{"keepNull": nil},
			}); err != nil {
				return err
			}
			// Reject > 16_384 B payload with 400 invalid-input { field: "metadata", maxBytes: 16384 }.
			huge := strings.Repeat("x", records.MaxConversationMetadataBytes+10)
			if err := commit.SetConversationMeta(map[string]any{"big": huge}); !errors.IsCode(err, "invalid-input") {
				t.Errorf("expected 400 invalid-input for oversized metadata, got %v", err)
			}
			// Top-level null deletes key "a" while preserving "nested.keepNull == nil".
			return commit.SetConversationMeta(map[string]any{"a": nil, "b": "beta"})
		},
	})
	if err != nil {
		t.Fatalf("RunSideband(meta): %v", err)
	}
	if err := core.WithState(t.Context(), func(st *host.SessionState) error {
		conv := st.GetConversation("main")
		meta, _ := conv["metadata"].(map[string]any)
		if _, hasA := meta["a"]; hasA {
			t.Fatalf("expected top-level null to delete key 'a', got %v", meta)
		}
		if meta["b"] != "beta" {
			t.Fatalf("expected b='beta', got %v", meta)
		}
		nested, _ := meta["nested"].(map[string]any)
		if val, exists := nested["keepNull"]; !exists || val != nil {
			t.Fatalf("expected nested null preserved verbatim, got %v", nested)
		}
		return nil
	}); err != nil {
		t.Fatalf("verify metadata: %v", err)
	}
}

func TestSidebandAbortIfOverBudget(t *testing.T) {
	tinyModels := []map[string]any{
		{
			"id":              "tiny",
			"contextTokens":   512,
			"maxOutputTokens": 256,
		},
	}
	profOpts := &definitions.ProfileOptions{
		ID:           "default",
		Instructions: "Short.",
		Models: definitions.ProfileModelsOptions{
			Default: "p/tiny",
			Allowed: []string{"p/tiny"},
		},
	}

	core, _, proto := buildTestHarness(t, harnessOpts{
		models:      tinyModels,
		profileOpts: profOpts,
	})

	var seqBefore uint64
	_ = core.WithState(t.Context(), func(st *host.SessionState) error {
		seqBefore = st.Journal.Seq()
		return nil
	})

	// Huge prompt far exceeding tiny contextTokens (512 - 256 - headroom -> avail = 128).
	res, err := RunSideband(t.Context(), core, SidebandOptions{
		ConversationID:    "main",
		Purpose:           "recall",
		Prompt:            strings.Repeat("over-budget-content ", 200),
		AbortIfOverBudget: true,
	})
	if err != nil {
		t.Fatalf("RunSideband(AbortIfOverBudget): %v", err)
	}
	if !res.OverBudget {
		t.Fatalf("expected OverBudget=true, got %+v", res)
	}
	if len(proto.calls()) != 0 {
		t.Fatalf("AbortIfOverBudget MUST perform 0 model calls, got %d", len(proto.calls()))
	}

	// Verify zero journal writes happened!
	_ = core.WithState(t.Context(), func(st *host.SessionState) error {
		if st.Journal.Seq() != seqBefore {
			t.Fatalf("AbortIfOverBudget MUST perform 0 journal writes; before=%d after=%d", seqBefore, st.Journal.Seq())
		}
		return nil
	})

	// 2. Verify L4 upward dynamic calibration pushes a borderline recall prompt over budget with 0 model calls!
	calModels := []map[string]any{
		{
			"id":              "cal",
			"contextTokens":   16_384,
			"maxOutputTokens": 4_096, // headroom=1024 -> avail = 11_264
		},
	}
	calProf := &definitions.ProfileOptions{
		ID:           "default",
		Instructions: "Short.",
		Models: definitions.ProfileModelsOptions{
			Default: "p/cal",
			Allowed: []string{"p/cal"},
		},
	}
	coreCal, _, protoCal := buildTestHarness(t, harnessOpts{
		models:      calModels,
		profileOpts: calProf,
	})
	// Seed a confirmed turn request/attempt sample with RawEst=5000, ActualInput=12500 -> calibrationRatio = 2.5x!
	if err := coreCal.WithState(t.Context(), func(st *host.SessionState) error {
		reqRef := "req-cal-1"
		_, err := coreCal.CommitAccountingChangesLocked(st, []storage.Change{
			{
				ID: records.RequestKey(reqRef),
				Value: map[string]any{
					"requestRef":           reqRef,
					"conversationId":       "main",
					"purpose":              "turn",
					"owner":                map[string]any{"conversationId": "main", "turnId": "t1"},
					"model":                "p/cal",
					"estimatedInputTokens": uint64(5_000),
					"createdAt":            util.NowISO(),
				},
			},
			{
				ID: records.AttemptKey(reqRef, 1),
				Value: map[string]any{
					"requestRef":     reqRef,
					"number":         uint64(1),
					"status":         "succeeded",
					"conversationId": "main",
					"turnId":         "t1",
					"purpose":        "turn",
					"model":          "p/cal",
					"usage":          map[string]any{"input": uint64(12_500), "output": uint64(50)},
					"finalFields":    []string{"input", "output"},
					"createdAt":      util.NowISO(),
					"finishedAt":     util.NowISO(),
				},
			},
		})
		return err
	}); err != nil {
		t.Fatalf("seed calibration sample: %v", err)
	}

	// Raw estimate ~6000 tokens (fits inside 11_264 raw), but calibrated 2.5x (~15_000) > 11_264!
	borderlinePrompt := strings.Repeat("token-text-padding ", 1_000) // ~19_000 bytes -> ~6333 raw tokens
	resCal, err := RunSideband(t.Context(), coreCal, SidebandOptions{
		ConversationID:    "main",
		Purpose:           "recall",
		Prompt:            borderlinePrompt,
		AbortIfOverBudget: true,
	})
	if err != nil {
		t.Fatalf("RunSideband(calibrated AbortIfOverBudget): %v", err)
	}
	if !resCal.OverBudget {
		t.Fatalf("expected L4 2.5x calibration to trigger OverBudget=true")
	}
	if len(protoCal.calls()) != 0 {
		t.Fatalf("expected 0 model calls when calibrated estimate exceeds budget, got %d", len(protoCal.calls()))
	}
}

func TestSidebandRetryBackoffPartialUsageAndMidSleepCancel(t *testing.T) {
	// 1. Transport error on attempt 1 with partial usage -> succeeds on attempt 2 with rotated credential.
	t.Run("transport_retry_with_partial_usage_and_key_rotation", func(t *testing.T) {
		var credCalls atomic.Int32
		var seenSecrets []string
		var secMu sync.Mutex

		proto := &scriptedProtocol{
			handler: func(_ context.Context, callIdx int, req wire.ModelRequest) (wire.ModelStream, error) {
				secMu.Lock()
				seenSecrets = append(seenSecrets, req.Credential)
				secMu.Unlock()
				if callIdx == 0 {
					// Emit partial usage before failing with retryable transport error!
					transportErr := wire.AttachTransportError("stream-read-exception", time.Now(), u64ptr(512), nil)
					return &sliceStream{
						events: []wire.ModelEvent{
							{
								Kind:        wire.EventUsage,
								Usage:       &wire.Usage{Input: u64ptr(120), Output: u64ptr(15)},
								FinalFields: []string{"input"},
							},
						},
						err: transportErr,
					}, nil
				}
				return simpleDoneStream("recovered-on-attempt-2", 120, 40), nil
			},
		}

		profOpts := &definitions.ProfileOptions{
			ID:           "default",
			Instructions: "Retry test.",
			Models: definitions.ProfileModelsOptions{
				Default: "p/m1",
				Allowed: []string{"p/m1"},
			},
			Limits: definitions.ProfileLimits{
				ModelRetry: &definitions.ModelRetryOptions{
					MaxAttempts:    u32ptr(3),
					InitialDelayMS: u64ptr(10),
					MaxDelayMS:     u64ptr(50),
				},
			},
		}

		core, sink, _ := buildTestHarness(t, harnessOpts{
			profileOpts: profOpts,
			protocol:    proto,
			resolveCred: func(_ context.Context, _ string) (string, error) {
				n := credCalls.Add(1)
				if n == 1 {
					return "secret-v1", nil
				}
				return "secret-v2", nil
			},
		})

		res, err := RunSideband(t.Context(), core, SidebandOptions{
			ConversationID: "main",
			Prompt:         "Retry me",
		})
		if err != nil {
			t.Fatalf("RunSideband(retry): %v", err)
		}
		if res.Output.Attempt != 2 || res.Output.Text != "recovered-on-attempt-2" {
			t.Fatalf("expected succeeded attempt 2, got %+v", res.Output)
		}
		if credCalls.Load() != 2 {
			t.Fatalf("expected credential re-resolved per attempt (2 calls), got %d", credCalls.Load())
		}
		if !slices.Equal(seenSecrets, []string{"secret-v1", "secret-v2"}) {
			t.Fatalf("expected rotated secrets [secret-v1 secret-v2], got %v", seenSecrets)
		}

		// Verify watch event ordering: failed attempt 1 partial usage -> attempt_retry -> succeeded attempt 2 usage!
		evs := sink.snapshotOrdered()
		if len(evs) < 3 {
			t.Fatalf("expected >= 3 watch events (usage1, attempt_retry, usage2), got %d: %+v", len(evs), evs)
		}
		usage1Idx, retryIdx, usage2Idx := -1, -1, -1
		for i, oe := range evs {
			ev := oe.event
			switch ev["type"] {
			case "usage":
				att, _ := util.ParseSafeNonNegInt(ev["attempt"])
				if att == 1 && ev["status"] == "failed" && usage1Idx < 0 {
					usage1Idx = i
				}
				if att == 2 && ev["status"] == "succeeded" && usage2Idx < 0 {
					usage2Idx = i
				}
			case "attempt_retry":
				if retryIdx < 0 {
					retryIdx = i
					if ev["failedAttempt"] != uint64(1) || ev["nextAttempt"] != uint64(2) || ev["maxAttempts"] != uint32(3) {
						t.Errorf("unexpected attempt_retry counters: %+v", ev)
					}
					if ev["hadDelta"] != false {
						t.Errorf("non-turn attempt_retry MUST have hadDelta=false, got %v", ev["hadDelta"])
					}
					if _, hasTurn := ev["turnId"]; hasTurn {
						t.Errorf("non-turn attempt_retry MUST omit turnId, got %+v", ev)
					}
					if ev["code"] != "transport" {
						t.Errorf("expected code=transport, got %v", ev["code"])
					}
					if _, hasDetails := ev["details"]; !hasDetails {
						t.Errorf("expected sanitized transport details on attempt_retry, got %+v", ev)
					}
				}
			}
		}
		if usage1Idx < 0 || retryIdx < 0 || usage2Idx < 0 || !(usage1Idx < retryIdx && retryIdx < usage2Idx) {
			t.Fatalf("expected strict event order usage(attempt=1) < attempt_retry < usage(attempt=2); indices=(%d,%d,%d) events=%+v",
				usage1Idx, retryIdx, usage2Idx, evs)
		}
	})

	// 2. Mid-backoff-sleep ctx cancellation -> 0ms preemption, ZERO ghost attempt:2!
	t.Run("mid_sleep_cancel_zero_ghost_attempt_2", func(t *testing.T) {
		proto := &scriptedProtocol{
			handler: func(_ context.Context, callIdx int, _ wire.ModelRequest) (wire.ModelStream, error) {
				if callIdx == 0 {
					return nil, errors.NewModel("transport", true, "", map[string]any{
						"transport": map[string]any{"source": "send-exception", "elapsedMs": uint64(5)},
					})
				}
				return simpleDoneStream("should-never-run", 10, 10), nil
			},
		}

		profOpts := &definitions.ProfileOptions{
			ID:           "default",
			Instructions: "Sleep cancel test.",
			Models: definitions.ProfileModelsOptions{
				Default: "p/m1",
				Allowed: []string{"p/m1"},
			},
			Limits: definitions.ProfileLimits{
				ModelRetry: &definitions.ModelRetryOptions{
					MaxAttempts:    u32ptr(3),
					InitialDelayMS: u64ptr(5_000),
					MaxDelayMS:     u64ptr(10_000),
				},
			},
		}

		core, sink, _ := buildTestHarness(t, harnessOpts{
			profileOpts: profOpts,
			protocol:    proto,
		})

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		var reqRef string
		doneCh := make(chan error, 1)
		started := time.Now()
		go func() {
			_, err := RunSideband(ctx, core, SidebandOptions{
				ConversationID: "main",
				Prompt:         "Cancel during backoff sleep",
			})
			doneCh <- err
		}()

		// Wait until attempt_retry is emitted (meaning attempt:1 committed & backoff sleep is starting), then cancel!
		timeout := time.NewTimer(2 * time.Second)
		defer timeout.Stop()
		for {
			select {
			case ev := <-sink.notify:
				if ev["type"] == "attempt_retry" {
					reqRef, _ = ev["requestRef"].(string)
					cancel()
					goto waited
				}
			case <-timeout.C:
				t.Fatal("timed out waiting for attempt_retry before mid-sleep cancel")
			}
		}
	waited:
		err := <-doneCh
		elapsed := time.Since(started)
		if se, ok := errors.AsServiceError(err); !ok || se.Code != "cancelled" || se.Status != 499 {
			t.Fatalf("expected 499 cancelled on mid-sleep cancel, got %v", err)
		}
		if elapsed > 1_500*time.Millisecond {
			t.Fatalf("expected 0ms cancel preemption during 5s backoff sleep, took %v", elapsed)
		}
		if len(proto.calls()) != 1 {
			t.Fatalf("expected exactly 1 protocol call before sleep cancel, got %d", len(proto.calls()))
		}

		// Verify attempt:1 stays failed AND ZERO ghost attempt:2 exists AND zero running sideband!
		if err := core.WithState(t.Context(), func(st *host.SessionState) error {
			st1, ok1 := st.Journal.LatestAttemptStatus(records.AttemptKey(reqRef, 1))
			if !ok1 || st1 != "failed" {
				t.Errorf("expected attempt:1 status='failed' preserved untouched, got ok=%v status=%q", ok1, st1)
			}
			if st2, ok2 := st.Journal.LatestAttemptStatus(records.AttemptKey(reqRef, 2)); ok2 {
				t.Errorf("MUST NOT write ghost attempt:2 on mid-sleep cancel, found status=%q", st2)
			}
			for k := range st.Journal.WorkingSet() {
				if strings.HasPrefix(k, records.SidebandPrefix) || strings.HasPrefix(k, records.AttemptPrefix) {
					t.Errorf("expected zero pending attempt or running sideband residue, found %q", k)
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("inspect journal: %v", err)
		}
	})

	// 3. Verify ComputeRetryDelayMS equal-jitter bounds and Retry-After clamping.
	t.Run("backoff_bounds_and_retry_after", func(t *testing.T) {
		pol := definitions.ResolvedModelRetry{
			MaxAttempts:    4,
			InitialDelayMS: 100,
			MaxDelayMS:     500,
		}
		for range 32 {
			d1 := ComputeRetryDelayMS(pol, 1, 0)
			if d1 < 50 || d1 > 100 {
				t.Fatalf("attempt 1 delay out of [50, 100]: %d", d1)
			}
			d2 := ComputeRetryDelayMS(pol, 2, 0)
			if d2 < 100 || d2 > 200 {
				t.Fatalf("attempt 2 delay out of [100, 200]: %d", d2)
			}
		}
		if d := ComputeRetryDelayMS(pol, 1, 350); d != 350 {
			t.Fatalf("expected Retry-After=350 honored, got %d", d)
		}
		if d := ComputeRetryDelayMS(pol, 1, 9_000); d != 500 {
			t.Fatalf("expected Retry-After clamped to MaxDelayMS=500, got %d", d)
		}
	})
}

func TestSidebandInFlightCounterTracking(t *testing.T) {
	// 1. Normal completion: InFlightSidebands reaches 1 during call and returns to 0 on completion.
	startedCh := make(chan struct{})
	releaseCh := make(chan struct{})
	proto := &scriptedProtocol{
		handler: func(ctx context.Context, _ int, _ wire.ModelRequest) (wire.ModelStream, error) {
			close(startedCh)
			select {
			case <-releaseCh:
				return simpleDoneStream("done", 20, 10), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
	}

	core, _, _ := buildTestHarness(t, harnessOpts{protocol: proto})

	resCh := make(chan error, 1)
	go func() {
		_, err := RunSideband(t.Context(), core, SidebandOptions{
			ConversationID: "main",
			Prompt:         "Hold in-flight",
		})
		resCh <- err
	}()

	<-startedCh

	// Capture StateNotifyCh BEFORE checking state so release wakes it cleanly.
	notifyCh := core.StateNotifyCh()
	if err := core.WithState(t.Context(), func(st *host.SessionState) error {
		if st.InFlightSidebands["main"] != 1 || !st.HasInFlightSideband("main") || !st.IsConversationBusyInMemory("main") {
			t.Fatalf("expected InFlightSidebands['main']==1 during live call, got %v", st.InFlightSidebands)
		}
		return nil
	}); err != nil {
		t.Fatalf("check in-flight=1: %v", err)
	}

	close(releaseCh)
	if err := <-resCh; err != nil {
		t.Fatalf("RunSideband failed: %v", err)
	}

	select {
	case <-notifyCh:
	case <-time.After(time.Second):
		t.Fatalf("expected StateNotifyCh broadcast on sideband release")
	}

	if err := core.WithState(t.Context(), func(st *host.SessionState) error {
		if st.InFlightSidebands["main"] != 0 || st.HasInFlightSideband("main") || st.IsConversationBusyInMemory("main") {
			t.Fatalf("expected InFlightSidebands['main']==0 after completion, got %v", st.InFlightSidebands)
		}
		return nil
	}); err != nil {
		t.Fatalf("check in-flight=0: %v", err)
	}

	// 2. Cancellation: InFlightSidebands reaches 1 during call and returns to 0 on ctx cancel!
	startedCh2 := make(chan struct{})
	proto2 := &scriptedProtocol{
		handler: func(ctx context.Context, _ int, _ wire.ModelRequest) (wire.ModelStream, error) {
			close(startedCh2)
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	core2, _, _ := buildTestHarness(t, harnessOpts{protocol: proto2})
	ctx2, cancel2 := context.WithCancel(t.Context())
	resCh2 := make(chan error, 1)
	go func() {
		_, err := RunSideband(ctx2, core2, SidebandOptions{
			ConversationID: "main",
			Prompt:         "Cancel in-flight",
		})
		resCh2 <- err
	}()

	<-startedCh2
	_ = core2.WithState(t.Context(), func(st *host.SessionState) error {
		if st.InFlightSidebands["main"] != 1 {
			t.Fatalf("expected InFlightSidebands['main']==1 before cancel, got %v", st.InFlightSidebands)
		}
		return nil
	})

	cancel2()
	err2 := <-resCh2
	if !errors.IsCode(err2, "cancelled") {
		t.Fatalf("expected 499 cancelled, got %v", err2)
	}
	_ = core2.WithState(t.Context(), func(st *host.SessionState) error {
		if st.InFlightSidebands["main"] != 0 || st.HasAnyInFlightSideband() {
			t.Fatalf("expected InFlightSidebands==0 after cancel, got %v", st.InFlightSidebands)
		}
		for k := range st.Journal.WorkingSet() {
			if strings.HasPrefix(k, records.SidebandPrefix) || strings.HasPrefix(k, records.AttemptPrefix) {
				t.Errorf("expected zero pending attempt or running sideband residue after cancel, found %q", k)
			}
		}
		return nil
	})
}

func TestRunProbeOutputSchemaBindingFallbackAndParts(t *testing.T) {
	// 1. RunProbe with OutputSchema (valid JSON & invalid-output preserving usage) + closed read-only probe.
	proto := &scriptedProtocol{
		handler: func(_ context.Context, callIdx int, _ wire.ModelRequest) (wire.ModelStream, error) {
			switch callIdx {
			case 0:
				return simpleDoneStream("```json\n{\"ready\":true,\"score\":9}\n```", 80, 12), nil
			default:
				return simpleDoneStream(`{"ready":"not-a-bool"}`, 75, 11), nil
			}
		},
	}

	core, _, _ := buildTestHarness(t, harnessOpts{
		protocol:      proto,
		convLifecycle: records.LifecycleIdle,
		seedMessages: []map[string]any{
			{"role": "user", "content": "hello"},
			{"role": "assistant", "model": "p/m1", "content": "world", "blocks": []any{map[string]any{"type": "text", "text": "world"}}},
		},
	})

	schema := map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"required":             []any{"ready", "score"},
		"properties": map[string]any{
			"ready": map[string]any{"type": "boolean"},
			"score": map[string]any{"type": "integer"},
		},
	}

	probeRes, err := RunProbe(t.Context(), core, "main", ProbeOptions{
		Prompt:       "Evaluate readiness",
		OutputSchema: schema,
	})
	if err != nil {
		t.Fatalf("RunProbe(valid): %v", err)
	}
	if probeRes.Committed {
		t.Fatalf("probe must never mutate state (Committed=false)")
	}
	parsedObj, ok := probeRes.Output.ParsedOutput.(map[string]any)
	if !ok || parsedObj["ready"] != true {
		t.Fatalf("expected parsed JSON output {ready:true, score:9}, got %#v", probeRes.Output.ParsedOutput)
	}

	// Verify conversation history count & lifecycle completely untouched.
	_ = core.WithState(t.Context(), func(st *host.SessionState) error {
		conv := st.GetConversation("main")
		if conv["lifecycle"] != "idle" {
			t.Fatalf("probe must not wake idle conv, lifecycle=%v", conv["lifecycle"])
		}
		if cnt, _ := util.ParseSafeNonNegInt(conv["messageCount"]); cnt != 2 {
			t.Fatalf("probe must not alter messageCount, got %d", cnt)
		}
		return nil
	})

	// Second call returns schema violation -> 400 invalid-output, while attempt(succeeded) usage IS persisted!
	_, err = RunProbe(t.Context(), core, "main", ProbeOptions{
		Prompt:       "Evaluate readiness bad",
		OutputSchema: schema,
	})
	if se, ok := errors.AsServiceError(err); !ok || se.Code != "invalid-output" || se.Status != 400 {
		t.Fatalf("expected 400 invalid-output on schema violation, got %v", err)
	}
	_ = core.WithState(t.Context(), func(st *host.SessionState) error {
		succeededCount := 0
		for _, att := range st.Journal.Secondary().LatestAttempts {
			if att.Purpose == "probe" && att.Status == "succeeded" {
				succeededCount++
			}
		}
		if succeededCount != 2 {
			t.Fatalf("expected BOTH probe attempts persisted as succeeded (usage preserved even on invalid-output), got %d", succeededCount)
		}
		return nil
	})

	// 2. Pure in-memory bindingFallback (narrowed effort) + SystemSuffix + PromptParts (text + PNG image).
	lowEff := "low"
	coreFB, _, protoFB := buildTestHarness(t, harnessOpts{
		convModel:  "p/m2", // m2 supports ONLY ["high"], persisted effort="low" is stale -> fallback clears/maps in memory!
		convEffort: &lowEff,
	})
	pngB64 := makeValidPNG1x1Base64()
	_, err = RunSideband(t.Context(), coreFB, SidebandOptions{
		ConversationID: "main",
		Prompt:         "Inspect image",
		PromptParts: []definitions.ContentPart{
			definitions.TextPart("caption"),
			definitions.ImagePart("image/png", pngB64),
		},
		SystemSuffix: "EXTRA-SIDEBAND-GUIDANCE",
		Model:        "p/m1", // m1 supports image + low effort
	})
	if err != nil {
		t.Fatalf("RunSideband(parts+suffix): %v", err)
	}
	fbCalls := protoFB.calls()
	if len(fbCalls) != 1 {
		t.Fatalf("expected 1 call, got %d", len(fbCalls))
	}
	if !strings.HasSuffix(fbCalls[0].System, "EXTRA-SIDEBAND-GUIDANCE") {
		t.Fatalf("expected SystemSuffix appended to System, got %q", fbCalls[0].System)
	}
	lastMsg := fbCalls[0].Messages[len(fbCalls[0].Messages)-1]
	if parts, ok := lastMsg["parts"].([]map[string]any); !ok || len(parts) != 2 {
		t.Fatalf("expected 2 projected prompt parts (text + image), got %#v", lastMsg["parts"])
	}

	// Verify pure in-memory fallback on p/m2 (persisted effort="low" unsupported by m2) does NOT mutate disk!
	_, err = RunSideband(t.Context(), coreFB, SidebandOptions{
		ConversationID: "main",
		Prompt:         "Inherit fallback in memory",
	})
	if err != nil {
		t.Fatalf("RunSideband(fallback): %v", err)
	}
	fbCalls = protoFB.calls()
	if fbCalls[1].ReasoningEffort == "low" {
		t.Fatalf("stale unsupported effort 'low' MUST NOT leak onto wire for p/m2")
	}
	_ = coreFB.WithState(t.Context(), func(st *host.SessionState) error {
		conv := st.GetConversation("main")
		ab, _ := conv["activeBinding"].(map[string]any)
		if ab["effort"] != "low" {
			t.Fatalf("pure in-memory sideband fallback MUST NOT mutate persisted activeBinding on disk; got %v", ab)
		}
		return nil
	})

	// 3. Compaction purpose: uses DefaultCompactionMaxOutputTokens and NEVER inherits main effort!
	highEff := "high"
	coreComp, _, protoComp := buildTestHarness(t, harnessOpts{
		convModel:  "p/m1",
		convEffort: &highEff,
	})
	_, err = RunSideband(t.Context(), coreComp, SidebandOptions{
		ConversationID: "main",
		Purpose:        "compaction",
		Prompt:         "Compact now",
	})
	if err != nil {
		t.Fatalf("RunSideband(compaction): %v", err)
	}
	cReq := protoComp.calls()[0]
	if cReq.ReasoningEffort != "" {
		t.Fatalf("compaction must NEVER inherit main conversation effort, got %q", cReq.ReasoningEffort)
	}
	if cReq.MaxOutputTokens != 4_096 {
		t.Fatalf("expected DefaultCompactionMaxOutputTokens=4096 for 32768/4096 entry, got %d", cReq.MaxOutputTokens)
	}

	// 4. Incompatible session rejected with 409 implementation-incompatible.
	if err := coreComp.WithState(t.Context(), func(st *host.SessionState) error {
		st.Compatible = false
		return nil
	}); err != nil {
		t.Fatalf("mark incompatible: %v", err)
	}
	_, err = RunSideband(t.Context(), coreComp, SidebandOptions{
		ConversationID: "main",
		Prompt:         "Should reject incompatible",
	})
	if se, ok := errors.AsServiceError(err); !ok || se.Code != "implementation-incompatible" || se.Status != 409 {
		t.Fatalf("expected 409 implementation-incompatible, got %v", err)
	}

	// 5. Missing conversation rejected with 404 conversation-not-found.
	_, err = RunSideband(t.Context(), core, SidebandOptions{
		ConversationID: "does-not-exist",
		Prompt:         "Missing",
	})
	if se, ok := errors.AsServiceError(err); !ok || se.Code != "conversation-not-found" || se.Status != 404 {
		t.Fatalf("expected 404 conversation-not-found, got %v", err)
	}
}

func TestSidebandNonRetryableModelErrorFailsImmediately(t *testing.T) {
	proto := &scriptedProtocol{
		handler: func(_ context.Context, _ int, _ wire.ModelRequest) (wire.ModelStream, error) {
			return nil, errors.NewModel("model-auth", false, "", nil)
		},
	}
	profOpts := &definitions.ProfileOptions{
		ID:           "default",
		Instructions: "Auth fail test.",
		Models: definitions.ProfileModelsOptions{
			Default: "p/m1",
			Allowed: []string{"p/m1"},
		},
		Limits: definitions.ProfileLimits{
			ModelRetry: &definitions.ModelRetryOptions{
				MaxAttempts:    u32ptr(3),
				InitialDelayMS: u64ptr(10),
				MaxDelayMS:     u64ptr(50),
			},
		},
	}
	core, sink, _ := buildTestHarness(t, harnessOpts{
		profileOpts: profOpts,
		protocol:    proto,
	})

	_, err := RunSideband(t.Context(), core, SidebandOptions{
		ConversationID: "main",
		Prompt:         "Fail auth",
	})
	if !errors.IsCode(err, "model-auth") {
		t.Fatalf("expected model-auth error, got %v", err)
	}
	var me *errors.ModelError
	if !stderrors.As(err, &me) || me.Code != "model-auth" {
		t.Fatalf("expected errors.As to unwrap *errors.ModelError, got %v", err)
	}
	if len(proto.calls()) != 1 {
		t.Fatalf("non-retryable model-auth MUST NOT retry, got %d calls", len(proto.calls()))
	}
	for _, oe := range sink.snapshotOrdered() {
		if oe.event["type"] == "attempt_retry" {
			t.Fatalf("non-retryable error MUST NOT emit attempt_retry")
		}
	}
}

func TestSidebandSessionShutdownCleanupAndMultiGenCompaction(t *testing.T) {
	// 1. Session BeginShutdown while sideband is in-flight drains via WithStateForShutdown cleanly!
	startedCh := make(chan struct{})
	proto := &scriptedProtocol{
		handler: func(ctx context.Context, _ int, _ wire.ModelRequest) (wire.ModelStream, error) {
			close(startedCh)
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	core, _, _ := buildTestHarness(t, harnessOpts{protocol: proto})
	errCh := make(chan error, 1)
	go func() {
		_, err := RunSideband(t.Context(), core, SidebandOptions{
			ConversationID: "main",
			Prompt:         "Wait for shutdown",
		})
		errCh <- err
	}()
	<-startedCh

	core.BeginShutdown(errors.NewService("session-closed", 503, "", nil))
	err := <-errCh
	if !errors.IsCode(err, "cancelled") && !errors.IsCode(err, "session-closed") {
		t.Fatalf("expected cancelled/session-closed on BeginShutdown, got %v", err)
	}
	// Verify WithStateForShutdown cleaned up pending attempt & running sideband + InFlightSidebands == 0!
	if err := core.WithStateForShutdown(func(st *host.SessionState) error {
		if st.HasAnyInFlightSideband() {
			t.Errorf("expected zero InFlightSidebands after shutdown cancel, got %v", st.InFlightSidebands)
		}
		for k := range st.Journal.WorkingSet() {
			if strings.HasPrefix(k, records.SidebandPrefix) || strings.HasPrefix(k, records.AttemptPrefix) {
				t.Errorf("expected zero pending attempt or running sideband after shutdown cleanup, found %q", k)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("inspect during shutdown window: %v", err)
	}

	// 2. Multi-generation CommitCompactionView supersedes cv_gen1 -> cv_gen2 without leaving stale views in workingSet.
	seedMsgs := []map[string]any{
		{"role": "user", "content": "m0"},
		{"role": "assistant", "model": "p/m1", "content": "m1", "blocks": []any{map[string]any{"type": "text", "text": "m1"}}},
		{"role": "user", "content": "m2"},
		{"role": "assistant", "model": "p/m1", "content": "m3", "blocks": []any{map[string]any{"type": "text", "text": "m3"}}},
	}
	coreMG, _, _ := buildTestHarness(t, harnessOpts{seedMessages: seedMsgs})
	_, err = RunSideband(t.Context(), coreMG, SidebandOptions{
		ConversationID: "main",
		Prompt:         "Multi-gen compaction",
		OnComplete: func(_ context.Context, out SidebandOutput, commit *SidebandCommit) error {
			if err := commit.CommitCompactionView(records.CompactionViewRecord{
				ViewID:                 "cv_gen1",
				ConversationID:         "main",
				BranchID:               commit.BranchID(),
				CoveredThroughSeq:      out.SnapshotSeq,
				CoveredThroughMsgIndex: 1,
				Entries: []records.CompactionViewEntry{
					{Action: "compact", FromUnitID: "u_1", ToUnitID: "u_2", SummaryUnitID: "c_1", StartMsgIndex: 0, EndMsgIndex: 1, Summary: "gen1"},
				},
			}); err != nil {
				return err
			}
			return commit.CommitCompactionView(records.CompactionViewRecord{
				ViewID:                 "cv_gen2",
				ConversationID:         "main",
				BranchID:               commit.BranchID(),
				CoveredThroughSeq:      out.SnapshotSeq + 1,
				CoveredThroughMsgIndex: 3,
				Entries: []records.CompactionViewEntry{
					{Action: "compact", FromUnitID: "c_1", ToUnitID: "u_4", SummaryUnitID: "c_2", StartMsgIndex: 0, EndMsgIndex: 3, Summary: "gen2"},
				},
			})
		},
	})
	if err != nil {
		t.Fatalf("multi-gen compaction failed: %v", err)
	}
	_ = coreMG.WithState(t.Context(), func(st *host.SessionState) error {
		ws := st.Journal.WorkingSet()
		conv := st.GetConversation("main")
		if conv["activeCompactionViewId"] != "cv_gen2" {
			t.Fatalf("expected activeCompactionViewId='cv_gen2', got %v", conv["activeCompactionViewId"])
		}
		if _, hasOld := ws[records.CompactionViewKey("main", "cv_gen1")]; hasOld {
			t.Fatalf("superseded cv_gen1 must be tombstoned out of workingSet")
		}
		if _, hasNew := ws[records.CompactionViewKey("main", "cv_gen2")]; !hasNew {
			t.Fatalf("active cv_gen2 must be present in workingSet")
		}
		return nil
	})
}

func TestP1_8_And_P0_1_SidebandShutdownNoOrphanAttemptAndPanicRecovery(t *testing.T) {
	// Subtest 1 (P1-8): ResourcesClosing entered RIGHT as attempt 1 finishes (exact L1403 window
	// where runCtx.Err() == nil when loop breaks, then Session.Close sets ResourcesClosing = true)
	// MUST commit attempt:<ref>:1 terminally with real usage (ZERO orphaned "pending" attempts!).
	t.Run("ShutdownRightAfterAttemptSucceedsZeroOrphanPending", func(t *testing.T) {
		var coreRef *host.SessionCore
		var inTok, outTok uint64 = 42, 17
		proto := &scriptedProtocol{
			handler: func(_ context.Context, _ int, _ wire.ModelRequest) (wire.ModelStream, error) {
				return &shutdownOnDoneStream{
					events: []wire.ModelEvent{
						{
							Kind:        wire.EventDone,
							Text:        "done-at-shutdown",
							Blocks:      []map[string]any{{"type": "text", "text": "done-at-shutdown"}},
							StopReason:  "stop",
							Usage:       &wire.Usage{Input: &inTok, Output: &outTok},
							FinalFields: []string{"input", "output"},
						},
					},
					onEOF: func() {
						st, unlock := coreRef.LockStateRaw()
						st.ResourcesClosing = true
						unlock()
					},
				}, nil
			},
		}
		core, _, _ := buildTestHarness(t, harnessOpts{protocol: proto})
		coreRef = core

		res, err := RunSideband(t.Context(), core, SidebandOptions{
			ConversationID: "main",
			Prompt:         "race shutdown on success",
		})
		if err != nil {
			t.Fatalf("expected completed sideband during ResourcesClosing drain window, got %v", err)
		}
		if res == nil || res.Output.Text != "done-at-shutdown" {
			t.Fatalf("unexpected result: %+v", res)
		}

		if err := core.WithStateForShutdown(func(st *host.SessionState) error {
			for k, raw := range st.Journal.WorkingSet() {
				if strings.HasPrefix(k, records.AttemptPrefix) {
					t.Errorf("found orphaned pending attempt %q in workingSet: %v", k, raw)
				}
				if strings.HasPrefix(k, records.SidebandPrefix) {
					t.Errorf("found orphaned running sideband %q in workingSet: %v", k, raw)
				}
			}
			attRaw, gErr := st.Journal.GetRecord(records.AttemptKey(res.RequestRef, 1))
			if gErr != nil || attRaw == nil {
				t.Fatalf("expected persisted terminal attempt:1, got %v err=%v", attRaw, gErr)
			}
			attMap, _ := attRaw.(map[string]any)
			if attMap["status"] != "succeeded" {
				t.Fatalf("attempt:1 status = %v, want succeeded", attMap["status"])
			}
			return nil
		}); err != nil {
			t.Fatalf("inspect after shutdown: %v", err)
		}
	})

	// Subtest 2 (P1-8): ResourcesClosing entered RIGHT as a retryable attempt fails (exact L1310 window)
	// MUST settle attempt:<ref>:1 terminally with ZERO orphaned pending attempts and ZERO ghost attempt :2!
	t.Run("ShutdownRightAfterRetryableAttemptFailsZeroOrphanPending", func(t *testing.T) {
		var coreRef *host.SessionCore
		var calls atomic.Int32
		proto := &scriptedProtocol{
			handler: func(_ context.Context, _ int, _ wire.ModelRequest) (wire.ModelStream, error) {
				calls.Add(1)
				st, unlock := coreRef.LockStateRaw()
				st.ResourcesClosing = true
				unlock()
				return nil, errors.NewModel("transport", true, "retryable 503", nil)
			},
		}
		profOpts := &definitions.ProfileOptions{
			ID:           "default",
			Instructions: "Shutdown retry test.",
			Models: definitions.ProfileModelsOptions{
				Default: "p/m1",
				Allowed: []string{"p/m1"},
			},
			Limits: definitions.ProfileLimits{
				ModelRetry: &definitions.ModelRetryOptions{
					MaxAttempts:    u32ptr(3),
					InitialDelayMS: u64ptr(10),
					MaxDelayMS:     u64ptr(50),
				},
			},
		}
		core, _, _ := buildTestHarness(t, harnessOpts{profileOpts: profOpts, protocol: proto})
		coreRef = core

		_, err := RunSideband(t.Context(), core, SidebandOptions{
			ConversationID: "main",
			Prompt:         "race shutdown on retryable error",
		})
		if !errors.IsCode(err, "session-closed") && !errors.IsCode(err, "cancelled") {
			t.Fatalf("expected session-closed/cancelled on shutdown during retryable failure, got %v", err)
		}
		if got := calls.Load(); got != 1 {
			t.Fatalf("expected exactly 1 attempt (zero ghost retry), got %d", got)
		}
		if err := core.WithStateForShutdown(func(st *host.SessionState) error {
			for k, raw := range st.Journal.WorkingSet() {
				if strings.HasPrefix(k, records.AttemptPrefix) {
					t.Errorf("found orphaned pending attempt %q in workingSet: %v", k, raw)
				}
				if strings.HasPrefix(k, records.SidebandPrefix) {
					t.Errorf("found orphaned running sideband %q in workingSet: %v", k, raw)
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("inspect after retryable shutdown: %v", err)
		}
	})

	// Subtest 3 (P0-1): Panicking Protocol.Stream inside RunSideband translates into clean error
	// with ZERO orphaned pending attempt or running sideband!
	t.Run("PanickingProtocolStreamSettledCleanly", func(t *testing.T) {
		proto := &scriptedProtocol{
			handler: func(_ context.Context, _ int, _ wire.ModelRequest) (wire.ModelStream, error) {
				panic("boom-sideband-stream")
			},
		}
		core, _, _ := buildTestHarness(t, harnessOpts{protocol: proto})
		_, err := RunSideband(t.Context(), core, SidebandOptions{
			ConversationID: "main",
			Prompt:         "panic stream",
		})
		if !errors.IsCode(err, "internal-error") {
			t.Fatalf("expected internal-error from panicking sideband Protocol.Stream, got %v", err)
		}
		if err := core.WithState(t.Context(), func(st *host.SessionState) error {
			for k := range st.Journal.WorkingSet() {
				if strings.HasPrefix(k, records.AttemptPrefix) || strings.HasPrefix(k, records.SidebandPrefix) {
					t.Errorf("expected zero pending attempt/running sideband after stream panic, found %q", k)
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("inspect: %v", err)
		}
	})
}

type shutdownOnDoneStream struct {
	events []wire.ModelEvent
	idx    int
	onEOF  func()
}

func (s *shutdownOnDoneStream) Next(_ context.Context) (wire.ModelEvent, error) {
	if s.idx < len(s.events) {
		ev := s.events[s.idx]
		s.idx++
		return ev, nil
	}
	if s.onEOF != nil {
		fn := s.onEOF
		s.onEOF = nil
		fn()
	}
	return wire.ModelEvent{}, io.EOF
}

func (s *shutdownOnDoneStream) Close() error { return nil }
