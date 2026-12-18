package server

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/observation"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/session"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
)

func assertServiceErrCode(t *testing.T, err error, wantCode string, wantStatus int) bool {
	t.Helper()
	if err == nil {
		t.Errorf("expected ServiceError(%s, %d), got nil", wantCode, wantStatus)
		return false
	}
	se, ok := errors.AsServiceError(err)
	if !ok {
		t.Errorf("expected ServiceError(%s, %d), got non-service error: %v", wantCode, wantStatus, err)
		return false
	}
	if se.Code != wantCode || se.Status != wantStatus {
		t.Errorf("expected ServiceError(%s, %d), got (%s, %d) details=%+v",
			wantCode, wantStatus, se.Code, se.Status, se.Details)
		return false
	}
	return true
}

func makeCustomProviders(models []any) []map[string]any {
	return []map[string]any{
		{
			"id":      "p",
			"type":    "chat-completions",
			"baseUrl": "https://api.example.invalid/v1",
			"auth": map[string]any{
				"scheme":        "bearer",
				"credentialRef": "api-key",
			},
			"models": models,
		},
	}
}

// ==================== SurfaceReadWriteGate Concurrency & Cancel Tests ====================

func TestSurfaceReadWriteGateWriterPreferenceAndCancelWakeup(t *testing.T) {
	ctx := t.Context()
	gate := NewSurfaceReadWriteGate()

	// Multiple readers can acquire concurrently.
	relR1, err := gate.AcquireRead(ctx)
	if err != nil {
		t.Fatalf("AcquireRead #1: %v", err)
	}
	relR2, ok := gate.TryAcquireRead()
	if !ok {
		t.Fatalf("TryAcquireRead #2 should succeed while no writer waiting")
	}

	// Queue a writer that blocks until readers release (or writer ctx cancels).
	wCtx, wCancel := context.WithCancel(ctx)
	wEntered := make(chan struct{})
	wDone := make(chan error, 1)
	go func() {
		close(wEntered)
		relW, wErr := gate.AcquireWrite(wCtx)
		if relW != nil {
			relW()
		}
		wDone <- wErr
	}()
	<-wEntered

	// Wait until waitingWriters > 0 so writer preference blocks TryAcquireRead.
	deadline := time.Now().Add(2 * time.Second)
	for {
		if rel, ok := gate.TryAcquireRead(); ok {
			rel()
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for writer to register")
			}
			time.Sleep(time.Millisecond)
			continue
		}
		break
	}

	// Start a blocked reader R3 waiting behind the queued writer.
	r3Done := make(chan error, 1)
	go func() {
		rel3, rErr := gate.AcquireRead(ctx)
		if rel3 != nil {
			rel3()
		}
		r3Done <- rErr
	}()

	// Cancel the waiting writer -> MUST return 499 cancelled AND immediately wake R3!
	wCancel()
	if wErr := <-wDone; !assertServiceErrCode(t, wErr, "cancelled", 499) {
		t.Fatalf("expected cancelled writer")
	}
	select {
	case rErr := <-r3Done:
		if rErr != nil {
			t.Fatalf("R3 should acquire immediately after waiting writer cancels: %v", rErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("R3 starved after waiting writer cancelled")
	}

	relR1()
	relR2()

	// Now writer acquires cleanly when activeReaders == 0.
	relW, err := gate.AcquireWrite(ctx)
	if err != nil {
		t.Fatalf("AcquireWrite idle: %v", err)
	}
	if _, ok := gate.TryAcquireRead(); ok {
		t.Fatalf("TryAcquireRead must fail while writer holds gate")
	}
	relW()
}

// ==================== True Incremental Tail Scan & Corrupt Tail Tests ====================

func TestListSessionSummariesTrueIncrementalTailScanAndCorruptTail(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	srv, err := CreateAgentServer(ctx, baseServerOptions(t, dir))
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(ctx) }()

	// Create session with initial metadata and 1 completed turn, then close to publish manifest.json #1.
	s1, err := srv.CreateSession(ctx, CreateSessionOptions{
		SessionID: "s-inc-tail",
		Metadata:  map[string]any{"k": "before", "keep": "no"},
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if _, err := s1.Submit(ctx, "main", "first"); err != nil {
		t.Fatalf("Submit #1: %v", err)
	}
	if err := s1.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle #1: %v", err)
	}
	if err := s1.Close(ctx); err != nil {
		t.Fatalf("Close #1: %v", err)
	}

	paths, err := srv.layout.SessionPathsFor("s-inc-tail")
	if err != nil {
		t.Fatalf("SessionPathsFor: %v", err)
	}
	manifestBefore, err := os.ReadFile(filepath.Join(paths.IndexDir, "manifest.json"))
	if err != nil {
		t.Fatalf("ReadFile manifest #1: %v", err)
	}
	// Snapshot all g/*.idx files at manifest #1.
	gDir := filepath.Join(paths.IndexDir, "g")
	gEntries, err := os.ReadDir(gDir)
	if err != nil || len(gEntries) == 0 {
		t.Fatalf("ReadDir g/: %v (len=%d)", err, len(gEntries))
	}
	savedGens := make(map[string][]byte, len(gEntries))
	for _, ge := range gEntries {
		b, rErr := os.ReadFile(filepath.Join(gDir, ge.Name()))
		if rErr != nil {
			t.Fatalf("ReadFile gen %s: %v", ge.Name(), rErr)
		}
		savedGens[ge.Name()] = b
	}

	// Capture updatedAt & messageCount at manifest #1.
	sums1, err := srv.ListSessionSummaries(ctx)
	if err != nil || len(sums1) != 1 || sums1[0].UpdatedAt == nil || sums1[0].MessageCount == nil {
		t.Fatalf("ListSessionSummaries #1: err=%v sums=%+v", err, sums1)
	}
	updatedBefore := *sums1[0].UpdatedAt
	msgCountBefore := *sums1[0].MessageCount

	// Sleep briefly so the next ISO timestamp strictly advances.
	time.Sleep(5 * time.Millisecond)

	// Reopen, clear metadata with TouchUpdatedAt=true, run a second turn, and close.
	s2, err := srv.OpenSession(ctx, "s-inc-tail", OpenSessionOptions{})
	if err != nil {
		t.Fatalf("OpenSession #2: %v", err)
	}
	if _, err := s2.UpdateMetadata(ctx, map[string]any{"k": nil, "keep": nil}, session.UpdateMetadataOptions{
		TouchUpdatedAt: true,
	}); err != nil {
		t.Fatalf("UpdateMetadata clear: %v", err)
	}
	if _, err := s2.Submit(ctx, "main", "second"); err != nil {
		t.Fatalf("Submit #2: %v", err)
	}
	if err := s2.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle #2: %v", err)
	}
	if err := s2.Close(ctx); err != nil {
		t.Fatalf("Close #2: %v", err)
	}

	// Restore manifest #1 + g/*.idx so manifest.frontier.offset < lastNL of journal.jsonl!
	if err := os.WriteFile(filepath.Join(paths.IndexDir, "manifest.json"), manifestBefore, 0o600); err != nil {
		t.Fatalf("restore manifest #1: %v", err)
	}
	for name, b := range savedGens {
		if err := os.WriteFile(filepath.Join(gDir, name), b, 0o600); err != nil {
			t.Fatalf("restore gen %s: %v", name, err)
		}
	}

	// Verify directly that verifyManifestForSummary accepts manifest #1 AND lastNL > frontierOffset!
	f, err := os.Open(paths.JournalPath)
	if err != nil {
		t.Fatalf("Open journal: %v", err)
	}
	lastNL, err := findLastNewline(f)
	if err != nil {
		_ = f.Close()
		t.Fatalf("findLastNewline: %v", err)
	}
	vm, retryable := verifyManifestForSummary(f, paths.IndexDir, "s-inc-tail", lastNL)
	if vm == nil || retryable {
		_ = f.Close()
		t.Fatalf("expected verified manifest #1 (retryable=%v), got nil", retryable)
	}
	if lastNL <= vm.frontierOffset {
		_ = f.Close()
		t.Fatalf("expected lastNL (%d) > frontierOffset (%d)", lastNL, vm.frontierOffset)
	}
	advSum, advStatus := tryAdvanceSummaryOverTail(f, "s-inc-tail", vm.frontierOffset, vm.frontierSeq, lastNL, vm.summary)
	_ = f.Close()
	if advStatus != tailAdvanceOK {
		t.Fatalf("expected tailAdvanceOK, got %d", advStatus)
	}
	if len(advSum.Metadata) != 0 {
		t.Fatalf("expected emptied metadata to be cleared in tail scan, got %+v", advSum.Metadata)
	}
	if advSum.UpdatedAt <= updatedBefore {
		t.Fatalf("expected updatedAt to advance (%s -> %s)", updatedBefore, advSum.UpdatedAt)
	}
	if advSum.ConversationMessageCounts["main"] <= msgCountBefore {
		t.Fatalf("expected messageCount to advance (%d -> %d)", msgCountBefore, advSum.ConversationMessageCounts["main"])
	}

	// End-to-end ListSessionSummaries must report the exact tail-advanced result!
	sums2, err := srv.ListSessionSummaries(ctx)
	if err != nil || len(sums2) != 1 || sums2[0].UpdatedAt == nil || sums2[0].MessageCount == nil {
		t.Fatalf("ListSessionSummaries #2: err=%v sums=%+v", err, sums2)
	}
	if sums2[0].Status != observation.SessionSummaryStatusOK ||
		len(sums2[0].Metadata) != 0 ||
		*sums2[0].UpdatedAt != advSum.UpdatedAt ||
		*sums2[0].MessageCount != advSum.ConversationMessageCounts["main"] {
		t.Fatalf("unexpected tail-advanced summary: %+v", sums2[0])
	}

	// Append a genuinely corrupt committed line past frontierOffset -> ListSessionSummaries MUST report corrupt!
	jf, err := os.OpenFile(paths.JournalPath, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("OpenFile append corrupt tail: %v", err)
	}
	if _, err := jf.WriteString("{corrupt-tail-json\n"); err != nil {
		_ = jf.Close()
		t.Fatalf("WriteString corrupt tail: %v", err)
	}
	_ = jf.Close()

	sums3, err := srv.ListSessionSummaries(ctx)
	if err != nil || len(sums3) != 1 {
		t.Fatalf("ListSessionSummaries #3: err=%v len=%d", err, len(sums3))
	}
	if sums3[0].Status != observation.SessionSummaryStatusCorrupt {
		t.Fatalf("expected corrupt status after corrupt tail line, got %+v", sums3[0])
	}
}

// ==================== UpdateSurface: PendingDirectives, Presets, ColdDrift & Closed Conv ====================

func TestUpdateSurfacePendingDirectivesPresetsColdDriftAndClosedConv(t *testing.T) {
	ctx := t.Context()

	// Part 1: Queued pending-directive referencing model, effort, instructionPreset, and settlePreset.
	t.Run("queued-pending-directives-and-presets", func(t *testing.T) {
		dir := t.TempDir()
		settleFn := func(ctx context.Context, sc definitions.TurnSettleContext) (definitions.SettleDecision, error) {
			return definitions.SettleDecision{Action: definitions.SettleActionSettle}, nil
		}
		makeRoot := func(withBrief, withAudit bool, allowed []string) *definitions.ProfileDefinition {
			inst := map[string]string{}
			if withBrief {
				inst["brief"] = "Be brief."
			}
			settle := map[string]definitions.SettlePolicyFn{}
			if withAudit {
				settle["audit"] = settleFn
			}
			p, err := definitions.DefineProfile(definitions.ProfileOptions{
				ID:                 "root",
				Instructions:       "Root",
				InstructionPresets: inst,
				Models: definitions.ProfileModelsOptions{
					Default: "p/m1",
					Allowed: allowed,
				},
				Completion: definitions.CompletionPolicy{
					Mode:          definitions.CompletionModeOpen,
					SettlePresets: settle,
				},
			})
			if err != nil {
				t.Fatalf("DefineProfile: %v", err)
			}
			return p
		}

		opts := AgentServerOptions{
			DataDir:   dir,
			Providers: baseProviders(),
			Profiles:  []*definitions.ProfileDefinition{makeRoot(true, true, []string{"p/m1", "p/m2"})},
			Protocol:  &testScriptProtocol{},
			BindingFallback: &surface.BindingFallbackPolicy{
				Mode: surface.BindingFallbackModeStrict,
			},
		}
		srv, err := CreateAgentServer(ctx, opts)
		if err != nil {
			t.Fatalf("CreateAgentServer: %v", err)
		}
		defer func() { _ = srv.Close(ctx) }()

		sess, err := srv.CreateSession(ctx, CreateSessionOptions{SessionID: "pd-sess"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		defer func() { _ = sess.Close(ctx) }()

		// Seed a queued pending-directive on main referencing p/m2 + effort high + brief + audit.
		if err := sess.Core().WithState(ctx, func(st *host.SessionState) error {
			_, aErr := st.Journal.Append([]storage.Change{{
				ID: records.PendingDirectiveKey("main", "req-queued-1"),
				Value: map[string]any{
					"requestId":      "req-queued-1",
					"conversationId": "main",
					"control":        "followUp",
					"sequence":       uint64(1),
					"status":         string(records.PendingDirectiveQueued),
					"behaviors": []any{
						map[string]any{"type": "model", "model": "p/m2"},
						map[string]any{"type": "effort", "effort": "high"},
						map[string]any{"type": "instructions", "preset": "brief"},
						map[string]any{"type": "settlePolicy", "preset": "audit"},
					},
				},
			}})
			return aErr
		}); err != nil {
			t.Fatalf("seed queued pending-directive: %v", err)
		}

		// Removing instructionPreset "brief" -> 409 surface-in-use!
		_, err = srv.UpdateSurface(ctx, UpdateSurfacePatch{
			Profiles:    []*definitions.ProfileDefinition{makeRoot(false, true, []string{"p/m1", "p/m2"})},
			HasProfiles: true,
		})
		assertServiceErrCode(t, err, "surface-in-use", 409)

		// Removing settlePreset "audit" -> 409 surface-in-use!
		_, err = srv.UpdateSurface(ctx, UpdateSurfacePatch{
			Profiles:    []*definitions.ProfileDefinition{makeRoot(true, false, []string{"p/m1", "p/m2"})},
			HasProfiles: true,
		})
		assertServiceErrCode(t, err, "surface-in-use", 409)

		// Disallowing p/m2 in profile under Strict -> 409 model-in-use!
		_, err = srv.UpdateSurface(ctx, UpdateSurfacePatch{
			Profiles:    []*definitions.ProfileDefinition{makeRoot(true, true, []string{"p/m1"})},
			HasProfiles: true,
		})
		assertServiceErrCode(t, err, "model-in-use", 409)

		// Narrowing p/m2 reasoningEfforts to drop "high" under Strict -> 409 effort-in-use!
		narrowed := makeCustomProviders([]any{
			map[string]any{"id": "m1", "contextTokens": uint64(32_768), "maxOutputTokens": uint64(2_048), "reasoningEfforts": []any{"low", "medium"}},
			map[string]any{"id": "m2", "contextTokens": uint64(65_536), "maxOutputTokens": uint64(4_096), "reasoningEfforts": []any{"low"}},
			map[string]any{"id": "single_tier", "contextTokens": uint64(32_768), "maxOutputTokens": uint64(2_048), "reasoningEfforts": []any{"medium"}},
		})
		_, err = srv.UpdateSurface(ctx, UpdateSurfacePatch{
			Providers:    narrowed,
			HasProviders: true,
		})
		assertServiceErrCode(t, err, "effort-in-use", 409)
	})

	// Part 2: Cold-drifted session under UpdateSurface:
	//  - Unrelated UpdateSurface does NOT launder BINDING_KEY (Compatible stays false, ColdOpenDrifted stays true);
	//  - Invalid custom fallback callback STILL fails closed with 400 invalid-fallback-binding;
	//  - Restoring original surface makes session Compatible again and clears ColdOpenDrifted!
	t.Run("cold-drifted-no-launder-fail-closed-and-restore", func(t *testing.T) {
		dir := t.TempDir()
		srv1, err := CreateAgentServer(ctx, baseServerOptions(t, dir))
		if err != nil {
			t.Fatalf("CreateAgentServer #1: %v", err)
		}
		s1, err := srv1.CreateSession(ctx, CreateSessionOptions{
			SessionID: "cold-drift-upd",
			Model:     "p/m2",
			HasModel:  true,
		})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		origBoundHash := ""
		if err := s1.Core().WithState(ctx, func(st *host.SessionState) error {
			origBoundHash = st.ImplementationInfo.Hash
			return nil
		}); err != nil {
			t.Fatalf("read origBoundHash: %v", err)
		}
		_ = s1.Close(ctx)
		_ = srv1.Close(ctx)

		// Restart with p/m2 removed + Custom callback (rejects initially) -> cold open succeeds with Compatible=false, ColdOpenDrifted=true.
		dropM2Providers := makeCustomProviders([]any{
			map[string]any{"id": "m1", "contextTokens": uint64(32_768), "maxOutputTokens": uint64(2_048), "reasoningEfforts": []any{"low", "medium"}},
			map[string]any{"id": "single_tier", "contextTokens": uint64(32_768), "maxOutputTokens": uint64(2_048), "reasoningEfforts": []any{"medium"}},
		})
		dropM2Profiles := func() []*definitions.ProfileDefinition {
			profs := baseProfiles(t)
			for _, p := range profs {
				p.Models.Allowed = []string{"p/m1"}
			}
			return profs
		}

		var returnInvalid atomic.Bool
		opts2 := baseServerOptions(t, dir)
		opts2.Providers = dropM2Providers
		opts2.Profiles = dropM2Profiles()
		opts2.BindingFallback = &surface.BindingFallbackPolicy{
			Mode: surface.BindingFallbackModeCustom,
			CustomFn: func(fbCtx surface.BindingFallbackContext) (surface.BindingFallbackDecision, error) {
				if returnInvalid.Load() {
					return surface.FallbackDecision().WithModel("nonexistent/bad-model"), nil
				}
				return surface.RejectDecision(), nil
			},
		}
		srv2, err := CreateAgentServer(ctx, opts2)
		if err != nil {
			t.Fatalf("CreateAgentServer #2: %v", err)
		}
		defer func() { _ = srv2.Close(ctx) }()

		coldSess, err := srv2.OpenSession(ctx, "cold-drift-upd", OpenSessionOptions{})
		if err != nil {
			t.Fatalf("OpenSession cold-drift-upd: %v", err)
		}
		defer func() { _ = coldSess.Close(ctx) }()

		// Unrelated surface update (changing workspaceInstructions) MUST succeed without laundering BINDING_KEY!
		if _, err := srv2.UpdateSurface(ctx, UpdateSurfacePatch{
			WorkspaceInstructions: definitions.Set("updated workspace"),
		}); err != nil {
			t.Fatalf("unrelated UpdateSurface on cold-drifted session: %v", err)
		}
		if err := coldSess.Core().WithState(ctx, func(st *host.SessionState) error {
			if st.Compatible || !st.ColdOpenDrifted {
				t.Fatalf("cold-drifted session must NOT be laundered: compatible=%v coldOpenDrifted=%v", st.Compatible, st.ColdOpenDrifted)
			}
			bObj, _ := st.Journal.WorkingSet()[records.BindingKey].(map[string]any)
			if bh, _ := bObj["boundHash"].(string); bh != origBoundHash {
				t.Fatalf("BINDING_KEY boundHash must remain %q, got %q", origBoundHash, bh)
			}
			return nil
		}); err != nil {
			t.Fatalf("verify cold-drift state: %v", err)
		}

		// Shrinking surface while custom fallback returns an invalid model MUST fail closed with 400 invalid-fallback-binding!
		returnInvalid.Store(true)
		shrinkProviders := makeCustomProviders([]any{
			map[string]any{"id": "m1", "contextTokens": uint64(32_768), "maxOutputTokens": uint64(2_048), "reasoningEfforts": []any{"low", "medium"}},
		})
		_, err = srv2.UpdateSurface(ctx, UpdateSurfacePatch{
			Providers:    shrinkProviders,
			HasProviders: true,
		})
		assertServiceErrCode(t, err, "invalid-fallback-binding", 400)
		returnInvalid.Store(false)

		// Restoring original providers + profiles + workspaceInstructions makes Compatible == true and clears ColdOpenDrifted!
		if _, err := srv2.UpdateSurface(ctx, UpdateSurfacePatch{
			Providers:             baseProviders(),
			HasProviders:          true,
			Profiles:              baseProfiles(t),
			HasProfiles:           true,
			WorkspaceInstructions: definitions.Clear[string](),
		}); err != nil {
			t.Fatalf("restore UpdateSurface: %v", err)
		}
		if err := coldSess.Core().WithState(ctx, func(st *host.SessionState) error {
			if !st.Compatible || st.ColdOpenDrifted {
				t.Fatalf("restoring original surface must recover Compatible=true & ColdOpenDrifted=false, got compatible=%v drifted=%v",
					st.Compatible, st.ColdOpenDrifted)
			}
			return nil
		}); err != nil {
			t.Fatalf("verify restored state: %v", err)
		}
	})

	// Part 3: Closed conversation on active branch MUST NOT receive tools_changed / skills_changed broadcasts!
	t.Run("closed-conversation-no-broadcasts", func(t *testing.T) {
		dir := t.TempDir()
		opts := baseServerOptions(t, dir)
		opts.Skills = []definitions.SkillDefinition{{
			ID: "domain/one", Name: "One", Description: "One", Body: "body",
		}}
		opts.HasSkills = true
		srv, err := CreateAgentServer(ctx, opts)
		if err != nil {
			t.Fatalf("CreateAgentServer: %v", err)
		}
		defer func() { _ = srv.Close(ctx) }()

		sess, err := srv.CreateSession(ctx, CreateSessionOptions{SessionID: "closed-conv-sess"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		defer func() { _ = sess.Close(ctx) }()

		// Seed a closed child conversation on the active branch.
		if err := sess.Core().WithState(ctx, func(st *host.SessionState) error {
			mainConv := st.GetConversation("main")
			closedChild := cloneJSONMap(mainConv)
			closedChild["conversationId"] = "child-closed"
			closedChild["parentId"] = "main"
			closedChild["depth"] = uint64(1)
			closedChild["lifecycle"] = string(records.LifecycleClosed)
			_, aErr := st.Journal.Append([]storage.Change{{
				ID:    records.ConversationKey("child-closed"),
				Value: closedChild,
			}})
			return aErr
		}); err != nil {
			t.Fatalf("seed closed child conversation: %v", err)
		}

		ws, err := sess.Watch(ctx, session.WatchOptions{})
		if err != nil {
			t.Fatalf("Watch: %v", err)
		}
		defer func() { _ = ws.Close() }()
		if _, err := ws.Next(ctx); err != nil {
			t.Fatalf("initial snapshot: %v", err)
		}

		extraTool := mustDefineEchoTool(t, "added_tool", "v1")
		extraTool.Group = "ext:new"
		if _, err := srv.UpdateSurface(ctx, UpdateSurfacePatch{
			ToolGroups: map[string]*definitions.ToolGroupUpdate{
				"ext:new": {Tools: []*definitions.ToolDefinition{extraTool}},
			},
			HasToolGroups: true,
			Skills: []definitions.SkillDefinition{
				{ID: "domain/one", Name: "One", Description: "One", Body: "body"},
				{ID: "domain/two", Name: "Two", Description: "Two", Body: "body2"},
			},
			HasSkills: true,
		}); err != nil {
			t.Fatalf("UpdateSurface: %v", err)
		}

		var gotMainTools, gotMainSkills bool
		drainCtx, cancelDrain := context.WithTimeout(ctx, 150*time.Millisecond)
		defer cancelDrain()
		for {
			ev, nextErr := ws.Next(drainCtx)
			if nextErr != nil {
				break
			}
			cid, _ := ev["conversationId"].(string)
			typ, _ := ev["type"].(string)
			if cid == "child-closed" && (typ == observation.WatchEventTypeToolsChanged || typ == observation.WatchEventTypeSkillsChanged) {
				t.Fatalf("closed conversation MUST NOT receive %s event: %+v", typ, ev)
			}
			if cid == "main" && typ == observation.WatchEventTypeToolsChanged {
				gotMainTools = true
			}
			if cid == "main" && typ == observation.WatchEventTypeSkillsChanged {
				gotMainSkills = true
			}
		}
		if !gotMainTools || !gotMainSkills {
			t.Fatalf("expected main to receive tools_changed (%v) and skills_changed (%v)", gotMainTools, gotMainSkills)
		}
	})
}

// ==================== Online Cold-Drifted Fork, Cold Delete Errors, Flat Legacy Skills & Multi-Waiter Open ====================

func TestForkOnlineColdDriftedAndDeleteColdErrorsAndFlatLegacySkills(t *testing.T) {
	ctx := t.Context()

	// 1. ForkSession from ONLINE cold-drifted source MUST preserve ColdOpenDrifted=true (no laundering!).
	t.Run("fork-online-cold-drifted-source", func(t *testing.T) {
		dir := t.TempDir()
		srv1, err := CreateAgentServer(ctx, baseServerOptions(t, dir))
		if err != nil {
			t.Fatalf("CreateAgentServer #1: %v", err)
		}
		s1, err := srv1.CreateSession(ctx, CreateSessionOptions{
			SessionID: "drifted-src",
			Model:     "p/m2",
			HasModel:  true,
		})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		_ = s1.Close(ctx)
		_ = srv1.Close(ctx)

		// Restart without p/m2 + Strict -> open drifted-src online (Compatible=false, ColdOpenDrifted=true).
		opts2 := baseServerOptions(t, dir)
		opts2.Providers = makeCustomProviders([]any{
			map[string]any{"id": "m1", "contextTokens": uint64(32_768), "maxOutputTokens": uint64(2_048), "reasoningEfforts": []any{"low", "medium"}},
		})
		profs2 := baseProfiles(t)
		for _, p := range profs2 {
			p.Models.Allowed = []string{"p/m1"}
		}
		opts2.Profiles = profs2
		opts2.BindingFallback = &surface.BindingFallbackPolicy{Mode: surface.BindingFallbackModeStrict}

		srv2, err := CreateAgentServer(ctx, opts2)
		if err != nil {
			t.Fatalf("CreateAgentServer #2: %v", err)
		}
		defer func() { _ = srv2.Close(ctx) }()

		srcOpen, err := srv2.OpenSession(ctx, "drifted-src", OpenSessionOptions{})
		if err != nil {
			t.Fatalf("OpenSession drifted-src: %v", err)
		}
		defer func() { _ = srcOpen.Close(ctx) }()

		forked, err := srv2.ForkSession(ctx, "drifted-src", ForkSessionOptions{
			NewSessionID: "drifted-fork",
		})
		if err != nil {
			t.Fatalf("ForkSession online drifted source: %v", err)
		}
		defer func() { _ = forked.Close(ctx) }()

		if err := forked.Core().WithState(ctx, func(st *host.SessionState) error {
			if st.Compatible || !st.ColdOpenDrifted {
				t.Fatalf("fork from online cold-drifted source must stay ColdOpenDrifted=true & Compatible=false, got compat=%v drifted=%v",
					st.Compatible, st.ColdOpenDrifted)
			}
			return nil
		}); err != nil {
			t.Fatalf("inspect forked state: %v", err)
		}
	})

	// 2. DeleteSession on cold non-pointReady (crashed) -> 409 session-busy;
	//    cold Schema v6 -> 409 session-schema-unsupported;
	//    flat layout cleans up legacy <sid>.skills.json and empty <sid>/ dir.
	t.Run("cold-delete-errors-and-flat-legacy-cleanup", func(t *testing.T) {
		dir := t.TempDir()
		opts := baseServerOptions(t, dir)
		opts.Storage = &storage.StorageOptions{Layout: storage.LayoutFlat}
		srv, err := CreateAgentServer(ctx, opts)
		if err != nil {
			t.Fatalf("CreateAgentServer flat: %v", err)
		}
		defer func() { _ = srv.Close(ctx) }()

		// Seed a cold non-pointReady session (simulate crashed active turn after safePoint).
		crashSess, err := srv.CreateSession(ctx, CreateSessionOptions{SessionID: "cold-crashed"})
		if err != nil {
			t.Fatalf("CreateSession cold-crashed: %v", err)
		}
		if err := crashSess.Core().WithState(ctx, func(st *host.SessionState) error {
			// Simulate a mid-turn crash: conversation:main left in active/running lifecycle -> IsPointReady() == false!
			crashedMain := cloneJSONMap(st.GetConversation("main"))
			crashedMain["lifecycle"] = string(records.LifecycleActive)
			crashedMain["activeTurnId"] = "t1"
			_, aErr := st.Journal.Append([]storage.Change{{
				ID:    records.ConversationKey("main"),
				Value: crashedMain,
			}})
			return aErr
		}); err != nil {
			t.Fatalf("append crashed active conversation row: %v", err)
		}
		if err := crashSess.Close(ctx); err != nil {
			t.Fatalf("Close cold-crashed: %v", err)
		}
		err = srv.DeleteSession(ctx, "cold-crashed")
		assertServiceErrCode(t, err, "session-busy", 409)

		// Cold Schema v6 session -> 409 session-schema-unsupported!
		v6Paths, err := srv.layout.SessionPathsFor("cold-v6")
		if err != nil {
			t.Fatalf("SessionPathsFor cold-v6: %v", err)
		}
		v6Row, _ := json.Marshal(map[string]any{
			"version": 1,
			"seq":     1,
			"changes": []any{map[string]any{
				"id": records.SessionMetaKey,
				"value": map[string]any{
					"schemaVersion":            6,
					"sessionId":                "cold-v6",
					"rootProfileId":            "root",
					"rootConversationId":       "main",
					"foregroundConversationId": "main",
					"createdAt":                "2026-01-01T00:00:00.000Z",
					"updatedAt":                "2026-01-01T00:00:00.000Z",
				},
			}},
		})
		if err := os.WriteFile(v6Paths.JournalPath, append(v6Row, '\n'), 0o600); err != nil {
			t.Fatalf("WriteFile cold-v6: %v", err)
		}
		err = srv.DeleteSession(ctx, "cold-v6")
		assertServiceErrCode(t, err, "session-schema-unsupported", 409)

		// Flat layout healthy session with legacy <sid>.skills.json + empty <sid>/ dir.
		flatSess, err := srv.CreateSession(ctx, CreateSessionOptions{SessionID: "flat-legacy"})
		if err != nil {
			t.Fatalf("CreateSession flat-legacy: %v", err)
		}
		if err := flatSess.Close(ctx); err != nil {
			t.Fatalf("Close flat-legacy: %v", err)
		}
		legacySkills := filepath.Join(srv.layout.SessionsRoot, "flat-legacy.skills.json")
		legacyDir := filepath.Join(srv.layout.SessionsRoot, "flat-legacy")
		if err := os.WriteFile(legacySkills, []byte("[]"), 0o600); err != nil {
			t.Fatalf("WriteFile legacy skills: %v", err)
		}
		if err := os.MkdirAll(legacyDir, 0o700); err != nil {
			t.Fatalf("MkdirAll legacy dir: %v", err)
		}
		if err := srv.DeleteSession(ctx, "flat-legacy"); err != nil {
			t.Fatalf("DeleteSession flat-legacy: %v", err)
		}
		if pathExists(legacySkills) {
			t.Fatalf("legacy flat <sid>.skills.json was not deleted")
		}
		if pathExists(legacyDir) {
			t.Fatalf("legacy empty flat <sid>/ dir was not removed")
		}
	})
}

func TestOpenSessionMultiWaiterPartialCancelAndMidOpenRollback(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	opts := baseServerOptions(t, dir)
	opts.Storage = &storage.StorageOptions{LockScope: storage.LockScopeSession}

	srv, err := CreateAgentServer(ctx, opts)
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(ctx) }()

	s, err := srv.CreateSession(ctx, CreateSessionOptions{SessionID: "multi-waiter"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	// Populate multiple rows so cold open does non-trivial replay.
	for range 5 {
		if _, err := s.Submit(ctx, "main", "msg"); err != nil {
			t.Fatalf("Submit: %v", err)
		}
		if err := s.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle: %v", err)
		}
	}
	if err := s.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Concurrent callers: half have cancelled ctx, half remain healthy -> healthy callers MUST converge cleanly.
	const callers = 8
	var wg sync.WaitGroup
	healthyCh := make(chan *session.Session, callers)
	errCh := make(chan error, callers)

	for i := range callers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if idx%2 == 0 {
				cCtx, cancel := context.WithCancel(ctx)
				cancel()
				_, cErr := srv.OpenSession(cCtx, "multi-waiter", OpenSessionOptions{})
				if !assertServiceErrCode(t, cErr, "cancelled", 499) {
					errCh <- cErr
				}
				return
			}
			got, oErr := srv.OpenSession(ctx, "multi-waiter", OpenSessionOptions{})
			if oErr != nil {
				errCh <- oErr
				return
			}
			healthyCh <- got
		}(i)
	}
	wg.Wait()
	close(healthyCh)
	close(errCh)

	for e := range errCh {
		t.Fatalf("unexpected open error: %v", e)
	}
	var first *session.Session
	count := 0
	for got := range healthyCh {
		count++
		if first == nil {
			first = got
		} else if got != first {
			t.Fatalf("healthy concurrent openers must converge to the identical *session.Session")
		}
	}
	if count != callers/2 || first == nil {
		t.Fatalf("expected %d healthy opens, got %d", callers/2, count)
	}
	if err := first.Close(ctx); err != nil {
		t.Fatalf("Close converged session: %v", err)
	}
}

func TestP1_1_FlatDeleteSessionNeverUnlinksSiblingJournal(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	opts := baseServerOptions(t, dir)
	opts.Storage = &storage.StorageOptions{
		Layout:    storage.LayoutFlat,
		LockScope: storage.LockScopeSession,
	}

	srv, err := CreateAgentServer(ctx, opts)
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	// Create flat session "foo" -> journal `<sessionsRoot>/foo.jsonl`.
	sFoo, err := srv.CreateSession(ctx, CreateSessionOptions{SessionID: "foo"})
	if err != nil {
		t.Fatalf("CreateSession(foo): %v", err)
	}
	if _, err := sFoo.Submit(ctx, "main", "hello foo"); err != nil {
		t.Fatalf("Submit(foo): %v", err)
	}
	if err := sFoo.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle(foo): %v", err)
	}
	if err := sFoo.Close(ctx); err != nil {
		t.Fatalf("Close(foo): %v", err)
	}

	// Create flat session "foo.jsonl" -> journal `<sessionsRoot>/foo.jsonl.jsonl`.
	// Its legacy dir candidate `<sessionsRoot>/<sessionId>` collides with session "foo"'s regular journal file `foo.jsonl`!
	sFooJSONL, err := srv.CreateSession(ctx, CreateSessionOptions{SessionID: "foo.jsonl"})
	if err != nil {
		t.Fatalf("CreateSession(foo.jsonl): %v", err)
	}
	if err := sFooJSONL.Close(ctx); err != nil {
		t.Fatalf("Close(foo.jsonl): %v", err)
	}

	sessionsRoot := filepath.Join(dir, storage.DefaultSessionsDir)
	fooJournal := filepath.Join(sessionsRoot, "foo.jsonl")
	fooJSONLJournal := filepath.Join(sessionsRoot, "foo.jsonl.jsonl")

	// Delete "foo.jsonl" (cold path) -> MUST delete `foo.jsonl.jsonl` and NEVER touch `foo.jsonl`!
	if err := srv.DeleteSession(ctx, "foo.jsonl"); err != nil {
		t.Fatalf("DeleteSession(foo.jsonl): %v", err)
	}
	if _, err := os.Stat(fooJSONLJournal); !os.IsNotExist(err) {
		t.Fatalf("expected foo.jsonl.jsonl deleted, got err=%v", err)
	}
	if fi, err := os.Stat(fooJournal); err != nil || !fi.Mode().IsRegular() {
		t.Fatalf("flat DeleteSession(foo.jsonl) corrupted/unlinked session foo's journal %s: fi=%v err=%v", fooJournal, fi, err)
	}

	// Reopen "foo" and verify its persisted turn history is completely intact!
	reopenedFoo, err := srv.OpenSession(ctx, "foo", OpenSessionOptions{})
	if err != nil {
		t.Fatalf("reopen foo after deleting foo.jsonl: %v", err)
	}
	mainH, err := reopenedFoo.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main): %v", err)
	}
	resp, err := mainH.Response()
	if err != nil || resp["output"] != "ok" {
		t.Fatalf("reopened foo response = %v err=%v; want output=ok", resp, err)
	}
	if err := reopenedFoo.Close(ctx); err != nil {
		t.Fatalf("Close reopened foo: %v", err)
	}

	// Also verify online delete of "foo.jsonl" never unlinks "foo.jsonl" journal, while a genuine empty legacy dir IS cleaned up.
	sBar, err := srv.CreateSession(ctx, CreateSessionOptions{SessionID: "bar"})
	if err != nil {
		t.Fatalf("CreateSession(bar): %v", err)
	}
	legacyBarDir := filepath.Join(sessionsRoot, "bar")
	if err := os.MkdirAll(legacyBarDir, 0o755); err != nil {
		t.Fatalf("MkdirAll legacy bar dir: %v", err)
	}
	if err := srv.DeleteSession(ctx, "bar"); err != nil {
		t.Fatalf("DeleteSession(bar): %v", err)
	}
	_ = sBar.Close(ctx)
	if _, err := os.Stat(legacyBarDir); !os.IsNotExist(err) {
		t.Fatalf("expected genuine empty legacy dir %s removed, got err=%v", legacyBarDir, err)
	}
}

func TestP2_4_DeleteSessionPropagatesJournalRemovalError(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX directory chmod 0555 permission semantics are Unix-specific")
	}
	if os.Geteuid() == 0 {
		t.Skip("running as root bypasses Unix 0555 directory permission checks")
	}

	ctx := t.Context()
	dir := t.TempDir()
	opts := baseServerOptions(t, dir)
	opts.Storage = &storage.StorageOptions{
		Layout:    storage.LayoutFlat,
		LockScope: storage.LockScopeVolume,
	}

	srv, err := CreateAgentServer(ctx, opts)
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	// Create two flat sessions: one closed (cold delete path) and one kept open (online delete path).
	sCold, err := srv.CreateSession(ctx, CreateSessionOptions{SessionID: "ro-cold"})
	if err != nil {
		t.Fatalf("CreateSession(ro-cold): %v", err)
	}
	if err := sCold.Close(ctx); err != nil {
		t.Fatalf("Close(ro-cold): %v", err)
	}

	if _, err := srv.CreateSession(ctx, CreateSessionOptions{SessionID: "ro-online"}); err != nil {
		t.Fatalf("CreateSession(ro-online): %v", err)
	}

	sessionsRoot := filepath.Join(dir, storage.DefaultSessionsDir)
	coldJournal := filepath.Join(sessionsRoot, "ro-cold.jsonl")
	onlineJournal := filepath.Join(sessionsRoot, "ro-online.jsonl")

	// Make sessionsRoot read-only (0555) so os.Remove(journalPath) fails with EACCES!
	if err := os.Chmod(sessionsRoot, 0o555); err != nil {
		t.Fatalf("Chmod 0555: %v", err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(sessionsRoot, 0o755)
	})

	// Cold path MUST propagate 503 storage-failed (NEVER return nil!).
	coldErr := srv.DeleteSession(ctx, "ro-cold")
	assertServiceErrCode(t, coldErr, "storage-failed", 503)
	if _, err := os.Stat(coldJournal); err != nil {
		t.Fatalf("expected ro-cold.jsonl to remain after EACCES failure, err=%v", err)
	}

	// Online path MUST also propagate 503 storage-failed (NEVER return nil!).
	onlineErr := srv.DeleteSession(ctx, "ro-online")
	assertServiceErrCode(t, onlineErr, "storage-failed", 503)
	if _, err := os.Stat(onlineJournal); err != nil {
		t.Fatalf("expected ro-online.jsonl to remain after EACCES failure, err=%v", err)
	}

	// Restore 0755 permissions -> both deletions MUST now succeed cleanly!
	if err := os.Chmod(sessionsRoot, 0o755); err != nil {
		t.Fatalf("Chmod 0755: %v", err)
	}
	if err := srv.DeleteSession(ctx, "ro-cold"); err != nil {
		t.Fatalf("DeleteSession(ro-cold) after restoring chmod: %v", err)
	}
	if err := srv.DeleteSession(ctx, "ro-online"); err != nil {
		t.Fatalf("DeleteSession(ro-online) after restoring chmod: %v", err)
	}
	if _, err := os.Stat(coldJournal); !os.IsNotExist(err) {
		t.Fatalf("expected ro-cold.jsonl removed after retry, err=%v", err)
	}
	if _, err := os.Stat(onlineJournal); !os.IsNotExist(err) {
		t.Fatalf("expected ro-online.jsonl removed after retry, err=%v", err)
	}
}

func TestA_P2_8_ListSessionSummariesDetectsMiddleTamperWithRestoredMtime(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	srv, err := CreateAgentServer(ctx, baseServerOptions(t, dir))
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	// Create a session with 2 completed turns so journal.jsonl has >= 3 committed lines
	// (init line, middle commit lines, and final frontier line), then close to publish manifest.json.
	sess, err := srv.CreateSession(ctx, CreateSessionOptions{SessionID: "s-ctime-tamper"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	for _, prompt := range []string{"turn one", "turn two"} {
		if _, err := sess.Submit(ctx, "main", prompt); err != nil {
			t.Fatalf("Submit(%q): %v", prompt, err)
		}
		if err := sess.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle(%q): %v", prompt, err)
		}
	}
	if err := sess.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	paths, err := srv.layout.SessionPathsFor("s-ctime-tamper")
	if err != nil {
		t.Fatalf("SessionPathsFor: %v", err)
	}

	// Baseline: ListSessionSummaries is ok and verifyManifestForSummary accepts the published manifest.
	sumsBefore, err := srv.ListSessionSummaries(ctx)
	if err != nil || len(sumsBefore) != 1 || sumsBefore[0].Status != observation.SessionSummaryStatusOK {
		t.Fatalf("baseline ListSessionSummaries: err=%v sums=%+v", err, sumsBefore)
	}
	f0, err := storage.OpenReadOnlyShared(paths.JournalPath)
	if err != nil {
		t.Fatalf("OpenReadOnlyShared baseline: %v", err)
	}
	lastNL0, err := findLastNewline(f0)
	if err != nil {
		_ = f0.Close()
		t.Fatalf("findLastNewline baseline: %v", err)
	}
	vm0, retry0 := verifyManifestForSummary(f0, paths.IndexDir, "s-ctime-tamper", lastNL0)
	_ = f0.Close()
	if vm0 == nil || retry0 {
		t.Fatalf("expected baseline verifyManifestForSummary to accept manifest (retryable=%v)", retry0)
	}

	origBytes, err := os.ReadFile(paths.JournalPath)
	if err != nil {
		t.Fatalf("ReadFile journal: %v", err)
	}
	origInfo, err := os.Stat(paths.JournalPath)
	if err != nil {
		t.Fatalf("Stat journal: %v", err)
	}
	origMtime, origCtime := fileTimestamps(origInfo)
	if origCtime == nil {
		t.Skip("platform does not expose ctime stat signal")
	}

	// Locate a middle line strictly between line 1 (init) and the final frontier line.
	firstNL := bytes.IndexByte(origBytes, '\n')
	if firstNL < 0 || firstNL+1 >= len(origBytes) {
		t.Fatalf("expected multi-line journal, len=%d", len(origBytes))
	}
	prevLastNL := bytes.LastIndexByte(origBytes[:len(origBytes)-1], '\n')
	if prevLastNL <= firstNL {
		t.Fatalf("expected >= 3 lines in journal (firstNL=%d prevLastNL=%d)", firstNL, prevLastNL)
	}
	midStart := firstNL + 1
	midEnd := bytes.IndexByte(origBytes[midStart:prevLastNL+1], '\n')
	if midEnd < 8 {
		t.Fatalf("expected middle line >= 8 bytes, got %d", midEnd)
	}

	// Sleep briefly so ctime strictly advances when we overwrite the middle bytes and restore mtime.
	time.Sleep(15 * time.Millisecond)

	// Corrupt middle line with invalid JSON bytes of the EXACT same length, preserving:
	// - total byte length,
	// - line-1 initializationCommitDigest,
	// - final frontier lineDigest,
	// - and restoring mtime via os.Chtimes (which advances ctime on POSIX).
	tampered := bytes.Clone(origBytes)
	copy(tampered[midStart:midStart+8], []byte("%%%%%%%%"))
	if len(tampered) != len(origBytes) {
		t.Fatalf("tampered length mismatch: %d vs %d", len(tampered), len(origBytes))
	}
	if err := os.WriteFile(paths.JournalPath, tampered, 0o600); err != nil {
		t.Fatalf("WriteFile tampered journal: %v", err)
	}
	if err := os.Chtimes(paths.JournalPath, origInfo.ModTime(), origInfo.ModTime()); err != nil {
		t.Fatalf("Chtimes restore mtime: %v", err)
	}

	afterInfo, err := os.Stat(paths.JournalPath)
	if err != nil {
		t.Fatalf("Stat after tamper: %v", err)
	}
	afterMtime, afterCtime := fileTimestamps(afterInfo)
	if afterInfo.Size() != origInfo.Size() {
		t.Fatalf("expected identical size (%d vs %d)", afterInfo.Size(), origInfo.Size())
	}
	if !sameTimestampPtr(afterMtime, origMtime) {
		t.Fatalf("expected restored mtime (%v vs %v)", afterMtime, origMtime)
	}
	if sameTimestampPtr(afterCtime, origCtime) {
		t.Fatalf("expected ctime to advance after tamper+chtimes (%v vs %v)", afterCtime, origCtime)
	}

	// verifyManifestForSummary MUST reject the stale manifest because ctimeNs changed!
	f1, err := storage.OpenReadOnlyShared(paths.JournalPath)
	if err != nil {
		t.Fatalf("OpenReadOnlyShared tampered: %v", err)
	}
	lastNL1, err := findLastNewline(f1)
	if err != nil {
		_ = f1.Close()
		t.Fatalf("findLastNewline tampered: %v", err)
	}
	vm1, retry1 := verifyManifestForSummary(f1, paths.IndexDir, "s-ctime-tamper", lastNL1)
	_ = f1.Close()
	if vm1 != nil || retry1 {
		t.Fatalf("expected verifyManifestForSummary to reject middle-tampered journal on ctimeNs change, got vm=%+v retry=%v", vm1, retry1)
	}

	// ListSessionSummaries MUST reject the stale manifest, fall back to full replay, and report status="corrupt"!
	sumsAfter, err := srv.ListSessionSummaries(ctx)
	if err != nil || len(sumsAfter) != 1 {
		t.Fatalf("ListSessionSummaries after tamper: err=%v sums=%+v", err, sumsAfter)
	}
	if sumsAfter[0].Status != observation.SessionSummaryStatusCorrupt ||
		sumsAfter[0].ErrorCode == nil || *sumsAfter[0].ErrorCode != "corrupt-session" {
		t.Fatalf("expected status=corrupt (corrupt-session) after middle tamper with restored mtime, got %+v", sumsAfter[0])
	}

	// InspectSession MUST agree (503 corrupt-session).
	if _, err := srv.InspectSession(ctx, "s-ctime-tamper"); !assertServiceErrCode(t, err, "corrupt-session", 503) {
		t.Fatalf("expected InspectSession to agree on 503 corrupt-session")
	}

	// Null ctimeNs in manifest.json on a ctime-capable platform MUST also be rejected consistently with storage.classifySource.
	manifestPath := filepath.Join(paths.IndexDir, "manifest.json")
	mBytes, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("ReadFile manifest: %v", err)
	}
	var mObj map[string]any
	if err := json.Unmarshal(mBytes, &mObj); err != nil {
		t.Fatalf("Unmarshal manifest: %v", err)
	}
	mObj["frontier"].(map[string]any)["ctimeNs"] = nil
	patchedManifest, err := json.Marshal(mObj)
	if err != nil {
		t.Fatalf("Marshal patched manifest: %v", err)
	}
	if err := os.WriteFile(manifestPath, patchedManifest, 0o600); err != nil {
		t.Fatalf("WriteFile patched manifest: %v", err)
	}

	sumsNullCtime, err := srv.ListSessionSummaries(ctx)
	if err != nil || len(sumsNullCtime) != 1 || sumsNullCtime[0].Status != observation.SessionSummaryStatusCorrupt {
		t.Fatalf("expected status=corrupt when manifest ctimeNs is null on ctime-capable platform, got err=%v sums=%+v", err, sumsNullCtime)
	}
}
