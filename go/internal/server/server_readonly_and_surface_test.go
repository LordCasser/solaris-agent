package server

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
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

// ==================== Lock-Free ListSessionSummaries & InspectSession Tests ====================

func TestListSessionSummariesManifestTamperTailAndMixedHealth(t *testing.T) {
	ctx := t.Context()

	for _, layout := range []storage.StorageLayout{storage.LayoutPerSessionDir, storage.LayoutFlat} {
		t.Run(string(layout), func(t *testing.T) {
			dir := t.TempDir()
			opts := baseServerOptions(t, dir)
			opts.Storage = &storage.StorageOptions{Layout: layout}

			srv, err := CreateAgentServer(ctx, opts)
			if err != nil {
				t.Fatalf("CreateAgentServer(%s): %v", layout, err)
			}
			defer func() { _ = srv.Close(ctx) }()

			// 1. Live open session.
			openSess, err := srv.CreateSession(ctx, CreateSessionOptions{
				SessionID: "s-open",
				Metadata:  map[string]any{"tag": "live"},
			})
			if err != nil {
				t.Fatalf("CreateSession s-open: %v", err)
			}
			defer func() { _ = openSess.Close(ctx) }()

			// 2. Closed session with manifest published + tail update that advances updatedAt & empties metadata!
			tailSess, err := srv.CreateSession(ctx, CreateSessionOptions{
				SessionID: "s-tail",
				Metadata:  map[string]any{"k": "v"},
			})
			if err != nil {
				t.Fatalf("CreateSession s-tail: %v", err)
			}
			if _, err := tailSess.Submit(ctx, "main", "hi"); err != nil {
				t.Fatalf("Submit s-tail: %v", err)
			}
			if err := tailSess.WhenIdle(ctx); err != nil {
				t.Fatalf("WhenIdle s-tail: %v", err)
			}
			// Close publishes manifest.json at current frontier.
			if err := tailSess.Close(ctx); err != nil {
				t.Fatalf("Close s-tail #1: %v", err)
			}
			// Reopen, remove metadata key with TouchUpdatedAt=true, and snapshot journal WITHOUT republishing manifest
			// by appending directly via UpdateMetadata & closing normally, then also verify tampered manifest recovery.
			tailSess2, err := srv.OpenSession(ctx, "s-tail", OpenSessionOptions{})
			if err != nil {
				t.Fatalf("OpenSession s-tail: %v", err)
			}
			if _, err := tailSess2.UpdateMetadata(ctx, map[string]any{"k": nil}, session.UpdateMetadataOptions{
				TouchUpdatedAt: true,
			}); err != nil {
				t.Fatalf("UpdateMetadata clear: %v", err)
			}
			if err := tailSess2.Close(ctx); err != nil {
				t.Fatalf("Close s-tail #2: %v", err)
			}

			// 3. Closed healthy session whose manifest.json is TAMPERED (invalid JSON / bad offset):
			//    MUST recover via storage.OpenPinnedReadOnlyFile and return status=="ok" (NEVER "corrupt"!).
			tamperSess, err := srv.CreateSession(ctx, CreateSessionOptions{SessionID: "s-tampered-manifest"})
			if err != nil {
				t.Fatalf("CreateSession s-tampered-manifest: %v", err)
			}
			if err := tamperSess.Close(ctx); err != nil {
				t.Fatalf("Close s-tampered-manifest: %v", err)
			}
			tamperPaths, err := srv.layout.SessionPathsFor("s-tampered-manifest")
			if err != nil {
				t.Fatalf("SessionPathsFor: %v", err)
			}
			if err := os.MkdirAll(tamperPaths.IndexDir, 0o700); err != nil {
				t.Fatalf("MkdirAll index: %v", err)
			}
			// Tamper manifest with wrong frontier offset & valid-looking JSON to exercise tail/fallback recovery.
			badManifest := map[string]any{
				"indexVersion": 10,
				"session": map[string]any{
					"sessionId":                  "s-tampered-manifest",
					"schemaVersion":              records.SessionSchemaVersion,
					"initializationCommitDigest": "0000000000000000000000000000000000000000000000000000000000000000",
				},
				"frontier": map[string]any{
					"seq":           999,
					"offset":        1,
					"lineDigest":    "0000000000000000000000000000000000000000000000000000000000000000",
					"sizeAtPublish": 1,
				},
				"index": map[string]any{
					"generation": "0000000000000000000000000000000000000000000000000000000000000000",
					"sha256":     "0000000000000000000000000000000000000000000000000000000000000000",
					"bytes":      1,
				},
				"verification": map[string]any{
					"family":      "journal-v10",
					"stateDigest": "0000000000000000000000000000000000000000000000000000000000000000",
				},
				"summary": map[string]any{
					"createdAt":                 "2026-01-01T00:00:00.000Z",
					"updatedAt":                 "2026-01-01T00:00:00.000Z",
					"rootProfileId":             "root",
					"foregroundConversationId":  "main",
					"conversationMessageCounts": map[string]any{"main": 0},
				},
			}
			bmBytes, _ := json.Marshal(badManifest)
			if err := os.WriteFile(filepath.Join(tamperPaths.IndexDir, "manifest.json"), bmBytes, 0o600); err != nil {
				t.Fatalf("WriteFile bad manifest: %v", err)
			}

			// 4. Schema v6 session -> status == "unsupported_schema".
			v6Paths, err := srv.layout.SessionPathsFor("s-v6")
			if err != nil {
				t.Fatalf("SessionPathsFor s-v6: %v", err)
			}
			if v6Paths.SessionDir != "" {
				_ = os.MkdirAll(v6Paths.SessionDir, 0o700)
			}
			v6Line := `{"version":1,"seq":1,"changes":[{"id":"session:meta","value":{"schemaVersion":6,"sessionId":"s-v6","rootProfileId":"root","rootConversationId":"main","foregroundConversationId":"main","createdAt":"2026-01-01T00:00:00.000Z","updatedAt":"2026-01-01T00:00:00.000Z"}}]}` + "\n"
			if err := os.WriteFile(v6Paths.JournalPath, []byte(v6Line), 0o600); err != nil {
				t.Fatalf("WriteFile v6: %v", err)
			}

			// 5. Corrupt session -> status == "corrupt".
			corruptPaths, err := srv.layout.SessionPathsFor("s-corrupt")
			if err != nil {
				t.Fatalf("SessionPathsFor s-corrupt: %v", err)
			}
			if corruptPaths.SessionDir != "" {
				_ = os.MkdirAll(corruptPaths.SessionDir, 0o700)
			}
			if err := os.WriteFile(corruptPaths.JournalPath, []byte("not-json-at-all\n"), 0o600); err != nil {
				t.Fatalf("WriteFile corrupt: %v", err)
			}

			summaries, err := srv.ListSessionSummaries(ctx)
			if err != nil {
				t.Fatalf("ListSessionSummaries: %v", err)
			}
			byID := make(map[string]observation.SessionSummary, len(summaries))
			ids := make([]string, 0, len(summaries))
			for _, sum := range summaries {
				byID[sum.SessionID] = sum
				ids = append(ids, sum.SessionID)
			}
			if !slices.IsSorted(ids) {
				t.Fatalf("summaries must be sorted ascending by ASCII sessionId, got %v", ids)
			}

			if s := byID["s-open"]; s.Status != observation.SessionSummaryStatusOK || !s.IsOpen || s.Metadata["tag"] != "live" {
				t.Fatalf("unexpected s-open summary: %+v", s)
			}
			if s := byID["s-tail"]; s.Status != observation.SessionSummaryStatusOK || s.IsOpen || len(s.Metadata) != 0 {
				t.Fatalf("unexpected s-tail summary (emptied metadata must be cleared): %+v", s)
			}
			if s := byID["s-tampered-manifest"]; s.Status != observation.SessionSummaryStatusOK {
				t.Fatalf("tampered manifest over healthy journal MUST recover to ok, got %+v", s)
			}
			if s := byID["s-v6"]; s.Status != observation.SessionSummaryStatusUnsupportedSchema || s.SchemaVersion == nil || *s.SchemaVersion != 6 {
				t.Fatalf("expected unsupported_schema (v6), got %+v", s)
			}
			if s := byID["s-corrupt"]; s.Status != observation.SessionSummaryStatusCorrupt || s.ErrorCode == nil || *s.ErrorCode != "corrupt-session" {
				t.Fatalf("expected corrupt summary, got %+v", s)
			}
		})
	}
}

func TestInspectSessionLockFreeWithPartialTrailingLine(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	srv, err := CreateAgentServer(ctx, baseServerOptions(t, dir))
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(ctx) }()

	sess, err := srv.CreateSession(ctx, CreateSessionOptions{
		SessionID: "live-inspect",
		Metadata:  map[string]any{"k": "v"},
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	defer func() { _ = sess.Close(ctx) }()

	if _, err := sess.Submit(ctx, "main", "hello inspector"); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle: %v", err)
	}

	// Simulate a concurrent live writer mid-write by appending a partial unterminated trailing line!
	paths, err := srv.layout.SessionPathsFor("live-inspect")
	if err != nil {
		t.Fatalf("SessionPathsFor: %v", err)
	}
	origBytes, err := os.ReadFile(paths.JournalPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	tornTail := []byte(`{"version":1,"seq":999,"changes":[{"id":"partial`)
	f, err := os.OpenFile(paths.JournalPath, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("OpenFile append: %v", err)
	}
	if _, err := f.Write(tornTail); err != nil {
		_ = f.Close()
		t.Fatalf("Write tornTail: %v", err)
	}
	_ = f.Close()

	// InspectSession MUST succeed lock-free while sess is still open, ignore the torn tail,
	// and NOT truncate or modify journal.jsonl!
	inspector, err := srv.InspectSession(ctx, "live-inspect")
	if err != nil {
		t.Fatalf("InspectSession with torn tail failed: %v", err)
	}
	view, err := inspector.View()
	if err != nil {
		t.Fatalf("inspector.View: %v", err)
	}
	if view.SessionID != "live-inspect" || view.SchemaVersion != records.SessionSchemaVersion || view.Metadata["k"] != "v" {
		t.Fatalf("unexpected inspector view: %+v", view)
	}
	viewMap := view.ToMap()
	if _, hasImpl := viewMap["implementation"]; hasImpl {
		t.Fatal("InspectorSessionView must omit `implementation`")
	}

	// Confirm InspectSession did NOT truncate the torn tail on disk (100% read-only).
	afterBytes, err := os.ReadFile(paths.JournalPath)
	if err != nil {
		t.Fatalf("ReadFile after inspect: %v", err)
	}
	if len(afterBytes) != len(origBytes)+len(tornTail) {
		t.Fatalf("InspectSession mutated journal size: got %d, want %d", len(afterBytes), len(origBytes)+len(tornTail))
	}

	// Close inspector -> subsequent queries return 503 session-closed.
	if err := inspector.Close(); err != nil {
		t.Fatalf("inspector.Close: %v", err)
	}
	if _, err := inspector.View(); !errors.IsCode(err, "session-closed") {
		t.Fatalf("expected 503 session-closed after inspector.Close, got %v", err)
	}

	// Restore clean file so sess.Close publishes cleanly.
	if err := os.WriteFile(paths.JournalPath, origBytes, 0o600); err != nil {
		t.Fatalf("restore journal: %v", err)
	}
}

// ==================== UpdateSurface, Reentrancy, Shrink, Fallback & SkillLoader Tests ====================

func TestUpdateSurfaceShrinkPendingSpawnFallbackAndReentrancy(t *testing.T) {
	ctx := t.Context()

	// 1. Reentrancy check via WithCommitLock(ctx) -> 409 reentrant-surface-update.
	srv, err := CreateAgentServer(ctx, baseServerOptions(t, t.TempDir()))
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(ctx) }()

	if _, err := srv.UpdateSurface(surface.WithCommitLock(ctx), UpdateSurfacePatch{}); !errors.IsCode(err, "reentrant-surface-update") {
		t.Fatalf("expected 409 reentrant-surface-update with commit lock ctx, got %v", err)
	}

	sess, err := srv.CreateSession(ctx, CreateSessionOptions{
		SessionID: "s-shrink",
		Model:     "p/m2",
		HasModel:  true,
		Effort:    definitions.Set("high"),
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	defer func() { _ = sess.Close(ctx) }()

	// 2. In-flight pendingSpawn binding hitting model removal or effort narrowing MUST reject
	//    UNCONDITIONALLY with 409 model-in-use / 409 effort-in-use EVEN under Fallback policy!
	highEff := "high"
	relSpawn, err := sess.Core().ReserveSpawn("child-spawn", "main", host.PendingSpawnBinding{
		ProfileKey: "worker",
		Model:      "p/m2",
		Effort:     &highEff,
	})
	if err != nil {
		t.Fatalf("ReserveSpawn: %v", err)
	}

	narrowEffortsProv := baseProviders()
	narrowEffortsProv[0]["models"] = []any{
		map[string]any{
			"id":               "m1",
			"contextTokens":    uint64(32_768),
			"maxOutputTokens":  uint64(2_048),
			"reasoningEfforts": []any{"low", "medium"},
		},
		map[string]any{
			"id":               "m2",
			"contextTokens":    uint64(65_536),
			"maxOutputTokens":  uint64(4_096),
			"reasoningEfforts": []any{"low", "medium"}, // removed "high"!
		},
		map[string]any{
			"id":               "single_tier",
			"contextTokens":    uint64(32_768),
			"maxOutputTokens":  uint64(2_048),
			"reasoningEfforts": []any{"medium"},
		},
	}
	_, err = srv.UpdateSurface(ctx, UpdateSurfacePatch{
		Providers:    narrowEffortsProv,
		HasProviders: true,
	})
	if se, ok := errors.AsServiceError(err); !ok || se.Code != "effort-in-use" || se.Status != 409 {
		t.Fatalf("in-flight pendingSpawn effort narrowing MUST reject 409 effort-in-use even under Fallback, got %v", err)
	}

	// Remove p/m2 entirely while pendingSpawn holds p/m2 -> 409 model-in-use!
	dropM2Prov := baseProviders()
	dropM2Prov[0]["models"] = []any{
		map[string]any{
			"id":               "m1",
			"contextTokens":    uint64(32_768),
			"maxOutputTokens":  uint64(2_048),
			"reasoningEfforts": []any{"low", "medium"},
		},
		map[string]any{
			"id":               "single_tier",
			"contextTokens":    uint64(32_768),
			"maxOutputTokens":  uint64(2_048),
			"reasoningEfforts": []any{"medium"},
		},
	}
	dropM2Profs := baseProfiles(t)
	dropM2Profs[0].Models.Allowed = []string{"p/m1", "p/single_tier"}
	dropM2Profs[1].Models.Allowed = []string{"p/m1"}
	dropM2Profs[2].Models.Allowed = []string{"p/m1"}

	_, err = srv.UpdateSurface(ctx, UpdateSurfacePatch{
		Providers:    dropM2Prov,
		HasProviders: true,
		Profiles:     dropM2Profs,
		HasProfiles:  true,
	})
	if se, ok := errors.AsServiceError(err); !ok || se.Code != "model-in-use" || se.Status != 409 {
		t.Fatalf("in-flight pendingSpawn model removal MUST reject 409 model-in-use even under Fallback, got %v", err)
	}

	// Release pendingSpawn -> now persisted activeBinding (p/m2, high) falls back cleanly under Fallback!
	relSpawn()

	res, err := srv.UpdateSurface(ctx, UpdateSurfacePatch{
		Providers:    dropM2Prov,
		HasProviders: true,
		Profiles:     dropM2Profs,
		HasProfiles:  true,
	})
	if err != nil {
		t.Fatalf("UpdateSurface under Fallback after releasing pendingSpawn should succeed, got %v", err)
	}
	if !res.Changed || res.Generation != 2 {
		t.Fatalf("expected changed=true generation=2, got %+v", res)
	}
	// Session was compatible before UpdateSurface -> BINDING_KEY advanced so it stays compatible=true!
	implInfo, err := sess.ImplementationInfo()
	if err != nil || !implInfo.Compatible {
		t.Fatalf("previously compatible session must stay compatible after Fallback UpdateSurface, got %+v err=%v", implInfo, err)
	}

	// 3. Strict policy rejects shrinking persisted activeBinding with 409 effort-in-use.
	strictOpts := baseServerOptions(t, t.TempDir())
	strictPol := surface.StrictBindingFallbackPolicy()
	strictOpts.BindingFallback = &strictPol
	strictSrv, err := CreateAgentServer(ctx, strictOpts)
	if err != nil {
		t.Fatalf("strictSrv: %v", err)
	}
	defer func() { _ = strictSrv.Close(ctx) }()

	strictSess, err := strictSrv.CreateSession(ctx, CreateSessionOptions{
		SessionID: "strict-1",
		Model:     "p/m2",
		HasModel:  true,
		Effort:    definitions.Set("high"),
	})
	if err != nil {
		t.Fatalf("CreateSession strict-1: %v", err)
	}
	defer func() { _ = strictSess.Close(ctx) }()

	_, err = strictSrv.UpdateSurface(ctx, UpdateSurfacePatch{
		Providers:    narrowEffortsProv,
		HasProviders: true,
	})
	if se, ok := errors.AsServiceError(err); !ok || se.Code != "effort-in-use" || se.Status != 409 {
		t.Fatalf("Strict policy must reject narrowed effort with 409 effort-in-use, got %v", err)
	}

	// 4. Custom callback receiving candidate LiveDefaults & attempting synchronous reentrant UpdateSurface
	//    via context.Background() MUST trip 409 reentrant-surface-update without deadlocking!
	var reentrantSrv *AgentServer
	var innerErr error
	var sawCandidateDefaults atomic.Bool

	customOpts := baseServerOptions(t, t.TempDir())
	customPol := surface.CustomBindingFallbackPolicy(func(fbCtx surface.BindingFallbackContext) (surface.BindingFallbackDecision, error) {
		if fbCtx.Phase == surface.PhaseSurfaceUpdate && fbCtx.LiveDefaults != nil {
			if cap, ok := fbCtx.LiveDefaults.Models["p/m2"]; ok && !slices.Contains(cap.ReasoningEfforts, "high") {
				sawCandidateDefaults.Store(true)
			}
		}
		// Deliberately ignore ctx and pass context.Background() to test goroutine-ID reentrancy backstop!
		_, innerErr = reentrantSrv.UpdateSurface(context.Background(), UpdateSurfacePatch{})
		return surface.FallbackDecision(), innerErr
	})
	customOpts.BindingFallback = &customPol

	reentrantSrv, err = CreateAgentServer(ctx, customOpts)
	if err != nil {
		t.Fatalf("reentrantSrv: %v", err)
	}
	defer func() { _ = reentrantSrv.Close(ctx) }()

	reentSess, err := reentrantSrv.CreateSession(ctx, CreateSessionOptions{
		SessionID: "reent-1",
		Model:     "p/m2",
		HasModel:  true,
		Effort:    definitions.Set("high"),
	})
	if err != nil {
		t.Fatalf("CreateSession reent-1: %v", err)
	}
	defer func() { _ = reentSess.Close(ctx) }()

	_, outerErr := reentrantSrv.UpdateSurface(ctx, UpdateSurfacePatch{
		Providers:    narrowEffortsProv,
		HasProviders: true,
	})
	if !sawCandidateDefaults.Load() {
		t.Fatal("Custom BindingFallbackFn MUST receive candidate snapshot LiveDefaults during PhaseSurfaceUpdate")
	}
	if !errors.IsCode(innerErr, "reentrant-surface-update") {
		t.Fatalf("expected inner reentrant call to return 409 reentrant-surface-update, got %v", innerErr)
	}
	if !errors.IsCode(outerErr, "invalid-fallback-binding") {
		t.Fatalf("expected outer UpdateSurface to fail closed with 400 invalid-fallback-binding, got %v", outerErr)
	}
}

func TestUpdateSurfaceToolRetirementAndBroadcasts(t *testing.T) {
	ctx := t.Context()
	srv, err := CreateAgentServer(ctx, baseServerOptions(t, t.TempDir()))
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(ctx) }()

	sess, err := srv.CreateSession(ctx, CreateSessionOptions{SessionID: "s-watch"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	defer func() { _ = sess.Close(ctx) }()

	// Also create an ephemeral child conversation (allowedSkills: ["domain/*"]) to verify
	// skills_changed broadcasts across ALL unclosed conversations including ephemeral!
	if _, err := sess.Conversations().Create(ctx, session.CreateConversationOptions{
		ConversationID: "eph-child",
		ParentID:       "main",
		ProfileID:      "ephemeral_worker",
	}); err != nil {
		t.Fatalf("Create ephemeral child: %v", err)
	}

	ws, err := sess.Watch(ctx, session.WatchOptions{})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = ws.Close() }()
	// Consume initial snapshot frame.
	if _, err := ws.Next(ctx); err != nil {
		t.Fatalf("initial snapshot: %v", err)
	}

	// 1. Callback-only hot swap on echo_tool: hold an in-flight lease on old execToken.
	oldToken := srv.surfaceSnapshot().ToolExecToken("echo_tool")
	lease := srv.inFlightTools.Register("echo_tool", oldToken)

	resSwap, err := srv.UpdateSurface(ctx, UpdateSurfacePatch{
		RegisteredTools:    []*definitions.ToolDefinition{mustDefineEchoTool(t, "echo_tool", "v2")},
		HasRegisteredTools: true,
	})
	if err != nil {
		t.Fatalf("callback-only UpdateSurface: %v", err)
	}
	if resSwap.Changed || resSwap.Generation != 1 {
		t.Fatalf("callback-only swap must keep changed=false and generation=1, got %+v", resSwap)
	}
	select {
	case <-resSwap.Retired:
		t.Fatal("Retired channel must NOT close while old in-flight lease is active")
	default:
	}
	lease.Release()
	select {
	case <-resSwap.Retired:
	case <-time.After(2 * time.Second):
		t.Fatal("Retired channel must close immediately once old lease releases")
	}

	// 2. Declarative dynamic toolGroup injection + skills update broadcasts `tools_changed` & `skills_changed`!
	boolTrue := true
	ghTool := mustDefineEchoTool(t, "ext_gh_pr", "gh")
	ghTool.Group = "ext:github"
	resDecl, err := srv.UpdateSurface(ctx, UpdateSurfacePatch{
		ToolGroups: map[string]*definitions.ToolGroupUpdate{
			"ext:github": {
				Tools:    []*definitions.ToolDefinition{ghTool},
				Kind:     "mcp",
				Delivery: definitions.ToolDeliveryEager,
				Enabled:  &boolTrue,
			},
		},
		HasToolGroups: true,
		Skills: []definitions.SkillDefinition{
			{ID: "domain/z", Name: "Z", Description: "Desc Z", Body: "Body Z"},
			{ID: "domain/a", Name: "A", Description: "Desc A", Body: "Body A"},
		},
		HasSkills: true,
	})
	if err != nil {
		t.Fatalf("declarative UpdateSurface: %v", err)
	}
	if !resDecl.Changed || resDecl.Generation != 2 {
		t.Fatalf("expected changed=true generation=2, got %+v", resDecl)
	}

	// Collect emitted watch events: expect tools_changed for main AND skills_changed for BOTH main & eph-child (ASCII-sorted)!
	sawToolsMain := false
	skillsByCID := make(map[string][]string)
	deadlineCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	for len(skillsByCID) < 2 || !sawToolsMain {
		ev, nextErr := ws.Next(deadlineCtx)
		if nextErr != nil {
			t.Fatalf("Watch.Next failed (sawToolsMain=%v, skillsByCID=%v): %v", sawToolsMain, skillsByCID, nextErr)
		}
		evType, _ := ev["type"].(string)
		cid, _ := ev["conversationId"].(string)
		switch evType {
		case observation.WatchEventTypeToolsChanged:
			if cid == "main" {
				sawToolsMain = true
			}
		case observation.WatchEventTypeSkillsChanged:
			var added []string
			switch arr := ev["addedSkills"].(type) {
			case []string:
				added = arr
			case []any:
				for _, x := range arr {
					if s, ok := x.(string); ok {
						added = append(added, s)
					}
				}
			}
			skillsByCID[cid] = added
		}
	}

	wantAdded := []string{"domain/a", "domain/z"}
	for _, cid := range []string{"main", "eph-child"} {
		if !slices.Equal(skillsByCID[cid], wantAdded) {
			t.Fatalf("cid=%s expected ASCII-sorted addedSkills %v, got %v", cid, wantAdded, skillsByCID[cid])
		}
	}
}

func TestSkillLoaderBindingLiveReloadGuardAndOrderlyClose(t *testing.T) {
	ctx := t.Context()
	skillsRoot := t.TempDir()
	skillDir := filepath.Join(skillsRoot, "domain", "alpha")
	if err := os.MkdirAll(skillDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(skillDir, "SKILL.md"), []byte("---\nname: alpha\ndescription: Alpha v1\n---\nBody v1\n"), 0o600); err != nil {
		t.Fatalf("WriteFile v1: %v", err)
	}

	pollMS := uint64(50)
	debounceMS := uint64(50)
	loader, err := surface.CreateSkillLoader(surface.SkillLoaderOptions{
		Roots: []string{skillsRoot},
		Watch: surface.SkillWatchOptions{
			Enabled:        true,
			PollIntervalMS: &pollMS,
			DebounceMS:     &debounceMS,
		},
	})
	if err != nil {
		t.Fatalf("CreateSkillLoader: %v", err)
	}
	defer func() { _ = loader.Close(ctx) }()

	opts := baseServerOptions(t, t.TempDir())
	opts.SkillLoader = loader
	srv, err := CreateAgentServer(ctx, opts)
	if err != nil {
		t.Fatalf("CreateAgentServer with SkillLoader: %v", err)
	}

	// Second server binding the same SkillLoader -> 400 invalid-server-config (loader-already-bound).
	optsDup := baseServerOptions(t, t.TempDir())
	optsDup.SkillLoader = loader
	if _, err := CreateAgentServer(ctx, optsDup); !errors.IsCode(err, "invalid-server-config") {
		t.Fatalf("expected 400 invalid-server-config for double-bound SkillLoader, got %v", err)
	}

	// Initial generation-1 snapshot already reflects live SkillLoader skills.
	skills, err := srv.ListSkills("")
	if err != nil || len(skills) != 1 || skills[0].ID != "domain/alpha" {
		t.Fatalf("expected initial domain/alpha skill, got %+v err=%v", skills, err)
	}

	// External UpdateSurface patching Skills -> 409 skill-loader-managed!
	if _, err := srv.UpdateSurface(ctx, UpdateSurfacePatch{
		Skills:    []definitions.SkillDefinition{},
		HasSkills: true,
	}); !errors.IsCode(err, "skill-loader-managed") {
		t.Fatalf("expected 409 skill-loader-managed, got %v", err)
	}

	// Non-skill UpdateSurface succeeds while preserving SkillLoader skills!
	resWS, err := srv.UpdateSurface(ctx, UpdateSurfacePatch{
		WorkspaceInstructions: definitions.Set("Updated workspace guidance"),
	})
	if err != nil || !resWS.Changed || resWS.Generation != 2 {
		t.Fatalf("non-skill UpdateSurface should succeed, got %+v err=%v", resWS, err)
	}

	// Open a session and watch for live reload skills_changed!
	sess, err := srv.CreateSession(ctx, CreateSessionOptions{SessionID: "s-skill"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	ws, err := sess.Watch(ctx, session.WatchOptions{})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = ws.Close() }()
	_, _ = ws.Next(ctx) // snapshot

	// Add a second skill on disk and trigger Reload (and/or watcher).
	betaDir := filepath.Join(skillsRoot, "domain", "beta")
	if err := os.MkdirAll(betaDir, 0o700); err != nil {
		t.Fatalf("MkdirAll beta: %v", err)
	}
	if err := os.WriteFile(filepath.Join(betaDir, "SKILL.md"), []byte("---\nname: beta\ndescription: Beta v1\n---\nBeta body\n"), 0o600); err != nil {
		t.Fatalf("WriteFile beta: %v", err)
	}
	reloadRes, err := loader.Reload(ctx)
	if err != nil {
		t.Fatalf("loader.Reload: %v", err)
	}
	if !reloadRes.Changed || reloadRes.Generation == nil || *reloadRes.Generation < 3 {
		t.Fatalf("expected changed reload pushing generation >= 3, got %+v", reloadRes)
	}

	// Confirm server reflects BOTH domain/alpha and domain/beta.
	skills2, err := srv.ListSkills("domain/")
	if err != nil || len(skills2) != 2 {
		t.Fatalf("expected 2 skills after reload, got %+v err=%v", skills2, err)
	}

	// Wait for skills_changed event on WatchStream.
	evCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	sawSkillsChanged := false
	for !sawSkillsChanged {
		ev, err := ws.Next(evCtx)
		if err != nil {
			t.Fatalf("Watch.Next waiting for skills_changed: %v", err)
		}
		if ev["type"] == observation.WatchEventTypeSkillsChanged {
			sawSkillsChanged = true
		}
	}

	// Orderly Close: unbinds & stops SkillLoader watcher first, closes open sessions, releases volume lock.
	if err := srv.Close(ctx); err != nil {
		t.Fatalf("srv.Close: %v", err)
	}

	// Subsequent standalone loader.Reload MUST succeed without writing to closed server!
	if _, err := loader.Reload(ctx); err != nil {
		t.Fatalf("standalone loader.Reload after server.Close must succeed, got %v", err)
	}
}

func TestConcurrentUpdateSurfaceAndSessionLifecycleRace(t *testing.T) {
	ctx := t.Context()
	srv, err := CreateAgentServer(ctx, baseServerOptions(t, t.TempDir()))
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(ctx) }()

	seed, err := srv.CreateSession(ctx, CreateSessionOptions{SessionID: "race-seed"})
	if err != nil {
		t.Fatalf("CreateSession race-seed: %v", err)
	}
	_ = seed.Close(ctx)

	var wg sync.WaitGroup
	// Concurrent UpdateSurface writers (purely additive workspace instructions).
	for i := range 6 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, uErr := srv.UpdateSurface(ctx, UpdateSurfacePatch{
				WorkspaceInstructions: definitions.Set("guidance-" + string(rune('a'+idx))),
			})
			if uErr != nil {
				t.Errorf("UpdateSurface[%d]: %v", idx, uErr)
			}
		}(i)
	}
	// Concurrent OpenSession + ListSessionSummaries + InspectSession readers.
	for i := range 6 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if idx%2 == 0 {
				if _, oErr := srv.OpenSession(ctx, "race-seed", OpenSessionOptions{}); oErr != nil {
					t.Errorf("OpenSession[%d]: %v", idx, oErr)
				}
			} else {
				if _, lErr := srv.ListSessionSummaries(ctx); lErr != nil {
					t.Errorf("ListSessionSummaries[%d]: %v", idx, lErr)
				}
				if ins, iErr := srv.InspectSession(ctx, "race-seed"); iErr != nil {
					t.Errorf("InspectSession[%d]: %v", idx, iErr)
				} else {
					_ = ins.Close()
				}
			}
		}(i)
	}
	wg.Wait()
}

type boundMethodToolRunner struct {
	tag string
}

func (r *boundMethodToolRunner) Run(_ context.Context, _ any, _ definitions.ToolContext) (any, error) {
	return map[string]any{"tag": r.tag}, nil
}

type boundMethodSettleChecker struct {
	tag string
}

func (c *boundMethodSettleChecker) Check(_ context.Context, _ definitions.TurnSettleContext) (definitions.SettleDecision, error) {
	return definitions.SettleDecision{Action: definitions.SettleActionContinue, Feedback: c.tag}, nil
}

func TestUpdateSurfaceBoundMethodToolAndProfileCallbacksAndRetiredAcrossWorkspaceUpdate(t *testing.T) {
	ctx := t.Context()

	r1 := &boundMethodToolRunner{tag: "receiver-v1"}
	r2 := &boundMethodToolRunner{tag: "receiver-v2"}
	s1 := &boundMethodSettleChecker{tag: "settle-v1"}
	s2 := &boundMethodSettleChecker{tag: "settle-v2"}

	// Reuse the EXACT same *ToolDefinition and *ProfileDefinition struct pointers across updates!
	reusedTool, err := definitions.DefineTool(definitions.ToolOptions{
		Name:        "bound_tool",
		Description: "Bound method tool",
		Parameters:  map[string]any{"type": "object"},
		Execute:     r1.Run,
	})
	if err != nil {
		t.Fatalf("DefineTool: %v", err)
	}
	reusedProf, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID:           "root",
		Instructions: "Root profile",
		Models: definitions.ProfileModelsOptions{
			Default: "p/m1",
			Allowed: []string{"p/m1"},
		},
		Tools:     []string{"bound_tool"},
		Retention: definitions.RetentionPersistent,
		Completion: definitions.CompletionPolicy{
			Mode:           definitions.CompletionModeOpen,
			OnBeforeSettle: s1.Check,
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	opts := baseServerOptions(t, t.TempDir())
	opts.Profiles = []*definitions.ProfileDefinition{reusedProf}
	opts.RegisteredTools = []*definitions.ToolDefinition{reusedTool}
	srv, err := CreateAgentServer(ctx, opts)
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	// Hold an in-flight lease on V1's execToken.
	v1Token := srv.surfaceSnapshot().ToolExecToken("bound_tool")
	leaseV1 := srv.inFlightTools.Register("bound_tool", v1Token)

	// 1. Intervening unrelated WorkspaceInstructions update MUST NOT retire V1 or change its execToken!
	resWS, err := srv.UpdateSurface(ctx, UpdateSurfacePatch{
		WorkspaceInstructions: definitions.Set("intervening workspace guidance"),
	})
	if err != nil {
		t.Fatalf("WorkspaceInstructions UpdateSurface: %v", err)
	}
	if !resWS.Changed || resWS.Generation != 2 {
		t.Fatalf("WorkspaceInstructions res = %+v, want Changed=true Generation=2", resWS)
	}
	select {
	case <-resWS.Retired:
	case <-time.After(time.Second):
		t.Fatal("unrelated WorkspaceInstructions update must NOT wait on carried-over tool lease")
	}
	if gotTok := srv.surfaceSnapshot().ToolExecToken("bound_tool"); gotTok != v1Token {
		t.Fatalf("unrelated WorkspaceInstructions changed execToken from %d to %d", v1Token, gotTok)
	}

	// 2. Mutate the SAME *ToolDefinition struct pointer to swap bound method Execute = r2.Run
	//    (identical code PC AND identical sourcePtr!) and pass in UpdateSurface.
	reusedTool.Execute = r2.Run
	resToolSwap, err := srv.UpdateSurface(ctx, UpdateSurfacePatch{
		RegisteredTools:    []*definitions.ToolDefinition{reusedTool},
		HasRegisteredTools: true,
	})
	if err != nil {
		t.Fatalf("bound-method tool UpdateSurface: %v", err)
	}
	if resToolSwap.Changed || resToolSwap.Generation != 2 {
		t.Fatalf("bound-method tool swap must keep Changed=false Generation=2, got %+v", resToolSwap)
	}

	// Verify live snapshot now invokes r2.Run (NOT r1.Run)!
	out, err := srv.surfaceSnapshot().RegisteredTools["bound_tool"].Execute(ctx, nil, definitions.ToolContext{})
	if err != nil {
		t.Fatalf("Execute swapped bound_tool: %v", err)
	}
	if m, _ := out.(map[string]any); m["tag"] != "receiver-v2" {
		t.Fatalf("swapped bound_tool executed %#v, want receiver-v2", out)
	}

	// Verify Retired STILL waits for V1's in-flight lease across the intervening WorkspaceInstructions update!
	select {
	case <-resToolSwap.Retired:
		t.Fatal("Retired closed prematurely while V1 in-flight lease was still held")
	default:
	}
	leaseV1.Release()
	select {
	case <-resToolSwap.Retired:
	case <-time.After(2 * time.Second):
		t.Fatal("Retired did not close after V1 lease released")
	}

	// 3. Mutate the SAME *ProfileDefinition struct pointer to swap bound method OnBeforeSettle = s2.Check.
	reusedProf.Completion.OnBeforeSettle = s2.Check
	resProfSwap, err := srv.UpdateSurface(ctx, UpdateSurfacePatch{
		Profiles:    []*definitions.ProfileDefinition{reusedProf},
		HasProfiles: true,
	})
	if err != nil {
		t.Fatalf("bound-method profile UpdateSurface: %v", err)
	}
	if resProfSwap.Changed || resProfSwap.Generation != 2 {
		t.Fatalf("bound-method profile swap must keep Changed=false Generation=2, got %+v", resProfSwap)
	}
	dec, err := srv.surfaceSnapshot().ProfileMap["root"].Completion.OnBeforeSettle(ctx, definitions.TurnSettleContext{})
	if err != nil || dec.Feedback != "settle-v2" {
		t.Fatalf("swapped OnBeforeSettle returned (%+v, %v), want settle-v2", dec, err)
	}
}
