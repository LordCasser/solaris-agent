package session

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/observation"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/sideband"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
)

func TestOverridesMemoryAndSessionScopesAndListTools6States(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{})

	stream, err := env.session.Watch(t.Context(), WatchOptions{ConversationID: "main"})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = stream.Close() }()
	_, _ = stream.Next(t.Context()) // consume snapshot

	// 1. Reentrancy guard inside commit callback rejects SetOverrides with 409 reentrant-surface-update!
	reentErr := env.session.Core().WithStateCtx(t.Context(), func(lockCtx context.Context, _ *host.SessionState) error {
		_, err := env.session.SetOverrides(lockCtx, surface.SessionOverridesPatch{
			Tools: map[string]surface.ToolOverrideState{"echo_tool": surface.ToolOverrideDisabled},
		})
		return err
	})
	assertServiceErr(t, reentErr, "reentrant-surface-update", 409)

	// 2. Apply Layer-2 persistent session override disabling `echo_tool`.
	ovSess, err := env.session.SetOverrides(t.Context(), surface.SessionOverridesPatch{
		Tools: map[string]surface.ToolOverrideState{"echo_tool": surface.ToolOverrideDisabled},
	}, SetOverridesOptions{Scope: surface.OverrideScopeSession})
	if err != nil {
		t.Fatalf("SetOverrides(session): %v", err)
	}
	if ovSess.Rev != 1 || ovSess.Effective.Tools["echo_tool"] != surface.ToolOverrideDisabled {
		t.Fatalf("unexpected session overrides view: %+v", ovSess)
	}

	// WatchStream MUST receive `tools_changed` with removedTools=["echo_tool"]!
	evCtx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	ev, err := stream.Next(evCtx)
	if err != nil {
		t.Fatalf("expected tools_changed watch event: %v", err)
	}
	if strField(ev, "type") != observation.WatchEventTypeToolsChanged {
		t.Fatalf("expected type=tools_changed, got %v", ev)
	}

	// ListTools reflects disabled echo_tool and deferred deferred_tool!
	entries, err := env.session.ListTools("main", nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	statusByName := make(map[string]definitions.ToolStatus, len(entries))
	for _, e := range entries {
		statusByName[e.Name] = e.Status
	}
	if statusByName["echo_tool"] != definitions.ToolStatusDisabledBySession {
		t.Fatalf("expected echo_tool status=disabled_by_session, got %q (all=%v)", statusByName["echo_tool"], statusByName)
	}
	if statusByName["deferred_tool"] != definitions.ToolStatusDeferred {
		t.Fatalf("expected deferred_tool status=deferred, got %q", statusByName["deferred_tool"])
	}

	// 3. Apply Layer-3 ephemeral memory override re-enabling `echo_tool` (memory > session).
	ovMem, err := env.session.SetOverrides(t.Context(), surface.SessionOverridesPatch{
		Tools: map[string]surface.ToolOverrideState{"echo_tool": surface.ToolOverrideEnabled},
	}, SetOverridesOptions{Scope: surface.OverrideScopeMemory})
	if err != nil {
		t.Fatalf("SetOverrides(memory): %v", err)
	}
	if ovMem.Rev != 2 || ovMem.Effective.Tools["echo_tool"] != surface.ToolOverrideEnabled {
		t.Fatalf("memory override must win over session override: %+v", ovMem)
	}

	entriesAfter, err := env.session.ListTools("main", nil)
	if err != nil {
		t.Fatalf("ListTools after memory enable: %v", err)
	}
	for _, e := range entriesAfter {
		if e.Name == "echo_tool" && e.Status != definitions.ToolStatusActive {
			t.Fatalf("expected echo_tool re-enabled (active) via memory override, got %q", e.Status)
		}
	}
}

func TestUpdateLimitsValidationAndColdReopenPersistence(t *testing.T) {
	cap100 := uint64(100)
	env := newTestSessionEnv(t, testSessionOpts{maxSessionTokens: &cap100})

	// 1. Rejects unknown / non-scalar key (modelRetry) with 400 invalid-limits!
	_, err := env.session.UpdateLimits(t.Context(), map[string]any{
		"modelRetry": map[string]any{"maxAttempts": 3},
	})
	assertServiceErr(t, err, "invalid-limits", 400)

	// 2. Rejects null on all keys EXCEPT maxSessionTokens!
	_, err = env.session.UpdateLimits(t.Context(), map[string]any{
		"maxTurnSteps": nil,
	})
	assertServiceErr(t, err, "invalid-limits", 400)

	// 3. Accepts explicit `maxSessionTokens: nil` + scalar `maxTurnSteps: 12`!
	lim, err := env.session.UpdateLimits(t.Context(), map[string]any{
		"maxSessionTokens": nil,
		"maxTurnSteps":     uint64(12),
	})
	if err != nil {
		t.Fatalf("UpdateLimits valid: %v", err)
	}
	if lim["maxSessionTokens"] != nil {
		t.Fatalf("expected maxSessionTokens=nil in receipt, got %v", lim["maxSessionTokens"])
	}

	// Verify EffectiveLimits sees explicit nil clearing profile cap!
	_ = env.session.Core().WithState(t.Context(), func(st *host.SessionState) error {
		prof, _ := env.session.Core().GetProfileLocked(st, "root")
		eff := st.EffectiveLimits(prof)
		if eff.MaxSessionTokens != nil {
			t.Fatalf("expected EffectiveLimits.MaxSessionTokens == nil, got %d", *eff.MaxSessionTokens)
		}
		if eff.MaxTurnSteps == nil || *eff.MaxTurnSteps != 12 {
			t.Fatalf("expected EffectiveLimits.MaxTurnSteps == 12, got %v", eff.MaxTurnSteps)
		}
		return nil
	})

	// Close & cold-reopen journal to verify explicit `maxSessionTokens: null` persists across cold reopen!
	if err := env.session.Close(t.Context()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopenedJ, err := storage.OpenJournal(env.journalPath, storage.JournalOpenOptions{
		SessionID:    env.sessionID,
		ArtifactsDir: env.artifactsDir,
		IndexDir:     env.indexDir,
	})
	if err != nil {
		t.Fatalf("reopen journal: %v", err)
	}
	reopenedSess, err := NewSession(SessionConfig{
		CoreConfig: host.SessionCoreConfig{
			SessionID:         env.sessionID,
			DataDir:           env.dir,
			ArtifactsDir:      env.artifactsDir,
			Journal:           reopenedJ,
			Surface:           env.surface,
			BindingFallback:   surface.DefaultBindingFallbackPolicy(),
			Protocol:          env.proto,
			ResolveCredential: func(context.Context, string) (string, error) { return "secret", nil },
			IsColdOpen:        true,
		},
	})
	if err != nil {
		t.Fatalf("NewSession cold reopen: %v", err)
	}
	t.Cleanup(func() { _ = reopenedSess.Close(context.Background()) })

	_ = reopenedSess.Core().WithState(t.Context(), func(st *host.SessionState) error {
		prof, _ := reopenedSess.Core().GetProfileLocked(st, "root")
		eff := st.EffectiveLimits(prof)
		if eff.MaxSessionTokens != nil {
			t.Fatalf("cold-reopened EffectiveLimits.MaxSessionTokens MUST remain nil, got %d", *eff.MaxSessionTokens)
		}
		return nil
	})
}

func TestUpdateMetadataMergePatchLimitsActiveDriftedAndZeroWatchEvents(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	env := newTestSessionEnv(t, testSessionOpts{
		handlers: []streamHandler{blockingStreamHandler(started, release, "done")},
	})

	stream, err := env.session.Watch(t.Context(), WatchOptions{})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = stream.Close() }()
	_, _ = stream.Next(t.Context()) // initial snapshot

	// 1. Set metadata with nested null preserved!
	md1, err := env.session.UpdateMetadata(t.Context(), map[string]any{
		"env":    "prod",
		"nested": map[string]any{"keepNull": nil, "v": 1},
	})
	if err != nil {
		t.Fatalf("UpdateMetadata 1: %v", err)
	}
	nestedMap := mapField(md1, "nested")
	if val, exists := nestedMap["keepNull"]; !exists || val != nil {
		t.Fatalf("nested null MUST be preserved verbatim, got %v", nestedMap)
	}

	// Zero WatchStream events emitted!
	noEvCtx, noEvCancel := context.WithTimeout(t.Context(), 40*time.Millisecond)
	defer noEvCancel()
	if ev, err := stream.Next(noEvCtx); err == nil {
		t.Fatalf("UpdateMetadata MUST emit ZERO watch events, got %v", ev)
	}

	// 2. Canonical no-op performs zero journal writes (commitSeq unchanged)!
	seqBefore := func() uint64 {
		var s uint64
		_ = env.session.Core().WithState(t.Context(), func(st *host.SessionState) error {
			s = st.Journal.Seq()
			return nil
		})
		return s
	}()
	if _, err := env.session.UpdateMetadata(t.Context(), map[string]any{"env": "prod"}); err != nil {
		t.Fatalf("UpdateMetadata noop: %v", err)
	}
	var seqAfter uint64
	_ = env.session.Core().WithState(t.Context(), func(st *host.SessionState) error {
		seqAfter = st.Journal.Seq()
		return nil
	})
	if seqAfter != seqBefore {
		t.Fatalf("canonical no-op UpdateMetadata must NOT write journal (%d -> %d)", seqBefore, seqAfter)
	}

	// 3. Rejects > 16_384 UTF-8 bytes with 400 invalid-input!
	_, err = env.session.UpdateMetadata(t.Context(), map[string]any{
		"huge": strings.Repeat("x", MaxSessionMetadataBytes+10),
	})
	assertServiceErr(t, err, "invalid-input", 400)

	// 4. Allowed during active turn!
	mainH, _ := env.session.Conversation("main")
	if _, err := mainH.Submit(t.Context(), "active turn"); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	<-started

	mdActive, err := env.session.UpdateMetadata(t.Context(), map[string]any{"duringTurn": true})
	if err != nil || mdActive["duringTurn"] != true {
		t.Fatalf("UpdateMetadata MUST succeed during active turn, got %v err=%v", mdActive, err)
	}
	close(release)
	if err := env.session.WhenIdle(t.Context()); err != nil {
		t.Fatalf("WhenIdle: %v", err)
	}

	// 5. Allowed on drifted/incompatible session AND top-level null deletes keys -> empty returns nil!
	env.session.SetColdOpenDrifted(true)
	st, unlock := env.session.LockStateRaw()
	st.Compatible = false
	unlock()

	mdEmpty, err := env.session.UpdateMetadata(t.Context(), map[string]any{
		"env":        nil,
		"nested":     nil,
		"duringTurn": nil,
	})
	if err != nil {
		t.Fatalf("UpdateMetadata delete all on drifted session: %v", err)
	}
	if mdEmpty != nil {
		t.Fatalf("empty resulting metadata MUST return nil (omitting session:meta.metadata), got %v", mdEmpty)
	}
}

func TestRewindSafePointsReintroducesEntityAndDelegationTombstones(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{})
	mainH, _ := env.session.Conversation("main")

	// ListSafePoints: limit == 0 -> 400 invalid-cursor; unknown branch -> 404 branch-not-found.
	zero := 0
	_, err := env.session.ListSafePoints(SafePointsOptions{Limit: &zero})
	assertServiceErr(t, err, "invalid-cursor", 400)
	_, err = env.session.ListSafePoints(SafePointsOptions{BranchID: "nonexistent-branch"})
	assertServiceErr(t, err, "branch-not-found", 404)

	// Run turn 1 -> emits a safe point; persist metadata + post-point delegation & subtree-close!
	if _, err := mainH.Submit(t.Context(), "turn one"); err != nil {
		t.Fatalf("Submit turn 1: %v", err)
	}
	if err := env.session.WhenIdle(t.Context()); err != nil {
		t.Fatalf("WhenIdle turn 1: %v", err)
	}

	pts, err := env.session.SafePoints("")
	if err != nil || len(pts) < 2 {
		t.Fatalf("expected >= 2 safe points (start + turn 1), got %+v err=%v", pts, err)
	}
	startPointID := pts[0].PointID

	// Preserve session-global metadata across rewind, while adding post-point child + delegation + subtree-close.
	if _, err := env.session.UpdateMetadata(t.Context(), map[string]any{"keepAcrossRewind": "yes"}); err != nil {
		t.Fatalf("UpdateMetadata: %v", err)
	}
	if _, err := env.session.Conversations().Create(t.Context(), CreateConversationOptions{
		ConversationID: "post_child",
		ParentID:       "main",
		ProfileID:      "worker",
	}); err != nil {
		t.Fatalf("Create post_child: %v", err)
	}
	if err := env.session.Core().WithState(t.Context(), func(st *host.SessionState) error {
		_, err := env.session.Core().CommitWithTimelineLocked(st, []storage.Change{
			{
				ID: records.DelegationKey("del-post-1"),
				Value: map[string]any{
					"delegationRef":           "del-post-1",
					"delegatorConversationId": "main",
					"targetConversationId":    "post_child",
					"status":                  string(records.DelegationStatusCompleted),
				},
			},
			{
				ID: records.SubtreeCloseKey("post_child"),
				Value: records.SubtreeCloseRecord{
					TargetConversationID: "post_child",
					Status:               records.SubtreeCloseCompleted,
					StartedAt:            "2026-01-01T00:00:00.000Z",
					CompletedAt:          "2026-01-01T00:00:01.000Z",
				},
			},
		}, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("commit post-point delegation/subtree-close: %v", err)
	}

	// Invalid operationId -> 400 invalid-request-id.
	_, err = env.session.Rewind(t.Context(), RewindOptions{
		PointID:     startPointID,
		OperationID: "bad op id!",
	})
	assertServiceErr(t, err, "invalid-request-id", 400)

	// Stale expectedHead -> 409 stale-branch.
	_, err = env.session.Rewind(t.Context(), RewindOptions{
		PointID:      startPointID,
		ExpectedHead: &ExpectedHead{BranchID: "branch-main", Head: "wrong-head"},
	})
	assertServiceErr(t, err, "stale-branch", 409)

	// Capture live head for CAS and perform idempotent rewind with operationId.
	viewBefore, _ := env.session.View()
	expHead := &ExpectedHead{BranchID: viewBefore.Branch.BranchID, Head: viewBefore.Branch.Head}

	rewRes, err := env.session.Rewind(t.Context(), RewindOptions{
		PointID:      startPointID,
		ExpectedHead: expHead,
		OperationID:  "op-rewind-1",
	})
	if err != nil {
		t.Fatalf("Rewind: %v", err)
	}
	if rewRes.Replayed || rewRes.BranchID == viewBefore.Branch.BranchID {
		t.Fatalf("expected new branch on rewind, got %+v", rewRes)
	}

	// Replay SAME operationId even though current branch head has moved -> Replayed=true (BEFORE CAS)!
	rewReplay, err := env.session.Rewind(t.Context(), RewindOptions{
		PointID:      startPointID,
		ExpectedHead: expHead,
		OperationID:  "op-rewind-1",
	})
	if err != nil || !rewReplay.Replayed || rewReplay.BranchID != rewRes.BranchID {
		t.Fatalf("expected idempotent rewind replay before CAS, got %+v err=%v", rewReplay, err)
	}

	// Conflicting operationId -> 409 request-id-conflict!
	_, err = env.session.Rewind(t.Context(), RewindOptions{
		PointID:     pts[1].PointID,
		OperationID: "op-rewind-1",
	})
	assertServiceErr(t, err, "request-id-conflict", 409)

	// Verify post-point delegation:*, subtree-close:*, post_child tombstoned AND live metadata preserved!
	_ = env.session.Core().WithState(t.Context(), func(st *host.SessionState) error {
		ws := st.Journal.WorkingSet()
		if st.GetConversation("post_child") != nil {
			t.Fatal("post_child MUST be tombstoned after rewind")
		}
		if ws[records.DelegationKey("del-post-1")] != nil {
			t.Fatal("post-point delegation:* MUST be tombstoned after rewind")
		}
		if ws[records.SubtreeCloseKey("post_child")] != nil {
			t.Fatal("post-point subtree-close:* MUST be tombstoned after rewind")
		}
		meta := mapField(ws, records.SessionMetaKey)
		if strField(mapField(meta, "metadata"), "keepAcrossRewind") != "yes" {
			t.Fatalf("session:meta.metadata MUST be preserved across rewind, got %v", meta)
		}
		return nil
	})
}

func TestRebindMaterializesFallbackClearsColdOpenDrifted(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{})

	// Switch main to p/m2, then close and cold-reopen with a new surface where p/m2 was removed
	// while p/m1 remains default -> DefaultBindingFallbackPolicy falls back to p/m1!
	mainH, _ := env.session.Conversation("main")
	if _, err := mainH.Configure(t.Context(), ConfigureConversationPatch{Model: "p/m2"}); err != nil {
		t.Fatalf("Configure p/m2: %v", err)
	}
	if err := env.session.Close(t.Context()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Build surface where p/m2 is removed (only p/m1 exists).
	rootProf, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID:           "root",
		Instructions: "Root system instructions.",
		Models: definitions.ProfileModelsOptions{
			Default: "p/m1",
			Allowed: []string{"p/m1"},
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile root: %v", err)
	}
	driftedSnap, err := surface.BuildSurfaceSnapshot(surface.BuildSurfaceOptions{
		Generation: 2,
		Providers: []map[string]any{{
			"id":      "p",
			"type":    "chat-completions",
			"baseUrl": "https://example.invalid/v1",
			"auth":    map[string]any{"scheme": "bearer", "credentialRef": "api-key"},
			"models": []any{map[string]any{
				"id":               "m1",
				"contextTokens":    uint64(32_768),
				"maxOutputTokens":  uint64(2_048),
				"reasoningEfforts": []any{"low", "medium"},
			}},
		}},
		Profiles: []*definitions.ProfileDefinition{rootProf},
	})
	if err != nil {
		t.Fatalf("BuildSurfaceSnapshot drifted: %v", err)
	}

	j2, err := storage.OpenJournal(env.journalPath, storage.JournalOpenOptions{
		SessionID:    env.sessionID,
		ArtifactsDir: env.artifactsDir,
		IndexDir:     env.indexDir,
	})
	if err != nil {
		t.Fatalf("OpenJournal cold: %v", err)
	}
	sess2, err := NewSession(SessionConfig{
		CoreConfig: host.SessionCoreConfig{
			SessionID:         env.sessionID,
			DataDir:           env.dir,
			ArtifactsDir:      env.artifactsDir,
			Journal:           j2,
			Surface:           driftedSnap,
			BindingFallback:   surface.DefaultBindingFallbackPolicy(),
			Protocol:          env.proto,
			ResolveCredential: func(context.Context, string) (string, error) { return "secret", nil },
			IsColdOpen:        true,
		},
	})
	if err != nil {
		t.Fatalf("NewSession cold drifted: %v", err)
	}
	t.Cleanup(func() { _ = sess2.Close(context.Background()) })

	if !sess2.IsColdOpenDrifted() {
		t.Fatal("expected IsColdOpenDrifted() == true on cold open after surface change")
	}

	viewDrifted, _ := sess2.View()
	headBefore := viewDrifted.Branch.Head

	// Subscribe to WatchStream to observe `conversation_binding` with `fallbackReason`!
	wsStream, err := sess2.Watch(t.Context(), WatchOptions{ConversationID: "main"})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = wsStream.Close() }()
	_, _ = wsStream.Next(t.Context()) // initial snapshot

	// Wrong ExpectedCommitSeq -> 409 stale-branch; wrong ExpectedHash -> 409 implementation-mismatch!
	wrongSeq := uint64(99999)
	_, err = sess2.Rebind(t.Context(), RebindOptions{ExpectedCommitSeq: &wrongSeq})
	assertServiceErr(t, err, "stale-branch", 409)
	_, err = sess2.Rebind(t.Context(), RebindOptions{ExpectedHash: "deadbeef"})
	assertServiceErr(t, err, "implementation-mismatch", 409)

	// Rebind materializes p/m1 fallback onto `main`, advances branch head, clears ColdOpenDrifted!
	status, err := sess2.Rebind(t.Context(), RebindOptions{})
	if err != nil {
		t.Fatalf("Rebind: %v", err)
	}
	if !status.Compatible || sess2.IsColdOpenDrifted() {
		t.Fatalf("expected compatible=true and coldOpenDrifted=false after Rebind; status=%+v drifted=%v", status, sess2.IsColdOpenDrifted())
	}

	viewAfter, _ := sess2.View()
	if viewAfter.Branch.Head == headBefore {
		t.Fatal("Rebind materializing conversation fallback MUST advance active branch head node")
	}

	// Verify `conversation_binding` WatchEvent carries `fallbackReason`!
	evCtx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	ev, err := wsStream.Next(evCtx)
	if err != nil {
		t.Fatalf("expected conversation_binding watch event: %v", err)
	}
	if strField(ev, "type") != observation.WatchEventTypeConversationBinding || strField(ev, "fallbackReason") == "" {
		t.Fatalf("expected conversation_binding with fallbackReason, got %v", ev)
	}
}

func TestSessionInspectorLockFree11FieldViewAndClose503(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{
		acquireLock: true,
		initialMeta: map[string]any{"tag": "inspect-me"},
	})
	mainH, _ := env.session.Conversation("main")
	if _, err := mainH.Submit(t.Context(), "hello inspector"); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if err := env.session.WhenIdle(t.Context()); err != nil {
		t.Fatalf("WhenIdle: %v", err)
	}

	// Open lock-free SessionInspector WHILE live Session still holds VolumeLock!
	ins, err := OpenSessionInspector(env.sessionID, env.journalPath, env.indexDir, env.artifactsDir)
	if err != nil {
		t.Fatalf("OpenSessionInspector while live session open: %v", err)
	}

	view, err := ins.View()
	if err != nil {
		t.Fatalf("Inspector.View: %v", err)
	}
	viewMap := view.ToMap()
	if len(viewMap) != 11 {
		t.Fatalf("Inspector.View MUST have exact 11 fields, got %d: %v", len(viewMap), viewMap)
	}
	if _, hasImpl := viewMap["implementation"]; hasImpl {
		t.Fatal("Inspector.View MUST omit `implementation`")
	}
	if strField(viewMap, "sessionId") != env.sessionID {
		t.Fatalf("unexpected sessionId: %v", viewMap["sessionId"])
	}

	convs, err := ins.Conversations()
	if err != nil || len(convs) != 1 {
		t.Fatalf("Inspector.Conversations: got %d err=%v", len(convs), err)
	}
	branches, err := ins.Branches()
	if err != nil || len(branches) != 1 {
		t.Fatalf("Inspector.Branches: got %d err=%v", len(branches), err)
	}
	turns, err := ins.Turns("main")
	if err != nil || len(turns) != 1 {
		t.Fatalf("Inspector.Turns: got %d err=%v", len(turns), err)
	}
	page, err := ins.MessagesPage(observation.MessagesPageLatest(10), observation.MessagesPageOptions{ConversationID: "main"})
	if err != nil || len(page.Items) < 2 {
		t.Fatalf("Inspector.MessagesPage: got %+v err=%v", page, err)
	}
	summaries, err := ins.MessageSummaries(observation.MessageSummariesOptions{ConversationID: "main"})
	if err != nil || len(summaries.Items) < 2 {
		t.Fatalf("Inspector.MessageSummaries: got %+v err=%v", summaries, err)
	}
	spPage, err := ins.ListSafePoints(SafePointsOptions{})
	if err != nil || len(spPage.Items) < 2 {
		t.Fatalf("Inspector.ListSafePoints: got %+v err=%v", spPage, err)
	}
	usage, err := ins.Usage()
	if err != nil || usage.Totals.Tokens.Input.Observed == nil || *usage.Totals.Tokens.Input.Observed == 0 {
		t.Fatalf("Inspector.Usage: got %+v err=%v", usage, err)
	}

	// Idempotent Close().
	if err := ins.Close(); err != nil {
		t.Fatalf("Inspector.Close 1: %v", err)
	}
	if err := ins.Close(); err != nil {
		t.Fatalf("Inspector.Close 2 (idempotent): %v", err)
	}

	// After Close(), ALL query methods MUST return 503 session-closed!
	_, err = ins.View()
	assertServiceErr(t, err, "session-closed", 503)
	_, err = ins.Conversations()
	assertServiceErr(t, err, "session-closed", 503)
	_, err = ins.Branches()
	assertServiceErr(t, err, "session-closed", 503)
	_, err = ins.Turns("main")
	assertServiceErr(t, err, "session-closed", 503)
	_, err = ins.MessagesPage(observation.MessagesPageLatest(5), observation.MessagesPageOptions{})
	assertServiceErr(t, err, "session-closed", 503)
	_, err = ins.MessageSummaries(observation.MessageSummariesOptions{})
	assertServiceErr(t, err, "session-closed", 503)
	_, err = ins.ToolFacts("main")
	assertServiceErr(t, err, "session-closed", 503)
	_, err = ins.Usage()
	assertServiceErr(t, err, "session-closed", 503)
	_, err = ins.ListSafePoints(SafePointsOptions{})
	assertServiceErr(t, err, "session-closed", 503)
}

func TestRewindReintroducesEntityGuardAndClosedImmutability(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{})
	mainH, _ := env.session.Conversation("main")

	// Bind main to p/m2 and emit a safe point `pt_m2`.
	if _, err := mainH.Configure(t.Context(), ConfigureConversationPatch{Model: "p/m2"}); err != nil {
		t.Fatalf("Configure p/m2: %v", err)
	}
	ptsAfterM2, err := env.session.SafePoints("")
	if err != nil || len(ptsAfterM2) < 2 {
		t.Fatalf("expected safe point after Configure p/m2, got %+v err=%v", ptsAfterM2, err)
	}
	ptM2 := ptsAfterM2[len(ptsAfterM2)-1].PointID

	// Switch main back to p/m1 so live branch only covers p/m1 (and root default p/m1).
	if _, err := mainH.Configure(t.Context(), ConfigureConversationPatch{Model: "p/m1"}); err != nil {
		t.Fatalf("Configure p/m1: %v", err)
	}

	// Drift p/m2's contextTokens in a new HostSurfaceSnapshot (changing p/m2's hash while keeping p/m1 identical).
	driftedSnap := buildTestSurface(t, testSessionOpts{})
	// Mutate m2 contextTokens inside a freshly built surface snapshot.
	driftedProviders := []map[string]any{{
		"id":      "p",
		"type":    "chat-completions",
		"baseUrl": "https://example.invalid/v1",
		"auth":    map[string]any{"scheme": "bearer", "credentialRef": "api-key"},
		"models": []any{
			map[string]any{
				"id":               "m1",
				"contextTokens":    uint64(32_768),
				"maxOutputTokens":  uint64(2_048),
				"reasoningEfforts": []any{"low", "medium"},
				"inputModalities":  []any{"text", "image"},
			},
			map[string]any{
				"id":               "m2",
				"contextTokens":    uint64(99_999), // changed -> drifts hash whenever p/m2 is reintroduced!
				"maxOutputTokens":  uint64(4_096),
				"reasoningEfforts": []any{"low", "medium", "high"},
				"inputModalities":  []any{"text", "image"},
			},
			map[string]any{
				"id":              "m3",
				"contextTokens":   uint64(32_768),
				"maxOutputTokens": uint64(1_024),
			},
		},
	}}
	profilesList := make([]*definitions.ProfileDefinition, 0, len(driftedSnap.ProfileMap))
	for _, p := range driftedSnap.ProfileMap {
		profilesList = append(profilesList, p)
	}
	toolsList := make([]*definitions.ToolDefinition, 0, len(driftedSnap.CoreTools))
	for _, td := range driftedSnap.CoreTools {
		toolsList = append(toolsList, td)
	}
	newSnap, err := surface.BuildSurfaceSnapshot(surface.BuildSurfaceOptions{
		Generation:      2,
		Providers:       driftedProviders,
		Profiles:        profilesList,
		RegisteredTools: toolsList,
		Skills: []definitions.SkillDefinition{
			{ID: "sk_a", Name: "Skill A", Description: "Skill A desc", Body: "Skill A body"},
			{ID: "sk_b", Name: "Skill B", Description: "Skill B desc", Body: "Skill B body"},
		},
	})
	if err != nil {
		t.Fatalf("BuildSurfaceSnapshot newSnap: %v", err)
	}

	// Install newSnap on live session -> still compatible because active branch only uses p/m1!
	st, unlock := env.session.LockStateRaw()
	err = env.session.ApplySurfaceUpdateResultLocked(st, newSnap, nil, nil)
	unlock()
	if err != nil {
		t.Fatalf("ApplySurfaceUpdateResultLocked: %v", err)
	}
	viewLive, _ := env.session.View()
	if !viewLive.Compatible {
		t.Fatalf("live session using only p/m1 should remain compatible, got %+v", viewLive.Implementation)
	}

	// Rewinding back to ptM2 reintroduces drifted entity p/m2 -> MUST fail 409 implementation-incompatible!
	_, err = env.session.Rewind(t.Context(), RewindOptions{PointID: ptM2})
	assertServiceErr(t, err, "implementation-incompatible", 409)
}

func TestDirectiveActiveInterruptPauseQueueFullAndUniversalCancelOnDrift(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	env := newTestSessionEnv(t, testSessionOpts{
		handlers: []streamHandler{blockingStreamHandler(started, release, "should-interrupt")},
	})

	// Limit maxQueuedInputs = 1.
	if _, err := env.session.UpdateLimits(t.Context(), map[string]any{"maxQueuedInputs": uint64(1)}); err != nil {
		t.Fatalf("UpdateLimits: %v", err)
	}

	mainH, _ := env.session.Conversation("main")
	if _, err := mainH.Submit(t.Context(), "turn running"); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	<-started

	// Queue 1 followUp -> succeeds.
	q1, err := mainH.Submit(t.Context(), "queued one")
	if err != nil || !q1.Queued {
		t.Fatalf("first queued followUp should succeed, got %+v err=%v", q1, err)
	}
	// 2nd queued followUp hits maxQueuedInputs=1 -> 429 queue-full!
	_, err = mainH.Submit(t.Context(), "queued two")
	assertServiceErr(t, err, "queue-full", 429)

	// Empty interrupt([]) aborts sampling immediately and pauses conversation (`user_interrupt`)!
	if _, err := mainH.Interrupt(t.Context(), InterruptOptions{}); err != nil {
		t.Fatalf("Interrupt([]): %v", err)
	}
	if err := mainH.WhenIdle(t.Context()); err != nil {
		t.Fatalf("WhenIdle after interrupt: %v", err)
	}
	snap, _ := mainH.Snapshot()
	if strField(snap, "lifecycle") != string(records.LifecyclePaused) || strField(snap, "pauseReason") != string(records.PauseReasonUserInterrupt) {
		t.Fatalf("expected paused(user_interrupt) after empty interrupt, got %v", snap)
	}

	// Mark session incompatible (drifted): universal cancel MUST still succeed!
	st, unlock := env.session.LockStateRaw()
	st.Compatible = false
	unlock()
	cancelRes, err := mainH.Cancel(t.Context())
	if err != nil || cancelRes.Lifecycle != string(records.LifecycleIdle) {
		t.Fatalf("universal cancel MUST succeed even on drifted session, got %+v err=%v", cancelRes, err)
	}
	_ = release
}

func TestRecoverProbeSkillsChangedAndCloseUnregisteredSync(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{
		acquireLock: true,
		handlers: []streamHandler{
			func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
				return textReplyStream(`{"ok":true,"score":7}`, 20, 10), nil
			},
		},
	})

	// 1. Probe with structured JSON output schema.
	mainH, _ := env.session.Conversation("main")
	probeRes, err := mainH.Probe(t.Context(), sideband.ProbeOptions{
		Prompt: "evaluate",
		OutputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"ok":    map[string]any{"type": "boolean"},
				"score": map[string]any{"type": "integer"},
			},
			"required": []any{"ok", "score"},
		},
	})
	if err != nil || probeRes == nil || probeRes.Output.ParsedOutput == nil {
		t.Fatalf("Probe: got %+v err=%v", probeRes, err)
	}

	// 2. ApplySurfaceUpdateResultLocked emits `skills_changed` when a new skill is added.
	wsStream, err := env.session.Watch(t.Context(), WatchOptions{ConversationID: "main"})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = wsStream.Close() }()
	_, _ = wsStream.Next(t.Context()) // initial snapshot

	st, unlock := env.session.LockStateRaw()
	beforeTools := env.session.CaptureToolWatchStatesLocked(st)
	beforeSkills := env.session.CaptureSkillWatchStatesLocked(st)
	profilesList := make([]*definitions.ProfileDefinition, 0, len(st.Surface.ProfileMap))
	for _, p := range st.Surface.ProfileMap {
		if p.ID == "root" {
			cp := *p
			cp.Knowledge = &definitions.KnowledgeOptions{AllowedSkills: []string{"sk_a", "sk_b", "sk_c"}}
			profilesList = append(profilesList, &cp)
		} else {
			profilesList = append(profilesList, p)
		}
	}
	toolsList := make([]*definitions.ToolDefinition, 0, len(st.Surface.CoreTools))
	for _, td := range st.Surface.CoreTools {
		toolsList = append(toolsList, td)
	}
	providersList := make([]map[string]any, 0, len(st.Surface.ProviderMap))
	for _, pv := range st.Surface.ProviderMap {
		providersList = append(providersList, pv)
	}
	nextSnap, snapErr := surface.BuildSurfaceSnapshot(surface.BuildSurfaceOptions{
		Generation:      2,
		Providers:       providersList,
		Profiles:        profilesList,
		RegisteredTools: toolsList,
		Skills: []definitions.SkillDefinition{
			{ID: "sk_a", Name: "Skill A", Description: "Skill A desc", Body: "Skill A body"},
			{ID: "sk_b", Name: "Skill B", Description: "Skill B desc", Body: "Skill B body"},
			{ID: "sk_c", Name: "Skill C", Description: "Skill C desc", Body: "Skill C body"},
		},
	})
	if snapErr != nil {
		unlock()
		t.Fatalf("BuildSurfaceSnapshot nextSnap: %v", snapErr)
	}
	applyErr := env.session.ApplySurfaceUpdateResultLocked(st, nextSnap, beforeTools, beforeSkills)
	unlock()
	if applyErr != nil {
		t.Fatalf("ApplySurfaceUpdateResultLocked: %v", applyErr)
	}

	evCtx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	ev, err := wsStream.Next(evCtx)
	if err != nil || strField(ev, "type") != observation.WatchEventTypeSkillsChanged {
		t.Fatalf("expected skills_changed event, got %v err=%v", ev, err)
	}

	// 3. RecoverSessionState on clean session succeeds and resyncs waitGraph.
	// First rebind since root profile's allowedSkills changed.
	if _, err := env.session.Rebind(t.Context(), RebindOptions{}); err != nil {
		t.Fatalf("Rebind: %v", err)
	}
	recRes, err := env.session.Recover(t.Context())
	if err != nil || !recRes.Compatible {
		t.Fatalf("Recover: got %+v err=%v", recRes, err)
	}

	// 4. OpenSessionInspectorFile works on an already-opened *os.File.
	f, err := os.Open(env.journalPath)
	if err != nil {
		t.Fatalf("os.Open journal: %v", err)
	}
	fi, _ := f.Stat()
	insFile, err := OpenSessionInspectorFile(env.sessionID, env.journalPath, f, uint64(fi.Size()), env.indexDir, env.artifactsDir)
	if err != nil {
		_ = f.Close()
		t.Fatalf("OpenSessionInspectorFile: %v", err)
	}
	vFile, err := insFile.View()
	if err != nil || vFile.SessionID != env.sessionID {
		t.Fatalf("insFile.View: got %+v err=%v", vFile, err)
	}
	_ = insFile.Close()

	// 5. CloseUnregisteredSync releases VolumeLock cleanly!
	envSync := newTestSessionEnv(t, testSessionOpts{sessionID: "sess-sync-close", acquireLock: true})
	if err := envSync.session.CloseUnregisteredSync(); err != nil {
		t.Fatalf("CloseUnregisteredSync: %v", err)
	}
	reLock, err := storage.AcquireLock(envSync.dir, "session.lock", storage.LockScopeSession, envSync.sessionID, false)
	if err != nil {
		t.Fatalf("expected VolumeLock released after CloseUnregisteredSync: %v", err)
	}
	_ = reLock.Release()
}

func TestP1_3_RewindAndRebindRejectUnfinishedJournalWorkBeforeRecover(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{sessionID: "sess-crash-rewind"})
	mainH, _ := env.session.Conversation("main")

	// Complete Turn 1 cleanly so we have a valid safe point to rewind to.
	if _, err := mainH.Submit(t.Context(), "turn one before crash"); err != nil {
		t.Fatalf("Submit turn 1: %v", err)
	}
	if err := env.session.WhenIdle(t.Context()); err != nil {
		t.Fatalf("WhenIdle turn 1: %v", err)
	}
	pts, err := env.session.SafePoints("")
	if err != nil || len(pts) < 2 {
		t.Fatalf("expected >= 2 safe points, got %+v err=%v", pts, err)
	}
	turn1PointID := pts[len(pts)-1].PointID

	// Simulate an abrupt process crash mid-turn with an active conversation, running turn,
	// unpaired assistant toolCall, and running call record persisted in the journal.
	if err := env.session.Core().WithState(t.Context(), func(st *host.SessionState) error {
		conv := st.GetConversation("main")
		cursor, _ := u64Field(conv, "messageCount")
		stamp := "2026-01-02T00:00:00.000Z"

		updConv := cloneMap(conv)
		updConv["lifecycle"] = string(records.LifecycleActive)
		updConv["activeTurnId"] = "turn-crashed"
		updConv["messageCount"] = cursor + 2
		updConv["updatedAt"] = stamp

		_, cErr := env.session.Core().CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.ConversationKey("main"), Value: updConv},
			{
				ID: records.TurnKey("main", "turn-crashed"),
				Value: map[string]any{
					"turnId":         "turn-crashed",
					"conversationId": "main",
					"requestId":      "req-crashed",
					"status":         "running",
					"createdAt":      stamp,
				},
			},
			{
				ID: records.MessageKey("main", cursor),
				Value: map[string]any{
					"index":     cursor,
					"role":      "user",
					"content":   "crash mid-tool",
					"turnId":    "turn-crashed",
					"requestId": "req-crashed",
					"createdAt": stamp,
				},
			},
			{
				ID: records.MessageKey("main", cursor+1),
				Value: map[string]any{
					"index":   cursor + 1,
					"role":    "assistant",
					"content": "",
					"model":   "p/m1",
					"toolCalls": []any{
						map[string]any{
							"id":        "tc_crash",
							"callRef":   "cref-crash",
							"name":      "echo_tool",
							"arguments": `{"value":"lost"}`,
						},
					},
					"turnId":    "turn-crashed",
					"requestId": "req-crashed",
					"createdAt": stamp,
				},
			},
			{
				ID: records.CallKey("cref-crash"),
				Value: map[string]any{
					"callRef":         "cref-crash",
					"callId":          "tc_crash",
					"conversationId":  "main",
					"name":            "echo_tool",
					"rawArguments":    `{"value":"lost"}`,
					"status":          "running",
					"dispatchStarted": true,
					"turnId":          "turn-crashed",
					"requestId":       "req-crashed",
					"createdAt":       stamp,
				},
			},
		}, host.CommitOptions{})
		return cErr
	}); err != nil {
		t.Fatalf("seed crashed turn: %v", err)
	}

	// Close original session handle and cold-reopen from disk (zero in-memory drivers!).
	if err := env.session.Close(t.Context()); err != nil {
		t.Fatalf("Close before cold reopen: %v", err)
	}

	j2, err := storage.OpenJournal(env.journalPath, storage.JournalOpenOptions{
		SessionID:    env.sessionID,
		ArtifactsDir: env.artifactsDir,
		IndexDir:     env.indexDir,
	})
	if err != nil {
		t.Fatalf("cold reopen OpenJournal: %v", err)
	}
	sess2, err := NewSession(SessionConfig{
		CoreConfig: host.SessionCoreConfig{
			SessionID:         env.sessionID,
			DataDir:           env.dir,
			ArtifactsDir:      env.artifactsDir,
			Journal:           j2,
			Surface:           env.surface,
			BindingFallback:   surface.DefaultBindingFallbackPolicy(),
			Protocol:          newScriptProtocol(),
			ResolveCredential: func(context.Context, string) (string, error) { return "secret-key", nil },
		},
	})
	if err != nil {
		_ = j2.Close()
		t.Fatalf("cold reopen NewSession: %v", err)
	}
	t.Cleanup(func() { _ = sess2.Close(context.Background()) })

	// 1. WhenIdle MUST use IsInMemoryBusyLocked and return immediately (NEVER hang on crashed unrecovered work!).
	idleCtx, idleCancel := context.WithTimeout(t.Context(), time.Second)
	defer idleCancel()
	if err := sess2.WhenIdle(idleCtx); err != nil {
		t.Fatalf("WhenIdle on crashed cold-reopened session hung/failed: %v", err)
	}

	// 2. BEFORE Recover(): Rewind MUST fail with 409 rewind-busy and Rebind MUST fail with 409 session-busy!
	_, rewErr := sess2.Rewind(t.Context(), RewindOptions{PointID: turn1PointID})
	assertServiceErr(t, rewErr, "rewind-busy", 409)

	_, rebindErr := sess2.Rebind(t.Context(), RebindOptions{})
	assertServiceErr(t, rebindErr, "session-busy", 409)

	// 3. Run Recover() to settle crashed turn & unpaired tool call.
	recRes, err := sess2.Recover(t.Context())
	if err != nil || !recRes.Compatible {
		t.Fatalf("Recover after crash reopen: res=%+v err=%v", recRes, err)
	}
	if err := sess2.WhenIdle(t.Context()); err != nil {
		t.Fatalf("WhenIdle after Recover: %v", err)
	}

	// 4. AFTER Recover(): Rebind AND Rewind MUST succeed cleanly!
	if _, err := sess2.Rebind(t.Context(), RebindOptions{}); err != nil {
		t.Fatalf("Rebind after Recover failed: %v", err)
	}
	rewRes, err := sess2.Rewind(t.Context(), RewindOptions{PointID: turn1PointID})
	if err != nil || rewRes.PointID != turn1PointID {
		t.Fatalf("Rewind after Recover failed: res=%+v err=%v", rewRes, err)
	}
}
