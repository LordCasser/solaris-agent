package observation_test

import (
	"bytes"
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/observation"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

func openTestJournal(t *testing.T, sessionID string) (*storage.Journal, string, string) {
	t.Helper()
	dir := t.TempDir()
	journalPath := filepath.Join(dir, storage.DefaultJournalFile)
	artifactsDir := filepath.Join(dir, "artifacts")
	indexDir := filepath.Join(dir, "index")
	j, err := storage.OpenJournal(journalPath, storage.JournalOpenOptions{
		SessionID:    sessionID,
		ArtifactsDir: artifactsDir,
		IndexDir:     indexDir,
	})
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}
	t.Cleanup(func() {
		_ = j.Close()
	})
	return j, journalPath, artifactsDir
}

func appendWithTimeline(
	t *testing.T,
	j *storage.Journal,
	changes []storage.Change,
	branchID string,
) *storage.CommitBatch {
	t.Helper()
	tl, err := j.Timeline()
	if err != nil {
		t.Fatalf("Timeline: %v", err)
	}
	nextSeq := j.Seq() + 1
	nodeID := util.NewUUID()
	var extra []storage.Change
	if tl.Current != nil {
		parent := tl.Nodes[tl.Current.Head]
		node, err := records.NewTimelineNode(nodeID, &parent, nextSeq, "")
		if err != nil {
			t.Fatalf("NewTimelineNode: %v", err)
		}
		br, err := records.WithBranchHead(tl.Branches[tl.Current.BranchID], nodeID)
		if err != nil {
			t.Fatalf("WithBranchHead: %v", err)
		}
		extra = append(extra,
			storage.Change{ID: records.NodePrefix + nodeID, Value: node},
			storage.Change{ID: records.BranchPrefix + tl.Current.BranchID, Value: br},
			storage.Change{ID: records.CurrentKey, Value: records.CurrentMarker{BranchID: tl.Current.BranchID, Head: nodeID}},
		)
	} else {
		node, err := records.NewTimelineNode(nodeID, nil, nextSeq, "")
		if err != nil {
			t.Fatalf("NewTimelineNode root: %v", err)
		}
		if branchID == "" {
			branchID = "branch-main"
		}
		br, err := records.NewBranch(branchID, nodeID, nodeID, nextSeq)
		if err != nil {
			t.Fatalf("NewBranch: %v", err)
		}
		extra = append(extra,
			storage.Change{ID: records.NodePrefix + nodeID, Value: node},
			storage.Change{ID: records.BranchPrefix + branchID, Value: br},
			storage.Change{ID: records.CurrentKey, Value: records.CurrentMarker{BranchID: branchID, Head: nodeID}},
		)
	}
	all := make([]storage.Change, 0, len(changes)+len(extra))
	all = append(all, changes...)
	all = append(all, extra...)
	batch, err := j.Append(all)
	if err != nil {
		t.Fatalf("Journal.Append: %v", err)
	}
	return batch
}

func rewindJournalToNode(
	t *testing.T,
	j *storage.Journal,
	targetNodeID string,
	newBranchID string,
	tombstones []string,
	restored []storage.Change,
) *storage.CommitBatch {
	t.Helper()
	tl, err := j.Timeline()
	if err != nil {
		t.Fatalf("Timeline: %v", err)
	}
	curBranch := tl.Branches[tl.Current.BranchID]
	frozenOld := records.FreezeBranch(curBranch)
	targetNode := tl.Nodes[targetNodeID]
	nextSeq := j.Seq() + 1
	forkNodeID := util.NewUUID()
	forkNode, err := records.NewTimelineNode(forkNodeID, &targetNode, nextSeq, "rewind")
	if err != nil {
		t.Fatalf("NewTimelineNode fork: %v", err)
	}
	newBranch, err := records.NewBranch(newBranchID, forkNodeID, targetNodeID, nextSeq)
	if err != nil {
		t.Fatalf("NewBranch fork: %v", err)
	}
	changes := make([]storage.Change, 0, len(tombstones)+len(restored)+4)
	for _, id := range tombstones {
		changes = append(changes, storage.Change{ID: id, Value: nil})
	}
	changes = append(changes, restored...)
	changes = append(changes,
		storage.Change{ID: records.BranchPrefix + frozenOld.BranchID, Value: frozenOld},
		storage.Change{ID: records.NodePrefix + forkNodeID, Value: forkNode},
		storage.Change{ID: records.BranchPrefix + newBranchID, Value: newBranch},
		storage.Change{ID: records.CurrentKey, Value: records.CurrentMarker{BranchID: newBranchID, Head: forkNodeID}},
	)
	batch, err := j.Append(changes)
	if err != nil {
		t.Fatalf("rewind Append: %v", err)
	}
	return batch
}

func baseSessionChanges(sessionID, model, effort string, metadata map[string]any) []storage.Change {
	meta := map[string]any{
		"sessionId":                sessionID,
		"schemaVersion":            records.SessionSchemaVersion,
		"rootConversationId":       "main",
		"rootProfileId":            "default",
		"foregroundConversationId": "main",
		"createdAt":                "2026-01-01T00:00:00.000Z",
	}
	if metadata != nil {
		meta["metadata"] = metadata
	}
	ab := map[string]any{
		"model":        model,
		"allowAskUser": false,
		"loadedSkills": []any{},
	}
	if effort != "" {
		ab["effort"] = effort
	}
	conv := map[string]any{
		"conversationId":  "main",
		"parentId":        nil,
		"depth":           0,
		"remainingDepth":  2,
		"maxDepthCeiling": 2,
		"profileKey":      "default",
		"createdBy":       map[string]any{"kind": "host"},
		"toolPool":        map[string]any{"mode": "locked", "tools": []any{}},
		"retention":       "persistent",
		"activeBinding":   ab,
		"lifecycle":       "idle",
		"activeTurnId":    nil,
		"activeBranchId":  "branch-main",
		"messageCount":    0,
		"stagedEvents":    []any{},
		"createdAt":       "2026-01-01T00:00:00.000Z",
	}
	return []storage.Change{
		{ID: records.SessionMetaKey, Value: meta},
		{ID: records.ConversationKey("main"), Value: conv},
	}
}

func readWatchEvent(t *testing.T, s *observation.WatchStream) map[string]any {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	ev, err := s.Next(ctx)
	if err != nil {
		t.Fatalf("WatchStream.Next unexpected err: %v", err)
	}
	return ev
}

// ==================== 1. WatchHub & WatchStream Tests ====================

func TestWatchHubSnapshotOrderingAndAllEventFamilies(t *testing.T) {
	if len(observation.AllWatchEventTypes) != 19 {
		t.Fatalf("expected 19 watch event type discriminants across 18 families, got %d", len(observation.AllWatchEventTypes))
	}

	j, _, artDir := openTestJournal(t, "sess-watch")
	hub := observation.NewWatchHub()
	t.Cleanup(hub.Close)

	core, err := host.NewSessionCore(host.SessionCoreConfig{
		SessionID:    "sess-watch",
		ArtifactsDir: artDir,
		Journal:      j,
		WatchSink:    hub,
	})
	if err != nil {
		t.Fatalf("NewSessionCore: %v", err)
	}

	// Commit 1: initial session + main conversation (fresh conversation MUST NOT emit conversation_binding).
	err = core.WithState(t.Context(), func(st *host.SessionState) error {
		_, err := core.CommitWithTimelineLocked(st, baseSessionChanges("sess-watch", "p/m1", "high", nil), host.CommitOptions{
			InitialBranchID: "branch-main",
		})
		return err
	})
	if err != nil {
		t.Fatalf("initial commit: %v", err)
	}

	// Subscribe unfiltered and conversation-filtered ("child-1").
	var snap map[string]any
	var initSeq uint64
	_ = core.WithState(t.Context(), func(st *host.SessionState) error {
		var sErr error
		snap, sErr = observation.BuildWatchSnapshot(st, "")
		initSeq = st.Journal.Seq()
		return sErr
	})
	allStream := hub.Subscribe(snap, initSeq)
	defer allStream.Close()

	childStream := hub.SubscribeConversation("child-1", map[string]any{"type": "snapshot", "commitSeq": initSeq}, initSeq)
	defer childStream.Close()

	first := readWatchEvent(t, allStream)
	if first["type"] != observation.WatchEventTypeSnapshot {
		t.Fatalf("expected snapshot first, got %v", first["type"])
	}
	if first["commitSeq"] != initSeq {
		t.Fatalf("expected commitSeq=%d, got %v", initSeq, first["commitSeq"])
	}
	_ = readWatchEvent(t, childStream)

	// Commit 2: pure session:meta metadata update MUST emit ZERO watch events!
	err = core.WithState(t.Context(), func(st *host.SessionState) error {
		meta := st.Journal.WorkingSet()[records.SessionMetaKey].(map[string]any)
		nextMeta := util.DeepCloneJSON(meta).(map[string]any)
		nextMeta["metadata"] = map[string]any{"title": "quiet-update"}
		_, err := core.CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.SessionMetaKey, Value: nextMeta},
		}, host.CommitOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("metadata commit: %v", err)
	}
	{
		ctxShort, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
		ev, err := allStream.Next(ctxShort)
		cancel()
		if !stderrors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected zero events on metadata-only commit, got ev=%v err=%v", ev, err)
		}
	}

	// Commit 3: turn_started + tool (exact 4096 B inline + 4097 B omitted + oversized + schedule) + interaction + task_board.
	exact4096 := `{"a":"` + strings.Repeat("x", 4096-len(`{"a":""}`)) + `"}`
	if len(exact4096) != 4096 {
		t.Fatalf("test setup error: exact4096 len=%d", len(exact4096))
	}
	over4097 := `{"a":"` + strings.Repeat("y", 4097-len(`{"a":""}`)) + `"}`
	if len(over4097) != 4097 {
		t.Fatalf("test setup error: over4097 len=%d", len(over4097))
	}

	err = core.WithState(t.Context(), func(st *host.SessionState) error {
		conv := st.GetConversation("main")
		conv["lifecycle"] = "active"
		conv["activeTurnId"] = "turn-1"
		_, err := core.CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.TurnKey("main", "turn-1"), Value: map[string]any{
				"turnId":         "turn-1",
				"conversationId": "main",
				"requestId":      "req-1",
				"branchId":       "branch-main",
				"status":         "running",
				"startedAt":      "2026-01-01T00:00:01.000Z",
				"createdAt":      "2026-01-01T00:00:01.000Z",
			}},
			{ID: records.CallKey("call-4096"), Value: map[string]any{
				"callRef":         "call-4096",
				"conversationId":  "main",
				"turnId":          "turn-1",
				"requestId":       "req-1",
				"name":            "echo",
				"status":          "running",
				"dispatchStarted": true,
				"rawArguments":    exact4096,
				"schedule": map[string]any{
					"batchRef":  "batch-1",
					"callId":    "provider-id-1",
					"ack":       "running",
					"delivered": false,
				},
			}},
			{ID: records.CallKey("call-4097"), Value: map[string]any{
				"callRef":         "call-4097",
				"callId":          "provider-id-2",
				"conversationId":  "main",
				"turnId":          "turn-1",
				"requestId":       "req-1",
				"name":            "write_file",
				"status":          "succeeded",
				"dispatchStarted": true,
				"rawArguments":    over4097,
				"schedule": map[string]any{
					"batchRef":  "batch-1",
					"callId":    "provider-id-2",
					"ack":       "running",
					"delivered": true,
				},
			}},
			{ID: records.CallKey("call-over"), Value: map[string]any{
				"callRef":            "call-over",
				"conversationId":     "main",
				"turnId":             "turn-1",
				"requestId":          "req-1",
				"name":               "huge_tool",
				"status":             "failed",
				"dispatchStarted":    false,
				"argumentsOversized": true,
				"argumentsBytes":     2_000_000,
				"error":              map[string]any{"code": "arguments-too-large"},
			}},
			{ID: records.InteractionKey("int-1"), Value: map[string]any{
				"interactionId":  "int-1",
				"conversationId": "main",
				"turnId":         "turn-1",
				"callRef":        "call-4096",
				"kind":           "approval",
				"status":         "pending",
				"createdAt":      "2026-01-01T00:00:01.000Z",
			}},
			{ID: records.TaskBoardKey("main"), Value: map[string]any{
				"conversationId": "main",
				"rev":            1,
				"activeHeadline": "Run tests",
				"summary":        map[string]any{"rev": 1, "total": 1, "inProgress": 1},
				"items":          []any{map[string]any{"id": "t1", "title": "Run tests", "status": "in_progress"}},
			}},
			{ID: records.ConversationKey("main"), Value: conv},
		}, host.CommitOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("commit 3: %v", err)
	}

	// Verify exact 7 events in phase order: turn_started, 3x tool, interaction, task_board, conversation_state.
	evTurnStarted := readWatchEvent(t, allStream)
	if evTurnStarted["type"] != observation.WatchEventTypeTurnStarted || evTurnStarted["branchId"] != "branch-main" {
		t.Fatalf("unexpected turn_started: %+v", evTurnStarted)
	}
	evTool4096 := readWatchEvent(t, allStream)
	if evTool4096["type"] != observation.WatchEventTypeTool ||
		evTool4096["callId"] != "provider-id-1" ||
		evTool4096["rawArguments"] != exact4096 {
		t.Fatalf("expected 4096 B rawArguments & schedule fallback callId, got %+v", evTool4096)
	}
	sched1 := evTool4096["schedule"].(map[string]any)
	if _, hasDelivered := sched1["delivered"]; hasDelivered {
		t.Fatalf("schedule.delivered must be omitted when false, got %+v", sched1)
	}

	evTool4097 := readWatchEvent(t, allStream)
	if _, hasRaw := evTool4097["rawArguments"]; hasRaw {
		t.Fatalf("expected 4097 B rawArguments to be omitted, got %+v", evTool4097)
	}
	if b, ok := util.ParseSafeNonNegInt(evTool4097["argumentsBytes"]); !ok || b != 4097 {
		t.Fatalf("expected argumentsBytes=4097, got %v", evTool4097["argumentsBytes"])
	}
	sched2 := evTool4097["schedule"].(map[string]any)
	if sched2["delivered"] != true {
		t.Fatalf("expected schedule.delivered=true, got %+v", sched2)
	}

	evToolOver := readWatchEvent(t, allStream)
	if evToolOver["argumentsOversized"] != true || evToolOver["errorCode"] != "arguments-too-large" {
		t.Fatalf("unexpected oversized tool event: %+v", evToolOver)
	}
	if _, hasRaw := evToolOver["rawArguments"]; hasRaw {
		t.Fatalf("oversized tool event must omit rawArguments")
	}

	evInter := readWatchEvent(t, allStream)
	if evInter["type"] != observation.WatchEventTypeInteraction || evInter["interaction"] == nil {
		t.Fatalf("unexpected interaction event: %+v", evInter)
	}
	evBoard := readWatchEvent(t, allStream)
	if evBoard["type"] != observation.WatchEventTypeTaskBoard || evBoard["activeHeadline"] != "Run tests" {
		t.Fatalf("unexpected task_board event: %+v", evBoard)
	}
	evConvState := readWatchEvent(t, allStream)
	if evConvState["type"] != observation.WatchEventTypeConversationState || evConvState["activeTurnId"] != "turn-1" {
		t.Fatalf("unexpected conversation_state event: %+v", evConvState)
	}

	// Commit 4: CRITICAL ORDERING — put turn_completed and conversation_state BEFORE attempt:* in batch.Changes,
	// plus update activeBinding (model + effort + maxOutputTokens) with fallbackReason!
	// Assert: `usage` arrives STRICTLY BEFORE `turn_completed`, which arrives BEFORE `conversation_state` & `conversation_binding`!
	err = core.WithState(t.Context(), func(st *host.SessionState) error {
		conv := st.GetConversation("main")
		conv["lifecycle"] = "idle"
		conv["activeTurnId"] = nil
		conv["activeBinding"] = map[string]any{
			"model":           "p/m2",
			"effort":          "low",
			"maxOutputTokens": 2048,
			"allowAskUser":    false,
			"loadedSkills":    []any{},
		}
		_, err := core.CommitWithTimelineLocked(st, []storage.Change{
			// Deliberately place turn_completed and conversation BEFORE request/attempt!
			{ID: records.TurnKey("main", "turn-1"), Value: map[string]any{
				"turnId":         "turn-1",
				"conversationId": "main",
				"requestId":      "req-1",
				"branchId":       "branch-main",
				"status":         "completed",
				"output":         "all done",
				"outputKind":     "reply",
				"startedAt":      "2026-01-01T00:00:01.000Z",
				"createdAt":      "2026-01-01T00:00:01.000Z",
				"finishedAt":     "2026-01-01T00:00:02.000Z",
			}},
			{ID: records.ConversationKey("main"), Value: conv},
			{ID: records.RequestKey("r-1"), Value: map[string]any{
				"requestRef": "r-1",
				"owner":      map[string]any{"conversationId": "main", "turnId": "turn-1"},
				"model":      "p/m1",
				"purpose":    "turn",
			}},
			{ID: records.AttemptKey("r-1", 1), Value: map[string]any{
				"requestRef":     "r-1",
				"number":         1,
				"conversationId": "main",
				"turnId":         "turn-1",
				"model":          "p/m1",
				"purpose":        "turn",
				"status":         "succeeded",
				"usage":          map[string]any{"input": 100, "output": 25},
				"finalFields":    []any{"input", "output"},
			}},
		}, host.CommitOptions{
			FallbackReasons: map[string]string{"main": "model-unavailable"},
		})
		return err
	})
	if err != nil {
		t.Fatalf("commit 4: %v", err)
	}

	got1 := readWatchEvent(t, allStream)
	got2 := readWatchEvent(t, allStream)
	got3 := readWatchEvent(t, allStream)
	got4 := readWatchEvent(t, allStream)

	if got1["type"] != observation.WatchEventTypeUsage {
		t.Fatalf("CRITICAL ORDERING VIOLATION: expected usage first, got %s (%+v)", got1["type"], got1)
	}
	if got2["type"] != observation.WatchEventTypeTurnCompleted || got2["output"] != "all done" || got2["outputKind"] != "reply" {
		t.Fatalf("expected turn_completed second, got %+v", got2)
	}
	if got3["type"] != observation.WatchEventTypeConversationState || got3["activeTurnId"] != nil {
		t.Fatalf("expected conversation_state third, got %+v", got3)
	}
	if got4["type"] != observation.WatchEventTypeConversationBinding {
		t.Fatalf("expected conversation_binding fourth, got %+v", got4)
	}
	// Verify ASCII-sorted changedFields: ["effort", "maxOutputTokens", "model"] + fallbackReason.
	cf, ok := got4["changedFields"].([]string)
	if !ok {
		t.Fatalf("expected changedFields []string, got %T (%v)", got4["changedFields"], got4["changedFields"])
	}
	wantCF := []string{"effort", "maxOutputTokens", "model"}
	if !slices.Equal(cf, wantCF) {
		t.Fatalf("expected ASCII-sorted changedFields=%v, got %v", wantCF, cf)
	}
	if got4["fallbackReason"] != "model-unavailable" || got4["model"] != "p/m2" || got4["effort"] != "low" {
		t.Fatalf("unexpected conversation_binding payload: %+v", got4)
	}

	// Commit 5: Clear effort & maxOutputTokens (no fallbackReason -> must omit effort, maxOutputTokens, fallbackReason)
	// + test turn_failed (prose-stripped details) + turn_cancelled + non-timeline accounting usage commit.
	err = core.WithState(t.Context(), func(st *host.SessionState) error {
		conv := st.GetConversation("main")
		conv["activeBinding"] = map[string]any{
			"model":        "p/m2",
			"allowAskUser": false,
			"loadedSkills": []any{},
		}
		_, err := core.CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.ConversationKey("main"), Value: conv},
			{ID: records.TurnKey("main", "turn-2"), Value: map[string]any{
				"turnId": "turn-2", "conversationId": "main", "requestId": "req-2", "branchId": "branch-main",
				"status": "failed",
				"error": map[string]any{
					"code": "transport",
					"details": map[string]any{
						"transport": map[string]any{"source": "http-response-5xx", "elapsedMs": 88, "status": 502},
						"extra":     "must-be-stripped",
					},
				},
			}},
			{ID: records.TurnKey("main", "turn-3"), Value: map[string]any{
				"turnId": "turn-3", "conversationId": "main", "requestId": "req-3", "branchId": "branch-main",
				"status": "cancelled",
			}},
		}, host.CommitOptions{})
		if err != nil {
			return err
		}
		// Non-timeline accounting commit (sideband usage) + duplicate terminal status re-write (deduplicated!).
		_, err = core.CommitAccountingChangesLocked(st, []storage.Change{
			{ID: records.RequestKey("sb-1"), Value: map[string]any{
				"requestRef": "sb-1",
				"owner":      map[string]any{"conversationId": "main"},
				"model":      "p/m2",
				"purpose":    "sideband",
			}},
			{ID: records.AttemptKey("sb-1", 1), Value: map[string]any{
				"requestRef":     "sb-1",
				"number":         1,
				"conversationId": "main",
				"model":          "p/m2",
				"purpose":        "sideband",
				"status":         "succeeded",
				"usage":          map[string]any{"input": 30, "output": 10},
				"finalFields":    []any{"input", "output"},
			}},
		})
		return err
	})
	if err != nil {
		t.Fatalf("commit 5 / accounting: %v", err)
	}
	evFailed := readWatchEvent(t, allStream)
	if evFailed["type"] != observation.WatchEventTypeTurnFailed || evFailed["code"] != "transport" {
		t.Fatalf("expected turn_failed, got %+v", evFailed)
	}
	if det, ok := evFailed["details"].(map[string]any); !ok || det["extra"] != nil || det["transport"] == nil {
		t.Fatalf("expected sanitized turn_failed details, got %+v", evFailed["details"])
	}
	evCancelled := readWatchEvent(t, allStream)
	if evCancelled["type"] != observation.WatchEventTypeTurnCancelled || evCancelled["turnId"] != "turn-3" {
		t.Fatalf("expected turn_cancelled, got %+v", evCancelled)
	}
	evClearedBind := readWatchEvent(t, allStream)
	if evClearedBind["type"] != observation.WatchEventTypeConversationBinding {
		t.Fatalf("expected conversation_binding, got %+v", evClearedBind)
	}
	if _, hasEff := evClearedBind["effort"]; hasEff {
		t.Fatalf("cleared effort must be omitted: %+v", evClearedBind)
	}
	if _, hasMax := evClearedBind["maxOutputTokens"]; hasMax {
		t.Fatalf("cleared maxOutputTokens must be omitted: %+v", evClearedBind)
	}
	if _, hasFB := evClearedBind["fallbackReason"]; hasFB {
		t.Fatalf("non-fallback change must omit fallbackReason: %+v", evClearedBind)
	}
	if !slices.Equal(evClearedBind["changedFields"].([]string), []string{"effort", "maxOutputTokens"}) {
		t.Fatalf("expected changedFields=[effort maxOutputTokens], got %v", evClearedBind["changedFields"])
	}
	evSidebandUsage := readWatchEvent(t, allStream)
	if evSidebandUsage["type"] != observation.WatchEventTypeUsage || evSidebandUsage["purpose"] != "sideband" {
		t.Fatalf("expected sideband usage from accounting commit, got %+v", evSidebandUsage)
	}

	// Verify transient events including >512 Unicode scalar tool_progress truncation and child-1 filtering.
	longSummary := strings.Repeat("界", 600)
	hub.EmitTransient(observation.NewToolProgressEvent("child-1", "t-c1", "c-c1", "bash", longSummary))
	hub.EmitTransient(observation.NewDeltaEvent("child-1", nil, "r-c1", 1, "text", 0, "hello", 1))
	hub.EmitTransient(observation.NewAttemptRetryEvent(4, "child-1", "t-c1", "r-c1", "turn", "p/m1", 1, 3, 250, "transport", true, map[string]any{
		"transport": map[string]any{"source": "stream-read-exception", "elapsedMs": 55, "secretUrl": "strip-me"},
		"upstream":  map[string]any{"type": "bad_gateway", "message": "upstream overloaded", "extra": "strip-me"},
		"unknown":   "strip-me",
	}))
	hub.EmitTransient(observation.NewCompactionStartedEvent("child-1", "manual", 4, "focus"))
	hub.EmitTransient(map[string]any{"type": observation.WatchEventTypeCompactionSettled, "conversationId": "child-1", "trigger": "manual", "compacted": false, "status": "noop"})
	hub.EmitTransient(map[string]any{"type": observation.WatchEventTypeToolsChanged, "conversationId": "child-1", "generation": 2, "overridesRev": 1})
	hub.EmitTransient(observation.NewSkillsChangedEvent("child-1", 2, []string{"s1"}, nil, nil))
	hub.EmitActivity(map[string]any{"sessionId": "sess-watch", "commitSeq": 4, "conversationId": "child-1", "conversations": []any{}})

	// childStream MUST NOT have received ANY of main's events; its very first post-snapshot event must be tool_progress!
	childProg := readWatchEvent(t, childStream)
	if childProg["type"] != observation.WatchEventTypeToolProgress {
		t.Fatalf("expected child-1 tool_progress (zero main leakage!), got %+v", childProg)
	}
	summaryStr, _ := childProg["summary"].(string)
	if utf8.RuneCountInString(summaryStr) != observation.MaxToolProgressSummaryChars {
		t.Fatalf("expected summary truncated to 512 runes, got %d", utf8.RuneCountInString(summaryStr))
	}
	childDelta := readWatchEvent(t, childStream)
	if childDelta["type"] != observation.WatchEventTypeDelta || childDelta["turnId"] != nil || childDelta["sequence"] != uint64(1) {
		t.Fatalf("unexpected delta event: %+v", childDelta)
	}
	childRetry := readWatchEvent(t, childStream)
	if childRetry["type"] != observation.WatchEventTypeAttemptRetry || childRetry["nextAttempt"] != uint64(2) {
		t.Fatalf("unexpected attempt_retry event: %+v", childRetry)
	}
	if det, ok := childRetry["details"].(map[string]any); !ok || det["transport"] == nil || det["unknown"] != nil {
		t.Fatalf("expected sanitized transport diagnostics without unknown keys, got %+v", childRetry["details"])
	} else {
		up, _ := det["upstream"].(map[string]any)
		if up["type"] != "bad_gateway" || up["message"] != "upstream overloaded" || up["extra"] != nil {
			t.Fatalf("expected bounded upstream preserved and unknown upstream keys stripped, got %+v", det)
		}
	}
}

func TestWatchStreamSlowObserverOverflowItemAndByteLimits(t *testing.T) {
	// Case 1: 128-item overflow after delivering commitSeq 7.
	hub := observation.NewWatchHub()
	stream := hub.Subscribe(map[string]any{"type": "snapshot", "commitSeq": 1}, 1)

	if ev := readWatchEvent(t, stream); ev["type"] != "snapshot" {
		t.Fatalf("expected snapshot, got %+v", ev)
	}
	hub.EmitTransient(map[string]any{"type": "delta", "conversationId": "main", "commitSeq": 7, "text": "ok"})
	if ev := readWatchEvent(t, stream); ev["text"] != "ok" {
		t.Fatalf("expected commitSeq 7 event, got %+v", ev)
	}

	// Fill exactly 128 queued items, then push item #129 to trigger overflow.
	for i := range observation.MaxWatchQueueItems + 1 {
		hub.EmitTransient(map[string]any{
			"type":           "delta",
			"conversationId": "main",
			"commitSeq":      uint64(10 + i),
			"text":           "x",
		})
	}

	ev, err := stream.Next(t.Context())
	if ev != nil || !errors.IsCode(err, "slow-observer") {
		t.Fatalf("expected 503 slow-observer error, got ev=%v err=%v", ev, err)
	}
	se, ok := errors.AsServiceError(err)
	if !ok || se.Status != 503 || se.Details["constraint"] != "observation" {
		t.Fatalf("unexpected ServiceError: %+v", se)
	}
	if lastSeq, ok := util.ParseSafeNonNegInt(se.Details["lastCommitSeq"]); !ok || lastSeq != 7 {
		t.Fatalf("expected lastCommitSeq=7, got %v", se.Details["lastCommitSeq"])
	}

	// Subsequent Next MUST return io.EOF.
	if ev2, err2 := stream.Next(t.Context()); ev2 != nil || !stderrors.Is(err2, io.EOF) {
		t.Fatalf("expected io.EOF after slow-observer, got ev=%v err=%v", ev2, err2)
	}
	_ = stream.Close()

	// Case 2: 1 MiB byte overflow (only 2 items, each ~600 KiB -> > 1_048_576 bytes).
	byteStream := hub.Subscribe(map[string]any{"type": "snapshot", "commitSeq": 12}, 12)
	_ = readWatchEvent(t, byteStream)
	bigPayload := strings.Repeat("A", 600_000)
	hub.EmitTransient(map[string]any{"type": "delta", "conversationId": "main", "text": bigPayload})
	hub.EmitTransient(map[string]any{"type": "delta", "conversationId": "main", "text": bigPayload})

	_, bErr := byteStream.Next(t.Context())
	se2, ok := errors.AsServiceError(bErr)
	if !ok || se2.Code != "slow-observer" || se2.Status != 503 {
		t.Fatalf("expected 503 slow-observer on byte overflow, got %v", bErr)
	}
	if lastSeq, ok := util.ParseSafeNonNegInt(se2.Details["lastCommitSeq"]); !ok || lastSeq != 12 {
		t.Fatalf("expected lastCommitSeq=12, got %v", se2.Details["lastCommitSeq"])
	}
	if _, eofErr := byteStream.Next(t.Context()); !stderrors.Is(eofErr, io.EOF) {
		t.Fatalf("expected io.EOF after byte slow-observer, got %v", eofErr)
	}

	// Case 3: Unread snapshot overflow reports lastCommitSeq == 0 (never delivered via Next).
	unreadStream := hub.Subscribe(map[string]any{"type": "snapshot", "commitSeq": 42}, 42)
	for range observation.MaxWatchQueueItems {
		hub.EmitTransient(map[string]any{"type": "delta", "conversationId": "main", "text": "z"})
	}
	_, uErr := unreadStream.Next(t.Context())
	se3, ok := errors.AsServiceError(uErr)
	if !ok || se3.Code != "slow-observer" {
		t.Fatalf("expected slow-observer on unread snapshot overflow, got %v", uErr)
	}
	if lastSeq, ok := util.ParseSafeNonNegInt(se3.Details["lastCommitSeq"]); !ok || lastSeq != 0 {
		t.Fatalf("expected lastCommitSeq=0 for unread snapshot, got %v", se3.Details["lastCommitSeq"])
	}

	// Case 3b: Excluded snapshot overflow before any committed delivery also reports lastCommitSeq == 0.
	noSnapCfg, err := observation.ValidateAndResolveWatchOptions(observation.WatchOptions{
		ExcludeTypes: []string{observation.WatchEventTypeSnapshot},
	}, observation.DefaultWatchDefaults())
	if err != nil {
		t.Fatalf("ValidateAndResolveWatchOptions: %v", err)
	}
	noSnapStream := hub.SubscribeWithConfig(noSnapCfg, nil)
	for range observation.MaxWatchQueueItems + 1 {
		hub.EmitTransient(map[string]any{"type": "delta", "conversationId": "main", "text": "w"})
	}
	_, nsErr := noSnapStream.Next(t.Context())
	se3b, ok := errors.AsServiceError(nsErr)
	if !ok || se3b.Code != "slow-observer" {
		t.Fatalf("expected slow-observer on excluded snapshot overflow, got %v", nsErr)
	}
	if lastSeq, ok := util.ParseSafeNonNegInt(se3b.Details["lastCommitSeq"]); !ok || lastSeq != 0 {
		t.Fatalf("expected lastCommitSeq=0 for excluded snapshot, got %v", se3b.Details["lastCommitSeq"])
	}

	// Case 4: Go 1.24 iter.Seq2 Events(ctx) + clean Close() + context cancel.
	iterStream := hub.Subscribe(map[string]any{"type": "snapshot", "commitSeq": 50}, 50)
	hub.EmitTransient(map[string]any{"type": "delta", "conversationId": "main", "text": "m1"})
	hub.EmitTransient(map[string]any{"type": "delta", "conversationId": "main", "text": "m2"})
	go func() {
		time.Sleep(20 * time.Millisecond)
		hub.Close()
	}()
	var types []string
	for ev, err := range iterStream.Events(t.Context()) {
		if err != nil {
			t.Fatalf("unexpected iterator error on clean hub close: %v", err)
		}
		types = append(types, ev["type"].(string))
	}
	if !slices.Equal(types, []string{"snapshot", "delta", "delta"}) {
		t.Fatalf("unexpected Events() sequence: %v", types)
	}

	// Idempotent Close on stream + closed hub subscribe immediately returns io.EOF.
	if err := iterStream.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := iterStream.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	closedSub := hub.Subscribe(map[string]any{"type": "snapshot"}, 99)
	if ev, err := closedSub.Next(t.Context()); ev != nil || !stderrors.Is(err, io.EOF) {
		t.Fatalf("expected io.EOF from closed hub subscribe, got ev=%v err=%v", ev, err)
	}

	// Context cancellation on blocked Next returns ctx.Err().
	liveHub := observation.NewWatchHub()
	defer liveHub.Close()
	cancelStream := liveHub.Subscribe(map[string]any{"type": "snapshot"}, 1)
	_ = readWatchEvent(t, cancelStream)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := cancelStream.Next(ctx); !stderrors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestWatchHubConcurrentRaceSafety(t *testing.T) {
	hub := observation.NewWatchHub()
	var wg sync.WaitGroup

	for sub := range 6 {
		s := hub.Subscribe(map[string]any{"type": "snapshot", "commitSeq": 1}, 1)
		wg.Add(1)
		go func(id int, stream *observation.WatchStream) {
			defer wg.Done()
			defer stream.Close()
			count := 0
			for _, err := range stream.Events(t.Context()) {
				if err != nil {
					if !errors.IsCode(err, "slow-observer") {
						t.Errorf("sub %d unexpected err: %v", id, err)
					}
					return
				}
				count++
				if id%2 == 0 && count >= 10 {
					return
				}
			}
		}(sub, s)
	}

	for pub := range 4 {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for i := range 50 {
				hub.EmitTransient(map[string]any{
					"type":           "delta",
					"conversationId": "main",
					"commitSeq":      uint64(p*100 + i + 2),
					"text":           fmt.Sprintf("p%d-%d", p, i),
				})
			}
		}(pub)
	}

	time.Sleep(30 * time.Millisecond)
	hub.Close()
	wg.Wait()
}

func ptrInt(v int) *int    { return &v }
func ptrBool(v bool) *bool { return &v }

func TestWatchHubConfigValidationActiveTypeMaskAndSnapshotFiltering(t *testing.T) {
	// 1. Validate server watch options bounds.
	if _, err := observation.ValidateAndResolveWatchServerOptions(&observation.WatchServerOptions{
		MaxQueueItems: ptrInt(0),
	}); !errors.IsCode(err, "invalid-server-config") {
		t.Fatalf("expected invalid-server-config for maxQueueItems=0, got %v", err)
	} else if se, _ := errors.AsServiceError(err); se.Status != 400 ||
		se.Details["field"] != "watch.maxQueueItems" ||
		se.Details["min"] != observation.MinWatchQueueItems ||
		se.Details["max"] != observation.MaxConfiguredWatchQueueItems {
		t.Fatalf("unexpected details: %+v", se.Details)
	}
	if _, err := observation.ValidateAndResolveWatchServerOptions(&observation.WatchServerOptions{
		MaxQueueItems: ptrInt(observation.MaxConfiguredWatchQueueItems + 1),
	}); !errors.IsCode(err, "invalid-server-config") {
		t.Fatalf("expected invalid-server-config for maxQueueItems=16385, got %v", err)
	}
	if _, err := observation.ValidateAndResolveWatchServerOptions(&observation.WatchServerOptions{
		MaxQueueBytes: ptrInt(observation.MinWatchQueueBytes - 1),
	}); !errors.IsCode(err, "invalid-server-config") {
		t.Fatalf("expected invalid-server-config for maxQueueBytes=1023, got %v", err)
	} else if se, _ := errors.AsServiceError(err); se.Status != 400 ||
		se.Details["field"] != "watch.maxQueueBytes" ||
		se.Details["min"] != observation.MinWatchQueueBytes ||
		se.Details["max"] != observation.MaxConfiguredWatchQueueBytes {
		t.Fatalf("unexpected details: %+v", se.Details)
	}
	if _, err := observation.ValidateAndResolveWatchServerOptions(&observation.WatchServerOptions{
		MaxQueueBytes: ptrInt(observation.MaxConfiguredWatchQueueBytes + 1),
	}); !errors.IsCode(err, "invalid-server-config") {
		t.Fatalf("expected invalid-server-config for maxQueueBytes>64MiB, got %v", err)
	}

	srvDefs, err := observation.ValidateAndResolveWatchServerOptions(&observation.WatchServerOptions{
		MaxQueueItems:  ptrInt(512),
		MaxQueueBytes:  ptrInt(4_194_304),
		CoalesceDeltas: ptrBool(true),
	})
	if err != nil {
		t.Fatalf("valid server watch options failed: %v", err)
	}

	// 2. Validate precedence (subscription ?? serverDefault ?? sdkDefault) & filter edge cases.
	inherited, err := observation.ValidateAndResolveWatchOptions(observation.WatchOptions{}, srvDefs)
	if err != nil || inherited.MaxQueueItems != 512 || inherited.MaxQueueBytes != 4_194_304 || !inherited.CoalesceDeltas {
		t.Fatalf("unexpected inherited config: %+v err=%v", inherited, err)
	}
	overridden, err := observation.ValidateAndResolveWatchOptions(observation.WatchOptions{
		MaxQueueItems:  ptrInt(4),
		MaxQueueBytes:  ptrInt(2048),
		CoalesceDeltas: ptrBool(false),
		ExcludeTypes:   []string{}, // valid empty excludeTypes
	}, srvDefs)
	if err != nil || overridden.MaxQueueItems != 4 || overridden.MaxQueueBytes != 2048 || overridden.CoalesceDeltas {
		t.Fatalf("explicit false/override failed: %+v err=%v", overridden, err)
	}
	for _, typ := range observation.AllWatchEventTypes {
		if !overridden.AllowsType(typ) {
			t.Fatalf("empty ExcludeTypes must allow canonical type %q", typ)
		}
	}

	// Mutual exclusion even with empty ExcludeTypes.
	if _, err := observation.ValidateAndResolveWatchOptions(observation.WatchOptions{
		IncludeTypes: []string{observation.WatchEventTypeUsage},
		ExcludeTypes: []string{},
	}, srvDefs); !errors.IsCode(err, "invalid-input") {
		t.Fatalf("expected invalid-input for mutual exclusion, got %v", err)
	} else if se, _ := errors.AsServiceError(err); se.Details["field"] != "includeTypes" ||
		se.Details["reason"] != "mutually-exclusive-with-excludeTypes" {
		t.Fatalf("unexpected details: %+v", se.Details)
	}

	// Empty IncludeTypes.
	if _, err := observation.ValidateAndResolveWatchOptions(observation.WatchOptions{
		IncludeTypes: []string{},
	}, srvDefs); !errors.IsCode(err, "invalid-input") {
		t.Fatalf("expected invalid-input for empty includeTypes, got %v", err)
	} else if se, _ := errors.AsServiceError(err); se.Details["field"] != "includeTypes" ||
		se.Details["reason"] != "empty" {
		t.Fatalf("unexpected details: %+v", se.Details)
	}

	// Unknown discriminants.
	if _, err := observation.ValidateAndResolveWatchOptions(observation.WatchOptions{
		IncludeTypes: []string{"usage", "bogus_event"},
	}, srvDefs); !errors.IsCode(err, "invalid-input") {
		t.Fatalf("expected invalid-input for unknown includeTypes, got %v", err)
	} else if se, _ := errors.AsServiceError(err); se.Details["field"] != "includeTypes" ||
		se.Details["eventType"] != "bogus_event" {
		t.Fatalf("unexpected details: %+v", se.Details)
	}
	if _, err := observation.ValidateAndResolveWatchOptions(observation.WatchOptions{
		ExcludeTypes: []string{"delta", "DELTA"},
	}, srvDefs); !errors.IsCode(err, "invalid-input") {
		t.Fatalf("expected invalid-input for unknown excludeTypes, got %v", err)
	} else if se, _ := errors.AsServiceError(err); se.Details["field"] != "excludeTypes" ||
		se.Details["eventType"] != "DELTA" {
		t.Fatalf("unexpected details: %+v", se.Details)
	}

	// Exclude all 19 canonical types.
	if _, err := observation.ValidateAndResolveWatchOptions(observation.WatchOptions{
		ExcludeTypes: slices.Clone(observation.AllWatchEventTypes),
	}, srvDefs); !errors.IsCode(err, "invalid-input") {
		t.Fatalf("expected invalid-input for excludes-all-types, got %v", err)
	} else if se, _ := errors.AsServiceError(err); se.Details["field"] != "excludeTypes" ||
		se.Details["reason"] != "excludes-all-types" {
		t.Fatalf("unexpected details: %+v", se.Details)
	}

	// 3. Verify lock-free activeTypeMask transitions across subscribe, overlap, overflow, close, hub.Close.
	hub := observation.NewWatchHub()
	if hub.HasSubscribers() || hub.HasSubscribersFor("delta") || hub.HasSubscribersFor("usage") {
		t.Fatal("fresh hub must report zero subscribers")
	}

	noDeltaCfg, _ := observation.ValidateAndResolveWatchOptions(observation.WatchOptions{
		ExcludeTypes: []string{observation.WatchEventTypeDelta, observation.WatchEventTypeSnapshot},
	}, observation.DefaultWatchDefaults())
	s1 := hub.SubscribeWithConfig(noDeltaCfg, nil)
	if !hub.HasSubscribers() || hub.HasSubscribersFor("delta") || hub.HasSubscribersFor("snapshot") || !hub.HasSubscribersFor("usage") {
		t.Fatal("unexpected activeTypeMask after s1 subscribe")
	}

	deltaOnlyCfg, _ := observation.ValidateAndResolveWatchOptions(observation.WatchOptions{
		IncludeTypes:  []string{observation.WatchEventTypeDelta},
		MaxQueueItems: ptrInt(1),
	}, observation.DefaultWatchDefaults())
	s2 := hub.SubscribeWithConfig(deltaOnlyCfg, nil)
	if !hub.HasSubscribersFor("delta") || !hub.HasSubscribersFor("usage") {
		t.Fatal("unexpected activeTypeMask after s2 subscribe")
	}

	// Overflow s2 (item cap = 1) -> s2 auto-removed and delta bit clears immediately!
	hub.EmitTransient(observation.NewDeltaEvent("main", nil, "r1", 1, "text", 0, "a", 1))
	hub.EmitTransient(observation.NewDeltaEvent("main", nil, "r1", 1, "text", 0, "b", 2))
	if hub.HasSubscribersFor("delta") {
		t.Fatal("expected delta bit cleared immediately after s2 overflowed")
	}
	if !hub.HasSubscribersFor("usage") {
		t.Fatal("s1 must remain subscribed to usage after s2 overflowed")
	}
	if _, err := s2.Next(t.Context()); !errors.IsCode(err, "slow-observer") {
		t.Fatalf("expected slow-observer on s2, got %v", err)
	}
	_ = s2.Close()

	// Closing s1 clears all remaining bits.
	_ = s1.Close()
	if hub.HasSubscribers() || hub.HasSubscribersFor("usage") {
		t.Fatal("expected zero subscribers after s1.Close()")
	}

	// Unconditional frame-0 snapshot even when snapBytes > maxQueueBytes (1024).
	smallSnapCfg, err := observation.ValidateAndResolveWatchOptions(observation.WatchOptions{
		MaxQueueBytes: ptrInt(observation.MinWatchQueueBytes),
	}, observation.DefaultWatchDefaults())
	if err != nil {
		t.Fatalf("smallSnapCfg: %v", err)
	}
	hugeSnap := map[string]any{
		"type":      observation.WatchEventTypeSnapshot,
		"commitSeq": uint64(9),
		"padding":   strings.Repeat("S", 2048),
	}
	sSnap := hub.SubscribeWithConfig(smallSnapCfg, hugeSnap)
	gotSnap := readWatchEvent(t, sSnap)
	if gotSnap["type"] != observation.WatchEventTypeSnapshot {
		t.Fatalf("expected oversized frame-0 snapshot to be delivered, got %+v", gotSnap)
	}
	// After reading snapshot, normal small event fits cleanly within 1024 B.
	hub.EmitTransient(observation.NewDeltaEvent("main", nil, "r1", 1, "text", 0, "tiny", 1))
	if ev := readWatchEvent(t, sSnap); ev["text"] != "tiny" {
		t.Fatalf("expected small delta after snapshot read, got %+v", ev)
	}
	_ = sSnap.Close()

	// Unread oversized snapshot followed by any event overflows with lastCommitSeq == 0.
	sSnapUnread := hub.SubscribeWithConfig(smallSnapCfg, hugeSnap)
	hub.EmitTransient(observation.NewDeltaEvent("main", nil, "r1", 1, "text", 0, "x", 1))
	_, err = sSnapUnread.Next(t.Context())
	se, ok := errors.AsServiceError(err)
	if !ok || se.Code != "slow-observer" || se.Details["lastCommitSeq"] != uint64(0) {
		t.Fatalf("expected 503 slow-observer with lastCommitSeq=0, got %+v (err=%v)", se, err)
	}

	hub.Close()
	if hub.HasSubscribers() {
		t.Fatal("hub.Close() must zero activeTypeMask")
	}
}

func TestWatchHubGrowableRingWraparoundAndCausalBarrierCoalescing(t *testing.T) {
	hub := observation.NewWatchHub()
	defer hub.Close()

	// 1. Dynamic growable ring past initial cap (16) up to 256 with wraparound + coalescing!
	cfg, err := observation.ValidateAndResolveWatchOptions(observation.WatchOptions{
		ExcludeTypes:   []string{observation.WatchEventTypeSnapshot},
		MaxQueueItems:  ptrInt(256),
		CoalesceDeltas: ptrBool(true),
	}, observation.DefaultWatchDefaults())
	if err != nil {
		t.Fatalf("cfg: %v", err)
	}
	stream := hub.SubscribeWithConfig(cfg, nil)
	defer stream.Close()

	// Push 10, pop 8 so head=8, count=2, headSeq=8.
	t1 := "turn-1"
	for i := range 10 {
		hub.EmitTransient(map[string]any{
			"type":           observation.WatchEventTypeToolProgress,
			"conversationId": "c0",
			"summary":        fmt.Sprintf("pre-%d", i),
		})
	}
	for i := range 8 {
		ev := readWatchEvent(t, stream)
		if ev["summary"] != fmt.Sprintf("pre-%d", i) {
			t.Fatalf("unexpected pre event %d: %+v", i, ev)
		}
	}

	// Push 4 interleaved sub-agent deltas + 20 progress items so ring wraps around AND grows 16 -> 32 -> 64!
	for _, cid := range []string{"c1", "c2", "c3", "c4"} {
		hub.EmitTransient(observation.NewDeltaEvent(cid, &t1, "req-"+cid, 1, "text", 0, "A-", 1))
	}
	for i := range 20 {
		hub.EmitTransient(map[string]any{
			"type":           observation.WatchEventTypeToolProgress,
			"conversationId": "other",
			"summary":        fmt.Sprintf("grow-%d", i),
		})
	}
	// Now coalesce more chunks into c1..c4 AFTER ring growth and wraparound!
	for _, cid := range []string{"c1", "c2", "c3", "c4"} {
		hub.EmitTransient(observation.NewDeltaEvent(cid, &t1, "req-"+cid, 1, "text", 0, "B", 2))
		hub.EmitTransient(observation.NewDeltaEvent(cid, &t1, "req-"+cid, 1, "text", 0, "-C", 3))
	}

	// Drain: pre-8, pre-9, then 4 coalesced deltas (c1..c4), then 20 grow-* progress events.
	for i := 8; i < 10; i++ {
		ev := readWatchEvent(t, stream)
		if ev["summary"] != fmt.Sprintf("pre-%d", i) {
			t.Fatalf("unexpected pre-%d: %+v", i, ev)
		}
	}
	for _, cid := range []string{"c1", "c2", "c3", "c4"} {
		ev := readWatchEvent(t, stream)
		if ev["type"] != observation.WatchEventTypeDelta ||
			ev["conversationId"] != cid ||
			ev["text"] != "A-B-C" ||
			ev["sequence"] != uint64(3) {
			t.Fatalf("wrapped+grown coalesce mismatch for %s: %+v", cid, ev)
		}
	}
	for i := range 20 {
		ev := readWatchEvent(t, stream)
		if ev["summary"] != fmt.Sprintf("grow-%d", i) {
			t.Fatalf("unexpected grow-%d: %+v", i, ev)
		}
	}

	// 2. Causal barriers:
	//    - strict 3-state turnId: absent vs explicit nil vs "" vs "turn-1"
	//    - explicit commitSeq: nil rejected from coalescing and acts as causal barrier
	//    - kind reasoning vs text, blockIndex 0 vs 1, attempt 1 vs 2
	//    - per-conversation non-delta event clears ONLY that conv's barrier
	//    - session-wide event (conversationId == "") clears ALL conv barriers
	//    - Next() pop clears barrier so delivered event map is NEVER mutated
	emptyStr := ""
	// Absent turnId (no "turnId" key) coalesces ONLY with absent turnId!
	hub.EmitTransient(map[string]any{
		"type":           observation.WatchEventTypeDelta,
		"conversationId": "c1",
		"requestRef":     "r1",
		"attempt":        uint64(1),
		"kind":           "text",
		"blockIndex":     0,
		"text":           "absent1+",
		"sequence":       uint64(1),
	})
	hub.EmitTransient(map[string]any{
		"type":           observation.WatchEventTypeDelta,
		"conversationId": "c1",
		"requestRef":     "r1",
		"attempt":        uint64(1),
		"kind":           "text",
		"blockIndex":     0,
		"text":           "absent2",
		"sequence":       uint64(2),
	})
	// Explicit nil turnId MUST NOT coalesce with absent turnId!
	hub.EmitTransient(observation.NewDeltaEvent("c1", nil, "r1", 1, "text", 0, "nil1+", 1))
	hub.EmitTransient(observation.NewDeltaEvent("c1", nil, "r1", 1, "text", 0, "nil2", 2))
	// Explicit empty-string turnId MUST NOT coalesce with nil or absent turnId!
	hub.EmitTransient(map[string]any{
		"type":           observation.WatchEventTypeDelta,
		"conversationId": "c1",
		"turnId":         emptyStr,
		"requestRef":     "r1",
		"attempt":        uint64(1),
		"kind":           "text",
		"blockIndex":     0,
		"text":           "empty1+",
		"sequence":       uint64(3),
	})
	hub.EmitTransient(map[string]any{
		"type":           observation.WatchEventTypeDelta,
		"conversationId": "c1",
		"turnId":         emptyStr,
		"requestRef":     "r1",
		"attempt":        uint64(1),
		"kind":           "text",
		"blockIndex":     0,
		"text":           "empty2",
		"sequence":       uint64(4),
	})
	// Explicit commitSeq: nil MUST be rejected from coalescing AND act as causal barrier!
	hub.EmitTransient(observation.NewDeltaEvent("c1", &t1, "r-cs", 1, "text", 0, "before-null-cs", 1))
	hub.EmitTransient(map[string]any{
		"type":           observation.WatchEventTypeDelta,
		"conversationId": "c1",
		"turnId":         t1,
		"requestRef":     "r-cs",
		"attempt":        uint64(1),
		"kind":           "text",
		"blockIndex":     0,
		"text":           "has-null-cs",
		"sequence":       uint64(2),
		"commitSeq":      nil,
	})
	hub.EmitTransient(observation.NewDeltaEvent("c1", &t1, "r-cs", 1, "text", 0, "after-null-cs", 3))
	// reasoning vs text & attempt 1 vs 2
	hub.EmitTransient(observation.NewDeltaEvent("c1", &t1, "r1", 1, "reasoning", 0, "think1+", 5))
	hub.EmitTransient(observation.NewDeltaEvent("c1", &t1, "r1", 1, "reasoning", 0, "think2", 6))
	hub.EmitTransient(observation.NewDeltaEvent("c1", &t1, "r1", 1, "text", 1, "blk1", 7))
	hub.EmitTransient(observation.NewDeltaEvent("c1", &t1, "r1", 2, "text", 1, "att2", 1))
	// c2 delta in parallel, then session-wide activity clears BOTH c1 & c2 barriers!
	hub.EmitTransient(observation.NewDeltaEvent("c2", &t1, "r2", 1, "text", 0, "c2-before", 1))
	hub.EmitActivity(map[string]any{"sessionId": "s", "commitSeq": uint64(5)})
	hub.EmitTransient(observation.NewDeltaEvent("c1", &t1, "r1", 2, "text", 1, "att2-after-session-wide", 2))
	hub.EmitTransient(observation.NewDeltaEvent("c2", &t1, "r2", 1, "text", 0, "c2-after-session-wide", 2))

	expectedTexts := []string{
		"absent1+absent2",
		"nil1+nil2",
		"empty1+empty2",
		"before-null-cs",
		"has-null-cs",
		"after-null-cs",
		"think1+think2",
		"blk1",
		"att2",
		"c2-before",
	}
	for i, want := range expectedTexts {
		ev := readWatchEvent(t, stream)
		if ev["text"] != want {
			t.Fatalf("barrier check #%d: got text=%q (%+v), want %q", i, ev["text"], ev, want)
		}
	}
	if act := readWatchEvent(t, stream); act["type"] != observation.WatchEventTypeActivity {
		t.Fatalf("expected session-wide activity barrier, got %+v", act)
	}
	if after1 := readWatchEvent(t, stream); after1["text"] != "att2-after-session-wide" {
		t.Fatalf("expected c1 barrier broken by session-wide activity, got %+v", after1)
	}
	if after2 := readWatchEvent(t, stream); after2["text"] != "c2-after-session-wide" {
		t.Fatalf("expected c2 barrier broken by session-wide activity, got %+v", after2)
	}

	// Post-delivery immutability: read delta, then emit another matching delta -> previous map untouched!
	hub.EmitTransient(observation.NewDeltaEvent("c1", &t1, "r9", 1, "text", 0, "first", 1))
	delivered := readWatchEvent(t, stream)
	hub.EmitTransient(observation.NewDeltaEvent("c1", &t1, "r9", 1, "text", 0, "second", 2))
	if delivered["text"] != "first" || delivered["sequence"] != uint64(1) {
		t.Fatalf("delivered event was mutated after Next(): %+v", delivered)
	}
	second := readWatchEvent(t, stream)
	if second["text"] != "second" || second["sequence"] != uint64(2) {
		t.Fatalf("expected fresh second delta after pop, got %+v", second)
	}

	// 3. Coalescing BEFORE maxQueueItems (cap=1) & exact UTF-8 JSON byte delta accounting!
	specialChunks := []string{
		`quote"backslash\`,
		"line\nbreak\t\b\f\x00",
		"<script>&</script>",
		"sep\u2028\u2029",
		"中文世界🚀",
	}
	// Build a prototype to measure exact final JSON size after 100 coalesced chunks (crossing 9->10 and 99->100).
	var fullBuf strings.Builder
	for i := range 100 {
		fullBuf.WriteString(specialChunks[i%len(specialChunks)])
	}
	proto := observation.NewDeltaEvent("c1", &t1, "r-bytes", 1, "text", 0, fullBuf.String(), 100)
	exactFinalRaw, err := util.MarshalNoEscape(proto)
	if err != nil {
		t.Fatalf("MarshalNoEscape: %v", err)
	}
	exactFinalBytes := len(exactFinalRaw)
	if exactFinalBytes < observation.MinWatchQueueBytes {
		t.Fatalf("test setup: exactFinalBytes=%d < 1024", exactFinalBytes)
	}

	// Subscribe with maxQueueItems=1 and maxQueueBytes=exactFinalBytes (exact fit!).
	exactCfg, err := observation.ValidateAndResolveWatchOptions(observation.WatchOptions{
		ExcludeTypes:   []string{observation.WatchEventTypeSnapshot},
		MaxQueueItems:  ptrInt(1),
		MaxQueueBytes:  ptrInt(exactFinalBytes),
		CoalesceDeltas: ptrBool(true),
	}, observation.DefaultWatchDefaults())
	if err != nil {
		t.Fatalf("exactCfg: %v", err)
	}
	fitStream := hub.SubscribeWithConfig(exactCfg, nil)
	defer fitStream.Close()

	// Subscribe with maxQueueItems=1 and maxQueueBytes=exactFinalBytes-1 (MUST overflow on chunk #100!).
	overCfg := exactCfg
	overCfg.MaxQueueBytes = exactFinalBytes - 1
	overStream := hub.SubscribeWithConfig(overCfg, nil)
	defer overStream.Close()

	for i := range 100 {
		hub.EmitTransient(observation.NewDeltaEvent(
			"c1", &t1, "r-bytes", 1, "text", 0,
			specialChunks[i%len(specialChunks)],
			uint64(i+1),
		))
	}

	gotFit := readWatchEvent(t, fitStream)
	if gotFit["text"] != fullBuf.String() || gotFit["sequence"] != uint64(100) {
		t.Fatalf("exact-fit coalesced stream lost data or sequence: seq=%v len=%d wantLen=%d",
			gotFit["sequence"], len(gotFit["text"].(string)), fullBuf.Len())
	}
	if _, err := overStream.Next(t.Context()); !errors.IsCode(err, "slow-observer") {
		t.Fatalf("expected 503 slow-observer at maxQueueBytes-1, got %v", err)
	}

	// 4. P1-2: json.Number("1.0") -> 2 exact byte accounting (canonical uint64 replacement)
	//    AND monotonic sequence high-water mark (10 -> 1 keeps 10 without regression or byte drift)!
	{
		pad := strings.Repeat("p", 1100)
		tailChunk := "12345"
		// Measure exact serialized size of final event with canonical sequence: uint64(2).
		finalProto := observation.NewDeltaEvent("c1", &t1, "r-jn-inc", 1, "text", 0, pad+tailChunk, 2)
		finalRaw, err := util.MarshalNoEscape(finalProto)
		if err != nil {
			t.Fatalf("MarshalNoEscape finalProto: %v", err)
		}
		exactBytes := len(finalRaw)

		fitJNCfg, err := observation.ValidateAndResolveWatchOptions(observation.WatchOptions{
			ExcludeTypes:   []string{observation.WatchEventTypeSnapshot},
			MaxQueueItems:  ptrInt(1),
			MaxQueueBytes:  ptrInt(exactBytes),
			CoalesceDeltas: ptrBool(true),
		}, observation.DefaultWatchDefaults())
		if err != nil {
			t.Fatalf("fitJNCfg: %v", err)
		}
		overJNCfg := fitJNCfg
		overJNCfg.MaxQueueBytes = exactBytes - 1

		fitJN := hub.SubscribeWithConfig(fitJNCfg, nil)
		defer fitJN.Close()
		overJN := hub.SubscribeWithConfig(overJNCfg, nil)
		defer overJN.Close()

		// Chunk 1 uses non-canonical json.Number("1.0") (3 serialized bytes); chunk 2 advances to json.Number("2.0") -> canonical uint64(2) (1 byte, seqDelta=-2).
		hub.EmitTransient(map[string]any{
			"type":           observation.WatchEventTypeDelta,
			"conversationId": "c1",
			"turnId":         t1,
			"requestRef":     "r-jn-inc",
			"attempt":        uint64(1),
			"kind":           "text",
			"blockIndex":     0,
			"text":           pad,
			"sequence":       json.Number("1.0"),
		})
		hub.EmitTransient(map[string]any{
			"type":           observation.WatchEventTypeDelta,
			"conversationId": "c1",
			"turnId":         t1,
			"requestRef":     "r-jn-inc",
			"attempt":        uint64(1),
			"kind":           "text",
			"blockIndex":     0,
			"text":           tailChunk,
			"sequence":       json.Number("2.0"),
		})

		gotJN := readWatchEvent(t, fitJN)
		if gotJN["text"] != pad+tailChunk || gotJN["sequence"] != uint64(2) {
			t.Fatalf("json.Number coalesce mismatch: seq=%#v (%T)", gotJN["sequence"], gotJN["sequence"])
		}
		poppedRaw, err := util.MarshalNoEscape(gotJN)
		if err != nil || len(poppedRaw) != exactBytes {
			t.Fatalf("popped byte length %d != expected exactBytes %d (err=%v)", len(poppedRaw), exactBytes, err)
		}
		if _, err := overJN.Next(t.Context()); !errors.IsCode(err, "slow-observer") {
			t.Fatalf("expected 503 slow-observer at exactBytes-1 for json.Number coalesce, got %v", err)
		}
	}

	{
		// Monotonic high-water mark: sequence 10 followed by out-of-order sequence 1 MUST keep 10 and preserve exact byte count!
		pad := strings.Repeat("m", 1100)
		tailChunk := "end!"
		protoHi := observation.NewDeltaEvent("c1", &t1, "r-seq-hi", 1, "text", 0, pad+tailChunk, 10)
		hiRaw, err := util.MarshalNoEscape(protoHi)
		if err != nil {
			t.Fatalf("MarshalNoEscape protoHi: %v", err)
		}
		exactHiBytes := len(hiRaw)

		fitHiCfg, err := observation.ValidateAndResolveWatchOptions(observation.WatchOptions{
			ExcludeTypes:   []string{observation.WatchEventTypeSnapshot},
			MaxQueueItems:  ptrInt(1),
			MaxQueueBytes:  ptrInt(exactHiBytes),
			CoalesceDeltas: ptrBool(true),
		}, observation.DefaultWatchDefaults())
		if err != nil {
			t.Fatalf("fitHiCfg: %v", err)
		}
		overHiCfg := fitHiCfg
		overHiCfg.MaxQueueBytes = exactHiBytes - 1

		fitHi := hub.SubscribeWithConfig(fitHiCfg, nil)
		defer fitHi.Close()
		overHi := hub.SubscribeWithConfig(overHiCfg, nil)
		defer overHi.Close()

		hub.EmitTransient(observation.NewDeltaEvent("c1", &t1, "r-seq-hi", 1, "text", 0, pad, 10))
		hub.EmitTransient(observation.NewDeltaEvent("c1", &t1, "r-seq-hi", 1, "text", 0, tailChunk, 1))

		gotHi := readWatchEvent(t, fitHi)
		if gotHi["text"] != pad+tailChunk || gotHi["sequence"] != uint64(10) {
			t.Fatalf("monotonic sequence regression: got seq=%#v (%T), want uint64(10)", gotHi["sequence"], gotHi["sequence"])
		}
		poppedHiRaw, err := util.MarshalNoEscape(gotHi)
		if err != nil || len(poppedHiRaw) != exactHiBytes {
			t.Fatalf("popped high-water byte length %d != exactHiBytes %d (err=%v)", len(poppedHiRaw), exactHiBytes, err)
		}
		if _, err := overHi.Next(t.Context()); !errors.IsCode(err, "slow-observer") {
			t.Fatalf("expected 503 slow-observer at exactHiBytes-1 for monotonic sequence, got %v", err)
		}
	}
}

// ==================== 2. Views & Read-Time 15-Code Turn Projection ====================

func TestViewsActivitySessionInspectorSummaryAndReadTimeTurnProjection(t *testing.T) {
	j, jPath, artDir := openTestJournal(t, "sess-views")
	appendWithTimeline(t, j, baseSessionChanges("sess-views", "p/m1", "medium", map[string]any{"tenant": "t1"}), "branch-1")
	appendWithTimeline(t, j, []storage.Change{
		{ID: records.ConversationKey("child"), Value: map[string]any{
			"conversationId":  "child",
			"parentId":        "main",
			"depth":           1,
			"remainingDepth":  1,
			"maxDepthCeiling": 2,
			"profileKey":      "worker",
			"createdBy":       map[string]any{"kind": "delegation"},
			"toolPool":        map[string]any{"mode": "locked", "tools": []any{}},
			"retention":       "persistent",
			"activeBinding": map[string]any{
				"model":        "p/m2",
				"allowAskUser": false,
				"loadedSkills": []any{},
			},
			"lifecycle":      "active",
			"activeTurnId":   "t-child",
			"activeBranchId": "branch-1",
			"messageCount":   0,
			"stagedEvents":   []any{},
			"createdAt":      "2026-01-01T00:00:05.000Z",
		}},
		{ID: records.TaskBoardKey("child"), Value: map[string]any{
			"conversationId": "child",
			"rev":            2,
			"activeHeadline": "Indexing",
			"summary":        map[string]any{"rev": 2, "total": 2, "inProgress": 1, "done": 1},
			"items":          []any{},
		}},
		{ID: records.InteractionKey("hitl-1"), Value: map[string]any{
			"interactionId":  "hitl-1",
			"conversationId": "child",
			"status":         "pending",
			"kind":           "ask_user",
			"createdAt":      "2026-01-01T00:00:06.000Z",
		}},
	}, "branch-1")

	core, err := host.NewSessionCore(host.SessionCoreConfig{
		SessionID:    "sess-views",
		ArtifactsDir: artDir,
		Journal:      j,
	})
	if err != nil {
		t.Fatalf("NewSessionCore: %v", err)
	}

	var act map[string]any
	var sessView *observation.SessionView
	err = core.WithState(t.Context(), func(st *host.SessionState) error {
		act = observation.BuildActivityView(st)
		var vErr error
		sessView, vErr = observation.BuildSessionView(st, &host.ImplementationStatus{
			BoundHash:     "h1",
			AvailableHash: "h1",
			Compatible:    true,
		})
		return vErr
	})
	if err != nil {
		t.Fatalf("BuildSessionView: %v", err)
	}

	if act["sessionId"] != "sess-views" || act["pendingInteractionCount"] != 1 {
		t.Fatalf("unexpected ActivityView: %+v", act)
	}
	actConvs := act["conversations"].([]map[string]any)
	if len(actConvs) != 2 || actConvs[0]["model"] != "p/m1" || actConvs[0]["effort"] != "medium" {
		t.Fatalf("unexpected main activity conv: %+v", actConvs)
	}
	if _, hasEff := actConvs[1]["effort"]; hasEff {
		t.Fatalf("child with unset effort must omit effort key: %+v", actConvs[1])
	}
	if actConvs[1]["activeHeadline"] != "Indexing" || actConvs[1]["pendingInteractions"] != 1 {
		t.Fatalf("unexpected child activity conv: %+v", actConvs[1])
	}

	if sessView.RootConversationID != "main" || sessView.ForegroundConversationID != "main" ||
		sessView.BranchID != "branch-1" || !sessView.Compatible || sessView.Metadata["tenant"] != "t1" {
		t.Fatalf("unexpected SessionView: %+v", sessView)
	}
	if sessView.UpdatedAt != "2026-01-01T00:00:05.000Z" {
		t.Fatalf("expected derived updatedAt=2026-01-01T00:00:05.000Z, got %s", sessView.UpdatedAt)
	}

	// Lock-free InspectorSessionView on pinned read-only journal (ZERO preads, exact 11 fields, NO implementation).
	roJ, err := storage.OpenPinnedReadOnly(jPath, storage.JournalOpenOptions{
		SessionID:    "sess-views",
		ArtifactsDir: artDir,
	})
	if err != nil {
		t.Fatalf("OpenPinnedReadOnly: %v", err)
	}
	defer roJ.Close()
	roJ.ResetPreadCount()

	inspView, err := observation.BuildInspectorSessionView(roJ, "sess-views")
	if err != nil {
		t.Fatalf("BuildInspectorSessionView: %v", err)
	}
	if roJ.PreadCount() != 0 {
		t.Fatalf("InspectorSessionView must perform 0 preads, got %d", roJ.PreadCount())
	}
	inspMap := inspView.ToMap()
	if len(inspMap) != 11 {
		t.Fatalf("InspectorSessionView MUST have exact 11 fields, got %d: %+v", len(inspMap), inspMap)
	}
	if _, hasImpl := inspMap["implementation"]; hasImpl {
		t.Fatalf("InspectorSessionView must NOT include implementation")
	}

	// SessionSummary statuses ("ok", "unsupported_schema", "corrupt").
	okSum := observation.SessionSummaryFromManifest("sess-views", true, j.ComputeSummary())
	if okSum.Status != observation.SessionSummaryStatusOK || !okSum.IsOpen || *okSum.ConversationCount != 2 {
		t.Fatalf("unexpected ok summary: %+v", okSum)
	}
	oldVer := uint64(6)
	unsupSum := observation.SessionSummaryUnsupportedSchema("s-old", &oldVer)
	if unsupSum.Status != observation.SessionSummaryStatusUnsupportedSchema || *unsupSum.ErrorCode != "session-schema-unsupported" {
		t.Fatalf("unexpected unsupported summary: %+v", unsupSum)
	}
	corSum := observation.SessionSummaryCorrupt("s-bad")
	if corSum.Status != observation.SessionSummaryStatusCorrupt || *corSum.ErrorCode != "corrupt-session" {
		t.Fatalf("unexpected corrupt summary: %+v", corSum)
	}

	// ReadTimeTurnProjection: full 15-code table + non-model omission + prose sanitization.
	for _, code := range errors.RetryableModelCodes {
		raw := map[string]any{
			"turnId": "t-" + code,
			"status": "failed",
			"error":  map[string]any{"code": code},
		}
		proj := observation.ReadTimeTurnProjection(raw)
		if proj["retryable"] != true {
			t.Fatalf("code %q: expected retryable=true, got %+v", code, proj)
		}
		if _, leaked := raw["retryable"]; leaked {
			t.Fatalf("ReadTimeTurnProjection must not mutate input map")
		}
	}
	for _, code := range errors.NonRetryableModelCodes {
		raw := map[string]any{
			"turnId": "t-" + code,
			"status": "failed",
			"error":  map[string]any{"code": code},
		}
		proj := observation.ReadTimeTurnProjection(raw)
		if proj["retryable"] != false {
			t.Fatalf("code %q: expected retryable=false, got %+v", code, proj)
		}
	}
	for _, nonModel := range []string{"turn-step-limit", "turn-duration-exceeded", "storage-failed", "cancelled"} {
		raw := map[string]any{
			"turnId": "t-" + nonModel,
			"status": "failed",
			"error": map[string]any{
				"code":    nonModel,
				"details": map[string]any{"limit": 10},
			},
		}
		proj := observation.ReadTimeTurnProjection(raw)
		if _, hasR := proj["retryable"]; hasR {
			t.Fatalf("non-model code %q must omit retryable, got %+v", nonModel, proj)
		}
		det := proj["details"].(map[string]any)
		if det["limit"] != 10 {
			t.Fatalf("expected non-model details preserved, got %+v", det)
		}
	}
	// Model diagnostic allowlist: preserves bounded unredacted upstream.message & strips unknown keys.
	proseTurn := observation.ReadTimeTurnProjection(map[string]any{
		"turnId": "t-prose",
		"status": "failed",
		"error": map[string]any{
			"code": "model-error",
			"details": map[string]any{
				"upstream": map[string]any{"type": "server_error", "message": "raw upstream message", "extra": "drop"},
				"unknown":  "drop",
			},
		},
	})
	detMap := proseTurn["details"].(map[string]any)
	up := detMap["upstream"].(map[string]any)
	if detMap["unknown"] != nil || up["type"] != "server_error" || up["message"] != "raw upstream message" || up["extra"] != nil {
		t.Fatalf("expected bounded upstream preserved and unknown keys stripped in read-time details, got %+v", detMap)
	}
}

// ==================== 3. Branches & TurnsInBranch ====================

func TestBranchesAndTurnsInBranch(t *testing.T) {
	j, _, _ := openTestJournal(t, "sess-branches")
	b1 := appendWithTimeline(t, j, baseSessionChanges("sess-branches", "p/m1", "", nil), "branch-a")
	tl1, _ := j.Timeline()
	baseNodeID := tl1.Current.Head

	// Add a failed turn (retryable transport) and a non-model failed turn on branch-a,
	// plus switch foreground to "child" on branch-a.
	appendWithTimeline(t, j, []storage.Change{
		{ID: records.ConversationKey("child"), Value: map[string]any{
			"conversationId": "child", "parentId": "main", "depth": 1, "remainingDepth": 1,
			"maxDepthCeiling": 2, "profileKey": "worker", "createdBy": map[string]any{"kind": "host"},
			"toolPool": map[string]any{"mode": "locked", "tools": []any{}}, "retention": "persistent",
			"activeBinding": map[string]any{"model": "p/m1", "allowAskUser": false, "loadedSkills": []any{}},
			"lifecycle":     "idle", "activeTurnId": nil, "activeBranchId": "branch-a",
			"messageCount": 0, "stagedEvents": []any{}, "createdAt": "2026-01-01T00:00:02.000Z",
		}},
		{ID: records.SessionMetaKey, Value: map[string]any{
			"sessionId":                "sess-branches",
			"schemaVersion":            records.SessionSchemaVersion,
			"rootConversationId":       "main",
			"rootProfileId":            "default",
			"foregroundConversationId": "child",
			"createdAt":                "2026-01-01T00:00:00.000Z",
		}},
		{ID: records.TurnKey("child", "t-rate"), Value: map[string]any{
			"turnId":         "t-rate",
			"conversationId": "child",
			"requestId":      "r-1",
			"branchId":       "branch-a",
			"status":         "failed",
			"error":          map[string]any{"code": "rate-limit", "details": map[string]any{"status": 429, "retryAfterMs": 1500}},
			"createdAt":      "2026-01-01T00:00:03.000Z",
		}},
	}, "branch-a")

	// Rewind to baseNodeID creating branch-b where foreground is back to "main".
	rewindJournalToNode(t, j, baseNodeID, "branch-b",
		[]string{records.ConversationKey("child"), records.TurnKey("child", "t-rate")},
		[]storage.Change{
			{ID: records.SessionMetaKey, Value: map[string]any{
				"sessionId":                "sess-branches",
				"schemaVersion":            records.SessionSchemaVersion,
				"rootConversationId":       "main",
				"rootProfileId":            "default",
				"foregroundConversationId": "main",
				"createdAt":                "2026-01-01T00:00:00.000Z",
			}},
		},
	)
	appendWithTimeline(t, j, []storage.Change{
		{ID: records.TurnKey("main", "t-main"), Value: map[string]any{
			"turnId":         "t-main",
			"conversationId": "main",
			"requestId":      "r-2",
			"branchId":       "branch-b",
			"status":         "failed",
			"error":          map[string]any{"code": "context-overflow"},
			"createdAt":      "2026-01-01T00:00:04.000Z",
		}},
	}, "branch-b")

	// Zero-pread Branches check.
	j.ResetPreadCount()
	branches, err := observation.Branches(j)
	if err != nil {
		t.Fatalf("Branches: %v", err)
	}
	if j.PreadCount() != 0 {
		t.Fatalf("Branches must perform 0 preads, got %d", j.PreadCount())
	}
	if len(branches) != 2 || branches[0].BranchID != "branch-a" || !branches[0].Frozen || branches[0].IsCurrent ||
		branches[1].BranchID != "branch-b" || branches[1].Frozen || !branches[1].IsCurrent || branches[1].BaseSeq != b1.Seq {
		t.Fatalf("unexpected branches: %+v", branches)
	}

	// Frozen branch-a with empty conversationID resolves foreground="child" and injects retryable=true!
	frozenTurns, err := observation.TurnsInBranch(j, "branch-a", "")
	if err != nil {
		t.Fatalf("TurnsInBranch frozen: %v", err)
	}
	if len(frozenTurns) != 1 || frozenTurns[0]["turnId"] != "t-rate" || frozenTurns[0]["retryable"] != true {
		t.Fatalf("unexpected frozen branch turns: %+v", frozenTurns)
	}
	if det := frozenTurns[0]["details"].(map[string]any); det["status"] != uint64(429) {
		t.Fatalf("expected sanitized top-level details status=429, got %+v", det)
	}

	// Active branch-b with empty conversationID resolves foreground="main" and injects retryable=false!
	activeTurns, err := observation.TurnsInBranch(j, "", "")
	if err != nil {
		t.Fatalf("TurnsInBranch active: %v", err)
	}
	if len(activeTurns) != 1 || activeTurns[0]["turnId"] != "t-main" || activeTurns[0]["retryable"] != false {
		t.Fatalf("unexpected active branch turns: %+v", activeTurns)
	}

	// Unknown branch -> 404 branch-not-found; unknown conv -> 404 conversation-not-found.
	if _, err := observation.TurnsInBranch(j, "no-such-branch", ""); !errors.IsCode(err, "branch-not-found") {
		t.Fatalf("expected 404 branch-not-found, got %v", err)
	}
	if _, err := observation.TurnsInBranch(j, "branch-b", "child"); !errors.IsCode(err, "conversation-not-found") {
		t.Fatalf("expected 404 conversation-not-found for child on branch-b, got %v", err)
	}
}

// ==================== 4. MessagesPage & MessageSummaries ====================

func TestQueryMessagesPageAndMessageSummaries(t *testing.T) {
	j, _, _ := openTestJournal(t, "sess-msgs")
	appendWithTimeline(t, j, baseSessionChanges("sess-msgs", "p/m1", "", nil), "branch-1")

	// Large response body (> 8 KiB) to test externalized responseRef shallow hydration.
	bigText := strings.Repeat("Z", 10_000)
	appendWithTimeline(t, j, []storage.Change{
		{ID: records.MessageKey("main", 0), Value: map[string]any{
			"index": 0, "role": "user", "content": "hello world", "createdAt": "2026-01-01T00:00:01.000Z", "turnId": "t1",
		}},
		{ID: records.RequestKey("req-big"), Value: map[string]any{
			"requestRef": "req-big",
			"owner":      map[string]any{"conversationId": "main", "turnId": "t1"},
			"model":      "p/m1",
			"purpose":    "turn",
			"result": map[string]any{
				"text":   bigText,
				"blocks": []any{map[string]any{"type": "text", "text": bigText}},
				"stop":   "stop",
			},
		}},
		{ID: records.MessageKey("main", 1), Value: map[string]any{
			"index":       1,
			"role":        "assistant",
			"content":     bigText,
			"blocks":      []any{map[string]any{"type": "text", "text": bigText}},
			"responseRef": "req-big",
			"turnId":      "t1",
			"createdAt":   "2026-01-01T00:00:02.000Z",
		}},
		{ID: records.MessageKey("main", 2), Value: map[string]any{
			"index": 2, "role": "tool", "callRef": "c1", "callId": "cid-1", "name": "bash",
			"content": "exit 0", "isError": false, "turnId": "t1", "createdAt": "2026-01-01T00:00:03.000Z",
		}},
		{ID: records.MessageKey("main", 3), Value: map[string]any{
			"index": 3, "role": "event", "event": "delegation_settled",
			"content": "child finished " + strings.Repeat("🌟", 200),
			"turnId":  "t1", "createdAt": "2026-01-01T00:00:04.000Z",
		}},
		{ID: records.MessageKey("main", 4), Value: map[string]any{
			"index": 4, "role": "user", "content": "thanks", "createdAt": "2026-01-01T00:00:05.000Z", "turnId": "t2",
		}},
	}, "branch-1")

	// Latest limit=2 -> indices [3, 4], hasOlder=true, hasNewer=false.
	p1, err := observation.QueryMessagesPage(j, observation.MessagesPageLatest(2), observation.MessagesPageOptions{})
	if err != nil {
		t.Fatalf("QueryMessagesPage latest: %v", err)
	}
	if p1.TotalMessages != 5 || len(p1.Items) != 2 || !p1.HasOlder || p1.HasNewer {
		t.Fatalf("unexpected page 1: %+v", p1)
	}
	if idx0, _ := util.ParseSafeNonNegInt(p1.Items[0]["index"]); idx0 != 3 {
		t.Fatalf("expected ascending items [3,4], got first=%v", idx0)
	}

	// Follow OlderCursor to get [1, 2], verifying shallow-hydrated 10 KB responseRef content!
	olderCur := p1.OlderCursor()
	if olderCur == "" {
		t.Fatal("expected non-empty OlderCursor")
	}
	p2, err := observation.QueryMessagesPage(j, observation.MessagesPageQuery{Cursor: olderCur, Limit: 2}, observation.MessagesPageOptions{})
	if err != nil {
		t.Fatalf("QueryMessagesPage via OlderCursor: %v", err)
	}
	if len(p2.Items) != 2 || !p2.HasOlder || !p2.HasNewer {
		t.Fatalf("unexpected page 2: len=%d older=%v newer=%v", len(p2.Items), p2.HasOlder, p2.HasNewer)
	}
	if p2.Items[0]["content"] != bigText || p2.Items[0]["responseRef"] != "req-big" {
		t.Fatalf("expected hydrated 10 KB responseRef message at index 1, got len=%d", len(fmt.Sprint(p2.Items[0]["content"])))
	}

	// Around with MaxBytes (1-item progress floor).
	tinyCap := 10
	pAround, err := observation.QueryMessagesPage(j, observation.MessagesPageAround(1, 1, 1), observation.MessagesPageOptions{
		MaxBytes: &tinyCap,
	})
	if err != nil {
		t.Fatalf("QueryMessagesPage around maxBytes: %v", err)
	}
	if len(pAround.Items) != 1 {
		t.Fatalf("expected 1-item progress floor under tiny maxBytes, got %d", len(pAround.Items))
	}

	// Invalid cursors -> 400 invalid-cursor!
	for _, bad := range []string{"not-a-cursor", "-1", "00", "9007199254740992", "!!!"} {
		_, err := observation.QueryMessagesPage(j, observation.MessagesPageQuery{Cursor: bad}, observation.MessagesPageOptions{})
		if !errors.IsCode(err, "invalid-cursor") {
			t.Fatalf("cursor %q: expected 400 invalid-cursor, got %v", bad, err)
		}
	}
	// Contradicting branchId with cursor -> 400 invalid-cursor!
	if _, err := observation.QueryMessagesPage(j, observation.MessagesPageQuery{Cursor: olderCur}, observation.MessagesPageOptions{BranchID: "other-branch"}); !errors.IsCode(err, "invalid-cursor") {
		t.Fatalf("expected 400 invalid-cursor on contradicting branchId, got %v", err)
	}
	// Limit > 500 -> 400 invalid-arguments.
	if _, err := observation.QueryMessagesPage(j, observation.MessagesPageLatest(501), observation.MessagesPageOptions{}); !errors.IsCode(err, "invalid-arguments") {
		t.Fatalf("expected 400 invalid-arguments for limit 501, got %v", err)
	}

	// MessageSummaries: ZERO body preads, native role:"event" (NO synthetic), preview truncation, role filter!
	j.ResetPreadCount()
	previewLen := 20
	sumPage, err := observation.MessageSummaries(j, observation.MessageSummariesOptions{
		MaxPreviewChars: &previewLen,
	})
	if err != nil {
		t.Fatalf("MessageSummaries: %v", err)
	}
	if j.PreadCount() != 0 {
		t.Fatalf("MessageSummaries MUST perform 0 body preads, got %d", j.PreadCount())
	}
	if sumPage.TotalMessages != 5 || sumPage.TotalMatching != 5 || len(sumPage.Items) != 5 {
		t.Fatalf("unexpected summaries page: %+v", sumPage)
	}
	// Tool message createdAt is nil, carries callRef/name/isError.
	toolSum := sumPage.Items[2]
	if toolSum.Role != "tool" || toolSum.CreatedAt != nil || toolSum.CallRef != "c1" || toolSum.Name != "bash" || *toolSum.IsError {
		t.Fatalf("unexpected tool summary: %+v", toolSum)
	}
	// Native event message carries Event="delegation_settled", NO synthetic field, preview truncated to 20 runes.
	evSum := sumPage.Items[3]
	if evSum.Role != "event" || evSum.Event != "delegation_settled" || utf8.RuneCountInString(evSum.Preview) != 20 {
		t.Fatalf("unexpected event summary: %+v", evSum)
	}
	sumMap := sumPage.ToMap()
	evMap := sumMap["items"].([]map[string]any)[3]
	if _, hasSynthetic := evMap["synthetic"]; hasSynthetic {
		t.Fatalf("MessageSummary must NEVER emit synthetic field: %+v", evMap)
	}

	// Role filter ["event", "tool"].
	filtered, err := observation.MessageSummaries(j, observation.MessageSummariesOptions{
		Roles: []string{"event", "tool"},
	})
	if err != nil {
		t.Fatalf("MessageSummaries role filter: %v", err)
	}
	if filtered.TotalMessages != 5 || filtered.TotalMatching != 2 || len(filtered.Items) != 2 {
		t.Fatalf("unexpected filtered summaries: %+v", filtered)
	}
	// Invalid role -> 400 invalid-arguments.
	if _, err := observation.MessageSummaries(j, observation.MessageSummariesOptions{Roles: []string{"bogus"}}); !errors.IsCode(err, "invalid-arguments") {
		t.Fatalf("expected 400 invalid-arguments for bogus role, got %v", err)
	}

	// Explicit MaxPreviewChars = 0 is valid and yields empty previews; cursor + limit pagination works cleanly.
	zeroPrev := 0
	pSum1, err := observation.MessageSummaries(j, observation.MessageSummariesOptions{
		Limit:           2,
		MaxPreviewChars: &zeroPrev,
	})
	if err != nil {
		t.Fatalf("MessageSummaries zero preview: %v", err)
	}
	if len(pSum1.Items) != 2 || pSum1.Items[0].Preview != "" || pSum1.NextCursor == nil || *pSum1.NextCursor != 2 {
		t.Fatalf("unexpected paginated zero-preview summaries: %+v", pSum1)
	}
	pSum2, err := observation.MessageSummaries(j, observation.MessageSummariesOptions{
		Cursor: *pSum1.NextCursor,
		Limit:  10,
	})
	if err != nil || len(pSum2.Items) != 3 || pSum2.NextCursor != nil {
		t.Fatalf("unexpected second summaries page: page=%+v err=%v", pSum2, err)
	}

	// Plain numeric cursor + NewerCursor traversal.
	pPlain, err := observation.QueryMessagesPage(j, observation.MessagesPageQuery{Cursor: "1", Limit: 2}, observation.MessagesPageOptions{})
	if err != nil || len(pPlain.Items) != 2 {
		t.Fatalf("plain numeric cursor failed: page=%+v err=%v", pPlain, err)
	}
	if idx0, _ := util.ParseSafeNonNegInt(pPlain.Items[0]["index"]); idx0 != 2 {
		t.Fatalf("expected plain cursor '1' (default after) to start at index 2, got %v", idx0)
	}
	newerCur := pPlain.NewerCursor()
	if newerCur == "" {
		t.Fatal("expected non-empty NewerCursor")
	}
	pTail, err := observation.QueryMessagesPage(j, observation.MessagesPageQuery{Cursor: newerCur, Limit: 5}, observation.MessagesPageOptions{})
	if err != nil || len(pTail.Items) != 1 || pTail.HasNewer {
		t.Fatalf("NewerCursor traversal failed: page=%+v err=%v", pTail, err)
	}
}

// ==================== 5. ToolFacts & IncludeArguments Hydration ====================

func TestToolFactsInBranchByRefsAndArgumentsHydration(t *testing.T) {
	j, _, artDir := openTestJournal(t, "sess-tools")
	appendWithTimeline(t, j, baseSessionChanges("sess-tools", "p/m1", "", nil), "branch-1")

	// Prepare offloaded rawArguments (> 64 KiB) and offloaded prepared (> 64 KiB) + inline falsy prepared (false, 0, "", {}).
	bigRaw := `{"payload":"` + strings.Repeat("k", 70_000) + `"}`
	storedRaw, rawBytes, rawRef, oversized, err := tools.PersistRawArguments(artDir, bigRaw)
	if err != nil || oversized || rawRef == "" {
		t.Fatalf("PersistRawArguments: err=%v oversized=%v ref=%q", err, oversized, rawRef)
	}
	bigPrepVal := map[string]any{"data": strings.Repeat("p", 70_000)}
	storedPrep, err := tools.PersistPreparedArguments(artDir, bigPrepVal)
	if err != nil {
		t.Fatalf("PersistPreparedArguments: %v", err)
	}
	evBig, err := tools.StoreEvidence(artDir, "sess-tools", "c-offload", map[string]any{"blob": strings.Repeat("e", 10_000)})
	if err != nil {
		t.Fatalf("StoreEvidence: %v", err)
	}

	appendWithTimeline(t, j, []storage.Change{
		{ID: records.CallKey("c-falsy-bool"), Value: map[string]any{
			"callRef": "c-falsy-bool", "callId": "id-1", "conversationId": "main",
			"turnId": "t1", "requestId": "r1", "name": "toggle", "status": "succeeded",
			"dispatchStarted": true, "rawArguments": "false", "prepared": false,
			"schedule": map[string]any{"batchRef": "b1", "ack": "queued", "delivered": false},
		}},
		{ID: records.CallKey("c-falsy-zero"), Value: map[string]any{
			"callRef": "c-falsy-zero", "conversationId": "main",
			"turnId": "t1", "requestId": "r1", "name": "num", "status": "succeeded",
			"dispatchStarted": true, "rawArguments": "0", "prepared": 0,
			"schedule": map[string]any{"batchRef": "b1", "callId": "id-2", "ack": "running", "delivered": true},
		}},
		{ID: records.CallKey("c-falsy-empty"), Value: map[string]any{
			"callRef": "c-falsy-empty", "conversationId": "main",
			"turnId": "t1", "requestId": "r1", "name": "empty", "status": "succeeded",
			"dispatchStarted": true, "rawArguments": `""`, "prepared": "",
		}},
		{ID: records.CallKey("c-falsy-obj"), Value: map[string]any{
			"callRef": "c-falsy-obj", "conversationId": "main",
			"turnId": "t1", "requestId": "r1", "name": "obj", "status": "succeeded",
			"dispatchStarted": true, "rawArguments": `{}`, "prepared": map[string]any{},
		}},
		{ID: records.CallKey("c-offload"), Value: map[string]any{
			"callRef": "c-offload", "callId": "id-off", "conversationId": "main",
			"turnId": "t1", "requestId": "r1", "name": "big_tool", "status": "succeeded",
			"dispatchStarted": true, "rawArguments": storedRaw, "prepared": storedPrep,
			"evidence": map[string]any{"artifactRef": evBig.ArtifactRef, "bytes": evBig.Bytes},
		}},
		{ID: records.CallKey("c-oversized"), Value: map[string]any{
			"callRef": "c-oversized", "conversationId": "main",
			"turnId": "t1", "requestId": "r1", "name": "huge", "status": "failed",
			"dispatchStarted": false, "argumentsOversized": true, "argumentsBytes": 2_500_000,
			"prepared": nil,
		}},
	}, "branch-1")

	// 1. Default IncludeArguments=false, IncludeValues=false -> ZERO artifacts/ disk reads!
	factsDefault, err := observation.ToolFactsInBranch(j, "", "main", observation.ToolFactsOptions{ArtifactsDir: artDir})
	if err != nil {
		t.Fatalf("ToolFactsInBranch default: %v", err)
	}
	if len(factsDefault) != 6 {
		t.Fatalf("expected 6 tool facts, got %d", len(factsDefault))
	}
	// Check c-offload metadata without disk reads.
	offFact := factsDefault[4]
	if offFact["argumentsArtifactRef"] != rawRef || offFact["preparedArtifactRef"] == nil {
		t.Fatalf("expected offload refs on c-offload: %+v", offFact)
	}
	if _, hasRaw := offFact["rawArguments"]; hasRaw {
		t.Fatalf("default ToolFacts must not include rawArguments")
	}
	if _, hasVal := offFact["value"]; hasVal {
		t.Fatalf("default ToolFacts must not include value")
	}
	// Check schedule.delivered omitted when false, present when true.
	if _, hasDel := factsDefault[0]["schedule"].(map[string]any)["delivered"]; hasDel {
		t.Fatalf("schedule.delivered must be omitted when false")
	}
	if factsDefault[1]["schedule"].(map[string]any)["delivered"] != true || factsDefault[1]["callId"] != "id-2" {
		t.Fatalf("expected schedule.delivered=true & callId fallback: %+v", factsDefault[1])
	}

	// 2. IncludeArguments=true & IncludeValues=true -> hydrates falsy prepared, offloaded args/prepared, omits oversized rawArguments!
	byRefs, err := observation.ToolFactsByRefs(j, "", []string{
		"c-falsy-bool", "c-falsy-zero", "c-falsy-empty", "c-falsy-obj", "c-offload", "c-oversized", "c-falsy-bool", "c-missing",
	}, observation.ToolFactsByRefsOptions{
		IncludeArguments: true,
		IncludeValues:    true,
		ArtifactsDir:     artDir,
	})
	if err != nil {
		t.Fatalf("ToolFactsByRefs hydrated: %v", err)
	}
	if len(byRefs.Items) != 6 || !slices.Equal(byRefs.Missing, []string{"c-missing"}) {
		t.Fatalf("unexpected dedup/missing: items=%d missing=%v", len(byRefs.Items), byRefs.Missing)
	}
	if byRefs.Items[0]["prepared"] != false {
		t.Fatalf("falsy bool prepared must be preserved, got %#v", byRefs.Items[0]["prepared"])
	}
	if n, ok := util.ParseSafeNonNegInt(byRefs.Items[1]["prepared"]); !ok || n != 0 {
		t.Fatalf("falsy 0 prepared must be preserved, got %#v", byRefs.Items[1]["prepared"])
	}
	if byRefs.Items[2]["prepared"] != "" {
		t.Fatalf("falsy empty string prepared must be preserved, got %#v", byRefs.Items[2]["prepared"])
	}
	if obj, ok := byRefs.Items[3]["prepared"].(map[string]any); !ok || len(obj) != 0 {
		t.Fatalf("falsy empty object prepared must be preserved, got %#v", byRefs.Items[3]["prepared"])
	}
	if byRefs.Items[4]["rawArguments"] != bigRaw {
		t.Fatalf("expected hydrated offloaded rawArguments (%d bytes)", rawBytes)
	}
	if !reflect.DeepEqual(byRefs.Items[4]["prepared"], bigPrepVal) {
		t.Fatalf("expected hydrated offloaded prepared")
	}
	if byRefs.Items[4]["value"] == nil {
		t.Fatalf("expected hydrated evidence value")
	}
	if _, hasRaw := byRefs.Items[5]["rawArguments"]; hasRaw {
		t.Fatalf("oversized call must omit rawArguments even when IncludeArguments=true")
	}
	if _, hasPrep := byRefs.Items[5]["prepared"]; hasPrep {
		t.Fatalf("nil prepared must be omitted")
	}

	// 3. Tamper offloaded arguments artifact -> default succeeds (0 disk reads), IncludeArguments=true returns 503 artifact-unavailable!
	rawPath := filepath.Join(artDir, rawRef+".json")
	if err := os.WriteFile(rawPath, []byte(`{"raw":"tampered"}`), 0o644); err != nil {
		t.Fatalf("tamper write: %v", err)
	}
	if _, err := observation.ToolFactsByRefs(j, "", []string{"c-offload"}, observation.ToolFactsByRefsOptions{
		IncludeArguments: false,
		ArtifactsDir:     artDir,
	}); err != nil {
		t.Fatalf("default IncludeArguments=false must NOT touch tampered artifact: %v", err)
	}
	if _, err := observation.ToolFactsByRefs(j, "", []string{"c-offload"}, observation.ToolFactsByRefsOptions{
		IncludeArguments: true,
		ArtifactsDir:     artDir,
	}); !errors.IsCode(err, "artifact-unavailable") {
		t.Fatalf("expected 503 artifact-unavailable on tampered arguments artifact, got %v", err)
	}

	// 4. ToolValueInBranch (offloaded + missing) and Max 256 refs guard & empty ref guard.
	valLoaded, err := observation.ToolValueInBranch(j, "", "c-offload", artDir)
	if err != nil || valLoaded == nil {
		t.Fatalf("ToolValueInBranch c-offload: val=%v err=%v", valLoaded, err)
	}
	if missingVal, err := observation.ToolValueInBranch(j, "", "c-missing", artDir); err != nil || missingVal != nil {
		t.Fatalf("ToolValueInBranch missing: val=%v err=%v", missingVal, err)
	}
	tooMany := make([]string, observation.MaxToolFactsByRefs+1)
	for i := range tooMany {
		tooMany[i] = fmt.Sprintf("c-%d", i)
	}
	if _, err := observation.ToolFactsByRefs(j, "", tooMany, observation.ToolFactsByRefsOptions{}); !errors.IsCode(err, "invalid-arguments") {
		t.Fatalf("expected 400 invalid-arguments for >256 refs, got %v", err)
	}
	if _, err := observation.ToolFactsByRefs(j, "", []string{"   "}, observation.ToolFactsByRefsOptions{}); !errors.IsCode(err, "invalid-arguments") {
		t.Fatalf("expected 400 invalid-arguments for whitespace ref, got %v", err)
	}
}

// ==================== 6. ArtifactSource 8-Tier Priority & ReadArtifact ====================

func TestArtifactSourceEightTierPriorityAndReadArtifact(t *testing.T) {
	j, _, artDir := openTestJournal(t, "sess-art")
	appendWithTimeline(t, j, baseSessionChanges("sess-art", "p/m1", "", nil), "branch-a")
	tl0, _ := j.Timeline()
	baseNodeID := tl0.Current.Head

	// Create distinct content-addressed files for each tier, plus a collision digest shared across multiple tiers!
	// Collision test: write one valid JSON file > 64 KiB so its exact SHA-256 can appear in ALL tiers:
	// (a1) evidence, (a2) arguments, (a3) prepared, (c) continuationDigest, (d1) receiptImage, (d2) messageImage.
	sharedPayload := []byte(`{"blocks":[{"type":"text","text":"` + strings.Repeat("S", 70_000) + `"}]}`)
	sharedHash, err := storage.WriteVerifiedArtifact(artDir, ".json", sharedPayload)
	if err != nil {
		t.Fatalf("WriteVerifiedArtifact json: %v", err)
	}
	// Also write a .bin for binary image tests.
	imgPayload := bytes.Repeat([]byte{0x89, 'P', 'N', 'G'}, 3000) // 12 KiB > 8 KiB
	imgHash, err := storage.WriteVerifiedArtifact(artDir, ".bin", imgPayload)
	if err != nil {
		t.Fatalf("WriteVerifiedArtifact bin: %v", err)
	}
	eventImgPayload := bytes.Repeat([]byte{0x89, 'P', 'N', 'G'}, 3100)
	eventImgHash, err := storage.WriteVerifiedArtifact(artDir, ".bin", eventImgPayload)
	if err != nil {
		t.Fatalf("WriteVerifiedArtifact event bin: %v", err)
	}
	inlineImgSHA := util.SHA256Hex([]byte("small-inline-image-under-8kib"))
	queuedImgHash, err := storage.WriteVerifiedArtifact(artDir, ".bin", bytes.Repeat([]byte{1, 2, 3, 4}, 3000))
	if err != nil {
		t.Fatalf("WriteVerifiedArtifact queued bin: %v", err)
	}
	cont, err := tools.AddressDisplayWithKind(artDir, "sess-art", "c-cont", "projection", "continuation display text 0123456789")
	if err != nil {
		t.Fatalf("AddressDisplayWithKind: %v", err)
	}

	// Response body > 8 KiB (Tier b).
	bigRespText := strings.Repeat("R", 10_000)
	respBodyBytes, _ := util.CanonicalJSONBytes(map[string]any{
		"blocks": []any{map[string]any{"type": "text", "text": bigRespText}},
	})
	respBodyHash := util.SHA256Hex(respBodyBytes)

	// Commit on branch-a with:
	// - Tier 0 (`p1.`) + Tier (c) (`cont.Digest`)
	// - Tier (a2) args + Tier (a3) prepared + Tier (b) response_body + Tier (d1) tool_image + Tier (d2) message_image (role: "event")
	// - Inline image (sha256 only, NO artifactRef) + queued pending-directive image (MUST be excluded!)
	argsPayload := []byte(`{"raw":"` + strings.Repeat("A", 70_000) + `"}`)
	argsHash, err := storage.WriteVerifiedArtifact(artDir, ".json", argsPayload)
	if err != nil {
		t.Fatalf("write args: %v", err)
	}
	prepPayload := []byte(`{"p":"` + strings.Repeat("P", 70_000) + `"}`)
	prepHash, err := storage.WriteVerifiedArtifact(artDir, ".json", prepPayload)
	if err != nil {
		t.Fatalf("write prep: %v", err)
	}

	appendWithTimeline(t, j, []storage.Change{
		// Tier (d2) event message image + inline <=8KiB image (excluded)
		{ID: records.MessageKey("main", 0), Value: map[string]any{
			"index": 0, "role": "event", "event": "host_notice", "content": "", "turnId": "t1",
			"createdAt": "2026-01-01T00:00:01.000Z",
			"parts": []any{
				map[string]any{"type": "image", "mediaType": "image/png", "artifactRef": eventImgHash, "bytes": len(eventImgPayload)},
				map[string]any{"type": "image", "mediaType": "image/png", "sha256": inlineImgSHA, "data": "c21hbGw=", "bytes": 5},
			},
		}},
		// Tier (d2) user message ALSO referencing imgHash (must lose to Tier (d1) tool_image!)
		{ID: records.MessageKey("main", 1), Value: map[string]any{
			"index": 1, "role": "user", "content": "", "turnId": "t1",
			"createdAt": "2026-01-01T00:00:01.500Z",
			"parts": []any{
				map[string]any{"type": "image", "mediaType": "image/png", "artifactRef": imgHash, "bytes": len(imgPayload)},
			},
		}},
		// Queued pending-directive image (MUST be excluded!)
		{ID: records.PendingDirectiveKey("main", "pd-1"), Value: map[string]any{
			"requestId": "pd-1", "conversationId": "main", "control": "followUp", "status": "queued",
			"reduced": map[string]any{
				"parts": []any{map[string]any{"type": "image", "mediaType": "image/png", "artifactRef": queuedImgHash}},
			},
			"createdAt": "2026-01-01T00:00:01.600Z",
		}},
		// Tier (b) externalized response body
		{ID: records.RequestKey("req-resp"), Value: map[string]any{
			"requestRef": "req-resp",
			"owner":      map[string]any{"conversationId": "main", "turnId": "t1"},
			"model":      "p/m1",
			"purpose":    "turn",
			"result": map[string]any{
				"text":   bigRespText,
				"blocks": []any{map[string]any{"type": "text", "text": bigRespText}},
				"stop":   "stop",
			},
		}},
		// Call with Tier (d1) tool_image, Tier (a2) tool_arguments, Tier (a3) tool_prepared
		{ID: records.CallKey("c-multi"), Value: map[string]any{
			"callRef": "c-multi", "conversationId": "main", "turnId": "t1", "requestId": "r1",
			"name": "multi", "status": "succeeded", "dispatchStarted": true,
			"rawArguments": map[string]any{"artifactRef": argsHash, "bytes": len(argsPayload)},
			"prepared":     map[string]any{"artifactRef": prepHash, "bytes": len(prepPayload)},
			"receiptParts": []any{
				map[string]any{"type": "image", "mediaType": "image/png", "artifactRef": imgHash, "bytes": len(imgPayload)},
			},
		}},
		// Call with Tier 0 (`p1.`) + Tier (c) continuationDigest
		{ID: records.CallKey("c-cont"), Value: map[string]any{
			"callRef": "c-cont", "conversationId": "main", "turnId": "t1", "requestId": "r1",
			"name": "bash", "status": "succeeded", "dispatchStarted": true,
			"continuation": map[string]any{"p1": cont.P1, "kind": cont.Kind, "bytes": cont.Bytes, "digest": cont.Digest},
		}},
		// Collision call: sharedHash appears in (a3) prepared, (a2) args, AND (a1) evidence -> (a1) MUST win!
		{ID: records.CallKey("c-collide"), Value: map[string]any{
			"callRef": "c-collide", "conversationId": "main", "turnId": "t1", "requestId": "r1",
			"name": "collider", "status": "succeeded", "dispatchStarted": true,
			"evidence":     map[string]any{"artifactRef": sharedHash, "bytes": len(sharedPayload)},
			"rawArguments": map[string]any{"artifactRef": sharedHash, "bytes": len(sharedPayload)},
			"prepared":     map[string]any{"artifactRef": sharedHash, "bytes": len(sharedPayload)},
			"continuation": map[string]any{"p1": tools.ProducerRef("sess-art", "c-collide", "evidence"), "kind": "evidence", "bytes": len(sharedPayload), "digest": sharedHash},
		}},
	}, "branch-a")

	// Rewind to baseNodeID creating branch-b (NONE of branch-a's artifacts are visible on branch-b!).
	rewindJournalToNode(t, j, baseNodeID, "branch-b",
		[]string{
			records.MessageKey("main", 0),
			records.MessageKey("main", 1),
			records.PendingDirectiveKey("main", "pd-1"),
			records.CallKey("c-multi"),
			records.CallKey("c-cont"),
			records.CallKey("c-collide"),
		},
		nil,
	)

	// Verify ZERO preads and exact 8-tier provenance on frozen branch-a!
	j.ResetPreadCount()
	checkSrc := func(ref string, wantKind observation.ArtifactSourceKind, wantContent observation.ArtifactKind) *observation.ArtifactSource {
		t.Helper()
		src, err := observation.ResolveArtifactSource(j, "branch-a", ref)
		if err != nil {
			t.Fatalf("ResolveArtifactSource(%s): %v", ref, err)
		}
		if src == nil || src.Kind != wantKind || src.ContentKind != wantContent {
			t.Fatalf("ResolveArtifactSource(%s): want (%s, %s), got %+v", ref, wantKind, wantContent, src)
		}
		return src
	}

	// Tier 0: p1.
	srcP1 := checkSrc(cont.P1, observation.ArtifactSourceToolContinuation, observation.ArtifactKindText)
	if srcP1.SHA256 != cont.Digest || *srcP1.ToolName != "bash" {
		t.Fatalf("unexpected p1 source: %+v", srcP1)
	}
	// Tier (a1) wins collision over (a2)/(a3)/(c)!
	checkSrc(sharedHash, observation.ArtifactSourceToolEvidence, observation.ArtifactKindJSON)
	// Tier (a2)
	checkSrc(argsHash, observation.ArtifactSourceToolArguments, observation.ArtifactKindJSON)
	// Tier (a3)
	checkSrc(prepHash, observation.ArtifactSourceToolPrepared, observation.ArtifactKindJSON)
	// Tier (b)
	srcResp := checkSrc(respBodyHash, observation.ArtifactSourceResponseBody, observation.ArtifactKindJSON)
	if *srcResp.RequestRef != "req-resp" || *srcResp.Model != "p/m1" || *srcResp.Purpose != "turn" {
		t.Fatalf("unexpected response_body source: %+v", srcResp)
	}
	// Tier (c) bare continuation digest
	checkSrc(cont.Digest, observation.ArtifactSourceToolContinuation, observation.ArtifactKindText)
	// Tier (d1) tool_image beats Tier (d2) message_image for imgHash!
	checkSrc(imgHash, observation.ArtifactSourceToolImage, observation.ArtifactKindBinary)
	// Tier (d2) message_image works for role: "event"!
	srcEvImg := checkSrc(eventImgHash, observation.ArtifactSourceMessageImage, observation.ArtifactKindBinary)
	if *srcEvImg.Role != "event" || *srcEvImg.MessageIndex != 0 {
		t.Fatalf("unexpected event message_image source: %+v", srcEvImg)
	}

	// Exclusions: inline <= 8 KiB image and queued pending-directive image MUST return nil / 404!
	if src, err := observation.ResolveArtifactSource(j, "branch-a", inlineImgSHA); err != nil || src != nil {
		t.Fatalf("inline image must be excluded, got src=%+v err=%v", src, err)
	}
	if src, err := observation.ResolveArtifactSource(j, "branch-a", queuedImgHash); err != nil || src != nil {
		t.Fatalf("queued pending-directive image must be excluded, got src=%+v err=%v", src, err)
	}
	// Cross-branch isolation on active branch-b: ALL branch-a artifacts MUST return nil / 404!
	for _, ref := range []string{cont.P1, sharedHash, argsHash, prepHash, respBodyHash, cont.Digest, imgHash, eventImgHash} {
		if src, err := observation.ResolveArtifactSource(j, "branch-b", ref); err != nil || src != nil {
			t.Fatalf("cross-branch ref %s must be excluded on branch-b, got src=%+v err=%v", ref, src, err)
		}
		if _, err := observation.ReadArtifact(j, "branch-b", ref, observation.ReadArtifactOptions{ArtifactsDir: artDir}); !errors.IsCode(err, "artifact-not-found") {
			t.Fatalf("cross-branch ReadArtifact(%s) on branch-b: expected 404 artifact-not-found, got %v", ref, err)
		}
	}
	if j.PreadCount() != 0 {
		t.Fatalf("ResolveArtifactSource MUST perform 0 journal preads, got %d", j.PreadCount())
	}

	// ReadArtifact slicing + offset >= totalBytes on intact file.
	lim := 12
	sl1, err := observation.ReadArtifact(j, "branch-a", cont.P1, observation.ReadArtifactOptions{
		Offset:       0,
		Limit:        &lim,
		ArtifactsDir: artDir,
	})
	if err != nil {
		t.Fatalf("ReadArtifact slice 1: %v", err)
	}
	if string(sl1.Bytes) != "continuation" || sl1.Done || sl1.Source.Kind != observation.ArtifactSourceToolContinuation {
		t.Fatalf("unexpected slice 1: %+v", sl1)
	}
	slEOF, err := observation.ReadArtifact(j, "branch-a", cont.P1, observation.ReadArtifactOptions{
		Offset:       999_999,
		ArtifactsDir: artDir,
	})
	if err != nil || len(slEOF.Bytes) != 0 || !slEOF.Done || slEOF.TotalBytes != cont.Bytes {
		t.Fatalf("unexpected EOF slice: sl=%+v err=%v", slEOF, err)
	}

	// Tamper file on disk: ResolveArtifactSource STILL succeeds (0 disk I/O),
	// while ReadArtifact MUST return 503 artifact-unavailable EVEN WHEN offset >= totalBytes!
	contFile := filepath.Join(artDir, cont.Digest+".json")
	if err := os.WriteFile(contFile, []byte("corrupted bytes"), 0o644); err != nil {
		t.Fatalf("tamper contFile: %v", err)
	}
	if src, err := observation.ResolveArtifactSource(j, "branch-a", cont.P1); err != nil || src == nil {
		t.Fatalf("ResolveArtifactSource must perform 0 disk I/O even if tampered/missing: src=%+v err=%v", src, err)
	}
	if _, err := observation.ReadArtifact(j, "branch-a", cont.P1, observation.ReadArtifactOptions{
		Offset:       999_999,
		ArtifactsDir: artDir,
	}); !errors.IsCode(err, "artifact-unavailable") {
		t.Fatalf("ReadArtifact on tampered file with offset>=totalBytes MUST return 503 artifact-unavailable, got %v", err)
	}

	// Symlink rejection EVEN WHEN offset >= totalBytes!
	symTarget := filepath.Join(t.TempDir(), "real.bin")
	if err := os.WriteFile(symTarget, imgPayload, 0o644); err != nil {
		t.Fatalf("write symTarget: %v", err)
	}
	imgFile := filepath.Join(artDir, imgHash+".bin")
	_ = os.Remove(imgFile)
	if err := os.Symlink(symTarget, imgFile); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	if _, err := observation.ReadArtifact(j, "branch-a", imgHash, observation.ReadArtifactOptions{
		Offset:       999_999,
		ArtifactsDir: artDir,
	}); !errors.IsCode(err, "artifact-unavailable") {
		t.Fatalf("ReadArtifact on symlink with offset>=totalBytes MUST return 503 artifact-unavailable, got %v", err)
	}

	// Invalid artifactRef & invalid limit bounds -> 400 invalid-arguments.
	if _, err := observation.ResolveArtifactSource(j, "branch-a", "../escape"); !errors.IsCode(err, "invalid-arguments") {
		t.Fatalf("expected 400 invalid-arguments on path traversal ref, got %v", err)
	}
	tooBigLim := observation.MaxReadArtifactBytes + 1
	if _, err := observation.ReadArtifact(j, "branch-a", sharedHash, observation.ReadArtifactOptions{Limit: &tooBigLim, ArtifactsDir: artDir}); !errors.IsCode(err, "invalid-arguments") {
		t.Fatalf("expected 400 invalid-arguments on >20 MiB limit, got %v", err)
	}
}

// ==================== 7. UsageQuery (`usage-statistics@1.0.0`) ====================

func TestUsageQueryProjectionAndErrors(t *testing.T) {
	j, _, _ := openTestJournal(t, "sess-usage")
	appendWithTimeline(t, j, baseSessionChanges("sess-usage", "p/m1", "", nil), "branch-1")
	appendWithTimeline(t, j, []storage.Change{
		{ID: records.RequestKey("req-1"), Value: map[string]any{
			"requestRef": "req-1",
			"owner":      map[string]any{"conversationId": "main", "turnId": "t1"},
			"model":      "p/m1",
			"purpose":    "turn",
		}},
		{ID: records.AttemptKey("req-1", 1), Value: map[string]any{
			"requestRef":     "req-1",
			"number":         1,
			"conversationId": "main",
			"turnId":         "t1",
			"model":          "p/m1",
			"purpose":        "turn",
			"status":         "succeeded",
			"usage":          map[string]any{"input": 100, "output": 20, "cacheRead": 60},
			"finalFields":    []any{"input", "output", "cacheRead"},
		}},
		{ID: records.RequestKey("req-2"), Value: map[string]any{
			"requestRef": "req-2",
			"owner":      map[string]any{"conversationId": "child", "turnId": ""},
			"model":      "p/m2",
			"purpose":    "sideband",
		}},
		{ID: records.AttemptKey("req-2", 1), Value: map[string]any{
			"requestRef":     "req-2",
			"number":         1,
			"conversationId": "child",
			"model":          "p/m2",
			"purpose":        "sideband",
			"status":         "succeeded",
			"usage":          map[string]any{"input": 200, "output": 50, "cacheRead": 40},
			"finalFields":    []any{"input", "output", "cacheRead"},
		}},
	}, "branch-1")

	j.ResetPreadCount()
	report, err := observation.UsageQuery(j, records.UsageQuery{})
	if err != nil {
		t.Fatalf("UsageQuery: %v", err)
	}
	if j.PreadCount() != 0 {
		t.Fatalf("UsageQuery must perform 0 preads, got %d", j.PreadCount())
	}
	if report.Totals.Attempts != 2 || report.Totals.IncompleteAttempts != 0 {
		t.Fatalf("unexpected totals: %+v", report.Totals)
	}
	if report.Totals.Tokens.Total == nil || *report.Totals.Tokens.Total != 370 {
		t.Fatalf("expected total=370, got %+v", report.Totals.Tokens.Total)
	}
	if report.Totals.Cache.HitTokens != 100 || report.Totals.Cache.EligibleInputTokens != 300 ||
		report.Totals.Cache.NonReadInputTokens == nil || *report.Totals.Cache.NonReadInputTokens != 200 {
		t.Fatalf("unexpected cache stats: %+v", report.Totals.Cache)
	}
	if len(report.ByModel) != 2 || len(report.ByPurpose) != 2 || len(report.ByConversation) != 2 {
		t.Fatalf("expected 2 groups per breakdown: models=%d purposes=%d convs=%d",
			len(report.ByModel), len(report.ByPurpose), len(report.ByConversation))
	}

	// Filtered query by conversationId & purpose.
	filtered, err := observation.UsageQuery(j, records.UsageQuery{ConversationID: "child", Purpose: "sideband"})
	if err != nil {
		t.Fatalf("UsageQuery filtered: %v", err)
	}
	if filtered.Totals.Attempts != 1 || *filtered.Totals.Tokens.Total != 250 {
		t.Fatalf("unexpected filtered usage: %+v", filtered.Totals)
	}

	// Overflow > 2^53 - 1 -> 503 usage-overflow.
	jOver, _, _ := openTestJournal(t, "sess-over")
	appendWithTimeline(t, jOver, baseSessionChanges("sess-over", "p/m1", "", nil), "branch-1")
	appendWithTimeline(t, jOver, []storage.Change{
		{ID: records.AttemptKey("r-a", 1), Value: map[string]any{
			"requestRef": "r-a", "number": 1, "conversationId": "main", "model": "p/m1", "purpose": "turn",
			"status": "succeeded", "usage": map[string]any{"input": util.MaxSafeInt, "output": 1},
			"finalFields": []any{"input", "output"},
		}},
	}, "branch-1")
	if _, err := observation.UsageQuery(jOver, records.UsageQuery{}); !errors.IsCode(err, "usage-overflow") {
		t.Fatalf("expected 503 usage-overflow, got %v", err)
	}

	// Malformed attempt -> 503 corrupt-session.
	jBad, _, _ := openTestJournal(t, "sess-bad")
	appendWithTimeline(t, jBad, baseSessionChanges("sess-bad", "p/m1", "", nil), "branch-1")
	appendWithTimeline(t, jBad, []storage.Change{
		{ID: records.AttemptKey("r-bad", 1), Value: map[string]any{
			"requestRef": "r-bad", "number": 1, "conversationId": "main", "model": "p/m1", "purpose": "turn",
			"status": "bogus-status", "usage": map[string]any{"input": 10},
		}},
	}, "branch-1")
	if _, err := observation.UsageQuery(jBad, records.UsageQuery{}); !errors.IsCode(err, "corrupt-session") {
		t.Fatalf("expected 503 corrupt-session, got %v", err)
	}
}

func TestA_P1_3_BuildActivityViewAndWatchSnapshotExcludeRewoundRequests(t *testing.T) {
	j, _, artDir := openTestJournal(t, "sess-rewind-activity")
	appendWithTimeline(t, j, baseSessionChanges("sess-rewind-activity", "p/m1", "", nil), "branch-a")
	tlInit, err := j.Timeline()
	if err != nil {
		t.Fatalf("Timeline init: %v", err)
	}
	initNodeID := tlInit.Current.Head

	// Turn 1 on branch-a: main request + attempt + call, plus a spawned child conversation with its own request/attempt/call.
	appendWithTimeline(t, j, []storage.Change{
		{ID: records.RequestKey("req-main-t1"), Value: map[string]any{
			"requestRef": "req-main-t1",
			"owner":      map[string]any{"conversationId": "main", "turnId": "t1"},
			"model":      "p/m1",
			"purpose":    "turn",
			"result": map[string]any{
				"text":   "turn 1 reply",
				"blocks": []any{map[string]any{"type": "text", "text": "turn 1 reply"}},
				"stop":   "stop",
			},
		}},
		{ID: records.AttemptKey("req-main-t1", 1), Value: map[string]any{
			"requestRef":     "req-main-t1",
			"number":         1,
			"conversationId": "main",
			"turnId":         "t1",
			"model":          "p/m1",
			"purpose":        "turn",
			"status":         "succeeded",
			"usage":          map[string]any{"input": 50, "output": 20},
			"finalFields":    []any{"input", "output"},
		}},
		{ID: records.CallKey("call-main-1"), Value: map[string]any{
			"callRef":         "call-main-1",
			"callId":          "tc-main-1",
			"conversationId":  "main",
			"turnId":          "t1",
			"requestId":       "r-main-1",
			"name":            "spawn_child",
			"status":          "succeeded",
			"dispatchStarted": true,
		}},
		{ID: records.ConversationKey("child-1"), Value: map[string]any{
			"conversationId":  "child-1",
			"parentId":        "main",
			"depth":           1,
			"remainingDepth":  1,
			"maxDepthCeiling": 2,
			"profileKey":      "worker",
			"createdBy":       map[string]any{"kind": "delegate"},
			"toolPool":        map[string]any{"mode": "locked", "tools": []any{}},
			"retention":       "persistent",
			"activeBinding":   map[string]any{"model": "p/m1", "allowAskUser": false, "loadedSkills": []any{}},
			"lifecycle":       "closed",
			"activeTurnId":    nil,
			"activeBranchId":  "branch-a",
			"messageCount":    0,
			"stagedEvents":    []any{},
			"createdAt":       "2026-01-01T00:00:01.000Z",
		}},
		{ID: records.RequestKey("req-child-t1"), Value: map[string]any{
			"requestRef": "req-child-t1",
			"owner":      map[string]any{"conversationId": "child-1", "turnId": "t-child-1"},
			"model":      "p/m1",
			"purpose":    "turn",
			"result": map[string]any{
				"text":   "child reply",
				"blocks": []any{map[string]any{"type": "text", "text": "child reply"}},
				"stop":   "stop",
			},
		}},
		{ID: records.AttemptKey("req-child-t1", 1), Value: map[string]any{
			"requestRef":     "req-child-t1",
			"number":         1,
			"conversationId": "child-1",
			"turnId":         "t-child-1",
			"model":          "p/m1",
			"purpose":        "turn",
			"status":         "succeeded",
			"usage":          map[string]any{"input": 30, "output": 10},
			"finalFields":    []any{"input", "output"},
		}},
		{ID: records.CallKey("call-child-1"), Value: map[string]any{
			"callRef":         "call-child-1",
			"callId":          "tc-child-1",
			"conversationId":  "child-1",
			"turnId":          "t-child-1",
			"requestId":       "r-child-1",
			"name":            "read_file",
			"status":          "succeeded",
			"dispatchStarted": true,
		}},
	}, "branch-a")

	// Also commit an accounting-only (no timeline node) request/attempt on branch-a.
	if _, err := j.Append([]storage.Change{
		{ID: records.RequestKey("req-main-t1-acct"), Value: map[string]any{
			"requestRef": "req-main-t1-acct",
			"owner":      map[string]any{"conversationId": "main", "turnId": "t1"},
			"model":      "p/m1",
			"purpose":    "sideband",
			"result": map[string]any{
				"text":   "ok",
				"blocks": []any{map[string]any{"type": "text", "text": "ok"}},
				"stop":   "stop",
			},
		}},
		{ID: records.AttemptKey("req-main-t1-acct", 1), Value: map[string]any{
			"requestRef":     "req-main-t1-acct",
			"number":         1,
			"conversationId": "main",
			"turnId":         "t1",
			"model":          "p/m1",
			"purpose":        "sideband",
			"status":         "succeeded",
			"usage":          map[string]any{"input": 15, "output": 5},
			"finalFields":    []any{"input", "output"},
		}},
	}); err != nil {
		t.Fatalf("Append accounting request: %v", err)
	}

	core, err := host.NewSessionCore(host.SessionCoreConfig{
		SessionID:    "sess-rewind-activity",
		ArtifactsDir: artDir,
		Journal:      j,
	})
	if err != nil {
		t.Fatalf("NewSessionCore: %v", err)
	}

	assertView := func(label string, wantConvs map[string][2]int, wantReqRefs []string) {
		t.Helper()
		j.ResetPreadCount()
		var act map[string]any
		var snapAll map[string]any
		var snapMain map[string]any
		if err := core.WithState(t.Context(), func(st *host.SessionState) error {
			act = observation.BuildActivityView(st)
			var sErr error
			snapAll, sErr = observation.BuildWatchSnapshot(st, "")
			if sErr != nil {
				return sErr
			}
			snapMain, sErr = observation.BuildWatchSnapshot(st, "main")
			return sErr
		}); err != nil {
			t.Fatalf("%s: WithState/BuildWatchSnapshot: %v", label, err)
		}
		if j.PreadCount() != 0 {
			t.Fatalf("%s: expected 0 preads, got %d", label, j.PreadCount())
		}

		for _, pair := range []struct {
			name string
			view map[string]any
		}{
			{"BuildActivityView", act},
			{"BuildWatchSnapshot(session)", snapAll},
		} {
			convs := pair.view["conversations"].([]map[string]any)
			if len(convs) != len(wantConvs) {
				t.Fatalf("%s/%s: expected %d conversations, got %d: %+v", label, pair.name, len(wantConvs), len(convs), convs)
			}
			for _, c := range convs {
				cid := c["conversationId"].(string)
				want, ok := wantConvs[cid]
				if !ok {
					t.Fatalf("%s/%s: unexpected conversation %q in %+v", label, pair.name, cid, convs)
				}
				if c["modelCalls"] != want[0] || c["toolCalls"] != want[1] {
					t.Fatalf("%s/%s: conv %q expected (modelCalls=%d, toolCalls=%d), got (%v, %v)",
						label, pair.name, cid, want[0], want[1], c["modelCalls"], c["toolCalls"])
				}
			}
			reqs := pair.view["requests"].([]map[string]any)
			gotRefs := make([]string, 0, len(reqs))
			for _, r := range reqs {
				gotRefs = append(gotRefs, r["requestRef"].(string))
			}
			if !slices.Equal(gotRefs, wantReqRefs) {
				t.Fatalf("%s/%s: expected requests %v, got %v (full=%+v)", label, pair.name, wantReqRefs, gotRefs, reqs)
			}
		}

		// Conversation-scoped WatchSnapshot for "main" must also match main's counts and requests.
		mainConvs := snapMain["conversations"].([]map[string]any)
		if len(mainConvs) != 1 || mainConvs[0]["conversationId"] != "main" {
			t.Fatalf("%s/WatchSnapshot(main): unexpected conversations %+v", label, mainConvs)
		}
		wantMain := wantConvs["main"]
		if mainConvs[0]["modelCalls"] != wantMain[0] || mainConvs[0]["toolCalls"] != wantMain[1] {
			t.Fatalf("%s/WatchSnapshot(main): expected (modelCalls=%d, toolCalls=%d), got (%v, %v)",
				label, wantMain[0], wantMain[1], mainConvs[0]["modelCalls"], mainConvs[0]["toolCalls"])
		}
		for _, r := range snapMain["requests"].([]map[string]any) {
			if r["conversationId"] != "main" {
				t.Fatalf("%s/WatchSnapshot(main): leaked non-main request %+v", label, r)
			}
		}
	}

	// Before rewind: branch-a has 2 main requests + 1 child-1 request.
	assertView(
		"before-rewind",
		map[string][2]int{
			"main":    {2, 1},
			"child-1": {1, 1},
		},
		[]string{"req-child-t1", "req-main-t1", "req-main-t1-acct"},
	)

	// Rewind to initNodeID (past Turn 1 and child-1), creating branch-b.
	rewindJournalToNode(
		t,
		j,
		initNodeID,
		"branch-b",
		[]string{
			records.ConversationKey("child-1"),
			records.CallKey("call-main-1"),
			records.CallKey("call-child-1"),
		},
		nil,
	)

	// After rewind: main must have modelCalls=0, toolCalls=0, and ZERO rewound requests (neither main nor discarded child-1).
	assertView(
		"after-rewind-to-init",
		map[string][2]int{
			"main": {0, 0},
		},
		[]string{},
	)

	// Discarded child-1 must return 404 conversation-not-found on conversation-scoped snapshot.
	if err := core.WithState(t.Context(), func(st *host.SessionState) error {
		_, sErr := observation.BuildWatchSnapshot(st, "child-1")
		return sErr
	}); !errors.IsCode(err, "conversation-not-found") {
		t.Fatalf("expected 404 conversation-not-found for rewound child-1, got %v", err)
	}

	// Execute a fresh turn on branch-b with 2 attempts + 1 accounting request -> ONLY branch-b requests appear.
	appendWithTimeline(t, j, []storage.Change{
		{ID: records.RequestKey("req-main-b2"), Value: map[string]any{
			"requestRef": "req-main-b2",
			"owner":      map[string]any{"conversationId": "main", "turnId": "t-b2"},
			"model":      "p/m1",
			"purpose":    "turn",
			"result": map[string]any{
				"text":   "branch-b reply",
				"blocks": []any{map[string]any{"type": "text", "text": "branch-b reply"}},
				"stop":   "stop",
			},
		}},
		{ID: records.AttemptKey("req-main-b2", 1), Value: map[string]any{
			"requestRef":     "req-main-b2",
			"number":         1,
			"conversationId": "main",
			"turnId":         "t-b2",
			"model":          "p/m1",
			"purpose":        "turn",
			"status":         "failed",
			"usage":          map[string]any{"input": 25},
			"finalFields":    []any{"input"},
		}},
		{ID: records.AttemptKey("req-main-b2", 2), Value: map[string]any{
			"requestRef":     "req-main-b2",
			"number":         2,
			"conversationId": "main",
			"turnId":         "t-b2",
			"model":          "p/m1",
			"purpose":        "turn",
			"status":         "succeeded",
			"usage":          map[string]any{"input": 25, "output": 12},
			"finalFields":    []any{"input", "output"},
		}},
	}, "branch-b")
	if _, err := j.Append([]storage.Change{
		{ID: records.RequestKey("req-main-b2-acct"), Value: map[string]any{
			"requestRef": "req-main-b2-acct",
			"owner":      map[string]any{"conversationId": "main", "turnId": "t-b2"},
			"model":      "p/m1",
			"purpose":    "sideband",
			"result": map[string]any{
				"text":   "ok",
				"blocks": []any{map[string]any{"type": "text", "text": "ok"}},
				"stop":   "stop",
			},
		}},
		{ID: records.AttemptKey("req-main-b2-acct", 1), Value: map[string]any{
			"requestRef":     "req-main-b2-acct",
			"number":         1,
			"conversationId": "main",
			"turnId":         "t-b2",
			"model":          "p/m1",
			"purpose":        "sideband",
			"status":         "succeeded",
			"usage":          map[string]any{"input": 10, "output": 4},
			"finalFields":    []any{"input", "output"},
		}},
	}); err != nil {
		t.Fatalf("Append branch-b accounting request: %v", err)
	}

	assertView(
		"after-branch-b-turn",
		map[string][2]int{
			"main": {3, 0},
		},
		[]string{"req-main-b2", "req-main-b2-acct"},
	)

	// Physical session usage MUST still retain all 6 physical attempts across frozen branch-a and active branch-b.
	usage, err := observation.UsageQuery(j, records.UsageQuery{})
	if err != nil {
		t.Fatalf("UsageQuery: %v", err)
	}
	if usage.Totals.Attempts != 6 {
		t.Fatalf("expected physical UsageQuery to retain all 6 attempts, got %d", usage.Totals.Attempts)
	}
}
