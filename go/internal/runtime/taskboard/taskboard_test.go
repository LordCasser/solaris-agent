package taskboard

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
)

func enabledProfile(maxItems int, visibility definitions.TaskBoardVisibility) *definitions.ProfileDefinition {
	cfg := definitions.DefaultTaskBoardConfig()
	if maxItems > 0 {
		m := maxItems
		cfg.MaxItems = &m
	}
	if visibility != "" {
		cfg.Visibility = visibility
	}
	return &definitions.ProfileDefinition{
		ID:        "worker",
		TaskBoard: &cfg,
	}
}

func disabledProfile() *definitions.ProfileDefinition {
	return &definitions.ProfileDefinition{
		ID:        "plain",
		TaskBoard: nil,
	}
}

func TestTaskBoardAllActionsAndRevMonotonicity(t *testing.T) {
	prof := enabledProfile(4, definitions.TaskBoardVisibilityTree)
	baseCtx := CommandContext{
		ConversationID: "main",
		Profile:        prof,
		Step:           1,
		CommitSeq:      2,
		MsgIndex:       3,
		UpdatedAt:      "2026-12-05T10:00:00.000Z",
	}

	// 1. Read on empty board returns rev=0, activeHeadline=nil, non-nil empty items slice.
	readEmpty, err := ApplyTaskBoardCommand(nil, map[string]any{"action": "read"}, baseCtx)
	if err != nil {
		t.Fatalf("read empty: %v", err)
	}
	if readEmpty.Mutated || readEmpty.Change != nil || readEmpty.Board != nil {
		t.Fatalf("read empty should not mutate: %+v", readEmpty)
	}
	if readEmpty.Receipt.Rev != 0 || readEmpty.Receipt.ActiveHeadline != nil || readEmpty.Receipt.Items == nil || len(readEmpty.Receipt.Items) != 0 {
		t.Fatalf("unexpected empty read receipt: %+v", readEmpty.Receipt)
	}
	rawJSON, err := json.Marshal(readEmpty.Receipt)
	if err != nil {
		t.Fatalf("marshal empty receipt: %v", err)
	}
	if !strings.Contains(string(rawJSON), `"items":[]`) || !strings.Contains(string(rawJSON), `"activeHeadline":null`) {
		t.Fatalf("unexpected empty receipt JSON: %s", rawJSON)
	}

	// 2. replace (rev -> 1)
	res1, err := ApplyTaskBoardCommand(nil, map[string]any{
		"action": "replace",
		"items": []any{
			map[string]any{"id": "t1", "title": "Design schema", "status": "done"},
			map[string]any{"id": "t2", "title": "Build scheduler", "status": "in_progress", "note": "5 lanes"},
		},
	}, baseCtx)
	if err != nil {
		t.Fatalf("replace: %v", err)
	}
	if !res1.Mutated || res1.Change == nil || res1.Board.Rev != 1 {
		t.Fatalf("replace result unexpected: %+v", res1)
	}
	if res1.Receipt.ActiveHeadline == nil || *res1.Receipt.ActiveHeadline != "Build scheduler" {
		t.Fatalf("activeHeadline = %v, want 'Build scheduler'", res1.Receipt.ActiveHeadline)
	}
	if res1.Receipt.Summary.Total != 2 || res1.Receipt.Summary.Done != 1 || res1.Receipt.Summary.InProgress != 1 {
		t.Fatalf("unexpected summary: %+v", res1.Receipt.Summary)
	}

	// 3. upsert (update existing t2 + add new t3; preserves unchanged t1 timestamp; rev -> 2)
	ctx2 := baseCtx
	ctx2.Step = 2
	ctx2.CommitSeq = 3
	ctx2.UpdatedAt = "2026-12-05T10:01:00.000Z"
	res2, err := ApplyTaskBoardCommand(res1.Board, map[string]any{
		"action": "upsert",
		"items": []any{
			map[string]any{"id": "t2", "title": "Build scheduler", "status": "in_progress", "note": "5 lanes + recheck"},
			map[string]any{"id": "t3", "title": "Write tests", "status": "pending"},
		},
	}, ctx2)
	if err != nil {
		t.Fatalf("upsert: %v", err)
	}
	if res2.Board.Rev != 2 || len(res2.Board.Items) != 3 {
		t.Fatalf("upsert board unexpected: rev=%d len=%d", res2.Board.Rev, len(res2.Board.Items))
	}
	if res2.Board.Items[0].UpdatedAt != "2026-12-05T10:00:00.000Z" {
		t.Fatalf("unchanged t1 updatedAt changed: %s", res2.Board.Items[0].UpdatedAt)
	}
	if res2.Board.Items[1].Note != "5 lanes + recheck" || res2.Board.Items[1].UpdatedAt != "2026-12-05T10:01:00.000Z" {
		t.Fatalf("t2 not updated properly: %+v", res2.Board.Items[1])
	}

	// 4. update_status (t2 -> done, t3 -> in_progress via flat upsert & update_status; rev -> 3)
	ctx3 := baseCtx
	ctx3.Step = 3
	ctx3.CommitSeq = 4
	ctx3.UpdatedAt = "2026-12-05T10:02:00.000Z"
	res3, err := ApplyTaskBoardCommand(res2.Board, map[string]any{
		"action": "update_status",
		"id":     "t2",
		"status": "blocked",
		"note":   "waiting on CI",
	}, ctx3)
	if err != nil {
		t.Fatalf("update_status: %v", err)
	}
	if res3.Board.Rev != 3 || res3.Board.Summary.Blocked != 1 || res3.Board.Summary.InProgress != 0 || res3.Board.ActiveHeadline != nil {
		t.Fatalf("update_status unexpected: %+v", res3.Board)
	}

	// 5. remove (t1; rev -> 4)
	ctx4 := baseCtx
	ctx4.Step = 4
	ctx4.CommitSeq = 5
	ctx4.UpdatedAt = "2026-12-05T10:03:00.000Z"
	res4, err := ApplyTaskBoardCommand(res3.Board, map[string]any{
		"action": "remove",
		"id":     "t1",
	}, ctx4)
	if err != nil {
		t.Fatalf("remove: %v", err)
	}
	if res4.Board.Rev != 4 || len(res4.Board.Items) != 2 || res4.Board.Items[0].ID != "t2" || res4.Board.Items[1].ID != "t3" {
		t.Fatalf("remove unexpected: %+v", res4.Board)
	}

	// 6. Canonical Solaris builtin action "update" (rev -> 5)
	ctx5 := baseCtx
	ctx5.Step = 5
	ctx5.CommitSeq = 6
	ctx5.UpdatedAt = "2026-12-05T10:04:00.000Z"
	res5, err := ApplyTaskBoardCommand(res4.Board, map[string]any{
		"action": "update",
		"items": []any{
			map[string]any{"id": "t3", "title": "Write tests", "status": "skipped"},
		},
	}, ctx5)
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if res5.Board.Rev != 5 || res5.Board.Summary.Skipped != 1 || res5.Board.Summary.Total != 1 {
		t.Fatalf("update unexpected: %+v", res5.Board)
	}

	// 7. clear (rev -> 6)
	ctx6 := baseCtx
	ctx6.Step = 6
	ctx6.CommitSeq = 7
	ctx6.UpdatedAt = "2026-12-05T10:05:00.000Z"
	res6, err := ApplyTaskBoardCommand(res5.Board, map[string]any{
		"action": "clear",
	}, ctx6)
	if err != nil {
		t.Fatalf("clear: %v", err)
	}
	if res6.Board.Rev != 6 || len(res6.Board.Items) != 0 || res6.Board.Summary.Total != 0 || res6.Board.ActiveHeadline != nil {
		t.Fatalf("clear unexpected: %+v", res6.Board)
	}

	// 8. read returns latest rev without incrementing rev.
	readAfter, err := ApplyTaskBoardCommand(res6.Board, map[string]any{"action": "read"}, ctx6)
	if err != nil {
		t.Fatalf("read after clear: %v", err)
	}
	if readAfter.Mutated || readAfter.Receipt.Rev != 6 {
		t.Fatalf("read after clear unexpected: %+v", readAfter)
	}
}

func TestTaskBoardValidationLimitsAndAccessDenied(t *testing.T) {
	// 1. Disabled on Profile -> 403 board-access-denied!
	_, err := ApplyTaskBoardCommand(nil, map[string]any{"action": "read"}, CommandContext{
		ConversationID: "main",
		Profile:        disabledProfile(),
	})
	if se, ok := errors.AsServiceError(err); !ok || se.Code != "board-access-denied" || se.Status != 403 {
		t.Fatalf("expected 403 board-access-denied when TaskBoard disabled, got %v", err)
	}

	prof := enabledProfile(2, definitions.TaskBoardVisibilitySelf)
	ctx := CommandContext{
		ConversationID: "main",
		Profile:        prof,
		CommitSeq:      1,
		UpdatedAt:      "2026-12-05T10:00:00.000Z",
	}

	// 2. Cross-conversation update -> 403 board-access-denied!
	_, err = ApplyTaskBoardCommand(nil, map[string]any{
		"action":         "replace",
		"conversationId": "child-1",
		"items":          []any{},
	}, ctx)
	if se, ok := errors.AsServiceError(err); !ok || se.Code != "board-access-denied" || se.Status != 403 {
		t.Fatalf("expected 403 board-access-denied on cross-conversation update, got %v", err)
	}

	// 3. Cross-conversation read visibility rules (self / ancestors / tree).
	childSelf := enabledProfile(4, definitions.TaskBoardVisibilitySelf)
	childAnc := enabledProfile(4, definitions.TaskBoardVisibilityAncestors)
	childTree := enabledProfile(4, definitions.TaskBoardVisibilityTree)
	isDesc := func(anc, tgt string) bool { return anc == "main" && tgt == "child" }

	if CanReadConversationTaskBoard("main", "child", prof, childSelf, isDesc) {
		t.Fatal("visibility=self must forbid cross-conversation read")
	}
	if !CanReadConversationTaskBoard("main", "child", prof, childAnc, isDesc) {
		t.Fatal("visibility=ancestors must allow ancestor read")
	}
	if CanReadConversationTaskBoard("peer", "child", prof, childAnc, isDesc) {
		t.Fatal("visibility=ancestors must deny non-ancestor peer")
	}
	allowCommFalse := false
	noCommCaller := &definitions.ProfileDefinition{
		ID:         "isolated",
		Delegation: &definitions.DelegationOptions{AllowCommunication: &allowCommFalse},
	}
	if CanReadConversationTaskBoard("peer", "child", noCommCaller, childTree, isDesc) {
		t.Fatal("allowCommunication=false caller must not read non-descendant under tree visibility")
	}
	if !CanReadConversationTaskBoard("main", "child", noCommCaller, childTree, isDesc) {
		t.Fatal("allowCommunication=false ancestor may still read descendant under tree visibility")
	}

	// 4. Invalid action, unknown keys, items on read, invalid status, duplicate IDs, char caps, maxItems.
	cases := []struct {
		name string
		args map[string]any
	}{
		{"unknown action", map[string]any{"action": "destroy"}},
		{"missing action", map[string]any{}},
		{"items on read", map[string]any{"action": "read", "items": []any{}}},
		{"extra key on clear", map[string]any{"action": "clear", "extra": 1}},
		{"invalid status", map[string]any{"action": "replace", "items": []any{
			map[string]any{"id": "t1", "title": "x", "status": "unknown_status"},
		}}},
		{"empty id", map[string]any{"action": "replace", "items": []any{
			map[string]any{"id": "   ", "title": "x", "status": "pending"},
		}}},
		{"id > 64 runes", map[string]any{"action": "replace", "items": []any{
			map[string]any{"id": strings.Repeat("a", MaxTaskIDChars+1), "title": "x", "status": "pending"},
		}}},
		{"title > 240 runes", map[string]any{"action": "replace", "items": []any{
			map[string]any{"id": "t1", "title": strings.Repeat("你", MaxTaskTitleChars+1), "status": "pending"},
		}}},
		{"note > 1000 runes", map[string]any{"action": "replace", "items": []any{
			map[string]any{"id": "t1", "title": "ok", "status": "pending", "note": strings.Repeat("n", MaxTaskNoteChars+1)},
		}}},
		{"duplicate id", map[string]any{"action": "replace", "items": []any{
			map[string]any{"id": "t1", "title": "a", "status": "pending"},
			map[string]any{"id": "t1", "title": "b", "status": "done"},
		}}},
		{"exceeds maxItems=2", map[string]any{"action": "replace", "items": []any{
			map[string]any{"id": "t1", "title": "a", "status": "pending"},
			map[string]any{"id": "t2", "title": "b", "status": "pending"},
			map[string]any{"id": "t3", "title": "c", "status": "pending"},
		}}},
		{"update_status on missing id", map[string]any{"action": "update_status", "id": "missing", "status": "done"}},
		{"remove on missing id", map[string]any{"action": "remove", "id": "missing"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ApplyTaskBoardCommand(nil, tc.args, ctx)
			if se, ok := errors.AsServiceError(err); !ok || se.Code != "invalid-arguments" || se.Status != 400 {
				t.Fatalf("%s: expected 400 invalid-arguments, got %v", tc.name, err)
			}
		})
	}

	// Exact boundary acceptance: 64-rune id, 240-rune title, 1000-rune note, and headline truncation at 240 runes.
	exactTitle := strings.Repeat("界", MaxTaskTitleChars)
	res, err := ApplyTaskBoardCommand(nil, map[string]any{
		"action": "replace",
		"items": []any{
			map[string]any{
				"id":     strings.Repeat("i", MaxTaskIDChars),
				"title":  exactTitle,
				"status": "in_progress",
				"note":   strings.Repeat("x", MaxTaskNoteChars),
			},
			map[string]any{
				"id":     "t2",
				"title":  "Second active task",
				"status": "in_progress",
			},
		},
	}, ctx)
	if err != nil {
		t.Fatalf("exact boundary should succeed: %v", err)
	}
	if res.Board.ActiveHeadline == nil || len([]rune(*res.Board.ActiveHeadline)) != MaxHeadlineChars || !strings.HasSuffix(*res.Board.ActiveHeadline, "…") {
		t.Fatalf("expected truncated 240-rune headline ending in '…', got %v", res.Board.ActiveHeadline)
	}
}

func TestTaskBoardBranchScopedJournalLoad(t *testing.T) {
	dir := t.TempDir()
	jPath := filepath.Join(dir, "journal.jsonl")
	j, err := storage.OpenJournal(jPath, storage.JournalOpenOptions{SessionID: "sess-tb"})
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}
	defer func() { _ = j.Close() }()

	// Seed Schema v7 session:meta so Journal is valid.
	if _, err := j.Append([]storage.Change{{
		ID: records.SessionMetaKey,
		Value: map[string]any{
			"sessionId":                "sess-tb",
			"schemaVersion":            records.SessionSchemaVersion,
			"rootConversationId":       "main",
			"foregroundConversationId": "main",
			"createdAt":                "2026-12-05T10:00:00.000Z",
		},
	}}); err != nil {
		t.Fatalf("Append session:meta: %v", err)
	}

	prof := enabledProfile(8, definitions.TaskBoardVisibilityTree)
	r1, err := ApplyTaskBoardCommand(nil, map[string]any{
		"action": "replace",
		"items": []any{
			map[string]any{"id": "a", "title": "Branch 1 work", "status": "in_progress"},
		},
	}, CommandContext{
		ConversationID: "main",
		Profile:        prof,
		Step:           1,
		CommitSeq:      j.Seq() + 1,
		MsgIndex:       0,
		UpdatedAt:      "2026-12-05T10:00:01.000Z",
	})
	if err != nil {
		t.Fatalf("Apply r1: %v", err)
	}
	b1, err := j.Append([]storage.Change{*r1.Change})
	if err != nil {
		t.Fatalf("Append r1: %v", err)
	}

	r2, err := ApplyTaskBoardCommand(r1.Board, map[string]any{
		"action": "update_status",
		"id":     "a",
		"status": "done",
	}, CommandContext{
		ConversationID: "main",
		Profile:        prof,
		Step:           2,
		CommitSeq:      j.Seq() + 1,
		MsgIndex:       2,
		UpdatedAt:      "2026-12-05T10:00:02.000Z",
	})
	if err != nil {
		t.Fatalf("Apply r2: %v", err)
	}
	if _, err := j.Append([]storage.Change{*r2.Change}); err != nil {
		t.Fatalf("Append r2: %v", err)
	}

	// Active branch sees rev=2 ("done").
	live, err := LoadBoard(j, "main")
	if err != nil {
		t.Fatalf("LoadBoard: %v", err)
	}
	if live == nil || live.Rev != 2 || live.Items[0].Status != records.TaskBoardStatusDone {
		t.Fatalf("live board unexpected: %+v", live)
	}

	// Historical branch seq set containing only b1.Seq sees rev=1 ("in_progress")!
	branchSeqs := map[uint64]struct{}{1: {}, b1.Seq: {}}
	hist, err := LoadBoardInBranch(j, "main", branchSeqs)
	if err != nil {
		t.Fatalf("LoadBoardInBranch: %v", err)
	}
	if hist == nil || hist.Rev != 1 || hist.Items[0].Status != records.TaskBoardStatusInProgress {
		t.Fatalf("historical branch board unexpected: %+v", hist)
	}
}

func TestTaskBoardLayer7NoticesXMLEscapingAndSettleReminder(t *testing.T) {
	headline := `Fix <xml> & "quotes" 'single'`
	board := &records.TaskBoardRecord{
		ConversationID:       "main",
		Rev:                  3,
		UpdatedAt:            "2026-12-05T10:00:00.000Z",
		LastUpdatedStep:      1,
		LastUpdatedCommitSeq: 5,
		LastUpdatedMsgIndex:  -1,
		ActiveHeadline:       &headline,
		Summary: records.TaskBoardSummary{
			Rev:        3,
			Total:      2,
			InProgress: 1,
			Done:       1,
		},
		Items: []records.TaskBoardItem{
			{
				ID:        `id&<"1">`,
				Title:     `Fix <xml> & "quotes" 'single'`,
				Status:    records.TaskBoardStatusInProgress,
				Note:      `a < b && c > d "e" 'f'`,
				UpdatedAt: "2026-12-05T10:00:00.000Z",
			},
			{
				ID:        "t2",
				Title:     "Done task",
				Status:    records.TaskBoardStatusDone,
				UpdatedAt: "2026-12-05T10:00:00.000Z",
			},
		},
	}

	// 1. Initial trigger + XML escaping.
	initNotice := BuildTaskBoardNotice(board, TriggerInitial)
	if initNotice == nil || initNotice.Reason != TriggerInitial || initNotice.Rev != 3 {
		t.Fatalf("initial notice unexpected: %+v", initNotice)
	}
	wantSubstrings := []string{
		`<task_board rev="3" active="Fix &lt;xml&gt; &amp; &quot;quotes&quot; &apos;single&apos;">`,
		`<item id="id&amp;&lt;&quot;1&quot;&gt;" status="in_progress" note="a &lt; b &amp;&amp; c &gt; d &quot;e&quot; &apos;f&apos;">Fix &lt;xml&gt; &amp; &quot;quotes&quot; &apos;single&apos;</item>`,
		`<item id="t2" status="done">Done task</item>`,
		`</task_board>`,
	}
	for _, sub := range wantSubstrings {
		if !strings.Contains(initNotice.Content, sub) {
			t.Fatalf("initial notice missing %q\ngot:\n%s", sub, initNotice.Content)
		}
	}

	// 2. Compacted trigger.
	compNotice := BuildTaskBoardNotice(board, TriggerCompacted)
	if compNotice == nil || compNotice.Reason != TriggerCompacted || !strings.HasPrefix(compNotice.Content, `<task_board rev="3"`) {
		t.Fatalf("compacted notice unexpected: %+v", compNotice)
	}

	// 3. Stale trigger.
	staleNotice := BuildTaskBoardNotice(board, TriggerStale, 4)
	if staleNotice == nil || staleNotice.Reason != TriggerStale {
		t.Fatalf("stale notice unexpected: %+v", staleNotice)
	}
	if !strings.Contains(staleNotice.Content, `<task_board_notice reason="stale" rev="3" steps="4" active="Fix &lt;xml&gt; &amp; &quot;quotes&quot; &apos;single&apos;">`) {
		t.Fatalf("stale notice XML unexpected: %s", staleNotice.Content)
	}

	// 4. Empty board -> nil notice (zero-byte injection).
	emptyBoard := &records.TaskBoardRecord{ConversationID: "main", Rev: 4, Items: []records.TaskBoardItem{}}
	if BuildTaskBoardNotice(emptyBoard, TriggerInitial) != nil || BuildTaskBoardNotice(nil, TriggerStale) != nil {
		t.Fatal("empty/nil board must produce nil notice")
	}

	// 5. ShouldEmitStaleNotice boundaries.
	if ShouldEmitStaleNotice(3, 4) || ShouldEmitStaleNotice(10, 0) || !ShouldEmitStaleNotice(4, 4) || !ShouldEmitStaleNotice(7, 4) {
		t.Fatal("ShouldEmitStaleNotice boundary mismatch")
	}

	// 6. ComputeTaskBoardNoticeFromMeta across initial, compacted, stale, and just-reminded suppression.
	slots := []storage.MsgSlot{
		{Seq: 6, Meta: records.MessageMeta{Index: 0, Role: "user"}},
		{Seq: 7, Meta: records.MessageMeta{Index: 1, Role: "assistant", HasToolCalls: true}},
		{Seq: 8, Meta: records.MessageMeta{Index: 2, Role: "assistant", HasToolCalls: true}},
		{Seq: 9, Meta: records.MessageMeta{Index: 3, Role: "assistant", HasToolCalls: true}},
		{Seq: 10, Meta: records.MessageMeta{Index: 4, Role: "assistant", HasToolCalls: true}},
	}
	// LastUpdatedMsgIndex == -1 + 4 assistant tool steps -> initial combined with stale!
	metaInit := ComputeTaskBoardNoticeFromMeta(board, slots, nil, 4)
	if metaInit == nil || metaInit.Reason != TriggerInitial || !strings.Contains(metaInit.Content, `<task_board_notice reason="stale" rev="3" steps="4"`) {
		t.Fatalf("ComputeTaskBoardNoticeFromMeta initial+stale unexpected: %+v", metaInit)
	}

	// Updated at msg index 0 -> 4 steps after index 0 -> stale only!
	boardUpdated := *board
	boardUpdated.LastUpdatedMsgIndex = 0
	metaStale := ComputeTaskBoardNoticeFromMeta(&boardUpdated, slots, nil, 4)
	if metaStale == nil || metaStale.Reason != TriggerStale {
		t.Fatalf("ComputeTaskBoardNoticeFromMeta stale unexpected: %+v", metaStale)
	}

	// Suppressed when tail event is task_board_settle_reminder!
	slotsWithReminder := append(slots, storage.MsgSlot{
		Seq:  11,
		Meta: records.MessageMeta{Index: 5, Role: "event", Event: records.EventTaskBoardSettleReminder},
	})
	if got := ComputeTaskBoardNoticeFromMeta(&boardUpdated, slotsWithReminder, nil, 4); got != nil {
		t.Fatalf("expected stale notice suppressed after task_board_settle_reminder, got %+v", got)
	}

	// Compacted view covering LastUpdatedMsgIndex -> compacted notice!
	compView := &records.CompactionViewRecord{CoveredThroughMsgIndex: 2, CoveredThroughSeq: 8}
	metaComp := ComputeTaskBoardNoticeFromMeta(&boardUpdated, slotsWithReminder, compView, 4)
	if metaComp == nil || metaComp.Reason != TriggerCompacted {
		t.Fatalf("ComputeTaskBoardNoticeFromMeta compacted unexpected: %+v", metaComp)
	}

	// 7. HasIncompleteTasks & CheckCleanOnSettle (once per rev).
	if !HasIncompleteTasks(board) {
		t.Fatal("expected HasIncompleteTasks=true when in_progress item exists")
	}
	rem := CheckCleanOnSettle(board, nil)
	if rem == nil || rem.Rev != 3 || len(rem.InProgressIDs) != 1 || rem.InProgressIDs[0] != `id&<"1">` {
		t.Fatalf("CheckCleanOnSettle unexpected: %+v", rem)
	}
	alreadyReminded := uint64(3)
	if CheckCleanOnSettle(board, &alreadyReminded) != nil {
		t.Fatal("CheckCleanOnSettle must not remind twice for the same rev")
	}

	cleanBoard := &records.TaskBoardRecord{
		ConversationID: "main",
		Rev:            4,
		Items: []records.TaskBoardItem{
			{ID: "t1", Title: "Pending for later", Status: records.TaskBoardStatusPending},
			{ID: "t2", Title: "Done", Status: records.TaskBoardStatusDone},
			{ID: "t3", Title: "Blocked", Status: records.TaskBoardStatusBlocked},
			{ID: "t4", Title: "Skipped", Status: records.TaskBoardStatusSkipped},
		},
	}
	if HasIncompleteTasks(cleanBoard) || CheckCleanOnSettle(cleanBoard, nil) != nil {
		t.Fatal("board without in_progress items must be considered clean for settle")
	}
}

func TestTaskBoardInitialParseAndCorruptDetection(t *testing.T) {
	// BuildInitialTaskBoard auto-assigns id=t1/t2 and status=pending when omitted.
	initBoard, err := BuildInitialTaskBoard("main", []map[string]any{
		{"title": "Step one"},
		{"id": "custom", "title": "Step two", "status": "in_progress", "note": "active"},
	}, 10, 1, "2026-12-05T10:00:00.000Z")
	if err != nil {
		t.Fatalf("BuildInitialTaskBoard: %v", err)
	}
	if initBoard == nil || initBoard.Rev != 1 || initBoard.LastUpdatedMsgIndex != -1 || len(initBoard.Items) != 2 {
		t.Fatalf("unexpected initial board: %+v", initBoard)
	}
	if initBoard.Items[0].ID != "t1" || initBoard.Items[0].Status != records.TaskBoardStatusPending {
		t.Fatalf("expected auto id=t1 status=pending, got %+v", initBoard.Items[0])
	}

	// ParseTaskBoardArguments matches Rust/TS/Python update|read rules.
	parsedUpd, err := ParseTaskBoardArguments(map[string]any{
		"action": "update",
		"items":  []any{map[string]any{"id": "t1", "title": "x", "status": "done"}},
	})
	if err != nil || parsedUpd.Action != ActionUpdate || len(parsedUpd.Items) != 1 {
		t.Fatalf("ParseTaskBoardArguments update unexpected: %+v, %v", parsedUpd, err)
	}
	if _, err := ParseTaskBoardArguments(map[string]any{"action": "read", "items": []any{}}); !errors.IsCode(err, "invalid-arguments") {
		t.Fatalf("expected invalid-arguments for items on read, got %v", err)
	}

	// ParseTaskBoardRecord rejects malformed data with 503 corrupt-session.
	if _, err := ParseTaskBoardRecord("main", map[string]any{"conversationId": "other", "rev": 1}); !errors.IsCode(err, "corrupt-session") {
		t.Fatalf("expected 503 corrupt-session on cid mismatch, got %v", err)
	}
	if _, err := LoadBoardFromMap(map[string]any{records.TaskBoardKey("main"): "bad"}, "main"); !errors.IsCode(err, "corrupt-session") {
		t.Fatalf("expected 503 corrupt-session on non-object board, got %v", err)
	}
}
