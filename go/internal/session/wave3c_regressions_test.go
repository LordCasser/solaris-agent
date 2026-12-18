package session

import (
	"context"
	"encoding/base64"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/collaboration"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/execution"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// Minimal valid 1x1 RGBA PNG for multimodal preflight tests.
const wave3CTinyPNGBase64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="

func wave3CImagePart() definitions.ContentPart {
	raw, _ := base64.StdEncoding.DecodeString(wave3CTinyPNGBase64)
	return definitions.ContentPart{
		Type:      "image",
		MediaType: "image/png",
		Data:      base64.StdEncoding.EncodeToString(raw),
	}
}

// ==================== [C-P1-2] Versioned CompactionView loading & Rewind trimming ====================

func TestWave3C_C_P1_2_VersionedCompactionViewLoadAndRewind(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{})
	ctx := t.Context()

	var spID string
	stamp := util.NowISO()
	if err := env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		conv := st.GetConversation("main")
		conv["messageCount"] = uint64(2)
		conv["activeCompactionViewId"] = "cv_v2"
		viewEarly := records.CompactionViewRecord{
			ViewID:         "cv_v2",
			ConversationID: "main",
			Entries: []records.CompactionViewEntry{
				{
					Kind:          "compact",
					SummaryID:     "c_1",
					StartUnitID:   "u_1",
					EndUnitID:     "u_2",
					Summary:       "Summary of msgs 0..1",
					StartMsgIndex: 0,
					EndMsgIndex:   1,
				},
				{
					Kind:          "compact",
					SummaryID:     "c_2",
					StartUnitID:   "u_3",
					EndUnitID:     "u_4",
					Summary:       "Summary of msgs 2..3",
					StartMsgIndex: 2,
					EndMsgIndex:   3,
				},
			},
			CreatedAt: stamp,
		}
		_, err := env.session.Core().CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.MessageKey("main", 0), Value: map[string]any{"index": uint64(0), "role": "user", "content": "u0", "createdAt": stamp}},
			{ID: records.MessageKey("main", 1), Value: map[string]any{"index": uint64(1), "role": "assistant", "content": "a1", "createdAt": stamp}},
			{ID: records.CompactionViewKey("main", "cv_v2"), Value: viewEarly},
			{ID: records.ConversationKey("main"), Value: conv},
		}, host.CommitOptions{EmitSafePoint: true, PointReason: records.PointKindConversationTurn})
		if err != nil {
			return err
		}

		// Record safe point ID at msgCount=2 (where sum_1 survives and sum_2 trims away).
		pts, err := safePointsInJournal(st.Journal, "")
		if err != nil {
			return err
		}
		spID = pts[len(pts)-1].PointID

		// Advance further to msgCount=4 with newer view `cv_v3` and tombstone `cv_v2`.
		conv2 := st.GetConversation("main")
		conv2["messageCount"] = uint64(4)
		conv2["activeCompactionViewId"] = "cv_v3"
		viewLater := records.CompactionViewRecord{
			ViewID:         "cv_v3",
			ConversationID: "main",
			Entries: []records.CompactionViewEntry{
				{
					Kind:          "compact",
					SummaryID:     "c_3",
					StartUnitID:   "u_1",
					EndUnitID:     "u_4",
					Summary:       "Summary of 0..3",
					StartMsgIndex: 0,
					EndMsgIndex:   3,
				},
			},
			CreatedAt: stamp,
		}
		_, err = env.session.Core().CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.MessageKey("main", 2), Value: map[string]any{"index": uint64(2), "role": "user", "content": "u2", "createdAt": stamp}},
			{ID: records.MessageKey("main", 3), Value: map[string]any{"index": uint64(3), "role": "assistant", "content": "a3", "createdAt": stamp}},
			{ID: records.CompactionViewKey("main", "cv_v2"), Value: nil},
			{ID: records.CompactionViewKey("main", "cv_v3"), Value: viewLater},
			{ID: records.ConversationKey("main"), Value: conv2},
		}, host.CommitOptions{EmitSafePoint: true, PointReason: records.PointKindConversationTurn})
		return err
	}); err != nil {
		t.Fatalf("seed versioned compaction views: %v", err)
	}

	// 1. Session.Context and Session.ListTools MUST load versioned `conv:main:compaction:cv_v3`!
	cv, err := env.session.Context("main")
	if err != nil {
		t.Fatalf("Session.Context: %v", err)
	}
	if cv.ActiveCompactionView == nil || strField(cv.ActiveCompactionView, "viewId") != "cv_v3" {
		t.Fatalf("expected activeCompactionView viewId=cv_v3, got %v", cv.ActiveCompactionView)
	}
	entries, err := env.session.ListTools("main", nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	recallEnabled := false
	for _, e := range entries {
		if e.Name == "recall_context" && e.Status == definitions.ToolStatusActive {
			recallEnabled = true
		}
	}
	if !recallEnabled {
		t.Fatalf("expected recall_context enabled when versioned compaction view has compact entry, got %+v", entries)
	}

	// 2. Rewind to spID (msgCount=2): `cv_v2` MUST be trimmed to only [0..1] (sum_1), `cv_v3` tombstoned!
	if _, err := env.session.Rewind(ctx, RewindOptions{PointID: spID}); err != nil {
		t.Fatalf("Rewind to spID: %v", err)
	}
	if err := env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		ws := st.Journal.WorkingSet()
		conv := st.GetConversation("main")
		if strField(conv, "activeCompactionViewId") != "cv_v2" {
			t.Fatalf("expected activeCompactionViewId=cv_v2 after partial rewind, got %v", conv["activeCompactionViewId"])
		}
		if _, hasV3 := ws[records.CompactionViewKey("main", "cv_v3")]; hasV3 {
			t.Fatalf("expected cv_v3 tombstoned after rewind")
		}
		rec, _, key := loadActiveCompactionView(ws, "main")
		if key != records.CompactionViewKey("main", "cv_v2") || rec == nil || len(rec.Entries) != 1 || rec.Entries[0].SummaryID != "c_1" {
			t.Fatalf("expected trimmed cv_v2 with only c_1, got key=%q rec=%+v", key, rec)
		}
		return nil
	}); err != nil {
		t.Fatalf("verify partial rewind: %v", err)
	}

	// 3. Rewind to initial pt-start (msgCount=0): trimmed == nil -> activeCompactionViewId cleared & cv_v2 tombstoned!
	if _, err := env.session.Rewind(ctx, RewindOptions{PointID: "pt-start"}); err != nil {
		t.Fatalf("Rewind to pt-start: %v", err)
	}
	if err := env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		ws := st.Journal.WorkingSet()
		conv := st.GetConversation("main")
		if _, hasID := conv["activeCompactionViewId"]; hasID {
			t.Fatalf("expected activeCompactionViewId cleared on full rewind, got %v", conv["activeCompactionViewId"])
		}
		if _, hasV2 := ws[records.CompactionViewKey("main", "cv_v2")]; hasV2 {
			t.Fatalf("expected cv_v2 tombstoned on full rewind")
		}
		return nil
	}); err != nil {
		t.Fatalf("verify full rewind: %v", err)
	}
}

// ==================== [C-P1-3] Active interrupt(reclaimQueuedInputs: true) & preflight skip ====================

func TestWave3C_C_P1_3_ActiveInterruptReclaimAndPreflightSkip(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	env := newTestSessionEnv(t, testSessionOpts{
		handlers: []streamHandler{
			blockingStreamHandler(started, release, "first-turn"),
			func(_ context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
				var lastUser string
				for _, m := range req.Messages {
					if m["role"] == "user" {
						lastUser = strField(m, "content")
					}
				}
				return textReplyStream("saw:"+lastUser, 20, 10), nil
			},
		},
	})
	ctx := t.Context()

	// Create a second conversation to act as active delegator owning a queued delegation on main.
	if _, err := env.session.Conversations().Create(ctx, CreateConversationOptions{
		ConversationID: "delegator",
		ParentID:       "main",
		ProfileID:      "worker",
	}); err != nil {
		t.Fatalf("Create delegator: %v", err)
	}

	mainH, err := env.session.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main): %v", err)
	}
	if _, err := mainH.Submit(ctx, "start active turn"); err != nil {
		t.Fatalf("Submit initial: %v", err)
	}
	<-started

	// Queue:
	// 1. A steer switching to p/m3 (which supports NO reasoning efforts -> would reject effort="low" if NOT skipped!)
	if _, err := mainH.Steer(ctx, SteerOptions{
		RequestID: "queued-steer-m3",
		Behaviors: []DirectiveBehavior{BehaviorModel("p/m3")},
	}); err != nil {
		t.Fatalf("Steer p/m3: %v", err)
	}
	// 2. A followUp message that must be reclaimed and NEVER executed.
	if _, err := mainH.Submit(ctx, "must-be-reclaimed", SubmitOptions{RequestID: "queued-fu-1"}); err != nil {
		t.Fatalf("Submit queued-fu-1: %v", err)
	}
	// 3. A queued formal delegation pending-directive + delegation record + active delegator -> waitGraph edge!
	if err := env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		stamp := util.NowISO()
		st.PendingDirectiveSeq++
		delConv := st.GetConversation("delegator")
		delConv["lifecycle"] = string(records.LifecycleActive)
		delConv["activeTurnId"] = "t-del-1"
		delRec := map[string]any{
			"delegationRef":           "del_reclaim_1",
			"delegatorConversationId": "delegator",
			"delegatorTurnId":         "t-del-1",
			"targetConversationId":    "main",
			"prompt":                  "do work",
			"status":                  string(records.DelegationStatusQueued),
			"createdAt":               stamp,
		}
		pdDel := map[string]any{
			"requestId":      "pd_del_1",
			"conversationId": "main",
			"control":        string(execution.DirectiveFollowUp),
			"status":         string(records.PendingDirectiveQueued),
			"order":          st.PendingDirectiveSeq,
			"sequence":       st.PendingDirectiveSeq,
			"delegationRef":  "del_reclaim_1",
			"delegation": map[string]any{
				"delegationRef":      "del_reclaim_1",
				"fromConversationId": "delegator",
				"fromTurnId":         "t-del-1",
				"prompt":             "do work",
			},
			"createdAt": stamp,
		}
		_, err := env.session.Core().CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.ConversationKey("delegator"), Value: delConv},
			{ID: records.DelegationKey("del_reclaim_1"), Value: delRec},
			{ID: records.PendingDirectiveKey("main", "pd_del_1"), Value: pdDel},
		}, host.CommitOptions{})
		if err != nil {
			return err
		}
		env.session.WaitGraph().SyncDelegationEdgesFromState(st)
		return nil
	}); err != nil {
		t.Fatalf("seed queued delegation: %v", err)
	}
	if !env.session.WaitGraph().HasDelegationEdge("del_reclaim_1") {
		t.Fatal("expected waitGraph delegation edge del_reclaim_1 before reclaim")
	}

	// Issue active interrupt(reclaimQueuedInputs: true) with effort="low" (valid on p/m1, INVALID on queued steer p/m3!).
	reclaimTrue := true
	intRes, err := mainH.Interrupt(ctx, InterruptOptions{
		RequestID:           "int-reclaim-1",
		ReclaimQueuedInputs: &reclaimTrue,
		Behaviors: []DirectiveBehavior{
			BehaviorEffort(definitions.Set("low")),
			BehaviorMessage("override-now"),
		},
	})
	if err != nil {
		t.Fatalf("active interrupt(reclaimQueuedInputs=true) should skip queued p/m3 and succeed: %v", err)
	}
	if !intRes.Accepted || !intRes.Queued {
		t.Fatalf("unexpected interrupt result: %+v", intRes)
	}

	// Verify waitGraph edge removed, queued delegation cancelled, and prior queued pending-directives tombstoned!
	if env.session.WaitGraph().HasDelegationEdge("del_reclaim_1") {
		t.Fatal("expected waitGraph delegation edge del_reclaim_1 removed after active interrupt reclaim")
	}
	if err := env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		ws := st.Journal.WorkingSet()
		for _, oldReq := range []string{"queued-steer-m3", "queued-fu-1", "pd_del_1"} {
			raw, err := st.Journal.GetRecord(records.PendingDirectiveKey("main", oldReq))
			if err != nil {
				return err
			}
			m, _ := raw.(map[string]any)
			if strField(m, "status") != string(records.PendingDirectiveCancelled) {
				t.Fatalf("expected %s cancelled, got %v", oldReq, m)
			}
		}
		rawDel, err := st.Journal.GetRecord(records.DelegationKey("del_reclaim_1"))
		if err != nil {
			return err
		}
		dm, _ := rawDel.(map[string]any)
		if strField(dm, "status") != string(records.DelegationStatusCancelled) {
			t.Fatalf("expected delegation del_reclaim_1 cancelled, got %v", dm)
		}
		for _, pd := range collaboration.LoadQueuedPendingDirectives(ws, "main") {
			if strField(pd, "requestId") != "int-reclaim-1" {
				t.Fatalf("unexpected surviving queued directive: %v", pd)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("verify reclaimed records: %v", err)
	}

	close(release)
	if err := mainH.WhenIdle(ctx); err != nil {
		t.Fatalf("main.WhenIdle: %v", err)
	}

	// Verify p/m3 was NEVER applied, must-be-reclaimed NEVER ran, and override-now DID run!
	snap, err := mainH.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	ab := mapField(snap, "activeBinding")
	if strField(ab, "model") != "p/m1" || strField(ab, "effort") != "low" {
		t.Fatalf("expected activeBinding {model:p/m1, effort:low}, got %v", ab)
	}
	msgs, err := mainH.Messages()
	if err != nil {
		t.Fatalf("Messages: %v", err)
	}
	sawOverride := false
	for _, m := range msgs {
		c := strField(m, "content")
		if strings.Contains(c, "must-be-reclaimed") {
			t.Fatalf("reclaimed followUp message unexpectedly persisted/executed: %v", m)
		}
		if c == "override-now" {
			sawOverride = true
		}
	}
	if !sawOverride {
		t.Fatalf("expected override-now message in history, got %v", msgs)
	}
}

// ==================== [C-P1-4] Multimodal 400 modality-not-supported BEFORE disk/journal ====================

func TestWave3C_C_P1_4_MultimodalModalityNotSupportedZeroSideEffects(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{})
	ctx := t.Context()
	mainH, err := env.session.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main): %v", err)
	}

	// Switch main to p/m3 (no inputModalities declared -> default ["text"]).
	if _, err := mainH.Configure(ctx, ConfigureConversationPatch{Model: "p/m3"}); err != nil {
		t.Fatalf("Configure p/m3: %v", err)
	}

	var seqBefore uint64
	_ = env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		seqBefore = st.Journal.Seq()
		return nil
	})

	// Submitting an image part to text-only p/m3 MUST fail 400 modality-not-supported with ZERO disk/journal writes!
	_, err = mainH.SubmitParts(ctx, []definitions.ContentPart{
		{Type: "text", Text: "describe this"},
		wave3CImagePart(),
	})
	se := assertServiceErr(t, err, "modality-not-supported", 400)
	if se.Details["model"] != "p/m3" || se.Details["modality"] != "image" {
		t.Fatalf("expected details {model:p/m3, modality:image}, got %v", se.Details)
	}

	if entries, rErr := os.ReadDir(env.artifactsDir); rErr == nil && len(entries) > 0 {
		t.Fatalf("expected 0 files in artifactsDir after modality rejection, got %d", len(entries))
	}
	_ = env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		if st.Journal.Seq() != seqBefore {
			t.Fatalf("expected journal seq unchanged (%d), got %d", seqBefore, st.Journal.Seq())
		}
		return nil
	})

	// Switching from p/m3 -> p/m1 (supports image) in the SAME directive MUST succeed!
	if _, err := mainH.SubmitParts(ctx, []definitions.ContentPart{
		{Type: "text", Text: "describe on vision model"},
		wave3CImagePart(),
	}, SubmitOptions{
		Behaviors: []DirectiveBehavior{BehaviorModel("p/m1")},
	}); err != nil {
		t.Fatalf("SubmitParts switching to vision model p/m1: %v", err)
	}
	if err := mainH.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle: %v", err)
	}

	// Conversely, switching from p/m1 -> p/m3 with an image part in the SAME directive MUST fail with zero side effects!
	beforeEntries, _ := os.ReadDir(env.artifactsDir)
	_ = env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		seqBefore = st.Journal.Seq()
		return nil
	})
	_, err = mainH.SubmitParts(ctx, []definitions.ContentPart{wave3CImagePart()}, SubmitOptions{
		Behaviors: []DirectiveBehavior{BehaviorModel("p/m3")},
	})
	se2 := assertServiceErr(t, err, "modality-not-supported", 400)
	if se2.Details["model"] != "p/m3" || se2.Details["modality"] != "image" {
		t.Fatalf("expected details {model:p/m3, modality:image}, got %v", se2.Details)
	}
	afterEntries, _ := os.ReadDir(env.artifactsDir)
	if len(afterEntries) != len(beforeEntries) {
		t.Fatalf("expected no new artifact blobs on rejected switch-to-text-only model")
	}
	_ = env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		if st.Journal.Seq() != seqBefore {
			t.Fatalf("expected journal seq unchanged (%d), got %d", seqBefore, st.Journal.Seq())
		}
		return nil
	})
}

// ==================== [C-P1-5] Single-commit atomic PostToInbox idle wake ====================

func TestWave3C_C_P1_5_AtomicPostToInboxIdleWakeSingleCommit(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	env := newTestSessionEnv(t, testSessionOpts{
		handlers: []streamHandler{
			blockingStreamHandler(started, release, "inbox-woken-reply"),
		},
	})
	ctx := t.Context()

	child, err := env.session.Conversations().Create(ctx, CreateConversationOptions{
		ConversationID: "inbox_atomic",
		ParentID:       "main",
		ProfileID:      "worker",
	})
	if err != nil {
		t.Fatalf("Create inbox_atomic: %v", err)
	}

	var seqBefore uint64
	_ = env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		seqBefore = st.Journal.Seq()
		return nil
	})

	res, err := child.PostToInbox(ctx, PostToInboxOptions{
		Source:    "webhook",
		Content:   "wake-atomically",
		Wake:      records.PostToInboxWakeAlways,
		RequestID: "inb-atomic-1",
	})
	if err != nil {
		t.Fatalf("PostToInbox: %v", err)
	}
	if res.Delivery != collaboration.PostToInboxDeliveryWokeIdleTurn ||
		res.Status != "woken" || !res.Woke || res.TurnID == "" || res.CommitSeq != seqBefore+1 ||
		res.RequestID != "inb-atomic-1" || res.CoalesceCount != 1 {
		t.Fatalf("unexpected atomic wake receipt: %+v (seqBefore=%d)", res, seqBefore)
	}

	<-started
	if err := env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		rawTurn, err := st.Journal.GetRecord(records.TurnKey("inbox_atomic", res.TurnID))
		if err != nil {
			return err
		}
		tm, _ := rawTurn.(map[string]any)
		if strField(tm, "branchId") == "" || strField(tm, "startedAt") == "" {
			t.Fatalf("expected atomic turn record with branchId and startedAt, got %v", tm)
		}
		return nil
	}); err != nil {
		t.Fatalf("verify atomic turn: %v", err)
	}

	// Posting while active MUST return delivery=queued_active_turn!
	activeRes, err := child.PostToInbox(ctx, PostToInboxOptions{
		Source:  "webhook",
		Content: "while-active",
		Wake:    records.PostToInboxWakeIfActive,
	})
	if err != nil {
		t.Fatalf("PostToInbox while active: %v", err)
	}
	if activeRes.Delivery != collaboration.PostToInboxDeliveryQueuedActiveTurn || activeRes.Status != "woken" || !activeRes.Woke {
		t.Fatalf("expected queued_active_turn woken, got %+v", activeRes)
	}

	close(release)
	if err := child.WhenIdle(ctx); err != nil {
		t.Fatalf("child.WhenIdle: %v", err)
	}
}

// ==================== [C-P1-8] Atomic single-batch Session.ResumeAll ====================

func TestWave3C_C_P1_8_ResumeAllSingleAtomicBatch(t *testing.T) {
	startedA := make(chan struct{}, 1)
	startedB := make(chan struct{}, 1)
	release := make(chan struct{})
	var mu sync.Mutex
	seen := 0
	makeHandler := func() streamHandler {
		return func(ctx context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
			mu.Lock()
			seen++
			n := seen
			mu.Unlock()
			if n == 1 {
				startedA <- struct{}{}
			} else {
				startedB <- struct{}{}
			}
			select {
			case <-release:
				return textReplyStream("resumed-ok", 10, 5), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	env := newTestSessionEnv(t, testSessionOpts{
		handlers: []streamHandler{makeHandler(), makeHandler()},
	})
	ctx := t.Context()

	if _, err := env.session.Conversations().Create(ctx, CreateConversationOptions{
		ConversationID: "worker_a",
		ParentID:       "main",
		ProfileID:      "worker",
	}); err != nil {
		t.Fatalf("Create worker_a: %v", err)
	}
	if _, err := env.session.Conversations().Create(ctx, CreateConversationOptions{
		ConversationID: "worker_b",
		ParentID:       "main",
		ProfileID:      "worker",
	}); err != nil {
		t.Fatalf("Create worker_b: %v", err)
	}

	var seqBeforeResume uint64
	if err := env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		stamp := util.NowISO()
		changes := make([]storage.Change, 0, 4)
		for _, cid := range []string{"worker_a", "worker_b"} {
			conv := st.GetConversation(cid)
			tid := "turn-paused-" + cid
			conv["lifecycle"] = string(records.LifecyclePaused)
			conv["pauseReason"] = string(records.PauseReasonUserInterrupt)
			conv["activeTurnId"] = tid
			changes = append(changes,
				storage.Change{ID: records.TurnKey(cid, tid), Value: map[string]any{
					"turnId": tid, "conversationId": cid, "requestId": "req-" + cid, "status": "running", "createdAt": stamp,
				}},
				storage.Change{ID: records.ConversationKey(cid), Value: conv},
			)
		}
		batch, err := env.session.Core().CommitWithTimelineLocked(st, changes, host.CommitOptions{})
		if err != nil {
			return err
		}
		seqBeforeResume = batch.Seq
		return nil
	}); err != nil {
		t.Fatalf("pause workers: %v", err)
	}

	results, err := env.session.ResumeAll(ctx)
	if err != nil {
		t.Fatalf("ResumeAll: %v", err)
	}
	if len(results) != 2 || results[0].ConversationID != "worker_a" || results[1].ConversationID != "worker_b" {
		t.Fatalf("unexpected ResumeAll results: %+v", results)
	}

	<-startedA
	<-startedB
	if err := env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		seqMap := st.Journal.Secondary().LatestLiveSeq
		seqA := seqMap[records.ConversationKey("worker_a")]
		seqB := seqMap[records.ConversationKey("worker_b")]
		if seqA != seqBeforeResume+1 || seqB != seqBeforeResume+1 {
			t.Fatalf("expected both worker_a and worker_b committed atomically in ONE batch seq=%d, got seqA=%d seqB=%d",
				seqBeforeResume+1, seqA, seqB)
		}
		return nil
	}); err != nil {
		t.Fatalf("verify single atomic batch: %v", err)
	}

	close(release)
	if err := env.session.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle: %v", err)
	}
}

func TestWave3C_C_P1_8_ResumeAllCommitFailureLeavesZeroMutations(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{})
	ctx := t.Context()

	if _, err := env.session.Conversations().Create(ctx, CreateConversationOptions{
		ConversationID: "worker_a",
		ParentID:       "main",
		ProfileID:      "worker",
	}); err != nil {
		t.Fatalf("Create worker_a: %v", err)
	}
	if _, err := env.session.Conversations().Create(ctx, CreateConversationOptions{
		ConversationID: "worker_b",
		ParentID:       "main",
		ProfileID:      "worker",
	}); err != nil {
		t.Fatalf("Create worker_b: %v", err)
	}

	// Pause both with retired model (triggering fallback reason) and close journal fd so single commit fails!
	if err := env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		stamp := util.NowISO()
		var changes []storage.Change
		for _, cid := range []string{"worker_a", "worker_b"} {
			conv := st.GetConversation(cid)
			conv["lifecycle"] = string(records.LifecyclePaused)
			conv["pauseReason"] = string(records.PauseReasonUserInterrupt)
			mapField(conv, "activeBinding")["model"] = "p/retired-model"
			changes = append(changes, storage.Change{ID: records.ConversationKey(cid), Value: conv})
		}
		if _, err := env.session.Core().CommitWithTimelineLocked(st, changes, host.CommitOptions{}); err != nil {
			return err
		}
		_ = stamp
		return st.Journal.Close()
	}); err != nil {
		t.Fatalf("seed paused & close journal: %v", err)
	}

	if _, err := env.session.ResumeAll(ctx); err == nil {
		t.Fatal("expected ResumeAll to fail on closed journal")
	}

	if err := env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		if len(st.ActiveDrivers) != 0 {
			t.Fatalf("expected 0 active drivers reserved after failed ResumeAll, got %v", st.ActiveDrivers)
		}
		if len(st.PendingBindingFallbackReasons) != 0 {
			t.Fatalf("expected 0 PendingBindingFallbackReasons leaked after failed ResumeAll, got %v", st.PendingBindingFallbackReasons)
		}
		for _, cid := range []string{"worker_a", "worker_b"} {
			if strField(st.GetConversation(cid), "lifecycle") != string(records.LifecyclePaused) {
				t.Fatalf("expected %s to remain paused after failed atomic commit", cid)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("verify rollback state: %v", err)
	}
}

// ==================== [C-P1-10] Paused with surviving HITL + quota_paused + message ====================

func TestWave3C_C_P1_10_PausedSurvivingHitlQuotaAndFollowUp(t *testing.T) {
	lowQuota := uint64(50)
	env := newTestSessionEnv(t, testSessionOpts{
		maxSessionTokens: &lowQuota,
		handlers: []streamHandler{
			// 1. After surviving ask_user is answered and paired, resumed turn finishes cleanly with raised quota & p/m2!
			func(_ context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
				if req.Model != "m2" {
					t.Errorf("expected resumed HITL turn to use updated wire model m2, got %q", req.Model)
				}
				return textReplyStream("hitl-turn-finished", 30, 10), nil
			},
			// 2. Queued followUp message MUST drain right after HITL turn completes (not stranded)!
			func(_ context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
				var lastUser string
				for _, m := range req.Messages {
					if m["role"] == "user" {
						lastUser = strField(m, "content")
					}
				}
				return textReplyStream("followup-saw:"+lastUser, 20, 10), nil
			},
		},
	})
	ctx := t.Context()

	stamp := util.NowISO()
	if err := env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		conv := st.GetConversation("main")
		conv["lifecycle"] = string(records.LifecyclePaused)
		conv["pauseReason"] = string(records.PauseReasonQuotaPaused)
		conv["activeTurnId"] = "turn-hitl-1"
		conv["messageCount"] = uint64(2)

		turnRec := map[string]any{
			"turnId":         "turn-hitl-1",
			"conversationId": "main",
			"requestId":      "req-orig",
			"status":         "running",
			"createdAt":      stamp,
		}
		userMsg := map[string]any{
			"index":     uint64(0),
			"role":      "user",
			"content":   "ask me first",
			"turnId":    "turn-hitl-1",
			"requestId": "req-orig",
			"createdAt": stamp,
		}
		asstMsg := map[string]any{
			"index":     uint64(1),
			"role":      "assistant",
			"content":   "",
			"turnId":    "turn-hitl-1",
			"requestId": "req-orig",
			"toolCalls": []any{
				map[string]any{
					"id":        "tc_ask_1",
					"callRef":   "call_ask_1",
					"name":      "ask_user",
					"arguments": `{"question":"Proceed?"}`,
				},
			},
			"createdAt": stamp,
		}
		callRec := map[string]any{
			"callRef":        "call_ask_1",
			"callId":         "tc_ask_1",
			"conversationId": "main",
			"turnId":         "turn-hitl-1",
			"name":           "ask_user",
			"status":         "running",
			"interactionId":  "int_ask_1",
			"createdAt":      stamp,
		}
		interRec := records.InteractionRecord{
			InteractionID:   "int_ask_1",
			SessionID:       st.SessionID,
			ConversationID:  "main",
			TurnID:          "turn-hitl-1",
			CallRef:         "call_ask_1",
			Kind:            records.InteractionKindAskUser,
			Payload:         map[string]any{"prompt": "Proceed?"},
			Status:          records.InteractionStatusPending,
			TimeoutBehavior: records.InteractionTimeoutReturnNotice,
			CreatedAt:       stamp,
			ExpiresAt:       time.Now().Add(time.Hour).UTC().Format(util.ISO8601Millis),
		}
		inTok, outTok := uint64(60), uint64(40)
		attemptRec := records.AttemptRecord{
			RequestRef:     "req_att_1",
			Number:         1,
			SessionID:      st.SessionID,
			ConversationID: "main",
			TurnID:         "turn-hitl-1",
			Model:          "p/m1",
			Purpose:        "turn",
			Status:         "succeeded",
			Usage:          &records.UsageSnapshot{Input: &inTok, Output: &outTok, FinalFields: []string{"input", "output"}},
			FinalFields:    []string{"input", "output"},
			CreatedAt:      stamp,
			FinishedAt:     stamp,
		}
		_, err := env.session.Core().CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.TurnKey("main", "turn-hitl-1"), Value: turnRec},
			{ID: records.MessageKey("main", 0), Value: userMsg},
			{ID: records.MessageKey("main", 1), Value: asstMsg},
			{ID: records.CallKey("call_ask_1"), Value: callRec},
			{ID: records.InteractionKey("int_ask_1"), Value: interRec},
			{ID: records.AttemptKey("req_att_1", 1), Value: attemptRec},
			{ID: records.ConversationKey("main"), Value: conv},
		}, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("seed quota_paused + surviving HITL: %v", err)
	}

	mainH, err := env.session.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main): %v", err)
	}

	res, err := mainH.Submit(ctx, "do-followup-after-hitl", SubmitOptions{
		RequestID: "req-hitl-fu-1",
		Behaviors: []DirectiveBehavior{
			BehaviorMaxSessionTokens(definitions.Set(uint64(500_000))),
			BehaviorModel("p/m2"),
		},
	})
	if err != nil {
		t.Fatalf("Submit waking quota_paused + surviving HITL: %v", err)
	}
	if !res.Accepted || !res.Queued || res.Lifecycle != string(records.LifecycleActive) {
		t.Fatalf("expected accepted+queued+active resume receipt, got %+v", res)
	}
	if strField(res.Binding, "model") != "p/m2" {
		t.Fatalf("expected updated binding model p/m2 on resume commit, got %v", res.Binding)
	}

	if err := env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		if st.LimitOverrides["maxSessionTokens"] == nil || *st.LimitOverrides["maxSessionTokens"] != 500_000 {
			t.Fatalf("expected st.LimitOverrides[maxSessionTokens]=500000 immediately on resume, got %v", st.LimitOverrides)
		}
		rawPD, err := st.Journal.GetRecord(records.PendingDirectiveKey("main", "req-hitl-fu-1"))
		if err != nil {
			return err
		}
		pd, _ := rawPD.(map[string]any)
		if n, ok := u64Field(pd, "nextMaxSessionTokens"); !ok || n != 500_000 {
			t.Fatalf("expected pd.nextMaxSessionTokens=500000, got %v", pd)
		}
		return nil
	}); err != nil {
		t.Fatalf("verify atomic quota/pd commit: %v", err)
	}

	if _, err := env.session.Interactions().Resolve(ctx, "int_ask_1", map[string]any{
		"kind":   "ask_user",
		"answer": "yes-proceed",
	}); err != nil {
		t.Fatalf("Interactions.Resolve: %v", err)
	}

	if err := mainH.WhenIdle(ctx); err != nil {
		t.Fatalf("main.WhenIdle: %v", err)
	}

	snap, err := mainH.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if strField(snap, "lifecycle") != string(records.LifecycleIdle) {
		t.Fatalf("expected lifecycle=idle (no quota_paused re-pause), got lifecycle=%q pauseReason=%q",
			strField(snap, "lifecycle"), strField(snap, "pauseReason"))
	}
	resp, err := mainH.Response()
	if err != nil {
		t.Fatalf("Response: %v", err)
	}
	if strField(resp, "output") != "followup-saw:do-followup-after-hitl" {
		t.Fatalf("expected final response from drained followUp turn, got %v", resp)
	}
	msgs, err := mainH.Messages()
	if err != nil {
		t.Fatalf("Messages: %v", err)
	}
	if len(msgs) < 5 || strField(msgs[2], "role") != "tool" {
		t.Fatalf("expected msgs[2] to be role=tool pairing assistant toolCalls, got %v", msgs)
	}
}

func TestWave3C_C_P1_10_PausedSurvivingToolApprovalSteerWithQuota(t *testing.T) {
	lowQuota := uint64(50)
	env := newTestSessionEnv(t, testSessionOpts{
		maxSessionTokens: &lowQuota,
		handlers: []streamHandler{
			func(_ context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
				var roles []string
				var sawSteer bool
				for _, m := range req.Messages {
					roles = append(roles, strField(m, "role"))
					if strField(m, "role") == "user" && strField(m, "content") == "steer-after-approval" {
						sawSteer = true
					}
				}
				if !sawSteer {
					t.Errorf("expected steer message absorbed after tool receipt, roles=%v", roles)
				}
				return textReplyStream("steered-after-approval-ok", 20, 10), nil
			},
		},
	})
	ctx := t.Context()

	stamp := util.NowISO()
	if err := env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		conv := st.GetConversation("main")
		conv["lifecycle"] = string(records.LifecyclePaused)
		conv["pauseReason"] = string(records.PauseReasonQuotaPaused)
		conv["activeTurnId"] = "turn-app-1"
		conv["messageCount"] = uint64(2)

		turnRec := map[string]any{
			"turnId": "turn-app-1", "conversationId": "main", "requestId": "req-app-orig",
			"status": "running", "createdAt": stamp,
		}
		userMsg := map[string]any{
			"index": uint64(0), "role": "user", "content": "run echo", "turnId": "turn-app-1", "createdAt": stamp,
		}
		asstMsg := map[string]any{
			"index": uint64(1), "role": "assistant", "content": "", "turnId": "turn-app-1",
			"toolCalls": []any{map[string]any{
				"id": "tc_echo_1", "callRef": "call_echo_1", "name": "echo_tool", "arguments": `{"value":"hi"}`,
			}},
			"createdAt": stamp,
		}
		callRec := map[string]any{
			"callRef": "call_echo_1", "callId": "tc_echo_1", "conversationId": "main",
			"turnId": "turn-app-1", "name": "echo_tool", "status": "running",
			"interactionId": "int_app_1", "args": map[string]any{"value": "hi"}, "createdAt": stamp,
		}
		interRec := records.InteractionRecord{
			InteractionID:   "int_app_1",
			SessionID:       st.SessionID,
			ConversationID:  "main",
			TurnID:          "turn-app-1",
			CallRef:         "call_echo_1",
			Kind:            records.InteractionKindToolApproval,
			Payload:         map[string]any{"toolName": "echo_tool"},
			Status:          records.InteractionStatusPending,
			TimeoutBehavior: records.InteractionTimeoutDenyAndFail,
			CreatedAt:       stamp,
			ExpiresAt:       time.Now().Add(time.Hour).UTC().Format(util.ISO8601Millis),
		}
		inTok, outTok := uint64(60), uint64(40)
		attemptRec := records.AttemptRecord{
			RequestRef:     "req_att_app_1",
			Number:         1,
			SessionID:      st.SessionID,
			ConversationID: "main",
			TurnID:         "turn-app-1",
			Model:          "p/m1",
			Purpose:        "turn",
			Status:         "succeeded",
			Usage:          &records.UsageSnapshot{Input: &inTok, Output: &outTok, FinalFields: []string{"input", "output"}},
			FinalFields:    []string{"input", "output"},
			CreatedAt:      stamp,
			FinishedAt:     stamp,
		}
		_, err := env.session.Core().CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.TurnKey("main", "turn-app-1"), Value: turnRec},
			{ID: records.MessageKey("main", 0), Value: userMsg},
			{ID: records.MessageKey("main", 1), Value: asstMsg},
			{ID: records.CallKey("call_echo_1"), Value: callRec},
			{ID: records.InteractionKey("int_app_1"), Value: interRec},
			{ID: records.AttemptKey("req_att_app_1", 1), Value: attemptRec},
			{ID: records.ConversationKey("main"), Value: conv},
		}, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("seed tool_approval paused: %v", err)
	}

	mainH, err := env.session.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main): %v", err)
	}
	res, err := mainH.SteerMessage(ctx, "steer-after-approval", SteerOptions{
		RequestID: "req-steer-app-1",
		Behaviors: []DirectiveBehavior{BehaviorMaxSessionTokens(definitions.Clear[uint64]())},
	})
	if err != nil {
		t.Fatalf("SteerMessage waking quota_paused + tool_approval: %v", err)
	}
	if !res.Accepted || !res.Queued || res.Lifecycle != string(records.LifecycleActive) {
		t.Fatalf("unexpected steer resume receipt: %+v", res)
	}

	// Approve tool call -> tool runs & pairs receipt -> BoundaryCommit delivers steer message cleanly!
	if _, err := env.session.Interactions().Resolve(ctx, "int_app_1", map[string]any{
		"kind":     "tool_approval",
		"approved": true,
	}); err != nil {
		t.Fatalf("Resolve tool_approval: %v", err)
	}
	if err := mainH.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle: %v", err)
	}
	resp, err := mainH.Response()
	if err != nil || strField(resp, "output") != "steered-after-approval-ok" {
		t.Fatalf("unexpected response: %v err=%v", resp, err)
	}
}

// ==================== [C-P1-11] Session.SetOverrides mutability leak ====================

func TestWave3C_C_P1_11_SetOverridesNoMutabilityLeak(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{})
	ctx := t.Context()

	view, err := env.session.SetOverrides(ctx, surface.SessionOverridesPatch{
		Tools: map[string]surface.ToolOverrideState{
			"echo_tool": surface.ToolOverrideDisabled,
		},
	}, SetOverridesOptions{Scope: surface.OverrideScopeMemory})
	if err != nil {
		t.Fatalf("SetOverrides: %v", err)
	}

	// Mutate returned view maps aggressively!
	view.Memory.Tools["echo_tool"] = surface.ToolOverrideEnabled
	view.Memory.Tools["injected_mem"] = surface.ToolOverrideDisabled
	view.Session.Tools["injected_sess"] = surface.ToolOverrideDisabled

	// Read fresh view: live state MUST be completely unaffected!
	fresh, err := env.session.Overrides()
	if err != nil {
		t.Fatalf("Overrides: %v", err)
	}
	if fresh.Memory.Tools["echo_tool"] != surface.ToolOverrideDisabled {
		t.Fatalf("live MemoryOverrides mutated via returned view: got %v", fresh.Memory.Tools)
	}
	if _, leaked := fresh.Memory.Tools["injected_mem"]; leaked {
		t.Fatalf("leaked injected_mem into live MemoryOverrides: %v", fresh.Memory.Tools)
	}
	if _, leaked := fresh.Session.Tools["injected_sess"]; leaked {
		t.Fatalf("leaked injected_sess into live SessionOverrides: %v", fresh.Session.Tools)
	}
}

// ==================== [C-P1-12] Exact preflight HTTP status, error codes & details ====================

func TestWave3C_C_P1_12_PreflightExactCodesAndDetails(t *testing.T) {
	extraTool, err := definitions.DefineTool(definitions.ToolOptions{
		Name:        "outside_pool_tool",
		Description: "Registered tool outside conversation toolPool",
		Parameters:  map[string]any{"type": "object", "properties": map[string]any{}},
		Execute:     func(context.Context, any, definitions.ToolContext) (any, error) { return "ok", nil },
	})
	if err != nil {
		t.Fatalf("DefineTool: %v", err)
	}

	env := newTestSessionEnv(t, testSessionOpts{
		extraTools: []*definitions.ToolDefinition{extraTool},
	})
	ctx := t.Context()

	mainH, err := env.session.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main): %v", err)
	}
	workerH, err := env.session.Conversations().Create(ctx, CreateConversationOptions{
		ConversationID: "w_preflight",
		ParentID:       "main",
		ProfileID:      "worker",
	})
	if err != nil {
		t.Fatalf("Create w_preflight: %v", err)
	}

	// 1. tools outside conversation toolPool -> 403 tool-outside-pool with {tool, poolMode}.
	_, err = mainH.Directive(ctx, DirectiveOptions{
		Control:   execution.DirectiveFollowUp,
		Behaviors: []DirectiveBehavior{BehaviorTools(definitions.Set([]string{"outside_pool_tool"}))},
	})
	se := assertServiceErr(t, err, "tool-outside-pool", 403)
	if se.Details["tool"] != "outside_pool_tool" || se.Details["poolMode"] != string(definitions.ToolPoolDynamic) {
		t.Fatalf("unexpected tool-outside-pool details: %v", se.Details)
	}

	// 2. allowAskUser: true on worker profile (HumanInteraction == nil) -> 400 invalid-directive.
	_, err = workerH.Directive(ctx, DirectiveOptions{
		Control:   execution.DirectiveFollowUp,
		Behaviors: []DirectiveBehavior{BehaviorAllowAskUser(true)},
	})
	se = assertServiceErr(t, err, "invalid-directive", 400)
	if se.Details["slot"] != "allowAskUser" || se.Details["profileId"] != "worker" {
		t.Fatalf("unexpected allowAskUser invalid-directive details: %v", se.Details)
	}

	// 3. Invalid SKILL_ID in Directive({type: 'skills'}) -> 400 invalid-skill-id.
	_, err = mainH.Directive(ctx, DirectiveOptions{
		Control:   execution.DirectiveFollowUp,
		Behaviors: []DirectiveBehavior{BehaviorSkills([]string{"../bad skill"})},
	})
	se = assertServiceErr(t, err, "invalid-skill-id", 400)
	if se.Details["skillId"] != "../bad skill" {
		t.Fatalf("unexpected invalid-skill-id details: %v", se.Details)
	}

	// 4. model-not-allowed -> 400 model-not-allowed with details.allowedModels.
	_, err = mainH.Directive(ctx, DirectiveOptions{
		Control:   execution.DirectiveFollowUp,
		Behaviors: []DirectiveBehavior{BehaviorModel("p/not-in-allowed")},
	})
	se = assertServiceErr(t, err, "model-not-allowed", 400)
	allowed, ok := se.Details["allowedModels"].([]string)
	if !ok || !slices.Equal(allowed, []string{"p/m1", "p/m2", "p/m3"}) {
		t.Fatalf("expected details.allowedModels=[p/m1 p/m2 p/m3], got %#v", se.Details)
	}

	// 5. effort-not-allowed -> 400 effort-not-allowed with details.supportedEfforts (both non-empty and empty []).
	_, err = mainH.Directive(ctx, DirectiveOptions{
		Control:   execution.DirectiveFollowUp,
		Behaviors: []DirectiveBehavior{BehaviorEffort(definitions.Set("high"))}, // p/m1 only supports low, medium
	})
	se = assertServiceErr(t, err, "effort-not-allowed", 400)
	supported, ok := se.Details["supportedEfforts"].([]string)
	if !ok || !slices.Equal(supported, []string{"low", "medium"}) {
		t.Fatalf("expected details.supportedEfforts=[low medium], got %#v", se.Details)
	}

	_, err = mainH.Directive(ctx, DirectiveOptions{
		Control: execution.DirectiveFollowUp,
		Behaviors: []DirectiveBehavior{
			BehaviorModel("p/m3"),
			BehaviorEffort(definitions.Set("low")),
		},
	})
	se = assertServiceErr(t, err, "effort-not-allowed", 400)
	supportedEmpty, ok := se.Details["supportedEfforts"].([]string)
	if !ok || supportedEmpty == nil || len(supportedEmpty) != 0 {
		t.Fatalf("expected non-nil empty details.supportedEfforts=[], got %#v", se.Details)
	}
}

// ==================== [C-P2-13] Directive replay snapshot verbatim & fallback reason cleanup ====================

func TestWave3C_C_P2_13_DirectiveReplayVerbatimSnapshotAndFallbackCleanup(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	env := newTestSessionEnv(t, testSessionOpts{
		handlers: []streamHandler{
			blockingStreamHandler(started, release, "turn1-done"),
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return textReplyStream("turn2-done", 15, 5), nil
			},
		},
	})
	ctx := t.Context()

	mainH, err := env.session.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main): %v", err)
	}
	if _, err := mainH.Submit(ctx, "turn-1"); err != nil {
		t.Fatalf("Submit turn-1: %v", err)
	}
	<-started

	// Submit queued followUp while main is active on model p/m1.
	origRes, err := mainH.Submit(ctx, "queued-while-active", SubmitOptions{
		RequestID: "req-replay-snap-1",
	})
	if err != nil {
		t.Fatalf("Submit queued-while-active: %v", err)
	}
	if !origRes.Queued || origRes.Lifecycle != string(records.LifecycleActive) || strField(origRes.Binding, "model") != "p/m1" {
		t.Fatalf("unexpected origRes: %+v", origRes)
	}

	close(release)
	if err := mainH.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle: %v", err)
	}

	// Mutate live conversation state drastically: switch model to p/m2 AND pause with user_interrupt!
	if _, err := mainH.Configure(ctx, ConfigureConversationPatch{Model: "p/m2"}); err != nil {
		t.Fatalf("Configure p/m2: %v", err)
	}
	if err := env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		conv := st.GetConversation("main")
		conv["lifecycle"] = string(records.LifecyclePaused)
		conv["pauseReason"] = string(records.PauseReasonUserInterrupt)
		_, err := env.session.Core().CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.ConversationKey("main"), Value: conv},
		}, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("pause main: %v", err)
	}

	// Replay req-replay-snap-1: MUST return original snapshot (queued=true, lifecycle=active, pauseReason="", model=p/m1)!
	replayRes, err := mainH.Submit(ctx, "queued-while-active", SubmitOptions{
		RequestID: "req-replay-snap-1",
	})
	if err != nil {
		t.Fatalf("Replay Submit: %v", err)
	}
	if !replayRes.Replayed || !replayRes.Queued ||
		replayRes.Lifecycle != string(records.LifecycleActive) ||
		replayRes.PauseReason != "" ||
		strField(replayRes.Binding, "model") != "p/m1" ||
		replayRes.CommitSeq != origRes.CommitSeq ||
		replayRes.TurnID != origRes.TurnID {
		t.Fatalf("replay did not return verbatim snapshot:\norig=%+v\nreplay=%+v", origRes, replayRes)
	}
}

func TestWave3C_C_P2_13_PendingBindingFallbackReasonCleanedOnCommitFailure(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{})
	ctx := t.Context()

	if err := env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		conv := st.GetConversation("main")
		mapField(conv, "activeBinding")["model"] = "p/retired-model"
		if _, err := env.session.Core().CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.ConversationKey("main"), Value: conv},
		}, host.CommitOptions{}); err != nil {
			return err
		}
		return st.Journal.Close()
	}); err != nil {
		t.Fatalf("setup retired model & close journal: %v", err)
	}

	mainH, err := env.session.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main): %v", err)
	}
	if _, err := mainH.Submit(ctx, "trigger commit failure"); err == nil {
		t.Fatal("expected Submit to fail on closed journal")
	}

	if err := env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		if reason, exists := st.PendingBindingFallbackReasons["main"]; exists {
			t.Fatalf("PendingBindingFallbackReasons leaked after commit failure: %q", reason)
		}
		return nil
	}); err != nil {
		t.Fatalf("inspect PendingBindingFallbackReasons: %v", err)
	}
}

// ==================== [C-P2-14] Delta behavior replay in projectQueuedBindingForActive & IdleFIFO ====================

func TestWave3C_C_P2_14_QueuedBindingDeltaReplayOverStaleNextBinding(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	env := newTestSessionEnv(t, testSessionOpts{
		handlers: []streamHandler{
			blockingStreamHandler(started, release, "active-done"),
			func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				return textReplyStream("followup-done", 10, 5), nil
			},
		},
	})
	ctx := t.Context()

	mainH, err := env.session.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main): %v", err)
	}
	if _, err := mainH.Submit(ctx, "start"); err != nil {
		t.Fatalf("Submit start: %v", err)
	}
	<-started

	// 1. Queue a steer setting ONLY instructions (its stored nextBinding snapshot has model="p/m1").
	if _, err := mainH.Steer(ctx, SteerOptions{
		RequestID: "steer-inst-1",
		Behaviors: []DirectiveBehavior{BehaviorInstructions(definitions.Set("be concise"))},
	}); err != nil {
		t.Fatalf("Steer instructions: %v", err)
	}

	// 2. Queue an interrupt (reclaimQueuedInputs=false) switching model to p/m2 (which supports effort="high").
	reclaimFalse := false
	if _, err := mainH.Interrupt(ctx, InterruptOptions{
		RequestID:           "int-model-m2",
		ReclaimQueuedInputs: &reclaimFalse,
		Behaviors:           []DirectiveBehavior{BehaviorModel("p/m2")},
	}); err != nil {
		t.Fatalf("Interrupt model p/m2: %v", err)
	}

	// 3. Submit a followUp setting effort="high" (ONLY valid on p/m2, INVALID on p/m1!).
	if _, err := mainH.Submit(ctx, "with-high-effort", SubmitOptions{
		RequestID: "fu-high-effort",
		Behaviors: []DirectiveBehavior{BehaviorEffort(definitions.Set("high"))},
	}); err != nil {
		t.Fatalf("followUp effort=high should succeed via delta replay preserving p/m2, got: %v", err)
	}

	close(release)
	if err := mainH.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle: %v", err)
	}

	// 4. Test projectQueuedBindingForIdleFIFO directly with `reduced.behaviors` & stale `nextBinding`.
	if err := env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		stamp := util.NowISO()
		conv := st.GetConversation("main")
		mapField(conv, "activeBinding")["model"] = "p/m1"
		delete(mapField(conv, "activeBinding"), "effort")
		pd1 := map[string]any{
			"requestId":      "idle-pd-1",
			"conversationId": "main",
			"control":        string(execution.DirectiveFollowUp),
			"status":         string(records.PendingDirectiveQueued),
			"order":          uint64(101),
			"sequence":       uint64(101),
			"behaviors":      []any{map[string]any{"type": "model", "model": "p/m2"}},
			"createdAt":      stamp,
		}
		pd2 := map[string]any{
			"requestId":      "idle-pd-2",
			"conversationId": "main",
			"control":        string(execution.DirectiveFollowUp),
			"status":         string(records.PendingDirectiveQueued),
			"order":          uint64(102),
			"sequence":       uint64(102),
			"reduced": map[string]any{
				"behaviors": []any{map[string]any{"type": "instructions", "instructions": "delta-only"}},
			},
			"nextBinding": map[string]any{"model": "p/m1", "instructions": "delta-only"},
			"createdAt":   stamp,
		}
		if _, err := env.session.Core().CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.ConversationKey("main"), Value: conv},
			{ID: records.PendingDirectiveKey("main", "idle-pd-1"), Value: pd1},
			{ID: records.PendingDirectiveKey("main", "idle-pd-2"), Value: pd2},
		}, host.CommitOptions{}); err != nil {
			return err
		}
		prof, err := env.session.Core().GetProfileLocked(st, "root")
		if err != nil {
			return err
		}
		proj, err := projectQueuedBindingForIdleFIFO(st, st.Surface, "main", mapField(conv, "activeBinding"), prof)
		if err != nil {
			return err
		}
		if strField(proj, "model") != "p/m2" || strField(proj, "instructions") != "delta-only" {
			t.Fatalf("expected idle FIFO delta projection {model:p/m2, instructions:delta-only}, got %v", proj)
		}
		return nil
	}); err != nil {
		t.Fatalf("idle FIFO delta projection test: %v", err)
	}
}

// ==================== [C-P2-15] Reparent maxDepthCeiling & same-parent zero-commit no-op ====================

func TestWave3C_C_P2_15_ReparentMaxDepthCeilingAndSameParentNoOp(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{})
	ctx := t.Context()
	reg := env.session.Conversations()

	if _, err := reg.Create(ctx, CreateConversationOptions{ConversationID: "pA", ParentID: "main", ProfileID: "worker"}); err != nil {
		t.Fatalf("Create pA: %v", err)
	}
	if _, err := reg.Create(ctx, CreateConversationOptions{ConversationID: "child", ParentID: "pA", ProfileID: "worker"}); err != nil {
		t.Fatalf("Create child: %v", err)
	}
	if _, err := reg.Create(ctx, CreateConversationOptions{ConversationID: "pB", ParentID: "main", ProfileID: "worker"}); err != nil {
		t.Fatalf("Create pB: %v", err)
	}

	// 1. Tighten pB's maxDepthCeiling to 2 while keeping remainingDepth=2 so ONLY the ceiling guard triggers!
	if err := env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		pb := st.GetConversation("pB")
		pb["maxDepthCeiling"] = uint64(2)
		_, err := env.session.Core().CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.ConversationKey("pB"), Value: pb},
		}, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("tighten pB maxDepthCeiling: %v", err)
	}

	_, err := reg.Reparent(ctx, "pA", "pB")
	assertServiceErr(t, err, "max-depth-exceeded", 409)

	// 2. Reparent leaf `child` (maxRelDepth=0) under `pB` (depth=1, rem=2, maxDepthCeiling=2):
	//    depth 1 + 1 = 2 <= ceiling 2 -> SUCCEEDS, and child's maxDepthCeiling tightens to 2!
	repChild, err := reg.Reparent(ctx, "child", "pB")
	if err != nil {
		t.Fatalf("Reparent(child, pB): %v", err)
	}
	if ceil, ok := u64Field(repChild, "maxDepthCeiling"); !ok || ceil != 2 {
		t.Fatalf("expected child maxDepthCeiling=2 after reparent under ceiling=2 parent, got %v", repChild["maxDepthCeiling"])
	}

	// 3. Same-parent no-op: exhaust pB.remainingDepth = 0, then Reparent(child, pB) MUST succeed with ZERO commits!
	var seqBefore uint64
	if err := env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		pb := st.GetConversation("pB")
		pb["remainingDepth"] = uint64(0)
		batch, err := env.session.Core().CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.ConversationKey("pB"), Value: pb},
		}, host.CommitOptions{})
		if err != nil {
			return err
		}
		seqBefore = batch.Seq
		return nil
	}); err != nil {
		t.Fatalf("zero pB remainingDepth: %v", err)
	}

	sameOut, err := reg.Reparent(ctx, "child", "pB")
	if err != nil {
		t.Fatalf("same-parent Reparent(child, pB) with remainingDepth=0 must succeed as no-op, got: %v", err)
	}
	if strField(sameOut, "parentId") != "pB" {
		t.Fatalf("unexpected same-parent output: %v", sameOut)
	}
	_ = env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		if st.Journal.Seq() != seqBefore {
			t.Fatalf("expected zero commits on same-parent no-op (seq=%d), got %d", seqBefore, st.Journal.Seq())
		}
		return nil
	})
}

// ==================== [C-P2-16] Session.UpdateLimits atomicity on commit failure ====================

func TestWave3C_C_P2_16_UpdateLimitsNoMutationOnCommitFailure(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{})
	ctx := t.Context()

	if _, err := env.session.UpdateLimits(ctx, map[string]any{"maxTurnSteps": 10}); err != nil {
		t.Fatalf("UpdateLimits initial: %v", err)
	}

	if err := env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		return st.Journal.Close()
	}); err != nil {
		t.Fatalf("close journal: %v", err)
	}

	if _, err := env.session.UpdateLimits(ctx, map[string]any{"maxTurnSteps": 99, "maxSessionTokens": 777}); err == nil {
		t.Fatal("expected UpdateLimits to fail on closed journal")
	}

	if err := env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		if st.LimitOverrides["maxTurnSteps"] == nil || *st.LimitOverrides["maxTurnSteps"] != 10 {
			t.Fatalf("expected maxTurnSteps unchanged at 10 after failed commit, got %v", st.LimitOverrides["maxTurnSteps"])
		}
		if _, exists := st.LimitOverrides["maxSessionTokens"]; exists {
			t.Fatalf("expected maxSessionTokens absent after failed commit, got %v", st.LimitOverrides["maxSessionTokens"])
		}
		return nil
	}); err != nil {
		t.Fatalf("verify LimitOverrides: %v", err)
	}
}

// ==================== [C-P2-17] ConversationRegistry.Create rejects initialTasks when TaskBoard disabled ====================

func TestWave3C_C_P2_17_RegistryCreateRejectsInitialTasksWhenTaskBoardDisabled(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{})
	ctx := t.Context()

	_, err := env.session.Conversations().Create(ctx, CreateConversationOptions{
		ConversationID: "w_notb",
		ParentID:       "main",
		ProfileID:      "worker",
		InitialTasks: []map[string]any{
			{"id": "t1", "title": "Should fail", "status": "pending"},
		},
	})
	se := assertServiceErr(t, err, "invalid-input", 400)
	if se.Details["field"] != "initialTasks" || se.Details["reason"] != "task-board-disabled" {
		t.Fatalf("expected {field:initialTasks, reason:task-board-disabled}, got %v", se.Details)
	}

	if err := env.session.Core().WithState(ctx, func(st *host.SessionState) error {
		if st.GetConversation("w_notb") != nil {
			t.Fatal("expected w_notb NOT persisted after task-board-disabled rejection")
		}
		return nil
	}); err != nil {
		t.Fatalf("verify no persistence: %v", err)
	}

	h, err := env.session.Conversations().Create(ctx, CreateConversationOptions{
		ConversationID: "r_withtb",
		ParentID:       "main",
		ProfileID:      "root",
		InitialTasks: []map[string]any{
			{"id": "t1", "title": "Allowed task", "status": "pending"},
		},
	})
	if err != nil {
		t.Fatalf("Create with TaskBoard enabled: %v", err)
	}
	board, err := h.TaskBoard()
	if err != nil || board == nil || len(board.Items) != 1 || board.Items[0].ID != "t1" {
		t.Fatalf("expected initial task board persisted, got board=%+v err=%v", board, err)
	}
}
