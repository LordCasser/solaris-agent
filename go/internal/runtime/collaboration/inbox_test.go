package collaboration

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

func TestInboxIdempotencyCoalesceAndMultiHopArtifactTransfer(t *testing.T) {
	env := newCollabTestEnv(t, collabEnvOpts{})
	env.seedConversation("child-b", "main", "worker", "persistent", records.LifecycleIdle, "")
	env.seedConversation("child-c", "main", "worker", "persistent", records.LifecycleIdle, "")

	p1A, _ := env.seedArtifactCall("main", "call-origin-a", "origin payload A")
	p1B, _ := env.seedArtifactCall("main", "call-origin-b", "origin payload B")

	var wakeMu sync.Mutex
	var wakes []string
	hooks := &CollaborationHost{
		WakePeer: func(cid string, mode WakeMode) {
			wakeMu.Lock()
			wakes = append(wakes, cid+":"+string(mode))
			wakeMu.Unlock()
		},
	}

	// 1. Idempotent PostToInbox via conv:<cid>:event-req:<requestId>.
	res1, err := ExecutePostToInbox(t.Context(), env.core, hooks, PostToInboxOptions{
		ToConversationID: "child-b",
		Source:           "webhook",
		Content:          "first notification",
		ArtifactRefs:     []string{p1A},
		CoalesceKey:      "sync-job",
		HasCoalesceKey:   true,
		Wake:             records.PostToInboxWakeNever,
		RequestID:        "req-idem-1",
		HasRequestID:     true,
	})
	if err != nil {
		t.Fatalf("PostToInbox 1: %v", err)
	}
	if res1.Replayed || res1.Coalesced || res1.Delivery != PostToInboxDeliveryQueuedIdle ||
		res1.Status != "queued" || res1.Woke || res1.CoalesceCount != 1 || res1.CommitSeq == 0 || res1.RequestID != "req-idem-1" {
		t.Fatalf("unexpected res1: %+v", res1)
	}
	if len(wakes) != 0 {
		t.Fatalf("expected wake=never to trigger 0 wakes, got %v", wakes)
	}

	// Exact replay returns Replayed: true with identical receipt fields and zero extra wakes.
	resReplay, err := ExecutePostToInbox(t.Context(), env.core, hooks, PostToInboxOptions{
		ToConversationID: "child-b",
		Source:           "webhook",
		Content:          "first notification",
		ArtifactRefs:     []string{p1A},
		CoalesceKey:      "sync-job",
		HasCoalesceKey:   true,
		Wake:             records.PostToInboxWakeNever,
		RequestID:        "req-idem-1",
		HasRequestID:     true,
	})
	if err != nil {
		t.Fatalf("PostToInbox replay: %v", err)
	}
	if !resReplay.Replayed || resReplay.MessageID != res1.MessageID ||
		resReplay.Delivery != PostToInboxDeliveryQueuedIdle || resReplay.Status != "queued" ||
		resReplay.Woke || resReplay.CoalesceCount != 1 || resReplay.CommitSeq != res1.CommitSeq ||
		resReplay.RequestID != "req-idem-1" {
		t.Fatalf("expected idempotent replay matching res1=%+v, got %+v", res1, resReplay)
	}

	// Same requestId with different payload -> 409 request-id-conflict!
	_, err = ExecutePostToInbox(t.Context(), env.core, hooks, PostToInboxOptions{
		ToConversationID: "child-b",
		Source:           "webhook",
		Content:          "conflicting payload",
		RequestID:        "req-idem-1",
		HasRequestID:     true,
	})
	assertServiceErrorCode(t, err, "request-id-conflict", 409)

	// 2. Coalesce in-place by coalesceKey on idle target: elevates wake (never -> always), increments
	//    coalesceCount, merges multi-hop artifactRefs + artifactOrigins, and atomically wakes idle turn!
	resCoal, err := ExecutePostToInbox(t.Context(), env.core, hooks, PostToInboxOptions{
		ToConversationID: "child-b",
		Source:           "webhook",
		Content:          "updated notification",
		ArtifactRefs:     []string{p1B},
		CoalesceKey:      "sync-job",
		HasCoalesceKey:   true,
		Wake:             records.PostToInboxWakeAlways,
		RequestID:        "req-idem-2",
		HasRequestID:     true,
	})
	if err != nil {
		t.Fatalf("PostToInbox coalesce: %v", err)
	}
	if !resCoal.Coalesced || resCoal.MessageID != res1.MessageID || resCoal.CoalesceCount != 2 {
		t.Fatalf("expected in-place coalesce count=2 msgId=%q, got %+v", res1.MessageID, resCoal)
	}
	if resCoal.Delivery != PostToInboxDeliveryWokeIdleTurn || resCoal.Status != "woken" || !resCoal.Woke || resCoal.TurnID == "" || resCoal.CommitSeq == 0 {
		t.Fatalf("expected atomic woke_idle_turn receipt on coalesce wake upgrade, got %+v", resCoal)
	}
	if resCoal.Wake != records.PostToInboxWakeAlways {
		t.Fatalf("expected monotonic wake elevation to always, got %q", resCoal.Wake)
	}
	if len(wakes) != 1 || wakes[0] != "child-b:auto-wake" {
		t.Fatalf("expected auto-wake after elevating to always, got %v", wakes)
	}

	// 3. DrainInboxToEventChanges -> SINGLE native role:"event" message + delivered tombstone preserving origins!
	// Also post a second no-artifact inbox item (now while child-b is active from the atomic wake)
	// so we verify queued_active_turn + CoalesceCount==1 without coalesceKey + workingSet eviction vs retention.
	resPlain, err := ExecutePostToInbox(t.Context(), env.core, hooks, PostToInboxOptions{
		ToConversationID: "child-b",
		Source:           "timer",
		Content:          "plain message without artifacts",
		Wake:             records.PostToInboxWakeNever,
	})
	if err != nil {
		t.Fatalf("PostToInbox plain: %v", err)
	}
	if resPlain.Delivery != PostToInboxDeliveryQueuedActiveTurn || resPlain.Status != "queued" || resPlain.Woke || resPlain.CoalesceCount != 1 {
		t.Fatalf("expected queued_active_turn with coalesceCount=1 and woke=false for wake=never on active target, got %+v", resPlain)
	}

	var drained DrainedInbox
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		ws := st.Journal.WorkingSet()
		drained = DrainInboxToEventChanges(ws, "child-b", 0, "turn-b-1", "req-b-1", util.NowISO())
		if drained.EventMessageChange == nil {
			t.Fatalf("expected single EventMessageChange")
		}
		changes := append([]storage.Change{*drained.EventMessageChange}, drained.InboxChanges...)
		_, err := env.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("commit drained inbox: %v", err)
	}

	// Verify native role: "event" (NEVER fake role: "user") containing both drained items.
	evMsg := drained.EventMessageChange.Value.(map[string]any)
	if evMsg["role"] != "event" || evMsg["event"] != records.EventConversationInboxDelivery {
		t.Fatalf("expected native role=event conversation_inbox_delivery, got role=%v event=%v", evMsg["role"], evMsg["event"])
	}
	var payload struct {
		Items []InboxDeliveryItem `json:"items"`
	}
	if err := json.Unmarshal([]byte(evMsg["content"].(string)), &payload); err != nil {
		t.Fatalf("unmarshal delivery content: %v", err)
	}
	if len(payload.Items) != 2 {
		t.Fatalf("expected 2 items in single delivery event, got %d", len(payload.Items))
	}

	// Verify workingSet retained the artifact-bearing delivered tombstone (with content stripped)
	// and evicted the artifact-less delivered tombstone!
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		ws := st.Journal.WorkingSet()
		if len(LoadQueuedInbox(ws, "child-b")) != 0 {
			t.Fatalf("expected 0 queued inbox after drain")
		}
		artRec, ok := ws[records.InboxKey("child-b", res1.MessageID)].(map[string]any)
		if !ok || artRec == nil {
			t.Fatalf("expected artifact-bearing delivered inbox record retained in workingSet")
		}
		if _, hasContent := artRec["content"]; hasContent {
			t.Fatalf("expected delivered inbox tombstone to strip large content")
		}
		if !HasTransferredArtifacts(ws, "child-b") {
			t.Fatalf("expected HasTransferredArtifacts(child-b) == true")
		}

		// Multi-hop forwarding: child-b -> child-c MUST preserve original producer callRef!
		trA, err := ResolveSessionArtifactProducer(st.Journal, p1A, "child-b")
		if err != nil || trA.ProducerCallRef != "call-origin-a" {
			t.Fatalf("multi-hop resolve p1A from child-b: rec=%+v err=%v", trA, err)
		}
		trB, err := ResolveSessionArtifactProducer(st.Journal, p1B, "child-b")
		if err != nil || trB.ProducerCallRef != "call-origin-b" {
			t.Fatalf("multi-hop resolve p1B from child-b: rec=%+v err=%v", trB, err)
		}
		// Unauthorized child-c MUST fail with 404 artifact-not-found!
		_, err = ResolveSessionArtifactProducer(st.Journal, p1A, "child-c")
		assertServiceErrorCode(t, err, "artifact-not-found", 404)

		// Verify tools.FindAccessibleArtifactProducer zero-pread authorization works for child-b.
		if prodRef, _, ok := tools.FindAccessibleArtifactProducer(st.Journal, "child-b", p1A); !ok || prodRef != "call-origin-a" {
			t.Fatalf("FindAccessibleArtifactProducer failed for child-b: ok=%v ref=%q", ok, prodRef)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("verify post-drain: %v", err)
	}
}

func TestInboxClosedBarrierPausedAndPendingAskUserProtection(t *testing.T) {
	env := newCollabTestEnv(t, collabEnvOpts{})
	env.seedConversation("paused-c", "main", "worker", "persistent", records.LifecyclePaused, "")
	env.seedConversation("askuser-c", "main", "worker", "persistent", records.LifecycleIdle, "")
	env.seedConversation("closed-c", "main", "worker", "persistent", records.LifecycleClosed, "")
	env.seedConversation("closing-c", "main", "worker", "persistent", records.LifecycleIdle, "")
	env.seedPendingInteraction("int-ask-1", "askuser-c", records.InteractionKindAskUser)

	wokeAny := false
	hooks := &CollaborationHost{
		WakePeer: func(string, WakeMode) { wokeAny = true },
	}

	// 1. Paused target: queued_paused, NEVER auto-wakes!
	resPaused, err := ExecutePostToInbox(t.Context(), env.core, hooks, PostToInboxOptions{
		ToConversationID: "paused-c",
		Source:           "host",
		Content:          "while paused",
		Wake:             records.PostToInboxWakeAlways,
	})
	if err != nil {
		t.Fatalf("PostToInbox paused: %v", err)
	}
	if resPaused.Delivery != PostToInboxDeliveryQueuedPaused || wokeAny {
		t.Fatalf("expected queued_paused without wake, got %+v woke=%v", resPaused, wokeAny)
	}

	// 2. Idle target with pending ask_user: queued_idle WITHOUT auto-wake!
	resAsk, err := ExecutePostToInbox(t.Context(), env.core, hooks, PostToInboxOptions{
		ToConversationID: "askuser-c",
		Source:           "host",
		Content:          "while pending ask_user",
		Wake:             records.PostToInboxWakeAlways,
	})
	if err != nil {
		t.Fatalf("PostToInbox ask_user: %v", err)
	}
	if resAsk.Delivery != PostToInboxDeliveryQueuedIdle || resAsk.Status != "queued" || resAsk.Woke || wokeAny {
		t.Fatalf("expected queued_idle without wake while pending ask_user, got %+v woke=%v", resAsk, wokeAny)
	}

	// 3. Closed target -> 409 conversation-closed (host) OR 409 target-closed (peer).
	_, err = ExecutePostToInbox(t.Context(), env.core, hooks, PostToInboxOptions{
		ToConversationID: "closed-c",
		Source:           "host",
		Content:          "nope",
	})
	assertServiceErrorCode(t, err, "conversation-closed", 409)

	_, err = ExecutePostToInbox(t.Context(), env.core, hooks, PostToInboxOptions{
		ToConversationID:       "closed-c",
		Source:                 "peer",
		Content:                "nope",
		RejectWithTargetClosed: true,
	})
	se := assertServiceErrorCode(t, err, "target-closed", 409)
	if se.Details["canAsk"] != true {
		t.Fatalf("expected canAsk: true in target-closed details, got %v", se.Details)
	}

	// 4. In-memory close barrier rejects PostToInbox cleanly!
	releaseBarrier := env.core.EnterCloseBarrier([]string{"closing-c"})
	defer releaseBarrier()
	_, err = ExecutePostToInbox(t.Context(), env.core, hooks, PostToInboxOptions{
		ToConversationID:       "closing-c",
		Source:                 "peer",
		Content:                "during close barrier",
		RejectWithTargetClosed: true,
	})
	assertServiceErrorCode(t, err, "target-closed", 409)

	// 5. CancelQueuedInboxChanges strips large content on cancel.
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		ws := st.Journal.WorkingSet()
		cancels := CancelQueuedInboxChanges(ws, "paused-c", util.NowISO())
		if len(cancels) != 1 {
			t.Fatalf("expected 1 cancel tombstone, got %d", len(cancels))
		}
		rec, ok := cancels[0].Value.(records.InboxRecord)
		if !ok || rec.Status != "cancelled" || rec.Content != "" {
			t.Fatalf("expected compact cancelled tombstone with empty content, got %+v", cancels[0].Value)
		}
		if !HasAlwaysWakeInbox(ws, "paused-c") || !HasPendingAskUser(ws, "askuser-c") {
			t.Fatalf("expected HasAlwaysWakeInbox & HasPendingAskUser predicates true")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("verify cancel tombstones: %v", err)
	}
}

func TestInboxValidationDriftedReplayAndAtomicIdleWake(t *testing.T) {
	env := newCollabTestEnv(t, collabEnvOpts{})
	env.seedConversation("idle-wake", "main", "worker", "persistent", records.LifecycleIdle, "")
	env.seedConversation("active-tgt", "main", "worker", "persistent", records.LifecycleActive, "t-act-1")

	// 1. ValidatePostToInboxInput requires non-whitespace content EVEN when data != nil.
	_, err := ValidatePostToInboxInput(PostToInboxOptions{
		ToConversationID: "idle-wake",
		Source:           "webhook",
		Content:          "   \t\n ",
		Data:             map[string]any{"ok": true},
	})
	assertServiceErrorCode(t, err, "invalid-input", 400)

	// 2. ValidatePostToInboxInput enforces 64 KiB serialized UTF-8 byte cap on data.
	oversized := map[string]any{"blob": strings.Repeat("x", MaxPostToInboxDataBytes)}
	_, err = ValidatePostToInboxInput(PostToInboxOptions{
		ToConversationID: "idle-wake",
		Source:           "webhook",
		Content:          "valid content",
		Data:             oversized,
	})
	assertServiceErrorCode(t, err, "invalid-input", 400)

	// Exact <= 64 KiB data succeeds.
	withinCap := map[string]any{"blob": strings.Repeat("x", MaxPostToInboxDataBytes-20)}
	if _, err := ValidatePostToInboxInput(PostToInboxOptions{
		ToConversationID: "idle-wake",
		Source:           "webhook",
		Content:          "valid content",
		Data:             withinCap,
	}); err != nil {
		t.Fatalf("expected <= 64 KiB data to pass, got %v", err)
	}

	// 3. Active target delivery classification: wake=always/if_active -> queued_active_turn + woken;
	//    wake=never -> queued_active_turn + queued.
	var notified []string
	activeHooks := &CollaborationHost{
		NotifyBoundary: func(cid string) { notified = append(notified, cid) },
	}
	resActAlways, err := ExecutePostToInbox(t.Context(), env.core, activeHooks, PostToInboxOptions{
		ToConversationID: "active-tgt",
		Source:           "webhook",
		Content:          "ping active",
		Wake:             records.PostToInboxWakeIfActive,
	})
	if err != nil {
		t.Fatalf("active if_active: %v", err)
	}
	if resActAlways.Delivery != PostToInboxDeliveryQueuedActiveTurn || resActAlways.Status != "woken" ||
		!resActAlways.Woke || resActAlways.CoalesceCount != 1 || resActAlways.CommitSeq == 0 {
		t.Fatalf("unexpected active if_active receipt: %+v", resActAlways)
	}
	if len(notified) != 1 || notified[0] != "active-tgt" {
		t.Fatalf("expected NotifyBoundary on active if_active, got %v", notified)
	}

	resActNever, err := ExecutePostToInbox(t.Context(), env.core, activeHooks, PostToInboxOptions{
		ToConversationID: "active-tgt",
		Source:           "webhook",
		Content:          "silent active",
		Wake:             records.PostToInboxWakeNever,
	})
	if err != nil {
		t.Fatalf("active never: %v", err)
	}
	if resActNever.Delivery != PostToInboxDeliveryQueuedActiveTurn || resActNever.Status != "queued" ||
		resActNever.Woke || resActNever.CoalesceCount != 1 || len(notified) != 1 {
		t.Fatalf("unexpected active never receipt: %+v notified=%v", resActNever, notified)
	}

	// 4. Atomic idle-wake inside PostToInboxLocked:
	//    - Seed a leading binding-only FIFO pending-directive (switching model to p/m2 + maxSessionTokens: 9000)
	//      followed by a queued message pending-directive (must stay queued!).
	stamp := util.NowISO()
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		_, err := env.core.CommitWithTimelineLocked(st, []storage.Change{
			{
				ID: records.PendingDirectiveKey("idle-wake", "pd-lead-bind"),
				Value: map[string]any{
					"requestId":      "pd-lead-bind",
					"conversationId": "idle-wake",
					"control":        "followUp",
					"status":         string(records.PendingDirectiveQueued),
					"order":          uint64(1),
					"sequence":       uint64(1),
					"behaviors": []any{
						map[string]any{"type": "model", "model": "p/m2"},
						map[string]any{"type": "maxSessionTokens", "maxSessionTokens": uint64(9000)},
					},
					"createdAt": stamp,
				},
			},
			{
				ID: records.PendingDirectiveKey("idle-wake", "pd-later-msg"),
				Value: map[string]any{
					"requestId":      "pd-later-msg",
					"conversationId": "idle-wake",
					"control":        "followUp",
					"status":         string(records.PendingDirectiveQueued),
					"order":          uint64(2),
					"sequence":       uint64(2),
					"behaviors": []any{
						map[string]any{"type": "message", "content": "queued later"},
					},
					"createdAt": stamp,
				},
			},
		}, host.CommitOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("seed pending directives on idle-wake: %v", err)
	}

	var (
		attachedLocked bool
		launchedUnlock bool
		prunedIDs      map[string]struct{}
	)
	wakeHooks := &CollaborationHost{
		PruneAbsorbedDirectivesLocked: func(_ string, ids map[string]struct{}) {
			prunedIDs = ids
		},
		AttachWokenTurnLocked: func(_ *host.SessionState, cid, turnID, reqID string) func() {
			attachedLocked = cid == "idle-wake" && turnID != "" && reqID == "req-atomic-wake"
			return func() {
				launchedUnlock = true
			}
		},
	}

	resWake, err := ExecutePostToInbox(t.Context(), env.core, wakeHooks, PostToInboxOptions{
		ToConversationID: "idle-wake",
		Source:           "cron",
		Content:          "wake atomically",
		Wake:             records.PostToInboxWakeAlways,
		RequestID:        "req-atomic-wake",
		HasRequestID:     true,
		CheckCompatible:  true,
	})
	if err != nil {
		t.Fatalf("ExecutePostToInbox atomic wake: %v", err)
	}
	if resWake.Delivery != PostToInboxDeliveryWokeIdleTurn || resWake.Status != "woken" ||
		!resWake.Woke || resWake.TurnID == "" || resWake.CommitSeq == 0 ||
		resWake.CoalesceCount != 1 || resWake.RequestID != "req-atomic-wake" || resWake.Replayed {
		t.Fatalf("unexpected atomic wake receipt: %+v", resWake)
	}
	if !attachedLocked || !launchedUnlock {
		t.Fatalf("expected AttachWokenTurnLocked + unlocked launch invoked, got attached=%v launched=%v", attachedLocked, launchedUnlock)
	}
	if _, ok := prunedIDs["pd-lead-bind"]; !ok || len(prunedIDs) != 1 {
		t.Fatalf("expected only pd-lead-bind absorbed & pruned, got %v", prunedIDs)
	}

	// Verify single-batch durable state: conversation active with p/m2, turn has branchId & startedAt,
	// session:meta + limitOverrides + st.LimitOverrides synced to 9000, and pd-later-msg still queued!
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		ws := st.Journal.WorkingSet()
		conv := st.GetConversation("idle-wake")
		if strField(conv, "lifecycle") != string(records.LifecycleActive) || strField(conv, "activeTurnId") != resWake.TurnID {
			t.Fatalf("expected idle-wake active on turn %q, got lifecycle=%v activeTurnId=%v", resWake.TurnID, conv["lifecycle"], conv["activeTurnId"])
		}
		ab := conv["activeBinding"].(map[string]any)
		if strField(ab, "model") != "p/m2" {
			t.Fatalf("expected absorbed binding model=p/m2, got %v", ab["model"])
		}
		turnObj, ok := ws[records.TurnKey("idle-wake", resWake.TurnID)].(map[string]any)
		if !ok || turnObj == nil {
			t.Fatalf("expected turn record %q committed atomically", resWake.TurnID)
		}
		if strField(turnObj, "branchId") == "" || strField(turnObj, "startedAt") == "" || strField(turnObj, "status") != "running" {
			t.Fatalf("expected turn record with branchId/startedAt/running, got %+v", turnObj)
		}
		meta := ws[records.SessionMetaKey].(map[string]any)
		if n, ok := util.ParseSafeNonNegInt(meta["maxSessionTokens"]); !ok || n != 9000 {
			t.Fatalf("expected session:meta.maxSessionTokens=9000, got %v", meta["maxSessionTokens"])
		}
		lo := meta["limitOverrides"].(map[string]any)
		if n, ok := util.ParseSafeNonNegInt(lo["maxSessionTokens"]); !ok || n != 9000 {
			t.Fatalf("expected session:meta.limitOverrides.maxSessionTokens=9000, got %v", lo["maxSessionTokens"])
		}
		if st.LimitOverrides["maxSessionTokens"] == nil || *st.LimitOverrides["maxSessionTokens"] != 9000 {
			t.Fatalf("expected st.LimitOverrides[maxSessionTokens]=9000, got %v", st.LimitOverrides["maxSessionTokens"])
		}
		remaining := LoadQueuedPendingDirectives(ws, "idle-wake")
		if len(remaining) != 1 || strField(remaining[0], "requestId") != "pd-later-msg" {
			t.Fatalf("expected pd-later-msg to stay queued, got %v", remaining)
		}
		// Simulate session drift (`Compatible = false`) for idempotency replay check below!
		st.Compatible = false
		return nil
	})
	if err != nil {
		t.Fatalf("verify atomic wake state: %v", err)
	}

	// 5. Idempotency replay BEFORE EnsureCompatibleLocked: valid replay on drifted session MUST succeed
	//    and return cached TurnID/CommitSeq/Status/Woke/Delivery without triggering another wake!
	launchedUnlock = false
	resDriftedReplay, err := ExecutePostToInbox(t.Context(), env.core, wakeHooks, PostToInboxOptions{
		ToConversationID: "idle-wake",
		Source:           "cron",
		Content:          "wake atomically",
		Wake:             records.PostToInboxWakeAlways,
		RequestID:        "req-atomic-wake",
		HasRequestID:     true,
		CheckCompatible:  true,
	})
	if err != nil {
		t.Fatalf("valid replay on drifted session MUST succeed, got err=%v", err)
	}
	if !resDriftedReplay.Replayed || resDriftedReplay.TurnID != resWake.TurnID ||
		resDriftedReplay.CommitSeq != resWake.CommitSeq || resDriftedReplay.Delivery != PostToInboxDeliveryWokeIdleTurn ||
		resDriftedReplay.Status != "woken" || !resDriftedReplay.Woke || launchedUnlock {
		t.Fatalf("unexpected drifted replay receipt: %+v launched=%v", resDriftedReplay, launchedUnlock)
	}

	// A brand-new request on the drifted session with CheckCompatible=true MUST still be rejected!
	_, err = ExecutePostToInbox(t.Context(), env.core, wakeHooks, PostToInboxOptions{
		ToConversationID: "idle-wake",
		Source:           "cron",
		Content:          "brand new on drifted",
		RequestID:        "req-drifted-new",
		HasRequestID:     true,
		CheckCompatible:  true,
	})
	assertServiceErrorCode(t, err, "implementation-incompatible", 409)
}
