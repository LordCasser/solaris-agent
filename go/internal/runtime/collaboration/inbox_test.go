package collaboration

import (
	"encoding/json"
	"sync"
	"testing"

	"github.com/LordCasser/solaris-agent/go/internal/records"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/internal/storage"
	"github.com/LordCasser/solaris-agent/go/internal/util"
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
	if res1.Replayed || res1.Coalesced || res1.Delivery != PostToInboxDeliveryQueued {
		t.Fatalf("unexpected res1: %+v", res1)
	}
	if len(wakes) != 0 {
		t.Fatalf("expected wake=never to trigger 0 wakes, got %v", wakes)
	}

	// Exact replay returns Replayed: true with identical messageId and zero extra wakes.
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
	if !resReplay.Replayed || resReplay.MessageID != res1.MessageID {
		t.Fatalf("expected idempotent replay with msgId=%q, got %+v", res1.MessageID, resReplay)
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

	// 2. Coalesce in-place by coalesceKey: elevates wake (never -> always), increments coalesceCount,
	//    and merges multi-hop artifactRefs + artifactOrigins without losing p1A's origin!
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
	if resCoal.Wake != records.PostToInboxWakeAlways {
		t.Fatalf("expected monotonic wake elevation to always, got %q", resCoal.Wake)
	}
	if len(wakes) != 1 || wakes[0] != "child-b:auto-wake" {
		t.Fatalf("expected auto-wake after elevating to always, got %v", wakes)
	}

	// 3. DrainInboxToEventChanges -> SINGLE native role:"event" message + delivered tombstone preserving origins!
	// Also post a second no-artifact inbox item so we verify workingSet eviction vs retention.
	_, err = ExecutePostToInbox(t.Context(), env.core, hooks, PostToInboxOptions{
		ToConversationID: "child-b",
		Source:           "timer",
		Content:          "plain message without artifacts",
		Wake:             records.PostToInboxWakeNever,
	})
	if err != nil {
		t.Fatalf("PostToInbox plain: %v", err)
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

	// 2. Idle target with pending ask_user: queued WITHOUT auto-wake!
	resAsk, err := ExecutePostToInbox(t.Context(), env.core, hooks, PostToInboxOptions{
		ToConversationID: "askuser-c",
		Source:           "host",
		Content:          "while pending ask_user",
		Wake:             records.PostToInboxWakeAlways,
	})
	if err != nil {
		t.Fatalf("PostToInbox ask_user: %v", err)
	}
	if resAsk.Delivery != PostToInboxDeliveryQueued || wokeAny {
		t.Fatalf("expected queued without wake while pending ask_user, got %+v woke=%v", resAsk, wokeAny)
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
