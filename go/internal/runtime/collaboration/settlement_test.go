package collaboration

import (
	"testing"

	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

func TestSettlementAllFivePointsAndSelectiveWuntracedPause(t *testing.T) {
	env := newCollabTestEnv(t, collabEnvOpts{})
	env.setMainActive("t-main")
	env.seedConversation("c-term", "main", "worker", "persistent", records.LifecycleActive, "t-term")
	env.seedConversation("c-pause", "main", "worker", "persistent", records.LifecycleActive, "t-pause")
	env.seedConversation("c-close", "main", "worker", "persistent", records.LifecycleActive, "t-close")
	env.seedConversation("c-reclaim", "main", "worker", "persistent", records.LifecycleActive, "t-rec")

	stamp := util.NowISO()
	tTerm, tPause, tClose := "t-term", "t-pause", "t-close"

	err := env.core.WithState(t.Context(), func(st *host.SessionState) error {
		_, err := env.core.CommitWithTimelineLocked(st, []storage.Change{
			// Point 1 target: running delegation on c-term
			{
				ID: records.DelegationKey("d-term"),
				Value: records.DelegationRecord{
					DelegationRef:           "d-term",
					Kind:                    records.DelegationKindDelegate,
					DelegatorConversationID: "main",
					DelegatorTurnID:         "t-main",
					TargetConversationID:    "c-term",
					TargetTurnID:            &tTerm,
					Status:                  records.DelegationStatusRunning,
					CreatedAt:               stamp,
				},
			},
			// Point 2 target (POSIX WUNTRACED): 1 running + 1 queued delegation + 1 normal host followUp on c-pause
			{
				ID: records.DelegationKey("d-pause-run"),
				Value: records.DelegationRecord{
					DelegationRef:           "d-pause-run",
					Kind:                    records.DelegationKindDelegate,
					DelegatorConversationID: "main",
					DelegatorTurnID:         "t-main",
					TargetConversationID:    "c-pause",
					TargetTurnID:            &tPause,
					Status:                  records.DelegationStatusRunning,
					CreatedAt:               stamp,
				},
			},
			{
				ID: records.DelegationKey("d-pause-q"),
				Value: records.DelegationRecord{
					DelegationRef:           "d-pause-q",
					Kind:                    records.DelegationKindDelegate,
					DelegatorConversationID: "main",
					DelegatorTurnID:         "t-main",
					TargetConversationID:    "c-pause",
					Status:                  records.DelegationStatusQueued,
					CreatedAt:               stamp,
				},
			},
			{
				ID: records.PendingDirectiveKey("c-pause", "pd-del"),
				Value: records.PendingDirectiveRecord{
					RequestID:      "pd-del",
					ConversationID: "c-pause",
					Control:        "followUp",
					DelegationRef:  "d-pause-q",
					Delegation: &records.PendingDelegationPayload{
						DelegationRef:      "d-pause-q",
						FromConversationID: "main",
						FromTurnID:         "t-main",
						Prompt:             "queued work",
					},
					Status:    records.PendingDirectiveQueued,
					Order:     1,
					Sequence:  1,
					CreatedAt: stamp,
				},
			},
			{
				ID: records.PendingDirectiveKey("c-pause", "pd-host"),
				Value: records.PendingDirectiveRecord{
					RequestID:      "pd-host",
					ConversationID: "c-pause",
					Control:        "followUp",
					Reduced:        map[string]any{"hasMessage": true, "message": "host followUp must survive pause!"},
					Status:         records.PendingDirectiveQueued,
					Order:          2,
					Sequence:       2,
					CreatedAt:      stamp,
				},
			},
			// Point 3 target (OTP DOWN): 1 already-settled + 1 open delegation on c-close
			{
				ID: records.DelegationKey("d-close-real"),
				Value: records.DelegationRecord{
					DelegationRef:           "d-close-real",
					Kind:                    records.DelegationKindDelegate,
					DelegatorConversationID: "main",
					DelegatorTurnID:         "t-main",
					TargetConversationID:    "c-close",
					TargetTurnID:            &tClose,
					Status:                  records.DelegationStatusRunning,
					CreatedAt:               stamp,
				},
			},
			{
				ID: records.DelegationKey("d-close-down"),
				Value: records.DelegationRecord{
					DelegationRef:           "d-close-down",
					Kind:                    records.DelegationKindDelegate,
					DelegatorConversationID: "main",
					DelegatorTurnID:         "t-main",
					TargetConversationID:    "c-close",
					Status:                  records.DelegationStatusQueued,
					CreatedAt:               stamp,
				},
			},
			// Point 4 target: queued delegation on c-reclaim
			{
				ID: records.DelegationKey("d-reclaim"),
				Value: records.DelegationRecord{
					DelegationRef:           "d-reclaim",
					Kind:                    records.DelegationKindDelegate,
					DelegatorConversationID: "main",
					DelegatorTurnID:         "t-main",
					TargetConversationID:    "c-reclaim",
					Status:                  records.DelegationStatusQueued,
					CreatedAt:               stamp,
				},
			},
			{
				ID: records.PendingDirectiveKey("c-reclaim", "pd-rec"),
				Value: records.PendingDirectiveRecord{
					RequestID:      "pd-rec",
					ConversationID: "c-reclaim",
					Control:        "followUp",
					DelegationRef:  "d-reclaim",
					Delegation: &records.PendingDelegationPayload{
						DelegationRef:      "d-reclaim",
						FromConversationID: "main",
						FromTurnID:         "t-main",
					},
					Status:    records.PendingDirectiveQueued,
					Order:     3,
					Sequence:  3,
					CreatedAt: stamp,
				},
			},
		}, host.CommitOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("seed delegations: %v", err)
	}

	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		ws := st.Journal.WorkingSet()

		// Point 1: SettleTargetRunningDelegationChanges
		out1 := records.BuildCompletedDelegationOutcome("reply", "task finished", nil)
		b1 := SettleTargetRunningDelegationChanges(ws, "c-term", "t-term", records.DelegationStatusCompleted, out1, stamp)
		if len(b1.SettledCallRefs) != 1 || b1.SettledCallRefs[0] != "d-term" {
			t.Fatalf("Point 1 mismatch: %+v", b1)
		}

		// Point 2: POSIX WUNTRACED selectively reclaims ONLY pd-del, preserving host pd-host!
		b2 := SettleTargetPausedDelegationsChanges(ws, "c-pause", records.PauseReasonHostPause, stamp)
		if len(b2.SettledCallRefs) != 2 {
			t.Fatalf("Point 2 expected 2 settled delegations, got %v", b2.SettledCallRefs)
		}
		if len(b2.ReclaimedDirectiveIDs) != 1 {
			t.Fatalf("Point 2 expected ONLY 1 reclaimed directive, got %v", b2.ReclaimedDirectiveIDs)
		}
		if _, ok := b2.ReclaimedDirectiveIDs["pd-del"]; !ok {
			t.Fatalf("Point 2 expected pd-del reclaimed")
		}
		if _, touchedHost := b2.ReclaimedDirectiveIDs["pd-host"]; touchedHost {
			t.Fatalf("Point 2 MUST NOT reclaim ordinary host followUp pd-host!")
		}

		// Point 3: OTP DOWN skips d-close-real (already settled) and settles d-close-down as closed.
		b3 := SettleClosedSubtreeDelegationsChanges(
			ws,
			map[string]struct{}{"c-close": {}},
			map[string]struct{}{"d-close-real": {}},
			stamp,
		)
		if len(b3.SettledCallRefs) != 1 || b3.SettledCallRefs[0] != "d-close-down" {
			t.Fatalf("Point 3 OTP DOWN mismatch: %v", b3.SettledCallRefs)
		}

		// Point 4: Reclaimed queued directive settles d-reclaim as cancelled.
		queuedRecs := LoadQueuedPendingDirectives(ws, "c-reclaim")
		b4 := SettleReclaimedDelegationDirectivesChanges(ws, queuedRecs, nil, stamp)
		if len(b4.SettledCallRefs) != 1 || b4.SettledCallRefs[0] != "d-reclaim" {
			t.Fatalf("Point 4 reclaim mismatch: %v", b4.SettledCallRefs)
		}

		// Commit Point 1 + Point 2 and verify host pd-host stays queued + O(turn delegations) queries.
		changes := append([]storage.Change{}, b1.Changes...)
		changes = append(changes, b2.AllChanges()...)
		if _, err := env.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{}); err != nil {
			return err
		}

		// Host pd-host MUST still be queued on c-pause!
		remaining := LoadQueuedPendingDirectives(st.Journal.WorkingSet(), "c-pause")
		if len(remaining) != 1 || strField(remaining[0], "requestId") != "pd-host" {
			t.Fatalf("expected host followUp pd-host to survive WUNTRACED pause, got %v", remaining)
		}

		// O(turn delegations) unseen query + BuildDelegationSettledDeliveries
		if !HasUnseenSettledDelegationForTargets(st.Journal, "main", "t-main", []string{"c-term"}) {
			t.Fatalf("expected HasUnseenSettledDelegationForTargets(c-term) == true")
		}
		undeliv, err := CollectUndeliveredSettledDelegations(st.Journal, "main", "t-main")
		if err != nil || len(undeliv) != 3 {
			t.Fatalf("expected 3 undelivered settled delegations, got %d (err=%v)", len(undeliv), err)
		}
		msgChs, delChs, nextIdx, err := BuildDelegationSettledDeliveries(st.Journal, "main", "t-main", 0, "req-deliv", stamp)
		if err != nil || len(msgChs) != 3 || len(delChs) != 3 || nextIdx != 3 {
			t.Fatalf("BuildDelegationSettledDeliveries mismatch: msgs=%d dels=%d next=%d err=%v", len(msgChs), len(delChs), nextIdx, err)
		}
		if _, err := env.core.CommitWithTimelineLocked(st, append(msgChs, delChs...), host.CommitOptions{}); err != nil {
			return err
		}
		// Once delivered, no longer unseen!
		if HasUnseenSettledDelegationForTargets(st.Journal, "main", "t-main", []string{"c-term"}) {
			t.Fatalf("expected delivered delegation to no longer be unseen")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("settlement verification: %v", err)
	}
}

func TestRecoveryAllFourDelegationClasses(t *testing.T) {
	env := newCollabTestEnv(t, collabEnvOpts{})
	env.setMainActive("t-main-live")
	env.seedConversation("c-crash", "main", "worker", "persistent", records.LifecycleActive, "t-crash")
	env.seedConversation("c-drift", "main", "worker", "persistent", records.LifecycleActive, "t-drift")
	env.seedConversation("c-eph", "main", "ephemeral_worker", "ephemeral", records.LifecycleActive, "t-eph")
	env.seedConversation("c-orphan-tgt", "main", "worker", "persistent", records.LifecycleIdle, "")

	stamp := util.NowISO()
	tCrash, tDrift, tEph := "t-crash", "t-drift", "t-eph"

	err := env.core.WithState(t.Context(), func(st *host.SessionState) error {
		_, err := env.core.CommitWithTimelineLocked(st, []storage.Change{
			// Class 1: crashed running target turn
			{
				ID: records.DelegationKey("rec-c1"),
				Value: records.DelegationRecord{
					DelegationRef:           "rec-c1",
					Kind:                    records.DelegationKindDelegate,
					DelegatorConversationID: "main",
					DelegatorTurnID:         "t-main-live",
					TargetConversationID:    "c-crash",
					TargetTurnID:            &tCrash,
					Status:                  records.DelegationStatusRunning,
					CreatedAt:               stamp,
				},
			},
			// Class 2: drift-paused target + queued delegation directive
			{
				ID: records.DelegationKey("rec-c2"),
				Value: records.DelegationRecord{
					DelegationRef:           "rec-c2",
					Kind:                    records.DelegationKindDelegate,
					DelegatorConversationID: "main",
					DelegatorTurnID:         "t-main-live",
					TargetConversationID:    "c-drift",
					TargetTurnID:            &tDrift,
					Status:                  records.DelegationStatusRunning,
					CreatedAt:               stamp,
				},
			},
			{
				ID: records.PendingDirectiveKey("c-drift", "pd-drift-del"),
				Value: records.PendingDirectiveRecord{
					RequestID:      "pd-drift-del",
					ConversationID: "c-drift",
					Control:        "followUp",
					DelegationRef:  "rec-c2",
					Status:         records.PendingDirectiveQueued,
					Order:          1,
					Sequence:       1,
					CreatedAt:      stamp,
				},
			},
			// Class 3: recovery-closed ephemeral target
			{
				ID: records.DelegationKey("rec-c3"),
				Value: records.DelegationRecord{
					DelegationRef:           "rec-c3",
					Kind:                    records.DelegationKindSpawn,
					DelegatorConversationID: "main",
					DelegatorTurnID:         "t-main-live",
					TargetConversationID:    "c-eph",
					TargetTurnID:            &tEph,
					Status:                  records.DelegationStatusRunning,
					CreatedAt:               stamp,
				},
			},
			// Class 4: orphaned queued delegation whose delegator turn is dead
			{
				ID: records.DelegationKey("rec-c4"),
				Value: records.DelegationRecord{
					DelegationRef:           "rec-c4",
					Kind:                    records.DelegationKindDelegate,
					DelegatorConversationID: "main",
					DelegatorTurnID:         "t-main-DEAD",
					TargetConversationID:    "c-orphan-tgt",
					Status:                  records.DelegationStatusQueued,
					CreatedAt:               stamp,
				},
			},
			{
				ID: records.PendingDirectiveKey("c-orphan-tgt", "pd-orphan"),
				Value: records.PendingDirectiveRecord{
					RequestID:      "pd-orphan",
					ConversationID: "c-orphan-tgt",
					Control:        "followUp",
					DelegationRef:  "rec-c4",
					Status:         records.PendingDirectiveQueued,
					Order:          2,
					Sequence:       2,
					CreatedAt:      stamp,
				},
			},
		}, host.CommitOptions{})
		if err != nil {
			return err
		}

		res := RecoverOrphanedDelegationsChanges(st.Journal.WorkingSet(), RecoveryDelegationsInput{
			FailedTargetTurns:  map[[2]string]struct{}{{"c-crash", "t-crash"}: {}},
			DriftPausedTargets: map[string]string{"c-drift": string(records.PauseReasonImplementationDrift)},
			ClosedTargets:      map[string]struct{}{"c-eph": {}},
			LiveDelegatorTurns: map[[2]string]struct{}{{"main", "t-main-live"}: {}},
		}, stamp)

		if len(res.SettledCallRefs) != 4 {
			t.Fatalf("expected 4 recovered delegations, got %v", res.SettledCallRefs)
		}
		if _, ok := res.ReclaimedDirectiveIDs["pd-drift-del"]; !ok {
			t.Fatalf("expected pd-drift-del reclaimed")
		}
		if _, ok := res.ReclaimedDirectiveIDs["pd-orphan"]; !ok {
			t.Fatalf("expected pd-orphan reclaimed")
		}

		if _, err := env.core.CommitWithTimelineLocked(st, res.Changes, host.CommitOptions{}); err != nil {
			return err
		}
		ws := st.Journal.WorkingSet()
		checkStatus := func(ref, want string) {
			obj := ws[records.DelegationKey(ref)].(map[string]any)
			if strField(obj, "status") != want {
				t.Fatalf("delegation %s status = %q, want %q", ref, strField(obj, "status"), want)
			}
		}
		checkStatus("rec-c1", "failed")
		checkStatus("rec-c2", "paused")
		checkStatus("rec-c3", "closed")
		checkStatus("rec-c4", "cancelled")
		return nil
	})
	if err != nil {
		t.Fatalf("recovery test: %v", err)
	}
}

func TestIsDelegationHitlBlockedDiamondBacktrackingAndStrictNonEmpty(t *testing.T) {
	env := newCollabTestEnv(t, collabEnvOpts{})
	env.setMainActive("t-main")
	env.seedConversation("c1", "main", "worker", "persistent", records.LifecycleActive, "t-c1")
	env.seedConversation("c2", "main", "worker", "persistent", records.LifecycleActive, "t-c2")
	env.seedConversation("g-hitl", "c1", "worker", "persistent", records.LifecycleActive, "t-g")
	env.seedConversation("c-empty", "main", "worker", "persistent", records.LifecycleActive, "t-empty")
	env.seedConversation("h-free", "c2", "worker", "persistent", records.LifecycleActive, "t-h")

	// Pending HITL interaction ONLY on shared grandchild g-hitl.
	env.seedPendingInteraction("int-g", "g-hitl", records.InteractionKindAskUser)

	stamp := util.NowISO()
	tC1, tC2, tG, tEmpty, tH := "t-c1", "t-c2", "t-g", "t-empty", "t-h"
	err := env.core.WithState(t.Context(), func(st *host.SessionState) error {
		_, err := env.core.CommitWithTimelineLocked(st, []storage.Change{
			// Diamond: main -> c1 -> g-hitl AND main -> c2 -> g-hitl
			{
				ID: records.DelegationKey("d-main-c1"),
				Value: records.DelegationRecord{
					DelegationRef: "d-main-c1", Kind: records.DelegationKindDelegate,
					DelegatorConversationID: "main", DelegatorTurnID: "t-main",
					TargetConversationID: "c1", TargetTurnID: &tC1,
					Status: records.DelegationStatusRunning, CreatedAt: stamp,
				},
			},
			{
				ID: records.DelegationKey("d-main-c2"),
				Value: records.DelegationRecord{
					DelegationRef: "d-main-c2", Kind: records.DelegationKindDelegate,
					DelegatorConversationID: "main", DelegatorTurnID: "t-main",
					TargetConversationID: "c2", TargetTurnID: &tC2,
					Status: records.DelegationStatusRunning, CreatedAt: stamp,
				},
			},
			{
				ID: records.DelegationKey("d-c1-g"),
				Value: records.DelegationRecord{
					DelegationRef: "d-c1-g", Kind: records.DelegationKindDelegate,
					DelegatorConversationID: "c1", DelegatorTurnID: "t-c1",
					TargetConversationID: "g-hitl", TargetTurnID: &tG,
					Status: records.DelegationStatusRunning, CreatedAt: stamp,
				},
			},
			{
				ID: records.DelegationKey("d-c2-g"),
				Value: records.DelegationRecord{
					DelegationRef: "d-c2-g", Kind: records.DelegationKindDelegate,
					DelegatorConversationID: "c2", DelegatorTurnID: "t-c2",
					TargetConversationID: "g-hitl", TargetTurnID: &tG,
					Status: records.DelegationStatusRunning, CreatedAt: stamp,
				},
			},
			// Empty gate-waiting target c-empty (no open children)
			{
				ID: records.DelegationKey("d-main-empty"),
				Value: records.DelegationRecord{
					DelegationRef: "d-main-empty", Kind: records.DelegationKindDelegate,
					DelegatorConversationID: "main", DelegatorTurnID: "t-main",
					TargetConversationID: "c-empty", TargetTurnID: &tEmpty,
					Status: records.DelegationStatusRunning, CreatedAt: stamp,
				},
			},
		}, host.CommitOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("seed diamond: %v", err)
	}

	env.wg.EnterDelegationGateWait("main")
	env.wg.EnterDelegationGateWait("c1")
	env.wg.EnterDelegationGateWait("c2")
	env.wg.EnterDelegationGateWait("c-empty")

	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		// 1. Strict non-empty: c-empty is in gate wait with 0 open delegations -> MUST return false!
		dEmpty := &records.DelegationRecord{
			DelegationRef: "d-main-empty", TargetConversationID: "c-empty", Status: records.DelegationStatusRunning,
		}
		if IsDelegationHitlBlocked(st.Journal, dEmpty, env.wg.IsInDelegationGateWait, nil) {
			t.Fatalf("empty gate-waiting target MUST NOT vacuously return true")
		}

		// 2. Diamond graph with shared visited map: check d-main-c1 AND d-main-c2 sequentially
		//    using the SAME visited map — backtracking ensures g-hitl is NOT left poisoned!
		sharedVisited := make(map[string]struct{})
		dMainC1 := &records.DelegationRecord{
			DelegationRef: "d-main-c1", TargetConversationID: "c1", Status: records.DelegationStatusRunning,
		}
		dMainC2 := &records.DelegationRecord{
			DelegationRef: "d-main-c2", TargetConversationID: "c2", Status: records.DelegationStatusRunning,
		}
		if !IsDelegationHitlBlocked(st.Journal, dMainC1, env.wg.IsInDelegationGateWait, sharedVisited) {
			t.Fatalf("expected d-main-c1 HITL-blocked via g-hitl")
		}
		if !IsDelegationHitlBlocked(st.Journal, dMainC2, env.wg.IsInDelegationGateWait, sharedVisited) {
			t.Fatalf("diamond backtracking bug: expected d-main-c2 HITL-blocked via shared g-hitl!")
		}

		// 3. Add a non-HITL sibling h-free under c2 -> now c2 is NOT universally HITL-blocked!
		_, err := env.core.CommitWithTimelineLocked(st, []storage.Change{{
			ID: records.DelegationKey("d-c2-h"),
			Value: records.DelegationRecord{
				DelegationRef: "d-c2-h", Kind: records.DelegationKindDelegate,
				DelegatorConversationID: "c2", DelegatorTurnID: "t-c2",
				TargetConversationID: "h-free", TargetTurnID: &tH,
				Status: records.DelegationStatusRunning, CreatedAt: stamp,
			},
		}}, host.CommitOptions{})
		if err != nil {
			return err
		}
		if IsDelegationHitlBlocked(st.Journal, dMainC2, env.wg.IsInDelegationGateWait, nil) {
			t.Fatalf("expected d-main-c2 NOT HITL-blocked when sibling h-free has no pending HITL")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("HITL check: %v", err)
	}
}

func TestMarkObservedDelegationsBoundary(t *testing.T) {
	env := newCollabTestEnv(t, collabEnvOpts{})
	env.setMainActive("t-main")
	env.seedConversation("c1", "main", "worker", "persistent", records.LifecycleIdle, "")

	stamp := util.NowISO()
	t1 := "t-c1-done"
	err := env.core.WithState(t.Context(), func(st *host.SessionState) error {
		_, err := env.core.CommitWithTimelineLocked(st, []storage.Change{{
			ID: records.DelegationKey("d-obs"),
			Value: records.DelegationRecord{
				DelegationRef:           "d-obs",
				Kind:                    records.DelegationKindDelegate,
				DelegatorConversationID: "main",
				DelegatorTurnID:         "t-main",
				TargetConversationID:    "c1",
				TargetTurnID:            &t1,
				Status:                  records.DelegationStatusCompleted,
				CreatedAt:               stamp,
				SettledAt:               &stamp,
			},
		}}, host.CommitOptions{})
		if err != nil {
			return err
		}

		// Target moved on to a newer turn "t-c1-next" -> MUST NOT mark d-obs observed!
		chNoMatch, err := MarkObservedDelegationsChanges(st.Journal, "main", "t-main", []ObserveItem{{
			ConversationID: "c1",
			Lifecycle:      "active",
			LastTurnID:     "t-c1-next",
			LastTurnStatus: "running",
		}})
		if err != nil || len(chNoMatch) != 0 {
			t.Fatalf("expected 0 changes when target moved to newer turn, got %d (err=%v)", len(chNoMatch), err)
		}

		// Delegation settled while queued (TargetTurnID == nil) MUST NOT be marked observed
		// even when target is idle/paused/closed (must wait for BoundaryCommit delegation_settled).
		_, err = env.core.CommitWithTimelineLocked(st, []storage.Change{{
			ID: records.DelegationKey("d-queued-settled"),
			Value: records.DelegationRecord{
				DelegationRef:           "d-queued-settled",
				Kind:                    records.DelegationKindDelegate,
				DelegatorConversationID: "main",
				DelegatorTurnID:         "t-main",
				TargetConversationID:    "c1",
				TargetTurnID:            nil,
				Status:                  records.DelegationStatusCancelled,
				CreatedAt:               stamp,
				SettledAt:               &stamp,
			},
		}}, host.CommitOptions{})
		if err != nil {
			return err
		}

		// Target shows exact settled turn "t-c1-done" -> marks ONLY d-obs (NOT d-queued-settled)!
		chMatch, err := MarkObservedDelegationsChanges(st.Journal, "main", "t-main", []ObserveItem{{
			ConversationID: "c1",
			Lifecycle:      "idle",
			LastTurnID:     "t-c1-done",
			LastTurnStatus: "completed",
		}})
		if err != nil || len(chMatch) != 1 {
			t.Fatalf("expected exactly 1 observed change (d-obs only, not nil targetTurnId), got %d (err=%v)", len(chMatch), err)
		}
		if chMatch[0].ID != records.DelegationKey("d-obs") {
			t.Fatalf("expected d-obs marked, got %s", chMatch[0].ID)
		}
		upd := chMatch[0].Value.(map[string]any)
		if obs, _ := upd["observedByDelegator"].(bool); !obs {
			t.Fatalf("expected observedByDelegator == true, got %v", upd["observedByDelegator"])
		}

		// Paused target whose running turn matches TargetTurnID MUST also match (WUNTRACED paused delegation)!
		tPaused := "t-c1-paused"
		_, err = env.core.CommitWithTimelineLocked(st, []storage.Change{{
			ID: records.DelegationKey("d-paused-match"),
			Value: records.DelegationRecord{
				DelegationRef:           "d-paused-match",
				Kind:                    records.DelegationKindDelegate,
				DelegatorConversationID: "main",
				DelegatorTurnID:         "t-main",
				TargetConversationID:    "c1",
				TargetTurnID:            &tPaused,
				Status:                  records.DelegationStatusPaused,
				CreatedAt:               stamp,
				SettledAt:               &stamp,
			},
		}}, host.CommitOptions{})
		if err != nil {
			return err
		}
		chPaused, err := MarkObservedDelegationsChanges(st.Journal, "main", "t-main", []ObserveItem{{
			ConversationID: "c1",
			Lifecycle:      "paused",
			LastTurnID:     "t-c1-paused",
			LastTurnStatus: "running",
		}})
		if err != nil || len(chPaused) != 1 || chPaused[0].ID != records.DelegationKey("d-paused-match") {
			t.Fatalf("expected d-paused-match marked on paused target, got %+v err=%v", chPaused, err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("MarkObservedDelegationsBoundary: %v", err)
	}
}
