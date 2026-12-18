package collaboration

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/taskboard"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// ==================== 1. conversation_spawn ====================

func TestSpawnParserStrictnessAndNoTrimModel(t *testing.T) {
	// Rejects host-owned / forbidden keys (additionalProperties: false).
	for _, forbidden := range []string{"metadata", "maxOutputTokens", "initialMessage", "instructions", "extra"} {
		_, err := ParseSpawnArgs(map[string]any{
			"profileId": "worker",
			forbidden:   "x",
		})
		assertServiceErrorCode(t, err, "invalid-arguments", 400)
	}

	// Whitespace-only prompt rejected.
	_, err := ParseSpawnArgs(map[string]any{"profileId": "worker", "prompt": "   \n\t "})
	assertServiceErrorCode(t, err, "invalid-arguments", 400)

	// Skills > 64 rejected.
	tooMany := make([]any, MaxSpawnSkills+1)
	for i := range tooMany {
		tooMany[i] = fmt.Sprintf("skill_%d", i)
	}
	_, err = ParseSpawnArgs(map[string]any{"profileId": "worker", "skills": tooMany})
	assertServiceErrorCode(t, err, "invalid-arguments", 400)

	// Model MUST NOT be trimmed; effort supports explicit null (OverrideClear).
	parsed, err := ParseSpawnArgs(map[string]any{
		"profileId": "worker",
		"model":     " p/m1 ",
		"effort":    nil,
	})
	if err != nil {
		t.Fatalf("ParseSpawnArgs: %v", err)
	}
	if parsed.Model != " p/m1 " {
		t.Fatalf("model MUST NOT be trimmed, got %q", parsed.Model)
	}
	if parsed.Effort.State() != definitions.OverrideClear {
		t.Fatalf("expected effort OverrideClear, got %v", parsed.Effort.State())
	}
}

func TestSpawnExecutionTwoPhasePromptAndNoPromptQuotas(t *testing.T) {
	var resolveCalled atomic.Int32
	var seenNoCommitLock atomic.Bool

	env := newCollabTestEnv(t, collabEnvOpts{
		maxOpenChildren: 2,
		maxDepth:        2,
		inheritSkills:   definitions.InheritSkillsIntersect,
		resolveSpawn: func(ctx context.Context, spawnCtx definitions.SpawnResolveContext) (*definitions.SpawnResolution, error) {
			resolveCalled.Add(1)
			if !surface.IsInCommitLock(ctx) {
				seenNoCommitLock.Store(true)
			}
			return &definitions.SpawnResolution{
				Metadata:          definitions.SetMetadata(map[string]any{"resolvedFor": spawnCtx.ChildConversationID}),
				InstructionPreset: "strict",
				InitialTasks: []map[string]any{
					{"id": "t1", "title": "Initial step", "status": "pending"},
				},
			}, nil
		},
	})
	env.setMainActive("t-main-1")

	var launched []string
	hooks := &CollaborationHost{
		StartTurn: func(cid, turnID, reqID string) {
			launched = append(launched, cid+":"+turnID+":"+reqID)
		},
	}

	// 1. Spawn WITH prompt: single-batch active child + msg:0 + turn + delegation + waitGraph edge + StartTurn.
	argsWithPrompt, err := ParseSpawnArgs(map[string]any{
		"conversationId": "w1",
		"profileId":      "worker",
		"prompt":         "Execute step one",
		"effort":         nil, // explicit clear of profile DefaultEffort!
	})
	if err != nil {
		t.Fatalf("ParseSpawnArgs: %v", err)
	}
	res1, err := ExecuteSpawn(t.Context(), env.core, env.wg, hooks, "main", "t-main-1", "call-sp-1", argsWithPrompt)
	if err != nil {
		t.Fatalf("ExecuteSpawn with prompt: %v", err)
	}
	if resolveCalled.Load() != 1 || !seenNoCommitLock.Load() {
		t.Fatalf("expected resolveSpawn invoked unlocked without commit lock")
	}
	if res1.Lifecycle != "active" || res1.TurnID == "" || res1.DelegationRef != "call-sp-1" || !res1.AcceptsSend {
		t.Fatalf("unexpected res1: %+v", res1)
	}
	if res1.Effort != "" {
		t.Fatalf("expected explicit null effort to clear profile defaultEffort, got %q", res1.Effort)
	}
	if res1.Metadata["resolvedFor"] != "w1" {
		t.Fatalf("expected resolveSpawn metadata, got %v", res1.Metadata)
	}
	if len(launched) != 1 {
		t.Fatalf("expected StartTurn invoked once, got %v", launched)
	}
	if !env.wg.HasDelegationEdge("call-sp-1") {
		t.Fatalf("expected waitGraph delegation edge call-sp-1")
	}

	// Verify inheritSkills("intersect") pinned sk_a and sk_b, plus TaskBoard created atomically.
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		c1 := st.GetConversation("w1")
		ab := c1["activeBinding"].(map[string]any)
		skills := extractStringSlice(ab["loadedSkills"])
		if !slices.Contains(skills, "sk_a") || !slices.Contains(skills, "sk_b") {
			t.Fatalf("expected inherited skills sk_a & sk_b, got %v", skills)
		}
		if strField(ab, "instructionPreset") != "strict" {
			t.Fatalf("expected instructionPreset=strict, got %v", ab["instructionPreset"])
		}
		tb, err := taskboard.LoadBoardFromMap(st.Journal.WorkingSet(), "w1")
		if err != nil || tb == nil || len(tb.Items) != 1 {
			t.Fatalf("expected initial TaskBoard with 1 item, got %v err=%v", tb, err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("verify w1: %v", err)
	}

	// 2. Spawn WITHOUT prompt: idle child, zero turn, zero delegation, zero StartTurn.
	argsIdle, err := ParseSpawnArgs(map[string]any{
		"conversationId": "w2",
		"profileId":      "worker",
	})
	if err != nil {
		t.Fatalf("ParseSpawnArgs idle: %v", err)
	}
	res2, err := ExecuteSpawn(t.Context(), env.core, env.wg, hooks, "main", "t-main-1", "call-sp-2", argsIdle)
	if err != nil {
		t.Fatalf("ExecuteSpawn idle: %v", err)
	}
	if res2.Lifecycle != "idle" || res2.TurnID != "" || res2.DelegationRef != "" {
		t.Fatalf("expected idle child without turn/delegation, got %+v", res2)
	}
	if len(launched) != 1 {
		t.Fatalf("idle spawn must not launch turn")
	}

	// 3. Third spawn exceeds maxOpenChildren=2 -> 409 max-open-children!
	argsQuota, _ := ParseSpawnArgs(map[string]any{"conversationId": "w3", "profileId": "worker"})
	_, err = ExecuteSpawn(t.Context(), env.core, env.wg, hooks, "main", "t-main-1", "call-sp-3", argsQuota)
	assertServiceErrorCode(t, err, "max-open-children", 409)

	// 4. Disallowed profile -> 403 profile-not-allowed!
	argsForbid, _ := ParseSpawnArgs(map[string]any{"conversationId": "w4", "profileId": "forbidden_prof"})
	_, err = ExecuteSpawn(t.Context(), env.core, env.wg, hooks, "main", "t-main-1", "call-sp-4", argsForbid)
	assertServiceErrorCode(t, err, "profile-not-allowed", 403)

	// 5. Skill outside parentVisible ∩ childAllowed (`sk_child_only`) rejected!
	envDepth := newCollabTestEnv(t, collabEnvOpts{
		maxOpenChildren: 4,
		maxDepth:        1,
		resolveSpawn: func(ctx context.Context, spawnCtx definitions.SpawnResolveContext) (*definitions.SpawnResolution, error) {
			if spawnCtx.ChildConversationID == "fail-once" {
				return nil, fmt.Errorf("transient host error")
			}
			return nil, nil
		},
	})
	envDepth.setMainActive("t-main-d")

	argsBadSkill, _ := ParseSpawnArgs(map[string]any{
		"conversationId": "bad-skill",
		"profileId":      "worker",
		"skills":         []any{"sk_child_only"},
	})
	_, err = ExecuteSpawn(t.Context(), envDepth.core, envDepth.wg, nil, "main", "t-main-d", "call-bad-sk", argsBadSkill)
	assertServiceErrorCode(t, err, "skill-not-allowed", 400)

	// 6. Failed resolveSpawn releases reservation (both PendingSpawnIDs & PendingSpawnCountsByParent) so retry succeeds!
	argsFailOnce, _ := ParseSpawnArgs(map[string]any{"conversationId": "fail-once", "profileId": "worker"})
	if _, err := ExecuteSpawn(t.Context(), envDepth.core, envDepth.wg, nil, "main", "t-main-d", "call-f1", argsFailOnce); err == nil {
		t.Fatalf("expected resolveSpawn error")
	}
	err = envDepth.core.WithState(t.Context(), func(st *host.SessionState) error {
		if _, held := st.PendingSpawnIDs["fail-once"]; held {
			t.Fatalf("reservation ID leaked after resolveSpawn failure")
		}
		if st.PendingSpawnCountsByParent["main"] != 0 {
			t.Fatalf("parent reservation count leaked: %d", st.PendingSpawnCountsByParent["main"])
		}
		return nil
	})
	if err != nil {
		t.Fatalf("check reservation cleanup: %v", err)
	}

	// 7. MaxDepth=1: spawn depth-1 child (remainingDepth=0), then depth-1 child spawning depth-2 fails with 409 max-depth-exceeded!
	argsD1, _ := ParseSpawnArgs(map[string]any{"conversationId": "d1", "profileId": "worker", "prompt": "go"})
	resD1, err := ExecuteSpawn(t.Context(), envDepth.core, envDepth.wg, nil, "main", "t-main-d", "call-d1", argsD1)
	if err != nil || resD1.RemainingDepth != 0 {
		t.Fatalf("expected depth-1 child with remainingDepth=0, got %+v err=%v", resD1, err)
	}
	argsD2, _ := ParseSpawnArgs(map[string]any{"conversationId": "d2", "profileId": "worker"})
	_, err = ExecuteSpawn(t.Context(), envDepth.core, envDepth.wg, nil, "d1", resD1.TurnID, "call-d2", argsD2)
	assertServiceErrorCode(t, err, "max-depth-exceeded", 409)
}

// ==================== 2. conversation_configure ====================

func TestConfigureToolParserAndAllLifecycles(t *testing.T) {
	// Rejects empty patch, forbids maxOutputTokens, never trims model/targetId.
	_, err := ParseConfigureArgs(map[string]any{"targetId": "c1"})
	assertServiceErrorCode(t, err, "invalid-arguments", 400)
	_, err = ParseConfigureArgs(map[string]any{"targetId": "c1", "maxOutputTokens": 1000})
	assertServiceErrorCode(t, err, "invalid-arguments", 400)

	parsed, err := ParseConfigureArgs(map[string]any{"targetId": " c1 ", "model": " p/m2 ", "effort": nil})
	if err != nil {
		t.Fatalf("ParseConfigureArgs: %v", err)
	}
	if parsed.TargetID != " c1 " || parsed.Model != " p/m2 " || parsed.Effort.State() != definitions.OverrideClear {
		t.Fatalf("unexpected parsed configure args: %+v", parsed)
	}

	env := newCollabTestEnv(t, collabEnvOpts{maxOpenChildren: 8})
	env.seedConversation("c-idle", "main", "worker", "persistent", records.LifecycleIdle, "")
	env.seedConversation("c-paused", "main", "worker", "persistent", records.LifecyclePaused, "")
	env.seedConversation("c-active", "main", "worker", "persistent", records.LifecycleActive, "t-act")
	env.seedConversation("c-closed", "main", "worker", "persistent", records.LifecycleClosed, "")
	env.seedConversation("c-other", "main", "worker", "persistent", records.LifecycleIdle, "")

	// Non-descendant check -> 403 not-descendant.
	_, err = ExecuteConfigure(t.Context(), env.core, nil, "c-other", definitions.ConversationConfigurePatch{Model: "p/m2"}, "c-idle")
	assertServiceErrorCode(t, err, "not-descendant", 403)

	// Closed descendant -> 409 target-closed (strict details).
	_, err = ExecuteConfigure(t.Context(), env.core, nil, "c-closed", definitions.ConversationConfigurePatch{Model: "p/m2"}, "main")
	seClosed := assertServiceErrorCode(t, err, "target-closed", 409)
	if seClosed.Details["canAsk"] != true {
		t.Fatalf("expected canAsk: true, got %v", seClosed.Details)
	}

	// Idle: immediate update + safe point, stays idle.
	resIdle, err := ExecuteConfigure(t.Context(), env.core, nil, "c-idle", definitions.ConversationConfigurePatch{
		Model:  "p/m2",
		Effort: definitions.Set("high"),
	}, "main")
	if err != nil {
		t.Fatalf("configure idle: %v", err)
	}
	toolReceipt := resIdle.ToToolResult()
	if toolReceipt.Applied != "immediate" || toolReceipt.Lifecycle != "idle" || toolReceipt.Model != "p/m2" || toolReceipt.Effort != "high" {
		t.Fatalf("unexpected idle configure receipt: %+v", toolReceipt)
	}

	// Paused: updates activeBinding in-place, preserves paused + pauseReason, NEVER wakes!
	resPaused, err := ExecuteConfigure(t.Context(), env.core, nil, "c-paused", definitions.ConversationConfigurePatch{
		Effort: definitions.Clear[string](),
	}, "main")
	if err != nil {
		t.Fatalf("configure paused: %v", err)
	}
	if resPaused.Applied != "immediate" || resPaused.Lifecycle != "paused" || resPaused.Effort != "" {
		t.Fatalf("unexpected paused configure result: %+v", resPaused)
	}
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		c := st.GetConversation("c-paused")
		if strField(c, "lifecycle") != "paused" || strField(c, "pauseReason") != string(records.PauseReasonHostPause) {
			t.Fatalf("paused conversation lost pause state: %v", c)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("check paused: %v", err)
	}

	// Active: queues non-interruptive config steer and invokes StageConfigSteerLocked.
	stagedCalled := false
	hooks := &CollaborationHost{
		StageConfigSteerLocked: func(cid, _ string, _ []map[string]any, nextBinding map[string]any) {
			if cid == "c-active" && strField(nextBinding, "model") == "p/m2" {
				stagedCalled = true
			}
		},
	}
	resActive, err := ExecuteConfigure(t.Context(), env.core, hooks, "c-active", definitions.ConversationConfigurePatch{
		Model:  "p/m2",
		Effort: definitions.Set("high"),
	}, "main")
	if err != nil {
		t.Fatalf("configure active: %v", err)
	}
	if resActive.Applied != "queued" || !stagedCalled {
		t.Fatalf("expected queued steer + StageConfigSteerLocked, got %+v staged=%v", resActive, stagedCalled)
	}

	// Idle with queued config-only directives folds FIFO in ONE atomic batch (staying idle, zero ghost turn)!
	env.seedConversation("c-idle-fold", "main", "worker", "persistent", records.LifecycleIdle, "")
	env.seedConversation("c-idle-msg", "main", "worker", "persistent", records.LifecycleIdle, "")
	stamp := util.NowISO()
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		_, err := env.core.CommitWithTimelineLocked(st, []storage.Change{
			{
				ID: records.PendingDirectiveKey("c-idle-fold", "pd-cfg-only"),
				Value: map[string]any{
					"requestId":      "pd-cfg-only",
					"conversationId": "c-idle-fold",
					"control":        "followUp",
					"status":         string(records.PendingDirectiveQueued),
					"order":          uint64(1),
					"sequence":       uint64(1),
					"reduced": map[string]any{
						"hasMessage": false,
						"behaviors":  []any{map[string]any{"type": "model", "model": "p/m2"}},
					},
					"createdAt": stamp,
				},
			},
			{
				ID: records.PendingDirectiveKey("c-idle-msg", "pd-with-msg"),
				Value: map[string]any{
					"requestId":      "pd-with-msg",
					"conversationId": "c-idle-msg",
					"control":        "followUp",
					"status":         string(records.PendingDirectiveQueued),
					"order":          uint64(2),
					"sequence":       uint64(2),
					"reduced": map[string]any{
						"hasMessage": true,
						"message":    "queued user message",
					},
					"createdAt": stamp,
				},
			},
		}, host.CommitOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("seed idle queued directives: %v", err)
	}

	var pruned map[string]struct{}
	pruneHooks := &CollaborationHost{
		PruneAbsorbedDirectivesLocked: func(_ string, ids map[string]struct{}) {
			pruned = ids
		},
	}
	resFold, err := ExecuteConfigure(t.Context(), env.core, pruneHooks, "c-idle-fold", definitions.ConversationConfigurePatch{
		Effort: definitions.Set("high"),
	}, "main")
	if err != nil {
		t.Fatalf("configure idle fold: %v", err)
	}
	if resFold.Applied != "immediate" || resFold.Lifecycle != "idle" || resFold.Model != "p/m2" || resFold.Effort != "high" {
		t.Fatalf("expected FIFO fold preserving p/m2 + high on idle, got %+v", resFold)
	}
	if _, ok := pruned["pd-cfg-only"]; !ok {
		t.Fatalf("expected pd-cfg-only absorbed and pruned, got %v", pruned)
	}

	resMsgQ, err := ExecuteConfigure(t.Context(), env.core, nil, "c-idle-msg", definitions.ConversationConfigurePatch{
		Model: "p/m2",
	}, "main")
	if err != nil {
		t.Fatalf("configure idle with queued message: %v", err)
	}
	if resMsgQ.Applied != "queued" || resMsgQ.Lifecycle != "idle" {
		t.Fatalf("expected queued followUp when idle has pending message directive, got %+v", resMsgQ)
	}
}

// ==================== 3. conversation_delegate ====================

func TestDelegateValidationOrderAndImmediateVsQueued(t *testing.T) {
	env := newCollabTestEnv(t, collabEnvOpts{})
	env.setMainActive("t-main-1")
	env.seedConversation("c-idle", "main", "worker", "persistent", records.LifecycleIdle, "")
	env.seedConversation("c-active", "main", "worker", "persistent", records.LifecycleActive, "t-act")
	env.seedConversation("c-paused", "main", "worker", "persistent", records.LifecyclePaused, "")
	env.seedConversation("c-closed", "main", "worker", "persistent", records.LifecycleClosed, "")
	p1Main, _ := env.seedArtifactCall("main", "call-art-main", "delegated payload")

	// Strict additionalProperties: false.
	_, err := ParseDelegateArgs(map[string]any{"targetId": "c-idle", "prompt": "go", "extra": 1})
	assertServiceErrorCode(t, err, "invalid-arguments", 400)

	// Validation order:
	// 1. self-target -> 400 self-target-forbidden
	argsSelf, _ := ParseDelegateArgs(map[string]any{"targetId": "main", "prompt": "self"})
	_, err = ExecuteDelegate(t.Context(), env.core, env.wg, nil, "main", "t-main-1", "c-del-0", argsSelf)
	assertServiceErrorCode(t, err, "self-target-forbidden", 400)

	// 2. not-found -> 404 conversation-not-found
	argsMissing, _ := ParseDelegateArgs(map[string]any{"targetId": "no-such", "prompt": "x"})
	_, err = ExecuteDelegate(t.Context(), env.core, env.wg, nil, "main", "t-main-1", "c-del-1", argsMissing)
	assertServiceErrorCode(t, err, "conversation-not-found", 404)

	// 3. closed -> 409 target-closed
	argsClosed, _ := ParseDelegateArgs(map[string]any{"targetId": "c-closed", "prompt": "x"})
	_, err = ExecuteDelegate(t.Context(), env.core, env.wg, nil, "main", "t-main-1", "c-del-2", argsClosed)
	assertServiceErrorCode(t, err, "target-closed", 409)

	// 4. CRITICAL PARITY: paused target WITH malformed artifactRefs MUST fail with `409 target-paused`
	//    STRICTLY BEFORE `400 invalid-input` for bad artifactRefs!
	argsPausedBadArt, err := ParseDelegateArgs(map[string]any{
		"targetId":     "c-paused",
		"prompt":       "work",
		"artifactRefs": []any{"NOT-A-VALID-REF"},
	})
	if err != nil {
		t.Fatalf("ParseDelegateArgs must defer artifactRef syntax validation until after target-paused, got %v", err)
	}
	_, err = ExecuteDelegate(t.Context(), env.core, env.wg, nil, "main", "t-main-1", "c-del-3", argsPausedBadArt)
	assertServiceErrorCode(t, err, "target-paused", 409)

	// 5. Idle target with malformed artifactRefs -> 400 invalid-input.
	argsBadArt, _ := ParseDelegateArgs(map[string]any{
		"targetId":     "c-idle",
		"prompt":       "work",
		"artifactRefs": []any{"NOT-A-VALID-REF"},
	})
	_, err = ExecuteDelegate(t.Context(), env.core, env.wg, nil, "main", "t-main-1", "c-del-4", argsBadArt)
	assertServiceErrorCode(t, err, "invalid-input", 400)

	// 6. Idle target -> immediate dedicated turn (`1 delegation = 1 dedicated Turn`, native `delegation_assigned` event).
	var started []string
	var notified []string
	hooks := &CollaborationHost{
		StartTurn:      func(cid, tid, _ string) { started = append(started, cid+":"+tid) },
		NotifyBoundary: func(cid string) { notified = append(notified, cid) },
	}
	argsRun, _ := ParseDelegateArgs(map[string]any{
		"targetId":     "c-idle",
		"prompt":       "analyze artifact",
		"artifactRefs": []any{p1Main, p1Main},
	})
	resRun, err := ExecuteDelegate(t.Context(), env.core, env.wg, hooks, "main", "t-main-1", "c-del-run", argsRun)
	if err != nil {
		t.Fatalf("delegate idle: %v", err)
	}
	if resRun.Status != "running" || resRun.TurnID == "" || len(started) != 1 {
		t.Fatalf("expected immediate running turn, got %+v started=%v", resRun, started)
	}
	if !env.wg.HasDelegationEdge("c-del-run") {
		t.Fatalf("expected waitGraph mirror edge c-del-run")
	}

	// Verify target received native role:"event" (`delegation_assigned`) and NOT inbox:*.
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		msgs, err := st.Journal.LoadConversationMessages("c-idle")
		if err != nil || len(msgs) != 1 {
			t.Fatalf("expected 1 delegation_assigned message on c-idle, got %d err=%v", len(msgs), err)
		}
		if msgs[0]["role"] != "event" || msgs[0]["event"] != records.EventDelegationAssigned {
			t.Fatalf("expected role=event delegation_assigned, got %v", msgs[0])
		}
		if len(LoadQueuedInbox(st.Journal.WorkingSet(), "c-idle")) != 0 {
			t.Fatalf("delegation MUST NEVER write inbox:*")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("verify immediate delegation: %v", err)
	}

	// 7. Active target -> FIFO pending-directive (NEVER inbox:*), status: "queued".
	argsQueue, _ := ParseDelegateArgs(map[string]any{"targetId": "c-active", "prompt": "queued task"})
	resQueue, err := ExecuteDelegate(t.Context(), env.core, env.wg, hooks, "main", "t-main-1", "c-del-q", argsQueue)
	if err != nil {
		t.Fatalf("delegate active: %v", err)
	}
	if resQueue.Status != "queued" || resQueue.TurnID != "" || len(notified) != 1 {
		t.Fatalf("expected queued delegation with boundary notify, got %+v notified=%v", resQueue, notified)
	}
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		ws := st.Journal.WorkingSet()
		pds := LoadQueuedPendingDirectives(ws, "c-active")
		if len(pds) != 1 || PendingDirectiveDelegationRef(pds[0]) != "c-del-q" {
			t.Fatalf("expected queued pending-directive for c-del-q, got %v", pds)
		}
		if len(LoadQueuedInbox(ws, "c-active")) != 0 {
			t.Fatalf("queued delegation MUST NOT write inbox:*")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("verify queued delegation: %v", err)
	}

	// 8. Cycle deadlock: c-active delegates back to main -> 409 deadlock-detected!
	argsCycle, _ := ParseDelegateArgs(map[string]any{"targetId": "main", "prompt": "loop"})
	_, err = ExecuteDelegate(t.Context(), env.core, env.wg, hooks, "c-active", "t-act", "c-del-cycle", argsCycle)
	assertServiceErrorCode(t, err, "deadlock-detected", 409)
}

// ==================== 4. conversation_observe ====================

func TestObserveSnapshotVisibilityBarrierAndWaitFourWakeSources(t *testing.T) {
	env := newCollabTestEnv(t, collabEnvOpts{})
	env.setMainActive("t-main")
	env.seedConversation("c-pub", "main", "worker", "persistent", records.LifecycleActive, "t-pub")
	env.seedConversation("c-priv", "main", "private_tb", "persistent", records.LifecycleIdle, "")
	env.seedConversation("c-anc", "main", "ancestors_tb", "persistent", records.LifecycleIdle, "")

	// Seed TaskBoards on c-priv (self), c-anc (ancestors), and c-pub (tree).
	stamp := util.NowISO()
	err := env.core.WithState(t.Context(), func(st *host.SessionState) error {
		var changes []storage.Change
		for _, cid := range []string{"c-pub", "c-priv", "c-anc"} {
			b, err := taskboard.BuildInitialTaskBoard(cid, []map[string]any{
				{"id": "k1", "title": "task for " + cid, "status": "in_progress"},
			}, 10, st.Journal.Seq()+1, stamp)
			if err != nil {
				return err
			}
			changes = append(changes, taskboard.BoardChange(b))
		}
		_, err := env.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("seed boards: %v", err)
	}

	// Verify snapshot:
	// - main sees c-pub (tree) & c-anc (ancestors), does NOT see c-priv (self)!
	// - c-pub (sibling) does NOT see c-anc (ancestors)!
	// - acceptsSend becomes false during an active close barrier!
	releaseBarrier := env.core.EnterCloseBarrier([]string{"c-anc"})
	resMain, err := ExecuteObserve(t.Context(), env.core, env.wg, ObserveOptions{CallerID: "main", CallerTurnID: "t-main"}, ObserveArgs{
		ConversationIDs: []string{"c-pub", "c-priv", "c-anc"},
		Wait:            false,
	})
	if err != nil {
		t.Fatalf("ExecuteObserve main: %v", err)
	}
	releaseBarrier()

	byID := make(map[string]ObserveItem)
	for _, it := range resMain.Conversations {
		byID[it.ConversationID] = it
	}
	if byID["c-pub"].TaskBoard == nil || byID["c-anc"].TaskBoard == nil {
		t.Fatalf("main should see tree & ancestors TaskBoards")
	}
	if byID["c-priv"].TaskBoard != nil {
		t.Fatalf("main MUST NOT see private_tb (visibility=self) TaskBoard!")
	}
	if byID["c-anc"].AcceptsSend {
		t.Fatalf("acceptsSend MUST be false while inside close barrier!")
	}
	if !byID["c-pub"].AcceptsSend || byID["c-pub"].LastTurnID != "t-pub" {
		t.Fatalf("unexpected c-pub snapshot: %+v", byID["c-pub"])
	}

	// Sibling c-pub MUST NOT see c-anc's ancestors-only TaskBoard!
	resSib, err := ExecuteObserve(t.Context(), env.core, env.wg, ObserveOptions{CallerID: "c-pub"}, ObserveArgs{
		ConversationIDs: []string{"c-anc"},
		Wait:            false,
	})
	if err != nil {
		t.Fatalf("ExecuteObserve sibling: %v", err)
	}
	if resSib.Conversations[0].TaskBoard != nil {
		t.Fatalf("sibling MUST NOT see ancestors-only TaskBoard")
	}

	// Wait source 1: target settles asynchronously -> wakes with reason "settled" and marks observedByDelegator!
	tPub := "t-pub"
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		_, err := env.core.CommitWithTimelineLocked(st, []storage.Change{{
			ID: records.DelegationKey("del-obs-w"),
			Value: records.DelegationRecord{
				DelegationRef:           "del-obs-w",
				Kind:                    records.DelegationKindDelegate,
				DelegatorConversationID: "main",
				DelegatorTurnID:         "t-main",
				TargetConversationID:    "c-pub",
				TargetTurnID:            &tPub,
				Status:                  records.DelegationStatusRunning,
				CreatedAt:               stamp,
			},
		}}, host.CommitOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("seed del-obs-w: %v", err)
	}

	go func() {
		time.Sleep(25 * time.Millisecond)
		_ = env.core.WithState(context.Background(), func(st *host.SessionState) error {
			c := cloneMap(st.GetConversation("c-pub"))
			c["lifecycle"] = string(records.LifecycleIdle)
			c["activeTurnId"] = nil
			turn := cloneMap(st.Journal.WorkingSet()[records.TurnKey("c-pub", "t-pub")].(map[string]any))
			turn["status"] = "completed"
			turn["finishedAt"] = util.NowISO()
			b := SettleTargetRunningDelegationChanges(
				st.Journal.WorkingSet(),
				"c-pub", "t-pub",
				records.DelegationStatusCompleted,
				records.BuildCompletedDelegationOutcome("reply", "done!", nil),
				util.NowISO(),
			)
			chs := append([]storage.Change{
				{ID: records.ConversationKey("c-pub"), Value: c},
				{ID: records.TurnKey("c-pub", "t-pub"), Value: turn},
			}, b.Changes...)
			_, err := env.core.CommitWithTimelineLocked(st, chs, host.CommitOptions{})
			return err
		})
	}()

	waitRes, err := ExecuteObserve(t.Context(), env.core, env.wg, ObserveOptions{
		CallerID:     "main",
		CallerTurnID: "t-main",
	}, ObserveArgs{
		ConversationIDs: []string{"c-pub"},
		Wait:            true,
		TimeoutMS:       2_000,
	})
	if err != nil {
		t.Fatalf("ExecuteObserve wait settle: %v", err)
	}
	if waitRes.Reason != ObserveReasonSettled {
		t.Fatalf("expected reason=settled, got %q", waitRes.Reason)
	}
	// Verify observedByDelegator == true on settled receipt!
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		d := st.Journal.WorkingSet()[records.DelegationKey("del-obs-w")].(map[string]any)
		if obs, _ := d["observedByDelegator"].(bool); !obs {
			t.Fatalf("expected observedByDelegator == true after settled observe, got %v", d["observedByDelegator"])
		}
		return nil
	})
	if err != nil {
		t.Fatalf("verify observedByDelegator: %v", err)
	}

	// Wait source 4: timeout via injectable fakeClock (deterministic, instant, zero sleep!).
	env.seedConversation("c-busy", "main", "worker", "persistent", records.LifecycleActive, "t-busy")
	fc := newFakeClock(time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC))
	restoreClock := util.UseClock(fc)
	defer restoreClock()

	var timeoutRes ObserveResult
	var timeoutErr error
	doneCh := make(chan struct{})
	go func() {
		defer close(doneCh)
		timeoutRes, timeoutErr = ExecuteObserve(t.Context(), env.core, env.wg, ObserveOptions{
			CallerID:     "main",
			CallerTurnID: "t-main",
		}, ObserveArgs{
			ConversationIDs: []string{"c-busy"},
			Wait:            true,
			TimeoutMS:       500,
		})
	}()
	time.Sleep(15 * time.Millisecond)
	fc.Advance(600 * time.Millisecond)
	<-doneCh
	if timeoutErr != nil || timeoutRes.Reason != ObserveReasonTimeout {
		t.Fatalf("expected reason=timeout, got res=%+v err=%v", timeoutRes, timeoutErr)
	}

	// Wait source 2: inbound wakeable inbox on caller wakes immediately with reason="inbox"!
	_, err = ExecutePostToInbox(t.Context(), env.core, nil, PostToInboxOptions{
		ToConversationID: "main",
		Source:           "peer",
		Content:          "urgent ping",
		Wake:             records.PostToInboxWakeAlways,
	})
	if err != nil {
		t.Fatalf("post inbox to main: %v", err)
	}
	inboxRes, err := ExecuteObserve(t.Context(), env.core, env.wg, ObserveOptions{
		CallerID:     "main",
		CallerTurnID: "t-main",
	}, ObserveArgs{
		ConversationIDs: []string{"c-busy"},
		Wait:            true,
		TimeoutMS:       1_000,
	})
	if err != nil || inboxRes.Reason != ObserveReasonInbox {
		t.Fatalf("expected reason=inbox, got res=%+v err=%v", inboxRes, err)
	}

	// Wait source 3: external interruptive boundary wakes immediately with reason="boundary"!
	_ = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		cancels := CancelQueuedInboxChanges(st.Journal.WorkingSet(), "main", util.NowISO())
		if len(cancels) > 0 {
			_, _ = env.core.CommitWithTimelineLocked(st, cancels, host.CommitOptions{})
		}
		return nil
	})
	bndRes, err := ExecuteObserve(t.Context(), env.core, env.wg, ObserveOptions{
		CallerID:            "main",
		CallerTurnID:        "t-main",
		HasExternalBoundary: func() bool { return true },
	}, ObserveArgs{
		ConversationIDs: []string{"c-busy"},
		Wait:            true,
		TimeoutMS:       1_000,
	})
	if err != nil || bndRes.Reason != ObserveReasonBoundary {
		t.Fatalf("expected reason=boundary, got res=%+v err=%v", bndRes, err)
	}

	// Wait source 1c: unseen settled delegation wakes observe even though c-busy is active on a newer turn!
	prevTurn := "t-busy-old"
	_ = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		_, err := env.core.CommitWithTimelineLocked(st, []storage.Change{{
			ID: records.DelegationKey("del-unseen-old"),
			Value: records.DelegationRecord{
				DelegationRef:           "del-unseen-old",
				Kind:                    records.DelegationKindDelegate,
				DelegatorConversationID: "main",
				DelegatorTurnID:         "t-main",
				TargetConversationID:    "c-busy",
				TargetTurnID:            &prevTurn,
				Status:                  records.DelegationStatusCompleted,
				CreatedAt:               util.NowISO(),
			},
		}}, host.CommitOptions{})
		return err
	})
	unseenRes, err := ExecuteObserve(t.Context(), env.core, env.wg, ObserveOptions{
		CallerID:     "main",
		CallerTurnID: "t-main",
	}, ObserveArgs{
		ConversationIDs: []string{"c-busy"},
		Wait:            true,
		TimeoutMS:       1_000,
	})
	if err != nil || unseenRes.Reason != ObserveReasonSettled {
		t.Fatalf("expected reason=settled from unseen delegation while target active on newer turn, got res=%+v err=%v", unseenRes, err)
	}
}

// ==================== 5. conversation_ask ====================

func TestAskClosedZeroWritebackNonClosedTraceAndChildToDelegatorAllowed(t *testing.T) {
	env := newCollabTestEnv(t, collabEnvOpts{})
	env.setMainActive("t-main")
	env.seedConversation("c-open", "main", "worker", "persistent", records.LifecycleIdle, "")
	env.seedConversation("c-closed", "main", "worker", "ephemeral", records.LifecycleClosed, "")

	// Seed parent->child delegation edge main -> c-open; child MUST still be allowed to ask main!
	if err := env.wg.TryInsertDelegationEdge("main", "c-open", "d-ask-edge"); err != nil {
		t.Fatalf("insert edge: %v", err)
	}

	// 1. Self-target forbidden.
	argsSelf, _ := ParseAskArgs(map[string]any{"targetId": "main", "question": "who am I?"})
	_, err := ExecuteAsk(t.Context(), env.core, env.wg, "main", argsSelf, nil)
	assertServiceErrorCode(t, err, "self-target-forbidden", 400)

	// 2. Delegated child c-open asks delegator main -> succeeds (explicit-only WaitGraph) and records conversation_consulted!
	argsAskMain, _ := ParseAskArgs(map[string]any{"targetId": "main", "question": "what is tenant?"})
	resMain, err := ExecuteAsk(t.Context(), env.core, env.wg, "c-open", argsAskMain, nil)
	if err != nil {
		t.Fatalf("child->delegator ask failed: %v", err)
	}
	if resMain.Answer != "sideband-answer" || resMain.TargetClosed {
		t.Fatalf("unexpected ask result: %+v", resMain)
	}
	// Verify main recorded native `conversation_consulted` (staged while active).
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		mainConv := st.GetConversation("main")
		staged, _ := mainConv["stagedEvents"].([]any)
		if len(staged) != 1 {
			t.Fatalf("expected 1 staged conversation_consulted event on active main, got %d", len(staged))
		}
		ev := staged[0].(map[string]any)
		if ev["event"] != records.EventConversationConsulted {
			t.Fatalf("expected event=conversation_consulted, got %v", ev["event"])
		}
		return nil
	})
	if err != nil {
		t.Fatalf("verify non-closed ask trace: %v", err)
	}

	// 3. Closed target c-closed -> succeeds read-only with ZERO history writeback!
	var seqBefore uint64
	_ = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		seqBefore = st.Journal.ActiveConversationMessageCount("c-closed")
		return nil
	})
	argsAskClosed, _ := ParseAskArgs(map[string]any{"targetId": "c-closed", "question": "summary?"})
	resClosed, err := ExecuteAsk(t.Context(), env.core, env.wg, "main", argsAskClosed, nil)
	if err != nil {
		t.Fatalf("ask closed failed: %v", err)
	}
	if !resClosed.TargetClosed || resClosed.Answer != "sideband-answer" {
		t.Fatalf("unexpected closed ask result: %+v", resClosed)
	}
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		if st.Journal.ActiveConversationMessageCount("c-closed") != seqBefore {
			t.Fatalf("closed target MUST NOT receive any history message on conversation_ask!")
		}
		c := st.GetConversation("c-closed")
		if staged, _ := c["stagedEvents"].([]any); len(staged) != 0 {
			t.Fatalf("closed target MUST NOT receive stagedEvents on conversation_ask!")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("verify closed ask zero writeback: %v", err)
	}
}

// ==================== 6. conversation_send ====================

func TestSendRejectsWakeModeMapsAutoWakeAndTargetClosedPureDetails(t *testing.T) {
	// Rejects wakeMode with 400 invalid-arguments!
	_, err := ParseSendArgs(map[string]any{
		"targetId": "c1",
		"content":  "hi",
		"wakeMode": "always",
	})
	assertServiceErrorCode(t, err, "invalid-arguments", 400)

	env := newCollabTestEnv(t, collabEnvOpts{maxOpenChildren: 8})
	env.seedConversation("c-idle", "main", "worker", "persistent", records.LifecycleIdle, "")
	env.seedConversation("c-paused", "main", "worker", "persistent", records.LifecyclePaused, "")
	env.seedConversation("c-closed", "main", "ephemeral_worker", "ephemeral", records.LifecycleClosed, "")
	p1, _ := env.seedArtifactCall("main", "call-send-art", "send artifact text")

	var wakes []string
	hooks := &CollaborationHost{
		WakePeer: func(cid string, mode WakeMode) {
			wakes = append(wakes, cid+":"+string(mode))
		},
	}

	// 1. autoWake: false -> wake: "if_active", does NOT wake idle!
	argsNoWake, err := ParseSendArgs(map[string]any{
		"targetId":     "c-idle",
		"content":      "no wake msg",
		"autoWake":     false,
		"artifactRefs": []any{p1},
	})
	if err != nil {
		t.Fatalf("ParseSendArgs: %v", err)
	}
	resNoWake, err := ExecuteSend(t.Context(), env.core, hooks, "main", "call-send-1", argsNoWake)
	if err != nil {
		t.Fatalf("ExecuteSend autoWake=false: %v", err)
	}
	if resNoWake.Woke || len(wakes) != 0 {
		t.Fatalf("autoWake=false MUST NOT wake idle target, got %+v wakes=%v", resNoWake, wakes)
	}
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		rec := st.Journal.WorkingSet()[records.InboxKey("c-idle", resNoWake.MessageID)].(map[string]any)
		if strField(rec, "wake") != string(records.PostToInboxWakeIfActive) {
			t.Fatalf("expected wake=if_active, got %q", strField(rec, "wake"))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("verify wake field: %v", err)
	}

	// 2. autoWake default true -> wakes idle target!
	argsWake, _ := ParseSendArgs(map[string]any{"targetId": "c-idle", "content": "wake up"})
	resWake, err := ExecuteSend(t.Context(), env.core, hooks, "main", "call-send-2", argsWake)
	if err != nil {
		t.Fatalf("ExecuteSend autoWake=true: %v", err)
	}
	if !resWake.Woke || len(wakes) != 1 || wakes[0] != "c-idle:auto-wake" {
		t.Fatalf("expected auto-wake, got %+v wakes=%v", resWake, wakes)
	}

	// 3. Paused target -> queued without wake!
	argsPaused, _ := ParseSendArgs(map[string]any{"targetId": "c-paused", "content": "for paused"})
	resPaused, err := ExecuteSend(t.Context(), env.core, hooks, "main", "call-send-3", argsPaused)
	if err != nil || resPaused.Woke {
		t.Fatalf("paused send must not wake: res=%+v err=%v", resPaused, err)
	}

	// 4. Closed target -> pure structured 409 target-closed with ZERO details.hint!
	argsClosed, _ := ParseSendArgs(map[string]any{"targetId": "c-closed", "content": "for closed"})
	_, err = ExecuteSend(t.Context(), env.core, hooks, "main", "call-send-4", argsClosed)
	se := assertServiceErrorCode(t, err, "target-closed", 409)
	if se.Details["canAsk"] != true || se.Details["retention"] != "ephemeral" {
		t.Fatalf("unexpected target-closed details: %v", se.Details)
	}
	if _, hasHint := se.Details["hint"]; hasHint {
		t.Fatalf("target-closed MUST NOT carry details.hint!")
	}
}

// ==================== 7. conversation_cancel ====================

func TestCancelPenetratesClosedIntermediateResultUnknownAndAttemptFiltering(t *testing.T) {
	env := newCollabTestEnv(t, collabEnvOpts{})
	env.setMainActive("t-main")
	// Tree: main -> mid(closed) -> grand(active, persistent)
	// Seed mid idle first, attach grand under mid, then close mid so mid is a closed intermediate!
	env.seedConversation("mid", "main", "worker", "persistent", records.LifecycleIdle, "")
	env.seedConversation("grand", "mid", "worker", "persistent", records.LifecycleActive, "t-grand")
	env.seedPendingInteraction("int-grand", "grand", records.InteractionKindAskUser)

	stamp := util.NowISO()
	err := env.core.WithState(t.Context(), func(st *host.SessionState) error {
		mid := cloneMap(st.GetConversation("mid"))
		mid["lifecycle"] = string(records.LifecycleClosed)
		mid["closedAt"] = stamp
		_, err := env.core.CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.ConversationKey("mid"), Value: mid},
		}, host.CommitOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("close intermediate mid: %v", err)
	}
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		// Seed unpaired assistant tool call + dispatched non-idempotent running call (must become result-unknown),
		// plus pending turn attempt (must cancel) AND pending sideband attempt (MUST stay untouched!),
		// plus staged event (must materialize when returning to idle).
		grand := cloneMap(st.GetConversation("grand"))
		grand["messageCount"] = uint64(1)
		grand["stagedEvents"] = []any{
			map[string]any{
				"event":     records.EventConversationConsulted,
				"content":   `{"answer":"ok"}`,
				"createdAt": stamp,
			},
		}
		assistantMsg := map[string]any{
			"index": uint64(0),
			"role":  "assistant",
			"toolCalls": []any{
				map[string]any{"id": "tc-w", "callRef": "cref-write", "name": "write_data"},
			},
			"turnId":    "t-grand",
			"requestId": "req-grand",
			"createdAt": stamp,
		}
		runningCall := records.CallRecord{
			CallRef:         "cref-write",
			CallID:          "tc-w",
			ConversationID:  "grand",
			Name:            "write_data", // non-idempotent!
			RawArguments:    "{}",
			Prepared:        map[string]any{},
			Status:          "running",
			DispatchStarted: true, // already dispatched -> result-unknown!
			TurnID:          "t-grand",
			RequestID:       "req-grand",
		}
		_, err := env.core.CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.ConversationKey("grand"), Value: grand},
			{ID: records.MessageKey("grand", 0), Value: assistantMsg},
			{ID: records.CallKey("cref-write"), Value: runningCall},
			{ID: records.RequestKey("req-turn-g"), Value: map[string]any{"requestRef": "req-turn-g", "conversationId": "grand", "purpose": "turn"}},
			{ID: records.AttemptKey("req-turn-g", 1), Value: map[string]any{"requestRef": "req-turn-g", "attempt": 1, "conversationId": "grand", "purpose": "turn", "status": "pending"}},
			{ID: records.RequestKey("req-sb-g"), Value: map[string]any{"requestRef": "req-sb-g", "conversationId": "grand", "purpose": "sideband"}},
			{ID: records.AttemptKey("req-sb-g", 1), Value: map[string]any{"requestRef": "req-sb-g", "attempt": 1, "conversationId": "grand", "purpose": "sideband", "status": "pending"}},
		}, host.CommitOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("seed cancel scenario: %v", err)
	}

	// Non-descendant check -> 403 not-descendant.
	_, err = ExecuteCancel(t.Context(), env.core, env.wg, nil, "mid", "grand")
	assertServiceErrorCode(t, err, "not-descendant", 403)

	// Cancel `mid` penetrates closed `mid` and cancels `grand`!
	res, err := ExecuteCancel(t.Context(), env.core, env.wg, nil, "mid", "main")
	if err != nil {
		t.Fatalf("ExecuteCancel: %v", err)
	}
	if res.CancelledInteractions != 1 || !slices.Contains(res.CancelledIDs, "grand") {
		t.Fatalf("unexpected cancel result: %+v", res)
	}

	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		ws := st.Journal.WorkingSet()
		grand := st.GetConversation("grand")
		// Persistent grand returns to idle (NOT closed!) with stagedEvents materialized.
		if strField(grand, "lifecycle") != "idle" {
			t.Fatalf("expected persistent grand to return to idle, got %q", strField(grand, "lifecycle"))
		}
		if staged, _ := grand["stagedEvents"].([]any); len(staged) != 0 {
			t.Fatalf("expected stagedEvents materialized on return to idle")
		}
		// Running call became `result-unknown` with effectUncertain=true, paired with role:"tool" msg!
		callRaw, err := st.Journal.GetRecord(records.CallKey("cref-write"))
		if err != nil || callRaw == nil {
			t.Fatalf("load cref-write: %v", err)
		}
		callObj := callRaw.(map[string]any)
		if callObj["effectUncertain"] != true {
			t.Fatalf("expected effectUncertain=true on dispatched non-idempotent call, got %v", callObj)
		}
		var receiptPayload map[string]any
		_ = json.Unmarshal([]byte(strField(callObj, "receiptContent")), &receiptPayload)
		if receiptPayload["error"].(map[string]any)["code"] != "result-unknown" {
			t.Fatalf("expected error code result-unknown, got %v", receiptPayload)
		}
		// Unpaired assistant messages MUST now be 0!
		if unpaired := st.Journal.UnpairedAssistantMsgIndices("grand"); len(unpaired) != 0 {
			t.Fatalf("expected 0 unpaired tool calls after cancel, got %v", unpaired)
		}
		// Turn attempt cancelled, sideband attempt STILL pending!
		if _, stillPending := ws[records.AttemptKey("req-turn-g", 1)]; stillPending {
			t.Fatalf("turn attempt should have been cancelled and evicted from workingSet")
		}
		sbAtt, ok := ws[records.AttemptKey("req-sb-g", 1)].(map[string]any)
		if !ok || strField(sbAtt, "status") != "pending" {
			t.Fatalf("sideband attempt MUST NOT be touched by cancel! got %v", sbAtt)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("verify cancel state: %v", err)
	}
}

// ==================== 8. conversation_terminate ====================

func TestTerminateStrictArgsRootGuardQuiesceChunkedBarrierAndIdempotent(t *testing.T) {
	// Strict parser: no trim, rejects unknown keys / empty string.
	_, err := ParseTerminateArgs(map[string]any{"targetId": ""})
	assertServiceErrorCode(t, err, "invalid-arguments", 400)
	_, err = ParseTerminateArgs(map[string]any{"targetId": "c1", "extra": true})
	assertServiceErrorCode(t, err, "invalid-arguments", 400)
	parsedTerm, err := ParseTerminateArgs(map[string]any{"targetId": " c1 "})
	if err != nil || parsedTerm.TargetID != " c1 " {
		t.Fatalf("ParseTerminateArgs MUST NOT trim targetId, got %+v err=%v", parsedTerm, err)
	}

	env := newCollabTestEnv(t, collabEnvOpts{})
	env.setMainActive("t-main")
	env.seedConversation("sub-root", "main", "worker", "persistent", records.LifecycleActive, "t-sub")
	env.seedConversation("sub-child", "sub-root", "worker", "persistent", records.LifecycleActive, "t-sc")

	// Root protection -> 409 cannot-close-root.
	_, err = ExecuteTerminate(t.Context(), env.core, env.wg, nil, "main", "", TerminateOptions{})
	assertServiceErrorCode(t, err, "cannot-close-root", 409)

	// Non-descendant -> 403 not-descendant.
	_, err = ExecuteTerminate(t.Context(), env.core, env.wg, nil, "sub-root", "sub-child", TerminateOptions{})
	assertServiceErrorCode(t, err, "not-descendant", 403)

	// Move foreground to sub-child (must reset back to main in Batch 1!)
	// AND create enough large pending-directive / call records to exceed 512 KiB so
	// CommitBoundedSettlementLocked exercises the chunked durable `subtree-close:sub-root` barrier!
	stamp := util.NowISO()
	tSub := "t-sub"
	bigBlob := strings.Repeat("Z", 120_000)
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		meta := cloneMap(st.Journal.WorkingSet()[records.SessionMetaKey].(map[string]any))
		meta["foregroundConversationId"] = "sub-child"

		changes := []storage.Change{
			{ID: records.SessionMetaKey, Value: meta},
			{
				ID: records.DelegationKey("del-otp-down"),
				Value: records.DelegationRecord{
					DelegationRef:           "del-otp-down",
					Kind:                    records.DelegationKindDelegate,
					DelegatorConversationID: "main",
					DelegatorTurnID:         "t-main",
					TargetConversationID:    "sub-root",
					TargetTurnID:            &tSub,
					Status:                  records.DelegationStatusRunning,
					CreatedAt:               stamp,
				},
			},
		}
		if _, err := env.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{}); err != nil {
			return err
		}
		// Add 6 running calls in individual commits (> 600 KiB total live workingSet payload)
		// so ExecuteTerminate exceeds 512 KiB and exercises the durable chunked `subtree-close` barrier!
		for i := range 6 {
			cref := fmt.Sprintf("cref-big-%d", i)
			if _, err := env.core.CommitWithTimelineLocked(st, []storage.Change{{
				ID: records.CallKey(cref),
				Value: records.CallRecord{
					CallRef:        cref,
					CallID:         "tc-" + cref,
					ConversationID: "sub-child",
					Name:           "read_data",
					RawArguments:   bigBlob,
					Prepared:       map[string]any{"data": bigBlob},
					Status:         "running",
					TurnID:         "t-sc",
					RequestID:      "req-sc",
				},
			}}, host.CommitOptions{}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("seed chunked terminate: %v", err)
	}
	if err := env.wg.TryInsertDelegationEdge("main", "sub-root", "del-otp-down"); err != nil {
		t.Fatalf("insert edge: %v", err)
	}

	// Simulate busy driver on sub-child that must be quiesced BEFORE settlement!
	var driverActive atomic.Bool
	driverActive.Store(true)
	var aborted []string
	var stoppedBG []string
	var mu sync.Mutex
	hooks := &CollaborationHost{
		IsDriverRunning: func(cid string) bool {
			return cid == "sub-child" && driverActive.Load()
		},
		AbortDriver: func(_ context.Context, cid string) error {
			mu.Lock()
			aborted = append(aborted, cid)
			mu.Unlock()
			driverActive.Store(false)
			return nil
		},
		StopBackgroundTasks: func(_ context.Context, cids []string) error {
			mu.Lock()
			stoppedBG = append(stoppedBG, cids...)
			mu.Unlock()
			return nil
		},
	}

	res1, err := ExecuteTerminate(t.Context(), env.core, env.wg, hooks, "sub-root", "main", TerminateOptions{})
	if err != nil {
		t.Fatalf("ExecuteTerminate 1: %v", err)
	}
	if res1.Lifecycle != "closed" || res1.ClosedSubtreeCount != 2 || res1.AlreadyClosed {
		t.Fatalf("unexpected res1: %+v", res1)
	}
	if len(aborted) != 1 || aborted[0] != "sub-child" {
		t.Fatalf("expected busy driver sub-child quiesced, got %v", aborted)
	}
	if len(stoppedBG) != 2 {
		t.Fatalf("expected StopBackgroundTasks for both subtree nodes, got %v", stoppedBG)
	}
	if env.wg.HasDelegationEdge("del-otp-down") {
		t.Fatalf("expected del-otp-down removed from waitGraph")
	}

	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		ws := st.Journal.WorkingSet()
		// Foreground MUST be reset back to main!
		if fg := env.core.ForegroundConversationIDLocked(st); fg != "main" {
			t.Fatalf("foregroundConversationId = %q, want main", fg)
		}
		// OTP DOWN delegation settled as "closed"!
		d := ws[records.DelegationKey("del-otp-down")].(map[string]any)
		if strField(d, "status") != "closed" {
			t.Fatalf("expected OTP DOWN status=closed, got %q", strField(d, "status"))
		}
		// Durable subtree-close:sub-root intent MUST have transitioned to completed (evicted from workingSet, readable via GetRecord)!
		intentRaw, err := st.Journal.GetRecord(records.SubtreeCloseKey("sub-root"))
		if err != nil || intentRaw == nil {
			t.Fatalf("expected chunked subtree-close:sub-root record persisted, got %v err=%v", intentRaw, err)
		}
		if strField(intentRaw.(map[string]any), "status") != string(records.SubtreeCloseCompleted) {
			t.Fatalf("expected subtree-close status=completed, got %v", intentRaw)
		}
		if len(records.ActiveSubtreeCloseRoots(ws)) != 0 {
			t.Fatalf("expected 0 active closing intents after terminate")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("verify post-terminate state: %v", err)
	}

	// Idempotent second call returns AlreadyClosed: true, ClosedSubtreeCount: 0!
	res2, err := ExecuteTerminate(t.Context(), env.core, env.wg, hooks, "sub-root", "main", TerminateOptions{})
	if err != nil {
		t.Fatalf("ExecuteTerminate 2: %v", err)
	}
	if !res2.AlreadyClosed || res2.ClosedSubtreeCount != 0 || res2.ClosedAt != res1.ClosedAt {
		t.Fatalf("expected idempotent alreadyClosed receipt, got %+v", res2)
	}
}

func TestP0_1_And_P2_3_SpawnPanicWhitespaceModelAndSendArgsErrors(t *testing.T) {
	// P2-3a: ValidateSpawnResolution rejects whitespace-only Model with 400 invalid-spawn-resolution.
	if err := ValidateSpawnResolution(&definitions.SpawnResolution{Model: "   "}); err == nil {
		t.Fatalf("expected invalid-spawn-resolution for whitespace-only model")
	} else {
		assertServiceErrorCode(t, err, "invalid-spawn-resolution", 400)
	}
	if err := ValidateSpawnResolution(&definitions.SpawnResolution{Model: ""}); err != nil {
		t.Fatalf("empty model means omitted/inherit and should pass, got %v", err)
	}

	// P2-3b: ParseSendArgs rejects non-string artifactRefs elements with 400 invalid-arguments,
	// and malformed artifactRef strings with 400 invalid-input (per conversation-delegation spec).
	_, err := ParseSendArgs(map[string]any{
		"targetId":     "c1",
		"content":      "hello",
		"artifactRefs": []any{12345},
	})
	assertServiceErrorCode(t, err, "invalid-arguments", 400)

	_, err = ParseSendArgs(map[string]any{
		"targetId":     "c1",
		"content":      "hello",
		"artifactRefs": []any{"not-a-valid-artifact-ref"},
	})
	assertServiceErrorCode(t, err, "invalid-input", 400)

	// P0-1: Panicking ResolveSpawnFn translates into spawn-resolution-failed error and releases spawn reservation!
	var shouldPanic atomic.Bool
	shouldPanic.Store(true)
	env := newCollabTestEnv(t, collabEnvOpts{
		maxOpenChildren: 1,
		resolveSpawn: func(_ context.Context, _ definitions.SpawnResolveContext) (*definitions.SpawnResolution, error) {
			if shouldPanic.Load() {
				panic("boom-resolve-spawn")
			}
			return &definitions.SpawnResolution{}, nil
		},
	})
	env.seedConversation("main-active", "", "root", "persistent", records.LifecycleActive, "t-root")
	// Use main as active parent for spawn.
	if err := env.core.WithState(t.Context(), func(st *host.SessionState) error {
		mainConv := st.GetConversation("main")
		mainConv["lifecycle"] = string(records.LifecycleActive)
		mainConv["activeTurnId"] = "t-main"
		_, err := env.core.CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.ConversationKey("main"), Value: mainConv},
		}, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("activate main: %v", err)
	}

	_, err = ExecuteSpawn(t.Context(), env.core, env.wg, nil, "main", "t-main", "call-sp-panic", SpawnArgs{
		ConversationID: "child-1",
		ProfileID:      "worker",
	})
	assertServiceErrorCode(t, err, "spawn-resolution-failed", 500)

	// Because reservation was released cleanly on panic, spawning the single allowed slot now succeeds!
	shouldPanic.Store(false)
	spawnRes, err := ExecuteSpawn(t.Context(), env.core, env.wg, nil, "main", "t-main", "call-sp-ok", SpawnArgs{
		ConversationID: "child-1",
		ProfileID:      "worker",
	})
	if err != nil {
		t.Fatalf("expected follow-up spawn to succeed after panic released reservation, got %v", err)
	}
	if spawnRes.ConversationID != "child-1" {
		t.Fatalf("unexpected spawn result: %+v", spawnRes)
	}
}

// ==================== Wave 2B Verified Fixes ====================

func TestApplyBindingBehaviorsCanonicalAndLegacyTypes(t *testing.T) {
	env := newCollabTestEnv(t, collabEnvOpts{})
	prof := env.snap.ProfileMap["worker"]
	providers := env.snap.ProviderMap

	base := map[string]any{
		"model":             "p/m1",
		"effort":            "medium",
		"maxOutputTokens":   uint64(2048),
		"instructionPreset": "strict",
		"settlePreset":      "goal",
		"tools":             []string{"read_data"},
		"allowAskUser":      true,
		"loadedSkills":      []string{"sk_a"},
		"turnDurationMs":    uint64(30_000),
	}

	// 1. Canonical types emitted by execution.ReducedBehaviorSet.ToBehaviors():
	//    model (m1 -> m2 clears incompatible "medium" effort to nil), instructions (custom deletes preset),
	//    settlePolicy (preset: nil preserves EXPLICIT nil!), skills ([]any deep-cloned),
	//    timeout (turnDurationMs: nil preserves EXPLICIT nil!), tools (nil deletes), allowAskUser (false).
	out1 := ApplyBindingBehaviors(base, []map[string]any{
		{"type": "model", "model": "p/m2"},
		{"type": "instructions", "instructions": "custom prompt"},
		{"type": "settlePolicy", "preset": nil},
		{"type": "skills", "skills": []any{"sk_a", "sk_b"}},
		{"type": "timeout", "turnDurationMs": nil},
		{"type": "tools", "tools": nil},
		{"type": "allowAskUser", "allowAskUser": false},
	}, prof, providers)

	if strField(out1, "model") != "p/m2" {
		t.Fatalf("expected model=p/m2, got %v", out1["model"])
	}
	if effVal, hasEff := out1["effort"]; !hasEff || effVal != nil {
		t.Fatalf("expected cross-model incompatible effort cleared to explicit nil, got present=%v val=%#v", hasEff, effVal)
	}
	if _, hasPreset := out1["instructionPreset"]; hasPreset {
		t.Fatalf("expected custom instructions to delete instructionPreset, got %v", out1["instructionPreset"])
	}
	if strField(out1, "instructions") != "custom prompt" {
		t.Fatalf("expected instructions='custom prompt', got %v", out1["instructions"])
	}
	if spVal, hasSP := out1["settlePreset"]; !hasSP || spVal != nil {
		t.Fatalf("settlePolicy(preset:nil) MUST store explicit settlePreset=nil (not delete), got present=%v val=%#v", hasSP, spVal)
	}
	if tdVal, hasTD := out1["turnDurationMs"]; !hasTD || tdVal != nil {
		t.Fatalf("timeout(turnDurationMs:nil) MUST store explicit turnDurationMs=nil (not delete), got present=%v val=%#v", hasTD, tdVal)
	}
	if _, hasTools := out1["tools"]; hasTools {
		t.Fatalf("tools(nil) should delete tools key, got %v", out1["tools"])
	}
	if allow, _ := out1["allowAskUser"].(bool); allow {
		t.Fatalf("expected allowAskUser=false")
	}
	if skills := extractStringSlice(out1["loadedSkills"]); !slices.Equal(skills, []string{"sk_a", "sk_b"}) {
		t.Fatalf("expected loadedSkills=[sk_a sk_b], got %v", skills)
	}

	// 2. Canonical instructions(preset) deletes custom instructions; instructions(preset:nil) clears preset;
	//    settlePolicy(preset:string), timeout(turnDurationMs:uint), skills([]string{}) & maxOutputTokens(nil).
	out2 := ApplyBindingBehaviors(out1, []map[string]any{
		{"type": "instructions", "preset": "strict"},
		{"type": "settlePolicy", "preset": "audit"},
		{"type": "timeout", "turnDurationMs": uint64(45_000)},
		{"type": "skills", "skills": []string{}},
		{"type": "effort", "effort": "high"},
		{"type": "maxOutputTokens", "maxOutputTokens": nil},
	}, prof, providers)

	if strField(out2, "instructionPreset") != "strict" {
		t.Fatalf("expected instructionPreset=strict, got %v", out2["instructionPreset"])
	}
	if _, hasInst := out2["instructions"]; hasInst {
		t.Fatalf("expected instructionPreset to delete custom instructions, got %v", out2["instructions"])
	}
	if strField(out2, "settlePreset") != "audit" {
		t.Fatalf("expected settlePreset=audit, got %v", out2["settlePreset"])
	}
	if td, ok := util.ParseSafeNonNegInt(out2["turnDurationMs"]); !ok || td != 45_000 {
		t.Fatalf("expected turnDurationMs=45000, got %v", out2["turnDurationMs"])
	}
	if skills, ok := out2["loadedSkills"].([]string); !ok || len(skills) != 0 {
		t.Fatalf("expected empty non-nil []string loadedSkills, got %#v", out2["loadedSkills"])
	}
	if strField(out2, "effort") != "high" {
		t.Fatalf("expected effort=high, got %v", out2["effort"])
	}
	if _, hasMax := out2["maxOutputTokens"]; hasMax {
		t.Fatalf("expected maxOutputTokens deleted when profile has no cap, got %v", out2["maxOutputTokens"])
	}

	// 3. Clearing instructions preset / custom instructions via canonical nil + legacy alias parity.
	out3 := ApplyBindingBehaviors(out2, []map[string]any{
		{"type": "instructions", "preset": nil},
		{"type": "settlePreset", "preset": nil},
		{"type": "turnDurationMs", "turnDurationMs": nil},
	}, prof, providers)
	if _, hasPreset := out3["instructionPreset"]; hasPreset {
		t.Fatalf("expected instructions(preset:nil) to delete instructionPreset")
	}
	if spVal, hasSP := out3["settlePreset"]; !hasSP || spVal != nil {
		t.Fatalf("legacy settlePreset(preset:nil) MUST preserve explicit nil, got present=%v val=%#v", hasSP, spVal)
	}
	if tdVal, hasTD := out3["turnDurationMs"]; !hasTD || tdVal != nil {
		t.Fatalf("legacy turnDurationMs(nil) MUST preserve explicit nil, got present=%v val=%#v", hasTD, tdVal)
	}
}

func TestPrepareConversationLockedMaxDepthCeiling(t *testing.T) {
	env := newCollabTestEnv(t, collabEnvOpts{maxDepth: 3, maxOpenChildren: 8})

	err := env.core.WithState(t.Context(), func(st *host.SessionState) error {
		// Root main: depth=0, remainingDepth=3, maxDepthCeiling=3.
		// Child c1 (worker, ownMaxDepth=2): depth=1, remainingDepth=2, maxDepthCeiling=min(3, 1+2)=3.
		c1, err := PrepareConversationLocked(st, CreateConversationOptions{
			ConversationID: "c1",
			ParentID:       "main",
			ProfileID:      "worker",
		}, true, nil, nil)
		if err != nil {
			return fmt.Errorf("prepare c1: %w", err)
		}
		if d, _ := util.ParseSafeNonNegInt(c1["depth"]); d != 1 {
			t.Fatalf("c1 depth=%d, want 1", d)
		}
		if r, _ := util.ParseSafeNonNegInt(c1["remainingDepth"]); r != 2 {
			t.Fatalf("c1 remainingDepth=%d, want 2", r)
		}
		if ceil, _ := util.ParseSafeNonNegInt(c1["maxDepthCeiling"]); ceil != 3 {
			t.Fatalf("c1 maxDepthCeiling=%d, want 3 (min(parentCeiling=3, depth+rem=3))", ceil)
		}
		if _, err := env.core.CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.ConversationKey("c1"), Value: c1},
		}, host.CommitOptions{}); err != nil {
			return err
		}

		// Grandchild c2 under c1 (worker, ownMaxDepth=2): depth=2, remainingDepth=1, maxDepthCeiling=min(3, 2+1)=3.
		c2, err := PrepareConversationLocked(st, CreateConversationOptions{
			ConversationID: "c2",
			ParentID:       "c1",
			ProfileID:      "worker",
		}, true, nil, nil)
		if err != nil {
			return fmt.Errorf("prepare c2: %w", err)
		}
		if d, _ := util.ParseSafeNonNegInt(c2["depth"]); d != 2 {
			t.Fatalf("c2 depth=%d, want 2", d)
		}
		if r, _ := util.ParseSafeNonNegInt(c2["remainingDepth"]); r != 1 {
			t.Fatalf("c2 remainingDepth=%d, want 1", r)
		}
		if ceil, _ := util.ParseSafeNonNegInt(c2["maxDepthCeiling"]); ceil != 3 {
			t.Fatalf("c2 maxDepthCeiling=%d, want 3 (NOT raw remainingDepth=1!)", ceil)
		}

		// Capped child under main with remainingDepthCap=0: depth=1, remainingDepth=0, maxDepthCeiling=min(3, 1+0)=1.
		zeroCap := uint64(0)
		cCap, err := PrepareConversationLocked(st, CreateConversationOptions{
			ConversationID: "c-cap",
			ParentID:       "main",
			ProfileID:      "worker",
		}, true, &zeroCap, nil)
		if err != nil {
			return fmt.Errorf("prepare c-cap: %w", err)
		}
		if ceil, _ := util.ParseSafeNonNegInt(cCap["maxDepthCeiling"]); ceil != 1 {
			t.Fatalf("c-cap maxDepthCeiling=%d, want 1 (min(3, 1+0))", ceil)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("TestPrepareConversationLockedMaxDepthCeiling: %v", err)
	}
}

func TestConfigureWave2BQueueProjectionUnwindDrainAndIdleFolding(t *testing.T) {
	env := newCollabTestEnv(t, collabEnvOpts{maxOpenChildren: 12})
	env.seedConversation("c-act", "main", "worker", "persistent", records.LifecycleActive, "t-act")
	env.seedConversation("c-unwind-idle", "main", "worker", "persistent", records.LifecycleIdle, "")
	env.seedConversation("c-idle-backlog", "main", "worker", "persistent", records.LifecycleIdle, "")
	env.seedConversation("c-idle-fold", "main", "worker", "persistent", records.LifecycleIdle, "")

	stamp := util.NowISO()

	// 1. Active queue projection: interrupt BEFORE steer priority + delta behaviors (NOT blind nextBinding clobber!),
	//    and persisted pdRec carries BOTH top-level "behaviors" and "reduced.behaviors".
	err := env.core.WithState(t.Context(), func(st *host.SessionState) error {
		_, err := env.core.CommitWithTimelineLocked(st, []storage.Change{
			{
				// Earlier steer (seq 1) with stale nextBinding referencing p/m1 + effort high!
				ID: records.PendingDirectiveKey("c-act", "pd-steer-1"),
				Value: map[string]any{
					"requestId":      "pd-steer-1",
					"conversationId": "c-act",
					"control":        "steer",
					"status":         string(records.PendingDirectiveQueued),
					"order":          uint64(1),
					"sequence":       uint64(1),
					"behaviors":      []any{map[string]any{"type": "effort", "effort": "high"}},
					"nextBinding":    map[string]any{"model": "p/m1", "effort": "high"},
					"createdAt":      stamp,
				},
			},
			{
				// Later interrupt (seq 2) switching model to p/m2!
				// Because interrupt runs BEFORE steer, effective projected binding is (model: p/m2, effort: high)!
				ID: records.PendingDirectiveKey("c-act", "pd-int-2"),
				Value: map[string]any{
					"requestId":      "pd-int-2",
					"conversationId": "c-act",
					"control":        "interrupt",
					"status":         string(records.PendingDirectiveQueued),
					"order":          uint64(2),
					"sequence":       uint64(2),
					"behaviors":      []any{map[string]any{"type": "model", "model": "p/m2"}},
					"nextBinding":    map[string]any{"model": "p/m2"},
					"createdAt":      stamp,
				},
			},
		}, host.CommitOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("seed active queue: %v", err)
	}

	// Patch ONLY maxOutputTokens -> projected model MUST be p/m2 (from interrupt) and effort MUST be high (from steer)!
	resAct, err := ExecuteConfigure(t.Context(), env.core, nil, "c-act", definitions.ConversationConfigurePatch{
		MaxOutputTokens: definitions.Set(uint64(4096)),
	}, "")
	if err != nil {
		t.Fatalf("ExecuteConfigure active: %v", err)
	}
	if resAct.Applied != "queued" || resAct.Model != "p/m2" || resAct.Effort != "high" {
		t.Fatalf("expected interrupt-before-steer delta projection (model=p/m2, effort=high), got %+v", resAct)
	}
	// Verify newly queued active steer pdRec persisted top-level "behaviors" as well as "reduced.behaviors"!
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		pds := LoadQueuedPendingDirectives(st.Journal.WorkingSet(), "c-act")
		var cfgPD map[string]any
		for _, pd := range pds {
			if id := strField(pd, "requestId"); id != "pd-steer-1" && id != "pd-int-2" {
				cfgPD = pd
			}
		}
		if cfgPD == nil {
			t.Fatalf("expected newly queued configure pending-directive on c-act")
		}
		if top := extractBehaviorList(cfgPD["behaviors"]); len(top) != 1 || strField(top[0], "type") != "maxOutputTokens" {
			t.Fatalf("expected top-level behaviors persisted on active steer pdRec, got %#v", cfgPD["behaviors"])
		}
		return nil
	})
	if err != nil {
		t.Fatalf("verify active pdRec: %v", err)
	}

	// 2. Idle unwinding driver wait: when lifecycle == idle && driverRunning == true, ExecuteConfigure
	//    MUST wait unlocked via WaitDriverStopped before retrying and applying immediately!
	var unwinding atomic.Bool
	unwinding.Store(true)
	var waitCalls atomic.Int32
	unwindHooks := &CollaborationHost{
		IsDriverRunning: func(cid string) bool {
			return cid == "c-unwind-idle" && unwinding.Load()
		},
		WaitDriverStopped: func(_ context.Context, cid string) error {
			if cid == "c-unwind-idle" {
				waitCalls.Add(1)
				unwinding.Store(false)
			}
			return nil
		},
	}
	resUnwind, err := ExecuteConfigure(t.Context(), env.core, unwindHooks, "c-unwind-idle", definitions.ConversationConfigurePatch{
		Model: "p/m2",
	}, "")
	if err != nil {
		t.Fatalf("ExecuteConfigure idle unwind: %v", err)
	}
	if waitCalls.Load() != 1 || resUnwind.Applied != "immediate" || resUnwind.Lifecycle != "idle" || resUnwind.Model != "p/m2" {
		t.Fatalf("expected WaitDriverStopped called once then immediate idle apply, got waits=%d res=%+v", waitCalls.Load(), resUnwind)
	}

	// 3. Idle backlog with top-level-behaviors message directive: queues config followUp with top-level "behaviors"
	//    AND schedules ScheduleDrain strictly unlocked!
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		_, err := env.core.CommitWithTimelineLocked(st, []storage.Change{{
			ID: records.PendingDirectiveKey("c-idle-backlog", "pd-msg-top"),
			Value: map[string]any{
				"requestId":      "pd-msg-top",
				"conversationId": "c-idle-backlog",
				"control":        "followUp",
				"status":         string(records.PendingDirectiveQueued),
				"order":          uint64(1),
				"sequence":       uint64(1),
				// Top-level behaviors ONLY (as written by execution/driver_control.go), no "reduced"!
				"behaviors": []any{map[string]any{"type": "message", "content": "queued hello"}},
				"createdAt": stamp,
			},
		}}, host.CommitOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("seed idle backlog: %v", err)
	}
	var drainedCIDs []string
	drainHooks := &CollaborationHost{
		ScheduleDrain: func(cid string) { drainedCIDs = append(drainedCIDs, cid) },
	}
	resBacklog, err := ExecuteConfigure(t.Context(), env.core, drainHooks, "c-idle-backlog", definitions.ConversationConfigurePatch{
		Model: "p/m2",
	}, "")
	if err != nil {
		t.Fatalf("ExecuteConfigure idle backlog: %v", err)
	}
	if resBacklog.Applied != "queued" || len(drainedCIDs) != 1 || drainedCIDs[0] != "c-idle-backlog" {
		t.Fatalf("expected queued followUp + ScheduleDrain(c-idle-backlog), got res=%+v drained=%v", resBacklog, drainedCIDs)
	}
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		pds := LoadQueuedPendingDirectives(st.Journal.WorkingSet(), "c-idle-backlog")
		if len(pds) != 2 {
			t.Fatalf("expected 2 queued directives on c-idle-backlog, got %d", len(pds))
		}
		if top := extractBehaviorList(pds[1]["behaviors"]); len(top) != 1 || strField(top[0], "type") != "model" {
			t.Fatalf("expected top-level behaviors persisted on idle followUp pdRec, got %#v", pds[1]["behaviors"])
		}
		return nil
	})
	if err != nil {
		t.Fatalf("verify idle followUp pdRec: %v", err)
	}

	// 4. Idle FIFO folding: replays delta behaviors + bindingFallback (NOT stale nextBinding clobber),
	//    reads maxSessionTokens from BOTH behaviors and nextMaxSessionTokens, and syncs BOTH
	//    session:meta.limitOverrides["maxSessionTokens"] AND st.LimitOverrides["maxSessionTokens"]!
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		_, err := env.core.CommitWithTimelineLocked(st, []storage.Change{
			{
				ID: records.PendingDirectiveKey("c-idle-fold", "pd-f1"),
				Value: map[string]any{
					"requestId":      "pd-f1",
					"conversationId": "c-idle-fold",
					"control":        "followUp",
					"status":         string(records.PendingDirectiveQueued),
					"order":          uint64(1),
					"sequence":       uint64(1),
					"behaviors": []any{
						map[string]any{"type": "model", "model": "p/m2"},
						map[string]any{"type": "maxSessionTokens", "maxSessionTokens": uint64(7777)},
					},
					"createdAt": stamp,
				},
			},
			{
				ID: records.PendingDirectiveKey("c-idle-fold", "pd-f2"),
				Value: map[string]any{
					"requestId":      "pd-f2",
					"conversationId": "c-idle-fold",
					"control":        "followUp",
					"status":         string(records.PendingDirectiveQueued),
					"order":          uint64(2),
					"sequence":       uint64(2),
					"behaviors":      []any{map[string]any{"type": "effort", "effort": "high"}},
					// Deliberately stale nextBinding claiming model=p/m1: delta replay MUST keep model=p/m2!
					"nextBinding": map[string]any{"model": "p/m1", "effort": "high"},
					"createdAt":   stamp,
				},
			},
		}, host.CommitOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("seed idle fold: %v", err)
	}
	resFold, err := ExecuteConfigure(t.Context(), env.core, nil, "c-idle-fold", definitions.ConversationConfigurePatch{
		MaxOutputTokens: definitions.Set(uint64(2048)),
	}, "")
	if err != nil {
		t.Fatalf("ExecuteConfigure idle fold: %v", err)
	}
	if resFold.Applied != "immediate" || resFold.Model != "p/m2" || resFold.Effort != "high" {
		t.Fatalf("expected delta fold keeping model=p/m2 + effort=high, got %+v", resFold)
	}
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		meta := st.Journal.WorkingSet()[records.SessionMetaKey].(map[string]any)
		if n, ok := util.ParseSafeNonNegInt(meta["maxSessionTokens"]); !ok || n != 7777 {
			t.Fatalf("expected session:meta.maxSessionTokens=7777, got %v", meta["maxSessionTokens"])
		}
		lo := meta["limitOverrides"].(map[string]any)
		if n, ok := util.ParseSafeNonNegInt(lo["maxSessionTokens"]); !ok || n != 7777 {
			t.Fatalf("expected session:meta.limitOverrides.maxSessionTokens=7777, got %v", lo["maxSessionTokens"])
		}
		if st.LimitOverrides["maxSessionTokens"] == nil || *st.LimitOverrides["maxSessionTokens"] != 7777 {
			t.Fatalf("expected st.LimitOverrides[maxSessionTokens]=7777, got %v", st.LimitOverrides["maxSessionTokens"])
		}
		return nil
	})
	if err != nil {
		t.Fatalf("verify idle fold maxSessionTokens sync: %v", err)
	}
}

func TestAskInheritsToolsAndRejectsNullOptionals(t *testing.T) {
	// Explicit JSON null on non-nullable optional fields model/effort -> 400 invalid-arguments.
	for _, field := range []string{"model", "effort"} {
		_, err := ParseAskArgs(map[string]any{
			"targetId": "c-open",
			"question": "status?",
			field:      nil,
		})
		assertServiceErrorCode(t, err, "invalid-arguments", 400)
	}

	env := newCollabTestEnv(t, collabEnvOpts{})
	env.setMainActive("t-main")
	env.seedConversation("c-open", "main", "worker", "persistent", records.LifecycleIdle, "")

	args, err := ParseAskArgs(map[string]any{
		"targetId": "c-open",
		"question": "what tools are mounted?",
	})
	if err != nil {
		t.Fatalf("ParseAskArgs: %v", err)
	}
	if _, err := ExecuteAsk(t.Context(), env.core, env.wg, "main", args, nil); err != nil {
		t.Fatalf("ExecuteAsk: %v", err)
	}

	env.proto.mu.Lock()
	defer env.proto.mu.Unlock()
	if len(env.proto.requests) == 0 {
		t.Fatalf("expected at least 1 model request from ExecuteAsk")
	}
	req := env.proto.requests[len(env.proto.requests)-1]
	if len(req.Tools) == 0 || req.ToolChoice != "none" {
		t.Fatalf("ExecuteAsk MUST use SidebandToolsInherit (non-empty Tools + tool_choice=none), got tools=%d toolChoice=%q", len(req.Tools), req.ToolChoice)
	}
}

func TestObserveDeferObservedCommitNullArgsAndActiveHeadlineJSON(t *testing.T) {
	// 1. ParseObserveArgs rejects explicit JSON null for non-nullable optional fields.
	for _, field := range []string{"conversationIds", "wait", "timeoutMs"} {
		_, err := ParseObserveArgs(map[string]any{field: nil})
		assertServiceErrorCode(t, err, "invalid-arguments", 400)
	}

	// 2. ObserveItem JSON marshaling:
	//    - No TaskBoard -> omits activeHeadline AND taskBoard;
	//    - Visible TaskBoard with NO in_progress item -> includes "activeHeadline": null!
	//    - Visible TaskBoard WITH in_progress item -> includes "activeHeadline": "<title>".
	env := newCollabTestEnv(t, collabEnvOpts{})
	env.setMainActive("t-main")
	env.seedConversation("c-noboard", "main", "worker", "persistent", records.LifecycleIdle, "")
	env.seedConversation("c-pending-board", "main", "worker", "persistent", records.LifecycleIdle, "")
	env.seedConversation("c-active-board", "main", "worker", "persistent", records.LifecycleIdle, "")

	stamp := util.NowISO()
	err := env.core.WithState(t.Context(), func(st *host.SessionState) error {
		bPend, err := taskboard.BuildInitialTaskBoard("c-pending-board", []map[string]any{
			{"id": "k1", "title": "Not started yet", "status": "pending"},
		}, 10, st.Journal.Seq()+1, stamp)
		if err != nil {
			return err
		}
		bAct, err := taskboard.BuildInitialTaskBoard("c-active-board", []map[string]any{
			{"id": "k1", "title": "Active task", "status": "in_progress"},
		}, 10, st.Journal.Seq()+1, stamp)
		if err != nil {
			return err
		}
		_, err = env.core.CommitWithTimelineLocked(st, []storage.Change{
			taskboard.BoardChange(bPend),
			taskboard.BoardChange(bAct),
		}, host.CommitOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("seed boards: %v", err)
	}

	resSnap, err := ExecuteObserve(t.Context(), env.core, env.wg, ObserveOptions{
		CallerID: "main",
	}, ObserveArgs{
		ConversationIDs: []string{"c-noboard", "c-pending-board", "c-active-board"},
		Wait:            false,
	})
	if err != nil {
		t.Fatalf("ExecuteObserve boards: %v", err)
	}
	rawBytes, err := util.MarshalNoEscape(resSnap)
	if err != nil {
		t.Fatalf("marshal ObserveResult: %v", err)
	}
	var decoded struct {
		Conversations []map[string]any `json:"conversations"`
	}
	if err := json.Unmarshal(rawBytes, &decoded); err != nil {
		t.Fatalf("unmarshal ObserveResult: %v", err)
	}
	byID := make(map[string]map[string]any, len(decoded.Conversations))
	for _, c := range decoded.Conversations {
		byID[strField(c, "conversationId")] = c
	}
	if _, hasAH := byID["c-noboard"]["activeHeadline"]; hasAH {
		t.Fatalf("expected activeHeadline omitted when no task board visible, got %#v", byID["c-noboard"])
	}
	if _, hasTB := byID["c-noboard"]["taskBoard"]; hasTB {
		t.Fatalf("expected taskBoard omitted when no task board visible")
	}
	if ahVal, hasAH := byID["c-pending-board"]["activeHeadline"]; !hasAH || ahVal != nil {
		t.Fatalf("expected explicit activeHeadline: null when visible board has no in_progress item, got present=%v val=%#v", hasAH, ahVal)
	}
	if ahVal, _ := byID["c-active-board"]["activeHeadline"].(string); ahVal != "Active task" {
		t.Fatalf("expected activeHeadline='Active task', got %#v", byID["c-active-board"]["activeHeadline"])
	}

	// 3. DeferObservedCommit: true returns ObservedChanges WITHOUT committing observedByDelegator prematurely!
	env.seedConversation("c-del-done", "main", "worker", "persistent", records.LifecycleIdle, "")
	tDone := "t-done-defer"
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		_, err := env.core.CommitWithTimelineLocked(st, []storage.Change{
			{
				ID: records.TurnKey("c-del-done", tDone),
				Value: records.TurnRecord{
					TurnID:         tDone,
					ConversationID: "c-del-done",
					RequestID:      "req-done",
					BranchID:       "b1",
					Status:         "completed",
					StartedAt:      stamp,
					FinishedAt:     stamp,
					CreatedAt:      stamp,
				},
			},
			{
				ID: records.DelegationKey("del-defer-1"),
				Value: records.DelegationRecord{
					DelegationRef:           "del-defer-1",
					Kind:                    records.DelegationKindDelegate,
					DelegatorConversationID: "main",
					DelegatorTurnID:         "t-main",
					TargetConversationID:    "c-del-done",
					TargetTurnID:            &tDone,
					Status:                  records.DelegationStatusCompleted,
					CreatedAt:               stamp,
					SettledAt:               &stamp,
				},
			},
		}, host.CommitOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("seed deferred delegation: %v", err)
	}

	// Immediate snapshot with DeferObservedCommit=true.
	resDeferImm, err := ExecuteObserve(t.Context(), env.core, env.wg, ObserveOptions{
		CallerID:            "main",
		CallerTurnID:        "t-main",
		DeferObservedCommit: true,
	}, ObserveArgs{
		ConversationIDs: []string{"c-del-done"},
		Wait:            false,
	})
	if err != nil {
		t.Fatalf("ExecuteObserve deferred immediate: %v", err)
	}
	if len(resDeferImm.ObservedChanges) != 1 || resDeferImm.ObservedChanges[0].ID != records.DelegationKey("del-defer-1") {
		t.Fatalf("expected 1 deferred ObservedChange for del-defer-1, got %+v", resDeferImm.ObservedChanges)
	}
	// Verify journal still has observedByDelegator == false (not prematurely committed)!
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		d := st.Journal.WorkingSet()[records.DelegationKey("del-defer-1")].(map[string]any)
		if obs, _ := d["observedByDelegator"].(bool); obs {
			t.Fatalf("DeferObservedCommit=true MUST NOT commit observedByDelegator prematurely!")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("verify deferred immediate: %v", err)
	}

	// Wait path with DeferObservedCommit=true.
	resDeferWait, err := ExecuteObserve(t.Context(), env.core, env.wg, ObserveOptions{
		CallerID:            "main",
		CallerTurnID:        "t-main",
		DeferObservedCommit: true,
	}, ObserveArgs{
		ConversationIDs: []string{"c-del-done"},
		Wait:            true,
		TimeoutMS:       1_000,
	})
	if err != nil {
		t.Fatalf("ExecuteObserve deferred wait: %v", err)
	}
	if resDeferWait.Reason != ObserveReasonSettled || len(resDeferWait.ObservedChanges) != 1 {
		t.Fatalf("expected settled with 1 deferred ObservedChange, got reason=%q changes=%d", resDeferWait.Reason, len(resDeferWait.ObservedChanges))
	}
	err = env.core.WithState(t.Context(), func(st *host.SessionState) error {
		d := st.Journal.WorkingSet()[records.DelegationKey("del-defer-1")].(map[string]any)
		if obs, _ := d["observedByDelegator"].(bool); obs {
			t.Fatalf("DeferObservedCommit=true on wait path MUST NOT commit observedByDelegator prematurely!")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("verify deferred wait: %v", err)
	}
}

func TestSpawnSessionClosedParentFallbackAndTaskBoardDisabled(t *testing.T) {
	// 1. Session closed while ResolveSpawn runs unlocked -> MUST return 503 session-closed (NOT 499 cancelled)!
	startedResolve := make(chan struct{})
	envClose := newCollabTestEnv(t, collabEnvOpts{
		resolveSpawn: func(ctx context.Context, _ definitions.SpawnResolveContext) (*definitions.SpawnResolution, error) {
			close(startedResolve)
			<-ctx.Done()
			return nil, ctx.Err()
		},
	})
	envClose.setMainActive("t-main-close")

	errCh := make(chan error, 1)
	go func() {
		_, err := ExecuteSpawn(t.Context(), envClose.core, envClose.wg, nil, "main", "t-main-close", "call-sp-close", SpawnArgs{
			ConversationID: "child-closed-race",
			ProfileID:      "worker",
		})
		errCh <- err
	}()
	<-startedResolve
	envClose.core.FinalizeClosed()
	raceErr := <-errCh
	assertServiceErrorCode(t, raceErr, "session-closed", 503)

	// 2. Parent's persisted activeBinding became stale after updateSurface (retired model + unsupported effort):
	//    ResolveSpawn MUST receive fallback-resolved live ParentModel & ParentEffort!
	var observedParentModel string
	var observedParentEffort string
	envFB := newCollabTestEnv(t, collabEnvOpts{
		resolveSpawn: func(_ context.Context, spawnCtx definitions.SpawnResolveContext) (*definitions.SpawnResolution, error) {
			observedParentModel = spawnCtx.ParentModel
			observedParentEffort = spawnCtx.ParentEffort
			return nil, nil
		},
	})
	envFB.setMainActive("t-main-fb")
	err := envFB.core.WithState(t.Context(), func(st *host.SessionState) error {
		mainConv := cloneMap(st.GetConversation("main"))
		mainConv["activeBinding"] = map[string]any{
			"model":        "p/retired-model",
			"effort":       "max",
			"allowAskUser": false,
			"loadedSkills": []string{"sk_a"},
		}
		_, err := envFB.core.CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.ConversationKey("main"), Value: mainConv},
		}, host.CommitOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("seed stale parent binding: %v", err)
	}
	if _, err := ExecuteSpawn(t.Context(), envFB.core, envFB.wg, nil, "main", "t-main-fb", "call-sp-fb", SpawnArgs{
		ConversationID: "child-fb",
		ProfileID:      "worker",
	}); err != nil {
		t.Fatalf("ExecuteSpawn with stale parent binding: %v", err)
	}
	// Root profile default model is p/m1 (no DefaultEffort -> empty fallback effort).
	if observedParentModel != "p/m1" || observedParentEffort != "" {
		t.Fatalf("expected fallback ParentModel=p/m1 ParentEffort='', got model=%q effort=%q", observedParentModel, observedParentEffort)
	}

	// 3. TaskBoard-disabled child profile (`ephemeral_worker` has TaskBoard == nil) with non-empty
	//    initialTasks from ResolveSpawn -> MUST reject with 400 invalid-input (task-board-disabled)!
	envNoTB := newCollabTestEnv(t, collabEnvOpts{
		resolveSpawn: func(_ context.Context, _ definitions.SpawnResolveContext) (*definitions.SpawnResolution, error) {
			return &definitions.SpawnResolution{
				InitialTasks: []map[string]any{
					{"id": "t1", "title": "Should be rejected", "status": "pending"},
				},
			}, nil
		},
	})
	envNoTB.setMainActive("t-main-notb")
	_, err = ExecuteSpawn(t.Context(), envNoTB.core, envNoTB.wg, nil, "main", "t-main-notb", "call-sp-notb", SpawnArgs{
		ConversationID: "child-notb",
		ProfileID:      "ephemeral_worker",
	})
	seNoTB := assertServiceErrorCode(t, err, "invalid-input", 400)
	if seNoTB.Details["field"] != "initialTasks" || seNoTB.Details["reason"] != "task-board-disabled" {
		t.Fatalf("expected field=initialTasks reason=task-board-disabled, got %v", seNoTB.Details)
	}
	// Confirm neither conversation nor task board was persisted!
	_ = envNoTB.core.WithState(t.Context(), func(st *host.SessionState) error {
		if st.GetConversation("child-notb") != nil {
			t.Fatalf("task-board-disabled rejection must not persist child conversation")
		}
		if b, _ := taskboard.LoadBoardFromMap(st.Journal.WorkingSet(), "child-notb"); b != nil {
			t.Fatalf("task-board-disabled rejection must not persist task board")
		}
		return nil
	})
}

func TestActiveSubtreeReparentBlocksPrepareAndSpawnAndCancelUsesPersistedReplay(t *testing.T) {
	ctx := t.Context()

	// 1. Active `subtree-reparent:*` barrier MUST reject both PrepareConversationLocked and ExecuteSpawn
	//    with `409 invalid-reparent { conversationId: parentID, reason: "reparent-recovery-pending" }`.
	env := newCollabTestEnv(t, collabEnvOpts{})
	env.setMainActive("t-main-rep")
	if err := env.core.WithState(ctx, func(st *host.SessionState) error {
		_, err := env.core.CommitWithTimelineLocked(st, []storage.Change{{
			ID: records.SubtreeReparentKey("child-x"),
			Value: records.SubtreeReparentRecord{
				TargetID:          "child-x",
				NewParentID:       "main",
				NewDepth:          1,
				NewRemainingDepth: 1,
				Status:            records.SubtreeReparentReparenting,
				UpdatedAt:         util.NowISO(),
			},
		}}, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("seed active subtree-reparent: %v", err)
	}

	_ = env.core.WithState(ctx, func(st *host.SessionState) error {
		_, err := PrepareConversationLocked(st, CreateConversationOptions{
			ConversationID: "blocked-create",
			ParentID:       "main",
			ProfileID:      "worker",
		}, false, nil, nil)
		se := assertServiceErrorCode(t, err, "invalid-reparent", 409)
		if se.Details["conversationId"] != "main" || se.Details["reason"] != "reparent-recovery-pending" {
			t.Fatalf("unexpected PrepareConversationLocked details: %#v", se.Details)
		}
		return nil
	})

	_, spawnErr := ExecuteSpawn(ctx, env.core, env.wg, nil, "main", "t-main-rep", "call-sp-rep", SpawnArgs{
		ConversationID: "blocked-spawn",
		ProfileID:      "worker",
	})
	seSp := assertServiceErrorCode(t, spawnErr, "invalid-reparent", 409)
	if seSp.Details["conversationId"] != "main" || seSp.Details["reason"] != "reparent-recovery-pending" {
		t.Fatalf("unexpected ExecuteSpawn details: %#v", seSp.Details)
	}

	// 2. Live cancel/terminate MUST classify dispatched running calls strictly from persisted `call.replay`
	//    (NEVER re-reading host `def.Idempotent == true` for `"unsafe"` or legacy missing `replay`!).
	envCancel := newCollabTestEnv(t, collabEnvOpts{})
	envCancel.setMainActive("t-cancel-replay")
	stamp := util.NowISO()
	if err := envCancel.core.WithState(ctx, func(st *host.SessionState) error {
		conv := st.GetConversation("main")
		conv["messageCount"] = uint64(1)
		// `echo_tool` is registered with Idempotent: true in newCollabTestEnv!
		asstMsg := map[string]any{
			"index": uint64(0), "role": "assistant", "content": "",
			"turnId": "t-cancel-replay", "requestId": "req-1", "createdAt": stamp,
			"toolCalls": []any{
				map[string]any{"id": "c1", "callRef": "ref-unsafe", "name": "echo_tool", "arguments": `{}`},
				map[string]any{"id": "c2", "callRef": "ref-legacy", "name": "echo_tool", "arguments": `{}`},
				map[string]any{"id": "c3", "callRef": "ref-safe", "name": "echo_tool", "arguments": `{}`},
			},
		}
		cUnsafe := map[string]any{
			"callRef": "ref-unsafe", "callId": "c1", "conversationId": "main", "name": "echo_tool",
			"status": "running", "replay": "unsafe", "dispatchStarted": true,
			"turnId": "t-cancel-replay", "requestId": "req-1", "createdAt": stamp,
		}
		cLegacy := map[string]any{
			"callRef": "ref-legacy", "callId": "c2", "conversationId": "main", "name": "echo_tool",
			"status": "running", "dispatchStarted": true,
			"turnId": "t-cancel-replay", "requestId": "req-1", "createdAt": stamp,
		}
		cSafe := map[string]any{
			"callRef": "ref-safe", "callId": "c3", "conversationId": "main", "name": "echo_tool",
			"status": "running", "replay": "safe", "dispatchStarted": true,
			"turnId": "t-cancel-replay", "requestId": "req-1", "createdAt": stamp,
		}
		_, err := envCancel.core.CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.ConversationKey("main"), Value: conv},
			{ID: records.MessageKey("main", 0), Value: asstMsg},
			{ID: records.CallKey("ref-unsafe"), Value: cUnsafe},
			{ID: records.CallKey("ref-legacy"), Value: cLegacy},
			{ID: records.CallKey("ref-safe"), Value: cSafe},
		}, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("seed running calls: %v", err)
	}

	if err := envCancel.core.WithState(ctx, func(st *host.SessionState) error {
		if _, err := SettleConversationForStopLocked(envCancel.core, st, envCancel.wg, nil, "main", false, true, util.NowISO()); err != nil {
			return err
		}
		checkCall := func(ref, wantCode string, wantUncertain bool) {
			t.Helper()
			raw, err := st.Journal.GetRecord(records.CallKey(ref))
			if err != nil {
				t.Fatalf("GetRecord(%s): %v", ref, err)
			}
			m, _ := raw.(map[string]any)
			errObj, _ := m["error"].(map[string]any)
			gotUnc, _ := m["effectUncertain"].(bool)
			if strField(m, "status") != "failed" || strField(errObj, "code") != wantCode || gotUnc != wantUncertain {
				t.Fatalf("call %s = status:%v code:%v uncertain:%v, want failed/%s/%v",
					ref, m["status"], errObj["code"], gotUnc, wantCode, wantUncertain)
			}
		}
		checkCall("ref-unsafe", "result-unknown", true)
		checkCall("ref-legacy", "result-unknown", true)
		checkCall("ref-safe", "cancelled", false)
		return nil
	}); err != nil {
		t.Fatalf("SettleConversationForStopLocked: %v", err)
	}
}
