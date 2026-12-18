package solarisagent_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	solarisagent "github.com/LordCasser/solaris-agent/go/v2"
)

const (
	sigkillHelperEnv    = "SOLARIS_GO_TEST_HELPER"
	sigkillDataDirEnv   = "SOLARIS_GO_TEST_DATA_DIR"
	sigkillSessionIDEnv = "SOLARIS_GO_TEST_SESSION_ID"
	sigkillSentinelEnv  = "SOLARIS_GO_TEST_SENTINEL"
)

func writeSentinelAtomic(path, content string) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(content), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func waitForSentinel(t *testing.T, ctx context.Context, path string) string {
	t.Helper()
	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()
	for {
		if data, err := os.ReadFile(path); err == nil {
			return strings.TrimSpace(string(data))
		}
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for subprocess sentinel %s: %v", path, ctx.Err())
		case <-ticker.C:
		}
	}
}

func startHelperSubprocess(t *testing.T, scenario, dataDir, sessionID, sentinelPath string) *exec.Cmd {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	cmd := exec.Command(exe, "-test.run=^TestSIGKILLHelperProcess$", "-test.v")
	cmd.Env = append(os.Environ(),
		sigkillHelperEnv+"="+scenario,
		sigkillDataDirEnv+"="+dataDir,
		sigkillSessionIDEnv+"="+sessionID,
		sigkillSentinelEnv+"="+sentinelPath,
	)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper subprocess (%s): %v", scenario, err)
	}
	return cmd
}

// TestSIGKILLHelperProcess is the re-executed subprocess entrypoint invoked ONLY when
// `SOLARIS_GO_TEST_HELPER` is set by the parent test. When invoked normally by `go test`,
// it returns immediately as a no-op.
func TestSIGKILLHelperProcess(t *testing.T) {
	scenario := os.Getenv(sigkillHelperEnv)
	if scenario == "" {
		return
	}
	dataDir := os.Getenv(sigkillDataDirEnv)
	sessionID := os.Getenv(sigkillSessionIDEnv)
	sentinelPath := os.Getenv(sigkillSentinelEnv)
	ctx := context.Background()

	provider := standardProvider(map[string]any{
		"id":              "fast",
		"contextTokens":   32_000,
		"maxOutputTokens": 4_096,
	})

	switch scenario {
	case "mid_tool":
		nonIdemTool, err := solarisagent.DefineTool(solarisagent.ToolOptions{
			Name:        "non_idempotent_charge",
			Description: "Non-idempotent payment call that blocks until SIGKILL",
			Parameters:  map[string]any{"type": "object"},
			Idempotent:  boolPtr(false),
			Replay:      "unsafe",
			Execute: func(context.Context, any, solarisagent.ToolContext) (any, error) {
				if err := writeSentinelAtomic(sentinelPath, "IN_TOOL"); err != nil {
					return nil, err
				}
				// Block forever until parent delivers real OS SIGKILL.
				select {}
			},
		})
		if err != nil {
			t.Fatalf("helper DefineTool: %v", err)
		}
		profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
			ID:           "main",
			Instructions: "Crash recovery mid-tool helper",
			Models:       solarisagent.ProfileModelsOptions{Default: "prov/fast"},
			Tools:        []string{"non_idempotent_charge"},
		})
		if err != nil {
			t.Fatalf("helper DefineProfile: %v", err)
		}
		srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:          dataDir,
			Providers:        []map[string]any{provider},
			Profiles:         []*solarisagent.ProfileDefinition{profile},
			DefaultProfileID: "main",
			RegisteredTools:  []*solarisagent.ToolDefinition{nonIdemTool},
			Protocol: &advFuncProtocol{
				fn: func(context.Context, solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
					return toolCallEvents([]solarisagent.ModelToolCall{
						{ID: "call_charge_1", Name: "non_idempotent_charge", Arguments: `{}`},
					}, 40, 15), nil
				},
			},
			ResolveCredential: func(context.Context, string) (string, error) {
				return "sk-child", nil
			},
		})
		if err != nil {
			t.Fatalf("helper CreateAgentServer: %v", err)
		}
		sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: sessionID})
		if err != nil {
			t.Fatalf("helper CreateSession: %v", err)
		}
		if _, err := sess.Submit(ctx, "main", "charge account now"); err != nil {
			t.Fatalf("helper Submit: %v", err)
		}
		select {}

	case "mid_attempt":
		profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
			ID:           "main",
			Instructions: "Crash recovery mid-attempt helper",
			Models:       solarisagent.ProfileModelsOptions{Default: "prov/fast"},
		})
		if err != nil {
			t.Fatalf("helper DefineProfile: %v", err)
		}
		srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:          dataDir,
			Providers:        []map[string]any{provider},
			Profiles:         []*solarisagent.ProfileDefinition{profile},
			DefaultProfileID: "main",
			Protocol: &advFuncProtocol{
				fn: func(context.Context, solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
					if err := writeSentinelAtomic(sentinelPath, "IN_ATTEMPT"); err != nil {
						return nil, err
					}
					select {}
				},
			},
			ResolveCredential: func(context.Context, string) (string, error) {
				return "sk-child", nil
			},
		})
		if err != nil {
			t.Fatalf("helper CreateAgentServer: %v", err)
		}
		sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: sessionID})
		if err != nil {
			t.Fatalf("helper CreateSession: %v", err)
		}
		if _, err := sess.Submit(ctx, "main", "hang during streaming attempt"); err != nil {
			t.Fatalf("helper Submit: %v", err)
		}
		select {}

	case "session_lock_writer":
		var sp1PointID string
		holdTool, err := solarisagent.DefineTool(solarisagent.ToolOptions{
			Name:        "hold_live_turn",
			Description: "Holds Turn 2 open after SafePoint 1 completes",
			Parameters:  map[string]any{"type": "object"},
			Execute: func(context.Context, any, solarisagent.ToolContext) (any, error) {
				if err := writeSentinelAtomic(sentinelPath, sp1PointID); err != nil {
					return nil, err
				}
				select {}
			},
		})
		if err != nil {
			t.Fatalf("helper DefineTool: %v", err)
		}
		profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
			ID:           "main",
			Instructions: "Multi-process session lock writer helper",
			Models:       solarisagent.ProfileModelsOptions{Default: "prov/fast"},
			Tools:        []string{"hold_live_turn"},
		})
		if err != nil {
			t.Fatalf("helper DefineProfile: %v", err)
		}
		var calls atomic.Int64
		srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:          dataDir,
			Storage:          &solarisagent.StorageOptions{LockScope: solarisagent.LockScopeSession},
			Providers:        []map[string]any{provider},
			Profiles:         []*solarisagent.ProfileDefinition{profile},
			DefaultProfileID: "main",
			RegisteredTools:  []*solarisagent.ToolDefinition{holdTool},
			Protocol: &advFuncProtocol{
				fn: func(context.Context, solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
					if calls.Add(1) == 1 {
						return textEvents("LIVE_TURN_1_COMPLETE", 20, 10), nil
					}
					return toolCallEvents([]solarisagent.ModelToolCall{
						{ID: "hl1", Name: "hold_live_turn", Arguments: `{}`},
					}, 20, 10), nil
				},
			},
			ResolveCredential: func(context.Context, string) (string, error) {
				return "sk-child", nil
			},
		})
		if err != nil {
			t.Fatalf("helper CreateAgentServer: %v", err)
		}
		sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: sessionID})
		if err != nil {
			t.Fatalf("helper CreateSession: %v", err)
		}
		// Complete Turn 1 -> SafePoint 1 on disk.
		if _, err := sess.Submit(ctx, "main", "complete turn 1"); err != nil {
			t.Fatalf("helper Submit Turn 1: %v", err)
		}
		if err := sess.WhenIdle(ctx); err != nil {
			t.Fatalf("helper WhenIdle Turn 1: %v", err)
		}
		sps, err := sess.SafePoints("")
		if err != nil || len(sps) == 0 {
			t.Fatalf("helper SafePoints: %v err=%v", sps, err)
		}
		sp1PointID = sps[len(sps)-1].PointID

		// Start Turn 2 -> blocks inside `hold_live_turn` after publishing sp1PointID in sentinel!
		if _, err := sess.Submit(ctx, "main", "start turn 2 and hold"); err != nil {
			t.Fatalf("helper Submit Turn 2: %v", err)
		}
		select {}

	default:
		t.Fatalf("unknown helper scenario %q", scenario)
	}
}

// ==================== Scenario 1: Real Subprocess SIGKILL -> Two-Phase Recover() ====================

func TestSIGKILLMidToolAndOrphanAttemptTwoPhaseRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()

	provider := standardProvider(map[string]any{
		"id":              "fast",
		"contextTokens":   32_000,
		"maxOutputTokens": 4_096,
	})

	// --- Subtest 1A: Real OS SIGKILL mid-non-idempotent-tool execution -> Recover() ---
	t.Run("mid_non_idempotent_tool", func(t *testing.T) {
		tmp := t.TempDir()
		dataDir := filepath.Join(tmp, "sigkill-tool-data")
		sentinel := filepath.Join(tmp, "in-tool.sentinel")
		sid := "sess-sigkill-tool"

		cmd := startHelperSubprocess(t, "mid_tool", dataDir, sid, sentinel)
		reaped := false
		t.Cleanup(func() {
			if !reaped && cmd.Process != nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		})

		// Wait until child is guaranteed inside the non-idempotent tool, then deliver REAL SIGKILL!
		got := waitForSentinel(t, ctx, sentinel)
		if got != "IN_TOOL" {
			t.Fatalf("unexpected sentinel content %q", got)
		}
		if err := cmd.Process.Kill(); err != nil {
			t.Fatalf("Process.Kill (SIGKILL): %v", err)
		}
		waitErr := cmd.Wait()
		reaped = true
		if waitErr == nil {
			t.Fatalf("expected non-zero exit after SIGKILL, got nil")
		}
		if runtime.GOOS != "windows" && !strings.Contains(waitErr.Error(), "killed") {
			t.Fatalf("expected SIGKILL termination error, got %v", waitErr)
		}

		// Parent immediately cold-opens the same session (proving OS released VolumeLock cleanly!).
		nonIdemTool, err := solarisagent.DefineTool(solarisagent.ToolOptions{
			Name:        "non_idempotent_charge",
			Description: "Non-idempotent payment call that blocks until SIGKILL",
			Parameters:  map[string]any{"type": "object"},
			Idempotent:  boolPtr(false),
			Replay:      "unsafe",
			Execute: func(context.Context, any, solarisagent.ToolContext) (any, error) {
				return map[string]any{"ok": true}, nil
			},
		})
		if err != nil {
			t.Fatalf("DefineTool: %v", err)
		}
		profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
			ID:           "main",
			Instructions: "Crash recovery mid-tool helper",
			Models:       solarisagent.ProfileModelsOptions{Default: "prov/fast"},
			Tools:        []string{"non_idempotent_charge"},
		})
		if err != nil {
			t.Fatalf("DefineProfile: %v", err)
		}

		var postRecoverySawPairedTool atomic.Bool
		srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:          dataDir,
			Providers:        []map[string]any{provider},
			Profiles:         []*solarisagent.ProfileDefinition{profile},
			DefaultProfileID: "main",
			RegisteredTools:  []*solarisagent.ToolDefinition{nonIdemTool},
			Protocol: &advFuncProtocol{
				fn: func(_ context.Context, req solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
					for _, m := range req.Messages {
						if m["role"] == "tool" && m["callId"] == "call_charge_1" {
							postRecoverySawPairedTool.Store(true)
						}
					}
					return textEvents("RECOVERED_AND_CONTINUED", 20, 10), nil
				},
			},
			ResolveCredential: func(context.Context, string) (string, error) {
				return "sk-parent", nil
			},
		})
		if err != nil {
			t.Fatalf("CreateAgentServer after SIGKILL: %v", err)
		}
		defer func() { _ = srv.Close(context.Background()) }()

		sess, err := srv.OpenSession(ctx, sid, solarisagent.OpenSessionOptions{})
		if err != nil {
			t.Fatalf("OpenSession after SIGKILL: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		// Inspect pre-recovery durable state (before explicit Recover()).
		mainConv, err := sess.Conversation("main")
		if err != nil {
			t.Fatalf("Conversation(main): %v", err)
		}
		preSnap, err := mainConv.Snapshot()
		if err != nil || preSnap["lifecycle"] != string(solarisagent.LifecycleActive) {
			t.Fatalf("expected pre-recovery lifecycle=active, got %v err=%v", preSnap, err)
		}
		preFacts, err := mainConv.ToolFacts()
		if err != nil || len(preFacts) != 1 || preFacts[0]["status"] != "running" {
			t.Fatalf("expected pre-recovery running tool call, got %v err=%v", preFacts, err)
		}

		// Run explicit two-phase Recover().
		rec, err := sess.Recover(ctx)
		if err != nil {
			t.Fatalf("Session.Recover: %v", err)
		}
		if !slices.Contains(rec.RecoveredConversations, "main") || rec.SettledCalls < 1 {
			t.Fatalf("unexpected RecoverResult: %+v", rec)
		}

		// Verify non-idempotent call settled to `failed` (`interrupted-unknown`, `effectUncertain: true`).
		postFacts, err := mainConv.ToolFacts()
		if err != nil || len(postFacts) != 1 {
			t.Fatalf("post-recovery ToolFacts = %v err=%v", postFacts, err)
		}
		errObj, _ := postFacts[0]["error"].(map[string]any)
		if postFacts[0]["status"] != "failed" || errObj["code"] != "interrupted-unknown" || postFacts[0]["effectUncertain"] != true {
			t.Fatalf("expected non-idempotent call failed(interrupted-unknown, effectUncertain=true), got %v", postFacts[0])
		}

		// Verify orphan turn settled to `failed` (`interrupted-by-crash`).
		turns, err := mainConv.Turns()
		if err != nil || len(turns) != 1 {
			t.Fatalf("post-recovery Turns = %v err=%v", turns, err)
		}
		tErrObj, _ := turns[0]["error"].(map[string]any)
		if turns[0]["status"] != "failed" || (turns[0]["code"] != "interrupted-by-crash" && tErrObj["code"] != "interrupted-by-crash") {
			t.Fatalf("expected orphan turn failed(interrupted-by-crash), got %v", turns[0])
		}

		// Verify paired `role: "tool"` receipt persisted and `idle => stagedEvents == []`.
		msgs, err := mainConv.Messages()
		if err != nil {
			t.Fatalf("Messages after recovery: %v", err)
		}
		var foundPairedReceipt bool
		for _, m := range msgs {
			if m["role"] == "tool" && m["callId"] == "call_charge_1" {
				foundPairedReceipt = true
			}
		}
		if !foundPairedReceipt {
			t.Fatalf("expected paired role=tool receipt for call_charge_1 after recovery, got %v", msgs)
		}
		postSnap, err := mainConv.Snapshot()
		if err != nil || postSnap["lifecycle"] != string(solarisagent.LifecycleIdle) {
			t.Fatalf("expected post-recovery lifecycle=idle, got %v err=%v", postSnap, err)
		}
		if staged, ok := postSnap["stagedEvents"].([]any); ok && len(staged) != 0 {
			t.Fatalf("invariant violation: idle => stagedEvents == [], got %v", staged)
		}

		// Session cleanly accepts and completes a brand-new user turn after recovery!
		if _, err := mainConv.Submit(ctx, "fresh turn after crash recovery"); err != nil {
			t.Fatalf("Submit post-recovery: %v", err)
		}
		if err := mainConv.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle post-recovery: %v", err)
		}
		if !postRecoverySawPairedTool.Load() {
			t.Fatalf("post-recovery model request did not receive paired tool receipt for call_charge_1")
		}
		if resp, err := mainConv.Response(); err != nil || resp["output"] != "RECOVERED_AND_CONTINUED" {
			t.Fatalf("post-recovery Response = %v err=%v", resp, err)
		}
	})

	// --- Subtest 1B: Real OS SIGKILL mid-streaming attempt -> orphan attempt settled to failed(interrupted-by-crash) ---
	t.Run("mid_orphan_attempt", func(t *testing.T) {
		tmp := t.TempDir()
		dataDir := filepath.Join(tmp, "sigkill-attempt-data")
		sentinel := filepath.Join(tmp, "in-attempt.sentinel")
		sid := "sess-sigkill-attempt"

		cmd := startHelperSubprocess(t, "mid_attempt", dataDir, sid, sentinel)
		reaped := false
		t.Cleanup(func() {
			if !reaped && cmd.Process != nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		})

		if got := waitForSentinel(t, ctx, sentinel); got != "IN_ATTEMPT" {
			t.Fatalf("unexpected sentinel content %q", got)
		}
		if err := cmd.Process.Kill(); err != nil {
			t.Fatalf("Process.Kill: %v", err)
		}
		waitErr := cmd.Wait()
		reaped = true
		if waitErr == nil {
			t.Fatalf("expected non-zero exit after SIGKILL")
		}

		profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
			ID:           "main",
			Instructions: "Crash recovery mid-attempt helper",
			Models:       solarisagent.ProfileModelsOptions{Default: "prov/fast"},
		})
		if err != nil {
			t.Fatalf("DefineProfile: %v", err)
		}
		srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:          dataDir,
			Providers:        []map[string]any{provider},
			Profiles:         []*solarisagent.ProfileDefinition{profile},
			DefaultProfileID: "main",
			Protocol: &advFuncProtocol{
				fn: func(context.Context, solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
					return textEvents("AFTER_ATTEMPT_RECOVERY", 15, 5), nil
				},
			},
			ResolveCredential: func(context.Context, string) (string, error) {
				return "sk-parent", nil
			},
		})
		if err != nil {
			t.Fatalf("CreateAgentServer: %v", err)
		}
		defer func() { _ = srv.Close(context.Background()) }()

		sess, err := srv.OpenSession(ctx, sid, solarisagent.OpenSessionOptions{})
		if err != nil {
			t.Fatalf("OpenSession: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		rec, err := sess.Recover(ctx)
		if err != nil {
			t.Fatalf("Recover: %v", err)
		}
		if !slices.Contains(rec.RecoveredConversations, "main") || rec.SettledAttempts != 1 {
			t.Fatalf("expected SettledAttempts=1 for orphan pending attempt, got %+v", rec)
		}

		// Verify usage accounting records the crashed attempt as incomplete and turn as failed(interrupted-by-crash).
		usage, err := sess.Usage()
		if err != nil || usage.Totals.Attempts != 1 || usage.Totals.IncompleteAttempts != 1 {
			t.Fatalf("unexpected Usage after orphan attempt recovery: %+v err=%v", usage, err)
		}
		turns, err := sess.Turns("main")
		if err != nil || len(turns) != 1 || turns[0]["status"] != "failed" {
			t.Fatalf("unexpected Turns after orphan attempt recovery: %v err=%v", turns, err)
		}

		// Fresh user turn succeeds cleanly after recovery.
		if _, err := sess.Submit(ctx, "main", "retry after crash"); err != nil {
			t.Fatalf("Submit post-recovery: %v", err)
		}
		if err := sess.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle post-recovery: %v", err)
		}
		if resp, err := sess.LastResponse("main"); err != nil || resp["output"] != "AFTER_ATTEMPT_RECOVERY" {
			t.Fatalf("post-recovery LastResponse = %v err=%v", resp, err)
		}
	})
}

// ==================== Scenario 2: Multi-Process lockScope: "session" + Lock-Free Inspect & Fork ====================

func TestMultiProcessSessionLockScopeInspectAndHistoricalFork(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()

	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "multiproc-session-lock")
	sentinel := filepath.Join(tmp, "live-ready.sentinel")
	liveSID := "sess-live"

	cmd := startHelperSubprocess(t, "session_lock_writer", dataDir, liveSID, sentinel)
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})

	// Wait until child subprocess has completed SafePoint 1 on `sess-live` AND is actively blocking in Turn 2!
	sp1PointID := waitForSentinel(t, ctx, sentinel)
	if sp1PointID == "" {
		t.Fatalf("expected non-empty SafePoint 1 pointId from child sentinel")
	}

	provider := standardProvider(map[string]any{
		"id":              "fast",
		"contextTokens":   32_000,
		"maxOutputTokens": 4_096,
	})
	holdTool, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:        "hold_live_turn",
		Description: "Holds Turn 2 open after SafePoint 1 completes",
		Parameters:  map[string]any{"type": "object"},
		Execute: func(context.Context, any, solarisagent.ToolContext) (any, error) {
			return map[string]any{"ok": true}, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool: %v", err)
	}
	profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "main",
		Instructions: "Multi-process session lock writer helper",
		Models:       solarisagent.ProfileModelsOptions{Default: "prov/fast"},
		Tools:        []string{"hold_live_turn"},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	// Open parent AgentServer on the SAME dataDir with `lockScope: "session"`.
	parentSrv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          dataDir,
		Storage:          &solarisagent.StorageOptions{LockScope: solarisagent.LockScopeSession},
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID: "main",
		RegisteredTools:  []*solarisagent.ToolDefinition{holdTool},
		Protocol: &advFuncProtocol{
			fn: func(_ context.Context, req solarisagent.ModelRequest) ([]solarisagent.ModelEvent, error) {
				_, last := findLastMessageText(req)
				return textEvents(fmt.Sprintf("parent-reply:%s", last), 12, 6), nil
			},
		},
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-parent", nil
		},
	})
	if err != nil {
		t.Fatalf("parent CreateAgentServer(lockScope=session): %v", err)
	}
	defer func() { _ = parentSrv.Close(context.Background()) }()

	// 1. Parent creates & runs `sess-other` concurrently with ZERO lock contention!
	otherSess, err := parentSrv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "sess-other"})
	if err != nil {
		t.Fatalf("parent CreateSession(sess-other): %v", err)
	}
	defer func() { _ = otherSess.Close(context.Background()) }()

	if _, err := otherSess.Submit(ctx, "main", "concurrent-work"); err != nil {
		t.Fatalf("sess-other Submit: %v", err)
	}
	if err := otherSess.WhenIdle(ctx); err != nil {
		t.Fatalf("sess-other WhenIdle: %v", err)
	}
	if resp, err := otherSess.LastResponse("main"); err != nil || resp["output"] != "parent-reply:concurrent-work" {
		t.Fatalf("sess-other LastResponse = %v err=%v", resp, err)
	}

	// 2. Parent OpenSession("sess-live") MUST fail with `409 session-already-open` while child holds it!
	if _, err := parentSrv.OpenSession(ctx, liveSID, solarisagent.OpenSessionOptions{}); err == nil {
		t.Fatalf("expected 409 session-already-open when opening child-held sess-live")
	} else if se, ok := solarisagent.AsServiceError(err); !ok || se.Status != 409 || se.Code != "session-already-open" {
		t.Fatalf("unexpected OpenSession(sess-live) error: %#v", err)
	}

	// 3. Parent InspectSession("sess-live") MUST succeed 100% lock-free!
	ins, err := parentSrv.InspectSession(ctx, liveSID)
	if err != nil {
		t.Fatalf("lock-free InspectSession(sess-live): %v", err)
	}
	insView, err := ins.View()
	if err != nil {
		t.Fatalf("InspectSession.View: %v", err)
	}
	if insView.SessionID != liveSID || len(insView.ToMap()) != 11 {
		t.Fatalf("unexpected InspectSession view: %+v", insView)
	}
	insSPs, err := ins.SafePoints("")
	if err != nil || len(insSPs) == 0 {
		t.Fatalf("InspectSession.SafePoints: %v err=%v", insSPs, err)
	}
	var foundSP1 bool
	for _, sp := range insSPs {
		if sp.PointID == sp1PointID {
			foundSP1 = true
			break
		}
	}
	if !foundSP1 {
		t.Fatalf("expected SafePoint %q in lock-free inspector SafePoints %+v", sp1PointID, insSPs)
	}
	if err := ins.Close(); err != nil {
		t.Fatalf("InspectSession.Close: %v", err)
	}

	// 4. Parent ForkSession("sess-live", PointID: sp1PointID) MUST succeed lock-free without colliding with active writer child!
	forked, err := parentSrv.ForkSession(ctx, liveSID, solarisagent.ForkSessionOptions{
		PointID:      sp1PointID,
		HasPointID:   true,
		NewSessionID: "sess-forked",
	})
	if err != nil {
		t.Fatalf("lock-free historical ForkSession(sess-live @ %s): %v", sp1PointID, err)
	}
	defer func() { _ = forked.Close(context.Background()) }()

	// Verify forked session preserved Turn 1 output cleanly and does NOT include Turn 2's active in-flight work.
	if resp1, err := forked.LastResponse("main"); err != nil || resp1["output"] != "LIVE_TURN_1_COMPLETE" {
		t.Fatalf("forked LastResponse = %v err=%v, want LIVE_TURN_1_COMPLETE", resp1, err)
	}
	if turns, err := forked.Turns("main"); err != nil || len(turns) != 1 {
		t.Fatalf("forked Turns = %v err=%v, want 1 historical turn", turns, err)
	}

	// Verify forked session runs independently on its own session lock!
	if _, err := forked.Submit(ctx, "main", "diverged-fork-turn"); err != nil {
		t.Fatalf("forked Submit: %v", err)
	}
	if err := forked.WhenIdle(ctx); err != nil {
		t.Fatalf("forked WhenIdle: %v", err)
	}
	if resp2, err := forked.LastResponse("main"); err != nil || resp2["output"] != "parent-reply:diverged-fork-turn" {
		t.Fatalf("forked Turn 2 LastResponse = %v err=%v", resp2, err)
	}
}
