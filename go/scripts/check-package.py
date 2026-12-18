#!/usr/bin/env python3
"""Out-of-tree Go module consumer verification for Solaris Agent Go SDK.

Verifies that `github.com/LordCasser/solaris-agent/go/v2` (and optionally
`github.com/LordCasser/solaris-agent/go/mcp/v2` with `--mcp`) can be consumed
from standalone temporary Go modules completely outside the repository tree
with `GOWORK=off` and `GOTOOLCHAIN=local`.

Checks executed:
  1. Core consumer build & runtime verification via public `package solarisagent`.
  2. Core module dependency isolation (`github.com/modelcontextprotocol/go-sdk` absent).
  3. README Quickstart `go vet` + `go build` compilation checks (`go/README.md` + `go/README.zh-CN.md`).
  4. Compile-time encapsulation (`go/internal/...`) and zero-legacy-alias negative checks.
  5. Optional `--mcp` consumer verification (`go/mcp` + `StdioConnector` + `go-sdk`).

Usage:
    python3 go/scripts/check-package.py
    python3 go/scripts/check-package.py --mcp
"""

from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

GO_ROOT = Path(__file__).resolve().parent.parent
MCP_ROOT = GO_ROOT / "mcp"
CORE_MODULE = "github.com/LordCasser/solaris-agent/go/v2"
MCP_MODULE = "github.com/LordCasser/solaris-agent/go/mcp/v2"
MCP_SDK_MODULE = "github.com/modelcontextprotocol/go-sdk"
TIMEOUT_SECONDS = 300


class CheckError(RuntimeError):
    """Raised when any package consumer check fails."""


def _detect_module_version() -> str:
    mcp_go_mod = MCP_ROOT / "go.mod"
    if mcp_go_mod.is_file():
        text = mcp_go_mod.read_text(encoding="utf-8")
        match = re.search(
            rf"{re.escape(CORE_MODULE)}\s+(v\d+\.\d+\.\d+(?:[-+][^\s]+)?)",
            text,
        )
        if match:
            return match.group(1)
    return "v2.0.1"


def _isolated_go_env() -> dict[str, str]:
    env = dict(os.environ)
    env["GOWORK"] = "off"
    env["GOTOOLCHAIN"] = "local"
    return env


def _run(
    cmd: list[str],
    *,
    cwd: Path,
    env: dict[str, str],
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        cwd=str(cwd),
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=TIMEOUT_SECONDS,
    )


def _run_ok(
    cmd: list[str],
    *,
    cwd: Path,
    env: dict[str, str],
    label: str,
) -> subprocess.CompletedProcess[str]:
    proc = _run(cmd, cwd=cwd, env=env)
    if proc.returncode != 0:
        raise CheckError(
            f"{label} failed (exit {proc.returncode}): {' '.join(cmd)}\n"
            f"STDOUT:\n{proc.stdout[-2500:]}\n"
            f"STDERR:\n{proc.stderr[-2500:]}"
        )
    return proc


def _merge_go_sums(*paths: Path) -> str:
    lines: list[str] = []
    seen: set[str] = set()
    for path in paths:
        if not path.is_file():
            continue
        for line in path.read_text(encoding="utf-8").splitlines():
            stripped = line.strip()
            if stripped and stripped not in seen:
                seen.add(stripped)
                lines.append(stripped)
    return "\n".join(lines) + ("\n" if lines else "")


CORE_CONSUMER_MAIN = r"""package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	solarisagent "github.com/LordCasser/solaris-agent/go/v2"
)

type staticStream struct {
	events []solarisagent.ModelEvent
	idx    int
}

func (s *staticStream) Next(context.Context) (solarisagent.ModelEvent, error) {
	if s.idx >= len(s.events) {
		return solarisagent.ModelEvent{}, io.EOF
	}
	ev := s.events[s.idx]
	s.idx++
	return ev, nil
}

func (s *staticStream) Close() error { return nil }

type scriptedProtocol struct {
	mu    sync.Mutex
	calls int
	reply string
}

func (p *scriptedProtocol) Stream(_ context.Context, _ solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
	p.mu.Lock()
	p.calls++
	p.mu.Unlock()

	in := uint64(18)
	out := uint64(7)
	return &staticStream{
		events: []solarisagent.ModelEvent{
			{Kind: solarisagent.EventTextDelta, Text: p.reply, BlockIndex: 0},
			{
				Kind:        solarisagent.EventDone,
				Text:        p.reply,
				StopReason:  "stop",
				Blocks:      []map[string]any{{"type": "text", "text": p.reply}},
				Usage:       &solarisagent.Usage{Input: &in, Output: &out},
				FinalFields: []string{"input", "output"},
			},
		},
	}, nil
}

func must(err error, msg string) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", msg, err)
		os.Exit(1)
	}
}

func check(cond bool, msg string) {
	if !cond {
		fmt.Fprintf(os.Stderr, "assertion failed: %s\n", msg)
		os.Exit(1)
	}
}

func buildServer(ctx context.Context, dataDir string, proto solarisagent.Protocol) *solarisagent.AgentServer {
	profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "assistant",
		Instructions: "You are an out-of-tree Go consumer verification assistant.",
		Models: solarisagent.ProfileModelsOptions{
			Default: "mock/fast",
		},
		Retention: solarisagent.RetentionPersistent,
	})
	must(err, "DefineProfile")

	watchItems := 256
	watchBytes := 2_097_152
	coalesceTrue := true

	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir: dataDir,
		Providers: []map[string]any{
			{
				"id":      "mock",
				"type":    "chat-completions",
				"baseUrl": "https://api.example.invalid/v1",
				"auth": map[string]any{
					"scheme":        "bearer",
					"credentialRef": "MOCK_KEY",
				},
				"models": []any{
					map[string]any{
						"id":              "fast",
						"contextTokens":   128_000,
						"maxOutputTokens": 4_096,
					},
				},
			},
		},
		Profiles:         []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID: profile.ID,
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-consumer-test", nil
		},
		Protocol: proto,
		Watch: &solarisagent.WatchServerOptions{
			MaxQueueItems:  &watchItems,
			MaxQueueBytes:  &watchBytes,
			CoalesceDeltas: &coalesceTrue,
		},
	})
	must(err, "CreateAgentServer")
	return srv
}

func main() {
	ctx := context.Background()
	check(solarisagent.SessionSchemaVersion == 8, "SessionSchemaVersion must equal 8")
	check(solarisagent.ImplementationDescriptorVersion == 8, "ImplementationDescriptorVersion must equal 8")
	check(solarisagent.DefaultRecallMaxPageBytes == 16_384, "DefaultRecallMaxPageBytes must equal 16384")
	check(solarisagent.MinRecallMaxPageBytes == 2_048, "MinRecallMaxPageBytes must equal 2048")
	check(solarisagent.MaxRecallMaxPageBytes == 65_536, "MaxRecallMaxPageBytes must equal 65536")
	check(solarisagent.DefaultRecallSpineMaxBytes == 2_048, "DefaultRecallSpineMaxBytes must equal 2048")
	check(solarisagent.MaxRecallSpineMaxBytes == 8_192, "MaxRecallSpineMaxBytes must equal 8192")
	check(solarisagent.NewDefaultProtocol().ProxyConfig().Mode == solarisagent.ProxyNone, "default proxy must be none")
	check(solarisagent.DefaultWatchQueueItems == 128, "DefaultWatchQueueItems must equal 128")
	check(solarisagent.MinWatchQueueItems == 1, "MinWatchQueueItems must equal 1")
	check(solarisagent.MaxConfiguredWatchQueueItems == 16_384, "MaxConfiguredWatchQueueItems must equal 16384")
	check(solarisagent.DefaultWatchQueueBytes == 1_048_576, "DefaultWatchQueueBytes must equal 1048576")
	check(solarisagent.MinWatchQueueBytes == 1_024, "MinWatchQueueBytes must equal 1024")
	check(solarisagent.MaxConfiguredWatchQueueBytes == 67_108_864, "MaxConfiguredWatchQueueBytes must equal 67108864")
	check(len(solarisagent.AllWatchEventTypes) == 19, "AllWatchEventTypes must have 19 discriminants")
	check(solarisagent.MaxPartialOutputTextBytes == 65_536, "MaxPartialOutputTextBytes must equal 65536")
	check(solarisagent.MaxPartialOutputReasoningBytes == 32_768, "MaxPartialOutputReasoningBytes must equal 32768")
	check(solarisagent.MaxPartialOutputBlocks == 64, "MaxPartialOutputBlocks must equal 64")
	poSample := solarisagent.TurnPartialOutput{
		Text:       "partial",
		Blocks:     []solarisagent.PartialOutputBlock{{Type: "text", Text: "partial"}},
		RequestRef: "req-1",
		Attempt:    1,
	}
	check(poSample.AfterMessageIndex == nil && poSample.Text == "partial", "TurnPartialOutput zero-value anchor must be nil")

	tmpDir, err := os.MkdirTemp("", "solaris-go-core-data-*")
	must(err, "MkdirTemp")
	defer func() { _ = os.RemoveAll(tmpDir) }()
	dataDir := filepath.Join(tmpDir, "data")

	// 1. Live lifecycle: CreateAgentServer -> CreateSession -> Watch (Session & ConversationHandle) -> Submit -> WhenIdle -> InspectSession -> Close.
	proto1 := &scriptedProtocol{reply: "out-of-tree-core-ok"}
	srv1 := buildServer(ctx, dataDir, proto1)

	sess, err := srv1.CreateSession(ctx, solarisagent.CreateSessionOptions{
		SessionID: "consumer-s1",
		Metadata:  map[string]any{"origin": "out-of-tree"},
	})
	must(err, "CreateSession")

	watch, err := sess.Watch(ctx, solarisagent.WatchOptions{
		ExcludeTypes: []string{solarisagent.WatchEventTypeDelta},
	})
	must(err, "Session.Watch")
	firstEv, err := watch.Next(ctx)
	must(err, "WatchStream.Next(snapshot)")
	check(firstEv["type"] == solarisagent.WatchEventTypeSnapshot, "first watch event must be snapshot")

	fg, err := sess.Conversations().Foreground()
	must(err, "Conversations.Foreground")
	check(fg.ID() == solarisagent.RootConversationID, "foreground must be root conversation")

	subItems := 64
	subBytes := 65_536
	coalesceFalse := false
	convWatch, err := fg.Watch(ctx, solarisagent.WatchOptions{
		IncludeTypes:   []string{solarisagent.WatchEventTypeDelta, solarisagent.WatchEventTypeTurnCompleted},
		MaxQueueItems:  &subItems,
		MaxQueueBytes:  &subBytes,
		CoalesceDeltas: &coalesceFalse,
	})
	must(err, "ConversationHandle.Watch")

	subRes, err := fg.Submit(ctx, "hello out-of-tree", solarisagent.SubmitOptions{
		RequestID: "req-core-1",
	})
	must(err, "Foreground.Submit")
	check(subRes.Accepted, "Submit must be accepted")

	must(fg.WhenIdle(ctx), "Foreground.WhenIdle")

	sawCompleted := false
	for ev, err := range watch.Events(ctx) {
		must(err, "WatchStream.Events")
		check(ev["type"] != solarisagent.WatchEventTypeDelta, "ExcludeTypes:[delta] must not deliver delta")
		if ev["type"] == solarisagent.WatchEventTypeTurnCompleted {
			sawCompleted = true
			break
		}
	}
	check(sawCompleted, "WatchStream must deliver turn_completed")
	must(watch.Close(), "WatchStream.Close")

	sawConvDelta := false
	sawConvCompleted := false
	for ev, err := range convWatch.Events(ctx) {
		must(err, "ConversationHandle.Watch.Events")
		check(ev["type"] != solarisagent.WatchEventTypeSnapshot, "IncludeTypes without snapshot must skip frame 0")
		if ev["type"] == solarisagent.WatchEventTypeDelta {
			sawConvDelta = true
		}
		if ev["type"] == solarisagent.WatchEventTypeTurnCompleted {
			sawConvCompleted = true
			break
		}
	}
	check(sawConvDelta && sawConvCompleted, "ConversationHandle.Watch must deliver delta and turn_completed")
	must(convWatch.Close(), "ConversationHandle.Watch.Close")

	ins, err := srv1.InspectSession(ctx, "consumer-s1")
	must(err, "InspectSession")
	insView, err := ins.View()
	must(err, "SessionInspector.View")
	check(insView.SessionID == "consumer-s1", "inspector sessionId mismatch")
	check(insView.SchemaVersion == solarisagent.SessionSchemaVersion, "inspector schemaVersion mismatch")
	check(insView.CommitSeq > 0, "inspector commitSeq must be > 0")
	must(ins.Close(), "SessionInspector.Close")

	must(sess.Close(ctx), "Session.Close")
	must(srv1.Close(ctx), "AgentServer.Close (1)")

	// 2. Cold OpenSession -> verify persisted response + idempotent replay -> DeleteSession.
	proto2 := &scriptedProtocol{reply: "unexpected-model-call"}
	srv2 := buildServer(ctx, dataDir, proto2)
	defer func() { must(srv2.Close(ctx), "AgentServer.Close (2)") }()

	reopened, err := srv2.OpenSession(ctx, "consumer-s1", solarisagent.OpenSessionOptions{})
	must(err, "Cold OpenSession")

	reopenedFG, err := reopened.Conversations().Foreground()
	must(err, "reopened Foreground")
	resp, err := reopenedFG.Response()
	must(err, "reopened Response")
	check(resp["output"] == "out-of-tree-core-ok", fmt.Sprintf("unexpected cold output: %v", resp["output"]))

	replayRes, err := reopenedFG.Submit(ctx, "hello out-of-tree", solarisagent.SubmitOptions{
		RequestID: "req-core-1",
	})
	must(err, "idempotent replay Submit")
	check(replayRes.Replayed, "duplicate requestId must replay")
	check(proto2.calls == 0, "idempotent replay must invoke 0 model calls")

	must(reopened.Close(ctx), "reopened Session.Close")

	must(srv2.DeleteSession(ctx, "consumer-s1"), "DeleteSession")

	_, err = srv2.InspectSession(ctx, "consumer-s1")
	se, ok := solarisagent.AsServiceError(err)
	check(ok && se.Code == "session-not-found" && se.Status == 404,
		fmt.Sprintf("expected 404 session-not-found after DeleteSession, got %v", err))

	fmt.Println("CORE_CONSUMER_OK")
}
"""

MCP_CONSUMER_MAIN = r"""package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	solarisagent "github.com/LordCasser/solaris-agent/go/v2"
	solarismcp "github.com/LordCasser/solaris-agent/go/mcp/v2"
)

// runMCPStub serves a minimal pure-stdlib stdio JSON-RPC 2.0 MCP server exposing one `ping` tool
// so the consumer exercises solarismcp.StdioConnector without importing go-sdk directly.
func runMCPStub() {
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 0, 16*1024), 1024*1024)
	enc := json.NewEncoder(os.Stdout)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var req struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Method  string          `json:"method"`
			Params  map[string]any  `json:"params"`
		}
		if err := json.Unmarshal([]byte(line), &req); err != nil {
			continue
		}
		// Notifications have no id and expect no response.
		if len(req.ID) == 0 || string(req.ID) == "null" {
			continue
		}
		switch req.Method {
		case "initialize":
			protoVer, _ := req.Params["protocolVersion"].(string)
			if protoVer == "" {
				protoVer = "2025-03-26"
			}
			_ = enc.Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"protocolVersion": protoVer,
					"capabilities":    map[string]any{"tools": map[string]any{}},
					"serverInfo":      map[string]any{"name": "consumer-mcp-stub", "version": "1.0.0"},
				},
			})
		case "tools/list":
			_ = enc.Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"tools": []map[string]any{
						{
							"name":        "ping",
							"description": "Return a pong payload from the stdio MCP stub.",
							"inputSchema": map[string]any{
								"type":       "object",
								"properties": map[string]any{},
							},
						},
					},
				},
			})
		case "tools/call":
			_ = enc.Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"content": []map[string]any{
						{"type": "text", "text": "mcp-pong"},
					},
				},
			})
		default:
			_ = enc.Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"error": map[string]any{
					"code":    -32601,
					"message": "method not found",
				},
			})
		}
	}
}

type staticStream struct {
	events []solarisagent.ModelEvent
	idx    int
}

func (s *staticStream) Next(context.Context) (solarisagent.ModelEvent, error) {
	if s.idx >= len(s.events) {
		return solarisagent.ModelEvent{}, io.EOF
	}
	ev := s.events[s.idx]
	s.idx++
	return ev, nil
}

func (s *staticStream) Close() error { return nil }

type mcpToolProtocol struct {
	step int
}

func (p *mcpToolProtocol) Stream(_ context.Context, req solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
	p.step++
	in := uint64(10)
	out := uint64(5)
	if p.step == 1 {
		tc := solarisagent.ModelToolCall{
			ID:        "mcp_call_1",
			Name:      "ext_ping",
			Arguments: `{}`,
		}
		return &staticStream{
			events: []solarisagent.ModelEvent{
				{Kind: solarisagent.EventToolCall, ToolCall: &tc},
				{
					Kind:        solarisagent.EventDone,
					StopReason:  "tools",
					ToolCalls:   []solarisagent.ModelToolCall{tc},
					Usage:       &solarisagent.Usage{Input: &in, Output: &out},
					FinalFields: []string{"input", "output"},
				},
			},
		}, nil
	}
	var toolContent string
	for _, m := range req.Messages {
		if m["role"] == "tool" {
			toolContent = fmt.Sprint(m["content"])
		}
	}
	reply := "mcp-observed:" + toolContent
	return &staticStream{
		events: []solarisagent.ModelEvent{
			{Kind: solarisagent.EventTextDelta, Text: reply, BlockIndex: 0},
			{
				Kind:        solarisagent.EventDone,
				Text:        reply,
				StopReason:  "stop",
				Blocks:      []map[string]any{{"type": "text", "text": reply}},
				Usage:       &solarisagent.Usage{Input: &in, Output: &out},
				FinalFields: []string{"input", "output"},
			},
		},
	}, nil
}

func must(err error, msg string) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", msg, err)
		os.Exit(1)
	}
}

func check(cond bool, msg string) {
	if !cond {
		fmt.Fprintf(os.Stderr, "assertion failed: %s\n", msg)
		os.Exit(1)
	}
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "--mcp-stub" {
		runMCPStub()
		return
	}

	ctx := context.Background()
	exe, err := os.Executable()
	must(err, "os.Executable")

	tmpDir, err := os.MkdirTemp("", "solaris-go-mcp-data-*")
	must(err, "MkdirTemp")
	defer func() { _ = os.RemoveAll(tmpDir) }()

	provider := map[string]any{
		"id":      "mock",
		"type":    "chat-completions",
		"baseUrl": "https://api.example.invalid/v1",
		"auth": map[string]any{
			"scheme":        "bearer",
			"credentialRef": "MOCK_KEY",
		},
		"models": []any{
			map[string]any{
				"id":              "fast",
				"contextTokens":   128_000,
				"maxOutputTokens": 4_096,
			},
		},
	}

	profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "assistant",
		Instructions: "Use MCP tools when requested.",
		Tools:        []string{"ext_ping"},
		Models: solarisagent.ProfileModelsOptions{
			Default: "mock/fast",
		},
	})
	must(err, "DefineProfile")

	// 1. Unbound MCPToolSource must still return 400 unsupported-capability { capability: "mcp" }.
	unbound, err := solarisagent.DefineMCPTools(solarisagent.MCPToolSourceOptions{
		Command: []string{exe, "--mcp-stub"},
	})
	must(err, "DefineMCPTools(unbound)")
	_, err = solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(tmpDir, "unbound"),
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID: profile.ID,
		MCPSources:       []*solarisagent.MCPToolSource{unbound},
	})
	se, ok := solarisagent.AsServiceError(err)
	check(ok && se.Code == "unsupported-capability" && se.Status == 400 && se.Details["capability"] == "mcp",
		fmt.Sprintf("expected 400 unsupported-capability for unbound MCP, got %v", err))

	// 2. Bound MCPToolSource with solarismcp.StdioConnector registers and executes ext_ping end-to-end.
	src, err := solarisagent.DefineMCPTools(solarisagent.MCPToolSourceOptions{
		Command:    []string{exe, "--mcp-stub"},
		NamePrefix: "ext",
		Connector:  solarismcp.StdioConnector{},
	})
	must(err, "DefineMCPTools(connected)")

	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(tmpDir, "connected"),
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID: profile.ID,
		MCPSources:       []*solarisagent.MCPToolSource{src},
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-mcp-test", nil
		},
		Protocol: &mcpToolProtocol{},
	})
	must(err, "CreateAgentServer(mcp)")

	tools, err := srv.ListTools(&solarisagent.ToolListFilter{Kind: "mcp"})
	must(err, "AgentServer.ListTools(mcp)")
	check(len(tools) == 1 && tools[0].Name == "ext_ping",
		fmt.Sprintf("expected 1 MCP tool ext_ping, got %+v", tools))

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "mcp-s1"})
	must(err, "CreateSession")
	fg, err := sess.Conversations().Foreground()
	must(err, "Foreground")
	_, err = fg.Submit(ctx, "ping mcp")
	must(err, "Submit")
	must(fg.WhenIdle(ctx), "WhenIdle")

	resp, err := fg.Response()
	must(err, "Response")
	check(strings.Contains(fmt.Sprint(resp["output"]), "mcp-pong"),
		fmt.Sprintf("expected reply containing mcp-pong, got %v", resp["output"]))

	must(sess.Close(ctx), "Session.Close")
	must(srv.Close(ctx), "AgentServer.Close")

	fmt.Println("MCP_CONSUMER_OK")
}
"""

NEGATIVE_CHECKS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    (
        "internal_storage_import",
        f'package neg\n\nimport _ "{CORE_MODULE}/internal/storage"\n',
        ("use of internal package", "not allowed"),
    ),
    (
        "conv_handle_close",
        (
            f'package neg\n\nimport solarisagent "{CORE_MODULE}"\n\n'
            "func bad(conv *solarisagent.ConversationHandle) { _ = conv.Close() }\n"
        ),
        ("Close", "has no field or method Close"),
    ),
    (
        "conv_registry_close",
        (
            f'package neg\n\nimport solarisagent "{CORE_MODULE}"\n\n'
            'func bad(sess *solarisagent.Session) { _ = sess.Conversations().Close("main") }\n'
        ),
        ("Close", "has no field or method Close"),
    ),
    (
        "legacy_post_event",
        (
            f'package neg\n\nimport solarisagent "{CORE_MODULE}"\n\n'
            "var _ = solarisagent.PostEvent\n"
        ),
        ("undefined: solarisagent.PostEvent",),
    ),
    (
        "legacy_override_inherit",
        (
            f'package neg\n\nimport solarisagent "{CORE_MODULE}"\n\n'
            "var _ = solarisagent.OverrideInherit\n"
        ),
        ("undefined: solarisagent.OverrideInherit",),
    ),
    (
        "legacy_max_active_children",
        (
            f'package neg\n\nimport solarisagent "{CORE_MODULE}"\n\n'
            "var _ = solarisagent.MaxActiveChildren\n"
        ),
        ("undefined: solarisagent.MaxActiveChildren",),
    ),
    (
        "legacy_model_error_purpose_recall",
        (
            f'package neg\n\nimport solarisagent "{CORE_MODULE}"\n\n'
            "var _ = solarisagent.ModelErrorPurposeRecall\n"
        ),
        ("undefined: solarisagent.ModelErrorPurposeRecall",),
    ),
)


def _extract_go_code_blocks(markdown_path: Path) -> list[str]:
    text = markdown_path.read_text(encoding="utf-8")
    return re.findall(r"```go\r?\n(.*?)\r?\n```", text, flags=re.DOTALL)


def _check_core_consumer(
    work_root: Path,
    version: str,
    env: dict[str, str],
    results: list[str],
) -> None:
    core_dir = work_root / "core-consumer"
    core_dir.mkdir()

    go_mod = (
        "module example.com/solaris-go-core-consumer\n\n"
        "go 1.24.0\n\n"
        f"require {CORE_MODULE} {version}\n\n"
        f"replace {CORE_MODULE} => {GO_ROOT.resolve().as_posix()}\n"
    )
    (core_dir / "go.mod").write_text(go_mod, encoding="utf-8")
    (core_dir / "go.sum").write_text(_merge_go_sums(GO_ROOT / "go.sum"), encoding="utf-8")
    (core_dir / "main.go").write_text(CORE_CONSUMER_MAIN, encoding="utf-8")

    _run_ok(["go", "mod", "tidy"], cwd=core_dir, env=env, label="core go mod tidy")

    # 1. Core positive build & runtime test.
    run_proc = _run_ok(["go", "run", "."], cwd=core_dir, env=env, label="core consumer run")
    if "CORE_CONSUMER_OK" not in run_proc.stdout:
        raise CheckError(
            f"core consumer did not emit CORE_CONSUMER_OK:\n{run_proc.stdout}\n{run_proc.stderr}"
        )
    results.append(
        "[PASS] Core out-of-tree consumer (CreateAgentServer/CreateSession/Submit/WhenIdle/"
        "Watch/InspectSession/Close/cold OpenSession/DeleteSession)"
    )

    # 2. Core dependency isolation check.
    list_proc = _run_ok(["go", "list", "-m", "all"], cwd=core_dir, env=env, label="core go list -m all")
    modules = {line.split()[0] for line in list_proc.stdout.splitlines() if line.strip()}
    if CORE_MODULE not in modules:
        raise CheckError(f"core module {CORE_MODULE} missing from `go list -m all`")
    if MCP_SDK_MODULE in modules or MCP_MODULE in modules:
        raise CheckError(
            f"core consumer leaked optional MCP dependency in `go list -m all`:\n{list_proc.stdout}"
        )
    results.append(
        f"[PASS] Core dependency isolation (`{MCP_SDK_MODULE}` absent from `go list -m all`)"
    )

    # 3. Compile & vet every Go Quickstart block from BOTH go/README.md and go/README.zh-CN.md.
    quickstart_count = 0
    for lang, md_path in (
        ("en", GO_ROOT / "README.md"),
        ("zh", GO_ROOT / "README.zh-CN.md"),
    ):
        if not md_path.is_file():
            raise CheckError(f"missing README for quickstart check: {md_path}")
        blocks = _extract_go_code_blocks(md_path)
        if not blocks:
            raise CheckError(f"expected at least 1 ```go Quickstart block in {md_path}")
        for idx, src in enumerate(blocks):
            pkg_name = f"quickstart_{lang}_{idx}"
            qs_dir = core_dir / pkg_name
            qs_dir.mkdir()
            (qs_dir / "main.go").write_text(src.rstrip() + "\n", encoding="utf-8")
            bin_name = "quickstart.exe" if os.name == "nt" else "quickstart"
            try:
                _run_ok(
                    ["go", "vet", f"./{pkg_name}"],
                    cwd=core_dir,
                    env=env,
                    label=f"README ({lang}) quickstart #{idx} go vet",
                )
                _run_ok(
                    ["go", "build", "-o", str(qs_dir / bin_name), f"./{pkg_name}"],
                    cwd=core_dir,
                    env=env,
                    label=f"README ({lang}) quickstart #{idx} go build",
                )
            finally:
                shutil.rmtree(qs_dir, ignore_errors=True)
            quickstart_count += 1
    results.append(
        f"[PASS] README Quickstart compilation & vet checks (go/README.md + go/README.zh-CN.md, {quickstart_count} blocks)"
    )

    # 4. Compile-time encapsulation & zero-legacy negative checks.
    for name, src, expected_tokens in NEGATIVE_CHECKS:
        neg_dir = core_dir / f"neg_{name}"
        neg_dir.mkdir()
        (neg_dir / "neg.go").write_text(src, encoding="utf-8")
        try:
            proc = _run(["go", "build", f"./neg_{name}"], cwd=core_dir, env=env)
        finally:
            for item in neg_dir.iterdir():
                item.unlink()
            neg_dir.rmdir()
        combined = f"{proc.stdout}\n{proc.stderr}"
        if proc.returncode == 0:
            raise CheckError(f"negative check {name!r} unexpectedly compiled cleanly")
        if not all(token in combined for token in expected_tokens):
            raise CheckError(
                f"negative check {name!r} failed with unexpected diagnostic "
                f"(expected {expected_tokens!r}):\n{combined}"
            )
    results.append(
        f"[PASS] Compile-time encapsulation & zero-legacy negative checks ({len(NEGATIVE_CHECKS)}/{len(NEGATIVE_CHECKS)} rejected)"
    )


def _check_mcp_consumer(
    work_root: Path,
    version: str,
    env: dict[str, str],
    results: list[str],
) -> None:
    mcp_dir = work_root / "mcp-consumer"
    mcp_dir.mkdir()

    go_mod = (
        "module example.com/solaris-go-mcp-consumer\n\n"
        "go 1.24.0\n\n"
        "require (\n"
        f"\t{CORE_MODULE} {version}\n"
        f"\t{MCP_MODULE} {version}\n"
        ")\n\n"
        "replace (\n"
        f"\t{CORE_MODULE} => {GO_ROOT.resolve().as_posix()}\n"
        f"\t{MCP_MODULE} => {MCP_ROOT.resolve().as_posix()}\n"
        ")\n"
    )
    (mcp_dir / "go.mod").write_text(go_mod, encoding="utf-8")
    (mcp_dir / "go.sum").write_text(
        _merge_go_sums(GO_ROOT / "go.sum", MCP_ROOT / "go.sum"),
        encoding="utf-8",
    )
    (mcp_dir / "main.go").write_text(MCP_CONSUMER_MAIN, encoding="utf-8")

    _run_ok(["go", "mod", "tidy"], cwd=mcp_dir, env=env, label="mcp go mod tidy")

    list_proc = _run_ok(["go", "list", "-m", "all"], cwd=mcp_dir, env=env, label="mcp go list -m all")
    modules = {line.split()[0] for line in list_proc.stdout.splitlines() if line.strip()}
    if MCP_MODULE not in modules or MCP_SDK_MODULE not in modules:
        raise CheckError(
            f"mcp consumer missing expected MCP modules in `go list -m all`:\n{list_proc.stdout}"
        )

    binary = mcp_dir / ("mcp-consumer.exe" if os.name == "nt" else "mcp-consumer")
    _run_ok(["go", "build", "-o", str(binary), "."], cwd=mcp_dir, env=env, label="mcp consumer build")
    run_proc = _run_ok([str(binary)], cwd=mcp_dir, env=env, label="mcp consumer run")
    if "MCP_CONSUMER_OK" not in run_proc.stdout:
        raise CheckError(
            f"mcp consumer did not emit MCP_CONSUMER_OK:\n{run_proc.stdout}\n{run_proc.stderr}"
        )
    results.append(
        f"[PASS] Optional MCP out-of-tree consumer (`{MCP_MODULE}` + `StdioConnector` + `{MCP_SDK_MODULE}`)"
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Verify out-of-tree Go module consumption of solaris-agent/go."
    )
    parser.add_argument(
        "--mcp",
        action="store_true",
        help="also verify optional github.com/LordCasser/solaris-agent/go/mcp/v2 consumption",
    )
    args = parser.parse_args(argv)

    version = _detect_module_version()
    env = _isolated_go_env()
    results: list[str] = []

    try:
        with tempfile.TemporaryDirectory(prefix="solaris-go-consumer-") as td:
            work_root = Path(td)
            _check_core_consumer(work_root, version, env, results)
            if args.mcp:
                _check_mcp_consumer(work_root, version, env, results)
    except CheckError as exc:
        for line in results:
            print(line)
        print(f"[FAIL] {exc}", file=sys.stderr)
        print("package-check: FAILED", file=sys.stderr)
        return 1

    for line in results:
        print(line)
    mode = "core+mcp" if args.mcp else "core"
    print(f"package-check: OK module={CORE_MODULE} version={version} mode={mode}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
