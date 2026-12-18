package solarismcp_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	solarisagent "github.com/LordCasser/solaris-agent/go/v2"
	solarismcp "github.com/LordCasser/solaris-agent/go/mcp/v2"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	helperEnvKey  = "SOLARIS_MCP_HELPER_MODE"
	helperPIDFile = "SOLARIS_MCP_HELPER_PID_FILE"
)

// TestMCPHelperProcess re-execs the test binary as a real stdio MCP server subprocess
// when SOLARIS_MCP_HELPER_MODE is set.
func TestMCPHelperProcess(t *testing.T) {
	mode := os.Getenv(helperEnvKey)
	if mode == "" {
		return
	}
	if pidFile := os.Getenv(helperPIDFile); pidFile != "" {
		_ = os.WriteFile(pidFile, []byte(strconv.Itoa(os.Getpid())), 0o600)
	}

	srv := mcp.NewServer(&mcp.Implementation{
		Name:    "solaris-test-mcp-server",
		Version: "1.0.0",
	}, nil)

	srv.AddTool(&mcp.Tool{
		Name:        "echo_upper",
		Description: "Echo input text in uppercase with an optional greeting.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"text": map[string]any{"type": "string"},
			},
			"required": []any{"text"},
		},
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			Text string `json:"text"`
		}
		if len(req.Params.Arguments) > 0 {
			if err := json.Unmarshal(req.Params.Arguments, &args); err != nil {
				return &mcp.CallToolResult{
					IsError: true,
					Content: []mcp.Content{&mcp.TextContent{Text: "bad arguments"}},
				}, nil
			}
		}
		prefix := os.Getenv("SOLARIS_TEST_PREFIX")
		return &mcp.CallToolResult{
			Content: []mcp.Content{
				&mcp.TextContent{Text: prefix + strings.ToUpper(args.Text)},
			},
		}, nil
	})

	srv.AddTool(&mcp.Tool{
		Name:        "always_fail",
		Description: "Returns an MCP tool error result.",
		InputSchema: map[string]any{
			"type":       "object",
			"properties": map[string]any{},
		},
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{
			IsError: true,
			Content: []mcp.Content{&mcp.TextContent{Text: "simulated-tool-failure"}},
		}, nil
	})

	switch mode {
	case "normal":
		if err := srv.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	case "stubborn":
		// Ignore SIGTERM and block after stdin EOF so Close() must enforce bounded SIGKILL.
		signal.Ignore(syscall.SIGTERM)
		_ = srv.Run(context.Background(), &mcp.StdioTransport{})
		time.Sleep(30 * time.Second)
		os.Exit(0)
	default:
		os.Exit(2)
	}
}

func helperCommand() (string, []string) {
	return os.Args[0], []string{"-test.run=^TestMCPHelperProcess$"}
}

func waitProcessGone(t *testing.T, pid int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		proc, err := os.FindProcess(pid)
		if err != nil {
			return
		}
		if err := proc.Signal(syscall.Signal(0)); err != nil {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("subprocess pid %d is still alive after %v", pid, timeout)
}

func readHelperPID(t *testing.T, pidFile string) int {
	t.Helper()
	raw, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatalf("read helper pid file: %v", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil || pid <= 0 {
		t.Fatalf("invalid helper pid %q: %v", string(raw), err)
	}
	return pid
}

func TestConnectStdioListCallAndBoundedClose(t *testing.T) {
	ctx := t.Context()
	bin, args := helperCommand()
	pidFile := filepath.Join(t.TempDir(), "normal.pid")

	conn, err := solarismcp.ConnectStdio(ctx, solarismcp.StdioServerConfig{
		Command: bin,
		Args:    args,
		Env: map[string]string{
			helperEnvKey:          "normal",
			helperPIDFile:         pidFile,
			"SOLARIS_TEST_PREFIX": "mcp:",
		},
	})
	if err != nil {
		t.Fatalf("ConnectStdio: %v", err)
	}
	if conn.ServerID() != "solaris-test-mcp-server" {
		t.Fatalf("ServerID = %q, want %q", conn.ServerID(), "solaris-test-mcp-server")
	}

	page, err := conn.ListTools(ctx, "")
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	names := make([]string, 0, len(page.Tools))
	for _, tl := range page.Tools {
		names = append(names, tl.Name)
	}
	if !slices.Contains(names, "echo_upper") || !slices.Contains(names, "always_fail") {
		t.Fatalf("expected echo_upper and always_fail in ListTools, got %v", names)
	}

	res, err := conn.CallTool(ctx, "echo_upper", map[string]any{"text": "hello world"})
	if err != nil {
		t.Fatalf("CallTool(echo_upper): %v", err)
	}
	if res.IsError || len(res.Content) != 1 || res.Content[0].Text != "mcp:HELLO WORLD" {
		t.Fatalf("unexpected CallTool(echo_upper) result: %+v", res)
	}

	errRes, err := conn.CallTool(ctx, "always_fail", nil)
	if err != nil {
		t.Fatalf("CallTool(always_fail): %v", err)
	}
	if !errRes.IsError || len(errRes.Content) != 1 || errRes.Content[0].Text != "simulated-tool-failure" {
		t.Fatalf("unexpected CallTool(always_fail) result: %+v", errRes)
	}

	pid := readHelperPID(t, pidFile)
	if err := conn.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Close must be idempotent.
	if err := conn.Close(ctx); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	waitProcessGone(t, pid, 2*time.Second)

	// Calling a closed connection returns a ServiceError.
	if _, err := conn.CallTool(ctx, "echo_upper", map[string]any{"text": "after-close"}); err == nil {
		t.Fatalf("expected error calling closed MCPConnection")
	}
}

func TestConnectStdioBoundedForceKillOnStubbornSubprocess(t *testing.T) {
	ctx := t.Context()
	bin, args := helperCommand()
	pidFile := filepath.Join(t.TempDir(), "stubborn.pid")

	conn, err := solarismcp.ConnectStdio(ctx, solarismcp.StdioServerConfig{
		Command:      bin,
		Args:         args,
		CloseTimeout: 250 * time.Millisecond,
		Env: map[string]string{
			helperEnvKey:  "stubborn",
			helperPIDFile: pidFile,
		},
	})
	if err != nil {
		t.Fatalf("ConnectStdio(stubborn): %v", err)
	}
	pid := readHelperPID(t, pidFile)

	start := time.Now()
	if err := conn.Close(ctx); err != nil {
		t.Fatalf("Close(stubborn): %v", err)
	}
	elapsed := time.Since(start)
	if elapsed > 2*time.Second {
		t.Fatalf("Close(stubborn) took too long (%v); expected bounded ~250ms kill", elapsed)
	}
	waitProcessGone(t, pid, 2*time.Second)
}

type scriptedMCPStream struct {
	events []solarisagent.ModelEvent
	idx    int
}

func (s *scriptedMCPStream) Next(context.Context) (solarisagent.ModelEvent, error) {
	if s.idx >= len(s.events) {
		return solarisagent.ModelEvent{}, io.EOF
	}
	ev := s.events[s.idx]
	s.idx++
	return ev, nil
}

func (s *scriptedMCPStream) Close() error { return nil }

type scriptedMCPProtocol struct {
	step int
}

func (p *scriptedMCPProtocol) Stream(_ context.Context, req solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
	p.step++
	in := uint64(10)
	out := uint64(5)
	if p.step == 1 {
		tc := solarisagent.ModelToolCall{
			ID:        "call_mcp_1",
			Name:      "demo_echo_upper",
			Arguments: `{"text":"solaris"}`,
		}
		return &scriptedMCPStream{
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
	// Step 2: echo back the observed tool receipt content from messages.
	var toolContent string
	for _, m := range req.Messages {
		if m["role"] == "tool" {
			toolContent = fmt.Sprint(m["content"])
		}
	}
	reply := "observed:" + toolContent
	return &scriptedMCPStream{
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

func TestStdioConnectorIntegrationWithAgentServer(t *testing.T) {
	ctx := t.Context()
	bin, args := helperCommand()
	pidFile := filepath.Join(t.TempDir(), "server-mcp.pid")

	provider := map[string]any{
		"id":      "mock",
		"type":    "chat-completions",
		"baseUrl": "https://api.example.com/v1",
		"auth": map[string]any{
			"scheme":        "bearer",
			"credentialRef": "MOCK_KEY",
		},
		"models": []any{
			map[string]any{
				"id":              "gpt-test",
				"contextTokens":   128_000,
				"maxOutputTokens": 4_096,
			},
		},
	}

	profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "assistant",
		Instructions: "Use MCP tools when helpful.",
		Tools:        []string{"demo_echo_upper"},
		Models: solarisagent.ProfileModelsOptions{
			Default: "mock/gpt-test",
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	// 1. Unbound MCPToolSource (no Connection, no Connector) -> 400 unsupported-capability { capability: "mcp" }.
	unboundSrc, err := solarisagent.DefineMCPTools(solarisagent.MCPToolSourceOptions{
		Command: append([]string{bin}, args...),
	})
	if err != nil {
		t.Fatalf("DefineMCPTools(unbound): %v", err)
	}
	if _, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(t.TempDir(), "unbound"),
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID: "assistant",
		MCPSources:       []*solarisagent.MCPToolSource{unboundSrc},
	}); err == nil {
		t.Fatalf("expected 400 unsupported-capability for unbound MCPToolSource")
	} else {
		se, ok := solarisagent.AsServiceError(err)
		if !ok || se.Code != "unsupported-capability" || se.Status != 400 || se.Details["capability"] != "mcp" {
			t.Fatalf("unexpected unbound MCP error: %#v", err)
		}
	}

	// 2. Bound MCPToolSource via StdioConnector registers tools, executes end-to-end, and shuts down on AgentServer.Close.
	mcpSrc, err := solarisagent.DefineMCPTools(solarisagent.MCPToolSourceOptions{
		Command:    append([]string{bin}, args...),
		NamePrefix: "demo",
		Env: map[string]string{
			helperEnvKey:          "normal",
			helperPIDFile:         pidFile,
			"SOLARIS_TEST_PREFIX": "ok:",
		},
		Connector: solarismcp.StdioConnector{},
	})
	if err != nil {
		t.Fatalf("DefineMCPTools(connected): %v", err)
	}

	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(t.TempDir(), "connected"),
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID: "assistant",
		MCPSources:       []*solarisagent.MCPToolSource{mcpSrc},
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-test", nil
		},
		Protocol: &scriptedMCPProtocol{},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer with StdioConnector: %v", err)
	}

	tools, err := srv.ListTools(&solarisagent.ToolListFilter{Kind: "mcp"})
	if err != nil {
		t.Fatalf("AgentServer.ListTools(kind=mcp): %v", err)
	}
	if len(tools) != 2 {
		t.Fatalf("expected 2 registered MCP tools, got %d (%+v)", len(tools), tools)
	}

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "mcp-e2e"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if _, err := sess.Submit(ctx, "", "run mcp tool"); err != nil {
		t.Fatalf("Session.Submit: %v", err)
	}
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("Session.WhenIdle: %v", err)
	}
	resp, err := sess.LastResponse("")
	if err != nil {
		t.Fatalf("Session.LastResponse: %v", err)
	}
	if !strings.Contains(fmt.Sprint(resp["output"]), "ok:SOLARIS") {
		t.Fatalf("expected MCP tool output 'ok:SOLARIS' in final reply, got %v", resp["output"])
	}

	pid := readHelperPID(t, pidFile)
	if err := sess.Close(ctx); err != nil {
		t.Fatalf("Session.Close: %v", err)
	}
	if err := srv.Close(ctx); err != nil {
		t.Fatalf("AgentServer.Close: %v", err)
	}
	waitProcessGone(t, pid, 2*time.Second)
}
