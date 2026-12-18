// Package solarismcp provides optional stdio Model Context Protocol (MCP)
// client connectivity for the Solaris Agent Go SDK using the official
// github.com/modelcontextprotocol/go-sdk v1.4.0.
//
// This module depends ONLY on the public root package
// github.com/LordCasser/solaris-agent/go/v2, the official Go MCP SDK, and the Go
// standard library (zero imports from go/internal/...).
package solarismcp

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"

	solarisagent "github.com/LordCasser/solaris-agent/go/v2"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	// DefaultCloseTimeout is the default bounded graceful shutdown window before force-killing
	// the MCP stdio subprocess so no orphan child processes leak.
	DefaultCloseTimeout = 250 * time.Millisecond

	// DefaultClientName is the default MCP client implementation name sent during initialize.
	DefaultClientName = "solaris-agent"

	// DefaultClientVersion is the default MCP client implementation version sent during initialize.
	DefaultClientVersion = "1.3.0"
)

// StdioServerConfig configures a stdio MCP subprocess connection opened via ConnectStdio.
type StdioServerConfig struct {
	Command       string
	Args          []string
	Env           map[string]string
	Dir           string
	ClientName    string
	ClientVersion string
	CloseTimeout  time.Duration
}

// StdioConnector implements solarisagent.MCPConnector by launching stdio MCP subprocesses
// declared in solarisagent.MCPToolSource.
type StdioConnector struct {
	Dir           string
	ClientName    string
	ClientVersion string
	CloseTimeout  time.Duration
}

var (
	_ solarisagent.MCPConnector = StdioConnector{}
	_ solarisagent.MCPConnector = (*StdioConnector)(nil)
	_ solarisagent.MCPClient    = (*MCPConnection)(nil)
)

// Connect launches the stdio MCP server described by source, discovers its full tool catalog,
// and returns a connected *solarisagent.MCPConnection ready for AgentServer registration.
func (c StdioConnector) Connect(ctx context.Context, source *solarisagent.MCPToolSource) (*solarisagent.MCPConnection, error) {
	if source == nil || len(source.Command) == 0 || source.Command[0] == "" {
		return nil, solarisagent.NewServiceError("invalid-tool", 400, "mcp source missing command", map[string]any{
			"field": "command",
		})
	}
	conn, err := ConnectStdio(ctx, StdioServerConfig{
		Command:       source.Command[0],
		Args:          slices.Clone(source.Command[1:]),
		Env:           maps.Clone(source.Env),
		Dir:           c.Dir,
		ClientName:    c.ClientName,
		ClientVersion: c.ClientVersion,
		CloseTimeout:  c.CloseTimeout,
	})
	if err != nil {
		return nil, err
	}
	return conn.AsSolarisConnection(), nil
}

// MCPConnection wraps a live official MCP stdio ClientSession and its subprocess handle,
// implementing solarisagent.MCPClient with bounded graceful-then-forced Close semantics.
type MCPConnection struct {
	session      *mcp.ClientSession
	cmd          *exec.Cmd
	closeTimeout time.Duration
	serverID     string

	mu     sync.RWMutex
	closed bool
	tools  []solarisagent.MCPToolListing

	closeOnce sync.Once
	closeErr  error
}

// ConnectStdio spawns the configured stdio MCP server, completes the MCP initialize handshake,
// and eagerly discovers all paginated tools exposed by the server. If initialization or tool
// discovery fails, the subprocess is terminated cleanly before returning an error.
func ConnectStdio(ctx context.Context, cfg StdioServerConfig) (*MCPConnection, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(cfg.Command) == "" {
		return nil, solarisagent.NewServiceError("invalid-tool", 400, "mcp stdio command is required", map[string]any{
			"field": "command",
		})
	}

	closeTimeout := cfg.CloseTimeout
	if closeTimeout <= 0 {
		closeTimeout = DefaultCloseTimeout
	}
	clientName := cmp.Or(strings.TrimSpace(cfg.ClientName), DefaultClientName)
	clientVersion := cmp.Or(strings.TrimSpace(cfg.ClientVersion), DefaultClientVersion)

	cmd := exec.Command(cfg.Command, cfg.Args...)
	cmd.Dir = cfg.Dir
	if len(cfg.Env) > 0 {
		cmd.Env = mergeEnv(os.Environ(), cfg.Env)
	}

	// Budget stdin-close wait and SIGTERM wait so CommandTransport.Close fits inside closeTimeout.
	terminateStep := max(closeTimeout/2, 10*time.Millisecond)
	transport := &mcp.CommandTransport{
		Command:           cmd,
		TerminateDuration: terminateStep,
	}

	client := mcp.NewClient(&mcp.Implementation{
		Name:    clientName,
		Version: clientVersion,
	}, nil)

	session, err := client.Connect(ctx, transport, nil)
	if err != nil {
		// Ensure any partially-started subprocess does not remain orphaned.
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
		return nil, solarisagent.NewServiceError("tool-failed", 502, "failed to connect to stdio mcp server", map[string]any{
			"command": cfg.Command,
		}).WithCause(err)
	}

	serverID := cfg.Command
	if initRes := session.InitializeResult(); initRes != nil && initRes.ServerInfo != nil && initRes.ServerInfo.Name != "" {
		serverID = initRes.ServerInfo.Name
	}

	conn := &MCPConnection{
		session:      session,
		cmd:          cmd,
		closeTimeout: closeTimeout,
		serverID:     serverID,
	}

	// Eagerly discover all paginated tools so AsSolarisConnection() and Tools() are immediately ready.
	var allTools []solarisagent.MCPToolListing
	seenCursors := make(map[string]struct{})
	cursor := ""
	for {
		page, listErr := conn.ListTools(ctx, cursor)
		if listErr != nil {
			_ = conn.Close(context.Background())
			return nil, listErr
		}
		allTools = append(allTools, page.Tools...)
		if page.NextCursor == "" {
			break
		}
		if _, dup := seenCursors[page.NextCursor]; dup {
			break
		}
		seenCursors[page.NextCursor] = struct{}{}
		cursor = page.NextCursor
	}
	conn.tools = allTools

	return conn, nil
}

// ServerID returns the remote MCP server name (or command fallback).
func (c *MCPConnection) ServerID() string {
	if c == nil {
		return ""
	}
	return c.serverID
}

// Tools returns an independent copy of the tool catalog discovered during ConnectStdio.
func (c *MCPConnection) Tools() []solarisagent.MCPToolListing {
	if c == nil {
		return nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return cloneToolListings(c.tools)
}

// AsSolarisConnection adapts this live connection into a *solarisagent.MCPConnection
// suitable for solarisagent.MCPToolSourceOptions.Connection or MCPConnector.Connect.
func (c *MCPConnection) AsSolarisConnection() *solarisagent.MCPConnection {
	if c == nil {
		return nil
	}
	return &solarisagent.MCPConnection{
		ServerID: c.serverID,
		Client:   c,
		Tools:    c.Tools(),
	}
}

// ListTools queries one page of tools from the connected MCP server.
func (c *MCPConnection) ListTools(ctx context.Context, cursor string) (*solarisagent.MCPToolPage, error) {
	if c == nil || c.isClosed() {
		return nil, solarisagent.NewServiceError("tool-failed", 400, "mcp connection closed", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var params *mcp.ListToolsParams
	if cursor != "" {
		params = &mcp.ListToolsParams{Cursor: cursor}
	}
	res, err := c.session.ListTools(ctx, params)
	if err != nil {
		return nil, solarisagent.NewServiceError("tool-failed", 502, "mcp tools/list failed", nil).WithCause(err)
	}
	if res == nil {
		return &solarisagent.MCPToolPage{}, nil
	}
	out := &solarisagent.MCPToolPage{
		Tools:      make([]solarisagent.MCPToolListing, 0, len(res.Tools)),
		NextCursor: res.NextCursor,
	}
	for _, t := range res.Tools {
		if t == nil {
			continue
		}
		out.Tools = append(out.Tools, solarisagent.MCPToolListing{
			Name:        t.Name,
			Description: t.Description,
			InputSchema: normalizeInputSchema(t.InputSchema),
		})
	}
	return out, nil
}

// CallTool invokes one remote tool on the connected MCP server.
func (c *MCPConnection) CallTool(ctx context.Context, name string, args map[string]any) (*solarisagent.MCPCallResult, error) {
	if c == nil || c.isClosed() {
		return nil, solarisagent.NewServiceError("tool-failed", 400, "mcp connection closed", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if args == nil {
		args = map[string]any{}
	}
	res, err := c.session.CallTool(ctx, &mcp.CallToolParams{
		Name:      name,
		Arguments: args,
	})
	if err != nil {
		return nil, solarisagent.NewServiceError("tool-failed", 502, "mcp tools/call failed", map[string]any{
			"tool": name,
		}).WithCause(err)
	}
	if res == nil {
		return &solarisagent.MCPCallResult{}, nil
	}
	blocks := make([]solarisagent.MCPContent, 0, len(res.Content))
	for _, item := range res.Content {
		if item == nil {
			continue
		}
		blocks = append(blocks, convertMCPContent(item))
	}
	if len(blocks) == 0 && res.StructuredContent != nil {
		if raw, mErr := json.Marshal(res.StructuredContent); mErr == nil {
			blocks = append(blocks, solarisagent.MCPContent{
				Type: "text",
				Text: string(raw),
			})
		}
	}
	return &solarisagent.MCPCallResult{
		IsError: res.IsError,
		Content: blocks,
	}, nil
}

// Close closes the MCP session and terminates the stdio subprocess within a bounded
// graceful window (CloseTimeout, defaulting to 250ms), forcibly killing the child
// process if it does not exit promptly so no orphan subprocesses leak. Idempotent.
func (c *MCPConnection) Close(ctx context.Context) error {
	if c == nil {
		return nil
	}
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.mu.Unlock()

		if c.session == nil {
			return
		}

		done := make(chan error, 1)
		go func() {
			done <- c.session.Close()
		}()

		timeout := c.closeTimeout
		if timeout <= 0 {
			timeout = DefaultCloseTimeout
		}
		waitCtx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()

		var ctxDone <-chan struct{}
		if ctx != nil {
			ctxDone = ctx.Done()
		}

		select {
		case err := <-done:
			c.closeErr = sanitizeCloseErr(err)
			return
		case <-waitCtx.Done():
		case <-ctxDone:
		}

		// Graceful shutdown window elapsed; forcibly kill the subprocess so CommandTransport's
		// cmd.Wait() unblocks immediately and no orphan child process survives.
		if c.cmd != nil && c.cmd.Process != nil {
			_ = c.cmd.Process.Kill()
		}

		// Reap the close goroutine cleanly within a short bounded grace window.
		reapTimer := time.NewTimer(time.Second)
		defer reapTimer.Stop()
		select {
		case err := <-done:
			c.closeErr = sanitizeCloseErr(err)
		case <-reapTimer.C:
		}
	})
	return c.closeErr
}

func (c *MCPConnection) isClosed() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.closed
}

func sanitizeCloseErr(err error) error {
	if err == nil {
		return nil
	}
	// Normal shutdown via forced kill or already-exited child should not fail Close idempotently.
	if errors.Is(err, os.ErrProcessDone) {
		return nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return nil
	}
	return err
}

func mergeEnv(base []string, overrides map[string]string) []string {
	merged := make(map[string]string, len(base)+len(overrides))
	for _, kv := range base {
		k, v, ok := strings.Cut(kv, "=")
		if ok {
			merged[k] = v
		}
	}
	maps.Copy(merged, overrides)
	keys := slices.Sorted(maps.Keys(merged))
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+merged[k])
	}
	return out
}

func normalizeInputSchema(raw any) map[string]any {
	if raw == nil {
		return map[string]any{"type": "object"}
	}
	if m, ok := raw.(map[string]any); ok {
		b, err := json.Marshal(m)
		if err == nil {
			var cloned map[string]any
			if err := json.Unmarshal(b, &cloned); err == nil && cloned != nil {
				return cloned
			}
		}
		return maps.Clone(m)
	}
	b, err := json.Marshal(raw)
	if err != nil {
		return map[string]any{"type": "object"}
	}
	var out map[string]any
	if err := json.Unmarshal(b, &out); err != nil || out == nil {
		return map[string]any{"type": "object"}
	}
	return out
}

func convertMCPContent(item mcp.Content) solarisagent.MCPContent {
	switch c := item.(type) {
	case *mcp.TextContent:
		return solarisagent.MCPContent{
			Type: "text",
			Text: c.Text,
		}
	case *mcp.EmbeddedResource:
		if c.Resource != nil && c.Resource.Text != "" {
			return solarisagent.MCPContent{
				Type: "text",
				Text: c.Resource.Text,
			}
		}
	}
	raw, err := json.Marshal(item)
	if err != nil {
		return solarisagent.MCPContent{Type: "text"}
	}
	return solarisagent.MCPContent{
		Type: "text",
		Text: string(raw),
	}
}

func cloneToolListings(in []solarisagent.MCPToolListing) []solarisagent.MCPToolListing {
	if len(in) == 0 {
		return nil
	}
	out := make([]solarisagent.MCPToolListing, len(in))
	for i, item := range in {
		out[i] = solarisagent.MCPToolListing{
			Name:        item.Name,
			Description: item.Description,
			InputSchema: normalizeInputSchema(item.InputSchema),
		}
	}
	return out
}
