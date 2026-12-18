package definitions

import (
	"context"
	"maps"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// MCPToolListing describes one tool exposed by an MCP server.
type MCPToolListing struct {
	Name        string
	Description string
	InputSchema map[string]any
}

// MCPToolPage is one page of tools returned by MCPClient.ListTools.
type MCPToolPage struct {
	Tools      []MCPToolListing
	NextCursor string
}

// MCPContent is one content block returned by MCPClient.CallTool.
type MCPContent struct {
	Type string
	Text string
}

// MCPCallResult is the result of calling one remote MCP tool.
type MCPCallResult struct {
	IsError bool
	Content []MCPContent
}

// MCPClient is the pure-stdlib transport contract implemented by optional MCP adapters (such as go/mcp).
type MCPClient interface {
	ListTools(ctx context.Context, cursor string) (*MCPToolPage, error)
	CallTool(ctx context.Context, name string, args map[string]any) (*MCPCallResult, error)
	Close(ctx context.Context) error
}

// MCPConnection holds a connected MCPClient and its discovered tool catalog.
type MCPConnection struct {
	ServerID string
	Client   MCPClient
	Tools    []MCPToolListing
}

// Close closes the underlying MCPClient connection.
func (c *MCPConnection) Close(ctx context.Context) error {
	if c == nil || c.Client == nil {
		return nil
	}
	return c.Client.Close(ctx)
}

// MCPConnector establishes a live MCPConnection from a declarative MCPToolSource.
type MCPConnector interface {
	Connect(ctx context.Context, source *MCPToolSource) (*MCPConnection, error)
}

// MCPToolSourceOptions configures an MCPToolSource declaration.
type MCPToolSourceOptions struct {
	Command    []string
	Env        map[string]string
	NamePrefix string
	Connection *MCPConnection
	Connector  MCPConnector
}

// MCPToolSource declares an external MCP tool source with an optional pre-established Connection or Connector.
type MCPToolSource struct {
	Command    []string
	Env        map[string]string
	NamePrefix string
	Connection *MCPConnection
	Connector  MCPConnector
}

// DefineMCPTools validates opts and returns an independent MCPToolSource declaration.
// Either a non-empty Command (all elements non-empty) or a pre-bound Connection must be supplied.
func DefineMCPTools(opts MCPToolSourceOptions) (*MCPToolSource, error) {
	if opts.Connection == nil {
		if len(opts.Command) == 0 {
			return nil, errors.NewService("invalid-tool", 400, "", nil)
		}
		for _, arg := range opts.Command {
			if arg == "" {
				return nil, errors.NewService("invalid-tool", 400, "", nil)
			}
		}
	} else {
		for _, arg := range opts.Command {
			if arg == "" {
				return nil, errors.NewService("invalid-tool", 400, "", nil)
			}
		}
	}
	return &MCPToolSource{
		Command:    slices.Clone(opts.Command),
		Env:        maps.Clone(opts.Env),
		NamePrefix: opts.NamePrefix,
		Connection: opts.Connection,
		Connector:  opts.Connector,
	}, nil
}

// ConvertMCPConnectionTools adapts a connected MCPConnection's tool listings into ToolDefinitions with Kind="mcp".
func ConvertMCPConnectionTools(source *MCPToolSource, conn *MCPConnection) ([]*ToolDefinition, error) {
	if conn == nil || conn.Client == nil {
		return nil, errors.NewService("invalid-tool", 400, "", map[string]any{"reason": "mcp-source-not-connected"})
	}
	prefix := ""
	if source != nil {
		prefix = source.NamePrefix
	}
	out := make([]*ToolDefinition, 0, len(conn.Tools))
	for _, listing := range conn.Tools {
		fullName := listing.Name
		if prefix != "" {
			fullName = prefix + "_" + listing.Name
		}
		desc := listing.Description
		if desc == "" {
			desc = "MCP tool " + listing.Name
		}
		schema := map[string]any{"type": "object"}
		if listing.InputSchema != nil {
			schema, _ = util.DeepCloneJSON(listing.InputSchema).(map[string]any)
			if schema == nil {
				schema = map[string]any{"type": "object"}
			}
		}
		remoteName := listing.Name
		client := conn.Client
		execFn := func(ctx context.Context, args any, _ ToolContext) (any, error) {
			var argMap map[string]any
			if m, ok := args.(map[string]any); ok {
				argMap = m
			}
			res, err := client.CallTool(ctx, remoteName, argMap)
			if err != nil {
				return nil, err
			}
			if res == nil {
				return "", nil
			}
			var parts []string
			for _, block := range res.Content {
				if block.Type == "" || block.Type == "text" {
					parts = append(parts, block.Text)
				}
			}
			text := strings.Join(parts, "\n")
			if res.IsError {
				var details map[string]any
				if text != "" {
					details = map[string]any{"message": text}
				}
				return nil, errors.NewService("tool-failed", 400, "", details)
			}
			return text, nil
		}
		td, err := DefineTool(ToolOptions{
			Name:        fullName,
			Description: desc,
			Parameters:  schema,
			Execute:     execFn,
			Kind:        "mcp",
		})
		if err != nil {
			return nil, err
		}
		out = append(out, td)
	}
	return out, nil
}
