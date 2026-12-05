// Package wire provides Solaris Go SDK's shared Layer 2 streaming wire types,
// incremental HTML SSE §9.2.6 parser, 5-field usage normalization, prose-free transport
// diagnostics, HTTP(S) proxy & no_proxy routing, unified error envelope classification,
// and shared SSE HTTP opener/driver.
//
// Imports only stdlib, L0 (internal/errors, internal/util), L1 (internal/definitions),
// and internal/llm/projection.
package wire

import (
	"context"
	"slices"
)

// ModelTool describes one callable function tool presented to the model on wire.
type ModelTool struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  map[string]any `json:"parameters"`
}

// ModelToolCall is one finalized tool call declared in an assistant reply.
type ModelToolCall struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

// ModelRequest carries one frozen single-attempt model wire request.
type ModelRequest struct {
	Provider               map[string]any
	Entry                  map[string]any
	Model                  string
	ActiveModelKey         string
	ActiveModelBindingHash string
	System                 string
	Messages               []map[string]any
	Tools                  []ModelTool
	ToolChoice             string // "", "auto", "none"
	MaxOutputTokens        uint64
	ReasoningEffort        string // "", "none", "minimal", "low", "medium", "high", "xhigh", "max"
	ResponseFormat         map[string]any
	Credential             string
	StreamIdleTimeoutMS    uint64
}

// Usage holds the 5 canonical non-negative token usage dimensions.
// Nil fields indicate unreported dimensions (never fabricated as zero).
type Usage struct {
	Input      *uint64 `json:"input,omitempty"`
	Output     *uint64 `json:"output,omitempty"`
	CacheRead  *uint64 `json:"cacheRead,omitempty"`
	CacheWrite *uint64 `json:"cacheWrite,omitempty"`
	Reasoning  *uint64 `json:"reasoning,omitempty"`
}

// IsEmpty reports whether all 5 usage dimensions are unset.
func (u Usage) IsEmpty() bool {
	return u.Input == nil && u.Output == nil && u.CacheRead == nil && u.CacheWrite == nil && u.Reasoning == nil
}

// Clone returns an independent deep copy of Usage.
func (u Usage) Clone() Usage {
	var out Usage
	if u.Input != nil {
		v := *u.Input
		out.Input = &v
	}
	if u.Output != nil {
		v := *u.Output
		out.Output = &v
	}
	if u.CacheRead != nil {
		v := *u.CacheRead
		out.CacheRead = &v
	}
	if u.CacheWrite != nil {
		v := *u.CacheWrite
		out.CacheWrite = &v
	}
	if u.Reasoning != nil {
		v := *u.Reasoning
		out.Reasoning = &v
	}
	return out
}

// HasField reports whether the named usage dimension is populated.
func (u Usage) HasField(field string) bool {
	switch field {
	case "input":
		return u.Input != nil
	case "output":
		return u.Output != nil
	case "cacheRead":
		return u.CacheRead != nil
	case "cacheWrite":
		return u.CacheWrite != nil
	case "reasoning":
		return u.Reasoning != nil
	default:
		return false
	}
}

// Merge folds all populated fields from incoming into u without erasing existing counts.
func (u *Usage) Merge(incoming Usage) {
	if incoming.Input != nil {
		v := *incoming.Input
		u.Input = &v
	}
	if incoming.Output != nil {
		v := *incoming.Output
		u.Output = &v
	}
	if incoming.CacheRead != nil {
		v := *incoming.CacheRead
		u.CacheRead = &v
	}
	if incoming.CacheWrite != nil {
		v := *incoming.CacheWrite
		u.CacheWrite = &v
	}
	if incoming.Reasoning != nil {
		v := *incoming.Reasoning
		u.Reasoning = &v
	}
}

// ToMap serializes populated usage dimensions to a JSON-shaped map.
func (u Usage) ToMap() map[string]any {
	out := make(map[string]any, 5)
	if u.Input != nil {
		out["input"] = *u.Input
	}
	if u.Output != nil {
		out["output"] = *u.Output
	}
	if u.CacheRead != nil {
		out["cacheRead"] = *u.CacheRead
	}
	if u.CacheWrite != nil {
		out["cacheWrite"] = *u.CacheWrite
	}
	if u.Reasoning != nil {
		out["reasoning"] = *u.Reasoning
	}
	return out
}

// EventKind tags one streaming ModelEvent produced by a ModelStream.
type EventKind string

const (
	EventTextDelta      EventKind = "text_delta"
	EventReasoningDelta EventKind = "reasoning_delta"
	EventToolCall       EventKind = "tool_call"
	EventUsage          EventKind = "usage"
	EventDone           EventKind = "done"
	EventError          EventKind = "error"
)

// ModelEvent is one incremental or terminal event yielded by ModelStream.Next.
type ModelEvent struct {
	Kind        EventKind
	Text        string           // text_delta / reasoning_delta chunk, or done assembled text
	BlockIndex  int              // 0-based content block index for deltas (-1 when unset)
	ToolCall    *ModelToolCall   // tool_call payload
	Usage       *Usage           // usage / done cumulative usage
	FinalFields []string         // usage / done confirmed final usage fields
	StopReason  string           // done: "stop" | "tools" | "length"
	Blocks      []map[string]any // done: ordered content blocks (text / reasoning)
	ToolCalls   []ModelToolCall  // done: finalized tool calls (empty when StopReason == "length")
	Err         error            // error payload
}

// CloneFinalFields returns an independent copy of fields (nil when empty).
func CloneFinalFields(fields []string) []string {
	if len(fields) == 0 {
		return nil
	}
	return slices.Clone(fields)
}

// ModelStream is a pull-based single-attempt streaming event iterator.
// Next returns (ModelEvent{}, io.EOF) upon clean stream completion.
type ModelStream interface {
	Next(ctx context.Context) (ModelEvent, error)
	Close() error
}

// Protocol opens a single-attempt ModelStream for a frozen ModelRequest.
// Retry policy belongs to runtime/execution, never to Protocol implementations.
type Protocol interface {
	Stream(ctx context.Context, req ModelRequest) (ModelStream, error)
}
