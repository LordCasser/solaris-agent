// Package anthropic implements the built-in Anthropic Messages (`POST .../messages`)
// streaming wire adapter (Layer 2, subRank 2).
//
// Manages deterministic `cache_control: {"type": "ephemeral"}` breakpoints (strictly <= 4),
// Extended Thinking (`thinking: {"type": "enabled", "budget_tokens": ...}`) with exact
// `last_pure_user_idx` & `emittedAsstSigned` safety invariants, Layer 7 notice stripping
// prior to Breakpoint 3 & thinking evaluation, same-origin thinking signature gating,
// and total-semantics 5-field Usage normalization.
//
// Disjoint from chat and responses: imports only stdlib, L0 (errors, util),
// L1 (definitions), internal/llm/projection, and internal/llm/wire.
package anthropic

import (
	"cmp"
	"context"
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/internal/errors"
	"github.com/LordCasser/solaris-agent/go/internal/llm/projection"
	"github.com/LordCasser/solaris-agent/go/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/internal/util"
)

const defaultAnthropicVersion = "2023-06-01"

// ==================== 1. Outbound Request Encoding ====================

func ephemeralCacheControl() map[string]any {
	return map[string]any{"type": "ephemeral"}
}

func anthropicContentParts(content string, parts []map[string]any) []map[string]any {
	blocks := make([]map[string]any, 0, len(parts)+1)
	sawText := false
	for _, p := range parts {
		switch projection.StringField(p, "type") {
		case "text":
			if t := projection.StringField(p, "text"); t != "" {
				sawText = true
				blocks = append(blocks, map[string]any{"type": "text", "text": t})
			}
		case "image":
			if mime, data, ok := projection.LiveImagePart(p); ok {
				blocks = append(blocks, map[string]any{
					"type": "image",
					"source": map[string]any{
						"type":       "base64",
						"media_type": mime,
						"data":       data,
					},
				})
			}
		}
	}
	if !sawText && content != "" {
		blocks = slices.Insert(blocks, 0, map[string]any{"type": "text", "text": content})
	}
	return blocks
}

func pushUserBlocks(
	messages *[]map[string]any,
	emittedAsstSigned *[]bool,
	toolResults []map[string]any,
	otherBlocks []map[string]any,
) {
	if len(toolResults) == 0 && len(otherBlocks) == 0 {
		return
	}
	if n := len(*messages); n > 0 {
		last := (*messages)[n-1]
		if projection.StringField(last, "role") == "user" {
			if arr, ok := last["content"].([]map[string]any); ok {
				// Anthropic requires `tool_result` blocks at the front of the `user` content array.
				if len(toolResults) > 0 {
					insertPos := len(arr)
					for i, b := range arr {
						if projection.StringField(b, "type") != "tool_result" {
							insertPos = i
							break
						}
					}
					arr = slices.Insert(arr, insertPos, toolResults...)
				}
				arr = append(arr, otherBlocks...)
				last["content"] = arr
				return
			}
		}
	}
	content := make([]map[string]any, 0, len(toolResults)+len(otherBlocks))
	content = append(content, toolResults...)
	content = append(content, otherBlocks...)
	*messages = append(*messages, map[string]any{
		"role":    "user",
		"content": content,
	})
	*emittedAsstSigned = append(*emittedAsstSigned, true)
}

func pushAssistantBlocks(
	messages *[]map[string]any,
	emittedAsstSigned *[]bool,
	ablocks []map[string]any,
	thisAsstSigned bool,
) {
	if len(ablocks) == 0 {
		return
	}
	if n := len(*messages); n > 0 {
		last := (*messages)[n-1]
		if projection.StringField(last, "role") == "assistant" {
			if arr, ok := last["content"].([]map[string]any); ok {
				// Never place `thinking` / `redacted_thinking` after existing `text` / `tool_use`
				// blocks when merging consecutive assistant messages, and mark the merged message
				// unsigned if incoming blocks were unsigned or thinking blocks had to be stripped.
				strippedThinking := false
				filtered := make([]map[string]any, 0, len(ablocks))
				for _, b := range ablocks {
					bt := projection.StringField(b, "type")
					if bt == "thinking" || bt == "redacted_thinking" {
						strippedThinking = true
					} else {
						filtered = append(filtered, b)
					}
				}
				last["content"] = append(arr, filtered...)
				if !thisAsstSigned || strippedThinking {
					(*emittedAsstSigned)[len(*emittedAsstSigned)-1] = false
				}
				return
			}
		}
	}
	*messages = append(*messages, map[string]any{
		"role":    "assistant",
		"content": ablocks,
	})
	*emittedAsstSigned = append(*emittedAsstSigned, thisAsstSigned)
}

func resolveThinkingBudget(entry map[string]any, effort string) (uint64, bool) {
	if entry != nil {
		if budgets, ok := projection.MapField(entry, "thinkingBudgets"); ok {
			if n, ok := util.ParseSafeNonNegInt(budgets[effort]); ok && n > 0 {
				return n, true
			}
		}
	}
	if def, ok := definitions.DefaultThinkingBudgets[effort]; ok {
		return def, true
	}
	return 0, false
}

// BuildWireBody builds the Anthropic Messages POST JSON body with deterministic
// `cache_control` breakpoints, Extended Thinking safety checks, and Layer 7 notice folding.
func BuildWireBody(req wire.ModelRequest) (map[string]any, error) {
	var sysParts []string
	if req.System != "" {
		sysParts = append(sysParts, req.System)
	}
	messages := make([]map[string]any, 0, len(req.Messages)+2)
	emittedAsstSigned := make([]bool, 0, len(req.Messages)+2)

	activeKey := projection.ActiveModelKey(req.Provider, req.Entry, req.ActiveModelKey, req.Model)
	activeHash := req.ActiveModelBindingHash

	// Step 1: Unconditionally strip ALL trailing transient Layer 7 notice events BEFORE building
	// durable `messages`, placing Breakpoint 3, and evaluating Extended Thinking (`lastPureUserIdx`).
	durableMsgs, trailingNotices := projection.StripTrailingLayer7Notices(req.Messages)
	// Step 2: Deterministic real tool ID compliance mapping.
	toolIDMap := projection.BuildProtocolToolIDMap(durableMsgs, "anthropic-messages")

	// Step 3: Encode durable messages.
	for _, msg := range durableMsgs {
		role := cmp.Or(projection.StringField(msg, "role"), "user")
		contentStr := projection.StringField(msg, "content")
		parts := projection.ExtractParts(msg)

		switch role {
		case "system":
			if contentStr != "" {
				sysParts = append(sysParts, contentStr)
			}
		case "user":
			ublocks := anthropicContentParts(contentStr, parts)
			if len(ublocks) == 0 {
				ublocks = append(ublocks, map[string]any{"type": "text", "text": " "})
			}
			pushUserBlocks(&messages, &emittedAsstSigned, nil, ublocks)
		case "event":
			// If preceded by `role == "tool"`, `pushUserBlocks` merges this event into that
			// `tool_result`-bearing `user` message (so `route_handoff` after a foreign tool turn
			// NEVER updates `lastPureUserIdx` or falsely re-enables Extended Thinking).
			// Standalone `role == "event"` forms a pure `user` message and DOES update `lastPureUserIdx`.
			var ublocks []map[string]any
			if projection.IsCompactedContextAnchor(msg) {
				ublocks = anthropicContentParts(contentStr, parts)
			} else {
				wrapped := projection.ProjectRuntimeEventText(msg)
				ublocks = make([]map[string]any, 0, len(parts)+1)
				ublocks = append(ublocks, map[string]any{"type": "text", "text": wrapped})
				for _, p := range parts {
					if mime, data, ok := projection.LiveImagePart(p); ok {
						ublocks = append(ublocks, map[string]any{
							"type": "image",
							"source": map[string]any{
								"type":       "base64",
								"media_type": mime,
								"data":       data,
							},
						})
					}
				}
			}
			if len(ublocks) == 0 {
				ublocks = append(ublocks, map[string]any{"type": "text", "text": " "})
			}
			pushUserBlocks(&messages, &emittedAsstSigned, nil, ublocks)
		case "tool":
			var trContent any = contentStr
			if projection.HasLiveImagePart(msg) {
				trContent = anthropicContentParts(contentStr, parts)
			}
			var mappedID any
			if rawCID, ok := msg["callId"].(string); ok {
				mappedID = projection.MapWireToolID(rawCID, toolIDMap)
			} else {
				mappedID = msg["callId"]
			}
			tr := map[string]any{
				"type":        "tool_result",
				"tool_use_id": mappedID,
				"content":     trContent,
			}
			if isErr, ok := projection.BoolField(msg, "isError"); ok && isErr {
				tr["is_error"] = true
			}
			pushUserBlocks(&messages, &emittedAsstSigned, []map[string]any{tr}, nil)
		case "assistant":
			tcs := projection.MapSlice(msg["toolCalls"])
			ablocks := make([]map[string]any, 0, len(tcs)+2)
			sawTextBlock := false
			sameOrigin := projection.IsSameOriginModel(msg, activeKey, activeHash)

			for _, b := range projection.MapSlice(msg["blocks"]) {
				switch projection.StringField(b, "type") {
				case "reasoning":
					// Strictly replay ONLY same-origin signed `thinking` or `redacted_thinking` blocks.
					if !sameOrigin {
						continue
					}
					if sig := projection.StringField(b, "signature"); sig != "" {
						ablocks = append(ablocks, map[string]any{
							"type":      "thinking",
							"thinking":  projection.StringField(b, "text"),
							"signature": sig,
						})
					} else if redacted := projection.StringField(b, "redactedData"); redacted != "" {
						ablocks = append(ablocks, map[string]any{
							"type": "redacted_thinking",
							"data": redacted,
						})
					}
				case "text":
					if t := projection.StringField(b, "text"); t != "" {
						sawTextBlock = true
						ablocks = append(ablocks, map[string]any{"type": "text", "text": t})
					}
				}
			}
			if !sawTextBlock && contentStr != "" {
				ablocks = append(ablocks, map[string]any{"type": "text", "text": contentStr})
			}
			for _, tc := range tcs {
				parsedInput, _ := projection.SanitizeWireToolArgumentsAny(tc["arguments"])
				var mappedID any
				if rawID, ok := tc["id"].(string); ok {
					mappedID = projection.MapWireToolID(rawID, toolIDMap)
				} else {
					mappedID = tc["id"]
				}
				ablocks = append(ablocks, map[string]any{
					"type":  "tool_use",
					"id":    mappedID,
					"name":  tc["name"],
					"input": parsedInput,
				})
			}
			if len(ablocks) == 0 {
				ablocks = append(ablocks, map[string]any{"type": "text", "text": " "})
			}
			firstType := projection.StringField(ablocks[0], "type")
			thisAsstSigned := sameOrigin && (firstType == "thinking" || firstType == "redacted_thinking")
			pushAssistantBlocks(&messages, &emittedAsstSigned, ablocks, thisAsstSigned)
		}
	}

	// Anthropic API strictly requires `messages` to be non-empty and start with `role: "user"`.
	// Keep `emittedAsstSigned` strictly 1-to-1 aligned when inserting the shim.
	if len(messages) == 0 || projection.StringField(messages[0], "role") != "user" {
		messages = slices.Insert(messages, 0, map[string]any{
			"role":    "user",
			"content": []map[string]any{{"type": "text", "text": "[Conversation context]"}},
		})
		emittedAsstSigned = slices.Insert(emittedAsstSigned, 0, true)
	}

	// Breakpoint 3 (rolling history prefix): scan backwards in second-to-last durable message
	// for the last cacheable (non-thinking) block BEFORE folding trailing Layer 7 notices.
	if len(messages) >= 2 {
		histIdx := len(messages) - 2
		if arr, ok := messages[histIdx]["content"].([]map[string]any); ok {
			for i := len(arr) - 1; i >= 0; i-- {
				bt := projection.StringField(arr[i], "type")
				if bt != "thinking" && bt != "redacted_thinking" {
					arr[i]["cache_control"] = ephemeralCacheControl()
					break
				}
			}
		}
	}

	maxTokens := req.MaxOutputTokens
	if maxTokens == 0 {
		maxTokens = 4_096
	}
	limitField := cmp.Or(
		projection.StringField(req.Provider, "outputLimitField"),
		definitions.DefaultOutputLimitField("anthropic-messages"),
	)

	body := map[string]any{
		"model":    req.Model,
		"stream":   true,
		limitField: maxTokens,
	}

	// Breakpoint 2: primary static `system[0]` block; optional `responseFormat` goes in an
	// uncached secondary `system` block so KV Cache prefix remains hot.
	var systemBlocks []map[string]any
	if len(sysParts) > 0 {
		systemBlocks = append(systemBlocks, map[string]any{
			"type":          "text",
			"text":          strings.Join(sysParts, "\n\n"),
			"cache_control": ephemeralCacheControl(),
		})
	}
	if req.ResponseFormat != nil {
		js, _ := projection.MapField(req.ResponseFormat, "json_schema")
		var schema map[string]any
		if s, ok := projection.MapField(js, "schema"); ok {
			schema = s
		} else if s, ok := projection.MapField(req.ResponseFormat, "schema"); ok {
			schema = s
		} else {
			schema = map[string]any{"type": "object"}
		}
		schemaBytes, _ := util.MarshalNoEscape(schema)
		systemBlocks = append(systemBlocks, map[string]any{
			"type": "text",
			"text": "Respond ONLY with a valid JSON object strictly conforming to this JSON Schema (no markdown fences, no commentary):\n" + string(schemaBytes),
		})
	}
	if len(systemBlocks) > 0 {
		body["system"] = systemBlocks
	}

	// Breakpoint 1: last tool in `tools` array (preserved verbatim even on `sideband`).
	if len(req.Tools) > 0 {
		mapped := make([]map[string]any, len(req.Tools))
		for i, t := range req.Tools {
			mapped[i] = map[string]any{
				"name":         t.Name,
				"description":  t.Description,
				"input_schema": t.Parameters,
			}
		}
		mapped[len(mapped)-1]["cache_control"] = ephemeralCacheControl()
		body["tools"] = mapped
		if req.ToolChoice != "" {
			body["tool_choice"] = map[string]any{"type": req.ToolChoice}
		}
	}

	// Evaluate Extended Thinking safety ONCE over durable messages BEFORE folding Layer 7 notices:
	// Anthropic rejects `thinking: enabled` with HTTP 400 whenever ANY `assistant` message after
	// the last pure `user` turn (containing ZERO `tool_result` blocks) does not begin with a valid
	// same-origin signed `thinking` or `redacted_thinking` block.
	lastPureUserIdx := -1
	for i := len(messages) - 1; i >= 0; i-- {
		if projection.StringField(messages[i], "role") != "user" {
			continue
		}
		arr, ok := messages[i]["content"].([]map[string]any)
		if !ok || len(arr) == 0 {
			continue
		}
		hasToolResult := false
		for _, b := range arr {
			if projection.StringField(b, "type") == "tool_result" {
				hasToolResult = true
				break
			}
		}
		if !hasToolResult {
			lastPureUserIdx = i
			break
		}
	}
	tailStart := max(0, lastPureUserIdx+1)
	canEnableThinking := true
	for i := tailStart; i < len(messages); i++ {
		if projection.StringField(messages[i], "role") != "assistant" {
			continue
		}
		if !emittedAsstSigned[i] {
			canEnableThinking = false
			break
		}
		arr, ok := messages[i]["content"].([]map[string]any)
		if !ok || len(arr) == 0 {
			canEnableThinking = false
			break
		}
		firstType := projection.StringField(arr[0], "type")
		if firstType != "thinking" && firstType != "redacted_thinking" {
			canEnableThinking = false
			break
		}
	}

	// Step 4: Fold all transient Layer 7 notices back in original order onto the tail `user` message
	// AFTER Breakpoint 3 & Extended Thinking evaluation.
	if notices := projection.NoticeTexts(trailingNotices); len(notices) > 0 {
		noticeBlocks := make([]map[string]any, len(notices))
		for i, n := range notices {
			noticeBlocks[i] = map[string]any{"type": "text", "text": n}
		}
		pushUserBlocks(&messages, &emittedAsstSigned, nil, noticeBlocks)
	}

	// Effort -> thinking.budget_tokens mapping.
	if canEnableThinking && req.ReasoningEffort != "" && req.ReasoningEffort != "none" && maxTokens >= 1_025 {
		if desired, ok := resolveThinkingBudget(req.Entry, req.ReasoningEffort); ok {
			var maxBudget uint64
			if maxTokens >= 2_048 {
				maxBudget = maxTokens - 1_024
			} else {
				maxBudget = maxTokens - 1
			}
			clamped := min(max(desired, 1_024), maxBudget)
			body["thinking"] = map[string]any{
				"type":          "enabled",
				"budget_tokens": clamped,
			}
		}
	}

	body["messages"] = messages
	return body, nil
}

// ==================== 2. Pure Synchronous AnthropicStreamDecoder ====================

type blockKind uint8

const (
	slotText blockKind = iota + 1
	slotThinking
	slotRedactedThinking
	slotToolUse
	slotIgnored
	slotClosed
)

type blockSlot struct {
	kind                 blockKind
	blockPos             int // -1 if none yet
	signature            strings.Builder
	toolID               string
	toolName             string
	partialJSON          strings.Builder
	initialInput         string
	hasInitialInput      bool
	sawNonEmptyJSONDelta bool
}

type completedToolCall struct {
	id        string
	name      string
	arguments string
}

func optionalStrWithReason(v any, reason string) (string, *wire.DecoderError) {
	if v == nil {
		return "", nil
	}
	s, ok := v.(string)
	if !ok {
		return "", wire.NewDecoderInvalid(errors.InvalidStreamError(reason))
	}
	return s, nil
}

// AnthropicStreamDecoder is the pure synchronous SSE state machine for Anthropic Messages.
type AnthropicStreamDecoder struct {
	semanticLimit      uint64
	disallowTools      bool
	semantic           uint64
	text               strings.Builder
	blocks             []map[string]any
	slots              map[uint64]*blockSlot
	toolUseCount       int
	completedToolCalls map[uint64]completedToolCall
	usageState         wire.AnthropicUsageAccumulator
	stopReason         string
	stopped            bool
	pendingToolCalls   []wire.ModelToolCall
	pendingDone        *wire.ModelEvent
}

// NewAnthropicStreamDecoder creates a pure synchronous AnthropicStreamDecoder.
func NewAnthropicStreamDecoder(semanticLimit uint64, disallowTools bool) *AnthropicStreamDecoder {
	return &AnthropicStreamDecoder{
		semanticLimit:      semanticLimit,
		disallowTools:      disallowTools,
		slots:              make(map[uint64]*blockSlot),
		completedToolCalls: make(map[uint64]completedToolCall),
	}
}

func (d *AnthropicStreamDecoder) closeBlock(cidx uint64, slot *blockSlot) {
	switch slot.kind {
	case slotThinking:
		if sig := slot.signature.String(); sig != "" {
			pos := slot.blockPos
			if pos < 0 {
				pos = len(d.blocks)
				d.blocks = append(d.blocks, map[string]any{"type": "reasoning", "text": ""})
			}
			d.blocks[pos]["signature"] = sig
		}
	case slotToolUse:
		var args string
		switch {
		case slot.sawNonEmptyJSONDelta:
			args = slot.partialJSON.String()
		case slot.hasInitialInput:
			args = slot.initialInput
		}
		d.completedToolCalls[cidx] = completedToolCall{
			id:        slot.toolID,
			name:      slot.toolName,
			arguments: args,
		}
	}
	slot.kind = slotClosed
}

// Push processes one completed SSE event frame and appends incremental delta/usage events to out.
func (d *AnthropicStreamDecoder) Push(ev wire.SSEEvent, out *[]wire.ModelEvent) *wire.DecoderError {
	trimmed := strings.TrimSpace(ev.Data)
	if trimmed == "" || trimmed == "[DONE]" {
		return nil
	}

	rawMap, err := wire.ParseJSONObjectFrame(ev.Data)
	if err != nil {
		return wire.NewDecoderInvalid(err)
	}
	evType := strings.TrimSpace(projection.StringField(rawMap, "type"))
	if evType == "" && ev.HasEvent {
		evType = strings.TrimSpace(ev.Event)
	}

	if evType == "ping" {
		return nil
	}
	if d.stopped {
		return wire.NewDecoderInvalid(errors.InvalidStreamError("unexpected-post-terminal-output"))
	}
	if evType == "error" || wire.DetectSSEErrorFrame(rawMap) {
		return wire.NewDecoderStreamError(rawMap)
	}

	switch evType {
	case "message_start":
		if rawMsg, exists := rawMap["message"]; exists && rawMsg != nil {
			msgObj, ok := rawMsg.(map[string]any)
			if !ok || msgObj == nil {
				return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-content-block"))
			}
			if rawU, hasU := msgObj["usage"]; hasU && rawU != nil {
				changed, uErr := d.usageState.Ingest(rawU)
				if uErr != nil {
					return wire.NewDecoderInvalid(uErr)
				}
				if changed {
					u, _, nErr := d.usageState.ToNormalized()
					if nErr != nil {
						return wire.NewDecoderInvalid(nErr)
					}
					*out = append(*out, wire.ModelEvent{
						Kind:       wire.EventUsage,
						BlockIndex: -1,
						Usage:      &u,
					})
				}
			}
		}

	case "content_block_start":
		cidx, ok := util.ParseSafeNonNegInt(rawMap["index"])
		if !ok {
			return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-content-block"))
		}
		cb, ok := projection.MapField(rawMap, "content_block")
		if !ok {
			return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-content-block"))
		}
		cbType, isStr := cb["type"].(string)
		if !isStr {
			return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-content-block"))
		}
		switch cbType {
		case "text":
			initText, derr := optionalStrWithReason(cb["text"], "invalid-content-block")
			if derr != nil {
				return derr
			}
			pos := -1
			if initText != "" {
				nextSem, err := wire.AddSemantic(d.semantic, initText, d.semanticLimit)
				if err != nil {
					return wire.NewDecoderInvalid(err)
				}
				d.semantic = nextSem
				d.text.WriteString(initText)
				pos = len(d.blocks)
				d.blocks = append(d.blocks, map[string]any{"type": "text", "text": initText})
				*out = append(*out, wire.ModelEvent{
					Kind:       wire.EventTextDelta,
					Text:       initText,
					BlockIndex: pos,
				})
			}
			d.slots[cidx] = &blockSlot{kind: slotText, blockPos: pos}

		case "thinking":
			initTh, derr := optionalStrWithReason(cb["thinking"], "invalid-content-block")
			if derr != nil {
				return derr
			}
			sig, derr := optionalStrWithReason(cb["signature"], "invalid-content-block")
			if derr != nil {
				return derr
			}
			if sig != "" {
				nextSem, err := wire.AddSemantic(d.semantic, sig, d.semanticLimit)
				if err != nil {
					return wire.NewDecoderInvalid(err)
				}
				d.semantic = nextSem
			}
			pos := -1
			if initTh != "" {
				nextSem, err := wire.AddSemantic(d.semantic, initTh, d.semanticLimit)
				if err != nil {
					return wire.NewDecoderInvalid(err)
				}
				d.semantic = nextSem
				pos = len(d.blocks)
				d.blocks = append(d.blocks, map[string]any{"type": "reasoning", "text": initTh})
				*out = append(*out, wire.ModelEvent{
					Kind:       wire.EventReasoningDelta,
					Text:       initTh,
					BlockIndex: pos,
				})
			}
			slot := &blockSlot{kind: slotThinking, blockPos: pos}
			if sig != "" {
				slot.signature.WriteString(sig)
			}
			d.slots[cidx] = slot

		case "redacted_thinking":
			rdata, derr := optionalStrWithReason(cb["data"], "invalid-content-block")
			if derr != nil {
				return derr
			}
			// Never emit an empty `redactedData` block (L2 attempt rejects empty string).
			pos := -1
			if rdata != "" {
				nextSem, err := wire.AddSemantic(d.semantic, rdata, d.semanticLimit)
				if err != nil {
					return wire.NewDecoderInvalid(err)
				}
				d.semantic = nextSem
				pos = len(d.blocks)
				d.blocks = append(d.blocks, map[string]any{
					"type":         "reasoning",
					"text":         "",
					"redactedData": rdata,
				})
			}
			d.slots[cidx] = &blockSlot{kind: slotRedactedThinking, blockPos: pos}

		case "tool_use":
			if d.toolUseCount >= wire.MaxToolCalls {
				return wire.NewDecoderInvalid(errors.InvalidStreamError("tool-call-limit"))
			}
			id, derr := optionalStrWithReason(cb["id"], "invalid-tool-call")
			if derr != nil {
				return derr
			}
			name, derr := optionalStrWithReason(cb["name"], "invalid-tool-call")
			if derr != nil {
				return derr
			}
			var initInput string
			hasInitInput := false
			if rawInput, exists := cb["input"]; exists && rawInput != nil {
				m, ok := rawInput.(map[string]any)
				if !ok || m == nil {
					return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-tool-call"))
				}
				if len(m) > 0 {
					b, mErr := util.MarshalNoEscape(m)
					if mErr != nil {
						return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-tool-call"))
					}
					initInput = string(b)
					nextSem, err := wire.AddSemantic(d.semantic, initInput, d.semanticLimit)
					if err != nil {
						return wire.NewDecoderInvalid(err)
					}
					d.semantic = nextSem
					hasInitInput = true
				}
			}
			d.toolUseCount++
			d.slots[cidx] = &blockSlot{
				kind:            slotToolUse,
				blockPos:        -1,
				toolID:          id,
				toolName:        name,
				initialInput:    initInput,
				hasInitialInput: hasInitInput,
			}

		default:
			// Unknown content block type (e.g. `server_tool_use`, `web_search_tool_result`).
			d.slots[cidx] = &blockSlot{kind: slotIgnored, blockPos: -1}
		}

	case "content_block_delta":
		cidx, ok := util.ParseSafeNonNegInt(rawMap["index"])
		if !ok {
			return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-content-block"))
		}
		slot, exists := d.slots[cidx]
		if !exists || slot.kind == slotClosed {
			return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-content-block"))
		}
		if slot.kind == slotIgnored {
			return nil
		}
		rawDelta, hasDelta := rawMap["delta"]
		if !hasDelta || rawDelta == nil {
			return nil
		}
		delta, ok := rawDelta.(map[string]any)
		if !ok || delta == nil {
			return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-content-block"))
		}

		switch projection.StringField(delta, "type") {
		case "text_delta":
			chunkTxt, derr := optionalStrWithReason(delta["text"], "invalid-content-block")
			if derr != nil {
				return derr
			}
			if slot.kind != slotText {
				return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-content-block"))
			}
			if chunkTxt != "" {
				nextSem, err := wire.AddSemantic(d.semantic, chunkTxt, d.semanticLimit)
				if err != nil {
					return wire.NewDecoderInvalid(err)
				}
				d.semantic = nextSem
				d.text.WriteString(chunkTxt)
				if slot.blockPos >= 0 {
					prev := projection.StringField(d.blocks[slot.blockPos], "text")
					d.blocks[slot.blockPos]["text"] = prev + chunkTxt
				} else {
					slot.blockPos = len(d.blocks)
					d.blocks = append(d.blocks, map[string]any{"type": "text", "text": chunkTxt})
				}
				*out = append(*out, wire.ModelEvent{
					Kind:       wire.EventTextDelta,
					Text:       chunkTxt,
					BlockIndex: slot.blockPos,
				})
			}

		case "thinking_delta":
			chunkTh, derr := optionalStrWithReason(delta["thinking"], "invalid-content-block")
			if derr != nil {
				return derr
			}
			if slot.kind != slotThinking {
				return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-content-block"))
			}
			if chunkTh != "" {
				nextSem, err := wire.AddSemantic(d.semantic, chunkTh, d.semanticLimit)
				if err != nil {
					return wire.NewDecoderInvalid(err)
				}
				d.semantic = nextSem
				if slot.blockPos >= 0 {
					prev := projection.StringField(d.blocks[slot.blockPos], "text")
					d.blocks[slot.blockPos]["text"] = prev + chunkTh
				} else {
					slot.blockPos = len(d.blocks)
					d.blocks = append(d.blocks, map[string]any{"type": "reasoning", "text": chunkTh})
				}
				*out = append(*out, wire.ModelEvent{
					Kind:       wire.EventReasoningDelta,
					Text:       chunkTh,
					BlockIndex: slot.blockPos,
				})
			}

		case "signature_delta":
			sigPart, derr := optionalStrWithReason(delta["signature"], "invalid-content-block")
			if derr != nil {
				return derr
			}
			if slot.kind != slotThinking {
				return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-content-block"))
			}
			if sigPart != "" {
				nextSem, err := wire.AddSemantic(d.semantic, sigPart, d.semanticLimit)
				if err != nil {
					return wire.NewDecoderInvalid(err)
				}
				d.semantic = nextSem
				slot.signature.WriteString(sigPart)
			}

		case "input_json_delta":
			part, derr := optionalStrWithReason(delta["partial_json"], "invalid-tool-call")
			if derr != nil {
				return derr
			}
			if slot.kind != slotToolUse {
				return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-content-block"))
			}
			// ONLY non-empty `partial_json` switches into incremental buffer
			// (empty "" preserves `content_block_start.tool_use.input`).
			if part != "" {
				nextSem, err := wire.AddSemantic(d.semantic, part, d.semanticLimit)
				if err != nil {
					return wire.NewDecoderInvalid(err)
				}
				d.semantic = nextSem
				slot.sawNonEmptyJSONDelta = true
				slot.partialJSON.WriteString(part)
			}
		}

	case "content_block_stop":
		if cidx, ok := util.ParseSafeNonNegInt(rawMap["index"]); ok {
			if slot, exists := d.slots[cidx]; exists && slot.kind != slotClosed {
				d.closeBlock(cidx, slot)
			}
		}

	case "message_delta":
		if rawU, hasU := rawMap["usage"]; hasU && rawU != nil {
			changed, uErr := d.usageState.Ingest(rawU)
			if uErr != nil {
				return wire.NewDecoderInvalid(uErr)
			}
			if changed {
				u, _, nErr := d.usageState.ToNormalized()
				if nErr != nil {
					return wire.NewDecoderInvalid(nErr)
				}
				*out = append(*out, wire.ModelEvent{
					Kind:       wire.EventUsage,
					BlockIndex: -1,
					Usage:      &u,
				})
			}
		}
		if rawDelta, exists := rawMap["delta"]; exists && rawDelta != nil {
			delta, ok := rawDelta.(map[string]any)
			if !ok || delta == nil {
				return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-delta"))
			}
			if rawSR, hasSR := delta["stop_reason"]; hasSR && rawSR != nil {
				sr, isStr := rawSR.(string)
				if !isStr {
					return wire.NewDecoderInvalid(errors.NewModel("unsupported-finish-reason", false, "", nil))
				}
				switch sr {
				case "":
				case "end_turn", "stop_sequence", "pause_turn", "stop":
					d.stopReason = "stop"
				case "tool_use", "tool_calls":
					d.stopReason = "tools"
				case "max_tokens", "length":
					d.stopReason = "length"
				case "model_context_window_exceeded":
					return wire.NewDecoderInvalid(errors.NewModel("context-overflow", false, "", nil))
				case "refusal":
					return wire.NewDecoderInvalid(errors.NewModel("model-error", false, "", map[string]any{
						"upstream": map[string]any{"type": "refusal"},
					}))
				default:
					return wire.NewDecoderInvalid(errors.NewModel("unsupported-finish-reason", false, "", nil))
				}
			}
		}

	case "message_stop":
		// Flush all remaining unclosed blocks in ascending `cidx` order.
		for _, cidx := range slices.Sorted(maps.Keys(d.slots)) {
			slot := d.slots[cidx]
			if slot.kind != slotClosed {
				d.closeBlock(cidx, slot)
			}
		}

		// Check `toolChoice == "none"` BEFORE `stop == "length"` clears tool calls.
		if d.disallowTools && len(d.completedToolCalls) > 0 {
			return wire.NewDecoderInvalid(errors.InvalidStreamError("disallowed-tool-call"))
		}

		u, finalFields, nErr := d.usageState.ToNormalized()
		if nErr != nil {
			return wire.NewDecoderInvalid(nErr)
		}
		if len(finalFields) > 0 {
			uCopy := u.Clone()
			*out = append(*out, wire.ModelEvent{
				Kind:        wire.EventUsage,
				BlockIndex:  -1,
				Usage:       &uCopy,
				FinalFields: wire.CloneFinalFields(finalFields),
			})
		}

		stop := d.stopReason
		if stop == "" {
			if len(d.completedToolCalls) > 0 {
				stop = "tools"
			} else {
				stop = "stop"
			}
		}

		var toolCalls []wire.ModelToolCall
		if stop != "length" {
			seenIDs := make(map[string]struct{}, len(d.completedToolCalls))
			for _, cidx := range slices.Sorted(maps.Keys(d.completedToolCalls)) {
				tc := d.completedToolCalls[cidx]
				if tc.id == "" || tc.name == "" {
					return wire.NewDecoderInvalid(errors.InvalidStreamError("incomplete-tool-call"))
				}
				if _, dup := seenIDs[tc.id]; dup {
					return wire.NewDecoderInvalid(errors.InvalidStreamError("duplicate-tool-id"))
				}
				seenIDs[tc.id] = struct{}{}
				args := tc.arguments
				if strings.TrimSpace(args) == "" {
					args = "{}"
				}
				toolCalls = append(toolCalls, wire.ModelToolCall{
					ID:        tc.id,
					Name:      tc.name,
					Arguments: args,
				})
			}
			if stop == "stop" && len(toolCalls) > 0 {
				stop = "tools"
			}
			if stop == "tools" && len(toolCalls) == 0 {
				return wire.NewDecoderInvalid(errors.InvalidStreamError("empty-tool-stop"))
			}
		}

		blocks := d.blocks
		if blocks == nil {
			blocks = []map[string]any{}
		}
		doneEv := wire.ModelEvent{
			Kind:       wire.EventDone,
			Text:       d.text.String(),
			BlockIndex: -1,
			StopReason: stop,
			Blocks:     blocks,
			ToolCalls:  toolCalls,
		}
		if !u.IsEmpty() {
			uCopy := u.Clone()
			doneEv.Usage = &uCopy
			doneEv.FinalFields = wire.CloneFinalFields(finalFields)
		}
		d.pendingToolCalls = toolCalls
		d.pendingDone = &doneEv
		d.stopped = true
	}

	return nil
}

// Finish emits deferred tool_call and done events at clean EOF, or fails IncompleteStream.
func (d *AnthropicStreamDecoder) Finish(out *[]wire.ModelEvent) *wire.DecoderError {
	if d.pendingDone == nil {
		return wire.NewDecoderIncomplete()
	}
	for i := range d.pendingToolCalls {
		tc := d.pendingToolCalls[i]
		*out = append(*out, wire.ModelEvent{
			Kind:       wire.EventToolCall,
			BlockIndex: -1,
			ToolCall:   &tc,
		})
	}
	*out = append(*out, *d.pendingDone)
	d.pendingToolCalls = nil
	d.pendingDone = nil
	return nil
}

// ==================== 3. Thin HTTP Streaming Wrapper ====================

// Stream opens and streams an Anthropic Messages SSE request over client.
func Stream(ctx context.Context, client *http.Client, req wire.ModelRequest) (wire.ModelStream, error) {
	body, err := BuildWireBody(req)
	if err != nil {
		return nil, err
	}
	defaultHeaders := [][2]string{{"anthropic-version", defaultAnthropicVersion}}
	opened, err := wire.OpenSSEResponse(ctx, client, req, "messages", defaultHeaders, body)
	if err != nil {
		return nil, err
	}
	semanticLimit, streamLimit := wire.StreamLimits(req.Entry, req.MaxOutputTokens)
	decoder := NewAnthropicStreamDecoder(semanticLimit, req.ToolChoice == "none")
	return wire.RunSSEStream(opened, streamLimit, req.StreamIdleTimeoutMS, decoder), nil
}
