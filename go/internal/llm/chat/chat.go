// Package chat implements the built-in OpenAI-compatible Chat Completions
// (`POST .../chat/completions`) streaming wire adapter (Layer 2, subRank 2).
//
// Disjoint from responses and anthropic: imports only stdlib, L0 (errors, util),
// L1 (definitions), internal/llm/projection, and internal/llm/wire.
package chat

import (
	"cmp"
	"context"
	"encoding/base64"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/projection"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// ==================== 1. Outbound Request Encoding ====================

func chatUserMultimodalContentBlocks(content string, parts []map[string]any) []map[string]any {
	blocks := make([]map[string]any, 0, len(parts)+1)
	sawText := false
	for _, part := range parts {
		switch projection.StringField(part, "type") {
		case "text":
			if t := projection.StringField(part, "text"); t != "" {
				sawText = true
				blocks = append(blocks, map[string]any{"type": "text", "text": t})
			}
		case "image":
			if mime, data, ok := projection.LiveImagePart(part); ok {
				blocks = append(blocks, map[string]any{
					"type":      "image_url",
					"image_url": map[string]any{"url": "data:" + mime + ";base64," + data},
				})
			}
		}
	}
	if !sawText && content != "" {
		blocks = slices.Insert(blocks, 0, map[string]any{"type": "text", "text": content})
	}
	return blocks
}

func pushChatUserText(messages *[]map[string]any, text string) {
	if n := len(*messages); n > 0 && projection.StringField((*messages)[n-1], "role") == "user" {
		if text == "" {
			return
		}
		last := (*messages)[n-1]
		switch prev := last["content"].(type) {
		case string:
			if prev == "" {
				last["content"] = text
			} else {
				last["content"] = prev + "\n\n" + text
			}
		case []map[string]any:
			last["content"] = append(prev, map[string]any{"type": "text", "text": text})
		case []any:
			last["content"] = append(prev, map[string]any{"type": "text", "text": text})
		default:
			last["content"] = text
		}
		return
	}
	*messages = append(*messages, map[string]any{
		"role":    "user",
		"content": text,
	})
}

func pushChatUserBlocks(messages *[]map[string]any, blocks []map[string]any) {
	if len(blocks) == 0 {
		pushChatUserText(messages, "")
		return
	}
	if n := len(*messages); n > 0 && projection.StringField((*messages)[n-1], "role") == "user" {
		last := (*messages)[n-1]
		switch prev := last["content"].(type) {
		case []map[string]any:
			last["content"] = append(prev, blocks...)
		case []any:
			for _, b := range blocks {
				prev = append(prev, b)
			}
			last["content"] = prev
		case string:
			merged := make([]map[string]any, 0, len(blocks)+1)
			if prev != "" {
				merged = append(merged, map[string]any{"type": "text", "text": prev})
			}
			merged = append(merged, blocks...)
			last["content"] = merged
		default:
			last["content"] = blocks
		}
		return
	}
	*messages = append(*messages, map[string]any{
		"role":    "user",
		"content": blocks,
	})
}

func pushChatAssistant(messages *[]map[string]any, content, reasoningContent string) {
	if n := len(*messages); n > 0 {
		last := (*messages)[n-1]
		if projection.StringField(last, "role") == "assistant" && last["tool_calls"] == nil {
			if content != "" {
				if prev, ok := last["content"].(string); ok {
					if prev == "" {
						last["content"] = content
					} else {
						last["content"] = prev + "\n\n" + content
					}
				} else {
					last["content"] = content
				}
			} else if _, isStr := last["content"].(string); !isStr {
				last["content"] = ""
			}
			if reasoningContent != "" {
				if prevRC, ok := last["reasoning_content"].(string); ok && prevRC != "" {
					last["reasoning_content"] = prevRC + "\n\n" + reasoningContent
				} else {
					last["reasoning_content"] = reasoningContent
				}
			}
			return
		}
	}
	wireMsg := map[string]any{
		"role":    "assistant",
		"content": content,
	}
	if reasoningContent != "" {
		wireMsg["reasoning_content"] = reasoningContent
	}
	*messages = append(*messages, wireMsg)
}

func extractAssistantReasoningText(msg map[string]any) string {
	var b strings.Builder
	for _, block := range projection.MapSlice(msg["blocks"]) {
		if projection.StringField(block, "type") == "reasoning" {
			b.WriteString(projection.StringField(block, "text"))
		}
	}
	return b.String()
}

func formatToolOmittedImages(content string, msg map[string]any) string {
	if !projection.HasLiveImagePart(msg) || strings.Contains(content, "[Image omitted") {
		return content
	}
	var b strings.Builder
	b.WriteString(content)
	for _, part := range projection.ExtractParts(msg) {
		mime, data, ok := projection.LiveImagePart(part)
		if !ok {
			continue
		}
		var byteCount uint64
		if n, hasBytes := util.ParseSafeNonNegInt(part["bytes"]); hasBytes {
			byteCount = n
		} else if decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(data)); err == nil {
			byteCount = uint64(len(decoded))
		}
		ref := cmp.Or(
			projection.StringField(part, "ref"),
			projection.StringField(part, "artifactRef"),
			projection.StringField(part, "sha256"),
			"inline",
		)
		if b.Len() > 0 {
			b.WriteByte('\n')
		}
		b.WriteString("[Image omitted in chat-completions tool result: mediaType=")
		b.WriteString(mime)
		b.WriteString(", bytes=")
		b.WriteString(strconv.FormatUint(byteCount, 10))
		b.WriteString(", ref=")
		b.WriteString(ref)
		b.WriteByte(']')
	}
	return b.String()
}

func normalizeChatResponseFormat(rf map[string]any) map[string]any {
	if rf == nil {
		return nil
	}
	if rfType := projection.StringField(rf, "type"); rfType == "json_object" || rfType == "text" {
		cloned, _ := util.DeepCloneJSON(rf).(map[string]any)
		return cloned
	}
	if _, hasNested := projection.MapField(rf, "json_schema"); hasNested {
		cloned, _ := util.DeepCloneJSON(rf).(map[string]any)
		if projection.StringField(cloned, "type") == "" {
			cloned["type"] = "json_schema"
		}
		if clonedJS, ok := projection.MapField(cloned, "json_schema"); ok {
			if _, hasStrict := projection.BoolField(clonedJS, "strict"); !hasStrict {
				if topStrict, hasTopStrict := projection.BoolField(rf, "strict"); hasTopStrict {
					clonedJS["strict"] = topStrict
				} else {
					clonedJS["strict"] = true
				}
			}
		}
		return cloned
	}
	name := cmp.Or(projection.StringField(rf, "name"), "structured_output")
	schema, hasSchema := projection.MapField(rf, "schema")
	if !hasSchema {
		schema = map[string]any{"type": "object"}
	} else {
		schema, _ = util.DeepCloneJSON(schema).(map[string]any)
	}
	strict := true
	if s, ok := projection.BoolField(rf, "strict"); ok {
		strict = s
	}
	return map[string]any{
		"type": "json_schema",
		"json_schema": map[string]any{
			"name":   name,
			"schema": schema,
			"strict": strict,
		},
	}
}

func chatFallbackText(content string, parts []map[string]any) string {
	if content != "" || len(parts) == 0 {
		return content
	}
	var segs []string
	for _, p := range parts {
		if projection.StringField(p, "type") == "text" {
			if t := projection.StringField(p, "text"); t != "" {
				segs = append(segs, t)
			}
		}
	}
	if len(segs) == 0 {
		return content
	}
	return strings.Join(segs, "\n\n")
}

// BuildWireInput builds the Chat Completions wire input object (`messages`, `tools`,
// `tool_choice`, `response_format`, `reasoning_effort`) following the exact 4-step L2 pipeline.
func BuildWireInput(req wire.ModelRequest) map[string]any {
	activeKey := projection.ActiveModelKey(req.Provider, req.Entry, req.ActiveModelKey, req.Model)
	activeHash := req.ActiveModelBindingHash

	// Step 1: Unconditionally strip trailing Layer 7 notices.
	durableMsgs, trailingNotices := projection.StripTrailingLayer7Notices(req.Messages)
	// Step 2: Deterministic real tool ID compliance mapping.
	toolIDMap := projection.BuildProtocolToolIDMap(durableMsgs, "chat-completions")

	messages := make([]map[string]any, 0, len(durableMsgs)+2)
	if req.System != "" {
		messages = append(messages, map[string]any{
			"role":    "system",
			"content": req.System,
		})
	}

	// Step 3: Encode durable messages.
	for _, msg := range durableMsgs {
		role := projection.StringField(msg, "role")
		contentStr := projection.StringField(msg, "content")
		parts := projection.ExtractParts(msg)

		switch role {
		case "system":
			messages = append(messages, map[string]any{
				"role":    "system",
				"content": contentStr,
			})
		case "event":
			if projection.IsCompactedContextAnchor(msg) {
				if projection.HasLiveImagePart(msg) {
					pushChatUserBlocks(&messages, chatUserMultimodalContentBlocks(contentStr, parts))
				} else {
					pushChatUserText(&messages, chatFallbackText(contentStr, parts))
				}
			} else {
				wrapped := projection.ProjectRuntimeEventText(msg)
				if projection.HasLiveImagePart(msg) {
					eventBlocks := make([]map[string]any, 0, len(parts)+1)
					eventBlocks = append(eventBlocks, map[string]any{"type": "text", "text": wrapped})
					for _, p := range parts {
						if mime, data, ok := projection.LiveImagePart(p); ok {
							eventBlocks = append(eventBlocks, map[string]any{
								"type":      "image_url",
								"image_url": map[string]any{"url": "data:" + mime + ";base64," + data},
							})
						}
					}
					pushChatUserBlocks(&messages, eventBlocks)
				} else {
					pushChatUserText(&messages, wrapped)
				}
			}
		case "tool":
			// NEVER fabricate a `role: "user"` message to carry tool images in chat-completions!
			textContent := formatToolOmittedImages(contentStr, msg)
			var mappedCallID any
			if rawCID, ok := msg["callId"].(string); ok {
				mappedCallID = projection.MapWireToolID(rawCID, toolIDMap)
			} else {
				mappedCallID = msg["callId"]
			}
			messages = append(messages, map[string]any{
				"role":         "tool",
				"tool_call_id": mappedCallID,
				"content":      textContent,
			})
		case "assistant":
			text := projection.ExtractAssistantText(msg)
			sameOrigin := projection.IsSameOriginModel(msg, activeKey, activeHash)
			reasoningContent := ""
			if sameOrigin {
				reasoningContent = extractAssistantReasoningText(msg)
			}
			tcs := projection.MapSlice(msg["toolCalls"])
			if len(tcs) > 0 {
				calls := make([]map[string]any, 0, len(tcs))
				for _, tc := range tcs {
					var mappedID any
					if rawID, ok := tc["id"].(string); ok {
						mappedID = projection.MapWireToolID(rawID, toolIDMap)
					} else {
						mappedID = tc["id"]
					}
					_, safeArgs := projection.SanitizeWireToolArgumentsAny(tc["arguments"])
					calls = append(calls, map[string]any{
						"id":   mappedID,
						"type": "function",
						"function": map[string]any{
							"name":      tc["name"],
							"arguments": safeArgs,
						},
					})
				}
				wireMsg := map[string]any{
					"role":       "assistant",
					"content":    text,
					"tool_calls": calls,
				}
				if reasoningContent != "" {
					wireMsg["reasoning_content"] = reasoningContent
				}
				messages = append(messages, wireMsg)
				continue
			}
			// Skip empty assistant step (no toolCalls, no emitted reasoning_content, empty text).
			if text == "" && reasoningContent == "" {
				continue
			}
			pushChatAssistant(&messages, text, reasoningContent)
		case "user":
			if projection.HasLiveImagePart(msg) {
				pushChatUserBlocks(&messages, chatUserMultimodalContentBlocks(contentStr, parts))
			} else {
				pushChatUserText(&messages, chatFallbackText(contentStr, parts))
			}
		default:
			messages = append(messages, map[string]any{
				"role":    msg["role"],
				"content": msg["content"],
			})
		}
	}

	// Step 4: Fold stripped trailing Layer 7 notices back in original chronological order.
	for _, notice := range projection.NoticeTexts(trailingNotices) {
		pushChatUserText(&messages, notice)
	}

	out := map[string]any{
		"messages": messages,
	}
	if len(req.Tools) > 0 {
		wireTools := make([]map[string]any, len(req.Tools))
		for i, t := range req.Tools {
			wireTools[i] = map[string]any{
				"type": "function",
				"function": map[string]any{
					"name":        t.Name,
					"description": t.Description,
					"parameters":  t.Parameters,
				},
			}
		}
		out["tools"] = wireTools
		if req.ToolChoice != "" {
			out["tool_choice"] = req.ToolChoice
		}
	}
	if req.ResponseFormat != nil {
		out["response_format"] = normalizeChatResponseFormat(req.ResponseFormat)
	}
	if req.ReasoningEffort != "" {
		out["reasoning_effort"] = req.ReasoningEffort
	}
	return out
}

// BuildWireBody builds the full POST JSON body for Chat Completions streaming.
func BuildWireBody(req wire.ModelRequest) (map[string]any, error) {
	body := BuildWireInput(req)
	body["model"] = req.Model
	body["stream"] = true
	body["stream_options"] = map[string]any{"include_usage": true}
	limitField := cmp.Or(
		projection.StringField(req.Provider, "outputLimitField"),
		definitions.DefaultOutputLimitField("chat-completions"),
	)
	body[limitField] = req.MaxOutputTokens
	return body, nil
}

// ==================== 2. Pure Synchronous ChatStreamDecoder ====================

type toolSlot struct {
	id        string
	name      string
	arguments strings.Builder
}

// ChatStreamDecoder is the pure synchronous SSE state machine for Chat Completions.
type ChatStreamDecoder struct {
	semanticLimit uint64
	disallowTools bool
	semantic      uint64
	text          strings.Builder
	blocks        []map[string]any
	finish        string
	done          bool
	sawLegacy     bool
	tools         map[uint64]*toolSlot
	lastSlot      uint64
	hasLastSlot   bool
	nextSlot      uint64
	usageTally    wire.UsageTally
}

// NewChatStreamDecoder creates a pure synchronous ChatStreamDecoder.
func NewChatStreamDecoder(semanticLimit uint64, disallowTools bool) *ChatStreamDecoder {
	return &ChatStreamDecoder{
		semanticLimit: semanticLimit,
		disallowTools: disallowTools,
		tools:         make(map[uint64]*toolSlot),
	}
}

func (d *ChatStreamDecoder) applyToolCalls(items []any) *wire.DecoderError {
	for _, itemVal := range items {
		item, ok := itemVal.(map[string]any)
		if !ok || item == nil {
			return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-tool-call"))
		}
		if rawKind, exists := item["type"]; exists && rawKind != nil {
			kind, isStr := rawKind.(string)
			if !isStr || (kind != "" && kind != "function") {
				return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-tool-call"))
			}
		}
		id, derr := optionalStr(item["id"], "invalid-tool-call")
		if derr != nil {
			return derr
		}
		var name, arguments string
		if rawFn, exists := item["function"]; exists && rawFn != nil {
			fnObj, isObj := rawFn.(map[string]any)
			if !isObj || fnObj == nil {
				return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-tool-call"))
			}
			var err *wire.DecoderError
			name, err = optionalStr(fnObj["name"], "invalid-tool-call")
			if err != nil {
				return err
			}
			arguments, err = optionalStr(fnObj["arguments"], "invalid-tool-call")
			if err != nil {
				return err
			}
		}

		var resolved uint64
		if rawIdx, exists := item["index"]; exists && rawIdx != nil {
			idx, ok := util.ParseSafeNonNegInt(rawIdx)
			if !ok {
				return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-tool-call"))
			}
			resolved = idx
		} else {
			// Deterministic slot allocation when `index` is absent or null:
			foundByID := false
			if id != "" {
				for _, k := range slices.Sorted(maps.Keys(d.tools)) {
					if d.tools[k].id == id {
						resolved = k
						foundByID = true
						break
					}
				}
			}
			if !foundByID {
				distinctName := false
				if name != "" {
					if !d.hasLastSlot {
						distinctName = true
					} else if last, exists := d.tools[d.lastSlot]; !exists || (last.name != "" && last.name != name) {
						distinctName = true
					}
				}
				switch {
				case id != "" || distinctName:
					resolved = d.nextSlot
				case d.hasLastSlot:
					resolved = d.lastSlot
				default:
					resolved = 0
				}
			}
		}

		slot, exists := d.tools[resolved]
		if !exists {
			if len(d.tools) >= wire.MaxToolCalls {
				return wire.NewDecoderInvalid(errors.InvalidStreamError("tool-call-limit"))
			}
			slot = &toolSlot{}
			d.tools[resolved] = slot
		}
		d.lastSlot = resolved
		d.hasLastSlot = true
		if resolved+1 > d.nextSlot {
			d.nextSlot = resolved + 1
		}

		if err := wire.MergeToolIdentity(&slot.id, id); err != nil {
			return wire.NewDecoderInvalid(err)
		}
		if err := wire.MergeToolIdentity(&slot.name, name); err != nil {
			return wire.NewDecoderInvalid(err)
		}
		if arguments != "" {
			nextSem, err := wire.AddSemantic(d.semantic, arguments, d.semanticLimit)
			if err != nil {
				return wire.NewDecoderInvalid(err)
			}
			d.semantic = nextSem
			slot.arguments.WriteString(arguments)
		}
	}
	return nil
}

func optionalStr(v any, reason string) (string, *wire.DecoderError) {
	if v == nil {
		return "", nil
	}
	s, ok := v.(string)
	if !ok {
		return "", wire.NewDecoderInvalid(errors.InvalidStreamError(reason))
	}
	return s, nil
}

func mapChatFinishReason(v any) (string, *wire.DecoderError) {
	if v == nil {
		return "", nil
	}
	s, ok := v.(string)
	if !ok {
		return "", wire.NewDecoderInvalid(errors.NewModel("unsupported-finish-reason", false, "", nil))
	}
	switch s {
	case "":
		return "", nil
	case "stop", "end_turn", "stop_sequence":
		return "stop", nil
	case "tool_calls", "function_call", "tool_use":
		return "tools", nil
	case "length", "max_tokens":
		return "length", nil
	case "refusal":
		return "", wire.NewDecoderInvalid(errors.NewModel("model-error", false, "", map[string]any{
			"upstream": map[string]any{"type": "refusal"},
		}))
	default:
		return "", wire.NewDecoderInvalid(errors.NewModel("unsupported-finish-reason", false, "", nil))
	}
}

type contentPiece struct {
	kind string
	text string
}

func extractContentPieces(delta map[string]any) ([]contentPiece, *wire.DecoderError) {
	raw, exists := delta["content"]
	if !exists || raw == nil {
		return nil, nil
	}
	switch c := raw.(type) {
	case string:
		if c == "" {
			return nil, nil
		}
		return []contentPiece{{kind: "text", text: c}}, nil
	case []any:
		var pieces []contentPiece
		for _, item := range c {
			part, ok := item.(map[string]any)
			if !ok || part == nil {
				return nil, wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-delta"))
			}
			switch projection.StringField(part, "type") {
			case "thinking", "reasoning":
				switch th := part["thinking"].(type) {
				case string:
					if th != "" {
						pieces = append(pieces, contentPiece{kind: "reasoning", text: th})
					}
				case []any:
					for _, sub := range th {
						subObj, ok := sub.(map[string]any)
						if !ok || subObj == nil {
							return nil, wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-delta"))
						}
						t, derr := optionalStr(subObj["text"], "invalid-delta")
						if derr != nil {
							return nil, derr
						}
						if t != "" {
							pieces = append(pieces, contentPiece{kind: "reasoning", text: t})
						}
					}
				case nil:
					t, derr := optionalStr(part["text"], "invalid-delta")
					if derr != nil {
						return nil, derr
					}
					if t != "" {
						pieces = append(pieces, contentPiece{kind: "reasoning", text: t})
					}
				default:
					return nil, wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-delta"))
				}
			case "text":
				t, derr := optionalStr(part["text"], "invalid-delta")
				if derr != nil {
					return nil, derr
				}
				if t != "" {
					pieces = append(pieces, contentPiece{kind: "text", text: t})
				}
			}
		}
		return pieces, nil
	default:
		return nil, wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-delta"))
	}
}

func appendBlock(blocks *[]map[string]any, kind, text string) int {
	if n := len(*blocks); n > 0 && projection.StringField((*blocks)[n-1], "type") == kind {
		idx := n - 1
		prev := projection.StringField((*blocks)[idx], "text")
		(*blocks)[idx]["text"] = prev + text
		return idx
	}
	idx := len(*blocks)
	*blocks = append(*blocks, map[string]any{"type": kind, "text": text})
	return idx
}

// Push processes one completed SSE event frame and appends incremental delta/usage events to out.
func (d *ChatStreamDecoder) Push(ev wire.SSEEvent, out *[]wire.ModelEvent) *wire.DecoderError {
	trimmed := strings.TrimSpace(ev.Data)
	if trimmed == "" {
		return nil
	}
	if d.done {
		return wire.NewDecoderInvalid(errors.InvalidStreamError("unexpected-post-terminal-output"))
	}
	if trimmed == "[DONE]" {
		if d.finish == "" {
			return wire.NewDecoderIncomplete()
		}
		d.done = true
		return nil
	}

	rawMap, err := wire.ParseJSONObjectFrame(ev.Data)
	if err != nil {
		return wire.NewDecoderInvalid(err)
	}
	if wire.DetectSSEErrorFrame(rawMap) {
		return wire.NewDecoderStreamError(rawMap)
	}

	// Validate `choices` BEFORE extracting `usage` so invalid `choices` never leaks usage.
	type indexedChoice struct {
		obj map[string]any
		idx uint64
	}
	var parsedChoices []indexedChoice
	var choicesLen int
	if rawChoices, exists := rawMap["choices"]; exists && rawChoices != nil {
		arr, ok := rawChoices.([]any)
		if !ok {
			return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-choices"))
		}
		choicesLen = len(arr)
		parsedChoices = make([]indexedChoice, 0, len(arr))
		for _, cv := range arr {
			choice, ok := cv.(map[string]any)
			if !ok || choice == nil {
				return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-choices"))
			}
			var idx uint64
			if rawIdx, hasIdx := choice["index"]; hasIdx && rawIdx != nil {
				u, ok := util.ParseSafeNonNegInt(rawIdx)
				if !ok {
					return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-choices"))
				}
				idx = u
			}
			parsedChoices = append(parsedChoices, indexedChoice{obj: choice, idx: idx})
		}
	}

	if norm, hasUsage, uErr := wire.NormalizeChatUsage(rawMap); uErr != nil {
		return wire.NewDecoderInvalid(uErr)
	} else if hasUsage {
		if usageEv := d.usageTally.Fold(norm, choicesLen == 0); usageEv != nil {
			*out = append(*out, *usageEv)
		}
	}

	emptyDelta := map[string]any{}
	for _, pc := range parsedChoices {
		if pc.idx != 0 {
			continue
		}
		choice := pc.obj
		var delta map[string]any
		if rawDelta, exists := choice["delta"]; exists && rawDelta != nil {
			m, ok := rawDelta.(map[string]any)
			if !ok || m == nil {
				return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-delta"))
			}
			delta = m
		} else if rawMsg, exists := choice["message"]; exists && rawMsg != nil {
			m, ok := rawMsg.(map[string]any)
			if !ok || m == nil {
				return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-delta"))
			}
			delta = m
		} else {
			delta = emptyDelta
		}

		hasLegacy := false
		if rawFC, exists := delta["function_call"]; exists && rawFC != nil {
			if _, ok := rawFC.(map[string]any); ok {
				hasLegacy = true
			} else {
				return wire.NewDecoderInvalid(errors.InvalidStreamError("legacy-function-call"))
			}
		}

		// Reasoning first (before content): check `reasoning` ONLY when `reasoning_content` is absent/null/empty.
		rcPrimary, derr := optionalStr(delta["reasoning_content"], "invalid-delta")
		if derr != nil {
			return derr
		}
		reasoningStr := rcPrimary
		if reasoningStr == "" {
			rcFallback, derr := optionalStr(delta["reasoning"], "invalid-delta")
			if derr != nil {
				return derr
			}
			reasoningStr = rcFallback
		}

		contentPieces, derr := extractContentPieces(delta)
		if derr != nil {
			return derr
		}

		var toolCallItems []any
		if rawTC, exists := delta["tool_calls"]; exists && rawTC != nil {
			arr, ok := rawTC.([]any)
			if !ok {
				return wire.NewDecoderInvalid(errors.InvalidStreamError("invalid-tool-call"))
			}
			toolCallItems = arr
		}

		nextFinish, derr := mapChatFinishReason(choice["finish_reason"])
		if derr != nil {
			return derr
		}

		if d.finish != "" {
			hasOutput := hasLegacy || reasoningStr != "" || len(contentPieces) > 0 || len(toolCallItems) > 0
			finishConflict := nextFinish != "" && nextFinish != d.finish
			if hasOutput || finishConflict {
				return wire.NewDecoderInvalid(errors.InvalidStreamError("unexpected-post-terminal-output"))
			}
			continue
		}

		if hasLegacy {
			d.sawLegacy = true
		}

		if reasoningStr != "" {
			nextSem, err := wire.AddSemantic(d.semantic, reasoningStr, d.semanticLimit)
			if err != nil {
				return wire.NewDecoderInvalid(err)
			}
			d.semantic = nextSem
			bidx := appendBlock(&d.blocks, "reasoning", reasoningStr)
			*out = append(*out, wire.ModelEvent{
				Kind:       wire.EventReasoningDelta,
				Text:       reasoningStr,
				BlockIndex: bidx,
			})
		}

		for _, piece := range contentPieces {
			nextSem, err := wire.AddSemantic(d.semantic, piece.text, d.semanticLimit)
			if err != nil {
				return wire.NewDecoderInvalid(err)
			}
			d.semantic = nextSem
			if piece.kind == "text" {
				d.text.WriteString(piece.text)
			}
			bidx := appendBlock(&d.blocks, piece.kind, piece.text)
			kind := wire.EventTextDelta
			if piece.kind == "reasoning" {
				kind = wire.EventReasoningDelta
			}
			*out = append(*out, wire.ModelEvent{
				Kind:       kind,
				Text:       piece.text,
				BlockIndex: bidx,
			})
		}

		if len(toolCallItems) > 0 {
			if derr := d.applyToolCalls(toolCallItems); derr != nil {
				return derr
			}
		}

		if nextFinish != "" {
			d.finish = nextFinish
		}
	}
	return nil
}

// Finish validates stream completeness and emits finalized tool_call and done events at clean EOF.
func (d *ChatStreamDecoder) Finish(out *[]wire.ModelEvent) *wire.DecoderError {
	if d.finish == "" {
		return wire.NewDecoderIncomplete()
	}
	stop := d.finish

	// Check `toolChoice == "none"` BEFORE `length` truncation clears tool calls.
	if d.disallowTools && (len(d.tools) > 0 || d.sawLegacy) {
		return wire.NewDecoderInvalid(errors.InvalidStreamError("disallowed-tool-call"))
	}

	var completeCalls []wire.ModelToolCall
	if stop != "length" {
		if d.sawLegacy {
			return wire.NewDecoderInvalid(errors.InvalidStreamError("legacy-function-call"))
		}
		seenIDs := make(map[string]struct{}, len(d.tools))
		for _, k := range slices.Sorted(maps.Keys(d.tools)) {
			slot := d.tools[k]
			if slot.id == "" || slot.name == "" {
				return wire.NewDecoderInvalid(errors.InvalidStreamError("incomplete-tool-call"))
			}
			if _, dup := seenIDs[slot.id]; dup {
				return wire.NewDecoderInvalid(errors.InvalidStreamError("duplicate-tool-id"))
			}
			seenIDs[slot.id] = struct{}{}
			args := slot.arguments.String()
			if strings.TrimSpace(args) == "" {
				args = "{}"
			}
			completeCalls = append(completeCalls, wire.ModelToolCall{
				ID:        slot.id,
				Name:      slot.name,
				Arguments: args,
			})
		}
		if stop == "stop" && len(completeCalls) > 0 {
			stop = "tools"
		}
		if stop == "tools" && len(completeCalls) == 0 {
			return wire.NewDecoderInvalid(errors.InvalidStreamError("empty-tool-stop"))
		}
	}

	for i := range completeCalls {
		tc := completeCalls[i]
		*out = append(*out, wire.ModelEvent{
			Kind:       wire.EventToolCall,
			BlockIndex: -1,
			ToolCall:   &tc,
		})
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
		ToolCalls:  completeCalls,
	}
	if !d.usageTally.IsEmpty() {
		u := d.usageTally.Usage()
		doneEv.Usage = &u
		doneEv.FinalFields = d.usageTally.FinalFields()
	}
	*out = append(*out, doneEv)
	return nil
}

// ==================== 3. Thin HTTP Streaming Wrapper ====================

// Stream opens and streams a Chat Completions SSE request over client.
func Stream(ctx context.Context, client *http.Client, req wire.ModelRequest) (wire.ModelStream, error) {
	body, err := BuildWireBody(req)
	if err != nil {
		return nil, err
	}
	opened, err := wire.OpenSSEResponse(ctx, client, req, "chat/completions", nil, body)
	if err != nil {
		return nil, err
	}
	semanticLimit, streamLimit := wire.StreamLimits(req.Entry, req.MaxOutputTokens)
	decoder := NewChatStreamDecoder(semanticLimit, req.ToolChoice == "none")
	return wire.RunSSEStream(opened, streamLimit, req.StreamIdleTimeoutMS, decoder), nil
}
