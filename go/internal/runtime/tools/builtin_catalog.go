package tools

import (
	"context"
	"slices"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// Canonical reserved names for all 17 built-in system runtime tools.
const (
	ReadArtifactToolName          = "read_artifact"
	RecallContextToolName         = "recall_context"
	SearchToolsToolName           = "search_tools"
	SearchSkillsToolName          = "search_skills"
	LoadSkillToolName             = "load_skill"
	ConversationSpawnToolName     = "conversation_spawn"
	ConversationConfigureToolName = "conversation_configure"
	ConversationCancelToolName    = "conversation_cancel"
	ConversationTerminateToolName = "conversation_terminate"
	ConversationObserveToolName   = "conversation_observe"
	ConversationAskToolName       = "conversation_ask"
	ConversationDelegateToolName  = "conversation_delegate"
	ConversationSendToolName      = "conversation_send"
	BackgroundTaskToolName        = "background_task"
	AskUserToolName               = "ask_user"
	TaskBoardToolName             = "task_board"
)

func builtinSystemStub(
	name string,
	description string,
	parameters map[string]any,
	system string,
	idempotent bool,
) *definitions.ToolDefinition {
	replay := "unsafe"
	if idempotent {
		replay = "safe"
	}
	return &definitions.ToolDefinition{
		Name:        name,
		Description: description,
		Parameters:  parameters,
		Execute: func(ctx context.Context, args any, toolCtx definitions.ToolContext) (any, error) {
			return nil, errors.NewService("internal-error", 500, "", nil)
		},
		System:     system,
		Kind:       "system",
		Group:      "system",
		Delivery:   definitions.ToolDeliveryEager,
		Idempotent: idempotent,
		Replay:     replay,
	}
}

// BuildReadArtifactTool constructs the built-in `read_artifact` definition.
// Accepts strictly `{ artifactRef, offset?, limit? }` (NO `callRef`, additionalProperties: false).
func BuildReadArtifactTool() *definitions.ToolDefinition {
	return builtinSystemStub(
		ReadArtifactToolName,
		"Read a UTF-8 byte slice from a previously persisted tool or skill output artifact. "+
			"Default and maximum page size scales dynamically with the active model's context window "+
			"(clamping oversized limit requests safely).",
		map[string]any{
			"type":                 "object",
			"required":             []any{"artifactRef"},
			"additionalProperties": false,
			"properties": map[string]any{
				"artifactRef": map[string]any{"type": "string", "minLength": 1},
				"offset":      map[string]any{"type": "integer", "minimum": 0},
				"limit": map[string]any{
					"type":        "integer",
					"minimum":     1,
					"description": "Maximum UTF-8 bytes to read; defaults to and clamps at the active model's dynamic tool output limit.",
				},
			},
		},
		"read-artifact",
		true,
	)
}

// BuildRecallContextTool constructs the built-in `recall_context` definition aligned with the
// flat 3-mode deterministic recall schema (Search / Range / MessageSlice, additionalProperties: false,
// zero top-level oneOf/anyOf).
func BuildRecallContextTool() *definitions.ToolDefinition {
	return builtinSystemStub(
		RecallContextToolName,
		"Deterministically inspect compacted conversation history with zero extra model calls. "+
			"Choose one of three mutually exclusive modes: "+
			"(1) Search compacted units: { query, cursor?, limit? }; "+
			"(2) Read closed unit range: { startUnitId, endUnitId?, detail?, limit? }; "+
			"(3) Slice a message or assistant tool-call arguments by UTF-8 byte offset: { messageIndex, callId?, offset?, limit? }.",
		map[string]any{
			"type":                 "object",
			"additionalProperties": false,
			"properties": map[string]any{
				"query": map[string]any{
					"type":        "string",
					"minLength":   1,
					"description": "Search mode: keywords, identifiers, or '*' to list compacted units.",
				},
				"cursor": map[string]any{
					"type":        "string",
					"minLength":   1,
					"description": "Search mode pagination cursor from a previous search call.",
				},
				"startUnitId": map[string]any{
					"type":        "string",
					"minLength":   1,
					"description": "Range mode: starting unit ID (u_<N> or c_<N>).",
				},
				"endUnitId": map[string]any{
					"type":        "string",
					"minLength":   1,
					"description": "Range mode: inclusive ending unit ID (defaults to startUnitId).",
				},
				"detail": map[string]any{
					"type":        "string",
					"enum":        []any{"compact", "full"},
					"description": "Range mode: 'compact' (default) folds large tool payloads with resumeOffset; 'full' maximizes inline text within page budget.",
				},
				"messageIndex": map[string]any{
					"type":        "integer",
					"minimum":     0,
					"description": "MessageSlice mode: 0-based physical message index to slice losslessly by UTF-8 bytes.",
				},
				"callId": map[string]any{
					"type":        "string",
					"minLength":   1,
					"description": "MessageSlice mode: optional assistant tool-call ID to slice authoritative raw arguments.",
				},
				"offset": map[string]any{
					"type":        "integer",
					"minimum":     0,
					"description": "MessageSlice mode: 0-based UTF-8 byte offset (default 0).",
				},
				"limit": map[string]any{
					"type":        "integer",
					"minimum":     1,
					"description": "Page size limit (units for Search/Range, UTF-8 bytes for MessageSlice).",
				},
			},
		},
		"recall",
		true,
	)
}

// BuildSearchToolsTool constructs the built-in `search_tools` deferred-tool discovery definition.
func BuildSearchToolsTool() *definitions.ToolDefinition {
	return builtinSystemStub(
		SearchToolsToolName,
		"Discover deferred domain tools with {query, group?, limit?}, or admit tools by exact canonical name with {names}. "+
			"A case-sensitive full name or an unambiguous exact short name also admits one tool. "+
			"Admitted tools expose their schemas and usage prompts in the next model request; call active tools directly.",
		map[string]any{
			"type":                 "object",
			"additionalProperties": false,
			"properties": map[string]any{
				"query": map[string]any{
					"type":        "string",
					"minLength":   1,
					"description": "Keywords, exact tool name, or * to list. Omit when using names.",
				},
				"group": map[string]any{
					"type":        "string",
					"minLength":   1,
					"description": "Exact group ID filter (valid with query only).",
				},
				"limit": map[string]any{
					"type":        "integer",
					"minimum":     1,
					"maximum":     20,
					"description": "Maximum discovery results to return (1-20, default 10; valid with query only).",
				},
				"names": map[string]any{
					"type":        "array",
					"minItems":    1,
					"maxItems":    20,
					"items":       map[string]any{"type": "string", "minLength": 1},
					"description": "Exact canonical deferred tool names to admit in order. Do not combine with query, group, or limit.",
				},
			},
		},
		"search-tools",
		true,
	)
}

// BuildSearchSkillsTool constructs the built-in `search_skills` on-demand skill search definition.
func BuildSearchSkillsTool() *definitions.ToolDefinition {
	return builtinSystemStub(
		SearchSkillsToolName,
		"Search on-demand skills available to this conversation by query and optional prefix.",
		map[string]any{
			"type":                 "object",
			"required":             []any{"query"},
			"additionalProperties": false,
			"properties": map[string]any{
				"query":  map[string]any{"type": "string", "minLength": 1},
				"prefix": map[string]any{"type": "string"},
				"limit":  map[string]any{"type": "integer", "minimum": 1, "maximum": 50},
			},
		},
		"skill-search",
		true,
	)
}

// BuildLoadSkillTool constructs the built-in `load_skill` definition.
func BuildLoadSkillTool() *definitions.ToolDefinition {
	return builtinSystemStub(
		LoadSkillToolName,
		"Load a skill's full Markdown instructions by ID and return them directly in the tool receipt.",
		map[string]any{
			"type":                 "object",
			"required":             []any{"id"},
			"additionalProperties": false,
			"properties": map[string]any{
				"id": map[string]any{"type": "string", "minLength": 1},
			},
		},
		"skill-load",
		true,
	)
}

// BuildConversationSpawnTool constructs the built-in `conversation_spawn` definition.
// Accepts optional non-blank `prompt` (pattern `\S`, NO `initialMessage`/`instructions`,
// additionalProperties: false).
func BuildConversationSpawnTool() *definitions.ToolDefinition {
	return builtinSystemStub(
		ConversationSpawnToolName,
		"Spawn a supervised child conversation under an allowed profile. Provide optional `prompt` to start a tracked delegated turn immediately (returns `turnId` and `delegationRef`); omit `prompt` to create an `idle` child ready for later `conversation_delegate` or `conversation_send`. Check `retention`: \"persistent\" stays idle until retired with `conversation_terminate`; \"ephemeral\" permanently auto-closes when its turn finishes.",
		map[string]any{
			"type":                 "object",
			"required":             []any{"profileId"},
			"additionalProperties": false,
			"properties": map[string]any{
				"profileId":      map[string]any{"type": "string", "minLength": 1},
				"conversationId": map[string]any{"type": "string", "minLength": 1},
				"retention":      map[string]any{"type": "string", "enum": []any{"persistent", "ephemeral"}},
				"prompt":         map[string]any{"type": "string", "minLength": 1, "pattern": `\S`},
				"remainingDepth": map[string]any{"type": "integer", "minimum": 0},
				"allowAskUser":   map[string]any{"type": "boolean"},
				"tools":          map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"skills": map[string]any{
					"type":     "array",
					"maxItems": 64,
					"items":    map[string]any{"type": "string", "minLength": 1},
				},
				"model":  map[string]any{"type": "string", "minLength": 1},
				"effort": map[string]any{"type": []any{"string", "null"}},
			},
		},
		"conversation",
		false,
	)
}

// BuildConversationConfigureTool constructs the built-in `conversation_configure` definition.
func BuildConversationConfigureTool() *definitions.ToolDefinition {
	return builtinSystemStub(
		ConversationConfigureToolName,
		"Update a strict descendant conversation's model and/or reasoning effort. Idle and paused targets update in place (never waking paused targets); active targets queue safely for the next boundary.",
		map[string]any{
			"type":                 "object",
			"required":             []any{"targetId"},
			"additionalProperties": false,
			"properties": map[string]any{
				"targetId": map[string]any{"type": "string", "minLength": 1},
				"model":    map[string]any{"type": "string", "minLength": 1},
				"effort":   map[string]any{"type": []any{"string", "null"}},
			},
		},
		"conversation",
		false,
	)
}

// BuildConversationCancelTool constructs the built-in `conversation_cancel` definition.
func BuildConversationCancelTool() *definitions.ToolDefinition {
	return builtinSystemStub(
		ConversationCancelToolName,
		"Cancel a strict descendant conversation's active turn and subtree without closing persistent targets (use conversation_terminate to permanently retire persistent children and free open child slots).",
		map[string]any{
			"type":                 "object",
			"required":             []any{"targetId"},
			"additionalProperties": false,
			"properties": map[string]any{
				"targetId": map[string]any{"type": "string", "minLength": 1},
			},
		},
		"conversation",
		false,
	)
}

// BuildConversationTerminateTool constructs the built-in `conversation_terminate` definition.
// Enforces `additionalProperties: false` and non-empty `targetId` with NO `.TrimSpace()`.
func BuildConversationTerminateTool() *definitions.ToolDefinition {
	return builtinSystemStub(
		ConversationTerminateToolName,
		"Permanently terminate a strict descendant conversation and its non-closed descendant subtree (aborting any live turn/compaction and releasing its slot in maxOpenChildren).",
		map[string]any{
			"type":                 "object",
			"required":             []any{"targetId"},
			"additionalProperties": false,
			"properties": map[string]any{
				"targetId": map[string]any{"type": "string", "minLength": 1},
			},
		},
		"conversation",
		false,
	)
}

// ParseTerminateArguments strictly extracts `targetId` for `conversation_terminate` without
// trimming whitespace (`additionalProperties: false`, rejecting unknown keys or empty targetId).
func ParseTerminateArguments(raw map[string]any) (string, error) {
	if raw == nil {
		return "", errors.NewService("invalid-arguments", 400, "", nil)
	}
	if err := util.OnlyKeys(raw, []string{"targetId"}, "invalid-arguments"); err != nil {
		return "", err
	}
	targetID, ok := raw["targetId"].(string)
	if !ok || len(targetID) == 0 {
		return "", errors.NewService("invalid-arguments", 400, "", map[string]any{
			"field":  "targetId",
			"reason": "must-be-non-empty-string",
		})
	}
	return targetID, nil
}

// BuildConversationObserveTool constructs the built-in `conversation_observe` definition.
func BuildConversationObserveTool() *definitions.ToolDefinition {
	return builtinSystemStub(
		ConversationObserveToolName,
		"Inspect target conversations immediately (wait=false, returning lifecycle, retention, acceptsSend, optional lastTurnId, and optional closedAt) or suspend zero-slot waiting for settlement/delegation/messages (wait=true).",
		map[string]any{
			"type": "object",
			"properties": map[string]any{
				"conversationIds": map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"wait":            map[string]any{"type": "boolean"},
				"timeoutMs":       map[string]any{"type": "integer", "minimum": 1},
			},
		},
		"conversation",
		true,
	)
}

// BuildConversationAskTool constructs the built-in `conversation_ask` definition.
func BuildConversationAskTool() *definitions.ToolDefinition {
	return builtinSystemStub(
		ConversationAskToolName,
		"Ask a read-only question against another conversation's closed context via sideband without interrupting it (also works on permanently closed conversations).",
		map[string]any{
			"type":     "object",
			"required": []any{"targetId", "question"},
			"properties": map[string]any{
				"targetId": map[string]any{"type": "string", "minLength": 1},
				"question": map[string]any{"type": "string", "minLength": 1},
				"model":    map[string]any{"type": "string"},
				"effort":   map[string]any{"type": "string"},
			},
		},
		"conversation",
		true,
	)
}

// BuildConversationDelegateTool constructs the built-in `conversation_delegate` definition.
// Accepts strictly `{ targetId, prompt, artifactRefs? }` (`additionalProperties: false`).
func BuildConversationDelegateTool() *definitions.ToolDefinition {
	return builtinSystemStub(
		ConversationDelegateToolName,
		"Formally delegate a tracked sub-task to an existing non-closed, non-paused conversation (`1 delegation = 1 dedicated Turn`). Starts immediately if the target is idle with no queued inputs or pending ask_user; otherwise queues in FIFO order. Your current turn will track this delegation and receive its bounded `delegation_settled` result automatically unless observed first.",
		map[string]any{
			"type":                 "object",
			"required":             []any{"targetId", "prompt"},
			"additionalProperties": false,
			"properties": map[string]any{
				"targetId":     map[string]any{"type": "string", "minLength": 1},
				"prompt":       map[string]any{"type": "string", "minLength": 1},
				"artifactRefs": map[string]any{"type": "array", "items": map[string]any{"type": "string", "minLength": 1}},
			},
		},
		"conversation",
		false,
	)
}

// BuildConversationSendTool constructs the built-in `conversation_send` definition.
// Accepts strictly `{ targetId, content, autoWake?, artifactRefs? }` (NO `wakeMode`,
// `additionalProperties: false`).
func BuildConversationSendTool() *definitions.ToolDefinition {
	return builtinSystemStub(
		ConversationSendToolName,
		"Deliver a durable non-blocking message to a non-closed conversation's inbox and optionally auto-wake idle persistent targets (paused targets queue durably without auto-waking; closed targets reject with target-closed—use conversation_ask for read-only questions). Does not block your current turn's completion gate.",
		map[string]any{
			"type":                 "object",
			"required":             []any{"targetId", "content"},
			"additionalProperties": false,
			"properties": map[string]any{
				"targetId":     map[string]any{"type": "string", "minLength": 1},
				"content":      map[string]any{"type": "string", "minLength": 1},
				"autoWake":     map[string]any{"type": "boolean"},
				"artifactRefs": map[string]any{"type": "array", "items": map[string]any{"type": "string", "minLength": 1}},
			},
		},
		"conversation",
		false,
	)
}

// BuildBackgroundTaskTool constructs the built-in `background_task` definition.
func BuildBackgroundTaskTool() *definitions.ToolDefinition {
	return builtinSystemStub(
		BackgroundTaskToolName,
		"Inspect, wait for, detach, or cancel background/service tasks.",
		map[string]any{
			"type":     "object",
			"required": []any{"action"},
			"properties": map[string]any{
				"action":    map[string]any{"type": "string", "enum": []any{"status", "list", "wait", "cancel", "detach"}},
				"taskId":    map[string]any{"type": "string"},
				"taskIds":   map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"mode":      map[string]any{"type": "string", "enum": []any{"any", "all"}},
				"until":     map[string]any{"type": "string", "enum": []any{"progress", "terminal"}},
				"timeoutMs": map[string]any{"type": "integer", "minimum": 1},
			},
		},
		"background-task",
		false,
	)
}

// BuildAskUserTool constructs the built-in `ask_user` HITL definition.
func BuildAskUserTool() *definitions.ToolDefinition {
	return builtinSystemStub(
		AskUserToolName,
		"Ask the human user a clarifying question or request a decision, optionally providing structured options.",
		map[string]any{
			"type":     "object",
			"required": []any{"question"},
			"properties": map[string]any{
				"question": map[string]any{"type": "string", "minLength": 1},
				"options": map[string]any{
					"type": "array",
					"items": map[string]any{
						"anyOf": []any{
							map[string]any{"type": "string"},
							map[string]any{
								"type":     "object",
								"required": []any{"id", "label"},
								"properties": map[string]any{
									"id":          map[string]any{"type": "string"},
									"label":       map[string]any{"type": "string"},
									"description": map[string]any{"type": "string"},
								},
							},
						},
					},
				},
				"multiSelect":    map[string]any{"type": "boolean"},
				"timeoutMs":      map[string]any{"type": "integer", "minimum": 1},
				"responseSchema": map[string]any{"type": "object"},
			},
		},
		"ask-user",
		false,
	)
}

// BuildTaskBoardTool constructs the built-in `task_board` Lane 1 definition.
func BuildTaskBoardTool() *definitions.ToolDefinition {
	statuses := make([]any, len(records.TaskBoardStatuses))
	for i, st := range records.TaskBoardStatuses {
		statuses[i] = string(st)
	}
	return builtinSystemStub(
		TaskBoardToolName,
		"Update this conversation's structured task board (`action: \"update\"`, supplying the full `items` list) "+
			"or read your own / another authorized conversation's task board (`action: \"read\"`, optional `conversationId`). "+
			"Runs in the zero-slot ImmediateControl lane and can be called in the same batch as domain tools.",
		map[string]any{
			"type": "object",
			"properties": map[string]any{
				"action": map[string]any{"type": "string", "enum": []any{"update", "read"}},
				"items": map[string]any{
					"type": "array",
					"items": map[string]any{
						"type": "object",
						"properties": map[string]any{
							"id":     map[string]any{"type": "string"},
							"title":  map[string]any{"type": "string"},
							"status": map[string]any{"type": "string", "enum": statuses},
							"note":   map[string]any{"type": "string"},
						},
						"required":             []any{"id", "title", "status"},
						"additionalProperties": false,
					},
				},
				"conversationId": map[string]any{"type": "string"},
			},
			"required":             []any{"action"},
			"additionalProperties": false,
		},
		"task-board",
		false,
	)
}

// BuiltinToolCatalog returns a map of all 17 built-in system tool definitions keyed by name,
// ready to inject into surface.ToolPoolEvalInput.BuiltinTools.
func BuiltinToolCatalog(outputSchema map[string]any) map[string]*definitions.ToolDefinition {
	return map[string]*definitions.ToolDefinition{
		SubmitTurnOutputToolName:      BuildSubmitTurnOutputTool(outputSchema),
		ReadArtifactToolName:          BuildReadArtifactTool(),
		RecallContextToolName:         BuildRecallContextTool(),
		SearchToolsToolName:           BuildSearchToolsTool(),
		SearchSkillsToolName:          BuildSearchSkillsTool(),
		LoadSkillToolName:             BuildLoadSkillTool(),
		ConversationSpawnToolName:     BuildConversationSpawnTool(),
		ConversationConfigureToolName: BuildConversationConfigureTool(),
		ConversationCancelToolName:    BuildConversationCancelTool(),
		ConversationTerminateToolName: BuildConversationTerminateTool(),
		ConversationObserveToolName:   BuildConversationObserveTool(),
		ConversationAskToolName:       BuildConversationAskTool(),
		ConversationDelegateToolName:  BuildConversationDelegateTool(),
		ConversationSendToolName:      BuildConversationSendTool(),
		BackgroundTaskToolName:        BuildBackgroundTaskTool(),
		AskUserToolName:               BuildAskUserTool(),
		TaskBoardToolName:             BuildTaskBoardTool(),
	}
}

// CanonicalBuiltinToolOrder returns a fresh copy of the 17-item Segment 2 built-in mounting
// order defined as the single source of truth in internal/surface.
func CanonicalBuiltinToolOrder() []string {
	return slices.Clone(surface.CanonicalBuiltinToolOrder)
}

// AllBuiltinTools returns all 17 built-in system ToolDefinitions in CanonicalBuiltinToolOrder.
func AllBuiltinTools(outputSchema map[string]any) []*definitions.ToolDefinition {
	catalog := BuiltinToolCatalog(outputSchema)
	order := surface.CanonicalBuiltinToolOrder
	out := make([]*definitions.ToolDefinition, 0, len(order))
	for _, name := range order {
		if def, ok := catalog[name]; ok && def != nil {
			out = append(out, def)
		}
	}
	return out
}
