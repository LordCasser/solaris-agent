package rtcontext

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/projection"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/prompts"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const (
	// MaxToolChangesBytes is the strict UTF-8 byte ceiling for Layer 7 `<tool_changes>` notices.
	MaxToolChangesBytes = 2048

	toolChangesSearchHint = "Use search_tools({ query, group?, limit? }) to discover deferred tools, or search_tools({ names }) to admit exact canonical names."

	manageAndCommunicatePrompt = `<conversation_collaboration>
Coordinate with existing child and peer conversations using the mounted ` + "`conversation_*`" + ` tools:
- ` + "`conversation_observe`" + `: inspect target conversation status (` + "`wait: false`" + `, returning ` + "`lifecycle`" + `, ` + "`retention`" + `, ` + "`acceptsSend`" + `, ` + "`lastTurnId`" + `, and ` + "`closedAt`" + ` when closed) or suspend zero-slot waiting for settlement/delegation/messages (` + "`wait: true`" + `).
- ` + "`conversation_ask`" + `: ask a read-only question against another conversation's closed context without interrupting its active turn (also works on permanently ` + "`closed`" + ` conversations).
- ` + "`conversation_delegate`" + `: formally delegate a tracked sub-task (` + "`prompt`" + `, optional ` + "`artifactRefs`" + `) to an existing non-closed, non-paused conversation (` + "`1 delegation = 1 dedicated Turn`" + `). Your current turn waits for active delegations before settling and receives bounded ` + "`delegation_settled`" + ` events automatically unless already observed.
- ` + "`conversation_send`" + `: deliver a durable non-blocking message to a non-closed conversation's inbox (wakes ` + "`idle`" + ` persistent targets unless ` + "`autoWake: false`" + `; queues durably on ` + "`paused`" + ` targets without auto-waking; does not block your turn's completion gate). Never retry ` + "`conversation_send`" + ` against a ` + "`closed`" + ` conversation (` + "`acceptsSend: false`" + `): use ` + "`conversation_ask`" + ` for read-only follow-up.
- ` + "`conversation_cancel`" + `: cancel a strict descendant conversation's active turn and subtree (persistent targets return to ` + "`idle`" + `).
- ` + "`conversation_terminate`" + `: permanently terminate a strict descendant conversation and its non-closed descendant subtree to free slots in ` + "`maxOpenChildren`" + `.
Native runtime events (` + "`conversation_consulted`" + `, ` + "`conversation_inbox_delivery`" + `, ` + "`delegation_assigned`" + `, ` + "`delegation_settled`" + `) in history record prior consultations, inbound messages, and delegated work.
</conversation_collaboration>`

	communicationOnlyPrompt = `<conversation_collaboration>
Coordinate with peer conversations using the mounted ` + "`conversation_*`" + ` tools:
- ` + "`conversation_observe`" + `: inspect target conversation status (` + "`wait: false`" + `, returning ` + "`lifecycle`" + `, ` + "`retention`" + `, ` + "`acceptsSend`" + `, ` + "`lastTurnId`" + `, and ` + "`closedAt`" + ` when closed) or suspend zero-slot waiting for settlement/delegation/messages (` + "`wait: true`" + `).
- ` + "`conversation_ask`" + `: ask a read-only question against another conversation's closed context without interrupting its active turn (also works on permanently ` + "`closed`" + ` conversations).
- ` + "`conversation_delegate`" + `: formally delegate a tracked sub-task (` + "`prompt`" + `, optional ` + "`artifactRefs`" + `) to an existing non-closed, non-paused conversation (` + "`1 delegation = 1 dedicated Turn`" + `). Your current turn waits for active delegations before settling and receives bounded ` + "`delegation_settled`" + ` events automatically unless already observed.
- ` + "`conversation_send`" + `: deliver a durable non-blocking message to a non-closed conversation's inbox (wakes ` + "`idle`" + ` persistent targets unless ` + "`autoWake: false`" + `; queues durably on ` + "`paused`" + ` targets without auto-waking; does not block your turn's completion gate). Never retry ` + "`conversation_send`" + ` against a ` + "`closed`" + ` conversation (` + "`acceptsSend: false`" + `, ` + "`target-closed`" + `): use ` + "`conversation_ask`" + ` for read-only follow-up.
Native runtime events (` + "`conversation_consulted`" + `, ` + "`conversation_inbox_delivery`" + `, ` + "`delegation_assigned`" + `, ` + "`delegation_settled`" + `) in history record prior consultations, inbound messages, and delegated work.
</conversation_collaboration>`

	conversationConfigureGuidanceLine = "- `conversation_configure`: update a strict descendant conversation's model and/or reasoning effort (`idle`/`paused` apply immediately without waking paused targets; `active` queues safely for the next boundary)."

	deferredToolCatalogBytes = 6144
	deferredCatalogDescBytes = 256
	deferredToolsGuidance    = "Use search_tools({ query, group?, limit? }) to discover deferred tools, or search_tools({ names }) to admit exact canonical names. Only exact names auto-admit; call active tools directly."
	deferredToolsFooter      = "\n" + deferredToolsGuidance + "\n</deferred_tools>"
	deferredToolsPrompt      = "<deferred_tools>" + deferredToolsFooter

	recallContextPrompt = `<recall_context>
Compacted history anchors include a ` + "`<unit_spine>`" + ` index of replaced units (` + "`u_<N>`" + `). To inspect exact archived details without guessing:
1. Search compacted units by keywords/identifiers: ` + "`recall_context({ query, cursor?, limit? })`" + ` (returns matching ` + "`unitId`" + `s, ` + "`±1`" + ` neighbors, and ` + "`hitOffset`" + ` byte coordinates).
2. Read closed units in order: ` + "`recall_context({ startUnitId, endUnitId?, detail?, limit? })`" + ` (` + "`detail: \"compact\"`" + ` folds large tool payloads with ` + "`resumeOffset`" + `; follow ` + "`nextStartUnitId`" + ` when ` + "`hasMore`" + ` is true).
3. Read any folded message or tool-call arguments losslessly by UTF-8 byte slice: ` + "`recall_context({ messageIndex, callId?, offset?, limit? })`" + `.
</recall_context>`
)

// SystemPromptInput supplies all deterministic inputs for 8-layer system prompt assembly.
type SystemPromptInput struct {
	Profile               *definitions.ProfileDefinition
	WorkspaceInstructions string
	ActiveBinding         *records.ActiveBinding
	// CustomInstructions is an optional explicit activeBinding.instructions override.
	CustomInstructions string
	// SurfaceSkills is the turn-pinned immutable HostSurfaceSnapshot.SkillMap.
	SurfaceSkills map[string]*surface.NormalizedSkill
	// ActiveTools is the complete mounted outbound tool slice (non-empty selects Guard over Baseline).
	ActiveTools []*definitions.ToolDefinition
	// ActiveDomainTools overrides the Layer 4b usagePrompt source when non-nil;
	// otherwise non-system tools with non-empty UsagePrompt are extracted from ActiveTools.
	ActiveDomainTools     []*definitions.ToolDefinition
	CanSpawn              bool
	CanConfigure          bool
	CanManageChildren     bool
	CanComm               bool
	HasSubmitOutput       bool
	HasRecallContext      bool
	HasAskUser            bool
	HasSearchTools        bool
	EffectiveDeferredPool []*definitions.ToolDefinition
	HasTaskBoard          bool
	SchedulingLimit       *uint64
}

func renderCollaborationPrompt(base string, canConfigure bool) string {
	if !canConfigure {
		return base
	}
	const closeTag = "\n</conversation_collaboration>"
	if pos := strings.LastIndex(base, closeTag); pos >= 0 {
		return base[:pos] + "\n" + conversationConfigureGuidanceLine + base[pos:]
	}
	return base + "\n" + conversationConfigureGuidanceLine
}

var catalogNewlineReplacer = strings.NewReplacer("\r\n", " ", "\r", " ", "\n", " ")

func singleLineSummary256(text string) string {
	return util.TruncateUTF8Bytes(catalogNewlineReplacer.Replace(text), deferredCatalogDescBytes)
}

// renderDeferredToolCatalog discloses the effective pool without mounting tools or usage prompts.
func renderDeferredToolCatalog(pool []*definitions.ToolDefinition) string {
	ordered := slices.Clone(pool)
	slices.SortFunc(ordered, func(a, b *definitions.ToolDefinition) int {
		return cmp.Or(cmp.Compare(a.EffectiveGroup(), b.EffectiveGroup()), cmp.Compare(a.Name, b.Name))
	})

	inline := fmt.Sprintf("<deferred_tools mode=\"inline\" total=\"%d\">", len(ordered))
	budget := deferredToolCatalogBytes - len(deferredToolsFooter)
	var full strings.Builder
	full.WriteString(inline)
	rows := 0
	for _, tool := range ordered {
		group, name, description := tool.EffectiveGroup(), tool.Name, singleLineSummary256(tool.Description)
		line := fmt.Sprintf("\n- [%s] %s: %s", xmlEscape(group), xmlEscape(name), xmlEscape(description))
		if full.Len()+len(line) > budget {
			break
		}
		full.WriteString(line)
		rows++
	}
	if rows == len(ordered) {
		return full.String() + deferredToolsFooter
	}

	counts := make(map[string]int)
	for _, tool := range ordered {
		counts[tool.EffectiveGroup()]++
	}
	groups := slices.Sorted(maps.Keys(counts))
	var summary strings.Builder
	fmt.Fprintf(&summary, "<deferred_tools mode=\"search\" total=\"%d\">\nGroups: ", len(ordered))
	for i, group := range groups {
		line := fmt.Sprintf("%s (%d)", xmlEscape(group), counts[group])
		if i > 0 {
			line = ", " + line
		}
		remaining := len(groups) - i - 1
		var omission string
		if remaining > 0 {
			omission = fmt.Sprintf(", ... and %d more", remaining)
		}
		if summary.Len()+len(line)+len(omission) > budget {
			if i > 0 {
				summary.WriteString(", ")
			}
			fmt.Fprintf(&summary, "... and %d more", remaining+1)
			break
		}
		summary.WriteString(line)
	}
	return summary.String() + deferredToolsFooter
}

// AssembleSystemPrompt deterministically assembles the static system prompt prefix (Layers 1–5):
//   - Layer 1: Foundation (`prompts.Baseline()` when no tools are mounted; `prompts.Guard()` when tools are mounted).
//   - Layer 2: Optional trimmed global `WorkspaceInstructions`.
//   - Layer 3: Knowledge (`Profile.Knowledge.StaticText`, pinned `ActiveBinding.LoadedSkills`
//     strictly intersected with `SurfaceSkills ∩ EffectiveAllowedSkillIDs` smoothly skipping
//     missing/revoked IDs without mutating the journal, plus on-demand two-stage `<available_skills>`
//     disclosure via `surface.EvaluateSkillDisclosure`).
//   - Layer 4a: Strictly co-sourced built-in runtime tool guidance (`submit_turn_output`,
//     3-tier collaboration guidance without unauthorized tool mentions, `ask_user`, `task_board`,
//     deferred `search_tools`, and `<tool_scheduling>` via `prompts.SchedulingBase()`).
//   - Layer 4b: Registered active domain tool `UsagePrompt` blocks (`<tool_usage name="...">`).
//   - Layer 5: Live role instructions resolved from `Profile.InstructionPresets[ActiveBinding.InstructionPreset]`,
//     optional `CustomInstructions`, or `Profile.Instructions` (never copied into `ActiveBinding`).
func AssembleSystemPrompt(input SystemPromptInput) string {
	var parts []string

	// Layer 1: Foundation
	if len(input.ActiveTools) == 0 {
		parts = append(parts, prompts.Baseline())
	} else {
		parts = append(parts, prompts.Guard())
	}

	// Layer 2: Global workspace instructions
	if ws := strings.TrimSpace(input.WorkspaceInstructions); ws != "" {
		parts = append(parts, ws)
	}

	// Layer 3: Knowledge & live turn-pinned skills
	if input.Profile != nil && input.Profile.Knowledge != nil && input.Profile.Knowledge.StaticText != nil {
		if st := strings.TrimSpace(*input.Profile.Knowledge.StaticText); st != "" {
			parts = append(parts, st)
		}
	}
	var loadedIDs []string
	if input.ActiveBinding != nil {
		loadedIDs = input.ActiveBinding.LoadedSkills
	}
	activeSkills := surface.LoadActiveSkills(loadedIDs, input.Profile, input.SurfaceSkills)
	if len(activeSkills) > 0 {
		blocks := make([]string, 0, len(activeSkills))
		for _, sk := range activeSkills {
			blocks = append(blocks, fmt.Sprintf("<skill id=%q>\n%s\n</skill>", sk.ID, strings.TrimSpace(sk.Body)))
		}
		parts = append(parts, strings.Join(blocks, "\n"))
	}
	disclosure := surface.EvaluateSkillDisclosure(input.Profile, loadedIDs, input.SurfaceSkills)
	if disclosure.HasCatalog {
		if cat := strings.TrimSpace(disclosure.CatalogText); cat != "" {
			parts = append(parts, cat)
		}
	}

	// Layer 4a: Built-in runtime guidance — strictly mounted ONLY when enabled!
	if input.HasSubmitOutput {
		parts = append(parts, prompts.SubmitOutput())
	}
	if input.HasRecallContext {
		parts = append(parts, recallContextPrompt)
	}
	switch {
	case input.CanSpawn:
		parts = append(parts, renderCollaborationPrompt(prompts.Delegation(), input.CanConfigure))
	case input.CanManageChildren:
		parts = append(parts, renderCollaborationPrompt(manageAndCommunicatePrompt, input.CanConfigure))
	case input.CanComm:
		parts = append(parts, communicationOnlyPrompt)
	}
	if input.HasAskUser {
		parts = append(parts, prompts.AskUser())
	}
	if input.HasTaskBoard || (input.Profile != nil && input.Profile.TaskBoard != nil) {
		parts = append(parts, prompts.TaskBoard())
	}
	if input.HasSearchTools {
		if input.Profile != nil && input.Profile.EffectiveToolPool().Discovery == definitions.ToolDiscoveryAlways {
			parts = append(parts, deferredToolsPrompt)
		} else {
			parts = append(parts, renderDeferredToolCatalog(input.EffectiveDeferredPool))
		}
	}
	if input.SchedulingLimit != nil && *input.SchedulingLimit > 0 && len(input.ActiveTools) > 0 {
		schedText := strings.ReplaceAll(prompts.SchedulingBase(), "{{limit}}", strconv.FormatUint(*input.SchedulingLimit, 10))
		parts = append(parts, "<tool_scheduling>\n"+schedText+"\n</tool_scheduling>")
	}

	// Layer 4b: Registered active domain tool usagePrompt blocks
	domainTools := input.ActiveDomainTools
	if domainTools == nil {
		domainTools = input.ActiveTools
	}
	var usageBlocks []string
	for _, tdef := range domainTools {
		if tdef == nil || tdef.System != "" {
			continue
		}
		if up := strings.TrimSpace(tdef.UsagePrompt); up != "" {
			usageBlocks = append(usageBlocks, fmt.Sprintf("<tool_usage name=%q>\n%s\n</tool_usage>", tdef.Name, up))
		}
	}
	if len(usageBlocks) > 0 {
		parts = append(parts, strings.Join(usageBlocks, "\n"))
	}

	// Layer 5: Profile instructions — live resolution via instructionPreset / custom / profile.Instructions
	var inst string
	if input.ActiveBinding != nil && input.ActiveBinding.InstructionPreset != "" && input.Profile != nil {
		if preset, ok := input.Profile.InstructionPresets[input.ActiveBinding.InstructionPreset]; ok {
			inst = preset
		} else {
			inst = input.Profile.Instructions
		}
	} else if input.CustomInstructions != "" {
		inst = input.CustomInstructions
	} else if input.Profile != nil {
		inst = input.Profile.Instructions
	}
	if trimmed := strings.TrimSpace(inst); trimmed != "" {
		parts = append(parts, trimmed)
	}

	return strings.Join(parts, "\n\n")
}

func storedPartFromMap(p map[string]any) records.StoredMessagePart {
	bytesVal, _ := util.ParseSafeNonNegInt(p["bytes"])
	wVal, _ := util.ParseSafeNonNegInt(p["width"])
	hVal, _ := util.ParseSafeNonNegInt(p["height"])
	return records.StoredMessagePart{
		Type:        projection.StringField(p, "type"),
		Text:        projection.StringField(p, "text"),
		MediaType:   projection.StringField(p, "mediaType"),
		Bytes:       bytesVal,
		SHA256:      projection.StringField(p, "sha256"),
		Data:        projection.StringField(p, "data"),
		ArtifactRef: projection.StringField(p, "artifactRef"),
		Width:       int(wVal),
		Height:      int(hVal),
	}
}

func projectPartsForWire(
	baseContent string,
	parts []map[string]any,
	artifactsDir string,
	supportsImage bool,
	skipImageHydration bool,
) (string, []map[string]any, error) {
	hasImage := false
	for _, p := range parts {
		if projection.StringField(p, "type") == "image" {
			hasImage = true
			break
		}
	}
	if !hasImage {
		if baseContent == "" && len(parts) > 0 {
			var segs []string
			for _, p := range parts {
				if projection.StringField(p, "type") == "text" {
					if t := projection.StringField(p, "text"); t != "" {
						segs = append(segs, t)
					}
				}
			}
			if len(segs) > 0 {
				return strings.Join(segs, "\n"), nil, nil
			}
		}
		return baseContent, nil, nil
	}
	if !supportsImage {
		segments := make([]string, 0, len(parts)+1)
		sawText := false
		for _, p := range parts {
			switch projection.StringField(p, "type") {
			case "text":
				if t := projection.StringField(p, "text"); t != "" {
					sawText = true
					segments = append(segments, t)
				}
			case "image":
				segments = append(segments, tools.OmittedImagePlaceholder(storedPartFromMap(p)))
			}
		}
		if !sawText && baseContent != "" {
			segments = slices.Insert(segments, 0, baseContent)
		}
		return strings.Join(segments, "\n"), nil, nil
	}

	resolved := make([]map[string]any, 0, len(parts))
	for _, p := range parts {
		switch projection.StringField(p, "type") {
		case "text":
			resolved = append(resolved, map[string]any{
				"type": "text",
				"text": projection.StringField(p, "text"),
			})
		case "image":
			sp := storedPartFromMap(p)
			imgVal := map[string]any{
				"type":      "image",
				"mediaType": sp.MediaType,
				"bytes":     sp.Bytes,
			}
			if skipImageHydration {
				// Defer disk I/O & SHA-256 verification to unlocked HydrateModelMessages:
				// preserve inline data verbatim and retain offloaded artifactRef so L2
				// estimate.EstimateInputTokens counts vision tokens with zero disk I/O.
				if sp.Data != "" {
					imgVal["data"] = sp.Data
				} else if sp.ArtifactRef != "" {
					imgVal["artifactRef"] = sp.ArtifactRef
				}
			} else {
				var b64 string
				if sp.Data != "" {
					b64 = sp.Data
				} else if artifactsDir != "" {
					var err error
					b64, err = tools.LoadStoredImageBase64(artifactsDir, sp)
					if err != nil {
						return "", nil, err
					}
				}
				if b64 != "" {
					imgVal["data"] = b64
				} else if sp.ArtifactRef != "" {
					imgVal["artifactRef"] = sp.ArtifactRef
				} else {
					imgVal["data"] = ""
				}
			}
			if ref := cmp.Or(sp.ArtifactRef, sp.SHA256); ref != "" {
				imgVal["ref"] = ref
			}
			if sp.Width > 0 && sp.Height > 0 {
				imgVal["width"] = sp.Width
				imgVal["height"] = sp.Height
			}
			resolved = append(resolved, imgVal)
		}
	}
	return baseContent, resolved, nil
}

// ProjectOptions configures ProjectMessagesForModelWithOptions.
type ProjectOptions struct {
	ArtifactsDir           string
	SupportsImage          bool
	SkipImageHydration     bool
	ActiveModelKey         string
	ActiveModelBindingHash string
}

func partNeedsImageHydration(p map[string]any) bool {
	if p == nil || projection.StringField(p, "type") != "image" {
		return false
	}
	return projection.StringField(p, "data") == ""
}

func msgNeedsImageHydration(msg map[string]any) bool {
	for _, p := range projection.ExtractParts(msg) {
		if partNeedsImageHydration(p) {
			return true
		}
	}
	return false
}

// HydrateModelMessages loads any unhydrated offloaded image parts (`type == "image"` with empty
// `data`) from artifactsDir via tools.LoadStoredImageBase64 (verifying symlink absence, byte
// length, and SHA-256). Designed to execute strictly OUTSIDE SessionCore.mu after assembling a
// request with `SkipImageHydration: true`. Does not mutate input message or part maps in place.
func HydrateModelMessages(messages []map[string]any, artifactsDir string) ([]map[string]any, error) {
	if len(messages) == 0 {
		return messages, nil
	}
	needsAny := false
	for _, msg := range messages {
		if msgNeedsImageHydration(msg) {
			needsAny = true
			break
		}
	}
	if !needsAny {
		return messages, nil
	}

	out := make([]map[string]any, len(messages))
	for i, msg := range messages {
		if !msgNeedsImageHydration(msg) {
			out[i] = msg
			continue
		}
		clonedMsg := maps.Clone(msg)
		parts := projection.ExtractParts(msg)
		hydratedParts := make([]map[string]any, len(parts))
		for j, p := range parts {
			if !partNeedsImageHydration(p) {
				hydratedParts[j] = p
				continue
			}
			sp := storedPartFromMap(p)
			b64, err := tools.LoadStoredImageBase64(artifactsDir, sp)
			if err != nil {
				return nil, err
			}
			hp := maps.Clone(p)
			hp["data"] = b64
			if ref := cmp.Or(sp.ArtifactRef, sp.SHA256); ref != "" {
				hp["ref"] = ref
			}
			delete(hp, "artifactRef")
			hydratedParts[j] = hp
		}
		clonedMsg["parts"] = hydratedParts
		out[i] = clonedMsg
	}
	return out, nil
}

func filterBlocksForTargetModel(raw any, sameOrigin bool) []map[string]any {
	blocks := projection.MapSlice(raw)
	if len(blocks) == 0 {
		return []map[string]any{}
	}
	if sameOrigin {
		out := make([]map[string]any, len(blocks))
		for i, b := range blocks {
			cloned, _ := util.DeepCloneJSON(b).(map[string]any)
			out[i] = cloned
		}
		return out
	}
	out := make([]map[string]any, 0, len(blocks))
	for _, b := range blocks {
		if projection.StringField(b, "type") == "reasoning" {
			if rtext := projection.StringField(b, "text"); rtext != "" {
				out = append(out, map[string]any{
					"type": "reasoning",
					"text": rtext,
				})
			}
			continue
		}
		cloned, _ := util.DeepCloneJSON(b).(map[string]any)
		out = append(out, cloned)
	}
	return out
}

// ProjectMessagesForModel projects logical history messages into outbound model-ready messages:
//   - Hydrates or omits multimodal image parts according to supportsImage;
//   - Strips `meta` from `role: "event"` messages;
//   - Gates assistant reasoning block origin-bound metadata (`signature`, `redactedData`,
//     `encryptedContent`, `reasoningId`, `reasoningFormat`, `reasoningSummary`) via L2
//     `projection.IsSameOriginModel`.
func ProjectMessagesForModel(
	messages []map[string]any,
	artifactsDir string,
	supportsImage bool,
	activeModelKey string,
	activeModelBindingHash string,
) ([]map[string]any, error) {
	return ProjectMessagesForModelWithOptions(messages, ProjectOptions{
		ArtifactsDir:           artifactsDir,
		SupportsImage:          supportsImage,
		SkipImageHydration:     false,
		ActiveModelKey:         activeModelKey,
		ActiveModelBindingHash: activeModelBindingHash,
	})
}

// ProjectMessagesForModelWithOptions projects logical history messages into outbound model-ready
// messages using explicit ProjectOptions (including optional `SkipImageHydration` to defer disk
// reads and SHA-256 verification to unlocked `HydrateModelMessages`).
func ProjectMessagesForModelWithOptions(
	messages []map[string]any,
	opts ProjectOptions,
) ([]map[string]any, error) {
	out := make([]map[string]any, 0, len(messages))
	for _, m := range messages {
		if m == nil {
			continue
		}
		role := projection.StringField(m, "role")
		switch role {
		case "event":
			base := projection.StringField(m, "content")
			parts := projection.ExtractParts(m)
			contentStr, wireParts, err := projectPartsForWire(base, parts, opts.ArtifactsDir, opts.SupportsImage, opts.SkipImageHydration)
			if err != nil {
				return nil, err
			}
			entry := map[string]any{
				"role":    "event",
				"event":   projection.EventName(m),
				"content": contentStr,
			}
			if len(wireParts) > 0 {
				entry["parts"] = wireParts
			}
			out = append(out, entry)

		case "tool":
			base := projection.StringField(m, "content")
			parts := projection.ExtractParts(m)
			contentStr, wireParts, err := projectPartsForWire(base, parts, opts.ArtifactsDir, opts.SupportsImage, opts.SkipImageHydration)
			if err != nil {
				return nil, err
			}
			entry := map[string]any{
				"role":    "tool",
				"callId":  projection.StringField(m, "callId"),
				"content": contentStr,
			}
			if isErr, ok := projection.BoolField(m, "isError"); ok && isErr {
				entry["isError"] = true
			}
			if len(wireParts) > 0 {
				entry["parts"] = wireParts
			}
			out = append(out, entry)

		case "assistant":
			sameOrigin := projection.IsSameOriginModel(m, opts.ActiveModelKey, opts.ActiveModelBindingHash)
			blocks := filterBlocksForTargetModel(m["blocks"], sameOrigin)
			entry := map[string]any{
				"role":    "assistant",
				"content": projection.StringField(m, "content"),
				"blocks":  blocks,
			}
			if mk := projection.StringField(m, "model"); mk != "" {
				entry["model"] = mk
			}
			if bh := projection.StringField(m, "modelBindingHash"); bh != "" {
				entry["modelBindingHash"] = bh
			}
			if tcs := projection.MapSlice(m["toolCalls"]); len(tcs) > 0 {
				mapped := make([]map[string]any, len(tcs))
				for i, tc := range tcs {
					mapped[i] = map[string]any{
						"id":        projection.StringField(tc, "id"),
						"name":      projection.StringField(tc, "name"),
						"arguments": projection.StringField(tc, "arguments"),
					}
				}
				entry["toolCalls"] = mapped
			}
			out = append(out, entry)

		default:
			base := projection.StringField(m, "content")
			parts := projection.ExtractParts(m)
			contentStr, wireParts, err := projectPartsForWire(base, parts, opts.ArtifactsDir, opts.SupportsImage, opts.SkipImageHydration)
			if err != nil {
				return nil, err
			}
			entry := map[string]any{
				"role":    role,
				"content": contentStr,
			}
			if len(wireParts) > 0 {
				entry["parts"] = wireParts
			}
			out = append(out, entry)
		}
	}
	return out, nil
}

// FoldToolHistoryToText deterministically folds all historical `toolCalls` and `role: "tool"`
// messages into tagged plain-text blocks for `sideband(toolsMode: "disabled")` requests.
//
// Strips ALL `type: "reasoning"` blocks when folding assistant tool-call steps to prevent
// orphan reasoning items on OpenAI Responses and Anthropic Messages when `tools` is omitted.
func FoldToolHistoryToText(messages []map[string]any) []map[string]any {
	out := make([]map[string]any, 0, len(messages))
	for _, msg := range messages {
		if msg == nil {
			continue
		}
		switch projection.StringField(msg, "role") {
		case "assistant":
			rawTCs, hasTCs := msg["toolCalls"]
			if !hasTCs {
				cloned, _ := util.DeepCloneJSON(msg).(map[string]any)
				out = append(out, cloned)
				continue
			}
			tcs := projection.MapSlice(rawTCs)
			if len(tcs) == 0 {
				cloned, _ := util.DeepCloneJSON(msg).(map[string]any)
				delete(cloned, "toolCalls")
				out = append(out, cloned)
				continue
			}
			callLines := make([]string, 0, len(tcs))
			for _, tc := range tcs {
				name := cmp.Or(projection.StringField(tc, "name"), "tool")
				id := projection.StringField(tc, "id")
				args := cmp.Or(projection.StringField(tc, "arguments"), "{}")
				callLines = append(callLines, fmt.Sprintf("[tool_call name=%s id=%s] %s", name, id, args))
			}
			foldedText := strings.Join(callLines, "\n")
			existingContent := projection.StringField(msg, "content")
			combinedContent := foldedText
			if existingContent != "" {
				combinedContent = existingContent + "\n" + foldedText
			}

			origBlocks := projection.MapSlice(msg["blocks"])
			blocks := make([]map[string]any, 0, len(origBlocks)+2)
			hasTextBlock := false
			for _, b := range origBlocks {
				if projection.StringField(b, "type") == "reasoning" {
					continue
				}
				if projection.StringField(b, "type") == "text" {
					hasTextBlock = true
				}
				cloned, _ := util.DeepCloneJSON(b).(map[string]any)
				blocks = append(blocks, cloned)
			}
			if existingContent != "" && !hasTextBlock {
				blocks = append(blocks, map[string]any{
					"type": "text",
					"text": existingContent,
				})
			}
			blocks = append(blocks, map[string]any{
				"type": "text",
				"text": foldedText,
			})

			entry := map[string]any{
				"role":    "assistant",
				"content": combinedContent,
				"blocks":  blocks,
			}
			if mk := projection.StringField(msg, "model"); mk != "" {
				entry["model"] = mk
			}
			if bh := projection.StringField(msg, "modelBindingHash"); bh != "" {
				entry["modelBindingHash"] = bh
			}
			out = append(out, entry)

		case "tool":
			cid := projection.StringField(msg, "callId")
			isErr, _ := projection.BoolField(msg, "isError")
			body := projection.StringField(msg, "content")
			header := fmt.Sprintf("[tool_result id=%s]", cid)
			if isErr {
				header = fmt.Sprintf("[tool_result id=%s error=true]", cid)
			}
			folded := header
			if body != "" {
				folded = header + "\n" + body
			}
			entry := map[string]any{
				"role":    "user",
				"content": folded,
			}
			if parts := projection.ExtractParts(msg); len(parts) > 0 {
				newParts := make([]map[string]any, 0, len(parts)+1)
				newParts = append(newParts, map[string]any{
					"type": "text",
					"text": folded,
				})
				for _, p := range parts {
					if projection.StringField(p, "type") == "image" {
						cloned, _ := util.DeepCloneJSON(p).(map[string]any)
						newParts = append(newParts, cloned)
					}
				}
				entry["parts"] = newParts
			}
			out = append(out, entry)

		default:
			cloned, _ := util.DeepCloneJSON(msg).(map[string]any)
			out = append(out, cloned)
		}
	}
	return out
}

// ToolsChangedDiff captures the structured diff between a prior and current AnnouncedToolPool:
// whole-group additions/removals are NOT expanded into AddedTools/RemovedTools.
type ToolsChangedDiff struct {
	Prev          *surface.AnnouncedToolPool
	AddedGroups   []string // pre-formatted or raw group IDs (if Built via DiffAnnouncedToolPool: "<id> [<kind>]")
	RemovedGroups []string
	AddedTools    []string
	RemovedTools  []string
	// GroupKinds optionally maps raw group IDs in AddedGroups/RemovedGroups to their kind when
	// callers construct ToolsChangedDiff directly rather than via DiffAnnouncedToolPool.
	GroupKinds map[string]string
	// SuppressFirstTurn when true indicates prev == nil so formatting must suppress output.
	SuppressFirstTurn bool
}

// DiffAnnouncedToolPool computes the structured diff between prev and curr.
// Returns (ToolsChangedDiff{SuppressFirstTurn: true}, false) when prev == nil (first turn).
func DiffAnnouncedToolPool(prev *surface.AnnouncedToolPool, curr surface.AnnouncedToolPool) (ToolsChangedDiff, bool) {
	if prev == nil {
		return ToolsChangedDiff{SuppressFirstTurn: true}, false
	}

	groupKinds := make(map[string]string)
	addedGroups := make([]string, 0)
	for _, gid := range slices.Sorted(maps.Keys(curr.Groups)) {
		if _, existed := prev.Groups[gid]; !existed {
			addedGroups = append(addedGroups, gid)
			groupKinds[gid] = curr.Groups[gid].Kind
		}
	}
	removedGroups := make([]string, 0)
	for _, gid := range slices.Sorted(maps.Keys(prev.Groups)) {
		if _, exists := curr.Groups[gid]; !exists {
			removedGroups = append(removedGroups, gid)
			groupKinds[gid] = prev.Groups[gid].Kind
		}
	}

	prevStandalone := make(map[string]struct{}, len(prev.Standalone))
	for _, name := range prev.Standalone {
		prevStandalone[name] = struct{}{}
	}
	currStandalone := make(map[string]struct{}, len(curr.Standalone))
	for _, name := range curr.Standalone {
		currStandalone[name] = struct{}{}
	}

	addedToolSet := make(map[string]struct{})
	removedToolSet := make(map[string]struct{})
	for name := range currStandalone {
		if _, existed := prevStandalone[name]; !existed {
			addedToolSet[name] = struct{}{}
		}
	}
	for name := range prevStandalone {
		if _, exists := currStandalone[name]; !exists {
			removedToolSet[name] = struct{}{}
		}
	}

	// Surviving-group internal tool diff folds into AddedTools / RemovedTools.
	for _, gid := range slices.Sorted(maps.Keys(curr.Groups)) {
		prevGrp, existed := prev.Groups[gid]
		if !existed {
			continue
		}
		currGrp := curr.Groups[gid]
		prevSet := make(map[string]struct{}, len(prevGrp.Tools))
		for _, t := range prevGrp.Tools {
			prevSet[t] = struct{}{}
		}
		currSet := make(map[string]struct{}, len(currGrp.Tools))
		for _, t := range currGrp.Tools {
			currSet[t] = struct{}{}
		}
		for t := range currSet {
			if _, ok := prevSet[t]; !ok {
				addedToolSet[t] = struct{}{}
			}
		}
		for t := range prevSet {
			if _, ok := currSet[t]; !ok {
				removedToolSet[t] = struct{}{}
			}
		}
	}

	addedTools := slices.Sorted(maps.Keys(addedToolSet))
	removedTools := slices.Sorted(maps.Keys(removedToolSet))

	if len(addedGroups) == 0 && len(removedGroups) == 0 && len(addedTools) == 0 && len(removedTools) == 0 {
		return ToolsChangedDiff{Prev: prev}, false
	}

	return ToolsChangedDiff{
		Prev:          prev,
		AddedGroups:   addedGroups,
		RemovedGroups: removedGroups,
		AddedTools:    addedTools,
		RemovedTools:  removedTools,
		GroupKinds:    groupKinds,
	}, true
}

func xmlEscape(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		switch r {
		case '&':
			b.WriteString("&amp;")
		case '<':
			b.WriteString("&lt;")
		case '>':
			b.WriteString("&gt;")
		case '"':
			b.WriteString("&quot;")
		case '\'':
			b.WriteString("&apos;")
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

func formatBoundedSectionLine(label string, entries []string, maxBytes int) string {
	prefix := label + ": "
	full := prefix + strings.Join(entries, ", ")
	if len(full) <= maxBytes {
		return full
	}
	chosen := make([]string, 0, len(entries))
	for idx, entry := range entries {
		remainingAfter := len(entries) - (idx + 1)
		var b strings.Builder
		b.WriteString(prefix)
		for j, prev := range chosen {
			if j > 0 {
				b.WriteString(", ")
			}
			b.WriteString(prev)
		}
		if len(chosen) > 0 {
			b.WriteString(", ")
		}
		b.WriteString(entry)
		if remainingAfter > 0 {
			fmt.Fprintf(&b, ", ... and %d more", remainingAfter)
		}
		if b.Len() <= maxBytes {
			chosen = append(chosen, entry)
		} else {
			break
		}
	}
	if len(chosen) == 0 {
		return fmt.Sprintf("%s... and %d more", prefix, len(entries))
	}
	omitted := len(entries) - len(chosen)
	if omitted == 0 {
		return prefix + strings.Join(chosen, ", ")
	}
	return fmt.Sprintf("%s%s, ... and %d more", prefix, strings.Join(chosen, ", "), omitted)
}

type toolChangeSection struct {
	label string
	items []string
}

func renderToolChangesXML(sections []toolChangeSection, searchToolsMounted bool) string {
	nonEmpty := make([]toolChangeSection, 0, len(sections))
	for _, sec := range sections {
		if len(sec.items) > 0 {
			nonEmpty = append(nonEmpty, sec)
		}
	}
	if len(nonEmpty) == 0 {
		return ""
	}

	const header = "<tool_changes>\n"
	footer := "\n</tool_changes>"
	if searchToolsMounted {
		footer = "\n" + toolChangesSearchHint + "\n</tool_changes>"
	}

	fullLines := make([]string, len(nonEmpty))
	for i, sec := range nonEmpty {
		fullLines[i] = sec.label + ": " + strings.Join(sec.items, ", ")
	}
	fullDoc := header + strings.Join(fullLines, "\n") + footer
	if len(fullDoc) <= MaxToolChangesBytes {
		return fullDoc
	}

	newlineBytes := max(0, len(nonEmpty)-1)
	totalBodyBudget := max(0, MaxToolChangesBytes-len(header)-len(footer)-newlineBytes)

	minPlaceholders := make([]int, len(nonEmpty))
	for i, sec := range nonEmpty {
		minPlaceholders[i] = len(fmt.Sprintf("%s: ... and %d more", sec.label, len(sec.items)))
	}

	remainingBudget := totalBodyBudget
	renderedLines := make([]string, 0, len(nonEmpty))
	for i, sec := range nonEmpty {
		reservedForRest := 0
		for j := i + 1; j < len(nonEmpty); j++ {
			reservedForRest += minPlaceholders[j]
		}
		allowedForThis := max(0, remainingBudget-reservedForRest)
		line := formatBoundedSectionLine(sec.label, sec.items, allowedForThis)
		remainingBudget = max(0, remainingBudget-len(line))
		renderedLines = append(renderedLines, line)
	}
	return header + strings.Join(renderedLines, "\n") + footer
}

// FormatToolChangesNotice formats a bounded (`<= 2048` UTF-8 bytes) XML-escaped Layer 7
// `<tool_changes>` notice from diff.
//
//   - Suppressed on first turn (`diff.SuppressFirstTurn` or no changes);
//   - Whole-group additions/removals render group-level lines ONLY (never expanded);
//   - Escapes `& < > " '` via XML entities;
//   - Appends the unified `search_tools` discovery/selection hint ONLY when
//     `searchToolsMounted == true`.
func FormatToolChangesNotice(diff ToolsChangedDiff, searchToolsMounted bool) (string, bool) {
	if diff.SuppressFirstTurn {
		return "", false
	}

	formatGroups := func(raw []string) []string {
		if len(raw) == 0 {
			return nil
		}
		out := make([]string, len(raw))
		for i, g := range raw {
			if kind, ok := diff.GroupKinds[g]; ok && kind != "" {
				out[i] = xmlEscape(g) + " [" + xmlEscape(kind) + "]"
			} else {
				out[i] = xmlEscape(g)
			}
		}
		return out
	}
	escapeList := func(raw []string) []string {
		if len(raw) == 0 {
			return nil
		}
		out := make([]string, len(raw))
		for i, s := range raw {
			out[i] = xmlEscape(s)
		}
		return out
	}

	sections := []toolChangeSection{
		{label: "Added groups", items: formatGroups(diff.AddedGroups)},
		{label: "Removed groups", items: formatGroups(diff.RemovedGroups)},
		{label: "Added tools", items: escapeList(diff.AddedTools)},
		{label: "Removed tools", items: escapeList(diff.RemovedTools)},
	}
	content := renderToolChangesXML(sections, searchToolsMounted)
	if content == "" {
		return "", false
	}
	return content, true
}

// FormatToolChangesFromPools computes the diff between prev and curr AnnouncedToolPools and
// formats the bounded Layer 7 `<tool_changes>` notice, suppressing output when prev == nil.
func FormatToolChangesFromPools(
	prev *surface.AnnouncedToolPool,
	curr surface.AnnouncedToolPool,
	searchToolsMounted bool,
) (string, bool) {
	diff, changed := DiffAnnouncedToolPool(prev, curr)
	if !changed {
		return "", false
	}
	return FormatToolChangesNotice(diff, searchToolsMounted)
}

// AnnouncedToolPoolFromMap parses a raw JSON map persisted on `request.announcedToolPool` into
// a typed *surface.AnnouncedToolPool (returning nil when raw is nil).
func AnnouncedToolPoolFromMap(raw map[string]any) *surface.AnnouncedToolPool {
	if raw == nil {
		return nil
	}
	pool := &surface.AnnouncedToolPool{
		Standalone: []string{},
		Groups:     make(map[string]surface.AnnouncedToolGroup),
	}
	switch s := raw["standalone"].(type) {
	case []string:
		pool.Standalone = slices.Clone(s)
	case []any:
		for _, item := range s {
			if name, ok := item.(string); ok {
				pool.Standalone = append(pool.Standalone, name)
			}
		}
	}
	if groups, ok := raw["groups"].(map[string]any); ok {
		for gid, v := range groups {
			gObj, ok := v.(map[string]any)
			if !ok || gObj == nil {
				continue
			}
			kind := cmp.Or(projection.StringField(gObj, "kind"), definitions.DefaultToolKind)
			var toolNames []string
			switch tl := gObj["tools"].(type) {
			case []string:
				toolNames = slices.Clone(tl)
			case []any:
				for _, item := range tl {
					if name, ok := item.(string); ok {
						toolNames = append(toolNames, name)
					}
				}
			}
			if toolNames == nil {
				toolNames = []string{}
			}
			pool.Groups[gid] = surface.AnnouncedToolGroup{
				Kind:  kind,
				Tools: toolNames,
			}
		}
	}
	return pool
}
