package tools

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// ResolveToolsInput supplies the conversation, profile, surface snapshot, 3-layer overrides,
// and optional journal/capability flags to ResolveEffectiveTools.
type ResolveToolsInput struct {
	Surface                  *surface.EffectiveSurface
	Snapshot                 *surface.HostSurfaceSnapshot
	Profile                  *definitions.ProfileDefinition
	Conversation             *records.ConversationRecord
	SessionOverrides         surface.OverridesLayer
	MemoryOverrides          surface.OverridesLayer
	Journal                  *storage.Journal
	AdmittedDeferred         []string
	AdmittedSearchCalls      []surface.AdmittedSearchCall
	HasAnyDescendants        bool
	HasCompactionView        bool
	HasActiveBGTask          bool
	HasInboxArtifacts        bool
	HasOwnPersistedArtifacts bool
}

// ResolveEffectiveTools resolves a conversation's effective 4-segment outbound tool set,
// 6-state SessionToolEntries, AnnouncedToolPool, capability flags, and ToolFingerprints
// by combining L3 surface.EvaluateConversationTools with all 17 real built-in schemas and
// optional zero-pread Journal derivations (admitted deferred physical commitSeq order,
// monotonic-sticky descendant check, and artifact access sources).
func ResolveEffectiveTools(input ResolveToolsInput) surface.ToolPoolEvalResult {
	effSurface := input.Surface
	if effSurface == nil && input.Snapshot != nil {
		effSurface = surface.SingleEffectiveSurface(input.Snapshot)
	}

	profile := input.Profile
	if profile == nil && effSurface != nil && input.Conversation != nil {
		profile = effSurface.Profiles()[input.Conversation.ProfileKey]
	}

	hasAnyDescendants := input.HasAnyDescendants
	hasInboxArtifacts := input.HasInboxArtifacts
	hasOwnPersistedArtifacts := input.HasOwnPersistedArtifacts
	admittedDeferred := input.AdmittedDeferred

	if input.Journal != nil && input.Conversation != nil {
		cid := input.Conversation.ConversationID
		if !hasAnyDescendants {
			hasAnyDescendants = journalHasAnyDescendants(input.Journal, cid)
		}
		transferred, own := ConversationHasArtifactAccessSources(input.Journal, cid)
		hasInboxArtifacts = hasInboxArtifacts || transferred
		hasOwnPersistedArtifacts = hasOwnPersistedArtifacts || own

		if len(admittedDeferred) == 0 && len(input.AdmittedSearchCalls) == 0 && effSurface != nil {
			allReg := effSurface.AllRegisteredTools()
			if len(allReg) > 0 {
				candidateNames := make(map[string]struct{}, len(allReg))
				for name := range allReg {
					candidateNames[name] = struct{}{}
				}
				admittedDeferred = input.Journal.DeriveAdmittedDeferredOrder(cid, candidateNames)
			}
		}
	}

	var outputSchema map[string]any
	if profile != nil {
		outputSchema = profile.Completion.OutputSchema
	}

	return surface.EvaluateConversationTools(surface.ToolPoolEvalInput{
		Surface:                  effSurface,
		Profile:                  profile,
		Conversation:             input.Conversation,
		SessionOverrides:         input.SessionOverrides,
		MemoryOverrides:          input.MemoryOverrides,
		AdmittedDeferred:         admittedDeferred,
		AdmittedSearchCalls:      input.AdmittedSearchCalls,
		HasAnyDescendants:        hasAnyDescendants,
		HasCompactionView:        input.HasCompactionView,
		HasActiveBGTask:          input.HasActiveBGTask,
		HasInboxArtifacts:        hasInboxArtifacts,
		HasOwnPersistedArtifacts: hasOwnPersistedArtifacts,
		BuiltinTools:             BuiltinToolCatalog(outputSchema),
	})
}

// journalHasAnyDescendants performs a pure O(N_convs) zero-pread check over the active branch
// workingSet for any conversation whose parentId == cid (including closed children so mounting
// remains monotonic-sticky and preserves Prefix KV Cache).
func journalHasAnyDescendants(j *storage.Journal, cid string) bool {
	if j == nil || cid == "" {
		return false
	}
	for k, v := range j.WorkingSet() {
		if !strings.HasPrefix(k, records.ConversationPrefix) {
			continue
		}
		obj, ok := v.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		if pid, ok := obj["parentId"].(string); ok && pid == cid {
			return true
		}
	}
	return false
}

// AssembleOutboundToolSchemas converts an evaluated surface.ToolPoolEvalResult into isolated
// wire-ready outbound tool schemas (`[]map[string]any` in exact 4-segment canonical order)
// and a cloned `toolFingerprints` map for FrozenRequest.toolFingerprints.
func AssembleOutboundToolSchemas(eval surface.ToolPoolEvalResult) (wireTools []map[string]any, toolFingerprints map[string]string) {
	wireTools = make([]map[string]any, 0, len(eval.Tools))
	for _, tdef := range eval.Tools {
		if tdef == nil {
			continue
		}
		paramsCopy, _ := util.DeepCloneJSON(tdef.Parameters).(map[string]any)
		if paramsCopy == nil {
			paramsCopy = map[string]any{"type": "object"}
		}
		wireTools = append(wireTools, map[string]any{
			"name":        tdef.Name,
			"description": tdef.Description,
			"parameters":  paramsCopy,
		})
	}

	toolFingerprints = make(map[string]string, len(eval.ToolFingerprints)+len(eval.ActiveDomainByName))
	maps.Copy(toolFingerprints, eval.ToolFingerprints)
	for name, tdef := range eval.ActiveDomainByName {
		if tdef == nil {
			continue
		}
		if _, exists := toolFingerprints[name]; !exists {
			if fp, err := tdef.Fingerprint(); err == nil {
				toolFingerprints[name] = fp
			}
		}
	}
	return wireTools, toolFingerprints
}

// ToolDispatchCheckResult is the outcome of the single shared pre-dispatch domain tool
// authorization and declaration-stability recheck.
type ToolDispatchCheckResult struct {
	Allowed         bool
	Def             *definitions.ToolDefinition
	LiveFingerprint string
	Code            string // "" when Allowed; "tool-disabled" | "tool-changed" when denied
	Message         string
}

// CheckToolDispatchAllowed performs the single atomic pre-dispatch recheck against an
// evaluated tool pool (used at all 3 dispatch gates: before DynamicApproval evaluation,
// inside the commit lock immediately before writing dispatchStarted=true, and inside the
// commit lock when resuming recovered pending interactions):
//   - Returns `tool-disabled` if toolName is absent or not active in eval.ActiveDomainByName.
//   - Returns `tool-changed` if expectedFingerprint != "" and the live declaration fingerprint
//     differs from expectedFingerprint.
func CheckToolDispatchAllowed(
	eval surface.ToolPoolEvalResult,
	toolName string,
	expectedFingerprint string,
) ToolDispatchCheckResult {
	def, ok := eval.ActiveDomainByName[toolName]
	if !ok || def == nil {
		return ToolDispatchCheckResult{
			Allowed: false,
			Code:    "tool-disabled",
			Message: fmt.Sprintf("Tool %q is disabled or no longer available before dispatch.", toolName),
		}
	}
	liveFP := eval.ToolFingerprints[toolName]
	if liveFP == "" {
		liveFP, _ = def.Fingerprint()
	}
	if expectedFingerprint != "" && liveFP != expectedFingerprint {
		return ToolDispatchCheckResult{
			Allowed:         false,
			LiveFingerprint: liveFP,
			Code:            "tool-changed",
			Message:         fmt.Sprintf("Tool %q declaration changed before dispatch.", toolName),
		}
	}
	return ToolDispatchCheckResult{
		Allowed:         true,
		Def:             def,
		LiveFingerprint: liveFP,
	}
}

// RecheckDomainToolBeforeDispatch evaluates the live effective surface, 3-layer overrides,
// and admitted deferred set for input, then runs CheckToolDispatchAllowed.
func RecheckDomainToolBeforeDispatch(
	input ResolveToolsInput,
	toolName string,
	expectedFingerprint string,
) ToolDispatchCheckResult {
	effSurface := input.Surface
	if effSurface == nil && input.Snapshot != nil {
		effSurface = surface.SingleEffectiveSurface(input.Snapshot)
	}
	if effSurface == nil || input.Conversation == nil {
		return ToolDispatchCheckResult{
			Allowed: false,
			Code:    "tool-disabled",
			Message: fmt.Sprintf("Tool %q is disabled or no longer available before dispatch.", toolName),
		}
	}
	profile := input.Profile
	if profile == nil {
		profile = effSurface.Profiles()[input.Conversation.ProfileKey]
	}
	if profile == nil {
		return ToolDispatchCheckResult{
			Allowed: false,
			Code:    "tool-disabled",
			Message: fmt.Sprintf("Profile %q is no longer available for tool %q.", input.Conversation.ProfileKey, toolName),
		}
	}
	input.Surface = effSurface
	input.Profile = profile
	eval := ResolveEffectiveTools(input)
	return CheckToolDispatchAllowed(eval, toolName, expectedFingerprint)
}

// ReplayForTool returns the canonical persisted `call:<callRef>.replay` classification
// ("safe" when def declares Idempotent == true or is a built-in system tool; "unsafe" otherwise).
func ReplayForTool(def *definitions.ToolDefinition) string {
	if def != nil && (def.Idempotent || def.System != "") {
		return "safe"
	}
	return "unsafe"
}

// IsPersistedCallReplaySafe classifies an already-dispatched `call:<callRef>` record strictly
// from its persisted `replay` field without consulting post-restart host `def.Idempotent`:
//   - "safe"   -> true
//   - "unsafe" -> false
//   - "" (legacy record lacking `replay`) -> false EXCEPT built-in system tools (either in
//     surface.CanonicalBuiltinToolOrder or a definition with `def.System != ""`); NEVER falls
//     back to host `def.Idempotent`.
func IsPersistedCallReplaySafe(callObj map[string]any, snap *surface.HostSurfaceSnapshot) bool {
	if callObj == nil {
		return false
	}
	if replay, _ := callObj["replay"].(string); replay != "" {
		return replay == "safe"
	}
	name, _ := callObj["name"].(string)
	if name == "" {
		return false
	}
	if slices.Contains(surface.CanonicalBuiltinToolOrder, name) {
		return true
	}
	if snap != nil {
		def := snap.RegisteredTools[name]
		if def == nil {
			def = snap.CoreTools[name]
		}
		if def != nil && def.System != "" {
			return true
		}
	}
	return false
}
