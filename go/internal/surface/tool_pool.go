package surface

import (
	"cmp"
	"maps"
	"slices"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// CanonicalBuiltinToolOrder is the exact 17-item Segment 2 built-in mounting order aligned across
// TypeScript, Python, Rust, and Go.
var CanonicalBuiltinToolOrder = []string{
	"submit_turn_output",
	"read_artifact",
	"recall_context",
	"search_tools",
	"search_skills",
	"load_skill",
	"conversation_spawn",
	"conversation_configure",
	"conversation_cancel",
	"conversation_terminate",
	"conversation_observe",
	"conversation_ask",
	"conversation_delegate",
	"conversation_send",
	"background_task",
	"ask_user",
	"task_board",
}

// OverrideScope identifies the override precedence tier ("server", "session", "memory", or "none").
type OverrideScope string

const (
	OverrideScopeNone    OverrideScope = "none"
	OverrideScopeServer  OverrideScope = "server"
	OverrideScopeSession OverrideScope = "session"
	OverrideScopeMemory  OverrideScope = "memory"
)

// IsValid reports whether s is a valid OverrideScope.
func (s OverrideScope) IsValid() bool {
	switch s {
	case OverrideScopeNone, OverrideScopeServer, OverrideScopeSession, OverrideScopeMemory:
		return true
	default:
		return false
	}
}

// ToolOverrideState is the three-state override value for dynamic toolGroups or individual tools.
type ToolOverrideState string

const (
	ToolOverrideDisabled ToolOverrideState = "disabled"
	ToolOverrideEnabled  ToolOverrideState = "enabled"
	ToolOverrideInherit  ToolOverrideState = "inherit"
)

// ParseToolOverrideState validates and converts a raw string into ToolOverrideState.
func ParseToolOverrideState(raw string) (ToolOverrideState, bool) {
	switch ToolOverrideState(raw) {
	case ToolOverrideDisabled, ToolOverrideEnabled, ToolOverrideInherit:
		return ToolOverrideState(raw), true
	default:
		return "", false
	}
}

// OverridesLayer holds normalized override states (`disabled` or `enabled`; `inherit` deletes the key)
// for a single layer (`session` or `memory`) or merged effective view.
type OverridesLayer struct {
	ToolGroups map[string]ToolOverrideState `json:"toolGroups"`
	Tools      map[string]ToolOverrideState `json:"tools"`
}

// EmptyOverridesLayer returns an initialized empty OverridesLayer.
func EmptyOverridesLayer() OverridesLayer {
	return OverridesLayer{
		ToolGroups: map[string]ToolOverrideState{},
		Tools:      map[string]ToolOverrideState{},
	}
}

// IsEmpty reports whether neither ToolGroups nor Tools contains any override entries.
func (l OverridesLayer) IsEmpty() bool {
	return len(l.ToolGroups) == 0 && len(l.Tools) == 0
}

// Clone returns an independent copy of l.
func (l OverridesLayer) Clone() OverridesLayer {
	tg := make(map[string]ToolOverrideState, len(l.ToolGroups))
	maps.Copy(tg, l.ToolGroups)
	ts := make(map[string]ToolOverrideState, len(l.Tools))
	maps.Copy(ts, l.Tools)
	return OverridesLayer{ToolGroups: tg, Tools: ts}
}

// ApplyPatch mutates l in place according to patch (`inherit` deletes keys).
func (l *OverridesLayer) ApplyPatch(patch SessionOverridesPatch) {
	if l.ToolGroups == nil {
		l.ToolGroups = make(map[string]ToolOverrideState)
	}
	if l.Tools == nil {
		l.Tools = make(map[string]ToolOverrideState)
	}
	for g, st := range patch.ToolGroups {
		if st == ToolOverrideInherit {
			delete(l.ToolGroups, g)
		} else {
			l.ToolGroups[g] = st
		}
	}
	for t, st := range patch.Tools {
		if st == ToolOverrideInherit {
			delete(l.Tools, t)
		} else {
			l.Tools[t] = st
		}
	}
}

// MergeOverridesLayers merges lower and higher layers with higher taking precedence.
func MergeOverridesLayers(lower, higher OverridesLayer) OverridesLayer {
	out := lower.Clone()
	for k, v := range higher.ToolGroups {
		out.ToolGroups[k] = v
	}
	for k, v := range higher.Tools {
		out.Tools[k] = v
	}
	return out
}

// ToJSONMap encodes l as a JSON-shaped map `{ "toolGroups": {...}, "tools": {...} }`.
func (l OverridesLayer) ToJSONMap() map[string]any {
	groups := make(map[string]any, len(l.ToolGroups))
	for k, v := range l.ToolGroups {
		groups[k] = string(v)
	}
	tools := make(map[string]any, len(l.Tools))
	for k, v := range l.Tools {
		tools[k] = string(v)
	}
	return map[string]any{
		"toolGroups": groups,
		"tools":      tools,
	}
}

// OverridesLayerFromJSON strictly parses a persisted `session:overrides` JSON value, returning
// `503 corrupt-session` on invalid group/tool keys or states.
func OverridesLayerFromJSON(val any) (OverridesLayer, error) {
	out := EmptyOverridesLayer()
	obj, ok := val.(map[string]any)
	if !ok || obj == nil {
		return out, nil
	}
	if rawGroups, exists := obj["toolGroups"]; exists && rawGroups != nil {
		gmap, ok := rawGroups.(map[string]any)
		if !ok {
			return OverridesLayer{}, errors.NewService("corrupt-session", 503, "", nil)
		}
		for k, v := range gmap {
			if k == definitions.DefaultToolGroup || !util.IsValidToolGroup(k) {
				return OverridesLayer{}, errors.NewService("corrupt-session", 503, "", nil)
			}
			sv, isStr := v.(string)
			if !isStr {
				return OverridesLayer{}, errors.NewService("corrupt-session", 503, "", nil)
			}
			st, valid := ParseToolOverrideState(sv)
			if !valid {
				return OverridesLayer{}, errors.NewService("corrupt-session", 503, "", nil)
			}
			if st != ToolOverrideInherit {
				out.ToolGroups[k] = st
			}
		}
	}
	if rawTools, exists := obj["tools"]; exists && rawTools != nil {
		tmap, ok := rawTools.(map[string]any)
		if !ok {
			return OverridesLayer{}, errors.NewService("corrupt-session", 503, "", nil)
		}
		for k, v := range tmap {
			if !util.IsValidToolName(k) || definitions.IsReservedToolName(k) {
				return OverridesLayer{}, errors.NewService("corrupt-session", 503, "", nil)
			}
			sv, isStr := v.(string)
			if !isStr {
				return OverridesLayer{}, errors.NewService("corrupt-session", 503, "", nil)
			}
			st, valid := ParseToolOverrideState(sv)
			if !valid {
				return OverridesLayer{}, errors.NewService("corrupt-session", 503, "", nil)
			}
			if st != ToolOverrideInherit {
				out.Tools[k] = st
			}
		}
	}
	return out, nil
}

// SessionOverridesPatch is passed to Session.SetOverrides.
type SessionOverridesPatch struct {
	ToolGroups map[string]ToolOverrideState `json:"toolGroups,omitempty"`
	Tools      map[string]ToolOverrideState `json:"tools,omitempty"`
}

// SessionOverridesView is the snapshot of a session's 3-layer override state returned by
// Session.SetOverrides / Session.Overrides.
type SessionOverridesView struct {
	Rev       uint64         `json:"rev"`
	Session   OverridesLayer `json:"session"`
	Memory    OverridesLayer `json:"memory"`
	Effective OverridesLayer `json:"effective"`
}

// ValidateOverridesPatch strictly validates group IDs (forbidding `"default"`), tool names
// (forbidding reserved names), and states (`400 invalid-override`). Unknown future group/tool
// names are permitted so hosts can pre-disable asynchronous groups/tools before arrival.
func ValidateOverridesPatch(patch SessionOverridesPatch) error {
	for groupID, st := range patch.ToolGroups {
		if groupID == definitions.DefaultToolGroup || !util.IsValidToolGroup(groupID) {
			return errors.NewService("invalid-override", 400, "", map[string]any{
				"field": "toolGroups",
				"group": groupID,
			})
		}
		if _, ok := ParseToolOverrideState(string(st)); !ok {
			return errors.NewService("invalid-override", 400, "", map[string]any{
				"field": "toolGroups",
				"group": groupID,
				"state": string(st),
			})
		}
	}
	for toolName, st := range patch.Tools {
		if !util.IsValidToolName(toolName) || definitions.IsReservedToolName(toolName) {
			return errors.NewService("invalid-override", 400, "", map[string]any{
				"field": "tools",
				"tool":  toolName,
			})
		}
		if _, ok := ParseToolOverrideState(string(st)); !ok {
			return errors.NewService("invalid-override", 400, "", map[string]any{
				"field": "tools",
				"tool":  toolName,
				"state": string(st),
			})
		}
	}
	return nil
}

// ToolListFilter filters AgentServer.ListTools and Session.ListTools results.
type ToolListFilter struct {
	Owner  definitions.ToolOwner  `json:"owner,omitempty"`
	Kind   string                 `json:"kind,omitempty"`
	Group  string                 `json:"group,omitempty"`
	Status definitions.ToolStatus `json:"status,omitempty"`
}

// ServerToolEntry is a server-level tool registry entry returned by AgentServer.ListTools.
type ServerToolEntry struct {
	Name        string                   `json:"name"`
	Owner       definitions.ToolOwner    `json:"owner"`
	Kind        string                   `json:"kind"`
	Group       string                   `json:"group"`
	Delivery    definitions.ToolDelivery `json:"delivery"`
	Enabled     bool                     `json:"enabled"`
	Description string                   `json:"description"`
	Fingerprint string                   `json:"fingerprint"`
}

// SessionToolEntry is a conversation-level evaluated tool entry returned by Session.ListTools.
type SessionToolEntry struct {
	Name          string                   `json:"name"`
	Owner         definitions.ToolOwner    `json:"owner"`
	Kind          string                   `json:"kind"`
	Group         string                   `json:"group"`
	Delivery      definitions.ToolDelivery `json:"delivery"`
	Status        definitions.ToolStatus   `json:"status"`
	OverrideScope OverrideScope            `json:"overrideScope"`
	Admitted      bool                     `json:"admitted"`
	Description   string                   `json:"description"`
	Fingerprint   string                   `json:"fingerprint"`
}

// MatchGroupPattern matches a dynamic group ID against a validated ToolPool group pattern
// (`"*"`, exact groupID, or `"<prefix>*"`). Never matches `"default"`.
func MatchGroupPattern(group, pattern string) bool {
	return definitions.MatchGroupPattern(pattern, group)
}

// MatchAnyGroupPattern matches a dynamic group ID against any pattern in patterns.
func MatchAnyGroupPattern(group string, patterns []string) bool {
	return definitions.MatchAnyGroupPattern(patterns, group)
}

// IntersectGroupPatterns computes the canonical prefix-pattern intersection algebra
// (pairwise intersection -> deduplication -> subsumption pruning -> ASCII ascending sort).
func IntersectGroupPatterns(a, b []string) []string {
	return definitions.IntersectGroupPatterns(a, b)
}

// ServerListTools enumerates registered tools from snap sorted by ASCII (group, name).
// Filtering by Owner == ToolOwnerSystem returns an empty slice because system tools are mounted
// strictly per conversation capability.
func ServerListTools(snap *HostSurfaceSnapshot, filter *ToolListFilter) []ServerToolEntry {
	if snap == nil || (filter != nil && filter.Owner == definitions.ToolOwnerSystem) {
		return []ServerToolEntry{}
	}
	entries := make([]ServerToolEntry, 0, len(snap.RegisteredTools))
	for _, tdef := range snap.RegisteredTools {
		group := tdef.EffectiveGroup()
		kind := tdef.EffectiveKind()
		enabled := false
		var groupDelivery definitions.ToolDelivery
		if group == definitions.DefaultToolGroup {
			enabled = true
		} else if grp, ok := snap.ToolGroups[group]; ok && grp != nil {
			enabled = grp.Enabled
			groupDelivery = grp.Delivery
		}
		var delivery definitions.ToolDelivery
		if group == definitions.DefaultToolGroup {
			delivery = cmp.Or(tdef.Delivery, definitions.ToolDeliveryEager)
		} else {
			delivery = cmp.Or(tdef.Delivery, groupDelivery, definitions.ToolDeliveryDeferred)
		}
		if filter != nil {
			if filter.Kind != "" && filter.Kind != kind {
				continue
			}
			if filter.Group != "" && filter.Group != group {
				continue
			}
		}
		fp, _ := tdef.Fingerprint()
		entries = append(entries, ServerToolEntry{
			Name:        tdef.Name,
			Owner:       definitions.ToolOwnerRegistered,
			Kind:        kind,
			Group:       group,
			Delivery:    delivery,
			Enabled:     enabled,
			Description: tdef.Description,
			Fingerprint: fp,
		})
	}
	slices.SortFunc(entries, func(a, b ServerToolEntry) int {
		if c := cmp.Compare(a.Group, b.Group); c != 0 {
			return c
		}
		return cmp.Compare(a.Name, b.Name)
	})
	return entries
}

// FilterSessionToolEntries filters evaluated SessionToolEntry items by filter.
func FilterSessionToolEntries(entries []SessionToolEntry, filter *ToolListFilter) []SessionToolEntry {
	if filter == nil {
		return entries
	}
	out := make([]SessionToolEntry, 0, len(entries))
	for _, e := range entries {
		if filter.Owner != "" && e.Owner != filter.Owner {
			continue
		}
		if filter.Kind != "" && e.Kind != filter.Kind {
			continue
		}
		if filter.Group != "" && e.Group != filter.Group {
			continue
		}
		if filter.Status != "" && e.Status != filter.Status {
			continue
		}
		out = append(out, e)
	}
	return out
}

// EffectiveDelivery computes effectiveDelivery(tool, profile, surface) per the single precedence chain:
//  1. Profile.DeferredTools contains tool.Name -> Deferred
//  2. tool.Delivery declared -> tool.Delivery
//  3. Dynamic group declares group.Delivery -> group.Delivery
//  4. Core tool -> Eager; Dynamic group -> Profile.ToolPool.DynamicDelivery (default Deferred).
func EffectiveDelivery(
	tdef *definitions.ToolDefinition,
	profile *definitions.ProfileDefinition,
	surface *EffectiveSurface,
) definitions.ToolDelivery {
	if profile != nil && slices.Contains(profile.DeferredTools, tdef.Name) {
		return definitions.ToolDeliveryDeferred
	}
	if tdef.Delivery != "" {
		return tdef.Delivery
	}
	group := tdef.EffectiveGroup()
	if group != definitions.DefaultToolGroup {
		if surface != nil {
			if grp, ok := surface.ToolGroups()[group]; ok && grp != nil && grp.Delivery != "" {
				return grp.Delivery
			}
		}
		if profile != nil {
			return profile.EffectiveToolPool().DynamicDelivery
		}
		return definitions.ToolDeliveryDeferred
	}
	return definitions.ToolDeliveryEager
}

// ResolveGroupSwitch evaluates 3-layer enablement (`Memory > Session > Server`) for one tool group.
func ResolveGroupSwitch(
	groupID string,
	isDynamic bool,
	allowedGroups []string,
	surface *EffectiveSurface,
	sessionOverrides OverridesLayer,
	memoryOverrides OverridesLayer,
) (enabled bool, disabledStatus definitions.ToolStatus, scope OverrideScope) {
	if groupID == definitions.DefaultToolGroup {
		return true, "", OverrideScopeNone
	}
	serverOn := false
	if surface != nil {
		if grp, ok := surface.ToolGroups()[groupID]; ok && grp != nil {
			serverOn = grp.Enabled
		}
	}

	var ovState ToolOverrideState
	ovScope := OverrideScopeNone
	if st, ok := memoryOverrides.ToolGroups[groupID]; ok {
		ovState = st
		ovScope = OverrideScopeMemory
	} else if st, ok := sessionOverrides.ToolGroups[groupID]; ok {
		ovState = st
		ovScope = OverrideScopeSession
	}

	switch ovState {
	case ToolOverrideDisabled:
		return false, definitions.ToolStatusDisabledBySession, ovScope
	case ToolOverrideEnabled:
		if (isDynamic && MatchAnyGroupPattern(groupID, allowedGroups)) || serverOn {
			return true, "", ovScope
		}
		return false, definitions.ToolStatusDisabledByServer, OverrideScopeNone
	default: // "" or ToolOverrideInherit
		if serverOn {
			return true, "", OverrideScopeNone
		}
		return false, definitions.ToolStatusDisabledByServer, OverrideScopeNone
	}
}

// ParentStaticBoundary returns the pure static core tools allowed by conv's toolPool boundary.
func ParentStaticBoundary(
	conv *records.ConversationRecord,
	profile *definitions.ProfileDefinition,
	surface *EffectiveSurface,
) []string {
	if conv == nil || surface == nil {
		return nil
	}
	core := surface.CoreTools()
	if conv.ToolPool.Mode == string(definitions.ToolPoolDynamic) {
		src := conv.ToolPool.AllowedTools
		if src == nil && profile != nil {
			src = profile.Tools
		}
		out := make([]string, 0, len(src))
		for _, t := range src {
			if _, ok := core[t]; ok {
				out = append(out, t)
			}
		}
		return out
	}
	out := make([]string, 0, len(conv.ToolPool.Tools))
	for _, t := range conv.ToolPool.Tools {
		if _, ok := core[t]; ok {
			out = append(out, t)
		}
	}
	return out
}

// ParentGroupPatterns returns the pure dynamic group patterns allowed by conv's toolPool boundary.
func ParentGroupPatterns(conv *records.ConversationRecord, profile *definitions.ProfileDefinition) []string {
	if conv == nil || conv.ToolPool.Mode != string(definitions.ToolPoolDynamic) {
		return nil
	}
	if conv.ToolPool.AllowedGroups != nil {
		return slices.Clone(conv.ToolPool.AllowedGroups)
	}
	if profile != nil {
		return profile.EffectiveToolPool().Groups
	}
	return nil
}

// ConversationPoolBoundaryTools returns the pure pool boundary tool names WITHOUT overrides,
// activeBinding.tools narrowing, or deferred admission state.
func ConversationPoolBoundaryTools(
	conv *records.ConversationRecord,
	profile *definitions.ProfileDefinition,
	surface *EffectiveSurface,
) map[string]struct{} {
	out := make(map[string]struct{})
	if conv == nil || surface == nil {
		return out
	}
	all := surface.AllRegisteredTools()
	if conv.ToolPool.Mode != string(definitions.ToolPoolDynamic) {
		for _, t := range conv.ToolPool.Tools {
			if _, ok := all[t]; ok {
				out[t] = struct{}{}
			}
		}
		return out
	}
	for _, t := range ParentStaticBoundary(conv, profile, surface) {
		out[t] = struct{}{}
	}
	patterns := ParentGroupPatterns(conv, profile)
	for gid, grp := range surface.ToolGroups() {
		if MatchAnyGroupPattern(gid, patterns) {
			for name := range grp.Tools {
				out[name] = struct{}{}
			}
		}
	}
	return out
}

// ChildCapTools returns the deterministic ordered list of all tools reachable by childProfile
// (core profile.Tools order + matching dynamic groups in ASCII (group, name) order).
func ChildCapTools(childProfile *definitions.ProfileDefinition, surface *EffectiveSurface) []string {
	if childProfile == nil || surface == nil {
		return nil
	}
	core := surface.CoreTools()
	seen := make(map[string]struct{})
	var out []string
	for _, t := range childProfile.Tools {
		if _, ok := core[t]; ok {
			if _, dup := seen[t]; !dup {
				seen[t] = struct{}{}
				out = append(out, t)
			}
		}
	}
	patterns := childProfile.EffectiveToolPool().Groups
	if len(patterns) > 0 {
		groups := surface.ToolGroups()
		for _, gid := range slices.Sorted(maps.Keys(groups)) {
			if !MatchAnyGroupPattern(gid, patterns) {
				continue
			}
			for _, name := range slices.Sorted(maps.Keys(groups[gid].Tools)) {
				if _, dup := seen[name]; !dup {
					seen[name] = struct{}{}
					out = append(out, name)
				}
			}
		}
	}
	return out
}

// AnnouncedToolGroup summarizes one dynamic group inside AnnouncedToolPool.
type AnnouncedToolGroup struct {
	Kind  string   `json:"kind"`
	Tools []string `json:"tools"`
}

// AnnouncedToolPool is the lightweight pool projection persisted on FrozenRequest.announcedToolPool.
type AnnouncedToolPool struct {
	Standalone []string                      `json:"standalone"`
	Groups     map[string]AnnouncedToolGroup `json:"groups"`
}

// AdmittedSearchCall captures the physical Journal coordinates of one succeeded `search_tools`
// call for pure L3 deferred-tool admission ordering (zero storage dependency).
type AdmittedSearchCall struct {
	CommitSeq     uint64
	DeclOrder     int
	ChangeIdx     int
	CallRef       string
	AdmittedNames []string
}

// DeriveAdmittedDeferredOrder deterministically orders admitted deferred tool names strictly by
// physical `(CommitSeq, DeclOrder, ChangeIdx, CallRef)` ascending, deduplicating first admission
// and optionally filtering to names present in effectiveDeferred (when non-nil).
func DeriveAdmittedDeferredOrder(calls []AdmittedSearchCall, effectiveDeferred map[string]struct{}) []string {
	if len(calls) == 0 {
		return nil
	}
	sorted := slices.Clone(calls)
	slices.SortFunc(sorted, func(a, b AdmittedSearchCall) int {
		if c := cmp.Compare(a.CommitSeq, b.CommitSeq); c != 0 {
			return c
		}
		if c := cmp.Compare(a.DeclOrder, b.DeclOrder); c != 0 {
			return c
		}
		if c := cmp.Compare(a.ChangeIdx, b.ChangeIdx); c != 0 {
			return c
		}
		return cmp.Compare(a.CallRef, b.CallRef)
	})
	seen := make(map[string]struct{})
	var admitted []string
	for _, hit := range sorted {
		for _, name := range hit.AdmittedNames {
			if name == "" {
				continue
			}
			if effectiveDeferred != nil {
				if _, ok := effectiveDeferred[name]; !ok {
					continue
				}
			}
			if _, dup := seen[name]; !dup {
				seen[name] = struct{}{}
				admitted = append(admitted, name)
			}
		}
	}
	return admitted
}

// ToolPoolEvalInput carries all pure inputs required by EvaluateConversationTools (zero storage I/O).
type ToolPoolEvalInput struct {
	Surface                  *EffectiveSurface
	Snapshot                 *HostSurfaceSnapshot
	Profile                  *definitions.ProfileDefinition
	Conversation             *records.ConversationRecord
	SessionOverrides         OverridesLayer
	MemoryOverrides          OverridesLayer
	AdmittedDeferred         []string
	AdmittedSearchCalls      []AdmittedSearchCall
	HasAnyDescendants        bool
	HasCompactionView        bool
	HasActiveBGTask          bool
	HasInboxArtifacts        bool
	HasOwnPersistedArtifacts bool
	BuiltinTools             map[string]*definitions.ToolDefinition
}

// ToolPoolEvalResult is the complete evaluated 3-layer tool pool, 6-state statuses, 4-segment
// outbound tool order, capability flags, AnnouncedToolPool, and tool fingerprints.
type ToolPoolEvalResult struct {
	// Tools holds the complete outbound tools in exact 4-segment canonical order:
	// [Segment 1: eager core (Profile.tools order)]
	// -> [Segment 2: built-in system (17-item CanonicalBuiltinToolOrder)]
	// -> [Segment 3: eager dynamic ((group, name) ASCII)]
	// -> [Segment 4: admitted deferred (physical (commitSeq, changeIdx) order)].
	Tools                    []*definitions.ToolDefinition
	Segment1CoreEager        []*definitions.ToolDefinition
	Segment2Builtins         []*definitions.ToolDefinition
	Segment3DynamicEager     []*definitions.ToolDefinition
	Segment4AdmittedDeferred []*definitions.ToolDefinition
	ByName                   map[string]*definitions.ToolDefinition
	WireTools                []map[string]any
	EffectiveDeferredPool    []*definitions.ToolDefinition
	EffectivePoolNames       []string
	ActiveDomainByName       map[string]*definitions.ToolDefinition
	AnnouncedToolPool        AnnouncedToolPool
	ToolFingerprints         map[string]string
	PoolGroupEnabled         map[string]bool
	SessionEntries           []SessionToolEntry
	SkillDisclosure          SkillDisclosureProjection
	HasSubmitOutput          bool
	HasRecallContext         bool
	HasSearchTools           bool
	CanSpawn                 bool
	CanConfigure             bool
	CanManageChildren        bool
	CanComm                  bool
	HasBackgroundTask        bool
	HasAskUser               bool
	HasTaskBoard             bool
	SchedulingLimit          *uint64
}

// EvaluateConversationTools performs the single authoritative 3-layer tool resolution algebra
// (`Memory > Session > Server`), 6-state status classification, 3-tier monotonic-sticky
// collaboration mounting, and 4-segment outbound tool ordering.
func EvaluateConversationTools(input ToolPoolEvalInput) ToolPoolEvalResult {
	surface := input.Surface
	if surface == nil && input.Snapshot != nil {
		surface = SingleEffectiveSurface(input.Snapshot)
	}
	profile := input.Profile
	conv := input.Conversation

	if surface == nil || profile == nil || conv == nil {
		return ToolPoolEvalResult{
			ByName:             map[string]*definitions.ToolDefinition{},
			ActiveDomainByName: map[string]*definitions.ToolDefinition{},
			AnnouncedToolPool:  AnnouncedToolPool{Standalone: []string{}, Groups: map[string]AnnouncedToolGroup{}},
			ToolFingerprints:   map[string]string{},
			PoolGroupEnabled:   map[string]bool{},
		}
	}

	var bindingNarrowSet map[string]struct{}
	if conv.ActiveBinding.Tools != nil {
		bindingNarrowSet = make(map[string]struct{}, len(conv.ActiveBinding.Tools))
		for _, t := range conv.ActiveBinding.Tools {
			bindingNarrowSet[t] = struct{}{}
		}
	}

	isDynamic := conv.ToolPool.Mode == string(definitions.ToolPoolDynamic)
	lockedToolsSet := make(map[string]struct{})
	coreAllowedSet := make(map[string]struct{})
	var allowedGroups []string

	if isDynamic {
		coreSrc := conv.ToolPool.AllowedTools
		if coreSrc == nil {
			coreSrc = profile.Tools
		}
		for _, t := range coreSrc {
			coreAllowedSet[t] = struct{}{}
		}
		if conv.ToolPool.AllowedGroups != nil {
			allowedGroups = conv.ToolPool.AllowedGroups
		} else {
			allowedGroups = profile.EffectiveToolPool().Groups
		}
	} else {
		for _, t := range conv.ToolPool.Tools {
			lockedToolsSet[t] = struct{}{}
		}
	}

	allRegistered := surface.AllRegisteredTools()
	coreTools := surface.CoreTools()
	toolGroups := surface.ToolGroups()

	// Track per-group pool membership & enabled state for tools_changed.
	poolGroupEnabled := make(map[string]bool)
	for _, gid := range slices.Sorted(maps.Keys(toolGroups)) {
		grp := toolGroups[gid]
		groupInPool := false
		if isDynamic {
			groupInPool = MatchAnyGroupPattern(gid, allowedGroups)
		} else {
			for name := range grp.Tools {
				if _, ok := lockedToolsSet[name]; ok {
					groupInPool = true
					break
				}
			}
		}
		if groupInPool {
			grpOn, _, _ := ResolveGroupSwitch(gid, isDynamic, allowedGroups, surface, input.SessionOverrides, input.MemoryOverrides)
			poolGroupEnabled[gid] = grpOn
		}
	}

	// Pass 1: classify every registered tool's pre-admission status & collect effective deferred pool.
	type preEval struct {
		tdef            *definitions.ToolDefinition
		delivery        definitions.ToolDelivery
		preStatus       definitions.ToolStatus
		overrideScope   OverrideScope
		inEffectivePool bool
	}
	preEvals := make(map[string]preEval, len(allRegistered))
	effectiveDeferredNames := make(map[string]struct{})
	effectivePoolSet := make(map[string]struct{})

	for _, name := range slices.Sorted(maps.Keys(allRegistered)) {
		tdef := allRegistered[name]
		group := tdef.EffectiveGroup()
		inPool := false
		if isDynamic {
			if group == definitions.DefaultToolGroup {
				_, inAllowed := coreAllowedSet[name]
				_, inCore := coreTools[name]
				inPool = inAllowed && inCore
			} else {
				_, groupExists := toolGroups[group]
				inPool = MatchAnyGroupPattern(group, allowedGroups) && groupExists
			}
		} else {
			_, inPool = lockedToolsSet[name]
		}
		delivery := EffectiveDelivery(tdef, profile, surface)

		if !inPool {
			preEvals[name] = preEval{
				tdef:          tdef,
				delivery:      delivery,
				preStatus:     definitions.ToolStatusOutsidePool,
				overrideScope: OverrideScopeNone,
			}
			continue
		}

		grpOn, grpDisabledStatus, grpScope := ResolveGroupSwitch(
			group, isDynamic, allowedGroups, surface, input.SessionOverrides, input.MemoryOverrides,
		)
		if !grpOn {
			// Tool-level Enabled NEVER bypasses a closed group; group key decides overrideScope.
			preEvals[name] = preEval{
				tdef:          tdef,
				delivery:      delivery,
				preStatus:     cmp.Or(grpDisabledStatus, definitions.ToolStatusDisabledByServer),
				overrideScope: grpScope,
			}
			continue
		}

		var ovT ToolOverrideState
		tScope := OverrideScopeNone
		if st, ok := input.MemoryOverrides.Tools[name]; ok {
			ovT = st
			tScope = OverrideScopeMemory
		} else if st, ok := input.SessionOverrides.Tools[name]; ok {
			ovT = st
			tScope = OverrideScopeSession
		}

		if ovT == ToolOverrideDisabled {
			preEvals[name] = preEval{
				tdef:          tdef,
				delivery:      delivery,
				preStatus:     definitions.ToolStatusDisabledBySession,
				overrideScope: tScope,
			}
			continue
		}

		// Group key takes precedence over tool key for deciding overrideScope.
		decidingScope := tScope
		if grpScope != OverrideScopeNone {
			decidingScope = grpScope
		}

		if bindingNarrowSet != nil {
			if _, ok := bindingNarrowSet[name]; !ok {
				preEvals[name] = preEval{
					tdef:          tdef,
					delivery:      delivery,
					preStatus:     definitions.ToolStatusNarrowedByBinding,
					overrideScope: decidingScope,
				}
				continue
			}
		}

		effectivePoolSet[name] = struct{}{}
		preStatus := definitions.ToolStatusActive
		if delivery == definitions.ToolDeliveryDeferred {
			effectiveDeferredNames[name] = struct{}{}
			preStatus = definitions.ToolStatusDeferred
		}

		preEvals[name] = preEval{
			tdef:            tdef,
			delivery:        delivery,
			preStatus:       preStatus,
			overrideScope:   decidingScope,
			inEffectivePool: true,
		}
	}

	// Pass 2: resolve admitted deferred order (pure physical (commitSeq, declOrder, changeIdx) order).
	var admittedOrder []string
	if len(input.AdmittedDeferred) > 0 {
		seen := make(map[string]struct{}, len(input.AdmittedDeferred))
		for _, name := range input.AdmittedDeferred {
			if _, isDef := effectiveDeferredNames[name]; !isDef {
				continue
			}
			if _, dup := seen[name]; !dup {
				seen[name] = struct{}{}
				admittedOrder = append(admittedOrder, name)
			}
		}
	} else if len(input.AdmittedSearchCalls) > 0 {
		admittedOrder = DeriveAdmittedDeferredOrder(input.AdmittedSearchCalls, effectiveDeferredNames)
	}
	admittedSet := make(map[string]struct{}, len(admittedOrder))
	for _, name := range admittedOrder {
		admittedSet[name] = struct{}{}
	}

	// Deterministic EffectiveDeferredPool (Profile.Tools order for core, then (group, name) ASCII).
	effectiveDeferredPool := make([]*definitions.ToolDefinition, 0, len(effectiveDeferredNames))
	defSeen := make(map[string]struct{}, len(effectiveDeferredNames))
	for _, name := range profile.Tools {
		if _, ok := effectiveDeferredNames[name]; ok {
			if pe, exists := preEvals[name]; exists {
				if _, dup := defSeen[name]; !dup {
					defSeen[name] = struct{}{}
					effectiveDeferredPool = append(effectiveDeferredPool, pe.tdef)
				}
			}
		}
	}
	var remainingDeferred []*definitions.ToolDefinition
	for _, pe := range preEvals {
		if pe.inEffectivePool && pe.delivery == definitions.ToolDeliveryDeferred {
			if _, dup := defSeen[pe.tdef.Name]; !dup {
				remainingDeferred = append(remainingDeferred, pe.tdef)
			}
		}
	}
	slices.SortFunc(remainingDeferred, func(a, b *definitions.ToolDefinition) int {
		if c := cmp.Compare(a.EffectiveGroup(), b.EffectiveGroup()); c != 0 {
			return c
		}
		return cmp.Compare(a.Name, b.Name)
	})
	effectiveDeferredPool = append(effectiveDeferredPool, remainingDeferred...)

	// Segment 1: active eager static core tools in Profile.Tools declaration order
	// (plus any locked-only core tools not listed in Profile.Tools in ASCII order).
	seg1CoreEager := make([]*definitions.ToolDefinition, 0)
	seg1Seen := make(map[string]struct{})
	for _, name := range profile.Tools {
		pe, ok := preEvals[name]
		if ok && pe.inEffectivePool && pe.tdef.EffectiveGroup() == definitions.DefaultToolGroup && pe.delivery == definitions.ToolDeliveryEager {
			if _, dup := seg1Seen[name]; !dup {
				seg1Seen[name] = struct{}{}
				seg1CoreEager = append(seg1CoreEager, pe.tdef)
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(preEvals)) {
		pe := preEvals[name]
		if pe.inEffectivePool && pe.tdef.EffectiveGroup() == definitions.DefaultToolGroup && pe.delivery == definitions.ToolDeliveryEager {
			if _, dup := seg1Seen[name]; !dup {
				seg1Seen[name] = struct{}{}
				seg1CoreEager = append(seg1CoreEager, pe.tdef)
			}
		}
	}

	// Segment 3: active eager dynamic group tools in ASCII (group, name) order.
	seg3DynamicEager := make([]*definitions.ToolDefinition, 0)
	for _, pe := range preEvals {
		if pe.inEffectivePool && pe.tdef.EffectiveGroup() != definitions.DefaultToolGroup && pe.delivery == definitions.ToolDeliveryEager {
			seg3DynamicEager = append(seg3DynamicEager, pe.tdef)
		}
	}
	slices.SortFunc(seg3DynamicEager, func(a, b *definitions.ToolDefinition) int {
		if c := cmp.Compare(a.EffectiveGroup(), b.EffectiveGroup()); c != 0 {
			return c
		}
		return cmp.Compare(a.Name, b.Name)
	})

	// Segment 4: admitted deferred tools (core + dynamic) strictly in physical (commitSeq, changeIdx) order.
	seg4AdmittedDeferred := make([]*definitions.ToolDefinition, 0, len(admittedOrder))
	for _, name := range admittedOrder {
		if pe, ok := preEvals[name]; ok {
			seg4AdmittedDeferred = append(seg4AdmittedDeferred, pe.tdef)
		}
	}

	activeDomainByName := make(map[string]*definitions.ToolDefinition, len(seg1CoreEager)+len(seg3DynamicEager)+len(seg4AdmittedDeferred))
	toolFingerprints := make(map[string]string, len(seg1CoreEager)+len(seg3DynamicEager)+len(seg4AdmittedDeferred))
	for _, slice := range [][]*definitions.ToolDefinition{seg1CoreEager, seg3DynamicEager, seg4AdmittedDeferred} {
		for _, tdef := range slice {
			activeDomainByName[tdef.Name] = tdef
			fp, _ := tdef.Fingerprint()
			toolFingerprints[tdef.Name] = fp
		}
	}

	// Segment 2: Built-in system tools in exact 17-item CanonicalBuiltinToolOrder.
	hasSubmitOutput := profile.Completion.Mode == definitions.CompletionModeStrict ||
		profile.Completion.Mode == definitions.CompletionModeCollaborative

	hasDelegation := profile.Delegation != nil
	canSpawn := false
	canManageChildren := false
	canConfigure := false
	canComm := false
	if hasDelegation {
		d := profile.Delegation
		depthOK := conv.RemainingDepth > 0 && (conv.MaxDepthCeiling == 0 || conv.Depth < conv.MaxDepthCeiling)
		canSpawn = depthOK && d.MaxOpenChildren > 0 && len(d.AllowedProfiles) > 0
		canManageChildren = canSpawn || input.HasAnyDescendants
		canConfigure = d.AllowConfigure != nil && *d.AllowConfigure && canManageChildren
		canComm = (d.AllowCommunication != nil && *d.AllowCommunication) || canManageChildren
	}

	discoveryAlways := profile.EffectiveToolPool().Discovery == definitions.ToolDiscoveryAlways
	hasSearchTools := discoveryAlways || len(effectiveDeferredPool) > 0

	skillDisc := EvaluateSkillDisclosure(profile, conv.ActiveBinding.LoadedSkills, surface.Skills())

	hasReadArtifact := len(activeDomainByName) > 0 ||
		len(effectiveDeferredPool) > 0 ||
		hasSearchTools ||
		canComm ||
		skillDisc.MountLoadSkill ||
		input.HasCompactionView ||
		input.HasInboxArtifacts ||
		input.HasOwnPersistedArtifacts

	hasBGDomainTool := false
	for _, tdef := range activeDomainByName {
		if tdef.Background != nil {
			hasBGDomainTool = true
			break
		}
	}
	hasBackgroundTask := profile.Background != nil || hasBGDomainTool || input.HasActiveBGTask
	hasAskUser := conv.ActiveBinding.AllowAskUser
	hasTaskBoard := profile.TaskBoard != nil

	builtinMounted := map[string]bool{
		"submit_turn_output":     hasSubmitOutput,
		"read_artifact":          hasReadArtifact,
		"recall_context":         input.HasCompactionView,
		"search_tools":           hasSearchTools,
		"search_skills":          skillDisc.MountSearchSkills,
		"load_skill":             skillDisc.MountLoadSkill,
		"conversation_spawn":     canSpawn,
		"conversation_configure": canConfigure,
		"conversation_cancel":    canManageChildren,
		"conversation_terminate": canManageChildren,
		"conversation_observe":   canComm,
		"conversation_ask":       canComm,
		"conversation_delegate":  canComm,
		"conversation_send":      canComm,
		"background_task":        hasBackgroundTask,
		"ask_user":               hasAskUser,
		"task_board":             hasTaskBoard,
	}

	seg2Builtins := make([]*definitions.ToolDefinition, 0, len(CanonicalBuiltinToolOrder))
	for _, name := range CanonicalBuiltinToolOrder {
		if !builtinMounted[name] {
			continue
		}
		if def, ok := input.BuiltinTools[name]; ok && def != nil {
			seg2Builtins = append(seg2Builtins, def)
		} else {
			seg2Builtins = append(seg2Builtins, defaultSystemBuiltinStub(name))
		}
	}

	// Final 4-segment outbound tools array:
	// [Segment 1: eager core] -> [Segment 2: built-in system] -> [Segment 3: eager dynamic] -> [Segment 4: admitted deferred].
	allDefs := make([]*definitions.ToolDefinition, 0, len(seg1CoreEager)+len(seg2Builtins)+len(seg3DynamicEager)+len(seg4AdmittedDeferred))
	allDefs = append(allDefs, seg1CoreEager...)
	allDefs = append(allDefs, seg2Builtins...)
	allDefs = append(allDefs, seg3DynamicEager...)
	allDefs = append(allDefs, seg4AdmittedDeferred...)

	byName := make(map[string]*definitions.ToolDefinition, len(allDefs))
	wireTools := make([]map[string]any, 0, len(allDefs))
	for _, tdef := range allDefs {
		byName[tdef.Name] = tdef
		paramsCopy, _ := util.DeepCloneJSON(tdef.Parameters).(map[string]any)
		wireTools = append(wireTools, map[string]any{
			"name":        tdef.Name,
			"description": tdef.Description,
			"parameters":  paramsCopy,
		})
	}

	// AnnouncedToolPool over all effective-pool registered tools (active + deferred).
	announcedStandaloneSet := make(map[string]struct{})
	announcedGroupSets := make(map[string]struct {
		kind  string
		tools map[string]struct{}
	})
	for name, pe := range preEvals {
		if !pe.inEffectivePool {
			continue
		}
		grp := pe.tdef.EffectiveGroup()
		if grp == definitions.DefaultToolGroup {
			announcedStandaloneSet[name] = struct{}{}
		} else {
			entry, exists := announcedGroupSets[grp]
			if !exists {
				gkind := pe.tdef.EffectiveKind()
				if gSnap, ok := toolGroups[grp]; ok && gSnap != nil {
					gkind = gSnap.Kind
				}
				entry = struct {
					kind  string
					tools map[string]struct{}
				}{kind: gkind, tools: make(map[string]struct{})}
			}
			entry.tools[name] = struct{}{}
			announcedGroupSets[grp] = entry
		}
	}
	announcedStandalone := slices.Sorted(maps.Keys(announcedStandaloneSet))
	if announcedStandalone == nil {
		announcedStandalone = []string{}
	}
	announcedGroups := make(map[string]AnnouncedToolGroup, len(announcedGroupSets))
	for gid, info := range announcedGroupSets {
		announcedGroups[gid] = AnnouncedToolGroup{
			Kind:  info.kind,
			Tools: slices.Sorted(maps.Keys(info.tools)),
		}
	}
	announcedPool := AnnouncedToolPool{
		Standalone: announcedStandalone,
		Groups:     announcedGroups,
	}

	// SessionToolEntry list: mounted system tools + all registered tools sorted by ASCII name.
	sessionEntries := make([]SessionToolEntry, 0, len(seg2Builtins)+len(preEvals))
	for _, sysT := range seg2Builtins {
		fp, _ := sysT.Fingerprint()
		sessionEntries = append(sessionEntries, SessionToolEntry{
			Name:          sysT.Name,
			Owner:         definitions.ToolOwnerSystem,
			Kind:          "system",
			Group:         "system",
			Delivery:      definitions.ToolDeliveryEager,
			Status:        definitions.ToolStatusActive,
			OverrideScope: OverrideScopeNone,
			Admitted:      false,
			Description:   sysT.Description,
			Fingerprint:   fp,
		})
	}
	for _, name := range slices.Sorted(maps.Keys(preEvals)) {
		pe := preEvals[name]
		_, isInAdmitted := admittedSet[name]
		isAdmitted := pe.delivery == definitions.ToolDeliveryDeferred && isInAdmitted
		finalStatus := pe.preStatus
		if finalStatus == definitions.ToolStatusDeferred && isAdmitted {
			finalStatus = definitions.ToolStatusActive
		}
		fp, _ := pe.tdef.Fingerprint()
		sessionEntries = append(sessionEntries, SessionToolEntry{
			Name:          name,
			Owner:         definitions.ToolOwnerRegistered,
			Kind:          pe.tdef.EffectiveKind(),
			Group:         pe.tdef.EffectiveGroup(),
			Delivery:      pe.delivery,
			Status:        finalStatus,
			OverrideScope: pe.overrideScope,
			Admitted:      isAdmitted,
			Description:   pe.tdef.Description,
			Fingerprint:   fp,
		})
	}

	var schedulingLimit *uint64
	if profile.ToolScheduling != nil {
		// Per openspec/specs/async-execution-engine/spec.md & tool-conversations/spec.md,
		// Profile.toolScheduling.maxConcurrentTools defaults to 1 when omitted.
		lim := uint64(1)
		if profile.ToolScheduling.MaxConcurrentTools != nil && *profile.ToolScheduling.MaxConcurrentTools > 0 {
			lim = *profile.ToolScheduling.MaxConcurrentTools
		}
		schedulingLimit = &lim
	}

	effectivePoolNames := slices.Sorted(maps.Keys(effectivePoolSet))
	if effectivePoolNames == nil {
		effectivePoolNames = []string{}
	}

	return ToolPoolEvalResult{
		Tools:                    allDefs,
		Segment1CoreEager:        seg1CoreEager,
		Segment2Builtins:         seg2Builtins,
		Segment3DynamicEager:     seg3DynamicEager,
		Segment4AdmittedDeferred: seg4AdmittedDeferred,
		ByName:                   byName,
		WireTools:                wireTools,
		EffectiveDeferredPool:    effectiveDeferredPool,
		EffectivePoolNames:       effectivePoolNames,
		ActiveDomainByName:       activeDomainByName,
		AnnouncedToolPool:        announcedPool,
		ToolFingerprints:         toolFingerprints,
		PoolGroupEnabled:         poolGroupEnabled,
		SessionEntries:           sessionEntries,
		SkillDisclosure:          skillDisc,
		HasSubmitOutput:          hasSubmitOutput,
		HasRecallContext:         input.HasCompactionView,
		HasSearchTools:           hasSearchTools,
		CanSpawn:                 canSpawn,
		CanConfigure:             canConfigure,
		CanManageChildren:        canManageChildren,
		CanComm:                  canComm,
		HasBackgroundTask:        hasBackgroundTask,
		HasAskUser:               hasAskUser,
		HasTaskBoard:             hasTaskBoard,
		SchedulingLimit:          schedulingLimit,
	}
}

func defaultSystemBuiltinStub(name string) *definitions.ToolDefinition {
	return &definitions.ToolDefinition{
		Name:        name,
		Description: "Built-in system tool " + name,
		Parameters:  map[string]any{"type": "object"},
		System:      name,
		Kind:        "system",
		Group:       "system",
		Delivery:    definitions.ToolDeliveryEager,
		Replay:      "unsafe",
	}
}

// ConversationToolsSnapshot is the lightweight per-conversation summary diffed to emit `tools_changed`.
type ConversationToolsSnapshot struct {
	PoolGroupEnabled   map[string]bool
	EffectivePoolNames map[string]struct{}
}

// SnapshotFromToolEval extracts a ConversationToolsSnapshot from an evaluated ToolPoolEvalResult.
func SnapshotFromToolEval(eval ToolPoolEvalResult) ConversationToolsSnapshot {
	names := make(map[string]struct{}, len(eval.EffectivePoolNames))
	for _, n := range eval.EffectivePoolNames {
		names[n] = struct{}{}
	}
	return ConversationToolsSnapshot{
		PoolGroupEnabled:   maps.Clone(eval.PoolGroupEnabled),
		EffectivePoolNames: names,
	}
}

// ComputeToolsChangedEvent computes the WatchStream `tools_changed` diff event between before and
// after snapshots, or returns nil when no group or tool visibility changed.
func ComputeToolsChangedEvent(
	conversationID string,
	generation uint64,
	overridesRev uint64,
	before ConversationToolsSnapshot,
	after ConversationToolsSnapshot,
) map[string]any {
	addedGroups := make([]string, 0)
	removedGroups := make([]string, 0)
	disabledGroups := make([]string, 0)
	enabledGroups := make([]string, 0)

	for _, gid := range slices.Sorted(maps.Keys(after.PoolGroupEnabled)) {
		afterOn := after.PoolGroupEnabled[gid]
		beforeOn, existed := before.PoolGroupEnabled[gid]
		if !existed {
			if afterOn {
				addedGroups = append(addedGroups, gid)
			}
		} else if beforeOn && !afterOn {
			disabledGroups = append(disabledGroups, gid)
		} else if !beforeOn && afterOn {
			enabledGroups = append(enabledGroups, gid)
		}
	}
	for _, gid := range slices.Sorted(maps.Keys(before.PoolGroupEnabled)) {
		if before.PoolGroupEnabled[gid] {
			if _, exists := after.PoolGroupEnabled[gid]; !exists {
				removedGroups = append(removedGroups, gid)
			}
		}
	}

	addedTools := make([]string, 0)
	for _, name := range slices.Sorted(maps.Keys(after.EffectivePoolNames)) {
		if _, existed := before.EffectivePoolNames[name]; !existed {
			addedTools = append(addedTools, name)
		}
	}
	removedTools := make([]string, 0)
	for _, name := range slices.Sorted(maps.Keys(before.EffectivePoolNames)) {
		if _, exists := after.EffectivePoolNames[name]; !exists {
			removedTools = append(removedTools, name)
		}
	}

	if len(addedGroups) == 0 && len(removedGroups) == 0 &&
		len(disabledGroups) == 0 && len(enabledGroups) == 0 &&
		len(addedTools) == 0 && len(removedTools) == 0 {
		return nil
	}

	return map[string]any{
		"type":           "tools_changed",
		"conversationId": conversationID,
		"generation":     generation,
		"overridesRev":   overridesRev,
		"addedGroups":    addedGroups,
		"removedGroups":  removedGroups,
		"disabledGroups": disabledGroups,
		"enabledGroups":  enabledGroups,
		"addedTools":     addedTools,
		"removedTools":   removedTools,
	}
}
