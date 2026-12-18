package surface

import (
	"bytes"
	"cmp"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

var nextToolExecToken atomic.Uint64

// CatalogModel is a resolved `<providerId>/<modelId>` catalog binding holding the effective
// transport provider, stripped capability entry, and canonical ModelBindingHash.
type CatalogModel struct {
	Model             string
	ProviderID        string
	ModelID           string
	EffectiveProvider map[string]any
	Entry             map[string]any
	ModelBindingHash  string
}

// Clone returns an independent deep copy of c.
func (c CatalogModel) Clone() CatalogModel {
	eff, _ := util.DeepCloneJSON(c.EffectiveProvider).(map[string]any)
	entry, _ := util.DeepCloneJSON(c.Entry).(map[string]any)
	return CatalogModel{
		Model:             c.Model,
		ProviderID:        c.ProviderID,
		ModelID:           c.ModelID,
		EffectiveProvider: eff,
		Entry:             entry,
		ModelBindingHash:  c.ModelBindingHash,
	}
}

// NormalizedToolGroup holds a validated dynamic tool group (`GroupID != "default"`).
type NormalizedToolGroup struct {
	GroupID  string
	Kind     string
	Delivery definitions.ToolDelivery
	Enabled  bool
	Tools    map[string]*definitions.ToolDefinition
}

// UpdateSurfacePatch is the atomic hot-update patch accepted by AgentServer.UpdateSurface.
type UpdateSurfacePatch struct {
	Providers             []map[string]any
	HasProviders          bool
	Profiles              []*definitions.ProfileDefinition
	HasProfiles           bool
	DefaultProfileID      definitions.Override[string]
	RegisteredTools       []*definitions.ToolDefinition
	HasRegisteredTools    bool
	ToolGroups            map[string]*definitions.ToolGroupUpdate // nil value removes group
	HasToolGroups         bool
	Skills                []definitions.SkillDefinition
	HasSkills             bool
	WorkspaceInstructions definitions.Override[string]
}

// UpdateSurfaceResult is returned by AgentServer.UpdateSurface.
type UpdateSurfaceResult struct {
	Generation      uint64
	Changed         bool
	Retired         <-chan struct{}
	BindingFailures map[string]string
}

// RetiredToolTarget uniquely identifies a retired `(toolName, execToken)` handler pair for
// in-flight tool call draining.
type RetiredToolTarget struct {
	Name      string
	ExecToken uint64
}

type toolCallableIdentity struct {
	execToken            uint64
	sourcePtr            uintptr
	selfPtr              uintptr
	executePC            uintptr
	parsePC              uintptr
	toModelPC            uintptr
	toModelParts         uintptr
	dynApprovalPC        uintptr
	approvalPol          definitions.ApprovalPolicy
	forcedCallbackUpdate bool
}

type profileCallableIdentity struct {
	sourcePtr            uintptr
	selfPtr              uintptr
	validatePC           uintptr
	onBeforeSettle       uintptr
	settlePresets        map[string]uintptr
	dynApprovalPC        uintptr
	approvalPol          definitions.ApprovalPolicy
	forcedCallbackUpdate bool
}

// HostSurfaceSnapshot is the immutable, validated, versioned snapshot of an AgentServer's host surface.
type HostSurfaceSnapshot struct {
	Generation               uint64
	DefaultProfileID         string
	ExplicitDefaultProfileID *string
	FirstProfileID           string
	Providers                []map[string]any
	ProviderMap              map[string]map[string]any
	ModelCatalog             map[string]CatalogModel
	Profiles                 []*definitions.ProfileDefinition
	ProfileMap               map[string]*definitions.ProfileDefinition
	StartupMCPTools          map[string]*definitions.ToolDefinition
	StaticRegisteredTools    map[string]*definitions.ToolDefinition
	CoreTools                map[string]*definitions.ToolDefinition
	RegisteredTools          map[string]*definitions.ToolDefinition
	ToolGroups               map[string]*NormalizedToolGroup
	Skills                   []*NormalizedSkill
	SkillMap                 map[string]*NormalizedSkill
	WorkspaceInstructions    *string
	InstructionPresets       map[string]map[string]string
	SettlePresets            map[string]map[string]definitions.SettlePolicyFn
	DefaultModelDefaults     *ModelDefaultsSnapshot
	CanonicalDescriptor      []byte

	toolCallables    map[string]toolCallableIdentity
	profileCallables map[string]profileCallableIdentity
}

// ToolExecToken returns the opaque monotonic handler token for a registered tool name,
// or 0 if not registered.
func (s *HostSurfaceSnapshot) ToolExecToken(name string) uint64 {
	if s == nil {
		return 0
	}
	return s.toolCallables[name].execToken
}

// ModelDefaults returns a mutation-isolated deep clone of the O(1) generation-cached ModelDefaultsSnapshot.
func (s *HostSurfaceSnapshot) ModelDefaults() *ModelDefaultsSnapshot {
	if s == nil {
		return nil
	}
	return s.DefaultModelDefaults.Clone()
}

// CloneProfilesSorted returns deep-cloned ProfileDefinitions sorted ascending by ASCII profile ID.
func (s *HostSurfaceSnapshot) CloneProfilesSorted() []*definitions.ProfileDefinition {
	if s == nil {
		return nil
	}
	out := make([]*definitions.ProfileDefinition, 0, len(s.Profiles))
	for _, p := range s.Profiles {
		out = append(out, CloneProfile(p))
	}
	return out
}

// CloneProviders returns deep-cloned provider declarations sorted ascending by ASCII provider ID.
func (s *HostSurfaceSnapshot) CloneProviders() []map[string]any {
	if s == nil {
		return nil
	}
	out := make([]map[string]any, 0, len(s.Providers))
	for _, p := range s.Providers {
		cloned, _ := util.DeepCloneJSON(p).(map[string]any)
		out = append(out, cloned)
	}
	return out
}

// CloneTools returns deep-cloned registered ToolDefinitions sorted by ASCII (group, name).
func (s *HostSurfaceSnapshot) CloneTools() []*definitions.ToolDefinition {
	if s == nil {
		return nil
	}
	out := make([]*definitions.ToolDefinition, 0, len(s.RegisteredTools))
	for _, t := range s.RegisteredTools {
		out = append(out, CloneTool(t))
	}
	slices.SortFunc(out, func(a, b *definitions.ToolDefinition) int {
		if c := cmp.Compare(a.EffectiveGroup(), b.EffectiveGroup()); c != 0 {
			return c
		}
		return cmp.Compare(a.Name, b.Name)
	})
	return out
}

// CloneSkills returns host-path-free SkillDefinition copies sorted ascending by ASCII skill ID.
func (s *HostSurfaceSnapshot) CloneSkills() []definitions.SkillDefinition {
	if s == nil {
		return nil
	}
	out := make([]definitions.SkillDefinition, 0, len(s.Skills))
	for _, ns := range s.Skills {
		out = append(out, ns.ToDefinition())
	}
	return out
}

// ServerListSkills returns read-only SkillSummary entries sorted by ASCII ID, optionally filtered by prefix.
func (s *HostSurfaceSnapshot) ServerListSkills(prefix string) ([]definitions.SkillSummary, error) {
	if err := ValidateSkillListPrefix(prefix); err != nil {
		return nil, err
	}
	if s == nil {
		return []definitions.SkillSummary{}, nil
	}
	out := make([]definitions.SkillSummary, 0, len(s.Skills))
	for _, ns := range s.Skills {
		if prefix != "" && !strings.HasPrefix(ns.ID, prefix) {
			continue
		}
		out = append(out, ns.ToSummary())
	}
	return out, nil
}

// WithGeneration returns a shallow structural copy with an updated generation (and synced
// DefaultModelDefaults generation) without rebuilding maps.
func (s *HostSurfaceSnapshot) WithGeneration(gen uint64) *HostSurfaceSnapshot {
	if s == nil {
		return nil
	}
	cp := *s
	cp.Generation = gen
	if s.DefaultModelDefaults != nil {
		md := s.DefaultModelDefaults.Clone()
		md.Generation = gen
		cp.DefaultModelDefaults = md
	}
	return &cp
}

// EffectiveSurface combines a turn-pinned core snapshot with live dynamic toolGroups.
type EffectiveSurface struct {
	Core    *HostSurfaceSnapshot
	Dynamic *HostSurfaceSnapshot
}

// SingleEffectiveSurface wraps a single snapshot as both core and dynamic surface.
func SingleEffectiveSurface(snap *HostSurfaceSnapshot) *EffectiveSurface {
	return &EffectiveSurface{Core: snap, Dynamic: snap}
}

// PinnedEffectiveSurface pairs a turn-pinned core snapshot with a live dynamic snapshot.
func PinnedEffectiveSurface(core, dynamic *HostSurfaceSnapshot) *EffectiveSurface {
	if dynamic == nil {
		dynamic = core
	}
	return &EffectiveSurface{Core: core, Dynamic: dynamic}
}

// Profiles returns the core snapshot's ProfileMap.
func (e *EffectiveSurface) Profiles() map[string]*definitions.ProfileDefinition {
	if e == nil || e.Core == nil {
		return nil
	}
	return e.Core.ProfileMap
}

// Providers returns the core snapshot's ProviderMap.
func (e *EffectiveSurface) Providers() map[string]map[string]any {
	if e == nil || e.Core == nil {
		return nil
	}
	return e.Core.ProviderMap
}

// CoreTools returns the turn-pinned core tools map (`group == "default"`).
func (e *EffectiveSurface) CoreTools() map[string]*definitions.ToolDefinition {
	if e == nil || e.Core == nil {
		return nil
	}
	return e.Core.CoreTools
}

// ToolGroups returns the live dynamic toolGroups map.
func (e *EffectiveSurface) ToolGroups() map[string]*NormalizedToolGroup {
	if e == nil || e.Dynamic == nil {
		return nil
	}
	return e.Dynamic.ToolGroups
}

// Skills returns the pinned core snapshot's SkillMap.
func (e *EffectiveSurface) Skills() map[string]*NormalizedSkill {
	if e == nil || e.Core == nil {
		return nil
	}
	return e.Core.SkillMap
}

// WorkspaceInstructions returns the pinned core snapshot's optional workspace instructions.
func (e *EffectiveSurface) WorkspaceInstructions() *string {
	if e == nil || e.Core == nil {
		return nil
	}
	return e.Core.WorkspaceInstructions
}

// AllRegisteredTools returns the merged visible registered tool map (pinned core + non-colliding
// live dynamic group tools).
func (e *EffectiveSurface) AllRegisteredTools() map[string]*definitions.ToolDefinition {
	if e == nil || e.Core == nil {
		return nil
	}
	out := make(map[string]*definitions.ToolDefinition, len(e.Core.CoreTools))
	maps.Copy(out, e.Core.CoreTools)
	if e.Dynamic != nil {
		for _, gid := range slices.Sorted(maps.Keys(e.Dynamic.ToolGroups)) {
			grp := e.Dynamic.ToolGroups[gid]
			for name, tdef := range grp.Tools {
				if _, exists := out[name]; !exists {
					out[name] = tdef
				}
			}
		}
	}
	return out
}

// BuildSurfaceOptions configures BuildSurfaceSnapshot.
type BuildSurfaceOptions struct {
	Generation            uint64
	Providers             []map[string]any
	Profiles              []*definitions.ProfileDefinition
	DefaultProfileID      string
	StartupMCPTools       []*definitions.ToolDefinition
	RegisteredTools       []*definitions.ToolDefinition
	ToolGroups            map[string]definitions.ToolGroupUpdate
	Skills                []definitions.SkillDefinition
	WorkspaceInstructions *string
	// Prev is optional; when supplied, unchanged tools preserve their prior execToken across generations.
	Prev *HostSurfaceSnapshot

	// ExplicitlySuppliedStaticTools, when true, marks RegisteredTools as explicitly supplied in
	// an UpdateSurface patch (rather than carried over unchanged from Prev). Tools carrying any
	// non-nil callback function are treated as callable updates even if the caller reused the
	// same *ToolDefinition struct pointer and swapped a bound-method callback with the same PC.
	ExplicitlySuppliedStaticTools bool

	// ExplicitlySuppliedToolGroups lists dynamic group IDs explicitly supplied in an UpdateSurface
	// patch (rather than carried over unchanged from Prev).
	ExplicitlySuppliedToolGroups map[string]struct{}

	// ExplicitlySuppliedProfiles, when true, marks Profiles as explicitly supplied in an
	// UpdateSurface patch (rather than carried over unchanged from Prev).
	ExplicitlySuppliedProfiles bool
}

// BuildSurfaceSnapshot strictly validates providers, core & dynamic tools, skills, profiles, and
// cross-references, deep-cloning all caller inputs and precomputing O(1) ModelDefaultsSnapshot
// and canonical descriptors.
func BuildSurfaceSnapshot(opts BuildSurfaceOptions) (*HostSurfaceSnapshot, error) {
	generation := opts.Generation
	if generation < 1 {
		generation = 1
	}
	if len(opts.Profiles) == 0 {
		return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"reason": "profiles-required"})
	}
	if len(opts.Providers) == 0 {
		return nil, errors.NewService("invalid-provider", 400, "", map[string]any{"reason": "providers-required"})
	}

	// 1. Validate providers & build ModelCatalog with precomputed ModelBindingHash.
	providerMap := make(map[string]map[string]any, len(opts.Providers))
	modelCatalog := make(map[string]CatalogModel)
	for _, rawProv := range opts.Providers {
		validated, err := definitions.ValidateProvider(rawProv)
		if err != nil {
			return nil, err
		}
		pid, _ := validated["id"].(string)
		if _, dup := providerMap[pid]; dup {
			return nil, errors.NewService("invalid-provider", 400, "", map[string]any{"duplicate": pid})
		}
		providerMap[pid] = validated

		for _, entry := range extractProviderModels(validated["models"]) {
			mid, _ := entry["id"].(string)
			fullKey := pid + "/" + mid
			effProv := definitions.ResolveEffectiveProvider(validated, entry)
			stripped := definitions.StripModelTransportOverrides(entry)
			bhash, err := definitions.ModelBindingHash(fullKey, validated, entry)
			if err != nil {
				return nil, err
			}
			modelCatalog[fullKey] = CatalogModel{
				Model:             fullKey,
				ProviderID:        pid,
				ModelID:           mid,
				EffectiveProvider: effProv,
				Entry:             stripped,
				ModelBindingHash:  bhash,
			}
		}
	}
	sortedProvIDs := slices.Sorted(maps.Keys(providerMap))
	providersSorted := make([]map[string]any, 0, len(sortedProvIDs))
	for _, pid := range sortedProvIDs {
		providersSorted = append(providersSorted, providerMap[pid])
	}

	// 2. Validate & index core tools (StartupMCPTools ∪ RegisteredTools), strictly group == "default".
	allTools := make(map[string]*definitions.ToolDefinition)
	toolGroupOwner := make(map[string]string)
	coreTools := make(map[string]*definitions.ToolDefinition)
	normStartupMCP := make(map[string]*definitions.ToolDefinition)
	normStaticReg := make(map[string]*definitions.ToolDefinition)
	toolCallables := make(map[string]toolCallableIdentity)

	registerCore := func(raw *definitions.ToolDefinition, defaultKind string, target map[string]*definitions.ToolDefinition, explicitlySupplied bool) error {
		if err := validateDomainToolBasics(raw); err != nil {
			return err
		}
		if raw.Group != "" && raw.Group != definitions.DefaultToolGroup {
			return errors.NewService("invalid-tool", 400, "", map[string]any{
				"tool":   raw.Name,
				"group":  raw.Group,
				"reason": "core-tool-must-belong-to-default-group",
			})
		}
		if existingGroup, dup := toolGroupOwner[raw.Name]; dup {
			return errors.NewService("tool-name-conflict", 409, "", map[string]any{
				"tool":          raw.Name,
				"existingGroup": existingGroup,
				"incomingGroup": definitions.DefaultToolGroup,
			})
		}
		if !explicitlySupplied && opts.Prev != nil {
			if prevDef, ok := opts.Prev.RegisteredTools[raw.Name]; ok && prevDef == raw {
				if prevID, hasID := opts.Prev.toolCallables[raw.Name]; hasID {
					toolGroupOwner[prevDef.Name] = definitions.DefaultToolGroup
					target[prevDef.Name] = prevDef
					coreTools[prevDef.Name] = prevDef
					allTools[prevDef.Name] = prevDef
					preserved := prevID
					preserved.forcedCallbackUpdate = false
					toolCallables[prevDef.Name] = preserved
					return nil
				}
			}
		}
		cloned := CloneTool(raw)
		cloned.Group = definitions.DefaultToolGroup
		if cloned.Kind == "" {
			cloned.Kind = defaultKind
		}
		toolGroupOwner[cloned.Name] = definitions.DefaultToolGroup
		target[cloned.Name] = cloned
		coreTools[cloned.Name] = cloned
		allTools[cloned.Name] = cloned
		toolCallables[cloned.Name] = buildToolCallableIdentity(raw, cloned, opts.Prev, explicitlySupplied)
		return nil
	}

	for _, t := range opts.StartupMCPTools {
		if err := registerCore(t, "mcp", normStartupMCP, false); err != nil {
			return nil, err
		}
	}
	for _, t := range opts.RegisteredTools {
		if err := registerCore(t, definitions.DefaultToolKind, normStaticReg, opts.ExplicitlySuppliedStaticTools); err != nil {
			return nil, err
		}
	}

	// 3. Validate & normalize dynamic ToolGroups (`groupId != "default"`).
	normGroups := make(map[string]*NormalizedToolGroup, len(opts.ToolGroups))
	for _, groupID := range slices.Sorted(maps.Keys(opts.ToolGroups)) {
		upd := opts.ToolGroups[groupID]
		if groupID == definitions.DefaultToolGroup || !util.IsValidToolGroup(groupID) {
			return nil, errors.NewService("invalid-tool", 400, "", map[string]any{
				"field":  "toolGroups",
				"group":  groupID,
				"reason": "invalid-group-id",
			})
		}
		if upd.Kind != "" && !util.IsValidToolKind(upd.Kind) {
			return nil, errors.NewService("invalid-tool", 400, "", map[string]any{
				"field": "toolGroups.kind",
				"group": groupID,
				"kind":  upd.Kind,
			})
		}
		if upd.Delivery != "" && !upd.Delivery.IsValid() {
			return nil, errors.NewService("invalid-tool", 400, "", map[string]any{
				"field":    "toolGroups.delivery",
				"group":    groupID,
				"delivery": string(upd.Delivery),
			})
		}

		// Resolve group kind (design.md §2.2).
		resolvedKind := upd.Kind
		if resolvedKind != "" {
			for _, t := range upd.Tools {
				if err := validateDomainToolBasics(t); err != nil {
					return nil, err
				}
				if t.Kind != "" && t.Kind != resolvedKind {
					return nil, errors.NewService("invalid-tool", 400, "", map[string]any{
						"group":  groupID,
						"tool":   t.Name,
						"reason": "mismatched-group-kind",
					})
				}
			}
		} else {
			inferred := ""
			for _, t := range upd.Tools {
				if err := validateDomainToolBasics(t); err != nil {
					return nil, err
				}
				if t.Kind != "" {
					if inferred == "" {
						inferred = t.Kind
					} else if inferred != t.Kind {
						return nil, errors.NewService("invalid-tool", 400, "", map[string]any{
							"group":  groupID,
							"tool":   t.Name,
							"reason": "mixed-group-kinds",
						})
					}
				}
			}
			resolvedKind = cmp.Or(inferred, definitions.DefaultToolKind)
		}

		_, groupExplicit := opts.ExplicitlySuppliedToolGroups[groupID]
		grpTools := make(map[string]*definitions.ToolDefinition, len(upd.Tools))
		for _, t := range upd.Tools {
			if t.Group != "" && t.Group != groupID {
				return nil, errors.NewService("invalid-tool", 400, "", map[string]any{
					"tool":          t.Name,
					"group":         t.Group,
					"expectedGroup": groupID,
					"reason":        "mismatched-tool-group",
				})
			}
			if existingGroup, dup := toolGroupOwner[t.Name]; dup {
				return nil, errors.NewService("tool-name-conflict", 409, "", map[string]any{
					"tool":          t.Name,
					"existingGroup": existingGroup,
					"incomingGroup": groupID,
				})
			}
			if !groupExplicit && opts.Prev != nil {
				if prevGrp := opts.Prev.ToolGroups[groupID]; prevGrp != nil {
					if prevDef, ok := prevGrp.Tools[t.Name]; ok && prevDef == t {
						if prevID, hasID := opts.Prev.toolCallables[t.Name]; hasID {
							toolGroupOwner[prevDef.Name] = groupID
							grpTools[prevDef.Name] = prevDef
							allTools[prevDef.Name] = prevDef
							preserved := prevID
							preserved.forcedCallbackUpdate = false
							toolCallables[prevDef.Name] = preserved
							continue
						}
					}
				}
			}
			cloned := CloneTool(t)
			cloned.Group = groupID
			cloned.Kind = resolvedKind
			toolGroupOwner[cloned.Name] = groupID
			grpTools[cloned.Name] = cloned
			allTools[cloned.Name] = cloned
			toolCallables[cloned.Name] = buildToolCallableIdentity(t, cloned, opts.Prev, groupExplicit)
		}

		enabled := true
		if upd.Enabled != nil {
			enabled = *upd.Enabled
		}
		normGroups[groupID] = &NormalizedToolGroup{
			GroupID:  groupID,
			Kind:     resolvedKind,
			Delivery: upd.Delivery,
			Enabled:  enabled,
			Tools:    grpTools,
		}
	}

	// 4. Validate & normalize server-level registered skills (unique SKILL_ID, host-path-free).
	skillMap := make(map[string]*NormalizedSkill, len(opts.Skills))
	for _, rawSkill := range opts.Skills {
		ns, err := NormalizeSkillDefinition(rawSkill)
		if err != nil {
			return nil, err
		}
		if _, dup := skillMap[ns.ID]; dup {
			return nil, errors.NewService("invalid-skill", 400, "", map[string]any{"duplicate": ns.ID})
		}
		skillMap[ns.ID] = ns
	}
	sortedSkillIDs := slices.Sorted(maps.Keys(skillMap))
	skillsSorted := make([]*NormalizedSkill, 0, len(sortedSkillIDs))
	for _, id := range sortedSkillIDs {
		skillsSorted = append(skillsSorted, skillMap[id])
	}

	// 5. Index, double-gate validate, deep-clone, and cross-validate profiles.
	firstProfileID := ""
	profileMap := make(map[string]*definitions.ProfileDefinition, len(opts.Profiles))
	profileCallables := make(map[string]profileCallableIdentity, len(opts.Profiles))
	for i, rawProf := range opts.Profiles {
		if rawProf == nil || !util.IsValidProfileID(rawProf.ID) {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "id"})
		}
		if i == 0 {
			firstProfileID = rawProf.ID
		}
		if _, dup := profileMap[rawProf.ID]; dup {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"duplicate": rawProf.ID})
		}
		if err := doubleGateValidateProfile(rawProf); err != nil {
			return nil, err
		}
		if !opts.ExplicitlySuppliedProfiles && opts.Prev != nil {
			if prevProf, ok := opts.Prev.ProfileMap[rawProf.ID]; ok && prevProf == rawProf {
				if prevID, hasID := opts.Prev.profileCallables[rawProf.ID]; hasID {
					profileMap[prevProf.ID] = prevProf
					preserved := prevID
					preserved.forcedCallbackUpdate = false
					profileCallables[prevProf.ID] = preserved
					continue
				}
			}
		}
		cloned := CloneProfile(rawProf)
		profileMap[cloned.ID] = cloned
		profileCallables[cloned.ID] = buildProfileCallableIdentity(rawProf, cloned, opts.ExplicitlySuppliedProfiles)
	}

	var explicitDefault *string
	resolvedDefaultProfileID := firstProfileID
	if opts.DefaultProfileID != "" {
		if _, ok := profileMap[opts.DefaultProfileID]; !ok {
			return nil, errors.NewService("profile-not-found", 404, "", map[string]any{
				"field":     "defaultProfileId",
				"profileId": opts.DefaultProfileID,
			})
		}
		v := opts.DefaultProfileID
		explicitDefault = &v
		resolvedDefaultProfileID = v
	}

	sortedProfileIDs := slices.Sorted(maps.Keys(profileMap))
	profilesSorted := make([]*definitions.ProfileDefinition, 0, len(sortedProfileIDs))
	instructionPresets := make(map[string]map[string]string)
	settlePresets := make(map[string]map[string]definitions.SettlePolicyFn)

	for _, pid := range sortedProfileIDs {
		prof := profileMap[pid]
		profilesSorted = append(profilesSorted, prof)
		if len(prof.InstructionPresets) > 0 {
			instructionPresets[pid] = maps.Clone(prof.InstructionPresets)
		}
		if len(prof.Completion.SettlePresets) > 0 {
			settlePresets[pid] = maps.Clone(prof.Completion.SettlePresets)
		}

		// Cross-validate models against catalog.
		_, defEntry, err := definitions.LookupCatalogModel(providerMap, prof.Models.Default)
		if err != nil {
			return nil, err
		}
		defMaxOut := entryMaxOutputTokens(defEntry)
		if prof.Models.MaxOutputTokens != nil && *prof.Models.MaxOutputTokens > defMaxOut {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{
				"profile":         prof.ID,
				"field":           "models.maxOutputTokens",
				"maxOutputTokens": *prof.Models.MaxOutputTokens,
				"limit":           defMaxOut,
			})
		}
		if prof.Models.Allowed != nil {
			if len(prof.Models.Allowed) == 0 || !slices.Contains(prof.Models.Allowed, prof.Models.Default) {
				return nil, errors.NewService("invalid-profile", 400, "", map[string]any{
					"profile": prof.ID,
					"field":   "models.allowed",
				})
			}
			for _, mkey := range prof.Models.Allowed {
				if _, _, err := definitions.LookupCatalogModel(providerMap, mkey); err != nil {
					return nil, err
				}
			}
		}
		if prof.Models.DefaultEffort != "" {
			supported := EntryReasoningEfforts(defEntry)
			if !slices.Contains(supported, prof.Models.DefaultEffort) {
				return nil, errors.NewService("effort-not-allowed", 400, "", map[string]any{
					"effort":           prof.Models.DefaultEffort,
					"model":            prof.Models.Default,
					"supportedEfforts": supported,
				})
			}
		}

		// Cross-validate compaction model/maxOutputTokens/effort.
		if prof.Context != nil && prof.Context.Compaction != nil {
			comp := prof.Context.Compaction
			compModelKey := cmp.Or(comp.Model, prof.Models.Default)
			_, compEntry, err := definitions.LookupCatalogModel(providerMap, compModelKey)
			if err != nil {
				return nil, err
			}
			compLimit := entryMaxOutputTokens(compEntry)
			if comp.MaxOutputTokens != nil && *comp.MaxOutputTokens > compLimit {
				return nil, errors.NewService("invalid-profile", 400, "", map[string]any{
					"profile":         prof.ID,
					"field":           "context.compaction.maxOutputTokens",
					"maxOutputTokens": *comp.MaxOutputTokens,
					"limit":           compLimit,
				})
			}
			if comp.Effort != "" {
				supported := EntryReasoningEfforts(compEntry)
				if !slices.Contains(supported, comp.Effort) {
					return nil, errors.NewService("invalid-profile", 400, "", map[string]any{
						"profile":          prof.ID,
						"field":            "context.compaction.effort",
						"effort":           comp.Effort,
						"model":            compModelKey,
						"supportedEfforts": supported,
					})
				}
			}
		}

		// Core-only tool references: tools, deferredTools, toolScheduling.serialTools.
		for _, tname := range prof.Tools {
			if _, ok := coreTools[tname]; !ok {
				return nil, errors.NewService("tool-not-registered", 400, "", map[string]any{
					"profile": prof.ID,
					"tool":    tname,
				})
			}
		}
		for _, tname := range prof.DeferredTools {
			if _, ok := coreTools[tname]; !ok {
				return nil, errors.NewService("tool-not-registered", 400, "", map[string]any{
					"profile": prof.ID,
					"field":   "deferredTools",
					"tool":    tname,
				})
			}
		}
		if prof.ToolScheduling != nil {
			for _, tname := range prof.ToolScheduling.SerialTools {
				if _, ok := coreTools[tname]; !ok {
					return nil, errors.NewService("tool-not-registered", 400, "", map[string]any{
						"profile": prof.ID,
						"field":   "toolScheduling.serialTools",
						"tool":    tname,
					})
				}
			}
		}

		// Delegation allowedProfiles referential check.
		if prof.Delegation != nil {
			for _, targetPID := range prof.Delegation.AllowedProfiles {
				if _, ok := profileMap[targetPID]; !ok {
					return nil, errors.NewService("unknown-profile", 400, "", map[string]any{
						"profile": prof.ID,
						"target":  targetPID,
					})
				}
			}
		}
	}

	wsInstr := cloneStringPtr(opts.WorkspaceInstructions)
	cachedModelDefaults := BuildModelDefaultsSnapshot(
		generation,
		providerMap,
		profileMap,
		opts.DefaultProfileID,
		firstProfileID,
	)

	snap := &HostSurfaceSnapshot{
		Generation:               generation,
		DefaultProfileID:         resolvedDefaultProfileID,
		ExplicitDefaultProfileID: explicitDefault,
		FirstProfileID:           firstProfileID,
		Providers:                providersSorted,
		ProviderMap:              providerMap,
		ModelCatalog:             modelCatalog,
		Profiles:                 profilesSorted,
		ProfileMap:               profileMap,
		StartupMCPTools:          normStartupMCP,
		StaticRegisteredTools:    normStaticReg,
		CoreTools:                coreTools,
		RegisteredTools:          allTools,
		ToolGroups:               normGroups,
		Skills:                   skillsSorted,
		SkillMap:                 skillMap,
		WorkspaceInstructions:    wsInstr,
		InstructionPresets:       instructionPresets,
		SettlePresets:            settlePresets,
		DefaultModelDefaults:     cachedModelDefaults,
		toolCallables:            toolCallables,
		profileCallables:         profileCallables,
	}

	canonBytes, err := util.CanonicalJSONBytes(CanonicalSurfaceDescriptor(snap))
	if err != nil {
		return nil, err
	}
	snap.CanonicalDescriptor = canonBytes
	return snap, nil
}

func validateDomainToolBasics(t *definitions.ToolDefinition) error {
	if t == nil {
		return errors.NewService("invalid-tool", 400, "", nil)
	}
	if !util.IsValidToolName(t.Name) {
		return errors.NewService("invalid-tool", 400, "", map[string]any{"field": "name"})
	}
	if definitions.IsReservedToolName(t.Name) {
		return errors.NewService("reserved-tool-name", 400, "", map[string]any{"tool": t.Name})
	}
	if t.Description == "" {
		return errors.NewService("invalid-tool", 400, "", map[string]any{"tool": t.Name, "field": "description"})
	}
	if t.Parameters == nil || t.Parameters["type"] != "object" {
		return errors.NewService("invalid-tool", 400, "", map[string]any{"tool": t.Name, "field": "parameters"})
	}
	if t.Execute == nil {
		return errors.NewService("invalid-tool", 400, "", map[string]any{"tool": t.Name, "field": "execute"})
	}
	if t.System != "" {
		return errors.NewService("invalid-tool", 400, "", map[string]any{"tool": t.Name, "field": "system"})
	}
	if t.Kind != "" && !util.IsValidToolKind(t.Kind) {
		return errors.NewService("invalid-tool", 400, "", map[string]any{"tool": t.Name, "field": "kind"})
	}
	if t.Group != "" && !util.IsValidToolGroup(t.Group) {
		return errors.NewService("invalid-tool", 400, "", map[string]any{"tool": t.Name, "field": "group"})
	}
	if t.Delivery != "" && !t.Delivery.IsValid() {
		return errors.NewService("invalid-tool", 400, "", map[string]any{"tool": t.Name, "field": "delivery"})
	}
	if t.Replay != "" && t.Replay != "safe" && t.Replay != "unsafe" {
		return errors.NewService("invalid-tool", 400, "", map[string]any{"tool": t.Name, "field": "replay"})
	}
	switch t.ApprovalPolicy {
	case "", definitions.ApprovalPolicyNever, definitions.ApprovalPolicyAlways:
		if t.DynamicApproval != nil {
			return errors.NewService("invalid-tool", 400, "", map[string]any{"tool": t.Name, "field": "approvalPolicy"})
		}
	case definitions.ApprovalPolicyDynamic:
		if t.DynamicApproval == nil {
			return errors.NewService("invalid-tool", 400, "", map[string]any{"tool": t.Name, "field": "approvalPolicy"})
		}
	default:
		return errors.NewService("invalid-tool", 400, "", map[string]any{"tool": t.Name, "field": "approvalPolicy"})
	}
	return nil
}

// doubleGateValidateProfile re-validates mutable profile sub-configs (ModelRetry, ContextOptions,
// DelegationOptions, ToolPool, Knowledge, Completion, Presets) in case callers built or mutated
// ProfileDefinition structs directly outside DefineProfile.
func doubleGateValidateProfile(p *definitions.ProfileDefinition) error {
	if err := definitions.ValidateModelRetry(p.Limits.ModelRetry, p.ID); err != nil {
		return err
	}
	if err := definitions.ValidateContextOptions(p.Context, p.ID); err != nil {
		return err
	}
	if p.Models.DefaultEffort != "" && !definitions.IsReasoningEffort(p.Models.DefaultEffort) {
		return errors.NewService("invalid-profile", 400, "", map[string]any{
			"profile": p.ID,
			"field":   "models.defaultEffort",
		})
	}
	if p.Models.MaxOutputTokens != nil && (*p.Models.MaxOutputTokens < 1 || *p.Models.MaxOutputTokens > util.MaxSafeInt) {
		return errors.NewService("invalid-profile", 400, "", map[string]any{
			"profile": p.ID,
			"field":   "models.maxOutputTokens",
		})
	}
	for k, v := range p.InstructionPresets {
		if strings.TrimSpace(k) == "" || v == "" {
			return errors.NewService("invalid-profile", 400, "", map[string]any{
				"profile": p.ID,
				"field":   "instructionPresets",
			})
		}
	}
	compMode := cmp.Or(p.Completion.Mode, definitions.CompletionModeOpen)
	switch compMode {
	case definitions.CompletionModeOpen:
	case definitions.CompletionModeStrict, definitions.CompletionModeCollaborative:
		if p.Completion.OutputSchema == nil || p.Completion.OutputSchema["type"] != "object" {
			return errors.NewService("invalid-profile", 400, "", map[string]any{
				"profile": p.ID,
				"field":   "completion.outputSchema",
			})
		}
	default:
		return errors.NewService("invalid-profile", 400, "", map[string]any{
			"profile": p.ID,
			"field":   "completion.mode",
		})
	}
	for k, fn := range p.Completion.SettlePresets {
		if strings.TrimSpace(k) == "" || fn == nil {
			return errors.NewService("invalid-profile", 400, "", map[string]any{
				"profile": p.ID,
				"field":   "completion.settlePresets",
				"preset":  k,
			})
		}
	}
	if p.Completion.MaxSettleBounces != nil && (*p.Completion.MaxSettleBounces < 1 || *p.Completion.MaxSettleBounces > 64) {
		return errors.NewService("invalid-profile", 400, "", map[string]any{
			"profile": p.ID,
			"field":   "completion.maxSettleBounces",
		})
	}
	if p.Retention != "" && !p.Retention.IsValid() {
		return errors.NewService("invalid-profile", 400, "", map[string]any{
			"profile": p.ID,
			"field":   "retention",
		})
	}
	if p.ToolPool != nil {
		if p.ToolPool.Mode != "" && !p.ToolPool.Mode.IsValid() {
			return errors.NewService("invalid-profile", 400, "", map[string]any{
				"profile": p.ID,
				"field":   "toolPool.mode",
			})
		}
		if p.ToolPool.DynamicDelivery != "" && !p.ToolPool.DynamicDelivery.IsValid() {
			return errors.NewService("invalid-profile", 400, "", map[string]any{
				"profile": p.ID,
				"field":   "toolPool.dynamicDelivery",
			})
		}
		if p.ToolPool.Discovery != "" && !p.ToolPool.Discovery.IsValid() {
			return errors.NewService("invalid-profile", 400, "", map[string]any{
				"profile": p.ID,
				"field":   "toolPool.discovery",
			})
		}
		for _, pat := range p.ToolPool.Groups {
			if !definitions.IsValidGroupPattern(pat) {
				return errors.NewService("invalid-profile", 400, "", map[string]any{
					"profile": p.ID,
					"field":   "toolPool.groups",
					"pattern": pat,
				})
			}
		}
	}
	if d := p.Delegation; d != nil {
		seen := make(map[string]struct{}, len(d.AllowedProfiles))
		for _, pid := range d.AllowedProfiles {
			if !util.IsValidProfileID(pid) {
				return errors.NewService("invalid-profile", 400, "", map[string]any{
					"profile": p.ID,
					"field":   "delegation.allowedProfiles",
				})
			}
			if _, dup := seen[pid]; dup {
				return errors.NewService("invalid-profile", 400, "", map[string]any{
					"profile": p.ID,
					"field":   "delegation.allowedProfiles",
				})
			}
			seen[pid] = struct{}{}
		}
		if d.DefaultRetention != "" && !d.DefaultRetention.IsValid() {
			return errors.NewService("invalid-profile", 400, "", map[string]any{
				"profile": p.ID,
				"field":   "delegation.defaultRetention",
			})
		}
		if d.InheritSkills != "" && !d.InheritSkills.IsValid() {
			return errors.NewService("invalid-profile", 400, "", map[string]any{
				"profile": p.ID,
				"field":   "delegation.inheritSkills",
			})
		}
	}
	if k := p.Knowledge; k != nil {
		if k.Disclosure != "" && !k.Disclosure.IsValid() {
			return errors.NewService("invalid-profile", 400, "", map[string]any{
				"profile": p.ID,
				"field":   "knowledge.disclosure",
			})
		}
		if v, ok := k.CatalogBudgetTokens.Value(); ok && (v < 1 || uint64(v) > util.MaxSafeInt) {
			return errors.NewService("invalid-profile", 400, "", map[string]any{
				"profile": p.ID,
				"field":   "knowledge.catalogBudgetTokens",
			})
		}
		for _, sid := range k.DefaultSkills {
			if !definitions.IsValidSkillID(sid) {
				return errors.NewService("invalid-profile", 400, "", map[string]any{
					"profile": p.ID,
					"field":   "knowledge.defaultSkills",
					"skillId": sid,
				})
			}
		}
		for _, pat := range k.AllowedSkills {
			if !definitions.IsValidSkillPattern(pat) {
				return errors.NewService("invalid-profile", 400, "", map[string]any{
					"profile": p.ID,
					"field":   "knowledge.allowedSkills",
					"pattern": pat,
				})
			}
		}
	}
	return nil
}

// ==================== Canonical Descriptors ====================

func canonicalAuthDescriptor(raw any) map[string]any {
	auth, ok := raw.(map[string]any)
	if !ok || auth == nil {
		return map[string]any{
			"scheme":        "bearer",
			"header":        "authorization",
			"credentialRef": nil,
		}
	}
	scheme := "bearer"
	if s, ok := auth["scheme"].(string); ok && s != "" {
		scheme = s
	}
	header := "authorization"
	if scheme != "bearer" {
		if h, ok := auth["header"].(string); ok && h != "" {
			header = strings.ToLower(h)
		} else {
			header = "x-api-key"
		}
	}
	return map[string]any{
		"scheme":        scheme,
		"header":        header,
		"credentialRef": util.DeepCloneJSON(auth["credentialRef"]),
	}
}

func canonicalEndpointDescriptor(raw any) any {
	ep, ok := raw.(map[string]any)
	if !ok || ep == nil {
		return util.DeepCloneJSON(raw)
	}
	out := make(map[string]any, len(ep))
	if u, exists := ep["url"]; exists {
		out["url"] = util.DeepCloneJSON(u)
	}
	if q, exists := ep["query"]; exists {
		out["query"] = util.DeepCloneJSON(q)
	}
	if rawHeaders, exists := ep["headers"]; exists {
		switch h := rawHeaders.(type) {
		case map[string]any:
			lowered := make(map[string]any, len(h))
			for k, v := range h {
				lowered[strings.ToLower(k)] = util.DeepCloneJSON(v)
			}
			out["headers"] = lowered
		case map[string]string:
			lowered := make(map[string]any, len(h))
			for k, v := range h {
				lowered[strings.ToLower(k)] = v
			}
			out["headers"] = lowered
		default:
			out["headers"] = util.DeepCloneJSON(rawHeaders)
		}
	}
	return out
}

// CanonicalProviderDescriptor normalizes top-level and per-model override `endpoint.headers` and
// `auth.header` to ASCII lowercase (plus default `type` and `outputLimitField`) so case-only
// header re-registration yields an identical canonical descriptor (`changed: false`).
func CanonicalProviderDescriptor(provider map[string]any) map[string]any {
	if provider == nil {
		return map[string]any{}
	}
	kind := "chat-completions"
	if s, ok := provider["type"].(string); ok && s != "" {
		kind = s
	}
	outputLimitField := definitions.DefaultOutputLimitField(kind)
	if s, ok := provider["outputLimitField"].(string); ok && s != "" {
		outputLimitField = s
	}
	out := make(map[string]any, 8)
	if id, exists := provider["id"]; exists {
		out["id"] = util.DeepCloneJSON(id)
	}
	out["type"] = kind
	out["outputLimitField"] = outputLimitField
	if baseURL, exists := provider["baseUrl"]; exists {
		out["baseUrl"] = util.DeepCloneJSON(baseURL)
	}
	if ep, exists := provider["endpoint"]; exists {
		out["endpoint"] = canonicalEndpointDescriptor(ep)
	}
	if auth, exists := provider["auth"]; exists {
		out["auth"] = canonicalAuthDescriptor(auth)
	}
	if rawModels := extractProviderModels(provider["models"]); rawModels != nil {
		canonModels := make([]any, len(rawModels))
		for i, entry := range rawModels {
			mOut, _ := util.DeepCloneJSON(entry).(map[string]any)
			if mOut == nil {
				mOut = map[string]any{}
			}
			if ep, exists := entry["endpoint"]; exists {
				mOut["endpoint"] = canonicalEndpointDescriptor(ep)
			}
			if auth, exists := entry["auth"]; exists {
				mOut["auth"] = canonicalAuthDescriptor(auth)
			}
			canonModels[i] = mOut
		}
		out["models"] = canonModels
	}
	return out
}

func approvalPolicyTag(pol definitions.ApprovalPolicy) string {
	switch pol {
	case definitions.ApprovalPolicyAlways:
		return "always"
	case definitions.ApprovalPolicyDynamic:
		return "dynamic"
	default:
		return "never"
	}
}

func toolCanonicalDescriptor(t *definitions.ToolDefinition) map[string]any {
	var bg any
	if t.Background != nil {
		var kind any
		if t.Background.Kind != "" {
			kind = t.Background.Kind
		}
		bg = map[string]any{
			"kind":                kind,
			"foregroundTimeoutMs": ptrOrNilU64(t.Background.ForegroundTimeoutMS),
			"maxLifetimeMs":       ptrOrNilU64(t.Background.MaxLifetimeMS),
			"allowDetach":         ptrOrNilBool(t.Background.AllowDetach),
		}
	}
	var delivery any
	if t.Delivery != "" {
		delivery = string(t.Delivery)
	}
	var usagePrompt any
	if t.UsagePrompt != "" {
		usagePrompt = t.UsagePrompt
	}
	return map[string]any{
		"name":            t.Name,
		"description":     t.Description,
		"parameters":      t.Parameters,
		"kind":            t.EffectiveKind(),
		"group":           t.EffectiveGroup(),
		"delivery":        delivery,
		"usagePrompt":     usagePrompt,
		"replay":          t.Replay,
		"idempotent":      t.Idempotent,
		"background":      bg,
		"approvalPolicy":  approvalPolicyTag(t.ApprovalPolicy),
		"hasParse":        t.Parse != nil,
		"hasToModel":      t.ToModel != nil,
		"hasToModelParts": t.ToModelParts != nil,
	}
}

// CanonicalProfileDescriptor normalizes omitted/default `modelRetry`, `context.{toolOutputContextRatio,
// maxToolOutputBytes, compaction}`, `delegation.{maxOpenChildren, allowConfigure}`, and `toolPool`
// into a deterministic declaration map.
func CanonicalProfileDescriptor(profile *definitions.ProfileDefinition) map[string]any {
	if profile == nil {
		return map[string]any{}
	}
	settlePresetNames := slices.Sorted(maps.Keys(profile.Completion.SettlePresets))
	if settlePresetNames == nil {
		settlePresetNames = []string{}
	}
	compMode := cmp.Or(profile.Completion.Mode, definitions.CompletionModeOpen)
	var completion map[string]any
	switch compMode {
	case definitions.CompletionModeStrict, definitions.CompletionModeCollaborative:
		completion = map[string]any{
			"mode":              string(compMode),
			"outputSchema":      profile.Completion.OutputSchema,
			"hasValidate":       profile.Completion.OutputValidate != nil,
			"hasSettlePolicy":   profile.Completion.OnBeforeSettle != nil,
			"settlePresetNames": settlePresetNames,
			"maxSettleBounces":  ptrOrNilInt(profile.Completion.MaxSettleBounces),
		}
	default:
		completion = map[string]any{
			"mode":              "open",
			"hasSettlePolicy":   profile.Completion.OnBeforeSettle != nil,
			"settlePresetNames": settlePresetNames,
			"maxSettleBounces":  ptrOrNilInt(profile.Completion.MaxSettleBounces),
		}
	}

	effPool := profile.EffectiveToolPool()
	poolGroups := effPool.Groups
	if poolGroups == nil {
		poolGroups = []string{}
	}

	var knowledge any
	if k := profile.Knowledge; k != nil {
		defSkills := k.DefaultSkills
		if defSkills == nil {
			defSkills = []string{}
		}
		allowSkills := k.AllowedSkills
		if allowSkills == nil {
			allowSkills = []string{}
		}
		var budget any
		if b, bounded := k.EffectiveCatalogBudgetTokens(); bounded {
			budget = b
		}
		knowledge = map[string]any{
			"staticText":          ptrOrNilStr(k.StaticText),
			"defaultSkills":       defSkills,
			"allowedSkills":       allowSkills,
			"disclosure":          string(cmp.Or(k.Disclosure, definitions.SkillDisclosureAuto)),
			"catalogBudgetTokens": budget,
		}
	}

	var compDesc any
	if profile.Context != nil && profile.Context.Compaction != nil {
		co := profile.Context.Compaction
		bgRatio := definitions.DefaultBackgroundTriggerRatio
		if co.BackgroundTriggerRatio != nil {
			bgRatio = *co.BackgroundTriggerRatio
		}
		blkRatio := definitions.DefaultBlockingLimitRatio
		if co.BlockingLimitRatio != nil {
			blkRatio = *co.BlockingLimitRatio
		}
		toolsMode := cmp.Or(co.ToolsMode, definitions.SidebandToolsInherit)
		var prompt any
		if p := strings.TrimSpace(co.Prompt); p != "" {
			prompt = p
		}
		var model any
		if co.Model != "" {
			model = co.Model
		}
		var effort any
		if co.Effort != "" {
			effort = co.Effort
		}
		compDesc = map[string]any{
			"prompt":                 prompt,
			"backgroundTriggerRatio": bgRatio,
			"blockingLimitRatio":     blkRatio,
			"model":                  model,
			"toolsMode":              string(toolsMode),
			"maxOutputTokens":        ptrOrNilU64(co.MaxOutputTokens),
			"effort":                 effort,
		}
	}
	var headroom any
	if profile.Context != nil {
		headroom = ptrOrNilU64(profile.Context.HeadroomTokens)
	}
	recallDesc := map[string]any{
		"maxPageBytes":  profile.Context.EffectiveRecallMaxPageBytes(),
		"spineMaxBytes": profile.Context.EffectiveRecallSpineMaxBytes(),
	}
	contextDesc := map[string]any{
		"headroomTokens":         headroom,
		"compaction":             compDesc,
		"recall":                 recallDesc,
		"toolOutputContextRatio": profile.Context.EffectiveToolOutputContextRatio(),
		"maxToolOutputBytes":     profile.Context.EffectiveMaxToolOutputBytes(),
	}

	var delegation any
	if d := profile.Delegation; d != nil {
		allowProf := d.AllowedProfiles
		if allowProf == nil {
			allowProf = []string{}
		}
		var defRet any
		if d.DefaultRetention != "" {
			defRet = string(d.DefaultRetention)
		}
		allowCfg := false
		if d.AllowConfigure != nil {
			allowCfg = *d.AllowConfigure
		}
		delegation = map[string]any{
			"allowedProfiles":    allowProf,
			"maxDepth":           d.MaxDepth,
			"maxOpenChildren":    d.MaxOpenChildren,
			"defaultRetention":   defRet,
			"allowCommunication": ptrOrNilBool(d.AllowCommunication),
			"allowConfigure":     allowCfg,
			"inheritSkills":      string(cmp.Or(d.InheritSkills, definitions.InheritSkillsNone)),
		}
	}

	var toolSched any
	if s := profile.ToolScheduling; s != nil {
		serial := s.SerialTools
		if serial == nil {
			serial = []string{}
		}
		toolSched = map[string]any{
			"maxConcurrentTools": ptrOrNilU64(s.MaxConcurrentTools),
			"serialTools":        serial,
		}
	}

	var background any
	if b := profile.Background; b != nil {
		background = map[string]any{
			"maxTasks":    ptrOrNilInt(b.MaxTasks),
			"allowDetach": ptrOrNilBool(b.AllowDetach),
		}
	}

	var hitl any
	if h := profile.HumanInteraction; h != nil {
		var onAsk any
		if h.OnAskTimeout != "" {
			onAsk = h.OnAskTimeout
		}
		var onApp any
		if h.OnApprovalTimeout != "" {
			onApp = h.OnApprovalTimeout
		}
		hitl = map[string]any{
			"allowAskUser":      h.AllowAskUser,
			"askTimeoutMs":      ptrOrNilU64(h.AskTimeoutMS),
			"onAskTimeout":      onAsk,
			"approvalTimeoutMs": ptrOrNilU64(h.ApprovalTimeoutMS),
			"onApprovalTimeout": onApp,
			"approvalPolicy":    approvalPolicyTag(h.ApprovalPolicy),
		}
	}

	var taskBoard any
	if tb := profile.TaskBoard; tb != nil {
		taskBoard = map[string]any{
			"visibility":           string(cmp.Or(tb.Visibility, definitions.DefaultTaskBoardVisibility)),
			"staleStepsReminder":   ptrOrNilInt(tb.StaleStepsReminder),
			"requireCleanOnSettle": ptrOrNilBool(tb.RequireCleanOnSettle),
			"maxItems":             ptrOrNilInt(tb.MaxItems),
		}
	}

	instPresets := make(map[string]string, len(profile.InstructionPresets))
	maps.Copy(instPresets, profile.InstructionPresets)

	var allowedModels any
	if profile.Models.Allowed != nil {
		allowedModels = profile.Models.Allowed
	}
	var defEffort any
	if profile.Models.DefaultEffort != "" {
		defEffort = profile.Models.DefaultEffort
	}

	tools := profile.Tools
	if tools == nil {
		tools = []string{}
	}
	deferred := profile.DeferredTools
	if deferred == nil {
		deferred = []string{}
	}

	return map[string]any{
		"id":                 profile.ID,
		"instructions":       profile.Instructions,
		"instructionPresets": instPresets,
		"models": map[string]any{
			"default":         profile.Models.Default,
			"allowed":         allowedModels,
			"defaultEffort":   defEffort,
			"maxOutputTokens": ptrOrNilU64(profile.Models.MaxOutputTokens),
		},
		"tools":         tools,
		"deferredTools": deferred,
		"toolPool": map[string]any{
			"mode":            string(effPool.Mode),
			"groups":          poolGroups,
			"dynamicDelivery": string(effPool.DynamicDelivery),
			"discovery":       string(effPool.Discovery),
		},
		"completion":       completion,
		"retention":        string(cmp.Or(profile.Retention, definitions.RetentionPersistent)),
		"delegation":       delegation,
		"toolScheduling":   toolSched,
		"background":       background,
		"humanInteraction": hitl,
		"knowledge":        knowledge,
		"context":          contextDesc,
		"taskBoard":        taskBoard,
		"limits": map[string]any{
			"maxTurnSteps":           ptrOrNilU64(profile.Limits.MaxTurnSteps),
			"maxTurnModelCalls":      ptrOrNilU64(profile.Limits.MaxTurnModelCalls),
			"maxTurnToolCalls":       ptrOrNilU64(profile.Limits.MaxTurnToolCalls),
			"turnDurationMs":         ptrOrNilU64(profile.Limits.TurnDurationMS),
			"maxQueuedInputs":        ptrOrNilInt(profile.Limits.MaxQueuedInputs),
			"streamIdleTimeoutMs":    ptrOrNilU64(profile.Limits.StreamIdleTimeoutMS),
			"toolExecutionTimeoutMs": ptrOrNilU64(profile.Limits.ToolExecutionTimeoutMS),
			"maxSessionTokens":       ptrOrNilU64(profile.Limits.MaxSessionTokens),
			"modelRetry":             definitions.ResolveModelRetry(profile.Limits.ModelRetry).ToCanonicalMap(),
		},
	}
}

// CanonicalSurfaceDescriptor builds the pure declarative canonical descriptor for a snapshot,
// excluding executable callable identities.
func CanonicalSurfaceDescriptor(snap *HostSurfaceSnapshot) map[string]any {
	if snap == nil {
		return map[string]any{}
	}
	providersObj := make(map[string]any, len(snap.ProviderMap))
	for id, prov := range snap.ProviderMap {
		providersObj[id] = CanonicalProviderDescriptor(prov)
	}
	profilesObj := make(map[string]any, len(snap.ProfileMap))
	for id, prof := range snap.ProfileMap {
		profilesObj[id] = CanonicalProfileDescriptor(prof)
	}
	coreObj := make(map[string]any, len(snap.CoreTools))
	for name, t := range snap.CoreTools {
		coreObj[name] = toolCanonicalDescriptor(t)
	}
	groupsObj := make(map[string]any, len(snap.ToolGroups))
	for gid, grp := range snap.ToolGroups {
		tmap := make(map[string]any, len(grp.Tools))
		for name, t := range grp.Tools {
			tmap[name] = toolCanonicalDescriptor(t)
		}
		var deliv any
		if grp.Delivery != "" {
			deliv = string(grp.Delivery)
		}
		groupsObj[gid] = map[string]any{
			"kind":     grp.Kind,
			"delivery": deliv,
			"enabled":  grp.Enabled,
			"tools":    tmap,
		}
	}
	skillsObj := make(map[string]any, len(snap.SkillMap))
	for id, ns := range snap.SkillMap {
		skillsObj[id] = CanonicalSkillDescriptor(ns)
	}
	return map[string]any{
		"providers":             providersObj,
		"profiles":              profilesObj,
		"defaultProfileId":      snap.DefaultProfileID,
		"workspaceInstructions": ptrOrNilStr(snap.WorkspaceInstructions),
		"coreTools":             coreObj,
		"toolGroups":            groupsObj,
		"skills":                skillsObj,
	}
}

// ==================== Shrink Detection & Dual-Layer Diffing ====================

// IsSurfaceShrunk reports whether next removes or narrows any referential-integrity entity
// relative to prev: removed profile, removed catalog model, narrowed reasoningEfforts on a
// surviving same-key model, narrowed profile models.allowed, or removed instructionPresets /
// settlePresets keys. Purely additive or non-shrinking updates return false for O(1) fast path.
func IsSurfaceShrunk(prev, next *HostSurfaceSnapshot) bool {
	if prev == nil || next == nil {
		return false
	}
	for pid, oldProf := range prev.ProfileMap {
		newProf, ok := next.ProfileMap[pid]
		if !ok || newProf == nil {
			return true
		}
		oldAllowed := effectiveAllowedModelSet(oldProf)
		newAllowed := effectiveAllowedModelSet(newProf)
		for m := range oldAllowed {
			if _, stillAllowed := newAllowed[m]; !stillAllowed {
				return true
			}
		}
		for preset := range oldProf.InstructionPresets {
			if _, ok := newProf.InstructionPresets[preset]; !ok {
				return true
			}
		}
		for preset := range oldProf.Completion.SettlePresets {
			if _, ok := newProf.Completion.SettlePresets[preset]; !ok {
				return true
			}
		}
	}
	for modelKey, oldCat := range prev.ModelCatalog {
		newCat, ok := next.ModelCatalog[modelKey]
		if !ok {
			return true
		}
		oldEfforts := EntryReasoningEfforts(oldCat.Entry)
		if len(oldEfforts) > 0 {
			newEfforts := EntryReasoningEfforts(newCat.Entry)
			for _, eff := range oldEfforts {
				if !slices.Contains(newEfforts, eff) {
					return true
				}
			}
		}
	}
	return false
}

func effectiveAllowedModelSet(prof *definitions.ProfileDefinition) map[string]struct{} {
	if prof.Models.Allowed != nil {
		out := make(map[string]struct{}, len(prof.Models.Allowed))
		for _, m := range prof.Models.Allowed {
			out[m] = struct{}{}
		}
		return out
	}
	return map[string]struct{}{prof.Models.Default: {}}
}

// SurfaceDiff separates canonical declarative changes (`Changed == true`, bumping Generation) from
// callable-only hot swaps (`Changed == false`, preserving Generation while draining retired tools).
type SurfaceDiff struct {
	Changed             bool
	DeclarationsChanged bool
	CallbacksChanged    bool
	NextGeneration      uint64
	RetiredToolNames    []string
	RetiredToolTargets  map[RetiredToolTarget]struct{}
}

// DiffSnapshots compares prev and next snapshots, separating canonical descriptor changes from
// callable-only hot swaps and collecting all retired tool keys/tokens.
func DiffSnapshots(prev, next *HostSurfaceSnapshot) SurfaceDiff {
	if prev == nil && next == nil {
		return SurfaceDiff{}
	}
	if prev == nil {
		return SurfaceDiff{
			Changed:             true,
			DeclarationsChanged: true,
			NextGeneration:      next.Generation,
		}
	}
	if next == nil {
		retiredNames := slices.Sorted(maps.Keys(prev.RegisteredTools))
		targets := make(map[RetiredToolTarget]struct{}, len(retiredNames))
		for _, name := range retiredNames {
			targets[RetiredToolTarget{Name: name, ExecToken: prev.ToolExecToken(name)}] = struct{}{}
		}
		return SurfaceDiff{
			Changed:             true,
			DeclarationsChanged: true,
			NextGeneration:      prev.Generation + 1,
			RetiredToolNames:    retiredNames,
			RetiredToolTargets:  targets,
		}
	}

	declChanged := !bytes.Equal(prev.CanonicalDescriptor, next.CanonicalDescriptor)
	callbacksChanged := !surfaceHandlersEqual(prev, next)

	nextGen := prev.Generation
	if declChanged {
		nextGen = prev.Generation + 1
	}

	retiredTargets := make(map[RetiredToolTarget]struct{})
	retiredNames := make([]string, 0)
	for _, name := range slices.Sorted(maps.Keys(prev.RegisteredTools)) {
		oldDef := prev.RegisteredTools[name]
		newDef, exists := next.RegisteredTools[name]
		if !exists || newDef == nil {
			retiredNames = append(retiredNames, name)
			retiredTargets[RetiredToolTarget{Name: name, ExecToken: prev.ToolExecToken(name)}] = struct{}{}
			continue
		}
		oldGroup := oldDef.EffectiveGroup()
		newGroup := newDef.EffectiveGroup()
		oldEnabled := true
		if oldGroup != definitions.DefaultToolGroup {
			if grp, ok := prev.ToolGroups[oldGroup]; ok {
				oldEnabled = grp.Enabled
			}
		}
		newEnabled := true
		if newGroup != definitions.DefaultToolGroup {
			if grp, ok := next.ToolGroups[newGroup]; ok {
				newEnabled = grp.Enabled
			}
		}
		oldFP, _ := oldDef.Fingerprint()
		newFP, _ := newDef.Fingerprint()
		sameHandler := toolCallablesEqual(prev.toolCallables[name], next.toolCallables[name])
		if oldGroup != newGroup || (oldEnabled && !newEnabled) || !sameHandler || oldFP != newFP {
			retiredNames = append(retiredNames, name)
			retiredTargets[RetiredToolTarget{Name: name, ExecToken: prev.ToolExecToken(name)}] = struct{}{}
		}
	}

	return SurfaceDiff{
		Changed:             declChanged,
		DeclarationsChanged: declChanged,
		CallbacksChanged:    callbacksChanged,
		NextGeneration:      nextGen,
		RetiredToolNames:    retiredNames,
		RetiredToolTargets:  retiredTargets,
	}
}

func surfaceHandlersEqual(prev, next *HostSurfaceSnapshot) bool {
	if len(prev.RegisteredTools) != len(next.RegisteredTools) || len(prev.ProfileMap) != len(next.ProfileMap) {
		return false
	}
	for name, oldID := range prev.toolCallables {
		newID, ok := next.toolCallables[name]
		if !ok || !toolCallablesEqual(oldID, newID) {
			return false
		}
	}
	for pid, oldID := range prev.profileCallables {
		newID, ok := next.profileCallables[pid]
		if !ok || !profileCallablesEqual(oldID, newID) {
			return false
		}
	}
	return true
}

func toolCallablesEqual(prev, next toolCallableIdentity) bool {
	if next.forcedCallbackUpdate {
		return false
	}
	if prev.executePC != next.executePC ||
		prev.parsePC != next.parsePC ||
		prev.toModelPC != next.toModelPC ||
		prev.toModelParts != next.toModelParts ||
		prev.dynApprovalPC != next.dynApprovalPC ||
		prev.approvalPol != next.approvalPol {
		return false
	}
	// Distinguish two different closures created by the same factory function (identical code PC)
	// via original/cloned *ToolDefinition pointer identity without unsafe.
	return next.sourcePtr == prev.sourcePtr || next.sourcePtr == prev.selfPtr
}

func profileCallablesEqual(prev, next profileCallableIdentity) bool {
	if next.forcedCallbackUpdate {
		return false
	}
	if prev.validatePC != next.validatePC ||
		prev.onBeforeSettle != next.onBeforeSettle ||
		prev.dynApprovalPC != next.dynApprovalPC ||
		prev.approvalPol != next.approvalPol ||
		len(prev.settlePresets) != len(next.settlePresets) {
		return false
	}
	for k, oldPC := range prev.settlePresets {
		if newPC, ok := next.settlePresets[k]; !ok || newPC != oldPC {
			return false
		}
	}
	hasAnyCallback := prev.validatePC != 0 || prev.onBeforeSettle != 0 || prev.dynApprovalPC != 0 || len(prev.settlePresets) > 0
	if !hasAnyCallback {
		return true
	}
	return next.sourcePtr == prev.sourcePtr || next.sourcePtr == prev.selfPtr
}

func buildToolCallableIdentity(
	raw, cloned *definitions.ToolDefinition,
	prev *HostSurfaceSnapshot,
	explicitlySupplied bool,
) toolCallableIdentity {
	id := toolCallableIdentity{
		sourcePtr:     ptrAddr(raw),
		selfPtr:       ptrAddr(cloned),
		executePC:     funcPC(cloned.Execute),
		parsePC:       funcPC(cloned.Parse),
		toModelPC:     funcPC(cloned.ToModel),
		toModelParts:  funcPC(cloned.ToModelParts),
		dynApprovalPC: funcPC(cloned.DynamicApproval),
		approvalPol:   cloned.ApprovalPolicy,
	}
	hasCallback := id.executePC != 0 || id.parsePC != 0 || id.toModelPC != 0 || id.toModelParts != 0 || id.dynApprovalPC != 0
	if explicitlySupplied && hasCallback {
		id.forcedCallbackUpdate = true
		id.execToken = nextToolExecToken.Add(1)
		return id
	}
	if prev != nil {
		if prevID, ok := prev.toolCallables[cloned.Name]; ok && toolCallablesEqual(prevID, id) {
			id.execToken = prevID.execToken
			return id
		}
	}
	id.execToken = nextToolExecToken.Add(1)
	return id
}

func buildProfileCallableIdentity(
	raw, cloned *definitions.ProfileDefinition,
	explicitlySupplied bool,
) profileCallableIdentity {
	presets := make(map[string]uintptr, len(cloned.Completion.SettlePresets))
	for k, fn := range cloned.Completion.SettlePresets {
		presets[k] = funcPC(fn)
	}
	var dynPC uintptr
	var pol definitions.ApprovalPolicy
	if cloned.HumanInteraction != nil {
		dynPC = funcPC(cloned.HumanInteraction.DynamicApproval)
		pol = cloned.HumanInteraction.ApprovalPolicy
	}
	id := profileCallableIdentity{
		sourcePtr:      ptrAddr(raw),
		selfPtr:        ptrAddr(cloned),
		validatePC:     funcPC(cloned.Completion.OutputValidate),
		onBeforeSettle: funcPC(cloned.Completion.OnBeforeSettle),
		settlePresets:  presets,
		dynApprovalPC:  dynPC,
		approvalPol:    pol,
	}
	hasCallback := id.validatePC != 0 || id.onBeforeSettle != 0 || id.dynApprovalPC != 0 || len(id.settlePresets) > 0
	if explicitlySupplied && hasCallback {
		id.forcedCallbackUpdate = true
	}
	return id
}

func funcPC(fn any) uintptr {
	if fn == nil {
		return 0
	}
	v := reflect.ValueOf(fn)
	if v.Kind() != reflect.Func || v.IsNil() {
		return 0
	}
	return v.Pointer()
}

func ptrAddr(p any) uintptr {
	if p == nil {
		return 0
	}
	v := reflect.ValueOf(p)
	if v.Kind() != reflect.Ptr || v.IsNil() {
		return 0
	}
	return v.Pointer()
}

// ==================== In-Flight Tool Retirement Tracker ====================

// InFlightToolTracker tracks active in-flight tool executions so UpdateSurface's Retired channel
// closes linearly as soon as all calls bound to replaced or removed handlers complete.
type InFlightToolTracker struct {
	mu      sync.Mutex
	nextID  uint64
	active  map[uint64]RetiredToolTarget
	waiters []*retireWaiter
}

type retireWaiter struct {
	watched []uint64
	done    chan struct{}
}

// InFlightCallLease represents one active tool execution tracked by InFlightToolTracker.
type InFlightCallLease struct {
	tracker *InFlightToolTracker
	id      uint64
	once    sync.Once
}

// Release releases the in-flight tool call lease (idempotent).
func (l *InFlightCallLease) Release() {
	if l == nil || l.tracker == nil {
		return
	}
	l.once.Do(func() {
		l.tracker.release(l.id)
	})
}

// NewInFlightToolTracker constructs an empty InFlightToolTracker.
func NewInFlightToolTracker() *InFlightToolTracker {
	return &InFlightToolTracker{
		nextID: 1,
		active: make(map[uint64]RetiredToolTarget),
	}
}

// Register records one active execution of (toolName, execToken) and returns a lease to Release on completion.
func (t *InFlightToolTracker) Register(toolName string, execToken uint64) *InFlightCallLease {
	t.mu.Lock()
	id := t.nextID
	t.nextID++
	if t.nextID == 0 {
		t.nextID = 1
	}
	t.active[id] = RetiredToolTarget{Name: toolName, ExecToken: execToken}
	t.mu.Unlock()
	return &InFlightCallLease{tracker: t, id: id}
}

// RetireMatching snapshots all currently in-flight call IDs whose (Name, ExecToken) appear in
// targets and returns a channel that closes as soon as all of those calls have released.
func (t *InFlightToolTracker) RetireMatching(targets map[RetiredToolTarget]struct{}) <-chan struct{} {
	done := make(chan struct{})
	if len(targets) == 0 {
		close(done)
		return done
	}
	t.mu.Lock()
	var watched []uint64
	for id, key := range t.active {
		if _, match := targets[key]; match {
			watched = append(watched, id)
		}
	}
	if len(watched) == 0 {
		t.mu.Unlock()
		close(done)
		return done
	}
	t.waiters = append(t.waiters, &retireWaiter{watched: watched, done: done})
	t.mu.Unlock()
	return done
}

func (t *InFlightToolTracker) release(id uint64) {
	t.mu.Lock()
	delete(t.active, id)
	remaining := t.waiters[:0]
	var toClose []chan struct{}
	for _, w := range t.waiters {
		stillRunning := false
		for _, wid := range w.watched {
			if _, ok := t.active[wid]; ok {
				stillRunning = true
				break
			}
		}
		if stillRunning {
			remaining = append(remaining, w)
		} else {
			toClose = append(toClose, w.done)
		}
	}
	t.waiters = remaining
	t.mu.Unlock()

	for _, ch := range toClose {
		close(ch)
	}
}

// ==================== Deep Clone Helpers ====================

// CloneTool returns an independent deep copy of t (preserving function fields).
func CloneTool(t *definitions.ToolDefinition) *definitions.ToolDefinition {
	if t == nil {
		return nil
	}
	cp := *t
	if cp.Replay == "" {
		if cp.Idempotent {
			cp.Replay = "safe"
		} else {
			cp.Replay = "unsafe"
		}
	}
	if t.Parameters != nil {
		cp.Parameters, _ = util.DeepCloneJSON(t.Parameters).(map[string]any)
	}
	if t.Background != nil {
		bg := *t.Background
		bg.ForegroundTimeoutMS = cloneUint64Ptr(t.Background.ForegroundTimeoutMS)
		bg.MaxLifetimeMS = cloneUint64Ptr(t.Background.MaxLifetimeMS)
		bg.AllowDetach = cloneBoolPtr(t.Background.AllowDetach)
		cp.Background = &bg
	}
	return &cp
}

// CloneProfile returns an independent deep copy of p (preserving function fields).
func CloneProfile(p *definitions.ProfileDefinition) *definitions.ProfileDefinition {
	if p == nil {
		return nil
	}
	cp := *p
	cp.InstructionPresets = maps.Clone(p.InstructionPresets)
	cp.Models = definitions.ProfileModelsOptions{
		Default:         p.Models.Default,
		Allowed:         slices.Clone(p.Models.Allowed),
		DefaultEffort:   p.Models.DefaultEffort,
		MaxOutputTokens: cloneUint64Ptr(p.Models.MaxOutputTokens),
	}
	cp.Tools = slices.Clone(p.Tools)
	cp.DeferredTools = slices.Clone(p.DeferredTools)
	if p.ToolPool != nil {
		tp := *p.ToolPool
		tp.Groups = slices.Clone(p.ToolPool.Groups)
		cp.ToolPool = &tp
	}
	cp.Completion = definitions.CompletionPolicy{
		Mode:             cmp.Or(p.Completion.Mode, definitions.CompletionModeOpen),
		OutputValidate:   p.Completion.OutputValidate,
		OnBeforeSettle:   p.Completion.OnBeforeSettle,
		SettlePresets:    maps.Clone(p.Completion.SettlePresets),
		MaxSettleBounces: cloneIntPtr(p.Completion.MaxSettleBounces),
	}
	if p.Completion.OutputSchema != nil {
		cp.Completion.OutputSchema, _ = util.DeepCloneJSON(p.Completion.OutputSchema).(map[string]any)
	}
	cp.Retention = cmp.Or(p.Retention, definitions.RetentionPersistent)
	if p.Delegation != nil {
		d := *p.Delegation
		d.AllowedProfiles = slices.Clone(p.Delegation.AllowedProfiles)
		d.AllowCommunication = cloneBoolPtr(p.Delegation.AllowCommunication)
		d.AllowConfigure = cloneBoolPtr(p.Delegation.AllowConfigure)
		d.InheritSkills = cmp.Or(p.Delegation.InheritSkills, definitions.InheritSkillsNone)
		cp.Delegation = &d
	}
	if p.ToolScheduling != nil {
		s := *p.ToolScheduling
		s.MaxConcurrentTools = cloneUint64Ptr(p.ToolScheduling.MaxConcurrentTools)
		s.SerialTools = slices.Clone(p.ToolScheduling.SerialTools)
		cp.ToolScheduling = &s
	}
	if p.Background != nil {
		b := *p.Background
		b.MaxTasks = cloneIntPtr(p.Background.MaxTasks)
		b.AllowDetach = cloneBoolPtr(p.Background.AllowDetach)
		cp.Background = &b
	}
	if p.HumanInteraction != nil {
		h := *p.HumanInteraction
		h.AskTimeoutMS = cloneUint64Ptr(p.HumanInteraction.AskTimeoutMS)
		h.ApprovalTimeoutMS = cloneUint64Ptr(p.HumanInteraction.ApprovalTimeoutMS)
		cp.HumanInteraction = &h
	}
	if p.Knowledge != nil {
		k := *p.Knowledge
		k.StaticText = cloneStringPtr(p.Knowledge.StaticText)
		k.DefaultSkills = slices.Clone(p.Knowledge.DefaultSkills)
		k.AllowedSkills = slices.Clone(p.Knowledge.AllowedSkills)
		k.Disclosure = cmp.Or(p.Knowledge.Disclosure, definitions.SkillDisclosureAuto)
		cp.Knowledge = &k
	}
	if p.Context != nil {
		c := &definitions.ContextOptions{
			HeadroomTokens:         cloneUint64Ptr(p.Context.HeadroomTokens),
			ToolOutputContextRatio: cloneFloat64Ptr(p.Context.ToolOutputContextRatio),
			MaxToolOutputBytes:     cloneIntPtr(p.Context.MaxToolOutputBytes),
		}
		if p.Context.Recall != nil {
			c.Recall = &definitions.RecallConfig{
				MaxPageBytes:  cloneIntPtr(p.Context.Recall.MaxPageBytes),
				SpineMaxBytes: cloneIntPtr(p.Context.Recall.SpineMaxBytes),
			}
		}
		if p.Context.Compaction != nil {
			co := *p.Context.Compaction
			co.BackgroundTriggerRatio = cloneFloat64Ptr(p.Context.Compaction.BackgroundTriggerRatio)
			co.BlockingLimitRatio = cloneFloat64Ptr(p.Context.Compaction.BlockingLimitRatio)
			co.MaxOutputTokens = cloneUint64Ptr(p.Context.Compaction.MaxOutputTokens)
			c.Compaction = &co
		}
		cp.Context = c
	}
	if p.TaskBoard != nil {
		tb := *p.TaskBoard
		tb.StaleStepsReminder = cloneIntPtr(p.TaskBoard.StaleStepsReminder)
		tb.RequireCleanOnSettle = cloneBoolPtr(p.TaskBoard.RequireCleanOnSettle)
		tb.MaxItems = cloneIntPtr(p.TaskBoard.MaxItems)
		cp.TaskBoard = &tb
	}
	cp.Limits = definitions.ProfileLimits{
		MaxTurnSteps:           cloneUint64Ptr(p.Limits.MaxTurnSteps),
		MaxTurnModelCalls:      cloneUint64Ptr(p.Limits.MaxTurnModelCalls),
		MaxTurnToolCalls:       cloneUint64Ptr(p.Limits.MaxTurnToolCalls),
		TurnDurationMS:         cloneUint64Ptr(p.Limits.TurnDurationMS),
		MaxQueuedInputs:        cloneIntPtr(p.Limits.MaxQueuedInputs),
		StreamIdleTimeoutMS:    cloneUint64Ptr(p.Limits.StreamIdleTimeoutMS),
		ToolExecutionTimeoutMS: cloneUint64Ptr(p.Limits.ToolExecutionTimeoutMS),
		MaxSessionTokens:       cloneUint64Ptr(p.Limits.MaxSessionTokens),
	}
	if p.Limits.ModelRetry != nil {
		r := *p.Limits.ModelRetry
		r.MaxAttempts = cloneUint32Ptr(p.Limits.ModelRetry.MaxAttempts)
		r.InitialDelayMS = cloneUint64Ptr(p.Limits.ModelRetry.InitialDelayMS)
		r.MaxDelayMS = cloneUint64Ptr(p.Limits.ModelRetry.MaxDelayMS)
		r.RetryOnMidStream = cloneBoolPtr(p.Limits.ModelRetry.RetryOnMidStream)
		cp.Limits.ModelRetry = &r
	}
	return &cp
}

func ptrOrNilStr(p *string) any {
	if p == nil {
		return nil
	}
	return *p
}

func ptrOrNilU64(p *uint64) any {
	if p == nil {
		return nil
	}
	return *p
}

func ptrOrNilInt(p *int) any {
	if p == nil {
		return nil
	}
	return *p
}

func ptrOrNilBool(p *bool) any {
	if p == nil {
		return nil
	}
	return *p
}
