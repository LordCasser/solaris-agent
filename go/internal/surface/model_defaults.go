package surface

import (
	"cmp"
	"maps"
	"slices"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// ModelCapabilitySummary is the secret-free, transport-free capability summary for one registered
// `<providerId>/<modelId>` entry inside ModelDefaultsSnapshot.
type ModelCapabilitySummary struct {
	Model            string   `json:"model"`
	ProviderID       string   `json:"providerId"`
	ModelID          string   `json:"-"`
	Protocol         string   `json:"protocol"`
	ContextTokens    uint64   `json:"contextTokens"`
	MaxOutputTokens  uint64   `json:"maxOutputTokens"`
	ReasoningEfforts []string `json:"reasoningEfforts"`
	InputModalities  []string `json:"inputModalities"`
}

// Clone returns an independent deep copy of m.
func (m ModelCapabilitySummary) Clone() ModelCapabilitySummary {
	cp := m
	if m.ReasoningEfforts == nil {
		cp.ReasoningEfforts = []string{}
	} else {
		cp.ReasoningEfforts = slices.Clone(m.ReasoningEfforts)
	}
	if m.InputModalities == nil {
		cp.InputModalities = []string{"text"}
	} else {
		cp.InputModalities = slices.Clone(m.InputModalities)
	}
	return cp
}

// ProfileModelDefaults is the read-only live default model & effort summary for one registered Profile.
type ProfileModelDefaults struct {
	ProfileID              string   `json:"profileId"`
	DefaultModel           string   `json:"defaultModel"`
	DefaultEffort          *string  `json:"defaultEffort"`
	FallbackEffort         *string  `json:"fallbackEffort"`
	DefaultMaxOutputTokens *uint64  `json:"defaultMaxOutputTokens"`
	AllowedModels          []string `json:"allowedModels"`
}

// Clone returns an independent deep copy of p.
func (p ProfileModelDefaults) Clone() ProfileModelDefaults {
	cp := p
	cp.DefaultEffort = cloneStringPtr(p.DefaultEffort)
	cp.FallbackEffort = cloneStringPtr(p.FallbackEffort)
	cp.DefaultMaxOutputTokens = cloneUint64Ptr(p.DefaultMaxOutputTokens)
	if p.AllowedModels == nil {
		cp.AllowedModels = []string{}
	} else {
		cp.AllowedModels = slices.Clone(p.AllowedModels)
	}
	return cp
}

// ModelDefaultsSnapshot is the zero-side-effect, generation-cached, secret-free read-only snapshot
// of live profile defaults and model catalog capabilities returned by AgentServer.ModelDefaults().
type ModelDefaultsSnapshot struct {
	Generation       uint64                            `json:"generation"`
	DefaultProfileID string                            `json:"defaultProfileId"`
	Profiles         map[string]ProfileModelDefaults   `json:"profiles"`
	Models           map[string]ModelCapabilitySummary `json:"models"`
}

// Clone returns an independent deep copy so caller mutation cannot corrupt the cached snapshot.
func (s *ModelDefaultsSnapshot) Clone() *ModelDefaultsSnapshot {
	if s == nil {
		return nil
	}
	profiles := make(map[string]ProfileModelDefaults, len(s.Profiles))
	for k, v := range s.Profiles {
		profiles[k] = v.Clone()
	}
	models := make(map[string]ModelCapabilitySummary, len(s.Models))
	for k, v := range s.Models {
		models[k] = v.Clone()
	}
	return &ModelDefaultsSnapshot{
		Generation:       s.Generation,
		DefaultProfileID: s.DefaultProfileID,
		Profiles:         profiles,
		Models:           models,
	}
}

// EntryReasoningEfforts extracts normalized reasoningEfforts from a catalog model entry (omitted -> []).
func EntryReasoningEfforts(entry map[string]any) []string {
	if entry == nil {
		return []string{}
	}
	raw, exists := entry["reasoningEfforts"]
	if !exists || raw == nil {
		return []string{}
	}
	switch list := raw.(type) {
	case []string:
		if len(list) == 0 {
			return []string{}
		}
		return slices.Clone(list)
	case []any:
		out := make([]string, 0, len(list))
		for _, item := range list {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	default:
		return []string{}
	}
}

// EntryInputModalities extracts normalized inputModalities from a catalog model entry (omitted -> ["text"]).
func EntryInputModalities(entry map[string]any) []string {
	if entry == nil {
		return []string{"text"}
	}
	raw, exists := entry["inputModalities"]
	if !exists || raw == nil {
		return []string{"text"}
	}
	var out []string
	switch list := raw.(type) {
	case []string:
		out = slices.Clone(list)
	case []any:
		out = make([]string, 0, len(list))
		for _, item := range list {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
	}
	if len(out) == 0 {
		return []string{"text"}
	}
	return out
}

// ResolveFallbackEffort implements the exact 3-tier built-in fallback effort rule for
// (profile, targetEntry):
//  1. If profile.Models.DefaultEffort is non-empty AND in targetEntry.reasoningEfforts -> return it.
//  2. Else if len(targetEntry.reasoningEfforts) == 1 -> return that sole tier.
//  3. Else (0 or >1 tiers without a valid configured default) -> return nil (omit effort on wire).
//
// Strictly scoped to built-in binding_fallback and ProfileModelDefaults.FallbackEffort observation;
// NEVER alters initial conversation birth when defaultEffort is unset or explicit model-switch
// omitted-effort semantics.
func ResolveFallbackEffort(profile *definitions.ProfileDefinition, entry map[string]any) *string {
	supported := EntryReasoningEfforts(entry)
	return resolveFallbackEffortFromSupported(profile, supported)
}

func resolveFallbackEffortFromSupported(profile *definitions.ProfileDefinition, supported []string) *string {
	if profile != nil && profile.Models.DefaultEffort != "" {
		if slices.Contains(supported, profile.Models.DefaultEffort) {
			v := profile.Models.DefaultEffort
			return &v
		}
	}
	if len(supported) == 1 {
		v := supported[0]
		return &v
	}
	return nil
}

// BuildModelDefaultsSnapshot precomputes an immutable, secret-free ModelDefaultsSnapshot once per
// HostSurfaceSnapshot generation.
func BuildModelDefaultsSnapshot(
	generation uint64,
	providers map[string]map[string]any,
	profilesMap map[string]*definitions.ProfileDefinition,
	explicitDefaultProfileID string,
	firstProfileID string,
) *ModelDefaultsSnapshot {
	models := make(map[string]ModelCapabilitySummary)
	for _, provID := range slices.Sorted(maps.Keys(providers)) {
		prov := providers[provID]
		if prov == nil {
			continue
		}
		provType := "chat-completions"
		if s, ok := prov["type"].(string); ok && s != "" {
			provType = s
		}
		for _, entry := range extractProviderModels(prov["models"]) {
			mid, _ := entry["id"].(string)
			if mid == "" {
				continue
			}
			fullKey := provID + "/" + mid
			protocol := provType
			if s, ok := entry["type"].(string); ok && s != "" {
				protocol = s
			}
			ctxTokens, _ := util.ParseSafeNonNegInt(entry["contextTokens"])
			maxOut, _ := util.ParseSafeNonNegInt(entry["maxOutputTokens"])
			models[fullKey] = ModelCapabilitySummary{
				Model:            fullKey,
				ProviderID:       provID,
				ModelID:          mid,
				Protocol:         protocol,
				ContextTokens:    ctxTokens,
				MaxOutputTokens:  maxOut,
				ReasoningEfforts: EntryReasoningEfforts(entry),
				InputModalities:  EntryInputModalities(entry),
			}
		}
	}

	profiles := make(map[string]ProfileModelDefaults, len(profilesMap))
	for _, pid := range slices.Sorted(maps.Keys(profilesMap)) {
		prof := profilesMap[pid]
		if prof == nil {
			continue
		}
		var fallbackEffort *string
		if capSummary, ok := models[prof.Models.Default]; ok {
			fallbackEffort = resolveFallbackEffortFromSupported(prof, capSummary.ReasoningEfforts)
		}
		var defaultEffort *string
		if prof.Models.DefaultEffort != "" {
			v := prof.Models.DefaultEffort
			defaultEffort = &v
		}
		var allowed []string
		if prof.Models.Allowed != nil {
			allowed = slices.Clone(prof.Models.Allowed)
		} else {
			allowed = []string{prof.Models.Default}
		}
		profiles[pid] = ProfileModelDefaults{
			ProfileID:              pid,
			DefaultModel:           prof.Models.Default,
			DefaultEffort:          defaultEffort,
			FallbackEffort:         fallbackEffort,
			DefaultMaxOutputTokens: cloneUint64Ptr(prof.Models.MaxOutputTokens),
			AllowedModels:          allowed,
		}
	}

	defaultProfileID := explicitDefaultProfileID
	if defaultProfileID == "" {
		if firstProfileID != "" {
			if _, ok := profilesMap[firstProfileID]; ok {
				defaultProfileID = firstProfileID
			}
		}
		if defaultProfileID == "" && len(profilesMap) > 0 {
			defaultProfileID = slices.Sorted(maps.Keys(profilesMap))[0]
		}
	}

	return &ModelDefaultsSnapshot{
		Generation:       generation,
		DefaultProfileID: defaultProfileID,
		Profiles:         profiles,
		Models:           models,
	}
}

func extractProviderModels(raw any) []map[string]any {
	switch list := raw.(type) {
	case []map[string]any:
		return list
	case []any:
		out := make([]map[string]any, 0, len(list))
		for _, item := range list {
			if m, ok := item.(map[string]any); ok && m != nil {
				out = append(out, m)
			}
		}
		return out
	default:
		return nil
	}
}

func cloneStringPtr(p *string) *string {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneUint64Ptr(p *uint64) *uint64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneUint32Ptr(p *uint32) *uint32 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneIntPtr(p *int) *int {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneFloat64Ptr(p *float64) *float64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneBoolPtr(p *bool) *bool {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func entryMaxOutputTokens(entry map[string]any) uint64 {
	if entry == nil {
		return 4096
	}
	n, ok := util.ParseSafeNonNegInt(entry["maxOutputTokens"])
	if !ok || n < 1 {
		return 4096
	}
	return n
}

func profileDefaultModelOrEmpty(p *definitions.ProfileDefinition) string {
	if p == nil {
		return ""
	}
	return cmp.Or(p.Models.Default, "")
}
