package surface

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/internal/errors"
	"github.com/LordCasser/solaris-agent/go/internal/util"
)

const (
	// DefaultSearchSkillsLimit is the default max matches returned by search_skills.
	DefaultSearchSkillsLimit = 16
	// MaxSearchSkillsLimit is the upper bound on matches returned by search_skills.
	MaxSearchSkillsLimit = 50
)

// NormalizedSkill is a validated, host-path-free skill registered inside HostSurfaceSnapshot.
type NormalizedSkill struct {
	ID            string
	Name          string
	Description   string
	WhenToUse     string
	Body          string
	SHA256        string
	Bytes         int
	License       string
	Compatibility string
	Metadata      map[string]string
	AllowedTools  []string
	Resources     []definitions.SkillResourceEntry
}

// ToDefinition returns an independent pure-data SkillDefinition copy.
func (ns *NormalizedSkill) ToDefinition() definitions.SkillDefinition {
	if ns == nil {
		return definitions.SkillDefinition{}
	}
	return definitions.SkillDefinition{
		ID:            ns.ID,
		Name:          ns.Name,
		Description:   ns.Description,
		WhenToUse:     ns.WhenToUse,
		Body:          ns.Body,
		License:       ns.License,
		Compatibility: ns.Compatibility,
		Metadata:      maps.Clone(ns.Metadata),
		AllowedTools:  slices.Clone(ns.AllowedTools),
		Resources:     slices.Clone(ns.Resources),
	}
}

// ToSummary returns a read-only SkillSummary (omitting body, zero host paths).
func (ns *NormalizedSkill) ToSummary() definitions.SkillSummary {
	if ns == nil {
		return definitions.SkillSummary{}
	}
	return definitions.SkillSummary{
		ID:            ns.ID,
		Name:          ns.Name,
		Description:   ns.Description,
		WhenToUse:     ns.WhenToUse,
		SHA256:        ns.SHA256,
		Bytes:         ns.Bytes,
		License:       ns.License,
		Compatibility: ns.Compatibility,
		Metadata:      maps.Clone(ns.Metadata),
		AllowedTools:  slices.Clone(ns.AllowedTools),
		Resources:     slices.Clone(ns.Resources),
	}
}

// Clone returns an independent deep copy of ns.
func (ns *NormalizedSkill) Clone() *NormalizedSkill {
	if ns == nil {
		return nil
	}
	cp := *ns
	cp.Metadata = maps.Clone(ns.Metadata)
	cp.AllowedTools = slices.Clone(ns.AllowedTools)
	cp.Resources = slices.Clone(ns.Resources)
	return &cp
}

// CanonicalSkillDescriptor returns the pure canonical declaration map for one normalized skill
// (used by HostSurfaceSnapshot diffing and skills_changed event calculation).
func CanonicalSkillDescriptor(ns *NormalizedSkill) map[string]any {
	if ns == nil {
		return map[string]any{}
	}
	resources := make([]any, len(ns.Resources))
	for i, r := range ns.Resources {
		resources[i] = map[string]any{
			"path":  r.Path,
			"kind":  string(r.Kind),
			"bytes": r.Bytes,
		}
	}
	meta := make(map[string]string, len(ns.Metadata))
	maps.Copy(meta, ns.Metadata)
	allowedTools := ns.AllowedTools
	if allowedTools == nil {
		allowedTools = []string{}
	} else {
		allowedTools = slices.Clone(allowedTools)
	}
	var whenToUse any
	if ns.WhenToUse != "" {
		whenToUse = ns.WhenToUse
	}
	var license any
	if ns.License != "" {
		license = ns.License
	}
	var compat any
	if ns.Compatibility != "" {
		compat = ns.Compatibility
	}
	return map[string]any{
		"id":            ns.ID,
		"name":          ns.Name,
		"description":   ns.Description,
		"whenToUse":     whenToUse,
		"sha256":        ns.SHA256,
		"bytes":         ns.Bytes,
		"license":       license,
		"compatibility": compat,
		"metadata":      meta,
		"allowedTools":  allowedTools,
		"resources":     resources,
	}
}

// CanonicalDescriptorBytes serializes ns's canonical descriptor to deterministic UTF-8 JSON bytes.
func (ns *NormalizedSkill) CanonicalDescriptorBytes() []byte {
	raw, err := util.CanonicalJSONBytes(CanonicalSkillDescriptor(ns))
	if err != nil {
		return nil
	}
	return raw
}

// NormalizeSkillDefinition validates and normalizes a pure-data SkillDefinition for in-memory
// registration on HostSurfaceSnapshot or SkillLoader.
func NormalizeSkillDefinition(def definitions.SkillDefinition) (*NormalizedSkill, error) {
	if !definitions.IsValidSkillID(def.ID) {
		return nil, errors.NewService("invalid-skill", 400, "", map[string]any{
			"skillId": def.ID,
			"reason":  "invalid-skill-id",
		})
	}
	description := strings.TrimSpace(def.Description)
	if description == "" {
		return nil, errors.NewService("invalid-skill", 400, "", map[string]any{
			"skillId": def.ID,
			"field":   "description",
		})
	}
	body := strings.TrimSpace(def.Body)
	if body == "" || len(body) > definitions.MaxSkillBodyBytes {
		return nil, errors.NewService("invalid-skill", 400, "", map[string]any{
			"skillId":  def.ID,
			"field":    "body",
			"bytes":    len(body),
			"maxBytes": definitions.MaxSkillBodyBytes,
		})
	}

	name := strings.TrimSpace(def.Name)
	if name == "" {
		if idx := strings.LastIndexByte(def.ID, '/'); idx >= 0 {
			name = def.ID[idx+1:]
		} else {
			name = def.ID
		}
	}
	whenToUse := strings.TrimSpace(def.WhenToUse)
	license := strings.TrimSpace(def.License)
	compat := strings.TrimSpace(def.Compatibility)

	resByPath := make(map[string]definitions.SkillResourceEntry, len(def.Resources))
	for _, r := range def.Resources {
		if !definitions.IsValidSkillResourcePath(r.Path) || !r.Kind.IsValid() {
			return nil, errors.NewService("invalid-skill", 400, "", map[string]any{
				"skillId": def.ID,
				"field":   "resources",
				"path":    r.Path,
			})
		}
		resByPath[r.Path] = r
	}
	resPaths := slices.Sorted(maps.Keys(resByPath))
	resources := make([]definitions.SkillResourceEntry, 0, len(resPaths))
	for _, p := range resPaths {
		resources = append(resources, resByPath[p])
	}

	meta := maps.Clone(def.Metadata)
	allowedTools := slices.Clone(def.AllowedTools)

	return &NormalizedSkill{
		ID:            def.ID,
		Name:          name,
		Description:   description,
		WhenToUse:     whenToUse,
		Body:          body,
		SHA256:        util.SHA256Hex([]byte(body)),
		Bytes:         len(body),
		License:       license,
		Compatibility: compat,
		Metadata:      meta,
		AllowedTools:  allowedTools,
		Resources:     resources,
	}, nil
}

// ValidateSkillListPrefix validates an optional prefix filter for ListSkills / SkillLoader.Skills.
// Empty prefix matches all skills; non-empty prefix must satisfy IsValidSkillPrefixFilter.
func ValidateSkillListPrefix(prefix string) error {
	if prefix == "" {
		return nil
	}
	if !definitions.IsValidSkillPrefixFilter(prefix) {
		return errors.NewService("invalid-skill-id", 400, "", map[string]any{"prefix": prefix})
	}
	return nil
}

// EffectiveAllowedSkillIDs resolves the ASCII-sorted live allowed skill ID list for profile
// against serverSkills: { s.id in serverSkills | s.id in defaultSkills || matches(s.id, allowedSkills) }.
func EffectiveAllowedSkillIDs(profile *definitions.ProfileDefinition, serverSkills map[string]*NormalizedSkill) []string {
	if profile == nil || profile.Knowledge == nil || len(serverSkills) == 0 {
		return nil
	}
	allowedSet := make(map[string]struct{})
	for _, sid := range profile.Knowledge.DefaultSkills {
		if _, ok := serverSkills[sid]; ok {
			allowedSet[sid] = struct{}{}
		}
	}
	for sid := range serverSkills {
		for _, pat := range profile.Knowledge.AllowedSkills {
			if definitions.MatchSkillPattern(pat, sid) {
				allowedSet[sid] = struct{}{}
				break
			}
		}
	}
	return slices.Sorted(maps.Keys(allowedSet))
}

// EffectiveDefaultSkillIDs resolves profile.Knowledge.DefaultSkills intersected with serverSkills,
// preserving declaration order and deduplicating.
func EffectiveDefaultSkillIDs(profile *definitions.ProfileDefinition, serverSkills map[string]*NormalizedSkill) []string {
	if profile == nil || profile.Knowledge == nil || len(serverSkills) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(profile.Knowledge.DefaultSkills))
	out := make([]string, 0, len(profile.Knowledge.DefaultSkills))
	for _, sid := range profile.Knowledge.DefaultSkills {
		if _, exists := serverSkills[sid]; !exists {
			continue
		}
		if _, dup := seen[sid]; dup {
			continue
		}
		seen[sid] = struct{}{}
		out = append(out, sid)
	}
	return out
}

// ValidateExplicitSkillIDs validates an explicit list of skill IDs against serverSkills and allowedIDs,
// distinguishing `400 invalid-skill-id`, `400 skill-not-registered`, and `400 skill-not-allowed`.
func ValidateExplicitSkillIDs(
	skillIDs []string,
	serverSkills map[string]*NormalizedSkill,
	allowedIDs []string,
) ([]string, error) {
	allowedSet := make(map[string]struct{}, len(allowedIDs))
	for _, id := range allowedIDs {
		allowedSet[id] = struct{}{}
	}
	seen := make(map[string]struct{}, len(skillIDs))
	deduped := make([]string, 0, len(skillIDs))
	for _, s := range skillIDs {
		if !definitions.IsValidSkillID(s) {
			return nil, errors.NewService("invalid-skill-id", 400, "", map[string]any{"skillId": s})
		}
		if _, exists := serverSkills[s]; !exists {
			return nil, errors.NewService("skill-not-registered", 400, "", map[string]any{"skillId": s})
		}
		if _, allowed := allowedSet[s]; !allowed {
			return nil, errors.NewService("skill-not-allowed", 400, "", map[string]any{"skillId": s})
		}
		if _, dup := seen[s]; !dup {
			seen[s] = struct{}{}
			deduped = append(deduped, s)
		}
	}
	return deduped, nil
}

// ActiveSkillContent pairs a pinned skill ID with its live Markdown body for Layer 3 prompt injection.
type ActiveSkillContent struct {
	ID   string
	Body string
}

// LoadActiveSkills resolves Layer 3 pinned prefix skills strictly from loadedSkillIDs intersected
// with live serverSkills and EffectiveAllowedSkillIDs(profile, serverSkills). Zero disk I/O.
func LoadActiveSkills(
	loadedSkillIDs []string,
	profile *definitions.ProfileDefinition,
	serverSkills map[string]*NormalizedSkill,
) []ActiveSkillContent {
	if profile == nil || len(loadedSkillIDs) == 0 || len(serverSkills) == 0 {
		return nil
	}
	allowedList := EffectiveAllowedSkillIDs(profile, serverSkills)
	allowedSet := make(map[string]struct{}, len(allowedList))
	for _, id := range allowedList {
		allowedSet[id] = struct{}{}
	}
	seen := make(map[string]struct{}, len(loadedSkillIDs))
	out := make([]ActiveSkillContent, 0, len(loadedSkillIDs))
	for _, sid := range loadedSkillIDs {
		if _, dup := seen[sid]; dup {
			continue
		}
		seen[sid] = struct{}{}
		if _, ok := allowedSet[sid]; !ok {
			continue
		}
		if ns, exists := serverSkills[sid]; exists && ns != nil {
			out = append(out, ActiveSkillContent{ID: sid, Body: ns.Body})
		}
	}
	return out
}

// OnDemandEntriesForProfile returns effectiveAllowed \ loadedSkillIDs sorted by ASCII ID.
func OnDemandEntriesForProfile(
	profile *definitions.ProfileDefinition,
	loadedSkillIDs []string,
	serverSkills map[string]*NormalizedSkill,
) []*NormalizedSkill {
	allowed := EffectiveAllowedSkillIDs(profile, serverSkills)
	if len(allowed) == 0 {
		return nil
	}
	pinned := make(map[string]struct{}, len(loadedSkillIDs))
	for _, id := range loadedSkillIDs {
		pinned[id] = struct{}{}
	}
	out := make([]*NormalizedSkill, 0, len(allowed))
	for _, sid := range allowed {
		if _, isPinned := pinned[sid]; isPinned {
			continue
		}
		if ns, ok := serverSkills[sid]; ok && ns != nil {
			out = append(out, ns)
		}
	}
	return out
}

// SkillDisclosureProjection is the result of non-silent two-stage progressive disclosure.
type SkillDisclosureProjection struct {
	CatalogText       string
	HasCatalog        bool
	MountLoadSkill    bool
	MountSearchSkills bool
}

// EvaluateSkillDisclosure computes deterministic non-silent two-stage progressive skill disclosure:
//   - Empty on-demand entries -> no catalog, neither load_skill nor search_skills.
//   - Inline mode (or Auto within catalogBudgetTokens / unlimited) -> full <available_skills> + load_skill.
//   - Search mode (SearchOnly or Auto over budget) -> <available_skills mode="search" total="N">
//     with top-level namespace counts ("(root)" for flat skills) + BOTH search_skills and load_skill.
func EvaluateSkillDisclosure(
	profile *definitions.ProfileDefinition,
	loadedSkillIDs []string,
	serverSkills map[string]*NormalizedSkill,
) SkillDisclosureProjection {
	if profile == nil || profile.Knowledge == nil {
		return SkillDisclosureProjection{}
	}
	entries := OnDemandEntriesForProfile(profile, loadedSkillIDs, serverSkills)
	if len(entries) == 0 {
		return SkillDisclosureProjection{}
	}

	inlineLines := make([]string, 0, len(entries)+2)
	inlineLines = append(inlineLines, "<available_skills>")
	for _, e := range entries {
		if when := strings.TrimSpace(e.WhenToUse); when != "" {
			inlineLines = append(inlineLines, fmt.Sprintf("- %s: %s (when: %s)", e.ID, e.Description, when))
		} else {
			inlineLines = append(inlineLines, fmt.Sprintf("- %s: %s", e.ID, e.Description))
		}
	}
	inlineLines = append(inlineLines, "</available_skills>")
	inlineText := strings.Join(inlineLines, "\n")
	estTokens := (len(inlineText) + 2) / 3

	mode := cmp.Or(profile.Knowledge.Disclosure, definitions.SkillDisclosureAuto)
	budget, bounded := profile.Knowledge.EffectiveCatalogBudgetTokens()
	var useInline bool
	switch mode {
	case definitions.SkillDisclosureInline:
		useInline = true
	case definitions.SkillDisclosureSearchOnly:
		useInline = false
	default:
		useInline = !bounded || estTokens <= budget
	}

	if useInline {
		return SkillDisclosureProjection{
			CatalogText:       inlineText,
			HasCatalog:        true,
			MountLoadSkill:    true,
			MountSearchSkills: false,
		}
	}

	nsCounts := make(map[string]int)
	for _, e := range entries {
		if top, _, hasSlash := strings.Cut(e.ID, "/"); hasSlash {
			nsCounts[top+"/*"]++
		} else {
			nsCounts["(root)"]++
		}
	}
	nsKeys := slices.Sorted(maps.Keys(nsCounts))
	nsSummary := make([]string, len(nsKeys))
	for i, ns := range nsKeys {
		nsSummary[i] = fmt.Sprintf("%s (%d)", ns, nsCounts[ns])
	}
	summaryText := fmt.Sprintf(
		"<available_skills mode=\"search\" total=\"%d\">\nNamespaces: %s\nUse `search_skills` with a query (and optional `prefix`) to discover skills, then call `load_skill` with `id` to read full instructions.\n</available_skills>",
		len(entries),
		strings.Join(nsSummary, ", "),
	)
	return SkillDisclosureProjection{
		CatalogText:       summaryText,
		HasCatalog:        true,
		MountLoadSkill:    true,
		MountSearchSkills: true,
	}
}

// ValidateSkillPrefix validates the optional prefix parameter for search_skills.
func ValidateSkillPrefix(prefix string) error {
	if strings.HasPrefix(prefix, "/") || strings.Contains(prefix, "..") || strings.Contains(prefix, "\\") {
		return errors.NewService("invalid-arguments", 400, "", map[string]any{
			"field":  "prefix",
			"prefix": prefix,
		})
	}
	for i := range len(prefix) {
		if prefix[i] < 0x20 || prefix[i] == 0x7f {
			return errors.NewService("invalid-arguments", 400, "", map[string]any{
				"field":  "prefix",
				"prefix": prefix,
			})
		}
	}
	return nil
}

// SearchAllowedSkills executes search_skills({ query, prefix?, limit? }) over on-demand allowed
// skills for profile.
func SearchAllowedSkills(
	profile *definitions.ProfileDefinition,
	loadedSkillIDs []string,
	serverSkills map[string]*NormalizedSkill,
	query string,
	prefix string,
	limit int,
) (map[string]any, error) {
	qTrimmed := strings.TrimSpace(query)
	if qTrimmed == "" {
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "query"})
	}
	if prefix != "" {
		if err := ValidateSkillPrefix(prefix); err != nil {
			return nil, err
		}
	}
	if limit <= 0 {
		limit = DefaultSearchSkillsLimit
	}
	effLimit := min(max(limit, 1), MaxSearchSkillsLimit)

	entries := OnDemandEntriesForProfile(profile, loadedSkillIDs, serverSkills)
	qLower := strings.ToLower(qTrimmed)
	isWildcard := qLower == "*"
	tokens := strings.Fields(qLower)

	type scoredEntry struct {
		score int
		skill *NormalizedSkill
	}
	scored := make([]scoredEntry, 0, len(entries))
	for _, entry := range entries {
		if prefix != "" && !strings.HasPrefix(entry.ID, prefix) {
			continue
		}
		score := 0
		if isWildcard {
			score = 1
		} else {
			idLow := strings.ToLower(entry.ID)
			nameLow := strings.ToLower(entry.Name)
			descLow := strings.ToLower(entry.Description)
			whenLow := strings.ToLower(entry.WhenToUse)
			for _, tok := range tokens {
				if strings.Contains(idLow, tok) || strings.Contains(nameLow, tok) {
					score += 2
				} else if strings.Contains(descLow, tok) || strings.Contains(whenLow, tok) {
					score++
				}
			}
		}
		if score > 0 {
			scored = append(scored, scoredEntry{score: score, skill: entry})
		}
	}

	slices.SortFunc(scored, func(a, b scoredEntry) int {
		if c := cmp.Compare(b.score, a.score); c != 0 {
			return c
		}
		return cmp.Compare(a.skill.ID, b.skill.ID)
	})

	totalMatched := len(scored)
	take := min(len(scored), effLimit)
	matches := make([]any, 0, take)
	for i := range take {
		e := scored[i].skill
		item := map[string]any{
			"id":          e.ID,
			"name":        e.Name,
			"description": e.Description,
		}
		if e.WhenToUse != "" {
			item["whenToUse"] = e.WhenToUse
		}
		matches = append(matches, item)
	}

	out := map[string]any{
		"query":        qTrimmed,
		"totalMatched": totalMatched,
		"matches":      matches,
	}
	if prefix != "" {
		out["prefix"] = prefix
	}
	return out, nil
}

// VisibleSkillDescriptors maps every skill ID visible to profile to its canonical descriptor bytes.
func VisibleSkillDescriptors(
	profile *definitions.ProfileDefinition,
	serverSkills map[string]*NormalizedSkill,
) map[string][]byte {
	allowed := EffectiveAllowedSkillIDs(profile, serverSkills)
	out := make(map[string][]byte, len(allowed))
	for _, id := range allowed {
		if ns, ok := serverSkills[id]; ok && ns != nil {
			out[id] = ns.CanonicalDescriptorBytes()
		}
	}
	return out
}

// DiffSkillDescriptorMaps diffs two canonical skill descriptor maps into ASCII-sorted
// (added, updated, removed) slices.
func DiffSkillDescriptorMaps(before, after map[string][]byte) (added, updated, removed []string) {
	added = make([]string, 0)
	updated = make([]string, 0)
	removed = make([]string, 0)

	for _, id := range slices.Sorted(maps.Keys(after)) {
		afterBytes := after[id]
		beforeBytes, exists := before[id]
		if !exists {
			added = append(added, id)
		} else if !bytes.Equal(beforeBytes, afterBytes) {
			updated = append(updated, id)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(before)) {
		if _, exists := after[id]; !exists {
			removed = append(removed, id)
		}
	}
	return added, updated, removed
}
