package definitions

import (
	"maps"
	"slices"
	"strings"
)

// Skill constants aligned across TypeScript, Python, Rust, and Go.
const (
	MaxSkillIDBytes                 = 128
	MaxSkillIDSegments              = 8
	MaxSkillSegmentBytes            = 64
	MaxSkillBodyBytes               = 2 * 1024 * 1024 // 2 MiB
	SkillInlineReceiptBytes         = 32_768          // 32 KiB
	DefaultSkillCatalogBudgetTokens = 2_048
	DefaultMaxResourcesPerSkill     = 128
	DefaultDiscoverMaxDepth         = 6
	DefaultDiscoverMaxDirectories   = 2_000
)

// DefaultSkillIgnoreDirs are directory names skipped during skill discovery and resource enumeration.
var DefaultSkillIgnoreDirs = []string{
	".git",
	"node_modules",
	"__pycache__",
	".venv",
	"target",
}

// IsValidSkillID validates a unified Solaris ASCII SKILL_ID:
// 1–8 `/`-separated segments, total UTF-8 length 1..=128, each segment matching
// `^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`.
func IsValidSkillID(id string) bool {
	if len(id) == 0 || len(id) > MaxSkillIDBytes {
		return false
	}
	segCount := 0
	for seg := range strings.SplitSeq(id, "/") {
		segCount++
		if segCount > MaxSkillIDSegments {
			return false
		}
		if len(seg) == 0 || len(seg) > MaxSkillSegmentBytes {
			return false
		}
		if !isSkillAlphaNum(seg[0]) {
			return false
		}
		for i := 1; i < len(seg); i++ {
			b := seg[i]
			if !isSkillAlphaNum(b) && b != '_' && b != '.' && b != '-' {
				return false
			}
		}
	}
	return segCount >= 1
}

// IsValidSkillPattern validates a `Profile.Knowledge.AllowedSkills` pattern:
// "*", an exact valid SKILL_ID, or a single trailing "*" (`domain/*`, `domain-*`).
func IsValidSkillPattern(pattern string) bool {
	if pattern == "*" {
		return true
	}
	if !strings.Contains(pattern, "*") {
		return IsValidSkillID(pattern)
	}
	prefix, ok := strings.CutSuffix(pattern, "*")
	if !ok || prefix == "" || len(prefix) > MaxSkillIDBytes || strings.Contains(prefix, "*") {
		return false
	}
	if dirPrefix, hasSlash := strings.CutSuffix(prefix, "/"); hasSlash {
		return IsValidSkillID(dirPrefix)
	}
	return IsValidSkillID(prefix)
}

// IsValidSkillPrefixFilter validates a listSkills / search_skills prefix filter
// (optional single trailing `/`, max 128 UTF-8 bytes overall, body must satisfy IsValidSkillID).
func IsValidSkillPrefixFilter(prefix string) bool {
	if len(prefix) == 0 || len(prefix) > MaxSkillIDBytes {
		return false
	}
	body := strings.TrimSuffix(prefix, "/")
	return IsValidSkillID(body)
}

// MatchSkillPattern matches a validated SKILL_PATTERN against a SKILL_ID.
func MatchSkillPattern(pattern, skillID string) bool {
	if pattern == "*" {
		return true
	}
	if prefix, ok := strings.CutSuffix(pattern, "*"); ok {
		return strings.HasPrefix(skillID, prefix)
	}
	return pattern == skillID
}

// IsValidSkillResourcePath validates a safe relative POSIX resource path attached to a skill.
func IsValidSkillResourcePath(p string) bool {
	if len(p) == 0 || len(p) > 256 {
		return false
	}
	if strings.HasPrefix(p, "/") || strings.HasSuffix(p, "/") || strings.Contains(p, "\\") || strings.ContainsRune(p, 0) {
		return false
	}
	for _, r := range p {
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) {
			return false
		}
	}
	for seg := range strings.SplitSeq(p, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
	}
	return true
}

func isSkillAlphaNum(b byte) bool {
	return (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9')
}

// SkillDisclosureMode controls on-demand skill disclosure on a Profile.
type SkillDisclosureMode string

const (
	SkillDisclosureAuto       SkillDisclosureMode = "auto"
	SkillDisclosureInline     SkillDisclosureMode = "inline"
	SkillDisclosureSearchOnly SkillDisclosureMode = "search_only"
)

// IsValid reports whether m is a valid SkillDisclosureMode.
func (m SkillDisclosureMode) IsValid() bool {
	return m == SkillDisclosureAuto || m == SkillDisclosureInline || m == SkillDisclosureSearchOnly
}

// SkillResourceKind classifies a bundled resource file in an agentskills.io skill directory.
type SkillResourceKind string

const (
	SkillResourceScript    SkillResourceKind = "script"
	SkillResourceReference SkillResourceKind = "reference"
	SkillResourceAsset     SkillResourceKind = "asset"
	SkillResourceOther     SkillResourceKind = "other"
)

// IsValid reports whether k is a valid SkillResourceKind.
func (k SkillResourceKind) IsValid() bool {
	switch k {
	case SkillResourceScript, SkillResourceReference, SkillResourceAsset, SkillResourceOther:
		return true
	default:
		return false
	}
}

// SkillResourceEntry holds relative POSIX metadata for one bundled file in a skill directory.
type SkillResourceEntry struct {
	Path  string            `json:"path"`
	Kind  SkillResourceKind `json:"kind"`
	Bytes uint64            `json:"bytes"`
}

// SkillDefinition is a pure-data skill definition carrying zero host filesystem paths.
type SkillDefinition struct {
	ID            string               `json:"id"`
	Name          string               `json:"name,omitempty"`
	Description   string               `json:"description"`
	WhenToUse     string               `json:"whenToUse,omitempty"`
	Body          string               `json:"body"`
	License       string               `json:"license,omitempty"`
	Compatibility string               `json:"compatibility,omitempty"`
	Metadata      map[string]string    `json:"metadata,omitempty"`
	AllowedTools  []string             `json:"allowedTools,omitempty"`
	Resources     []SkillResourceEntry `json:"resources,omitempty"`
}

// SkillSummary is read-only server-level skill metadata returned by AgentServer.ListSkills.
type SkillSummary struct {
	ID            string               `json:"id"`
	Name          string               `json:"name"`
	Description   string               `json:"description"`
	WhenToUse     string               `json:"whenToUse,omitempty"`
	SHA256        string               `json:"sha256"`
	Bytes         int                  `json:"bytes"`
	License       string               `json:"license,omitempty"`
	Compatibility string               `json:"compatibility,omitempty"`
	Metadata      map[string]string    `json:"metadata,omitempty"`
	AllowedTools  []string             `json:"allowedTools,omitempty"`
	Resources     []SkillResourceEntry `json:"resources,omitempty"`
}

// SkillDiagnosticSeverity classifies diagnostics emitted by skill parsing/discovery.
type SkillDiagnosticSeverity string

const (
	SkillDiagnosticWarning SkillDiagnosticSeverity = "warning"
	SkillDiagnosticError   SkillDiagnosticSeverity = "error"
)

// SkillDiscoveryDiagnostic is a structured diagnostic emitted during skill parsing or discovery.
type SkillDiscoveryDiagnostic struct {
	Severity SkillDiagnosticSeverity `json:"severity"`
	Code     string                  `json:"code"`
	Message  string                  `json:"message"`
	Path     string                  `json:"path,omitempty"`
	SkillID  string                  `json:"skillId,omitempty"`
}

// SkillValidationMode controls strictness of agentskills.io frontmatter and directory validation.
type SkillValidationMode string

const (
	SkillValidationLenient SkillValidationMode = "lenient"
	SkillValidationStrict  SkillValidationMode = "strict"
)

// SkillIDStrategy controls how DiscoverSkills derives SKILL_IDs from discovered directories.
type SkillIDStrategy string

const (
	SkillIDStrategyRelativePath SkillIDStrategy = "relative_path"
	SkillIDStrategyName         SkillIDStrategy = "name"
)

// SkillDuplicatePolicy resolves colliding SKILL_IDs across discovery roots.
type SkillDuplicatePolicy string

const (
	SkillDuplicateFirstWins SkillDuplicatePolicy = "first_wins"
	SkillDuplicateLastWins  SkillDuplicatePolicy = "last_wins"
	SkillDuplicateError     SkillDuplicatePolicy = "error"
)

// ParseSkillOptions configures ParseSkillMarkdown and ParseSkillDir.
type ParseSkillOptions struct {
	Validation           SkillValidationMode
	MaxResourcesPerSkill int
}

// DiscoverSkillsOptions configures DiscoverSkills.
type DiscoverSkillsOptions struct {
	IDStrategy           SkillIDStrategy
	IDPrefix             string
	OnDuplicate          SkillDuplicatePolicy
	Validation           SkillValidationMode
	MaxDepth             int
	MaxDirectories       int
	MaxResourcesPerSkill int
	IgnoreDirs           []string
}

// ParsedSkill is the pure parsed Markdown representation returned by ParseSkillMarkdown.
type ParsedSkill struct {
	Name          string
	Description   string
	Body          string
	License       string
	Compatibility string
	Metadata      map[string]string
	AllowedTools  []string
}

// SkillMarkdownParseResult is returned by ParseSkillMarkdown.
type SkillMarkdownParseResult struct {
	Skill       *ParsedSkill
	Diagnostics []SkillDiscoveryDiagnostic
}

// DiscoveredSkill is a skill parsed from disk carrying host-only paths stripped by ToDefinition().
type DiscoveredSkill struct {
	ID                 string
	Name               string
	Description        string
	Body               string
	SHA256             string
	License            string
	Compatibility      string
	Metadata           map[string]string
	AllowedTools       []string
	Resources          []SkillResourceEntry
	ResourcesTruncated bool
	RootDir            string
	SkillDir           string
	FilePath           string
}

// ToDefinition converts d into a host-path-free SkillDefinition suitable for server registration.
func (d DiscoveredSkill) ToDefinition() SkillDefinition {
	return SkillDefinition{
		ID:            d.ID,
		Name:          d.Name,
		Description:   d.Description,
		Body:          d.Body,
		License:       d.License,
		Compatibility: d.Compatibility,
		Metadata:      maps.Clone(d.Metadata),
		AllowedTools:  slices.Clone(d.AllowedTools),
		Resources:     slices.Clone(d.Resources),
	}
}

// SkillDirParseResult is returned by ParseSkillDir.
type SkillDirParseResult struct {
	Skill       *DiscoveredSkill
	Diagnostics []SkillDiscoveryDiagnostic
}

// SkillDiscoveryResult is returned by DiscoverSkills.
type SkillDiscoveryResult struct {
	Skills      []DiscoveredSkill
	Diagnostics []SkillDiscoveryDiagnostic
}
