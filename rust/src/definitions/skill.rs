//! Declarative Agent Skills definitions, unified ASCII `SKILL_ID` / `SKILL_PATTERN` validators,
//! and independent `agentskills.io` parser / discovery result types (Layer 1).

use std::collections::BTreeMap;
use std::path::PathBuf;

/// Maximum UTF-8 byte length of a unified Solaris `SKILL_ID`.
pub const MAX_SKILL_ID_BYTES: usize = 128;
/// Maximum `/`-separated segment count of a `SKILL_ID`.
pub const MAX_SKILL_ID_SEGMENTS: usize = 8;
/// Maximum byte length of a single `SKILL_ID` segment.
pub const MAX_SKILL_SEGMENT_BYTES: usize = 64;
/// Maximum UTF-8 byte length of a single registered skill Markdown body (2 MiB).
pub const MAX_SKILL_BODY_BYTES: usize = 2 * 1024 * 1024;
/// Minimum inline receipt threshold for built-in `load_skill({ id })` (`32 KiB`).
pub const SKILL_INLINE_RECEIPT_BYTES: usize = 32_768;
/// Default token budget for inline `<available_skills>` disclosure (`None` = unlimited).
pub const DEFAULT_CATALOG_BUDGET_TOKENS: usize = 2048;
/// Default maximum bundled resource files enumerated per skill directory.
pub const DEFAULT_MAX_RESOURCES_PER_SKILL: usize = 128;
/// Default maximum directory nesting depth for [`crate::discover_skills`].
pub const DEFAULT_DISCOVER_MAX_DEPTH: usize = 6;
/// Default maximum directory visits across all roots for [`crate::discover_skills`].
pub const DEFAULT_DISCOVER_MAX_DIRECTORIES: usize = 2000;
/// Default directory names skipped during skill discovery and resource enumeration.
pub const DEFAULT_SKILL_IGNORE_DIRS: [&str; 5] = [
    ".git",
    "node_modules",
    "__pycache__",
    ".venv",
    "target",
];

/// Validate a unified Solaris ASCII `SKILL_ID`:
/// 1–8 `/`-separated segments, total UTF-8 length `1..=128`, each segment matching
/// `^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$` (forbids `.`, `..`, leading/trailing `/`, `//`, `\`, `*`, control chars).
pub fn is_valid_skill_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    if bytes.is_empty() || bytes.len() > MAX_SKILL_ID_BYTES {
        return false;
    }
    let mut seg_count = 0usize;
    for seg in id.split('/') {
        seg_count += 1;
        if seg_count > MAX_SKILL_ID_SEGMENTS {
            return false;
        }
        let sb = seg.as_bytes();
        if sb.is_empty() || sb.len() > MAX_SKILL_SEGMENT_BYTES {
            return false;
        }
        if !sb[0].is_ascii_alphanumeric() {
            return false;
        }
        if !sb
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(*b, b'_' | b'.' | b'-'))
        {
            return false;
        }
    }
    seg_count >= 1
}

/// Validate a `Profile.knowledge.allowed_skills` pattern (`SKILL_PATTERN`):
/// `"*"`, an exact valid `SKILL_ID`, or a single trailing `"*"` (`domain/*`, `domain-*`).
pub fn is_valid_skill_pattern(pattern: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    if !pattern.contains('*') {
        return is_valid_skill_id(pattern);
    }
    let Some(prefix) = pattern.strip_suffix('*') else {
        return false;
    };
    if prefix.is_empty() || prefix.len() > MAX_SKILL_ID_BYTES || prefix.contains('*') {
        return false;
    }
    if let Some(dir_prefix) = prefix.strip_suffix('/') {
        is_valid_skill_id(dir_prefix)
    } else {
        is_valid_skill_id(prefix)
    }
}

/// Match a validated `SKILL_PATTERN` against a `SKILL_ID`.
pub fn match_skill_pattern(pattern: &str, skill_id: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    if let Some(prefix) = pattern.strip_suffix('*') {
        return skill_id.starts_with(prefix);
    }
    pattern == skill_id
}

/// Validate a safe relative POSIX resource path attached to a skill.
pub fn is_valid_skill_resource_path(path: &str) -> bool {
    if path.is_empty() || path.len() > 256 {
        return false;
    }
    if path.starts_with('/') || path.ends_with('/') || path.contains('\\') || path.contains('\0') {
        return false;
    }
    if path.chars().any(|c| {
        let code = c as u32;
        code < 0x20 || code == 0x7f || (0x80..=0x9f).contains(&code)
    }) {
        return false;
    }
    for seg in path.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." {
            return false;
        }
    }
    true
}

/// Classification of a bundled resource file inside an `agentskills.io` skill directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SkillResourceKind {
    Script,
    Reference,
    Asset,
    Other,
}

impl SkillResourceKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Script => "script",
            Self::Reference => "reference",
            Self::Asset => "asset",
            Self::Other => "other",
        }
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        match s {
            "script" => Some(Self::Script),
            "reference" => Some(Self::Reference),
            "asset" => Some(Self::Asset),
            "other" => Some(Self::Other),
            _ => None,
        }
    }
}

/// Relative POSIX metadata for a bundled file in a skill directory (file contents are never read).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SkillResourceEntry {
    pub path: String,
    pub kind: SkillResourceKind,
    pub bytes: u64,
}

/// Pure-data skill definition registered on `AgentServerOptions::skills` or `UpdateSurfacePatch::skills`.
/// Contains zero host filesystem paths.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SkillDefinition {
    pub id: String,
    pub name: Option<String>,
    pub description: String,
    pub when_to_use: Option<String>,
    pub body: String,
    pub license: Option<String>,
    pub compatibility: Option<String>,
    pub metadata: BTreeMap<String, String>,
    pub allowed_tools: Vec<String>,
    pub resources: Vec<SkillResourceEntry>,
}

impl SkillDefinition {
    pub fn new(
        id: impl Into<String>,
        description: impl Into<String>,
        body: impl Into<String>,
    ) -> Self {
        Self {
            id: id.into(),
            name: None,
            description: description.into(),
            when_to_use: None,
            body: body.into(),
            license: None,
            compatibility: None,
            metadata: BTreeMap::new(),
            allowed_tools: Vec::new(),
            resources: Vec::new(),
        }
    }

    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    pub fn with_when_to_use(mut self, when_to_use: impl Into<String>) -> Self {
        self.when_to_use = Some(when_to_use.into());
        self
    }

    pub fn with_license(mut self, license: impl Into<String>) -> Self {
        self.license = Some(license.into());
        self
    }

    pub fn with_compatibility(mut self, compatibility: impl Into<String>) -> Self {
        self.compatibility = Some(compatibility.into());
        self
    }

    pub fn with_metadata(mut self, metadata: BTreeMap<String, String>) -> Self {
        self.metadata = metadata;
        self
    }

    pub fn with_allowed_tools(mut self, allowed_tools: Vec<String>) -> Self {
        self.allowed_tools = allowed_tools;
        self
    }

    pub fn with_resources(mut self, resources: Vec<SkillResourceEntry>) -> Self {
        self.resources = resources;
        self
    }
}

/// Read-only server-level skill metadata returned by `AgentServer::list_skills` (omits body & host paths).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SkillSummary {
    pub id: String,
    pub name: String,
    pub description: String,
    pub when_to_use: Option<String>,
    pub sha256: String,
    pub bytes: usize,
    pub license: Option<String>,
    pub compatibility: Option<String>,
    pub metadata: BTreeMap<String, String>,
    pub allowed_tools: Vec<String>,
    pub resources: Vec<SkillResourceEntry>,
}

/// Disclosure strategy for on-demand skills on a `Profile`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum SkillDisclosureMode {
    /// Inline full `<available_skills>` when within `catalog_budget_tokens` (or unlimited);
    /// otherwise emit non-silent `<available_skills mode="search" total="N">` namespace summary + `search_skills`.
    #[default]
    Auto,
    /// Always inline full `<available_skills>` and mount `load_skill` (without `search_skills`).
    Inline,
    /// Always emit `<available_skills mode="search" total="N">` namespace summary and mount both `search_skills` and `load_skill`.
    SearchOnly,
}

impl SkillDisclosureMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Inline => "inline",
            Self::SearchOnly => "search_only",
        }
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        match s {
            "auto" => Some(Self::Auto),
            "inline" => Some(Self::Inline),
            "search_only" => Some(Self::SearchOnly),
            _ => None,
        }
    }
}

/// Severity of a structured diagnostic returned by `parse_skill_markdown`, `parse_skill_dir`, or `discover_skills`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SkillDiagnosticSeverity {
    Warning,
    Error,
}

impl SkillDiagnosticSeverity {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Warning => "warning",
            Self::Error => "error",
        }
    }
}

/// Structured diagnostic emitted during `agentskills.io` parsing or directory discovery.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SkillDiscoveryDiagnostic {
    pub severity: SkillDiagnosticSeverity,
    pub code: String,
    pub message: String,
    pub path: Option<String>,
    pub skill_id: Option<String>,
}

/// Validation strictness for `agentskills.io` frontmatter & directory parsing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum SkillValidationMode {
    /// Emit warnings for minor spec deviations and continue loading (default).
    #[default]
    Lenient,
    /// Treat any `agentskills.io` spec deviation (including unknown frontmatter keys) as an error.
    Strict,
}

/// Strategy for deriving a `SKILL_ID` from a discovered skill directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum SkillIdStrategy {
    /// Relative POSIX directory path from the root directory (default).
    #[default]
    RelativePath,
    /// Frontmatter `name` field.
    Name,
}

/// Duplicate `SKILL_ID` resolution policy across multiple discovery roots.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum SkillDuplicatePolicy {
    /// Keep the first discovered skill and emit a `duplicate-skill-id` warning (default).
    #[default]
    FirstWins,
    /// Overwrite with the later discovered skill and emit a `duplicate-skill-id` warning.
    LastWins,
    /// Emit a `duplicate-skill-id` error and omit the ambiguous skill ID.
    Error,
}

/// Options for [`crate::parse_skill_markdown`] and [`crate::parse_skill_dir`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParseSkillOptions {
    pub validation: SkillValidationMode,
    pub max_resources_per_skill: usize,
}

impl Default for ParseSkillOptions {
    fn default() -> Self {
        Self {
            validation: SkillValidationMode::Lenient,
            max_resources_per_skill: DEFAULT_MAX_RESOURCES_PER_SKILL,
        }
    }
}

/// Options for [`crate::discover_skills`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiscoverSkillsOptions {
    pub id_strategy: SkillIdStrategy,
    pub id_prefix: Option<String>,
    pub on_duplicate: SkillDuplicatePolicy,
    pub validation: SkillValidationMode,
    pub max_depth: usize,
    pub max_directories: usize,
    pub max_resources_per_skill: usize,
    pub ignore_dirs: Vec<String>,
}

impl Default for DiscoverSkillsOptions {
    fn default() -> Self {
        Self {
            id_strategy: SkillIdStrategy::RelativePath,
            id_prefix: None,
            on_duplicate: SkillDuplicatePolicy::FirstWins,
            validation: SkillValidationMode::Lenient,
            max_depth: DEFAULT_DISCOVER_MAX_DEPTH,
            max_directories: DEFAULT_DISCOVER_MAX_DIRECTORIES,
            max_resources_per_skill: DEFAULT_MAX_RESOURCES_PER_SKILL,
            ignore_dirs: DEFAULT_SKILL_IGNORE_DIRS
                .iter()
                .map(|s| (*s).to_owned())
                .collect(),
        }
    }
}

/// Pure parsed Markdown representation returned by [`crate::parse_skill_markdown`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedSkill {
    pub name: Option<String>,
    pub description: String,
    pub body: String,
    pub license: Option<String>,
    pub compatibility: Option<String>,
    pub metadata: BTreeMap<String, String>,
    pub allowed_tools: Vec<String>,
}

/// Output of [`crate::parse_skill_markdown`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SkillMarkdownParseResult {
    pub skill: Option<ParsedSkill>,
    pub diagnostics: Vec<SkillDiscoveryDiagnostic>,
}

/// Skill discovered from disk by [`crate::parse_skill_dir`] or [`crate::discover_skills`].
/// Carries host-only filesystem paths (`root_dir`, `skill_dir`, `file_path`) that are stripped
/// when converting into [`SkillDefinition`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiscoveredSkill {
    pub id: String,
    pub name: String,
    pub description: String,
    pub body: String,
    pub sha256: String,
    pub license: Option<String>,
    pub compatibility: Option<String>,
    pub metadata: BTreeMap<String, String>,
    pub allowed_tools: Vec<String>,
    pub resources: Vec<SkillResourceEntry>,
    pub resources_truncated: bool,
    pub root_dir: PathBuf,
    pub skill_dir: PathBuf,
    pub file_path: PathBuf,
}

impl DiscoveredSkill {
    /// Convert to a host-path-free [`SkillDefinition`] suitable for `AgentServerOptions::skills`.
    pub fn to_definition(&self) -> SkillDefinition {
        SkillDefinition {
            id: self.id.clone(),
            name: Some(self.name.clone()),
            description: self.description.clone(),
            when_to_use: None,
            body: self.body.clone(),
            license: self.license.clone(),
            compatibility: self.compatibility.clone(),
            metadata: self.metadata.clone(),
            allowed_tools: self.allowed_tools.clone(),
            resources: self.resources.clone(),
        }
    }
}

impl From<DiscoveredSkill> for SkillDefinition {
    fn from(s: DiscoveredSkill) -> Self {
        Self {
            id: s.id,
            name: Some(s.name),
            description: s.description,
            when_to_use: None,
            body: s.body,
            license: s.license,
            compatibility: s.compatibility,
            metadata: s.metadata,
            allowed_tools: s.allowed_tools,
            resources: s.resources,
        }
    }
}

/// Output of [`crate::parse_skill_dir`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SkillDirParseResult {
    pub skill: Option<DiscoveredSkill>,
    pub diagnostics: Vec<SkillDiscoveryDiagnostic>,
}

/// Output of [`crate::discover_skills`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SkillDiscoveryResult {
    pub skills: Vec<DiscoveredSkill>,
    pub diagnostics: Vec<SkillDiscoveryDiagnostic>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skill_id_and_pattern_validation_rules() {
        for ok in [
            "jvm",
            "domain/jvm",
            "core/v1.2_beta-3",
            "a/b/c/d/e/f/g/h",
            "A0/b1",
        ] {
            assert!(is_valid_skill_id(ok), "expected valid skill id: {ok}");
        }
        for bad in [
            "",
            "/leading",
            "trailing/",
            "double//slash",
            ".",
            "..",
            "a/../b",
            "a/./b",
            "back\\slash",
            "wild*",
            "has space",
            "non-ascii/技能",
            "a/b/c/d/e/f/g/h/i", // 9 segments
            ".hidden",
            "-dash-start",
            "_under-start",
        ] {
            assert!(!is_valid_skill_id(bad), "expected invalid skill id: {bad}");
        }
        assert!(!is_valid_skill_id(&"a".repeat(129)));
        assert!(!is_valid_skill_id(&"a".repeat(65)));
        assert!(is_valid_skill_id(&format!("{}/{}", "a".repeat(64), "b".repeat(63))));

        for ok_pat in ["*", "domain/jvm", "domain/*", "domain-*", "a/b/*"] {
            assert!(
                is_valid_skill_pattern(ok_pat),
                "expected valid pattern: {ok_pat}"
            );
        }
        for bad_pat in [
            "",
            "**",
            "domain/*/card",
            "*domain",
            "domain/**",
            "../secret",
            "/domain/*",
            "domain//*",
        ] {
            assert!(
                !is_valid_skill_pattern(bad_pat),
                "expected invalid pattern: {bad_pat}"
            );
        }

        assert!(match_skill_pattern("*", "anything/here"));
        assert!(match_skill_pattern("domain/*", "domain/jvm"));
        assert!(!match_skill_pattern("domain/*", "domain-x"));
        assert!(match_skill_pattern("domain-*", "domain-x"));
        assert!(match_skill_pattern("domain/jvm", "domain/jvm"));
        assert!(!match_skill_pattern("domain/jvm", "domain/jvm2"));
    }
}
