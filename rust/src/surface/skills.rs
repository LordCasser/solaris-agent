//! Pure in-memory Agent Skills normalization, runtime permission selection,
//! non-silent two-stage progressive disclosure, `search_skills`, and canonical descriptor diffing (Layer 3).

use std::collections::{BTreeMap, BTreeSet, HashSet};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::definitions::ProfileDefinition;
use crate::definitions::skill::{
    MAX_SKILL_BODY_BYTES, SkillDefinition, SkillDisclosureMode, SkillResourceEntry, SkillSummary,
    is_valid_skill_id, is_valid_skill_resource_path, match_skill_pattern,
};
use crate::errors::{Error, Result};
use crate::util::canonical_json_bytes;

pub(crate) const DEFAULT_SEARCH_SKILLS_LIMIT: usize = 16;
pub(crate) const MAX_SEARCH_SKILLS_LIMIT: usize = 50;

/// Validated, host-path-free skill registered in `HostSurfaceSnapshot::skills`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NormalizedSkill {
    pub id: String,
    pub name: String,
    pub description: String,
    pub when_to_use: Option<String>,
    pub body: String,
    pub sha256: String,
    pub bytes: usize,
    pub license: Option<String>,
    pub compatibility: Option<String>,
    pub metadata: BTreeMap<String, String>,
    pub allowed_tools: Vec<String>,
    pub resources: Vec<SkillResourceEntry>,
}

impl NormalizedSkill {
    pub(crate) fn to_definition(&self) -> SkillDefinition {
        SkillDefinition {
            id: self.id.clone(),
            name: Some(self.name.clone()),
            description: self.description.clone(),
            when_to_use: self.when_to_use.clone(),
            body: self.body.clone(),
            license: self.license.clone(),
            compatibility: self.compatibility.clone(),
            metadata: self.metadata.clone(),
            allowed_tools: self.allowed_tools.clone(),
            resources: self.resources.clone(),
        }
    }

    pub(crate) fn to_summary(&self) -> SkillSummary {
        SkillSummary {
            id: self.id.clone(),
            name: self.name.clone(),
            description: self.description.clone(),
            when_to_use: self.when_to_use.clone(),
            sha256: self.sha256.clone(),
            bytes: self.bytes,
            license: self.license.clone(),
            compatibility: self.compatibility.clone(),
            metadata: self.metadata.clone(),
            allowed_tools: self.allowed_tools.clone(),
            resources: self.resources.clone(),
        }
    }

    pub(crate) fn to_descriptor_json(&self) -> Value {
        let resources: Vec<Value> = self
            .resources
            .iter()
            .map(|r| {
                json!({
                    "path": r.path,
                    "kind": r.kind.as_str(),
                    "bytes": r.bytes,
                })
            })
            .collect();
        json!({
            "id": self.id,
            "name": self.name,
            "description": self.description,
            "whenToUse": self.when_to_use,
            "sha256": self.sha256,
            "bytes": self.bytes,
            "license": self.license,
            "compatibility": self.compatibility,
            "metadata": self.metadata,
            "allowedTools": self.allowed_tools,
            "resources": resources,
        })
    }

    pub(crate) fn canonical_descriptor_bytes(&self) -> Vec<u8> {
        canonical_json_bytes(&self.to_descriptor_json())
    }
}

/// Validate and normalize a pure-data [`SkillDefinition`] for registration on `HostSurfaceSnapshot`.
pub(crate) fn normalize_skill_definition(def: SkillDefinition) -> Result<NormalizedSkill> {
    if !is_valid_skill_id(&def.id) {
        return Err(Error::new("invalid-skill", 400).with_details(json!({
            "skillId": def.id,
            "reason": "invalid-skill-id",
        })));
    }
    let description = def.description.trim().to_owned();
    if description.is_empty() {
        return Err(Error::new("invalid-skill", 400).with_details(json!({
            "skillId": def.id,
            "field": "description",
        })));
    }
    let body = def.body.trim().to_owned();
    if body.is_empty() || body.len() > MAX_SKILL_BODY_BYTES {
        return Err(Error::new("invalid-skill", 400).with_details(json!({
            "skillId": def.id,
            "field": "body",
            "bytes": body.len(),
            "maxBytes": MAX_SKILL_BODY_BYTES,
        })));
    }
    let name = def
        .name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| def.id.rsplit('/').next().unwrap_or(&def.id).to_owned());
    let when_to_use = def
        .when_to_use
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let license = def
        .license
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let compatibility = def
        .compatibility
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    let mut res_by_path: BTreeMap<String, SkillResourceEntry> = BTreeMap::new();
    for r in def.resources {
        if !is_valid_skill_resource_path(&r.path) {
            return Err(Error::new("invalid-skill", 400).with_details(json!({
                "skillId": def.id,
                "field": "resources",
                "path": r.path,
            })));
        }
        res_by_path.insert(r.path.clone(), r);
    }

    let bytes = body.len();
    let sha256 = format!("{:x}", Sha256::digest(body.as_bytes()));

    Ok(NormalizedSkill {
        id: def.id,
        name,
        description,
        when_to_use,
        body,
        sha256,
        bytes,
        license,
        compatibility,
        metadata: def.metadata,
        allowed_tools: def.allowed_tools,
        resources: res_by_path.into_values().collect(),
    })
}

/// Validate a listing `prefix` for `SkillLoader::skills(prefix)` and `AgentServer::list_skills(prefix)`.
/// Empty prefix matches all skills; non-empty prefix (with optional trailing `/`) must be a valid `SKILL_ID`.
pub(crate) fn validate_skill_list_prefix(prefix: &str) -> Result<()> {
    if prefix.is_empty() {
        return Ok(());
    }
    let candidate = prefix.strip_suffix('/').unwrap_or(prefix);
    if !is_valid_skill_id(candidate) {
        return Err(
            Error::new("invalid-skill-id", 400).with_details(json!({"prefix": prefix})),
        );
    }
    Ok(())
}

/// Resolve the live allowed skill ID set for `profile` against `server_skills` (ASCII codepoint order):
/// `{ s.id ∈ server_skills | s.id ∈ profile.knowledge.default_skills || matches_any(s.id, allowed_skills) }`.
pub(crate) fn effective_allowed_skill_ids(
    profile: &ProfileDefinition,
    server_skills: &BTreeMap<String, NormalizedSkill>,
) -> BTreeSet<String> {
    let Some(ref k) = profile.knowledge else {
        return BTreeSet::new();
    };
    let mut allowed = BTreeSet::new();
    for sid in &k.default_skills {
        if server_skills.contains_key(sid) {
            allowed.insert(sid.clone());
        }
    }
    for sid in server_skills.keys() {
        if k.allowed_skills
            .iter()
            .any(|pat| match_skill_pattern(pat, sid))
        {
            allowed.insert(sid.clone());
        }
    }
    allowed
}

/// Resolve the live default skill IDs for `profile` intersected with `server_skills` (preserving order, deduped).
pub(crate) fn effective_default_skill_ids(
    profile: &ProfileDefinition,
    server_skills: &BTreeMap<String, NormalizedSkill>,
) -> Vec<String> {
    let Some(ref k) = profile.knowledge else {
        return Vec::new();
    };
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for sid in &k.default_skills {
        if server_skills.contains_key(sid) && seen.insert(sid.as_str()) {
            out.push(sid.clone());
        }
    }
    out
}

/// Strictly validate an explicit list of skill IDs against `server_skills` and `allowed_ids`,
/// distinguishing `400 invalid-skill-id`, `400 skill-not-registered`, and `400 skill-not-allowed`.
pub(crate) fn validate_explicit_skill_ids(
    skill_ids: &[String],
    server_skills: &BTreeMap<String, NormalizedSkill>,
    allowed_ids: &BTreeSet<String>,
) -> Result<Vec<String>> {
    let mut seen = HashSet::new();
    let mut deduped = Vec::with_capacity(skill_ids.len());
    for s in skill_ids {
        if !is_valid_skill_id(s) {
            return Err(
                Error::new("invalid-skill-id", 400).with_details(json!({"skillId": s})),
            );
        }
        if !server_skills.contains_key(s) {
            return Err(
                Error::new("skill-not-registered", 400).with_details(json!({"skillId": s})),
            );
        }
        if !allowed_ids.contains(s) {
            return Err(
                Error::new("skill-not-allowed", 400).with_details(json!({"skillId": s})),
            );
        }
        if seen.insert(s.as_str()) {
            deduped.push(s.clone());
        }
    }
    Ok(deduped)
}

/// Load Layer 3 pinned prefix skills **SOLELY from `activeBinding.loadedSkills`** intersected with
/// `server_skills ∩ effective_allowed_skill_ids(profile, server_skills)`. Zero disk I/O;
/// removed or revoked IDs are smoothly skipped without mutating journal state.
pub(crate) fn load_active_skills(
    loaded_skill_ids: &[String],
    profile: Option<&ProfileDefinition>,
    server_skills: &BTreeMap<String, NormalizedSkill>,
) -> Vec<(String, String)> {
    let Some(prof) = profile else {
        return Vec::new();
    };
    let allowed = effective_allowed_skill_ids(prof, server_skills);
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for sid in loaded_skill_ids {
        if !seen.insert(sid.as_str()) {
            continue;
        }
        if allowed.contains(sid)
            && let Some(ns) = server_skills.get(sid)
        {
            out.push((sid.clone(), ns.body.clone()));
        }
    }
    out
}

/// Compute `onDemandEntries = effectiveAllowed \ loadedSkills` sorted by `id` ASCII codepoint order.
pub(crate) fn on_demand_entries_for_profile<'a>(
    profile: &ProfileDefinition,
    loaded_skill_ids: &[String],
    server_skills: &'a BTreeMap<String, NormalizedSkill>,
) -> Vec<&'a NormalizedSkill> {
    let allowed = effective_allowed_skill_ids(profile, server_skills);
    if allowed.is_empty() {
        return Vec::new();
    }
    let pinned: HashSet<&str> = loaded_skill_ids.iter().map(String::as_str).collect();
    allowed
        .iter()
        .filter(|sid| !pinned.contains(sid.as_str()))
        .filter_map(|sid| server_skills.get(sid))
        .collect()
}

/// Result of deterministic non-silent two-stage progressive disclosure for a conversation turn.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct SkillDisclosureProjection {
    pub catalog_text: Option<String>,
    pub mount_load_skill: bool,
    pub mount_search_skills: bool,
}

/// Non-silent two-stage progressive disclosure:
/// - Empty `onDemandEntries` -> no `<available_skills>`, neither `load_skill` nor `search_skills`.
/// - Inline (`Inline` or `Auto` within `catalog_budget_tokens` / `None` unlimited) -> full `<available_skills>` + `load_skill`.
/// - Search (`SearchOnly` or `Auto` over budget) -> `<available_skills mode="search" total="N">` with
///   top-level `/` namespace counts (`(root)` for flat skills) + BOTH `search_skills` and `load_skill` from Turn 1!
pub(crate) fn evaluate_skill_disclosure(
    profile: Option<&ProfileDefinition>,
    loaded_skill_ids: &[String],
    server_skills: &BTreeMap<String, NormalizedSkill>,
) -> SkillDisclosureProjection {
    let Some(prof) = profile else {
        return SkillDisclosureProjection::default();
    };
    let Some(ref k) = prof.knowledge else {
        return SkillDisclosureProjection::default();
    };
    let entries = on_demand_entries_for_profile(prof, loaded_skill_ids, server_skills);
    if entries.is_empty() {
        return SkillDisclosureProjection::default();
    }

    let mut inline_lines = Vec::with_capacity(entries.len() + 2);
    inline_lines.push("<available_skills>".to_owned());
    for e in &entries {
        if let Some(ref when) = e.when_to_use
            && !when.trim().is_empty()
        {
            inline_lines.push(format!("- {}: {} (when: {})", e.id, e.description, when));
        } else {
            inline_lines.push(format!("- {}: {}", e.id, e.description));
        }
    }
    inline_lines.push("</available_skills>".to_owned());
    let inline_text = inline_lines.join("\n");
    let est_tokens = inline_text.len().div_ceil(3);

    let use_inline = match k.disclosure {
        SkillDisclosureMode::Inline => true,
        SkillDisclosureMode::SearchOnly => false,
        SkillDisclosureMode::Auto => k
            .catalog_budget_tokens
            .is_none_or(|budget| est_tokens <= budget),
    };

    if use_inline {
        SkillDisclosureProjection {
            catalog_text: Some(inline_text),
            mount_load_skill: true,
            mount_search_skills: false,
        }
    } else {
        let mut ns_counts: BTreeMap<String, usize> = BTreeMap::new();
        for e in &entries {
            let ns = match e.id.split_once('/') {
                Some((top, _)) => format!("{top}/*"),
                None => "(root)".to_owned(),
            };
            *ns_counts.entry(ns).or_insert(0) += 1;
        }
        let ns_summary: Vec<String> = ns_counts
            .into_iter()
            .map(|(ns, cnt)| format!("{ns} ({cnt})"))
            .collect();
        let summary_text = format!(
            "<available_skills mode=\"search\" total=\"{}\">\nNamespaces: {}\nUse `search_skills` with a query (and optional `prefix`) to discover skills, then call `load_skill` with `id` to read full instructions.\n</available_skills>",
            entries.len(),
            ns_summary.join(", "),
        );
        SkillDisclosureProjection {
            catalog_text: Some(summary_text),
            mount_load_skill: true,
            mount_search_skills: true,
        }
    }
}

/// Validate an optional `prefix` parameter for `search_skills`.
pub(crate) fn validate_skill_prefix(prefix: &str) -> Result<()> {
    if prefix.starts_with('/')
        || prefix.contains("..")
        || prefix.contains('\\')
        || prefix.bytes().any(|b| b < 0x20 || b == 0x7f)
    {
        return Err(
            Error::new("invalid-arguments", 400)
                .with_details(json!({"field": "prefix", "prefix": prefix})),
        );
    }
    Ok(())
}

/// Execute `search_skills({ query, prefix?, limit? })` over allowed catalog entries for `profile`.
pub(crate) fn search_allowed_skills(
    profile: Option<&ProfileDefinition>,
    loaded_skill_ids: &[String],
    server_skills: &BTreeMap<String, NormalizedSkill>,
    query: &str,
    prefix: Option<&str>,
    limit: usize,
) -> Result<Value> {
    let q_trimmed = query.trim();
    if q_trimmed.is_empty() {
        return Err(
            Error::new("invalid-arguments", 400).with_details(json!({"field": "query"})),
        );
    }
    if let Some(p) = prefix {
        validate_skill_prefix(p)?;
    }
    let eff_limit = limit.clamp(1, MAX_SEARCH_SKILLS_LIMIT);
    let entries = match profile {
        Some(prof) => on_demand_entries_for_profile(prof, loaded_skill_ids, server_skills),
        None => Vec::new(),
    };

    let q_lower = q_trimmed.to_ascii_lowercase();
    let is_wildcard = q_lower == "*";
    let tokens: Vec<&str> = q_lower.split_whitespace().collect();

    let mut scored: Vec<(usize, &NormalizedSkill)> = Vec::new();
    for entry in entries {
        if let Some(p) = prefix
            && !p.is_empty()
            && !entry.id.starts_with(p)
        {
            continue;
        }
        let score = if is_wildcard {
            1
        } else {
            let id_low = entry.id.to_ascii_lowercase();
            let name_low = entry.name.to_ascii_lowercase();
            let desc_low = entry.description.to_ascii_lowercase();
            let when_low = entry
                .when_to_use
                .as_deref()
                .unwrap_or_default()
                .to_ascii_lowercase();
            let mut s = 0usize;
            for tok in &tokens {
                if id_low.contains(*tok) || name_low.contains(*tok) {
                    s += 2;
                } else if desc_low.contains(*tok) || when_low.contains(*tok) {
                    s += 1;
                }
            }
            s
        };
        if score > 0 {
            scored.push((score, entry));
        }
    }
    scored.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.id.cmp(&b.1.id)));
    let total_matched = scored.len();
    let matches: Vec<Value> = scored
        .into_iter()
        .take(eff_limit)
        .map(|(_, e)| {
            let mut item = json!({
                "id": e.id,
                "name": e.name,
                "description": e.description,
            });
            if let Some(ref w) = e.when_to_use {
                item["whenToUse"] = json!(w);
            }
            item
        })
        .collect();

    let mut out = json!({
        "query": q_trimmed,
        "totalMatched": total_matched,
        "matches": matches,
    });
    if let Some(p) = prefix
        && !p.is_empty()
    {
        out["prefix"] = json!(p);
    }
    Ok(out)
}

/// Map of `skillId -> canonicalDescriptorBytes` for every skill visible to `profile` in `server_skills`.
pub(crate) fn visible_skill_descriptors(
    profile: Option<&ProfileDefinition>,
    server_skills: &BTreeMap<String, NormalizedSkill>,
) -> BTreeMap<String, Vec<u8>> {
    let Some(prof) = profile else {
        return BTreeMap::new();
    };
    effective_allowed_skill_ids(prof, server_skills)
        .into_iter()
        .filter_map(|id| {
            server_skills
                .get(&id)
                .map(|ns| (id, ns.canonical_descriptor_bytes()))
        })
        .collect()
}

/// Diff two canonical skill descriptor maps into ASCII-sorted `(added, updated, removed)`.
pub(crate) fn diff_skill_descriptor_maps(
    before: &BTreeMap<String, Vec<u8>>,
    after: &BTreeMap<String, Vec<u8>>,
) -> (Vec<String>, Vec<String>, Vec<String>) {
    let mut added = Vec::new();
    let mut updated = Vec::new();
    let mut removed = Vec::new();
    for (id, after_bytes) in after {
        match before.get(id) {
            None => added.push(id.clone()),
            Some(before_bytes) if before_bytes != after_bytes => updated.push(id.clone()),
            Some(_) => {}
        }
    }
    for id in before.keys() {
        if !after.contains_key(id) {
            removed.push(id.clone());
        }
    }
    (added, updated, removed)
}
