//! Volume-level lockless CAS skill blob store (`<dataDir>/.skill-blobs/<sha256>.md`),
//! lightweight per-session `skills.json` v2 manifest, incremental profile materialization,
//! two-phase refresh staging, non-silent progressive disclosure, and `search_skills` (Layer 3).

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::definitions::skill::{
    DEFAULT_CATALOG_BUDGET_TOKENS, MAX_SKILL_BODY_BYTES, SkillDefinition, SkillDisclosureMode,
    SkillResourceEntry, SkillResourceKind, SkillSummary, is_valid_skill_id,
    is_valid_skill_resource_path, match_skill_pattern,
};
use crate::definitions::ProfileDefinition;
use crate::errors::{Error, Result};
use crate::storage::skill_blobs_dir_of;
use crate::util::ids::new_ref;

pub(crate) const SKILLS_MANIFEST_VERSION: u64 = 2;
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

    pub(crate) fn to_snapshot_entry(&self) -> SkillSnapshotEntry {
        SkillSnapshotEntry {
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

fn is_hex64(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Lockless, idempotent, symlink-safe CAS blob write to `<dataDir>/.skill-blobs/<sha256>.md`.
/// Never follows symlinks and never deletes shared blobs on rollback/session deletion.
pub(crate) fn write_skill_blob(data_dir: &Path, sha256: &str, body_bytes: &[u8]) -> Result<()> {
    if !is_hex64(sha256) {
        return Err(Error::new("storage-failed", 503));
    }
    let blobs_dir = skill_blobs_dir_of(data_dir);
    if let Ok(meta) = fs::symlink_metadata(&blobs_dir) {
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(Error::new("storage-failed", 503));
        }
    } else {
        fs::create_dir_all(&blobs_dir).map_err(|_| Error::new("storage-failed", 503))?;
    }

    let target = blobs_dir.join(format!("{sha256}.md"));
    // Fast path: symlink_metadata NEVER follows symlinks!
    match fs::symlink_metadata(&target) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Err(Error::new("storage-failed", 503));
            }
            if meta.len() as usize == body_bytes.len() {
                return Ok(());
            }
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(_) => return Err(Error::new("storage-failed", 503)),
    }

    let tmp_path = blobs_dir.join(format!(".tmp-{sha256}-{}", new_ref()));
    let write_res = (|| -> io::Result<()> {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)?;
        f.write_all(body_bytes)?;
        f.sync_all()?;
        Ok(())
    })();
    if write_res.is_err() {
        let _ = fs::remove_file(&tmp_path);
        return Err(Error::new("storage-failed", 503));
    }

    if let Err(_) = fs::rename(&tmp_path, &target) {
        let _ = fs::remove_file(&tmp_path);
        // Handle concurrent peer writer race (especially on Windows): verify target is a real
        // regular non-symlink file with the expected byte size.
        match fs::symlink_metadata(&target) {
            Ok(meta)
                if !meta.file_type().is_symlink()
                    && meta.is_file()
                    && meta.len() as usize == body_bytes.len() =>
            {
                return Ok(());
            }
            _ => return Err(Error::new("storage-failed", 503)),
        }
    }

    #[cfg(unix)]
    if let Ok(df) = File::open(&blobs_dir) {
        let _ = df.sync_all();
    }
    Ok(())
}

/// Strictly read and SHA-256-verify a shared skill blob from `<dataDir>/.skill-blobs/<sha256>.md`.
/// Rejects symlinks, missing files, or tampered bytes with `503 corrupt-session`.
pub(crate) fn read_skill_blob_verified(data_dir: &Path, expected_sha256: &str) -> Result<String> {
    if !is_hex64(expected_sha256) {
        return Err(Error::new("corrupt-session", 503));
    }
    let target = skill_blobs_dir_of(data_dir).join(format!("{expected_sha256}.md"));
    let meta = fs::symlink_metadata(&target).map_err(|_| Error::new("corrupt-session", 503))?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(Error::new("corrupt-session", 503));
    }
    let bytes = fs::read(&target).map_err(|_| Error::new("corrupt-session", 503))?;
    let actual = format!("{:x}", Sha256::digest(&bytes));
    if actual != expected_sha256 {
        return Err(Error::new("corrupt-session", 503));
    }
    String::from_utf8(bytes).map_err(|_| Error::new("corrupt-session", 503))
}

/// Lightweight per-skill metadata entry persisted inside `<session>/skills.json` v2 (no body).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SkillSnapshotEntry {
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

/// Per-profile materialized skill scope persisted inside `<session>/skills.json` v2.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProfileSkillSnapshot {
    pub default_skills: Vec<String>,
    pub allowed_skill_ids: Vec<String>,
    pub disclosure: SkillDisclosureMode,
    pub catalog_budget_tokens: Option<usize>,
}

/// Lightweight frozen per-session `skills.json` v2 manifest (metadata + SHA-256 pointers into `.skill-blobs/`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct LoadedSkillSnapshot {
    pub skills: BTreeMap<String, SkillSnapshotEntry>,
    pub profiles: BTreeMap<String, ProfileSkillSnapshot>,
}

impl LoadedSkillSnapshot {
    pub(crate) fn has_no_skills(&self) -> bool {
        self.skills.is_empty()
    }

    pub(crate) fn allowed_skill_set_for(&self, profile_id: &str) -> BTreeSet<String> {
        self.profiles
            .get(profile_id)
            .map(|p| p.allowed_skill_ids.iter().cloned().collect())
            .unwrap_or_default()
    }

    pub(crate) fn default_skills_for(&self, profile_id: &str) -> Vec<String> {
        self.profiles
            .get(profile_id)
            .map(|p| p.default_skills.clone())
            .unwrap_or_default()
    }

    /// Compute the intersection `self ∩ other` for mid-turn `steer`/`interrupt` directive validation.
    ///
    /// A skill may only be activated mid-turn if it is present and allowed in BOTH the turn's
    /// pinned snapshot AND the session's live snapshot, preventing mid-turn removals via
    /// `update_surface({ refresh_open_session_skills: true })` from leaving dangling skill IDs.
    pub(crate) fn intersect(&self, other: &Self) -> Self {
        let skills: BTreeMap<String, SkillSnapshotEntry> = self
            .skills
            .iter()
            .filter(|(id, _)| other.skills.contains_key(*id))
            .map(|(id, entry)| (id.clone(), entry.clone()))
            .collect();
        let mut profiles: BTreeMap<String, ProfileSkillSnapshot> = BTreeMap::new();
        for (pid, ps) in &self.profiles {
            if let Some(other_ps) = other.profiles.get(pid) {
                let other_allowed: BTreeSet<&str> = other_ps
                    .allowed_skill_ids
                    .iter()
                    .map(String::as_str)
                    .collect();
                let allowed_skill_ids: Vec<String> = ps
                    .allowed_skill_ids
                    .iter()
                    .filter(|id| other_allowed.contains(id.as_str()) && skills.contains_key(*id))
                    .cloned()
                    .collect();
                let other_defaults: BTreeSet<&str> = other_ps
                    .default_skills
                    .iter()
                    .map(String::as_str)
                    .collect();
                let default_skills: Vec<String> = ps
                    .default_skills
                    .iter()
                    .filter(|id| other_defaults.contains(id.as_str()) && skills.contains_key(*id))
                    .cloned()
                    .collect();
                profiles.insert(
                    pid.clone(),
                    ProfileSkillSnapshot {
                        default_skills,
                        allowed_skill_ids,
                        disclosure: ps.disclosure,
                        catalog_budget_tokens: ps.catalog_budget_tokens,
                    },
                );
            }
        }
        Self { skills, profiles }
    }

    pub(crate) fn to_json(&self) -> Value {
        let mut skills_obj = serde_json::Map::new();
        for (id, entry) in &self.skills {
            let mut obj = serde_json::Map::new();
            obj.insert("name".to_owned(), json!(entry.name));
            obj.insert("description".to_owned(), json!(entry.description));
            if let Some(ref w) = entry.when_to_use {
                obj.insert("whenToUse".to_owned(), json!(w));
            }
            obj.insert("sha256".to_owned(), json!(entry.sha256));
            obj.insert("bytes".to_owned(), json!(entry.bytes));
            if let Some(ref l) = entry.license {
                obj.insert("license".to_owned(), json!(l));
            }
            if let Some(ref c) = entry.compatibility {
                obj.insert("compatibility".to_owned(), json!(c));
            }
            if !entry.metadata.is_empty() {
                obj.insert("metadata".to_owned(), json!(entry.metadata));
            }
            if !entry.allowed_tools.is_empty() {
                obj.insert("allowedTools".to_owned(), json!(entry.allowed_tools));
            }
            if !entry.resources.is_empty() {
                let r_arr: Vec<Value> = entry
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
                obj.insert("resources".to_owned(), Value::Array(r_arr));
            }
            skills_obj.insert(id.clone(), Value::Object(obj));
        }

        let mut profiles_obj = serde_json::Map::new();
        for (pid, ps) in &self.profiles {
            profiles_obj.insert(
                pid.clone(),
                json!({
                    "defaultSkills": ps.default_skills,
                    "allowedSkillIds": ps.allowed_skill_ids,
                    "disclosure": ps.disclosure.as_str(),
                    "catalogBudgetTokens": ps.catalog_budget_tokens,
                }),
            );
        }

        json!({
            "version": SKILLS_MANIFEST_VERSION,
            "skills": skills_obj,
            "profiles": profiles_obj,
        })
    }

    pub(crate) fn from_json(val: &Value) -> Result<Self> {
        let obj = val
            .as_object()
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        if obj.get("version").and_then(Value::as_u64) != Some(SKILLS_MANIFEST_VERSION) {
            return Err(Error::new("corrupt-session", 503));
        }

        let skills_obj = obj
            .get("skills")
            .and_then(Value::as_object)
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        let profiles_obj = obj
            .get("profiles")
            .and_then(Value::as_object)
            .ok_or_else(|| Error::new("corrupt-session", 503))?;

        let mut skills = BTreeMap::new();
        for (id, sval) in skills_obj {
            if !is_valid_skill_id(id) {
                return Err(Error::new("corrupt-session", 503));
            }
            let sobj = sval
                .as_object()
                .ok_or_else(|| Error::new("corrupt-session", 503))?;
            let name = sobj
                .get("name")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Error::new("corrupt-session", 503))?
                .to_owned();
            let description = sobj
                .get("description")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Error::new("corrupt-session", 503))?
                .to_owned();
            let sha256 = sobj
                .get("sha256")
                .and_then(Value::as_str)
                .filter(|s| is_hex64(s))
                .ok_or_else(|| Error::new("corrupt-session", 503))?
                .to_owned();
            let bytes = sobj
                .get("bytes")
                .and_then(Value::as_u64)
                .ok_or_else(|| Error::new("corrupt-session", 503))?
                as usize;

            let parse_opt_str = |key: &str| -> Result<Option<String>> {
                match sobj.get(key) {
                    None | Some(Value::Null) => Ok(None),
                    Some(v) => v
                        .as_str()
                        .map(|s| Some(s.to_owned()))
                        .ok_or_else(|| Error::new("corrupt-session", 503)),
                }
            };
            let when_to_use = parse_opt_str("whenToUse")?;
            let license = parse_opt_str("license")?;
            let compatibility = parse_opt_str("compatibility")?;

            let mut metadata = BTreeMap::new();
            if let Some(mval) = sobj.get("metadata").filter(|v| !v.is_null()) {
                let mobj = mval
                    .as_object()
                    .ok_or_else(|| Error::new("corrupt-session", 503))?;
                for (mk, mv) in mobj {
                    let s = mv
                        .as_str()
                        .ok_or_else(|| Error::new("corrupt-session", 503))?;
                    metadata.insert(mk.clone(), s.to_owned());
                }
            }

            let mut allowed_tools = Vec::new();
            if let Some(atval) = sobj.get("allowedTools").filter(|v| !v.is_null()) {
                let arr = atval
                    .as_array()
                    .ok_or_else(|| Error::new("corrupt-session", 503))?;
                for item in arr {
                    let s = item
                        .as_str()
                        .ok_or_else(|| Error::new("corrupt-session", 503))?;
                    allowed_tools.push(s.to_owned());
                }
            }

            let mut resources = Vec::new();
            if let Some(rval) = sobj.get("resources").filter(|v| !v.is_null()) {
                let arr = rval
                    .as_array()
                    .ok_or_else(|| Error::new("corrupt-session", 503))?;
                for item in arr {
                    let robj = item
                        .as_object()
                        .ok_or_else(|| Error::new("corrupt-session", 503))?;
                    let rpath = robj
                        .get("path")
                        .and_then(Value::as_str)
                        .filter(|p| is_valid_skill_resource_path(p))
                        .ok_or_else(|| Error::new("corrupt-session", 503))?;
                    let rkind = robj
                        .get("kind")
                        .and_then(Value::as_str)
                        .and_then(SkillResourceKind::parse_str)
                        .ok_or_else(|| Error::new("corrupt-session", 503))?;
                    let rbytes = robj
                        .get("bytes")
                        .and_then(Value::as_u64)
                        .ok_or_else(|| Error::new("corrupt-session", 503))?;
                    resources.push(SkillResourceEntry {
                        path: rpath.to_owned(),
                        kind: rkind,
                        bytes: rbytes,
                    });
                }
            }

            skills.insert(
                id.clone(),
                SkillSnapshotEntry {
                    id: id.clone(),
                    name,
                    description,
                    when_to_use,
                    sha256,
                    bytes,
                    license,
                    compatibility,
                    metadata,
                    allowed_tools,
                    resources,
                },
            );
        }

        let mut profiles = BTreeMap::new();
        for (pid, pval) in profiles_obj {
            let pobj = pval
                .as_object()
                .ok_or_else(|| Error::new("corrupt-session", 503))?;
            let parse_str_list = |key: &str| -> Result<Vec<String>> {
                let arr = pobj
                    .get(key)
                    .and_then(Value::as_array)
                    .ok_or_else(|| Error::new("corrupt-session", 503))?;
                let mut out = Vec::with_capacity(arr.len());
                for item in arr {
                    let s = item
                        .as_str()
                        .ok_or_else(|| Error::new("corrupt-session", 503))?;
                    out.push(s.to_owned());
                }
                Ok(out)
            };
            let default_skills = parse_str_list("defaultSkills")?;
            let allowed_skill_ids = parse_str_list("allowedSkillIds")?;
            let disclosure = pobj
                .get("disclosure")
                .and_then(Value::as_str)
                .and_then(SkillDisclosureMode::parse_str)
                .ok_or_else(|| Error::new("corrupt-session", 503))?;
            let catalog_budget_tokens = match pobj.get("catalogBudgetTokens") {
                None | Some(Value::Null) => None,
                Some(v) => Some(
                    v.as_u64()
                        .filter(|n| *n >= 1)
                        .ok_or_else(|| Error::new("corrupt-session", 503))?
                        as usize,
                ),
            };
            profiles.insert(
                pid.clone(),
                ProfileSkillSnapshot {
                    default_skills,
                    allowed_skill_ids,
                    disclosure,
                    catalog_budget_tokens,
                },
            );
        }

        Ok(Self { skills, profiles })
    }
}

/// Resolve effective allowed skills for one profile against `server_skills` (sorted ASCII order).
pub(crate) fn resolve_profile_skill_scope(
    profile: &ProfileDefinition,
    server_skills: &BTreeMap<String, NormalizedSkill>,
) -> ProfileSkillSnapshot {
    let Some(ref k) = profile.knowledge else {
        return ProfileSkillSnapshot {
            default_skills: Vec::new(),
            allowed_skill_ids: Vec::new(),
            disclosure: SkillDisclosureMode::Auto,
            catalog_budget_tokens: Some(DEFAULT_CATALOG_BUDGET_TOKENS),
        };
    };
    let mut allowed: BTreeSet<String> = BTreeSet::new();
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
    ProfileSkillSnapshot {
        default_skills: k.default_skills.clone(),
        allowed_skill_ids: allowed.into_iter().collect(),
        disclosure: k.disclosure,
        catalog_budget_tokens: k.catalog_budget_tokens,
    }
}

/// Collect a lightweight `skills.json` v2 snapshot plus deduplicated `sha256 -> body` blobs
/// for all profiles reachable from `seed_profile_ids` along `delegation.allowed_profiles`.
pub(crate) fn collect_skill_snapshot_for_profiles(
    profiles: &BTreeMap<String, ProfileDefinition>,
    server_skills: &BTreeMap<String, NormalizedSkill>,
    seed_profile_ids: &[String],
) -> (LoadedSkillSnapshot, BTreeMap<String, String>) {
    let mut visited: HashSet<String> = HashSet::new();
    let mut queue: VecDeque<String> = VecDeque::new();
    for pid in seed_profile_ids {
        if !pid.is_empty() {
            queue.push_back(pid.clone());
        }
    }

    let mut snap = LoadedSkillSnapshot::default();
    let mut blobs_to_write: BTreeMap<String, String> = BTreeMap::new();

    while let Some(pid) = queue.pop_front() {
        if !visited.insert(pid.clone()) {
            continue;
        }
        let Some(prof) = profiles.get(&pid) else {
            continue;
        };
        if let Some(ref deleg) = prof.delegation {
            for allowed in &deleg.allowed_profiles {
                if !visited.contains(allowed) {
                    queue.push_back(allowed.clone());
                }
            }
        }
        let p_scope = resolve_profile_skill_scope(prof, server_skills);
        for sid in &p_scope.allowed_skill_ids {
            if let Some(ns) = server_skills.get(sid) {
                snap.skills
                    .entry(sid.clone())
                    .or_insert_with(|| ns.to_snapshot_entry());
                blobs_to_write
                    .entry(ns.sha256.clone())
                    .or_insert_with(|| ns.body.clone());
            }
        }
        snap.profiles.insert(pid, p_scope);
    }

    (snap, blobs_to_write)
}

/// Write all deduplicated blobs to `<dataDir>/.skill-blobs/<sha256>.md`.
pub(crate) fn write_skill_blobs(data_dir: &Path, blobs: &BTreeMap<String, String>) -> Result<()> {
    for (sha, body) in blobs {
        write_skill_blob(data_dir, sha, body.as_bytes())?;
    }
    Ok(())
}

/// Incrementally materialize a profile missing from `current` (used by `conversations.create`
/// and `conversation_spawn` Phase 2 when introducing a hot-added or previously unmaterialized profile).
pub(crate) fn materialize_profile_into_snapshot(
    current: &LoadedSkillSnapshot,
    profile: &ProfileDefinition,
    server_skills: &BTreeMap<String, NormalizedSkill>,
    data_dir: &Path,
    skills_path: &Path,
) -> Result<Option<LoadedSkillSnapshot>> {
    if current.profiles.contains_key(&profile.id) {
        return Ok(None);
    }
    let p_scope = resolve_profile_skill_scope(profile, server_skills);
    let mut next = current.clone();
    let mut new_blobs: BTreeMap<String, String> = BTreeMap::new();
    for sid in &p_scope.allowed_skill_ids {
        if let Some(ns) = server_skills.get(sid) {
            next.skills
                .entry(sid.clone())
                .or_insert_with(|| ns.to_snapshot_entry());
            new_blobs
                .entry(ns.sha256.clone())
                .or_insert_with(|| ns.body.clone());
        }
    }
    next.profiles.insert(profile.id.clone(), p_scope);

    write_skill_blobs(data_dir, &new_blobs)?;
    if !next.has_no_skills() || skills_path.exists() {
        write_skill_snapshot_atomic(skills_path, &next)?;
    }
    Ok(Some(next))
}

/// Phase 1 staging: serialize `snapshot` (including empty v2 manifest!) to `.skills-*.tmp` + `fsync`.
pub(crate) fn stage_skill_snapshot_tmp(
    skills_path: &Path,
    snapshot: &LoadedSkillSnapshot,
) -> Result<PathBuf> {
    let parent = skills_path.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(|_| Error::new("storage-failed", 503))?;
    let tmp_path = parent.join(format!(".skills-{}.tmp", new_ref()));
    let bytes = serde_json::to_vec(&snapshot.to_json())
        .map_err(|_| Error::new("storage-failed", 503))?;
    let write_res = (|| -> io::Result<()> {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
        Ok(())
    })();
    if write_res.is_err() {
        let _ = fs::remove_file(&tmp_path);
        return Err(Error::new("storage-failed", 503));
    }
    Ok(tmp_path)
}

/// Phase 2 commit: atomically rename staged `.skills-*.tmp` into `skills_path` and sync parent dir.
pub(crate) fn commit_staged_skill_snapshot(tmp_path: &Path, skills_path: &Path) -> Result<()> {
    fs::rename(tmp_path, skills_path).map_err(|_| Error::new("storage-failed", 503))?;
    #[cfg(unix)]
    if let Some(parent) = skills_path.parent()
        && let Ok(df) = File::open(parent)
    {
        let _ = df.sync_all();
    }
    Ok(())
}

/// Atomic single-session write for `skills.json` v2.
pub(crate) fn write_skill_snapshot_atomic(
    skills_path: &Path,
    snapshot: &LoadedSkillSnapshot,
) -> Result<()> {
    let tmp = stage_skill_snapshot_tmp(skills_path, snapshot)?;
    if let Err(err) = commit_staged_skill_snapshot(&tmp, skills_path) {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    Ok(())
}

/// Load frozen `skills.json` v2 at `open_session` / `recover` and verify EVERY referenced blob
/// in `<dataDir>/.skill-blobs/<sha256>.md`. Rejects corrupt/non-v2 JSON or missing/symlink/tampered
/// blobs with `503 corrupt-session` (never silently returns an empty snapshot!).
pub(crate) fn load_skill_snapshot(
    skills_path: &Path,
    data_dir: &Path,
) -> Result<LoadedSkillSnapshot> {
    let meta = match fs::symlink_metadata(skills_path) {
        Ok(m) => m,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return Ok(LoadedSkillSnapshot::default());
        }
        Err(_) => return Err(Error::new("corrupt-session", 503)),
    };
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(Error::new("corrupt-session", 503));
    }
    let raw = fs::read_to_string(skills_path).map_err(|_| Error::new("corrupt-session", 503))?;
    let val: Value =
        serde_json::from_str(&raw).map_err(|_| Error::new("corrupt-session", 503))?;
    let snap = LoadedSkillSnapshot::from_json(&val)?;
    for entry in snap.skills.values() {
        let _ = read_skill_blob_verified(data_dir, &entry.sha256)?;
    }
    Ok(snap)
}

/// Load Layer 3 pinned prefix skills **SOLELY from `activeBinding.loadedSkills`** (never implicitly
/// concatenating `profile.knowledge.default_skills`), reading verified bodies from `.skill-blobs/`.
pub(crate) fn load_active_skills(
    loaded_skill_ids: &[String],
    snapshot: &LoadedSkillSnapshot,
    data_dir: &Path,
) -> Result<Vec<(String, String)>> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for sid in loaded_skill_ids {
        if !seen.insert(sid.as_str()) {
            continue;
        }
        if let Some(entry) = snapshot.skills.get(sid) {
            let body = read_skill_blob_verified(data_dir, &entry.sha256)?;
            out.push((sid.clone(), body));
        }
    }
    Ok(out)
}

/// Compute `onDemandEntries = profileAllowed \ loadedSkills` sorted by `id` ASCII codepoint order.
pub(crate) fn on_demand_entries_for_profile<'a>(
    profile_id: &str,
    loaded_skill_ids: &[String],
    snapshot: &'a LoadedSkillSnapshot,
) -> Vec<&'a SkillSnapshotEntry> {
    let Some(ps) = snapshot.profiles.get(profile_id) else {
        return Vec::new();
    };
    let pinned: HashSet<&str> = loaded_skill_ids.iter().map(String::as_str).collect();
    let mut entries: Vec<&SkillSnapshotEntry> = ps
        .allowed_skill_ids
        .iter()
        .filter(|sid| !pinned.contains(sid.as_str()))
        .filter_map(|sid| snapshot.skills.get(sid))
        .collect();
    entries.sort_by(|a, b| a.id.cmp(&b.id));
    entries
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
    profile_id: &str,
    loaded_skill_ids: &[String],
    snapshot: &LoadedSkillSnapshot,
) -> SkillDisclosureProjection {
    let Some(ps) = snapshot.profiles.get(profile_id) else {
        return SkillDisclosureProjection::default();
    };
    let entries = on_demand_entries_for_profile(profile_id, loaded_skill_ids, snapshot);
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

    let use_inline = match ps.disclosure {
        SkillDisclosureMode::Inline => true,
        SkillDisclosureMode::SearchOnly => false,
        SkillDisclosureMode::Auto => ps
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
            Error::new("invalid-arguments", 400).with_details(json!({"field": "prefix", "prefix": prefix})),
        );
    }
    Ok(())
}

/// Execute `search_skills({ query, prefix?, limit? })` over allowed catalog entries for `profile_id`.
pub(crate) fn search_allowed_skills(
    profile_id: &str,
    loaded_skill_ids: &[String],
    snapshot: &LoadedSkillSnapshot,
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
    let entries = on_demand_entries_for_profile(profile_id, loaded_skill_ids, snapshot);

    let q_lower = q_trimmed.to_ascii_lowercase();
    let is_wildcard = q_lower == "*";
    let tokens: Vec<&str> = q_lower.split_whitespace().collect();

    let mut scored: Vec<(usize, &SkillSnapshotEntry)> = Vec::new();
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
