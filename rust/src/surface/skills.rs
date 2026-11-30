//! Frozen session-level skill snapshot (`skills.json`), strict two-phase refresh staging,
//! and discoverable skill catalog search (Layer 3 knowledge).

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use crate::definitions::{ProfileDefinition, SkillCatalogEntry};
use crate::errors::{Error, Result};
use crate::util::ids::new_ref;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct CapturedSkillCatalog {
    pub entries: Vec<SkillCatalogEntry>,
    pub catalog_budget_tokens: Option<usize>,
}

/// Frozen per-session skill snapshot loaded from `skills.json` at `create_session`/`open_session`
/// or atomically swapped via `update_surface({ refresh_open_session_skills: true })`.
/// Runtime turns strictly read this in-memory snapshot and NEVER touch original skill directories.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct LoadedSkillSnapshot {
    pub bodies: BTreeMap<String, String>,
    pub by_profile: BTreeMap<String, BTreeMap<String, String>>,
    pub catalog_by_profile: BTreeMap<String, CapturedSkillCatalog>,
}

impl LoadedSkillSnapshot {
    pub(crate) fn is_empty(&self) -> bool {
        self.bodies.is_empty()
            && self.by_profile.is_empty()
            && self.catalog_by_profile.is_empty()
    }

    pub(crate) fn body_for(&self, profile_id: &str, skill_id: &str) -> Option<&str> {
        self.by_profile
            .get(profile_id)
            .and_then(|m| m.get(skill_id))
            .or_else(|| self.bodies.get(skill_id))
            .map(String::as_str)
    }

    pub(crate) fn to_json(&self) -> Value {
        let mut catalog_obj = serde_json::Map::new();
        for (pid, cat) in &self.catalog_by_profile {
            let entries: Vec<Value> = cat
                .entries
                .iter()
                .map(|e| {
                    json!({
                        "id": e.id,
                        "description": e.description,
                        "whenToUse": e.when_to_use,
                    })
                })
                .collect();
            let mut c = json!({ "entries": entries });
            if let Some(budget) = cat.catalog_budget_tokens {
                c["catalogBudgetTokens"] = json!(budget);
            }
            catalog_obj.insert(pid.clone(), c);
        }
        json!({
            "version": 1,
            "bodies": self.bodies,
            "byProfile": self.by_profile,
            "catalogByProfile": catalog_obj,
        })
    }

    pub(crate) fn from_json(val: &Value) -> Result<Self> {
        let obj = val
            .as_object()
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        let mut snap = LoadedSkillSnapshot::default();
        if let Some(bodies_obj) = obj.get("bodies").and_then(Value::as_object) {
            for (k, v) in bodies_obj {
                let s = v
                    .as_str()
                    .ok_or_else(|| Error::new("corrupt-session", 503))?;
                snap.bodies.insert(k.clone(), s.to_owned());
            }
        }
        if let Some(bp_obj) = obj.get("byProfile").and_then(Value::as_object) {
            for (pid, mval) in bp_obj {
                let mobj = mval
                    .as_object()
                    .ok_or_else(|| Error::new("corrupt-session", 503))?;
                let mut inner = BTreeMap::new();
                for (sid, bval) in mobj {
                    let s = bval
                        .as_str()
                        .ok_or_else(|| Error::new("corrupt-session", 503))?;
                    inner.insert(sid.clone(), s.to_owned());
                }
                snap.by_profile.insert(pid.clone(), inner);
            }
        }
        if let Some(cat_obj) = obj.get("catalogByProfile").and_then(Value::as_object) {
            for (pid, cval) in cat_obj {
                let cobj = cval
                    .as_object()
                    .ok_or_else(|| Error::new("corrupt-session", 503))?;
                let arr = cobj
                    .get("entries")
                    .and_then(Value::as_array)
                    .ok_or_else(|| Error::new("corrupt-session", 503))?;
                let mut entries = Vec::with_capacity(arr.len());
                for item in arr {
                    let id = item["id"]
                        .as_str()
                        .ok_or_else(|| Error::new("corrupt-session", 503))?;
                    let description = item["description"]
                        .as_str()
                        .ok_or_else(|| Error::new("corrupt-session", 503))?;
                    let when_to_use = item["whenToUse"]
                        .as_str()
                        .ok_or_else(|| Error::new("corrupt-session", 503))?;
                    entries.push(SkillCatalogEntry {
                        id: id.to_owned(),
                        description: description.to_owned(),
                        when_to_use: when_to_use.to_owned(),
                    });
                }
                let budget = cobj
                    .get("catalogBudgetTokens")
                    .and_then(Value::as_u64)
                    .map(|v| v as usize);
                snap.catalog_by_profile.insert(
                    pid.clone(),
                    CapturedSkillCatalog {
                        entries,
                        catalog_budget_tokens: budget,
                    },
                );
            }
        }
        Ok(snap)
    }
}

fn validate_skill_id(skill_id: &str) -> Result<()> {
    if skill_id.is_empty()
        || skill_id.contains('/')
        || skill_id.contains('\\')
        || skill_id.contains("..")
        || skill_id.contains('\0')
    {
        return Err(
            Error::new("invalid-skill", 400).with_details(json!({"skillId": skill_id})),
        );
    }
    Ok(())
}

fn check_regular_non_symlink_within(root: &Path, candidate: &Path, skill_id: &str) -> Result<PathBuf> {
    let meta = fs::symlink_metadata(candidate).map_err(|_| {
        Error::new("invalid-skill", 400)
            .with_details(json!({"skillId": skill_id, "reason": "not-found"}))
    })?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(Error::new("invalid-skill", 400)
            .with_details(json!({"skillId": skill_id, "reason": "invalid-file-type"})));
    }
    let resolved = candidate.canonicalize().map_err(|_| {
        Error::new("invalid-skill", 400)
            .with_details(json!({"skillId": skill_id, "reason": "unreadable"}))
    })?;
    if !resolved.starts_with(root) {
        return Err(Error::new("invalid-skill", 400)
            .with_details(json!({"skillId": skill_id, "reason": "path-escape"})));
    }
    Ok(resolved)
}

/// Strictly resolve and read a declared skill file from `dir`, supporting both `<dir>/<id>/SKILL.md`
/// and `<dir>/<id>.md` while rejecting symlinks and path escapes.
pub(crate) fn read_skill_file_strict(dir: &str, skill_id: &str) -> Result<String> {
    validate_skill_id(skill_id)?;
    let root = Path::new(dir).canonicalize().map_err(|_| {
        Error::new("invalid-skill", 400)
            .with_details(json!({"skillId": skill_id, "reason": "directory-not-found"}))
    })?;

    // Layout 1: `<dir>/<id>/SKILL.md`
    let sub_dir = root.join(skill_id);
    if let Ok(sub_meta) = fs::symlink_metadata(&sub_dir) {
        if sub_meta.file_type().is_symlink() {
            return Err(Error::new("invalid-skill", 400)
                .with_details(json!({"skillId": skill_id, "reason": "symlink-not-allowed"})));
        }
        if sub_meta.is_dir() {
            let cand1 = sub_dir.join("SKILL.md");
            if fs::symlink_metadata(&cand1).is_ok() {
                let resolved = check_regular_non_symlink_within(&root, &cand1, skill_id)?;
                return fs::read_to_string(resolved).map_err(|_| {
                    Error::new("invalid-skill", 400)
                        .with_details(json!({"skillId": skill_id, "reason": "unreadable"}))
                });
            }
        }
    }

    // Layout 2: `<dir>/<id>.md`
    let cand2 = root.join(format!("{skill_id}.md"));
    if fs::symlink_metadata(&cand2).is_ok() {
        let resolved = check_regular_non_symlink_within(&root, &cand2, skill_id)?;
        return fs::read_to_string(resolved).map_err(|_| {
            Error::new("invalid-skill", 400)
                .with_details(json!({"skillId": skill_id, "reason": "unreadable"}))
        });
    }

    Err(Error::new("invalid-skill", 400)
        .with_details(json!({"skillId": skill_id, "reason": "not-found"})))
}

fn read_skill_from_dirs(dirs: &[Option<&str>], skill_id: &str) -> Result<String> {
    let mut last_err = None;
    for dir in dirs.iter().copied().flatten() {
        match read_skill_file_strict(dir, skill_id) {
            Ok(text) => return Ok(text),
            Err(err) => {
                // Fail immediately on security violations (symlink/escape); try fallback dir on not-found.
                let reason = err
                    .details
                    .as_ref()
                    .and_then(|d| d.get("reason"))
                    .and_then(Value::as_str);
                if matches!(reason, Some("symlink-not-allowed" | "invalid-file-type" | "path-escape")) {
                    return Err(err);
                }
                last_err = Some(err);
            }
        }
    }
    Err(last_err.unwrap_or_else(|| {
        Error::new("invalid-skill", 400)
            .with_details(json!({"skillId": skill_id, "reason": "no-skills-directory"}))
    }))
}

/// Strictly collect & validate all declared skills across all profiles reachable from `seed_profile_ids`.
/// Any missing, unreadable, or symlinked skill file fails immediately — never silently skipped.
pub(crate) fn collect_skill_snapshot_strict(
    profiles: &BTreeMap<String, ProfileDefinition>,
    seed_profile_ids: &[String],
) -> Result<LoadedSkillSnapshot> {
    let mut visited: HashSet<String> = HashSet::new();
    let mut queue: VecDeque<String> = VecDeque::new();
    for pid in seed_profile_ids {
        if !pid.is_empty() {
            queue.push_back(pid.clone());
        }
    }

    let mut snap = LoadedSkillSnapshot::default();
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
        let Some(ref knowledge) = prof.knowledge else {
            continue;
        };
        let mut prof_bodies: BTreeMap<String, String> = BTreeMap::new();
        let primary_dirs = [
            knowledge.skills_directory.as_deref(),
            knowledge
                .discoverable_skills
                .as_ref()
                .map(|d| d.directory.as_str()),
        ];
        for sid in knowledge
            .default_skills
            .iter()
            .chain(knowledge.on_demand_skills.iter())
        {
            if prof_bodies.contains_key(sid) {
                continue;
            }
            let text = read_skill_from_dirs(&primary_dirs, sid).map_err(|mut err| {
                if let Some(obj) = err.details.as_mut().and_then(Value::as_object_mut) {
                    obj.insert("profileId".to_owned(), json!(prof.id));
                }
                err
            })?;
            snap.bodies.insert(sid.clone(), text.clone());
            prof_bodies.insert(sid.clone(), text);
        }
        if let Some(ref disc) = knowledge.discoverable_skills {
            let disc_dirs = [
                Some(disc.directory.as_str()),
                knowledge.skills_directory.as_deref(),
            ];
            for entry in &disc.entries {
                if !prof_bodies.contains_key(&entry.id) {
                    let text = read_skill_from_dirs(&disc_dirs, &entry.id).map_err(|mut err| {
                        if let Some(obj) = err.details.as_mut().and_then(Value::as_object_mut) {
                            obj.insert("profileId".to_owned(), json!(prof.id));
                        }
                        err
                    })?;
                    snap.bodies.insert(entry.id.clone(), text.clone());
                    prof_bodies.insert(entry.id.clone(), text);
                }
            }
            snap.catalog_by_profile.insert(
                prof.id.clone(),
                CapturedSkillCatalog {
                    entries: disc.entries.clone(),
                    catalog_budget_tokens: disc.catalog_budget_tokens,
                },
            );
        }
        if !prof_bodies.is_empty() {
            snap.by_profile.insert(prof.id.clone(), prof_bodies);
        }
    }
    Ok(snap)
}

/// Phase 1 staging: serialize `snapshot` (including empty snapshot JSON!) to a sibling `.skills-*.tmp`
/// file and `fsync` it to disk. Caller MUST delete the returned temp path if aborted before Phase 2.
pub(crate) fn stage_skill_snapshot_tmp(
    skills_path: &Path,
    snapshot: &LoadedSkillSnapshot,
) -> Result<PathBuf> {
    let parent = skills_path.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(|_| Error::new("storage-failed", 503))?;
    let tmp_path = parent.join(format!(".skills-{}.tmp", new_ref()));
    let bytes = serde_json::to_vec(&snapshot.to_json())
        .map_err(|_| Error::new("storage-failed", 503))?;
    let write_res = (|| -> std::io::Result<()> {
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

/// Atomic single-session write used during `create_session`.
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

/// Load frozen `skills.json` at `open_session` / `recover`. Never touches original skill directories.
pub(crate) fn load_skill_snapshot(skills_path: &Path) -> Result<LoadedSkillSnapshot> {
    if !skills_path.exists() {
        return Ok(LoadedSkillSnapshot::default());
    }
    let raw = fs::read_to_string(skills_path).map_err(|_| Error::new("storage-failed", 503))?;
    let val: Value =
        serde_json::from_str(&raw).map_err(|_| Error::new("corrupt-session", 503))?;
    LoadedSkillSnapshot::from_json(&val)
}

pub(crate) fn load_active_skills(
    profile: &ProfileDefinition,
    loaded_skill_ids: &[String],
    snapshot: &LoadedSkillSnapshot,
) -> Vec<(String, String)> {
    let Some(ref knowledge) = profile.knowledge else {
        return Vec::new();
    };
    let mut ordered = Vec::new();
    let mut seen = HashSet::new();
    for sid in knowledge
        .default_skills
        .iter()
        .chain(loaded_skill_ids.iter())
    {
        if seen.insert(sid.as_str()) {
            ordered.push(sid.clone());
        }
    }
    let mut out = Vec::new();
    for sid in ordered {
        if let Some(text) = snapshot.body_for(&profile.id, &sid) {
            out.push((sid, text.to_owned()));
        }
    }
    out
}

pub(crate) fn load_skill_body_from_snapshot(
    profile: &ProfileDefinition,
    skill_id: &str,
    snapshot: &LoadedSkillSnapshot,
) -> Option<String> {
    snapshot
        .body_for(&profile.id, skill_id)
        .map(str::to_owned)
}

pub(crate) fn render_skill_catalog(
    profile: &ProfileDefinition,
    snapshot: &LoadedSkillSnapshot,
) -> Option<String> {
    let cat = snapshot.catalog_by_profile.get(&profile.id)?;
    if cat.entries.is_empty() {
        return None;
    }
    let char_limit = cat.catalog_budget_tokens.map(|t| t * 3);
    let mut lines = vec!["<available_skills>".to_owned()];
    let mut used = lines[0].len();
    for entry in &cat.entries {
        let line = format!(
            "- {}: {} (when: {})",
            entry.id, entry.description, entry.when_to_use
        );
        if let Some(lim) = char_limit
            && used + line.len() + 1 > lim
        {
            break;
        }
        used += line.len() + 1;
        lines.push(line);
    }
    lines.push("</available_skills>".to_owned());
    Some(lines.join("\n"))
}

pub(crate) fn search_discoverable_skills(
    profile: &ProfileDefinition,
    snapshot: &LoadedSkillSnapshot,
    query: &str,
    limit: usize,
) -> Vec<Value> {
    let Some(cat) = snapshot.catalog_by_profile.get(&profile.id) else {
        return Vec::new();
    };
    let q = query.trim().to_ascii_lowercase();
    let tokens: Vec<&str> = q.split_whitespace().collect();
    let mut scored: Vec<(usize, String, Value)> = Vec::new();
    for entry in &cat.entries {
        let hay = format!("{} {} {}", entry.id, entry.description, entry.when_to_use)
            .to_ascii_lowercase();
        let score = if tokens.is_empty() {
            1
        } else {
            tokens.iter().filter(|tok| hay.contains(*tok)).count()
        };
        if score > 0 {
            scored.push((
                score,
                entry.id.clone(),
                json!({
                    "id": entry.id,
                    "description": entry.description,
                    "whenToUse": entry.when_to_use,
                }),
            ));
        }
    }
    scored.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    scored.into_iter().take(limit).map(|(_, _, v)| v).collect()
}
