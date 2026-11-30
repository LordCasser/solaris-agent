//! Skill file loader and discoverable skill catalog search (Layer 3 knowledge).

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use crate::definitions::ProfileDefinition;
use crate::errors::{Error, Result};

fn safe_skill_path(dir: &str, skill_id: &str) -> Result<PathBuf> {
    let root = Path::new(dir)
        .canonicalize()
        .map_err(|_| Error::new("invalid-arguments", 404))?;
    let candidate = root.join(format!("{skill_id}.md"));
    let resolved = candidate
        .canonicalize()
        .map_err(|_| Error::new("invalid-arguments", 404))?;
    if !resolved.starts_with(&root) {
        return Err(Error::new("invalid-arguments", 400));
    }
    Ok(resolved)
}

pub(crate) fn load_skill_file(dir: &str, skill_id: &str) -> Result<String> {
    let path = safe_skill_path(dir, skill_id)?;
    fs::read_to_string(path).map_err(|_| Error::new("invalid-arguments", 404))
}

pub(crate) fn load_active_skills(
    profile: &ProfileDefinition,
    loaded_skill_ids: &[String],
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
        let dirs = [
            knowledge.skills_directory.as_deref(),
            knowledge
                .discoverable_skills
                .as_ref()
                .map(|d| d.directory.as_str()),
        ];
        for dir in dirs.into_iter().flatten() {
            if let Ok(text) = load_skill_file(dir, &sid) {
                out.push((sid.clone(), text));
                break;
            }
        }
    }
    out
}

pub(crate) fn render_skill_catalog(profile: &ProfileDefinition) -> Option<String> {
    let disc = profile
        .knowledge
        .as_ref()?
        .discoverable_skills
        .as_ref()?;
    if disc.entries.is_empty() {
        return None;
    }
    let char_limit = disc.catalog_budget_tokens.map(|t| t * 3);
    let mut lines = vec!["<available_skills>".to_owned()];
    let mut used = lines[0].len();
    for entry in &disc.entries {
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
    query: &str,
    limit: usize,
) -> Vec<Value> {
    let Some(disc) = profile
        .knowledge
        .as_ref()
        .and_then(|k| k.discoverable_skills.as_ref())
    else {
        return Vec::new();
    };
    let q = query.trim().to_ascii_lowercase();
    let tokens: Vec<&str> = q.split_whitespace().collect();
    let mut scored: Vec<(usize, String, Value)> = Vec::new();
    for entry in &disc.entries {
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
