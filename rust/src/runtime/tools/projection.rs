//! Bounded tool output projection (`MODEL_OUTPUT_BYTES = 8192`) via unified `address_display`
//! (`p1.<sha256>`) for domain tools (`to_model` / `to_model_parts`) and `load_skill` (> 32 KiB) overflow.

use std::path::Path;

use serde_json::{Value, json};

use crate::definitions::{ContentPart, ToolDefinition};
use crate::errors::Result;
use crate::runtime::tools::evidence::{MODEL_OUTPUT_BYTES, address_display};
use crate::runtime::tools::image_artifact::{store_validated_image, validate_image_part_json};
use crate::surface::skills::NormalizedSkill;

const MIN_SKILL_OVERFLOW_PREVIEW_BUDGET: usize = 512;

pub(crate) struct ProjectedOutput {
    pub content: String,
    pub continuation: Option<Value>,
    pub parts: Option<Vec<Value>>,
}

/// Collect valid UTF-8 code-point end byte offsets of `s` up to `max_bytes` (including `0`).
fn char_boundaries_up_to(s: &str, max_bytes: usize) -> Vec<usize> {
    let mut out = vec![0usize];
    for (idx, ch) in s.char_indices() {
        let end = idx + ch.len_utf8();
        if end > max_bytes {
            break;
        }
        out.push(end);
    }
    out
}

fn build_tool_truncation_envelope(
    p1: &str,
    total_bytes: usize,
    preview: &str,
) -> Value {
    let next_offset = preview.len();
    let hint = format!(
        "Call read_artifact({{\"artifactRef\":\"{p1}\",\"offset\":{next_offset},\"limit\":{MODEL_OUTPUT_BYTES}}}) to read the rest."
    );
    json!({
        "artifactRef": p1,
        "truncated": true,
        "totalBytes": total_bytes,
        "nextOffset": next_offset,
        "preview": preview,
        "hint": hint,
    })
}

fn bound_display_text(
    rendered: String,
    session_id: &str,
    call_ref: &str,
    kind: &str,
    artifacts_dir: &Path,
) -> Result<(String, Option<Value>)> {
    if rendered.len() <= MODEL_OUTPUT_BYTES {
        return Ok((rendered, None));
    }
    let cont = address_display(rendered.as_bytes(), session_id, call_ref, kind, artifacts_dir)?;
    let p1 = cont["p1"].as_str().unwrap_or_default();
    let total_bytes = rendered.len();

    let boundaries = char_boundaries_up_to(&rendered, MODEL_OUTPUT_BYTES);
    let mut lo = 0usize;
    let mut hi = boundaries.len();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let end = boundaries[mid];
        let env = build_tool_truncation_envelope(p1, total_bytes, &rendered[..end]);
        if env.to_string().len() <= MODEL_OUTPUT_BYTES {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    let best_end = if lo > 0 { boundaries[lo - 1] } else { 0 };
    let envelope = build_tool_truncation_envelope(p1, total_bytes, &rendered[..best_end]).to_string();
    Ok((envelope, Some(cont)))
}

pub(crate) fn projected_content(
    tool_def: &ToolDefinition,
    raw_value: &Value,
    session_id: &str,
    call_ref: &str,
    artifacts_dir: &Path,
) -> Result<ProjectedOutput> {
    if let Some(ref to_parts) = tool_def.to_model_parts {
        let declared_parts = to_parts(raw_value);
        let mut raw_parts_out: Vec<Value> = Vec::with_capacity(declared_parts.len());
        let mut text_segments: Vec<String> = Vec::new();
        let mut image_parts: Vec<(usize, Value)> = Vec::new();
        let mut first_text_pos: Option<usize> = None;

        for (idx, item) in declared_parts.into_iter().enumerate() {
            match item {
                ContentPart::Text { text } => {
                    if first_text_pos.is_none() {
                        first_text_pos = Some(idx);
                    }
                    text_segments.push(text.clone());
                    raw_parts_out.push(json!({"type": "text", "text": text}));
                }
                ContentPart::Image { media_type, data } => {
                    let raw_json = json!({
                        "type": "image",
                        "mediaType": media_type,
                        "data": data,
                    });
                    let validated = validate_image_part_json(
                        raw_json.as_object().expect("image json object"),
                    )?;
                    let persisted = store_validated_image(&validated, artifacts_dir)?;
                    image_parts.push((idx, persisted.clone()));
                    raw_parts_out.push(persisted);
                }
            }
        }

        let joined = text_segments.join("\n");
        if joined.len() <= MODEL_OUTPUT_BYTES {
            return Ok(ProjectedOutput {
                content: joined,
                continuation: None,
                parts: if raw_parts_out.is_empty() {
                    None
                } else {
                    Some(raw_parts_out)
                },
            });
        }

        let (bounded_text, continuation) =
            bound_display_text(joined, session_id, call_ref, "projection", artifacts_dir)?;

        // Preserve ALL image parts alongside the single bounded UTF-8 text preview part.
        let mut bounded_parts: Vec<Value> = Vec::with_capacity(image_parts.len() + 1);
        let text_pos = first_text_pos.unwrap_or(0);
        let mut inserted_text = false;
        for (idx, img) in image_parts {
            if !inserted_text && idx >= text_pos {
                bounded_parts.push(json!({"type": "text", "text": bounded_text}));
                inserted_text = true;
            }
            bounded_parts.push(img);
        }
        if !inserted_text {
            bounded_parts.push(json!({"type": "text", "text": bounded_text}));
        }

        return Ok(ProjectedOutput {
            content: bounded_text,
            continuation,
            parts: Some(bounded_parts),
        });
    }

    let (rendered, kind) = if let Some(ref to_model) = tool_def.to_model {
        (to_model(raw_value), "projection")
    } else if let Some(s) = raw_value.as_str() {
        (s.to_owned(), "evidence")
    } else {
        (raw_value.to_string(), "evidence")
    };
    let (content, continuation) =
        bound_display_text(rendered, session_id, call_ref, kind, artifacts_dir)?;
    Ok(ProjectedOutput {
        content,
        continuation,
        parts: None,
    })
}

#[allow(clippy::too_many_arguments)]
fn build_skill_overflow_envelope(
    id: &str,
    name: &str,
    description: &str,
    compatibility: Option<&str>,
    resources: &[String],
    resources_truncated: bool,
    p1: &str,
    total_bytes: usize,
    preview: &str,
) -> Value {
    let next_offset = preview.len();
    let hint = format!(
        "Call read_artifact({{\"artifactRef\":\"{p1}\",\"offset\":{next_offset},\"limit\":{MODEL_OUTPUT_BYTES}}}) to read the rest of this skill."
    );
    let mut obj = json!({
        "id": id,
        "name": name,
        "description": description,
        "truncated": true,
        "artifactRef": p1,
        "totalBytes": total_bytes,
        "nextOffset": next_offset,
        "preview": preview,
        "hint": hint,
    });
    if let Some(compat) = compatibility {
        obj["compatibility"] = json!(compat);
    }
    if !resources.is_empty() || resources_truncated {
        obj["resources"] = json!(resources);
    }
    if resources_truncated {
        obj["resourcesTruncated"] = json!(true);
    }
    obj
}

/// Binary-search the longest UTF-8 char-boundary prefix of `text` satisfying `fits(prefix)`.
fn truncate_str_prefix_to_fit<F: Fn(&str) -> bool>(text: &str, fits: F) -> String {
    if fits(text) {
        return text.to_owned();
    }
    if !fits("") {
        return String::new();
    }
    let boundaries = char_boundaries_up_to(text, text.len());
    let mut lo = 0usize;
    let mut hi = boundaries.len();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if fits(&text[..boundaries[mid]]) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    let best = if lo > 0 { boundaries[lo - 1] } else { 0 };
    text[..best].to_owned()
}

/// Format an overflow receipt (`<= 8192` UTF-8 JSON bytes) when a `load_skill` receipt exceeds
/// `SKILL_INLINE_RECEIPT_BYTES` (32 KiB). Persists raw un-re-JSON-encoded `body` UTF-8 bytes
/// via `address_display` and returns `(receipt_json_string, preview_value, continuation)`.
///
/// Unconditionally guarantees serialized UTF-8 JSON `<= MODEL_OUTPUT_BYTES` (8192):
/// shrinks `resources` first (setting `resourcesTruncated: true`), then deterministically truncates
/// `compatibility`, `description`, and (if still needed) `name` along valid UTF-8 char boundaries
/// to preserve `>= MIN_SKILL_OVERFLOW_PREVIEW_BUDGET` bytes for `preview` wherever possible.
pub(crate) fn format_skill_overflow_receipt(
    entry: &NormalizedSkill,
    body: &str,
    session_id: &str,
    call_ref: &str,
    artifacts_dir: &Path,
) -> Result<(String, Value, Value)> {
    let cont = address_display(body.as_bytes(), session_id, call_ref, "projection", artifacts_dir)?;
    let p1 = cont["p1"].as_str().unwrap_or_default();
    let total_bytes = body.len();

    let all_resources: Vec<String> = entry.resources.iter().map(|r| r.path.clone()).collect();
    let mut chosen_resources: Vec<String> = all_resources.clone();
    let mut resources_truncated = false;
    let mut name = entry.name.clone();
    let mut description = entry.description.clone();
    let mut compatibility = entry.compatibility.clone();

    let desired_base_limit = MODEL_OUTPUT_BYTES.saturating_sub(MIN_SKILL_OVERFLOW_PREVIEW_BUDGET);

    let env_base_len = |nm: &str,
                        desc: &str,
                        compat: Option<&str>,
                        res: &[String],
                        res_trunc: bool|
     -> usize {
        build_skill_overflow_envelope(
            &entry.id,
            nm,
            desc,
            compat,
            res,
            res_trunc,
            p1,
            total_bytes,
            "",
        )
        .to_string()
        .len()
    };

    // Stage 1: Shrink `resources` (setting `resourcesTruncated: true`).
    if env_base_len(
        &name,
        &description,
        compatibility.as_deref(),
        &chosen_resources,
        false,
    ) > desired_base_limit
        && !all_resources.is_empty()
    {
        resources_truncated = true;
        let mut lo = 0usize;
        let mut hi = all_resources.len();
        while lo < hi {
            let mid = lo + (hi - lo).div_ceil(2);
            if env_base_len(
                &name,
                &description,
                compatibility.as_deref(),
                &all_resources[..mid],
                true,
            ) <= desired_base_limit
            {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        chosen_resources = all_resources[..lo].to_vec();
    }

    // Stage 2: Deterministically truncate `compatibility` along UTF-8 char boundaries.
    if let Some(ref compat_full) = compatibility
        && env_base_len(
            &name,
            &description,
            Some(compat_full.as_str()),
            &chosen_resources,
            resources_truncated,
        ) > desired_base_limit
    {
        let shrunk = truncate_str_prefix_to_fit(compat_full, |cand| {
            env_base_len(
                &name,
                &description,
                Some(cand),
                &chosen_resources,
                resources_truncated,
            ) <= desired_base_limit
        });
        compatibility = Some(shrunk);
    }

    // Stage 3: Deterministically truncate `description` along UTF-8 char boundaries.
    if env_base_len(
        &name,
        &description,
        compatibility.as_deref(),
        &chosen_resources,
        resources_truncated,
    ) > desired_base_limit
    {
        description = truncate_str_prefix_to_fit(&description, |cand| {
            env_base_len(
                &name,
                cand,
                compatibility.as_deref(),
                &chosen_resources,
                resources_truncated,
            ) <= desired_base_limit
        });
    }

    // Stage 4: Deterministically truncate `name` if still above budget.
    if env_base_len(
        &name,
        &description,
        compatibility.as_deref(),
        &chosen_resources,
        resources_truncated,
    ) > desired_base_limit
    {
        name = truncate_str_prefix_to_fit(&name, |cand| {
            env_base_len(
                cand,
                &description,
                compatibility.as_deref(),
                &chosen_resources,
                resources_truncated,
            ) <= desired_base_limit
        });
    }

    let boundaries = char_boundaries_up_to(body, MODEL_OUTPUT_BYTES);
    let mut lo = 0usize;
    let mut hi = boundaries.len();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let end = boundaries[mid];
        let env = build_skill_overflow_envelope(
            &entry.id,
            &name,
            &description,
            compatibility.as_deref(),
            &chosen_resources,
            resources_truncated,
            p1,
            total_bytes,
            &body[..end],
        );
        if env.to_string().len() <= MODEL_OUTPUT_BYTES {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    let best_end = if lo > 0 { boundaries[lo - 1] } else { 0 };
    let preview_val = build_skill_overflow_envelope(
        &entry.id,
        &name,
        &description,
        compatibility.as_deref(),
        &chosen_resources,
        resources_truncated,
        p1,
        total_bytes,
        &body[..best_end],
    );
    let receipt_str = preview_val.to_string();
    debug_assert!(receipt_str.len() <= MODEL_OUTPUT_BYTES);
    Ok((receipt_str, preview_val, cont))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::definitions::skill::{SkillResourceEntry, SkillResourceKind};
    use crate::runtime::tools::evidence::encode_artifact_page;
    use std::collections::BTreeMap;

    #[test]
    fn skill_overflow_receipt_truncates_huge_resources_and_reconstructs_exact_body() {
        let dir = tempfile::tempdir().unwrap();
        let resources: Vec<SkillResourceEntry> = (0..128)
            .map(|i| SkillResourceEntry {
                path: format!("references/very-long-resource-name-number-{i:03}-documentation.md"),
                kind: SkillResourceKind::Reference,
                bytes: 100,
            })
            .collect();
        let mut body = String::new();
        while body.len() < 48_000 {
            body.push_str("Line \"quoted\" \\ 中文技能说明\n");
        }
        let entry = NormalizedSkill {
            id: "domain/huge".into(),
            name: "huge".into(),
            description: "A huge skill with many resources".into(),
            when_to_use: None,
            body: body.clone(),
            sha256: "0".repeat(64),
            bytes: body.len(),
            license: None,
            compatibility: Some("requires python3".into()),
            metadata: BTreeMap::new(),
            allowed_tools: Vec::new(),
            resources,
        };

        let (receipt_str, preview_val, cont) =
            format_skill_overflow_receipt(&entry, &body, "sess-1", "call-1", dir.path()).unwrap();
        assert!(receipt_str.len() <= MODEL_OUTPUT_BYTES);
        assert_eq!(preview_val["truncated"], json!(true));
        assert_eq!(preview_val["resourcesTruncated"], json!(true));
        assert!(preview_val["preview"].as_str().unwrap().len() >= 100);
        let next_off = preview_val["nextOffset"].as_u64().unwrap() as usize;
        assert_eq!(next_off, preview_val["preview"].as_str().unwrap().len());
        let p1 = cont["p1"].as_str().unwrap();
        assert_eq!(preview_val["artifactRef"], json!(p1));

        // Reconstruct body from preview + read_artifact pages
        let digest = cont["digest"].as_str().unwrap();
        let stored_raw = std::fs::read(dir.path().join(format!("{digest}.json"))).unwrap();
        assert_eq!(stored_raw, body.as_bytes());
        let mut full = preview_val["preview"].as_str().unwrap().to_owned();
        let mut off = next_off;
        loop {
            let page = encode_artifact_page(&stored_raw, p1, off, 8192, MODEL_OUTPUT_BYTES);
            assert!(page.to_string().len() <= MODEL_OUTPUT_BYTES);
            full.push_str(page["text"].as_str().unwrap());
            off = page["nextOffset"].as_u64().unwrap() as usize;
            if page["done"].as_bool().unwrap() {
                break;
            }
        }
        assert_eq!(full, body);
    }

    #[test]
    fn p1_2_skill_overflow_receipt_unconditionally_bounds_multibyte_escaped_metadata_and_resources() {
        let dir = tempfile::tempdir().unwrap();
        let resources: Vec<SkillResourceEntry> = (0..128)
            .map(|i| SkillResourceEntry {
                path: format!("references/deep-doc-asset-entry-{i:03}-specification.md"),
                kind: SkillResourceKind::Reference,
                bytes: 256,
            })
            .collect();
        let huge_desc = format!(
            "{}{}",
            "😀中文\"\\\n".repeat(1200),
            "tail-description"
        );
        let huge_compat = "\"\\\n🚀compat-requirement; ".repeat(600);
        let mut body = String::new();
        while body.len() < 42_000 {
            body.push_str("🚀 Skill body line with \"quotes\" & 中文内容\n");
        }
        let entry = NormalizedSkill {
            id: "domain/extreme-meta".into(),
            name: "extreme-meta".into(),
            description: huge_desc,
            when_to_use: None,
            body: body.clone(),
            sha256: "a".repeat(64),
            bytes: body.len(),
            license: None,
            compatibility: Some(huge_compat),
            metadata: BTreeMap::new(),
            allowed_tools: Vec::new(),
            resources,
        };

        let (receipt_str, preview_val, cont) =
            format_skill_overflow_receipt(&entry, &body, "sess-p1-2", "call-p1-2", dir.path())
                .unwrap();
        assert!(
            receipt_str.len() <= MODEL_OUTPUT_BYTES,
            "overflow receipt MUST stay <= {MODEL_OUTPUT_BYTES} UTF-8 JSON bytes, got {}",
            receipt_str.len()
        );
        assert_eq!(preview_val["truncated"], json!(true));
        assert_eq!(preview_val["resourcesTruncated"], json!(true));
        let preview = preview_val["preview"].as_str().unwrap();
        assert!(
            preview.len() >= 256,
            "preview budget (>= {MIN_SKILL_OVERFLOW_PREVIEW_BUDGET} JSON bytes) must be preserved after shrinking metadata/resources, got {} raw bytes",
            preview.len()
        );
        assert_eq!(preview_val["nextOffset"].as_u64().unwrap() as usize, preview.len());

        // Reconstruct exact multibyte body from preview + read_artifact paging.
        let p1 = cont["p1"].as_str().unwrap();
        let digest = cont["digest"].as_str().unwrap();
        let stored_raw = std::fs::read(dir.path().join(format!("{digest}.json"))).unwrap();
        let mut full = preview.to_owned();
        let mut off = preview.len();
        loop {
            let page = encode_artifact_page(&stored_raw, p1, off, 8192, MODEL_OUTPUT_BYTES);
            assert!(page.to_string().len() <= MODEL_OUTPUT_BYTES);
            full.push_str(page["text"].as_str().unwrap());
            off = page["nextOffset"].as_u64().unwrap() as usize;
            if page["done"].as_bool().unwrap() {
                break;
            }
        }
        assert_eq!(full, body);

        // Also verify extreme oversized `name` (> 9 KiB) still stays strictly <= MODEL_OUTPUT_BYTES.
        let mut entry_big_name = entry;
        entry_big_name.name = "🔥".repeat(2500);
        let (receipt2, val2, _) = format_skill_overflow_receipt(
            &entry_big_name,
            &body,
            "sess-p1-2",
            "call-p1-2-b",
            dir.path(),
        )
        .unwrap();
        assert!(receipt2.len() <= MODEL_OUTPUT_BYTES);
        assert!(val2["preview"].as_str().unwrap().len() >= 256);
    }
}
