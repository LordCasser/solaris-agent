//! Orthogonal Directive = Control x BehaviorSet validation, slot deduplication,
//! multimodal image preflight/persistence, and commutative fingerprinting.

mod commit;
mod drain;
mod resume;
mod stop;
mod terminate_subtree;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;

use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::runtime::context::selection::{resolve_effective_effort, validate_model_for_profile};
use crate::runtime::execution::turn_driver::apply_binding_behaviors;
use crate::runtime::tools::image_artifact::{
    model_supports_image, store_validated_image, validate_image_part_json,
};
use crate::runtime::tools::registry::conversation_pool_boundary_tools;
use crate::definitions::ProfileDefinition;
use crate::errors::{Error, Result};
use crate::surface::skills::{effective_allowed_skill_ids, validate_explicit_skill_ids};
use crate::surface::{
    BindingFallbackPhase, BindingFallbackPolicy, EffectiveSurface, HostSurfaceSnapshot,
    resolve_baseline_before_explicit_behaviors, resolve_binding_with_fallback,
};

/// Strongly-typed helper enum for constructing Directive behaviors (e.g. `Tools(None)` -> `{"type":"tools","tools":null}`).
#[derive(Clone, Debug, PartialEq)]
pub enum DirectiveBehavior {
    Message(String),
    Model(String),
    Effort(Option<String>),
    MaxOutputTokens(u64),
    Instructions(String),
    /// `Some(key)` activates `profile.instruction_presets[key]`; `None` (JSON `null`) clears
    /// preset/custom override and reverts Layer 2 to `profile.instructions`.
    InstructionsPreset(Option<String>),
    /// `Some(list)` narrows `activeBinding.tools` within the pool boundary;
    /// `None` (JSON `null`) clears narrowing and follows `toolPool`.
    Tools(Option<Vec<String>>),
    Skills(Vec<String>),
    Timeout(u64),
    AllowAskUser(bool),
    SettlePolicy(Option<String>),
}

impl DirectiveBehavior {
    pub fn to_json(&self) -> Value {
        match self {
            DirectiveBehavior::Message(content) => json!({"type": "message", "content": content}),
            DirectiveBehavior::Model(model) => json!({"type": "model", "model": model}),
            DirectiveBehavior::Effort(effort) => json!({"type": "effort", "effort": effort}),
            DirectiveBehavior::MaxOutputTokens(n) => {
                json!({"type": "maxOutputTokens", "maxOutputTokens": n})
            }
            DirectiveBehavior::Instructions(inst) => {
                json!({"type": "instructions", "instructions": inst})
            }
            DirectiveBehavior::InstructionsPreset(preset) => {
                json!({"type": "instructions", "preset": preset})
            }
            DirectiveBehavior::Tools(Some(list)) => json!({"type": "tools", "tools": list}),
            DirectiveBehavior::Tools(None) => json!({"type": "tools", "tools": Value::Null}),
            DirectiveBehavior::Skills(list) => json!({"type": "skills", "skills": list}),
            DirectiveBehavior::Timeout(ms) => json!({"type": "timeout", "turnDurationMs": ms}),
            DirectiveBehavior::AllowAskUser(flag) => {
                json!({"type": "allowAskUser", "allowAskUser": flag})
            }
            DirectiveBehavior::SettlePolicy(preset) => {
                json!({"type": "settlePolicy", "preset": preset})
            }
        }
    }
}

pub(crate) const VALID_CONTROLS: [&str; 4] = ["followUp", "steer", "interrupt", "cancel"];
const SINGLETON_SLOTS: [&str; 9] = [
    "model",
    "effort",
    "maxOutputTokens",
    "instructions",
    "tools",
    "skills",
    "timeout",
    "allowAskUser",
    "settlePolicy",
];

#[derive(Clone, Debug)]
pub struct DirectiveOptions {
    pub conversation_id: Option<String>,
    pub request_id: Option<String>,
    pub cancel_running_tools: bool,
    pub cascade_children: bool,
    /// Optional override for whether queued followUp directives are cancelled (`None` defaults to `true` on `cancel`, `false` on `interrupt`).
    pub reclaim_queued_inputs: Option<bool>,
}

impl Default for DirectiveOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl DirectiveOptions {
    pub fn new() -> Self {
        Self {
            conversation_id: None,
            request_id: None,
            cancel_running_tools: false,
            cascade_children: true,
            reclaim_queued_inputs: None,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct NormalizedDirective {
    pub behaviors: Vec<Value>,
    pub cancel_running_tools: bool,
    pub cascade_children: bool,
    pub has_message: bool,
    pub has_image: bool,
    pub fingerprint: String,
}

/// Stable commutative SHA-256 fingerprint for idempotent requestId replay vs 409 request-id-conflict (P1-4).
pub(crate) fn canonical_directive_fingerprint(
    control: &str,
    behaviors: &[Value],
    cancel_running_tools: bool,
    cascade_children: bool,
    reclaim_queued_inputs: bool,
) -> String {
    let mut messages: Vec<Value> = Vec::new();
    let mut slots: BTreeMap<String, Value> = BTreeMap::new();

    for b in behaviors {
        let Some(btype) = b["type"].as_str() else {
            continue;
        };
        match btype {
            "message" => {
                if let Some(parts) = b.get("parts").and_then(Value::as_array) {
                    let canon_parts: Vec<Value> = parts
                        .iter()
                        .map(|p| match p["type"].as_str() {
                            Some("image") => json!({
                                "type": "image",
                                "mediaType": p["mediaType"],
                                "bytes": p["bytes"],
                                "sha256": p.get("sha256").or_else(|| p.get("artifactRef")),
                            }),
                            _ => json!({
                                "type": "text",
                                "text": p["text"],
                            }),
                        })
                        .collect();
                    messages.push(Value::Array(canon_parts));
                } else {
                    messages.push(b["content"].clone());
                }
            }
            "tools" => {
                if b["tools"].is_null() {
                    slots.insert("tools".to_owned(), Value::Null);
                } else {
                    let mut set = BTreeSet::new();
                    if let Some(arr) = b["tools"].as_array() {
                        for v in arr {
                            if let Some(s) = v.as_str() {
                                set.insert(s.to_owned());
                            }
                        }
                    }
                    slots.insert(
                        "tools".to_owned(),
                        Value::Array(set.into_iter().map(Value::String).collect()),
                    );
                }
            }
            "skills" => {
                let mut set = BTreeSet::new();
                if let Some(arr) = b["skills"].as_array() {
                    for v in arr {
                        if let Some(s) = v.as_str() {
                            set.insert(s.to_owned());
                        }
                    }
                }
                slots.insert(
                    "skills".to_owned(),
                    Value::Array(set.into_iter().map(Value::String).collect()),
                );
            }
            other => {
                let mut obj = Map::new();
                if let Some(map) = b.as_object() {
                    for (k, v) in map {
                        if k != "type" {
                            obj.insert(k.clone(), v.clone());
                        }
                    }
                }
                slots.insert(other.to_owned(), Value::Object(obj));
            }
        }
    }

    let doc = json!({
        "control": control,
        "messages": messages,
        "slots": slots,
        "cancelRunningTools": cancel_running_tools,
        "cascadeChildren": cascade_children,
        "reclaimQueuedInputs": reclaim_queued_inputs,
    });
    format!(
        "{:x}",
        Sha256::digest(&crate::util::canonical_json_bytes(&doc))
    )
}

/// Persist `> 8 KiB` validated images in normalized behaviors to `<session>.artifacts/<sha256>.bin`
/// OUTSIDE the commit lock, returning a `sha256 -> stored_part_json` map.
pub(crate) fn persist_directive_images(
    behaviors: &[Value],
    artifacts_dir: &Path,
) -> Result<HashMap<String, Value>> {
    let mut out = HashMap::new();
    for b in behaviors {
        if b["type"].as_str() != Some("message") {
            continue;
        }
        let Some(parts) = b.get("parts").and_then(Value::as_array) else {
            continue;
        };
        for p in parts {
            if p["type"].as_str() == Some("image") {
                let sha = p["sha256"].as_str().unwrap_or_default().to_owned();
                if sha.is_empty() || out.contains_key(&sha) {
                    continue;
                }
                let raw_part = json!({
                    "type": "image",
                    "mediaType": p["mediaType"],
                    "data": p["data"],
                });
                let vi = validate_image_part_json(
                    raw_part.as_object().expect("raw image part object"),
                )?;
                let stored = store_validated_image(&vi, artifacts_dir)?;
                out.insert(sha, stored);
            }
        }
    }
    Ok(out)
}

/// Replace inline image parts in normalized behaviors with pre-persisted `stored` entries (`artifactRef` for `> 8 KiB`).
pub(crate) fn apply_persisted_images(behaviors: &mut [Value], stored: &HashMap<String, Value>) {
    if stored.is_empty() {
        return;
    }
    for b in behaviors {
        if b["type"].as_str() != Some("message") {
            continue;
        }
        if let Some(parts) = b.get_mut("parts").and_then(Value::as_array_mut) {
            for p in parts {
                if p["type"].as_str() == Some("image")
                    && let Some(sha) = p["sha256"].as_str()
                    && let Some(repl) = stored.get(sha)
                {
                    *p = repl.clone();
                }
            }
        }
    }
}

/// Pure-syntax directive normalization and canonical SHA-256 fingerprint computation.
///
/// Intentionally performs ZERO live-surface, profile, skill, tool-pool, or model catalog checks
/// so idempotent replay of an already-persisted `directive:<cid>:<reqId>` NEVER breaks after
/// hot-removing a skill, tool, preset, or model via `update_surface`.
pub(crate) fn normalize_directive_syntax(
    control: &str,
    behaviors: &[Value],
    cancel_running_tools: bool,
    cascade_children: bool,
    reclaim_queued_inputs: bool,
) -> Result<NormalizedDirective> {
    if !VALID_CONTROLS.contains(&control) {
        return Err(
            Error::new("invalid-directive", 400).with_details(json!({"control": control})),
        );
    }
    if control == "steer" && behaviors.is_empty() {
        return Err(
            Error::new("invalid-directive", 400).with_details(json!({"reason": "empty-steer"})),
        );
    }
    if control == "followUp" && behaviors.is_empty() {
        return Err(
            Error::new("invalid-directive", 400).with_details(json!({"reason": "empty-followup"})),
        );
    }
    if control == "cancel" && !behaviors.is_empty() {
        return Err(Error::new("invalid-directive", 400)
            .with_details(json!({"reason": "cancel-forbids-behaviors"})));
    }

    let mut seen_slots: HashSet<String> = HashSet::new();
    let mut normalized: Vec<Value> = Vec::with_capacity(behaviors.len());
    let mut has_message = false;
    let mut has_image = false;

    for item in behaviors {
        let obj = item
            .as_object()
            .ok_or_else(|| Error::new("invalid-directive", 400))?;
        let btype = obj
            .get("type")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::new("invalid-directive", 400))?;

        if btype == "message" {
            if let Some(parts_arr) = obj
                .get("content")
                .and_then(Value::as_array)
                .or_else(|| obj.get("parts").and_then(Value::as_array))
            {
                if parts_arr.is_empty() {
                    return Err(Error::new("invalid-directive", 400)
                        .with_details(json!({"field": "message.content"})));
                }
                let mut norm_parts = Vec::with_capacity(parts_arr.len());
                let mut text_segments = Vec::new();
                let mut msg_has_image = false;
                for p in parts_arr {
                    let pobj = p.as_object().ok_or_else(|| {
                        Error::new("invalid-directive", 400)
                            .with_details(json!({"field": "message.content"}))
                    })?;
                    match pobj.get("type").and_then(Value::as_str) {
                        Some("text") => {
                            let t = pobj.get("text").and_then(Value::as_str).ok_or_else(|| {
                                Error::new("invalid-directive", 400)
                                    .with_details(json!({"field": "message.content.text"}))
                            })?;
                            if !t.is_empty() {
                                text_segments.push(t.to_owned());
                            }
                            norm_parts.push(json!({"type": "text", "text": t}));
                        }
                        Some("image") => {
                            let vi = validate_image_part_json(pobj)?;
                            msg_has_image = true;
                            has_image = true;
                            let mut img = json!({
                                "type": "image",
                                "mediaType": vi.media_type,
                                "bytes": vi.raw_bytes.len(),
                                "sha256": vi.sha256,
                                "data": vi.canonical_base64,
                            });
                            if let (Some(w), Some(h)) = (vi.width, vi.height) {
                                img["width"] = json!(w);
                                img["height"] = json!(h);
                            }
                            norm_parts.push(img);
                        }
                        _ => {
                            return Err(Error::new("invalid-directive", 400)
                                .with_details(json!({"field": "message.content"})));
                        }
                    }
                }
                let joined_text = text_segments.join("\n");
                if !msg_has_image && joined_text.trim().is_empty() {
                    return Err(Error::new("invalid-directive", 400)
                        .with_details(json!({"field": "message.content"})));
                }
                has_message = true;
                normalized.push(json!({
                    "type": "message",
                    "content": joined_text,
                    "parts": norm_parts,
                }));
                continue;
            }

            let content = obj
                .get("content")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| {
                    Error::new("invalid-directive", 400)
                        .with_details(json!({"field": "message.content"}))
                })?;
            has_message = true;
            normalized.push(json!({"type": "message", "content": content}));
            continue;
        }

        if !SINGLETON_SLOTS.contains(&btype) {
            return Err(Error::new("invalid-directive", 400)
                .with_details(json!({"behaviorType": btype})));
        }
        if !seen_slots.insert(btype.to_owned()) {
            return Err(
                Error::new("conflicting-behaviors", 400).with_details(json!({"slot": btype})),
            );
        }

        match btype {
            "model" => {
                let model = obj
                    .get("model")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        Error::new("invalid-directive", 400).with_details(json!({"field": "model"}))
                    })?;
                normalized.push(json!({"type": "model", "model": model}));
            }
            "effort" => {
                let effort_val = obj.get("effort").cloned().unwrap_or(Value::Null);
                if !effort_val.is_null() {
                    let s = effort_val.as_str().ok_or_else(|| {
                        Error::new("invalid-directive", 400)
                            .with_details(json!({"field": "effort"}))
                    })?;
                    // Pass all string values (including `""` and unknown tiers) through to
                    // `validate_model_for_profile` so `400 effort-not-allowed` always includes
                    // `{ effort, model, supportedEfforts }` against projected `eff_model`.
                    normalized.push(json!({"type": "effort", "effort": s}));
                } else {
                    // P1-4: Preserve explicit null so cleared effort never falls back to defaultEffort!
                    normalized.push(json!({"type": "effort", "effort": Value::Null}));
                }
            }
            "maxOutputTokens" => {
                let val = obj
                    .get("maxOutputTokens")
                    .or_else(|| obj.get("max_output_tokens"))
                    .and_then(Value::as_u64)
                    .filter(|n| *n >= 1)
                    .ok_or_else(|| {
                        Error::new("invalid-sampling", 400)
                            .with_details(json!({"field": "maxOutputTokens"}))
                    })?;
                normalized.push(json!({"type": "maxOutputTokens", "maxOutputTokens": val}));
            }
            "instructions" => {
                if let Some(preset_val) = obj.get("preset") {
                    if preset_val.is_null() {
                        normalized.push(json!({"type": "instructions", "preset": Value::Null}));
                    } else {
                        let preset = preset_val
                            .as_str()
                            .filter(|s| !s.trim().is_empty())
                            .ok_or_else(|| {
                                Error::new("invalid-instruction-preset", 400)
                                    .with_details(json!({"preset": preset_val}))
                            })?;
                        normalized.push(json!({"type": "instructions", "preset": preset}));
                    }
                } else if let Some(inst) = obj.get("instructions").and_then(Value::as_str) {
                    normalized.push(json!({"type": "instructions", "instructions": inst}));
                } else {
                    return Err(Error::new("invalid-instruction-preset", 400));
                }
            }
            "tools" => {
                let Some(tools_val) = obj.get("tools") else {
                    return Err(Error::new("invalid-directive", 400)
                        .with_details(json!({"field": "tools"})));
                };
                if tools_val.is_null() {
                    normalized.push(json!({"type": "tools", "tools": Value::Null}));
                } else {
                    let arr = tools_val.as_array().ok_or_else(|| {
                        Error::new("invalid-directive", 400)
                            .with_details(json!({"field": "tools"}))
                    })?;
                    let mut seen_t = HashSet::new();
                    let mut dedup = Vec::new();
                    for v in arr {
                        let t = v.as_str().ok_or_else(|| {
                            Error::new("invalid-directive", 400)
                                .with_details(json!({"field": "tools"}))
                        })?;
                        if seen_t.insert(t.to_owned()) {
                            dedup.push(json!(t));
                        }
                    }
                    normalized.push(json!({"type": "tools", "tools": dedup}));
                }
            }
            "skills" => {
                let arr = obj
                    .get("skills")
                    .and_then(Value::as_array)
                    .ok_or_else(|| {
                        Error::new("invalid-input", 400)
                            .with_details(json!({"field": "skills"}))
                    })?;
                let mut seen_s = HashSet::new();
                let mut dedup = Vec::with_capacity(arr.len());
                for v in arr {
                    let s = v.as_str().ok_or_else(|| {
                        Error::new("invalid-skill-id", 400)
                            .with_details(json!({"skillId": v}))
                    })?;
                    if !crate::definitions::skill::is_valid_skill_id(s) {
                        return Err(Error::new("invalid-skill-id", 400)
                            .with_details(json!({"skillId": s})));
                    }
                    if seen_s.insert(s.to_owned()) {
                        dedup.push(Value::String(s.to_owned()));
                    }
                }
                normalized.push(json!({"type": "skills", "skills": dedup}));
            }
            "timeout" => {
                let Some(raw) = obj
                    .get("turnDurationMs")
                    .or_else(|| obj.get("turn_duration_ms"))
                else {
                    return Err(Error::new("invalid-limits", 400)
                        .with_details(json!({"field": "turnDurationMs"})));
                };
                if raw.is_null() {
                    // Explicit `timeout(null)` clears `activeBinding.turnDurationMs` (does not fall back to profile limits).
                    normalized.push(json!({"type": "timeout", "turnDurationMs": Value::Null}));
                } else {
                    let dur = raw.as_u64().filter(|n| *n >= 1).ok_or_else(|| {
                        Error::new("invalid-limits", 400)
                            .with_details(json!({"field": "turnDurationMs"}))
                    })?;
                    normalized.push(json!({"type": "timeout", "turnDurationMs": dur}));
                }
            }
            "allowAskUser" => {
                let flag = obj
                    .get("allowAskUser")
                    .or_else(|| obj.get("allow_ask_user"))
                    .and_then(Value::as_bool)
                    .ok_or_else(|| {
                        Error::new("invalid-directive", 400)
                            .with_details(json!({"field": "allowAskUser"}))
                    })?;
                normalized.push(json!({"type": "allowAskUser", "allowAskUser": flag}));
            }
            "settlePolicy" => {
                for k in obj.keys() {
                    if !matches!(k.as_str(), "type" | "preset") {
                        return Err(Error::new("invalid-directive", 400)
                            .with_details(json!({"field": format!("settlePolicy.{k}")})));
                    }
                }
                let Some(preset_val) = obj.get("preset") else {
                    return Err(Error::new("invalid-settle-preset", 400)
                        .with_details(json!({"field": "settlePolicy.preset"})));
                };
                if preset_val.is_null() {
                    normalized.push(json!({"type": "settlePolicy", "preset": Value::Null}));
                } else {
                    let preset = preset_val
                        .as_str()
                        .filter(|s| !s.trim().is_empty())
                        .ok_or_else(|| {
                            Error::new("invalid-settle-preset", 400)
                                .with_details(json!({"field": "settlePolicy.preset"}))
                        })?;
                    normalized.push(json!({"type": "settlePolicy", "preset": preset}));
                }
            }
            _ => return Err(Error::new("invalid-directive", 400)),
        }
    }

    let fingerprint = canonical_directive_fingerprint(
        control,
        &normalized,
        cancel_running_tools,
        cascade_children,
        reclaim_queued_inputs,
    );

    Ok(NormalizedDirective {
        behaviors: normalized,
        cancel_running_tools,
        cascade_children,
        has_message,
        has_image,
        fingerprint,
    })
}

/// Live-surface semantic validation for a non-replayed directive (skill registration/allowance,
/// tool-pool boundary, instruction/settle presets, `allowAskUser` monotonicity, `binding_fallback`
/// preflight, model/effort/maxOutputTokens compatibility, and image modality support).
#[allow(clippy::too_many_arguments)]
pub(crate) fn validate_directive_against_surface(
    session_id: &str,
    control: &str,
    parsed: &NormalizedDirective,
    conv: &Value,
    profile: &ProfileDefinition,
    surface: &EffectiveSurface,
    binding_fallback: &BindingFallbackPolicy,
    pending_directives: &[Value],
    current_request_id: Option<&str>,
) -> Result<()> {
    if control == "cancel" {
        return Ok(());
    }

    let pool_boundary = conversation_pool_boundary_tools(conv, profile, surface);
    let allowed_skills = effective_allowed_skill_ids(profile, surface.skills());
    let normalized = &parsed.behaviors;

    for b in normalized {
        match b["type"].as_str() {
            Some("instructions") => {
                if let Some(preset) = b.get("preset").and_then(Value::as_str)
                    && !profile.instruction_presets.contains_key(preset)
                {
                    return Err(Error::new("invalid-instruction-preset", 400)
                        .with_details(json!({"preset": preset})));
                }
            }
            Some("tools") => {
                if let Some(arr) = b.get("tools").and_then(Value::as_array) {
                    for v in arr {
                        if let Some(t) = v.as_str()
                            && !pool_boundary.contains(t)
                        {
                            return Err(Error::new("tool-outside-pool", 403)
                                .with_details(json!({"tool": t})));
                        }
                    }
                }
            }
            Some("skills") => {
                if let Some(arr) = b.get("skills").and_then(Value::as_array) {
                    let ids: Vec<String> = arr
                        .iter()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect();
                    let _ = validate_explicit_skill_ids(&ids, surface.skills(), &allowed_skills)?;
                }
            }
            Some("allowAskUser") => {
                if b["allowAskUser"].as_bool() == Some(true) {
                    // P0-3: Monotonicity guard — cannot enable `allowAskUser: true` via Directive when
                    // `Profile.humanInteraction.allowAskUser` did not authorize it!
                    let profile_allows_ask = profile
                        .human_interaction
                        .as_ref()
                        .is_some_and(|h| h.allow_ask_user);
                    if !profile_allows_ask {
                        return Err(Error::new("invalid-directive", 400).with_details(json!({
                            "field": "allowAskUser",
                            "reason": "profile-disallows-ask-user",
                        })));
                    }
                }
            }
            Some("settlePolicy") => {
                if let Some(preset) = b.get("preset").and_then(Value::as_str)
                    && !profile.settle_presets.contains_key(preset)
                {
                    return Err(Error::new("invalid-settle-preset", 400).with_details(json!({
                        "field": "settlePolicy.preset",
                        "preset": preset,
                    })));
                }
            }
            _ => {}
        }
    }

    // Pre-flight validate merged target binding B_next BEFORE any state mutation or stream abort!
    // Replay persisted `activeBinding` + queued persisted `pending-directive`s with
    // `binding_fallback`, then apply caller's explicit `normalized` behaviors and validate
    // strictly (explicit bad caller args ALWAYS fail with 400).
    let cid = conv["conversationId"].as_str().unwrap_or_default();
    let explicit_empty_effort = normalized.iter().any(|b| {
        b["type"].as_str() == Some("effort")
            && b.get("effort").and_then(Value::as_str) == Some("")
    });
    let explicit_max_out_opt = normalized
        .iter()
        .find(|b| b["type"].as_str() == Some("maxOutputTokens"))
        .and_then(|b| b["maxOutputTokens"].as_u64());

    let project_and_validate = |target_snap: &HostSurfaceSnapshot,
                                target_prof: &ProfileDefinition|
     -> Result<(String, Value)> {
        let provs = &target_snap.providers;
        let mut cur_binding = conv["activeBinding"].clone();
        let mut has_queued_deltas = false;

        let mut replay_pd = |pd: &Value, binding: &mut Value| -> Result<()> {
            if let Some(p_behaviors) = pd["behaviors"].as_array()
                && !p_behaviors.is_empty()
            {
                if !has_queued_deltas {
                    let resolved = resolve_binding_with_fallback(
                        target_snap,
                        binding_fallback,
                        BindingFallbackPhase::Execution,
                        session_id,
                        cid,
                        target_prof,
                        binding,
                    )?;
                    if let Some(upd) = resolved.updated_active_binding {
                        *binding = upd;
                    }
                    has_queued_deltas = true;
                }
                *binding = apply_binding_behaviors(
                    binding,
                    p_behaviors,
                    Some(target_prof),
                    Some(provs),
                );
                let resolved_after = resolve_binding_with_fallback(
                    target_snap,
                    binding_fallback,
                    BindingFallbackPhase::Execution,
                    session_id,
                    cid,
                    target_prof,
                    binding,
                )?;
                if let Some(upd) = resolved_after.updated_active_binding {
                    *binding = upd;
                }
            }
            Ok(())
        };

        let lc = conv["lifecycle"].as_str();
        if lc == Some("active") {
            for pd in pending_directives {
                if pd["control"].as_str() != Some("interrupt") {
                    continue;
                }
                if current_request_id.is_some()
                    && pd["requestId"].as_str() == current_request_id
                {
                    break;
                }
                replay_pd(pd, &mut cur_binding)?;
            }
            for pd in pending_directives {
                if pd["control"].as_str() != Some("steer") {
                    continue;
                }
                if current_request_id.is_some()
                    && pd["requestId"].as_str() == current_request_id
                {
                    break;
                }
                replay_pd(pd, &mut cur_binding)?;
            }
            if control == "followUp" {
                for pd in pending_directives {
                    if pd["control"].as_str() != Some("followUp") {
                        continue;
                    }
                    if current_request_id.is_some()
                        && pd["requestId"].as_str() == current_request_id
                    {
                        break;
                    }
                    replay_pd(pd, &mut cur_binding)?;
                }
            }
        } else if lc == Some("idle") && control == "followUp" {
            for pd in pending_directives {
                if current_request_id.is_some()
                    && pd["requestId"].as_str() == current_request_id
                {
                    break;
                }
                replay_pd(pd, &mut cur_binding)?;
            }
        }

        let (base_binding, _) = resolve_baseline_before_explicit_behaviors(
            target_snap,
            binding_fallback,
            BindingFallbackPhase::Execution,
            session_id,
            cid,
            target_prof,
            &cur_binding,
            normalized,
        )?;
        let next_binding = apply_binding_behaviors(
            &base_binding,
            normalized,
            Some(target_prof),
            Some(provs),
        );
        let eff_model = next_binding["model"]
            .as_str()
            .unwrap_or(&target_prof.models.default);
        let eff_effort = if explicit_empty_effort {
            Some("")
        } else {
            resolve_effective_effort(&next_binding)
        };
        let (_provider, entry, _resolved_max) = validate_model_for_profile(
            target_prof,
            provs,
            eff_model,
            eff_effort,
            explicit_max_out_opt,
        )?;
        Ok((eff_model.to_owned(), entry.clone()))
    };

    let (eff_model, entry) = project_and_validate(&surface.core, profile)?;
    // Dual-surface active validation: when a pinned core snapshot differs from the live surface
    // (active steer/interrupt after `update_surface`), also validate B_next against liveSurface
    // so explicit retired models or tightened allowed lists cannot be committed onto the conversation.
    if !std::sync::Arc::ptr_eq(&surface.core, &surface.dynamic) {
        let pk = conv["profileKey"].as_str().unwrap_or_default();
        let live_prof = surface.dynamic.profiles.get(pk).ok_or_else(|| {
            Error::new("profile-not-found", 404).with_details(json!({"profileId": pk}))
        })?;
        let _ = project_and_validate(&surface.dynamic, live_prof)?;
    }
    if parsed.has_image && !model_supports_image(&entry) {
        return Err(Error::new("modality-not-supported", 400).with_details(json!({
            "model": eff_model,
            "modality": "image",
        })));
    }

    Ok(())
}
