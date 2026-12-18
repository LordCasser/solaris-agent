//! System prompt assembly (Layer 1–4b) and KV-cache-preserving message projection
//! (including multimodal `image` resolution, text-only model placeholder fallback,
//! and origin-model-bound reasoning signature stripping across model/provider switches).

use std::path::Path;

use serde_json::{Value, json};

use crate::runtime::prompts::{
    ask_user_prompt, baseline_prompt, delegation_prompt, guard_prompt, scheduling_base_prompt,
    submit_output_prompt, task_board_prompt,
};
use crate::runtime::tools::image_artifact::{load_stored_image_base64, omitted_image_placeholder};
use crate::definitions::{ProfileDefinition, ToolDefinition, ToolDiscoveryMode};
use crate::runtime::tools::registry::AssembledTools;
use crate::errors::Result;

use super::units::project_effective_messages;

const MANAGE_AND_COMMUNICATE_PROMPT: &str = "<conversation_collaboration>\n\
Coordinate with existing child and peer conversations using the mounted `conversation_*` tools:\n\
- `conversation_observe`: inspect target conversation status (`wait: false`, returning `lifecycle`, `retention`, `acceptsSend`, `lastTurnId`, and `closedAt` when closed) or suspend zero-slot waiting for settlement/delegation/messages (`wait: true`).\n\
- `conversation_ask`: ask a read-only question against another conversation's closed context without interrupting its active turn (also works on permanently `closed` conversations).\n\
- `conversation_delegate`: formally delegate a tracked sub-task (`prompt`, optional `artifactRefs`) to an existing non-closed, non-paused conversation (`1 delegation = 1 dedicated Turn`). Your current turn waits for active delegations before settling and receives bounded `delegation_settled` events automatically unless already observed.\n\
- `conversation_send`: deliver a durable non-blocking message to a non-closed conversation's inbox (wakes `idle` persistent targets unless `autoWake: false`; queues durably on `paused` targets without auto-waking; does not block your turn's completion gate). Never retry `conversation_send` against a `closed` conversation (`acceptsSend: false`): use `conversation_ask` for read-only follow-up.\n\
- `conversation_cancel`: cancel a strict descendant conversation's active turn and subtree (persistent targets return to `idle`).\n\
- `conversation_terminate`: permanently terminate a strict descendant conversation and its non-closed descendant subtree to free slots in `maxOpenChildren`.\n\
Native runtime events (`conversation_consulted`, `conversation_inbox_delivery`, `delegation_assigned`, `delegation_settled`) in history record prior consultations, inbound messages, and delegated work.\n\
</conversation_collaboration>";

const COMMUNICATION_ONLY_PROMPT: &str = "<conversation_collaboration>\n\
Coordinate with peer conversations using the mounted `conversation_*` tools:\n\
- `conversation_observe`: inspect target conversation status (`wait: false`, returning `lifecycle`, `retention`, `acceptsSend`, `lastTurnId`, and `closedAt` when closed) or suspend zero-slot waiting for settlement/delegation/messages (`wait: true`).\n\
- `conversation_ask`: ask a read-only question against another conversation's closed context without interrupting its active turn (also works on permanently `closed` conversations).\n\
- `conversation_delegate`: formally delegate a tracked sub-task (`prompt`, optional `artifactRefs`) to an existing non-closed, non-paused conversation (`1 delegation = 1 dedicated Turn`). Your current turn waits for active delegations before settling and receives bounded `delegation_settled` events automatically unless already observed.\n\
- `conversation_send`: deliver a durable non-blocking message to a non-closed conversation's inbox (wakes `idle` persistent targets unless `autoWake: false`; queues durably on `paused` targets without auto-waking; does not block your turn's completion gate). Never retry `conversation_send` against a `closed` conversation (`acceptsSend: false`, `target-closed`): use `conversation_ask` for read-only follow-up.\n\
Native runtime events (`conversation_consulted`, `conversation_inbox_delivery`, `delegation_assigned`, `delegation_settled`) in history record prior consultations, inbound messages, and delegated work.\n\
</conversation_collaboration>";

const DISCOVERY_GUIDANCE: &str = "Use search_tools({ query, group?, limit? }) to discover deferred tools, or search_tools({ names }) to admit exact canonical names. Only exact names auto-admit; call active tools directly.";

const RECALL_CONTEXT_PROMPT: &str = "<recall_context>\n\
Compacted history anchors include a `<unit_spine>` index of replaced units (`u_<N>`). To inspect exact archived details without guessing:\n\
1. Search compacted units by keywords/identifiers: `recall_context({ query, cursor?, limit? })` (returns matching `unitId`s, `±1` neighbors, and `hitOffset` byte coordinates).\n\
2. Read closed units in order: `recall_context({ startUnitId, endUnitId?, detail?, limit? })` (`detail: \"compact\"` folds large tool payloads with `resumeOffset`; follow `nextStartUnitId` when `hasMore` is true).\n\
3. Read any folded message or tool-call arguments losslessly by UTF-8 byte slice: `recall_context({ messageIndex, callId?, offset?, limit? })`.\n\
</recall_context>";

fn single_line_summary_256(text: &str) -> String {
    let normalized = text.replace("\r\n", " ").replace(['\r', '\n'], " ");
    crate::records::delegation::truncate_utf8_bytes(&normalized, 256)
}

fn deferred_tools_prompt(profile: &ProfileDefinition, pool: &[ToolDefinition]) -> String {
    use super::request::{format_bounded_section_line, xml_escape};
    use crate::definitions::skill::DEFAULT_CATALOG_BUDGET_TOKENS;
    const MAX_BYTES: usize = DEFAULT_CATALOG_BUDGET_TOKENS * 3;
    let footer = format!("{DISCOVERY_GUIDANCE}\n</deferred_tools>");
    if profile.effective_tool_pool().discovery == ToolDiscoveryMode::Always {
        return format!("<deferred_tools>\n{footer}");
    }

    let mut tools: Vec<_> = pool.iter().collect();
    tools.sort_unstable_by_key(|t| (t.effective_group(), t.name.as_str()));
    let mut catalog = format!(
        "<deferred_tools mode=\"inline\" total=\"{}\">\n",
        pool.len()
    );
    let mut fits_inline = true;
    for t in tools {
        let desc = single_line_summary_256(&t.description);
        let line = format!(
            "- [{}] {}: {}\n",
            xml_escape(t.effective_group()),
            xml_escape(&t.name),
            xml_escape(&desc),
        );
        if catalog.len() + line.len() + footer.len() > MAX_BYTES {
            fits_inline = false;
            break;
        }
        catalog.push_str(&line);
    }
    if fits_inline {
        catalog.push_str(&footer);
        return catalog;
    }
    let mut groups = std::collections::BTreeMap::new();
    for tool in pool {
        *groups.entry(tool.effective_group()).or_insert(0usize) += 1;
    }
    let entries: Vec<_> = groups
        .into_iter()
        .map(|(group, count)| format!("{} ({count})", xml_escape(group)))
        .collect();
    let mut summary = format!(
        "<deferred_tools mode=\"search\" total=\"{}\">\n",
        pool.len()
    );
    let available = MAX_BYTES.saturating_sub(summary.len() + footer.len() + 1);
    summary.push_str(&format_bounded_section_line("Groups", &entries, available));
    summary.push('\n');
    summary.push_str(&footer);
    summary
}

const CONVERSATION_CONFIGURE_GUIDANCE_LINE: &str =
    "- `conversation_configure`: update a strict descendant conversation's model and/or reasoning effort (`idle`/`paused` apply immediately without waking paused targets; `active` queues safely for the next boundary).";

fn render_collaboration_prompt(base: &str, can_configure: bool) -> String {
    if !can_configure {
        return base.to_owned();
    }
    if let Some(pos) = base.rfind("\n</conversation_collaboration>") {
        let mut out = String::with_capacity(base.len() + CONVERSATION_CONFIGURE_GUIDANCE_LINE.len() + 2);
        out.push_str(&base[..pos]);
        out.push('\n');
        out.push_str(CONVERSATION_CONFIGURE_GUIDANCE_LINE);
        out.push_str(&base[pos..]);
        out
    } else {
        format!("{base}\n{CONVERSATION_CONFIGURE_GUIDANCE_LINE}")
    }
}

pub(crate) fn assemble_system_prompt(
    profile: &ProfileDefinition,
    workspace_instructions: Option<&str>,
    active_binding: &Value,
    assembled: &AssembledTools,
    loaded_skills: &[(String, String)],
    skill_catalog_text: Option<&str>,
) -> String {
    let active_tool_defs = &assembled.tools;
    let mut parts: Vec<String> = Vec::new();

    // Layer 1: Foundation
    parts.push(
        if active_tool_defs.is_empty() {
            baseline_prompt()
        } else {
            guard_prompt()
        }
        .to_owned(),
    );

    // Global workspace instructions (placed after Layer 1 and before Layer 2).
    if let Some(ws) = workspace_instructions
        && !ws.trim().is_empty()
    {
        parts.push(ws.trim().to_owned());
    }

    // Layer 2: Profile instructions — resolved live from `instructionPreset` or `profile.instructions`
    // unless an explicit custom-text `activeBinding.instructions` override was applied via Directive.
    let inst = if let Some(preset_key) = active_binding["instructionPreset"]
        .as_str()
        .filter(|s| !s.is_empty())
    {
        profile
            .instruction_presets
            .get(preset_key)
            .map(String::as_str)
            .unwrap_or(profile.instructions.as_str())
    } else if let Some(custom) = active_binding["instructions"].as_str() {
        custom
    } else {
        profile.instructions.as_str()
    };
    if !inst.trim().is_empty() {
        parts.push(inst.trim().to_owned());
    }

    // Layer 3: Knowledge
    if let Some(ref knowledge) = profile.knowledge
        && let Some(ref st) = knowledge.static_text
        && !st.trim().is_empty()
    {
        parts.push(st.trim().to_owned());
    }
    if !loaded_skills.is_empty() {
        let blocks: Vec<String> = loaded_skills
            .iter()
            .map(|(id, content)| format!("<skill id=\"{id}\">\n{}\n</skill>", content.trim()))
            .collect();
        parts.push(blocks.join("\n"));
    }
    if let Some(cat) = skill_catalog_text
        && !cat.trim().is_empty()
    {
        parts.push(cat.trim().to_owned());
    }

    // Layer 4a: Built-in runtime guidance — strictly mounted ONLY when enabled!
    if assembled.has_submit_output {
        parts.push(submit_output_prompt().to_owned());
    }
    if assembled.can_spawn {
        parts.push(render_collaboration_prompt(delegation_prompt(), assembled.can_configure));
    } else if assembled.can_manage_children {
        parts.push(render_collaboration_prompt(
            MANAGE_AND_COMMUNICATE_PROMPT,
            assembled.can_configure,
        ));
    } else if assembled.can_comm {
        parts.push(COMMUNICATION_ONLY_PROMPT.to_owned());
    }
    if assembled.has_ask_user {
        parts.push(ask_user_prompt().to_owned());
    }
    if profile.task_board.is_some() {
        parts.push(task_board_prompt().to_owned());
    }
    if assembled.has_search_tools {
        parts.push(deferred_tools_prompt(profile, &assembled.effective_deferred_pool));
    }
    if assembled.has_recall_context {
        parts.push(RECALL_CONTEXT_PROMPT.to_owned());
    }
    if let Some(limit) = assembled.scheduling_limit
        && !active_tool_defs.is_empty()
    {
        parts.push(format!(
            "<tool_scheduling>\n{}\n</tool_scheduling>",
            scheduling_base_prompt(limit)
        ));
    }

    // Layer 4b: Domain tool usagePrompt — ONLY for currently active admitted tools!
    let mut usage_lines = Vec::new();
    for tdef in active_tool_defs {
        if let Some(ref up) = tdef.usage_prompt
            && !up.trim().is_empty()
        {
            usage_lines.push(format!(
                "<tool_usage name=\"{}\">\n{}\n</tool_usage>",
                tdef.name,
                up.trim()
            ));
        }
    }
    if !usage_lines.is_empty() {
        parts.push(usage_lines.join("\n"));
    }

    parts.join("\n\n")
}

fn project_parts_for_wire(
    base_content: &str,
    parts: &[Value],
    artifacts_dir: Option<&Path>,
    supports_image: bool,
) -> Result<(String, Option<Vec<Value>>)> {
    let has_image = parts.iter().any(|p| p["type"].as_str() == Some("image"));
    if !has_image {
        return Ok((base_content.to_owned(), None));
    }
    if !supports_image {
        let mut segments: Vec<String> = Vec::new();
        let mut saw_text = false;
        for p in parts {
            match p["type"].as_str() {
                Some("text") => {
                    if let Some(t) = p["text"].as_str()
                        && !t.is_empty()
                    {
                        saw_text = true;
                        segments.push(t.to_owned());
                    }
                }
                Some("image") => {
                    segments.push(omitted_image_placeholder(p));
                }
                _ => {}
            }
        }
        if !saw_text && !base_content.is_empty() {
            segments.insert(0, base_content.to_owned());
        }
        return Ok((segments.join("\n"), None));
    }

    let mut resolved = Vec::with_capacity(parts.len());
    for p in parts {
        match p["type"].as_str() {
            Some("text") => {
                resolved.push(json!({
                    "type": "text",
                    "text": p["text"].as_str().unwrap_or_default(),
                }));
            }
            Some("image") => {
                let b64 = match artifacts_dir {
                    Some(dir) => load_stored_image_base64(p, dir)?,
                    None => p["data"].as_str().unwrap_or_default().to_owned(),
                };
                let mut img_val = json!({
                    "type": "image",
                    "mediaType": p["mediaType"],
                    "bytes": p["bytes"],
                    "data": b64,
                });
                if let Some(r) = p
                    .get("artifactRef")
                    .and_then(Value::as_str)
                    .or_else(|| p.get("sha256").and_then(Value::as_str))
                {
                    img_val["ref"] = json!(r);
                }
                if let (Some(w), Some(h)) = (p.get("width"), p.get("height")) {
                    img_val["width"] = w.clone();
                    img_val["height"] = h.clone();
                }
                resolved.push(img_val);
            }
            _ => {}
        }
    }
    Ok((base_content.to_owned(), Some(resolved)))
}

fn filter_blocks_for_target_model(blocks: Option<&Value>, same_origin_model: bool) -> Value {
    let Some(arr) = blocks.and_then(Value::as_array) else {
        return json!([]);
    };
    if same_origin_model {
        return Value::Array(arr.clone());
    }
    let mut out = Vec::with_capacity(arr.len());
    for b in arr {
        if b["type"].as_str() == Some("reasoning") {
            let rtext = b["text"].as_str().unwrap_or_default();
            if !rtext.is_empty() {
                out.push(json!({"type": "reasoning", "text": rtext}));
            }
        } else {
            out.push(b.clone());
        }
    }
    Value::Array(out)
}

pub(crate) fn provider_tool_receipt_messages_for_model(
    messages: &[Value],
    artifacts_dir: Option<&Path>,
    supports_image: bool,
    active_model_key: Option<&str>,
    active_model_binding_hash: Option<&str>,
) -> Result<Vec<Value>> {
    let mut out = Vec::with_capacity(messages.len());
    for m in messages {
        match m["role"].as_str() {
            Some("event") => {
                let base = m.get("content").and_then(Value::as_str).unwrap_or_default();
                let (content_str, wire_parts) = match m.get("parts").and_then(Value::as_array) {
                    Some(parts) => {
                        project_parts_for_wire(base, parts, artifacts_dir, supports_image)?
                    }
                    None => (base.to_owned(), None),
                };
                let mut entry = json!({
                    "role": "event",
                    "event": m.get("event").and_then(Value::as_str).unwrap_or("runtime_event"),
                    "content": content_str,
                });
                if let Some(wp) = wire_parts {
                    entry["parts"] = Value::Array(wp);
                }
                out.push(entry);
            }
            Some("tool") => {
                let base = m.get("content").and_then(Value::as_str).unwrap_or_default();
                let (content_str, wire_parts) = match m.get("parts").and_then(Value::as_array) {
                    Some(parts) => {
                        project_parts_for_wire(base, parts, artifacts_dir, supports_image)?
                    }
                    None => (base.to_owned(), None),
                };
                let mut entry = json!({
                    "role": "tool",
                    "callId": m["callId"],
                    "content": content_str,
                });
                if m.get("isError").and_then(Value::as_bool) == Some(true) {
                    entry["isError"] = json!(true);
                }
                if let Some(wp) = wire_parts {
                    entry["parts"] = Value::Array(wp);
                }
                out.push(entry);
            }
            Some("assistant") => {
                // Reuse L2 `is_same_origin_model` as single source of truth
                // (rejects missing/empty `model`, foreign `model`, or foreign `modelBindingHash`).
                let same_origin = crate::llm::is_same_origin_model(
                    m,
                    active_model_key,
                    active_model_binding_hash,
                );
                let blocks = filter_blocks_for_target_model(m.get("blocks"), same_origin);
                let mut entry = json!({
                    "role": "assistant",
                    "content": m.get("content").and_then(Value::as_str).unwrap_or(""),
                    "blocks": blocks,
                });
                if let Some(mk) = m.get("model").and_then(Value::as_str) {
                    entry["model"] = json!(mk);
                }
                if let Some(bh) = m
                    .get("modelBindingHash")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    entry["modelBindingHash"] = json!(bh);
                }
                if let Some(tcs) = m["toolCalls"].as_array()
                    && !tcs.is_empty()
                {
                    let mapped: Vec<Value> = tcs
                        .iter()
                        .map(|tc| {
                            json!({
                                "id": tc["id"],
                                "name": tc["name"],
                                "arguments": tc["arguments"],
                            })
                        })
                        .collect();
                    entry["toolCalls"] = Value::Array(mapped);
                }
                out.push(entry);
            }
            _ => {
                let base = m.get("content").and_then(Value::as_str).unwrap_or("");
                let (content_str, wire_parts) = match m.get("parts").and_then(Value::as_array) {
                    Some(parts) => {
                        project_parts_for_wire(base, parts, artifacts_dir, supports_image)?
                    }
                    None => (base.to_owned(), None),
                };
                let mut entry = json!({
                    "role": m["role"],
                    "content": content_str,
                });
                if let Some(wp) = wire_parts {
                    entry["parts"] = Value::Array(wp);
                }
                out.push(entry);
            }
        }
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_model_messages_for_model(
    system_prompt: &str,
    raw_messages: &[Value],
    compaction_view: Option<&Value>,
    staged_events: &[Value],
    scheduling_messages: &[Value],
    artifacts_dir: Option<&Path>,
    supports_image: bool,
    active_model_key: Option<&str>,
    active_model_binding_hash: Option<&str>,
    spine_max_bytes: usize,
) -> Result<Vec<Value>> {
    let projected =
        project_effective_messages(raw_messages, compaction_view, staged_events, spine_max_bytes);
    let mut wire = vec![json!({"role": "system", "content": system_prompt})];
    wire.extend(provider_tool_receipt_messages_for_model(
        &projected,
        artifacts_dir,
        supports_image,
        active_model_key,
        active_model_binding_hash,
    )?);
    if !scheduling_messages.is_empty() {
        wire.extend(provider_tool_receipt_messages_for_model(
            &scheduling_messages,
            artifacts_dir,
            supports_image,
            active_model_key,
            active_model_binding_hash,
        )?);
    }
    Ok(wire)
}

/// Deterministically fold all historical `toolCalls` (`tool_use`) and `role: "tool"` (`tool_result`)
/// entries into tagged plain-text blocks for `sideband` requests running under
/// `SidebandToolsMode::Disabled` (design.md §7).
///
/// Guarantees ZERO bare `tool_use` / `tool_result` / `tool_calls` blocks when `tools` is omitted,
/// ensuring 100% HTTP 200 wire legality across `anthropic-messages`, `openai-responses`, and
/// `chat-completions`.
pub(crate) fn fold_tool_history_to_text(wire_messages: Vec<Value>) -> Vec<Value> {
    let mut out = Vec::with_capacity(wire_messages.len());
    for msg in wire_messages {
        match msg["role"].as_str() {
            Some("assistant") => {
                let Some(tcs) = msg.get("toolCalls").and_then(Value::as_array) else {
                    out.push(msg);
                    continue;
                };
                if tcs.is_empty() {
                    let mut cleaned = msg;
                    if let Some(obj) = cleaned.as_object_mut() {
                        obj.remove("toolCalls");
                    }
                    out.push(cleaned);
                    continue;
                }
                let mut call_lines = Vec::with_capacity(tcs.len());
                for tc in tcs {
                    let name = tc["name"].as_str().unwrap_or("tool");
                    let id = tc["id"].as_str().unwrap_or("");
                    let args = tc["arguments"].as_str().unwrap_or("{}");
                    call_lines.push(format!("[tool_call name={name} id={id}] {args}"));
                }
                let folded_text = call_lines.join("\n");
                let existing_content = msg.get("content").and_then(Value::as_str).unwrap_or("");
                let combined_content = if existing_content.is_empty() {
                    folded_text.clone()
                } else {
                    format!("{existing_content}\n{folded_text}")
                };
                let mut blocks: Vec<Value> = msg
                    .get("blocks")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter(|b| b["type"].as_str() != Some("reasoning"))
                    .cloned()
                    .collect();
                if !existing_content.is_empty()
                    && !blocks.iter().any(|b| b["type"].as_str() == Some("text"))
                {
                    blocks.push(json!({"type": "text", "text": existing_content}));
                }
                blocks.push(json!({"type": "text", "text": folded_text}));
                let mut entry = json!({
                    "role": "assistant",
                    "content": combined_content,
                    "blocks": blocks,
                });
                if let Some(mk) = msg.get("model") {
                    entry["model"] = mk.clone();
                }
                if let Some(bh) = msg
                    .get("modelBindingHash")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    entry["modelBindingHash"] = json!(bh);
                }
                out.push(entry);
            }
            Some("tool") => {
                let cid = msg["callId"].as_str().unwrap_or("");
                let is_err = msg["isError"].as_bool() == Some(true);
                let body = msg["content"].as_str().unwrap_or("");
                let header = if is_err {
                    format!("[tool_result id={cid} error=true]")
                } else {
                    format!("[tool_result id={cid}]")
                };
                let folded = if body.is_empty() {
                    header
                } else {
                    format!("{header}\n{body}")
                };
                let mut entry = json!({
                    "role": "user",
                    "content": folded,
                });
                if let Some(parts) = msg.get("parts").and_then(Value::as_array) {
                    let mut new_parts = vec![json!({"type": "text", "text": folded})];
                    for p in parts {
                        if p["type"].as_str() == Some("image") {
                            new_parts.push(p.clone());
                        }
                    }
                    entry["parts"] = Value::Array(new_parts);
                }
                out.push(entry);
            }
            _ => out.push(msg),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cross_model_assistant_strips_origin_bound_reasoning_keys_and_event_omits_meta() {
        let msgs = vec![
            json!({
                "role": "assistant",
                "model": "other/foreign-model",
                "content": "foreign",
                "blocks": [
                    {
                        "type": "reasoning",
                        "text": "foreign thought",
                        "signature": "sig_f",
                        "redactedData": "red_f",
                        "encryptedContent": "enc_f",
                        "reasoningId": "rs_f",
                        "reasoningFormat": "content",
                        "reasoningSummary": "f sum",
                    },
                    {
                        "type": "reasoning",
                        "text": "",
                        "redactedData": "red_empty_f",
                    },
                    {"type": "text", "text": "foreign"},
                ],
            }),
            json!({
                "role": "assistant",
                "model": "ds/deepseek-reasoner",
                "content": "real",
                "blocks": [
                    {
                        "type": "reasoning",
                        "text": "real thought",
                        "signature": "sig_real",
                        "redactedData": "red_real",
                        "encryptedContent": "enc_real",
                        "reasoningId": "rs_real",
                        "reasoningFormat": "content",
                        "reasoningSummary": "real sum",
                    },
                    {"type": "text", "text": "real"},
                ],
            }),
            json!({
                "role": "event",
                "event": "route_handoff",
                "content": "handoff body",
                "meta": {"fromModel": "other/foreign-model", "toModel": "ds/deepseek-reasoner"},
            }),
        ];

        let projected = provider_tool_receipt_messages_for_model(
            &msgs,
            None,
            false,
            Some("ds/deepseek-reasoner"),
            None,
        )
        .unwrap();

        let foreign_blocks = projected[0]["blocks"].as_array().unwrap();
        assert_eq!(foreign_blocks.len(), 2);
        assert_eq!(
            foreign_blocks[0],
            json!({"type": "reasoning", "text": "foreign thought"})
        );
        assert_eq!(foreign_blocks[1], json!({"type": "text", "text": "foreign"}));

        let real_r = &projected[1]["blocks"][0];
        assert_eq!(real_r["signature"], json!("sig_real"));
        assert_eq!(real_r["redactedData"], json!("red_real"));
        assert_eq!(real_r["encryptedContent"], json!("enc_real"));
        assert_eq!(real_r["reasoningId"], json!("rs_real"));
        assert_eq!(real_r["reasoningFormat"], json!("content"));
        assert_eq!(real_r["reasoningSummary"], json!("real sum"));

        assert_eq!(projected[2]["role"], json!("event"));
        assert_eq!(projected[2]["event"], json!("route_handoff"));
        assert_eq!(projected[2]["content"], json!("handoff body"));
        assert!(projected[2].get("meta").is_none());
    }
}

#[cfg(test)]
mod discovery_tests {
    use super::*;
    use crate::definitions::{ProfileOptions, ToolOptions, define_profile, define_tool};
    use std::sync::Arc;

    #[test]
    fn catalog_escapes_descriptions_bounds_verbose_entries_and_bounds_even_the_group_summary() {
        let profile =
            define_profile(ProfileOptions::new("demo", "Base", "provider/model")).unwrap();
        let mut tool = define_tool(ToolOptions::new(
            "find",
            "a < b & c\n- [fake] spoof: bad",
            json!({"type":"object"}),
            Arc::new(|_, _| panic!("not executed")),
        ))
        .unwrap();
        let small = deferred_tools_prompt(&profile, std::slice::from_ref(&tool));
        assert!(small.contains("mode=\"inline\" total=\"1\""));
        assert!(small.contains("a &lt; b &amp; c - [fake] spoof: bad"));
        assert!(!small.contains("\n- [fake]"));

        // One verbose tool description (8 KiB) must be truncated to 256 UTF-8 bytes and stay inline.
        let verbose = define_tool(ToolOptions::new(
            "verbose_tool",
            &"中".repeat(3000),
            json!({"type":"object"}),
            Arc::new(|_, _| panic!("not executed")),
        ))
        .unwrap();
        let inline_verbose = deferred_tools_prompt(&profile, &[verbose]);
        assert!(inline_verbose.contains("mode=\"inline\" total=\"1\""));
        assert!(inline_verbose.len() <= 6144);

        let groups: Vec<_> = (0..500)
            .map(|index| {
                tool.group = Some(format!("mcp:documents_{index}"));
                tool.clone()
            })
            .collect();
        let large = deferred_tools_prompt(&profile, &groups);
        assert!(large.len() <= 6144);
        assert!(large.contains("total=\"500\"") && large.contains(" more"));
        assert!(large.ends_with("</deferred_tools>"));
    }
}
