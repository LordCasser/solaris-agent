//! Frozen model request record, KV-identical wire payload builder, and unified Layer 7
//! transient tail notices (`task_board_notice`, `tool_changes_notice`).

use std::collections::BTreeSet;

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::definitions::ProfileDefinition;
use crate::errors::Result;
use crate::llm::chat_completions::estimate_input_tokens;
use crate::records::synthetic::{
    SYNTHETIC_TASK_BOARD_NOTICE_TOOL, SYNTHETIC_TOOL_CHANGES_NOTICE_TOOL,
};
use crate::records::task_board::load_task_board;
use crate::runtime::taskboard::compute_task_board_notice_from_meta;
use crate::runtime::tools::registry::AnnouncedToolPool;
use crate::storage::Journal;

use super::selection::ContextBudget;

pub(crate) const MAX_TOOL_CHANGES_BYTES: usize = 2048;

const TOOL_CHANGES_SEARCH_HINT: &str =
    "Use search_tools to discover and load deferred tools on demand.";

/// Unified transient Layer 7 tail notice (fixed order: `[task_board_notice, tool_changes_notice]`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Layer7Notice {
    pub name: &'static str,
    pub call_id: String,
    pub arguments: String,
    pub content: String,
}

impl Layer7Notice {
    pub(crate) fn to_record_json(&self) -> Value {
        json!({
            "name": self.name,
            "callId": self.call_id,
            "content": self.content,
        })
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_wire_payload(
    model_entry: &Value,
    messages: Vec<Value>,
    tools: Option<Vec<Value>>,
    max_output_tokens: u64,
    reasoning_effort: Option<&str>,
    tool_choice: Option<&str>,
    response_format: Option<Value>,
    active_model_key: Option<&str>,
    active_model_binding_hash: Option<&str>,
) -> Value {
    let wire_model = model_entry
        .get("wireModelId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| model_entry["id"].as_str().unwrap_or_default());
    let mut payload = json!({
        "model": wire_model,
        "messages": messages,
        "maxOutputTokens": max_output_tokens,
    });
    if let Some(amk) = active_model_key.filter(|s| !s.is_empty()) {
        payload["activeModelKey"] = json!(amk);
    }
    if let Some(abh) = active_model_binding_hash.filter(|s| !s.is_empty()) {
        payload["activeModelBindingHash"] = json!(abh);
    }
    if let Some(tlist) = tools {
        let non_empty = !tlist.is_empty();
        payload["tools"] = Value::Array(tlist);
        // P2-2: Only include toolChoice when tools is non-empty!
        if non_empty && let Some(choice) = tool_choice {
            payload["toolChoice"] = json!(choice);
        }
    }
    if let Some(eff) = reasoning_effort {
        payload["reasoningEffort"] = json!(eff);
    }
    if let Some(fmt) = response_format {
        payload["responseFormat"] = fmt;
    }
    payload
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_request_record(
    request_ref: &str,
    purpose: &str,
    owner: Value,
    model_key: &str,
    provider_id: &str,
    payload: &Value,
    budget: &ContextBudget,
    created_at: &str,
    model_binding_hash: Option<&str>,
) -> Value {
    let est = estimate_input_tokens(payload);
    let mut rec = json!({
        "requestRef": request_ref,
        "purpose": purpose,
        "owner": owner,
        "model": model_key,
        "provider": provider_id,
        "estimatedInputTokens": est,
        "budget": budget.to_json(),
        "createdAt": created_at,
    });
    if let Some(bh) = model_binding_hash.filter(|s| !s.is_empty()) {
        rec["modelBindingHash"] = json!(bh);
    }
    rec
}

/// Find the `announcedToolPool` of the most recent durably committed `purpose == "turn"` request
/// on the current timeline branch for `conversation_id` using O(1) shallow `pread` (never
/// reading `request.messages` or historical messages).
pub(crate) fn find_last_committed_turn_announced_pool(
    journal: &Journal,
    conversation_id: &str,
) -> Result<Option<AnnouncedToolPool>> {
    let Some(pool_val) = journal.find_last_committed_turn_announced_pool_json(conversation_id)?
    else {
        return Ok(None);
    };
    Ok(AnnouncedToolPool::from_json(&pool_val))
}

fn xml_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            c => out.push(c),
        }
    }
    out
}

fn format_bounded_section_line(label: &str, entries: &[String], max_bytes: usize) -> String {
    let prefix = format!("{label}: ");
    let full = format!("{prefix}{}", entries.join(", "));
    if full.len() <= max_bytes {
        return full;
    }
    // Greedily pack entries at entry boundaries while preserving `... and N more` suffix.
    let mut chosen: Vec<&str> = Vec::new();
    for (idx, entry) in entries.iter().enumerate() {
        let remaining_after = entries.len() - (idx + 1);
        let mut candidate = String::from(&prefix);
        for (j, prev) in chosen.iter().enumerate() {
            if j > 0 {
                candidate.push_str(", ");
            }
            candidate.push_str(prev);
        }
        if !chosen.is_empty() {
            candidate.push_str(", ");
        }
        candidate.push_str(entry);
        if remaining_after > 0 {
            candidate.push_str(&format!(", ... and {remaining_after} more"));
        }
        if candidate.len() <= max_bytes {
            chosen.push(entry.as_str());
        } else {
            break;
        }
    }
    if chosen.is_empty() {
        format!("{prefix}... and {} more", entries.len())
    } else {
        let omitted = entries.len() - chosen.len();
        if omitted == 0 {
            format!("{prefix}{}", chosen.join(", "))
        } else {
            format!("{prefix}{}, ... and {omitted} more", chosen.join(", "))
        }
    }
}

fn render_tool_changes_xml(
    sections: &[(&str, Vec<String>)],
    has_search_tools: bool,
) -> String {
    let non_empty: Vec<(&str, &[String])> = sections
        .iter()
        .filter(|(_, items)| !items.is_empty())
        .map(|(lbl, items)| (*lbl, items.as_slice()))
        .collect();
    if non_empty.is_empty() {
        return String::new();
    }

    let header = "<tool_changes>\n";
    let footer = if has_search_tools {
        format!("\n{TOOL_CHANGES_SEARCH_HINT}\n</tool_changes>")
    } else {
        "\n</tool_changes>".to_owned()
    };

    // Fast path: full untruncated rendering fits within 2048 UTF-8 bytes.
    let full_lines: Vec<String> = non_empty
        .iter()
        .map(|(lbl, items)| format!("{lbl}: {}", items.join(", ")))
        .collect();
    let full_doc = format!("{header}{}{footer}", full_lines.join("\n"));
    if full_doc.len() <= MAX_TOOL_CHANGES_BYTES {
        return full_doc;
    }

    // Bounded path: allocate remaining byte budget cleanly across sections at entry boundaries.
    let newline_bytes = non_empty.len().saturating_sub(1);
    let total_body_budget = MAX_TOOL_CHANGES_BYTES
        .saturating_sub(header.len())
        .saturating_sub(footer.len())
        .saturating_sub(newline_bytes);

    let min_placeholders: Vec<usize> = non_empty
        .iter()
        .map(|(lbl, items)| format!("{lbl}: ... and {} more", items.len()).len())
        .collect();

    let mut remaining_budget = total_body_budget;
    let mut rendered_lines: Vec<String> = Vec::with_capacity(non_empty.len());
    for (i, (lbl, items)) in non_empty.iter().enumerate() {
        let reserved_for_rest: usize = min_placeholders[i + 1..].iter().sum();
        let allowed_for_this = remaining_budget.saturating_sub(reserved_for_rest);
        let line = format_bounded_section_line(lbl, items, allowed_for_this);
        remaining_budget = remaining_budget.saturating_sub(line.len());
        rendered_lines.push(line);
    }

    format!("{header}{}{footer}", rendered_lines.join("\n"))
}

/// Compute Layer 7 `<tool_changes>` notice by diffing `curr` against the last durably committed
/// `purpose == "turn"` baseline `prev` (design.md §6.2).
///
/// - Suppressed when `prev` is `None` (first turn on branch).
/// - Whole-group add/remove emits ONLY group-level lines (`Added/Removed groups: <g> [<kind>]`).
/// - Surviving-group internal diff merges into `Added/Removed tools:`.
/// - Strictly bounded to `<= 2048` UTF-8 bytes truncating at entry boundaries.
/// - Appends `search_tools` guidance ONLY when `has_search_tools` is true.
pub(crate) fn compute_tool_changes_notice(
    prev: Option<&AnnouncedToolPool>,
    curr: &AnnouncedToolPool,
    has_search_tools: bool,
) -> Option<Layer7Notice> {
    let prev = prev?;

    let mut added_groups: Vec<String> = Vec::new();
    let mut removed_groups: Vec<String> = Vec::new();
    let mut added_tools_set: BTreeSet<String> = BTreeSet::new();
    let mut removed_tools_set: BTreeSet<String> = BTreeSet::new();

    for (gid, grp) in &curr.groups {
        if !prev.groups.contains_key(gid) {
            added_groups.push(format!("{} [{}]", xml_escape(gid), xml_escape(&grp.kind)));
        }
    }
    for (gid, grp) in &prev.groups {
        if !curr.groups.contains_key(gid) {
            removed_groups.push(format!("{} [{}]", xml_escape(gid), xml_escape(&grp.kind)));
        }
    }

    // Standalone core tool diff
    let prev_standalone: BTreeSet<&str> = prev.standalone.iter().map(String::as_str).collect();
    let curr_standalone: BTreeSet<&str> = curr.standalone.iter().map(String::as_str).collect();
    for t in curr_standalone.difference(&prev_standalone) {
        added_tools_set.insert((*t).to_owned());
    }
    for t in prev_standalone.difference(&curr_standalone) {
        removed_tools_set.insert((*t).to_owned());
    }

    // Surviving-group internal tool diff
    for (gid, curr_grp) in &curr.groups {
        let Some(prev_grp) = prev.groups.get(gid) else {
            continue;
        };
        let prev_t: BTreeSet<&str> = prev_grp.tools.iter().map(String::as_str).collect();
        let curr_t: BTreeSet<&str> = curr_grp.tools.iter().map(String::as_str).collect();
        for t in curr_t.difference(&prev_t) {
            added_tools_set.insert((*t).to_owned());
        }
        for t in prev_t.difference(&curr_t) {
            removed_tools_set.insert((*t).to_owned());
        }
    }

    if added_groups.is_empty()
        && removed_groups.is_empty()
        && added_tools_set.is_empty()
        && removed_tools_set.is_empty()
    {
        return None;
    }

    let added_tools: Vec<String> = added_tools_set.iter().map(|s| xml_escape(s)).collect();
    let removed_tools: Vec<String> = removed_tools_set.iter().map(|s| xml_escape(s)).collect();

    let sections = vec![
        ("Added groups", added_groups),
        ("Removed groups", removed_groups),
        ("Added tools", added_tools),
        ("Removed tools", removed_tools),
    ];
    let content = render_tool_changes_xml(&sections, has_search_tools);
    if content.is_empty() {
        return None;
    }

    let digest = format!("{:x}", Sha256::digest(content.as_bytes()));
    Some(Layer7Notice {
        name: SYNTHETIC_TOOL_CHANGES_NOTICE_TOOL,
        call_id: format!("syn_tc_{}", &digest[..12]),
        arguments: "{}".to_owned(),
        content,
    })
}

/// Build the unified ordered Layer 7 notices (`[task_board_notice, tool_changes_notice]`).
/// Shared between `project_context_budget` and `turn_driver::build_step_payload`.
pub(crate) fn build_layer7_notices(
    journal: &Journal,
    conversation_id: &str,
    profile: &ProfileDefinition,
    comp_view: Option<&Value>,
    curr_announced_pool: &AnnouncedToolPool,
    has_search_tools: bool,
) -> Result<Vec<Layer7Notice>> {
    let mut notices = Vec::new();
    if let Some(ref tb_cfg) = profile.task_board {
        let board = load_task_board(journal.working_set(), conversation_id);
        let slots = journal.active_conversation_messages_meta(conversation_id);
        if let Some(tb) = compute_task_board_notice_from_meta(
            board.as_ref(),
            slots,
            comp_view,
            tb_cfg.stale_steps_reminder,
        ) {
            notices.push(Layer7Notice {
                name: SYNTHETIC_TASK_BOARD_NOTICE_TOOL,
                call_id: tb.call_id,
                arguments: json!({"reason": tb.reason, "rev": tb.rev}).to_string(),
                content: tb.content,
            });
        }
    }
    let prev_pool = find_last_committed_turn_announced_pool(journal, conversation_id)?;
    if let Some(tc) =
        compute_tool_changes_notice(prev_pool.as_ref(), curr_announced_pool, has_search_tools)
    {
        notices.push(tc);
    }
    Ok(notices)
}

/// Single shared projection appending all Layer 7 transient notices as trailing synthetic tool pairs.
pub(crate) fn append_layer7_notices(wire_msgs: &mut Vec<Value>, notices: &[Layer7Notice]) {
    for notice in notices {
        wire_msgs.push(json!({
            "role": "assistant",
            "content": "",
            "blocks": [],
            "synthetic": true,
            "toolCalls": [{
                "id": notice.call_id,
                "name": notice.name,
                "arguments": notice.arguments,
            }],
        }));
        wire_msgs.push(json!({
            "role": "tool",
            "callId": notice.call_id,
            "content": notice.content,
            "synthetic": true,
        }));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::tools::registry::AnnouncedToolGroup;

    #[test]
    fn tool_changes_whole_group_and_surviving_group_and_2048_bound() {
        let mut prev = AnnouncedToolPool::default();
        prev.standalone = vec!["core_a".into(), "core_b".into()];
        prev.groups.insert(
            "mcp:github".into(),
            AnnouncedToolGroup {
                kind: "mcp".into(),
                tools: vec!["gh_a".into(), "gh_b".into()],
            },
        );
        prev.groups.insert(
            "mcp:old".into(),
            AnnouncedToolGroup {
                kind: "mcp".into(),
                tools: vec!["old_1".into()],
            },
        );

        let mut curr = AnnouncedToolPool::default();
        curr.standalone = vec!["core_a".into(), "core_c".into()];
        curr.groups.insert(
            "mcp:github".into(),
            AnnouncedToolGroup {
                kind: "mcp".into(),
                tools: vec!["gh_a".into(), "gh_c".into()],
            },
        );
        curr.groups.insert(
            "mcp:jira".into(),
            AnnouncedToolGroup {
                kind: "mcp".into(),
                tools: vec!["jira_1".into(), "jira_2".into()],
            },
        );

        // First turn (prev == None) is always suppressed.
        assert!(compute_tool_changes_notice(None, &curr, true).is_none());

        let notice = compute_tool_changes_notice(Some(&prev), &curr, true).unwrap();
        assert!(notice.content.contains("Added groups: mcp:jira [mcp]"));
        assert!(notice.content.contains("Removed groups: mcp:old [mcp]"));
        assert!(!notice.content.contains("jira_1"));
        assert!(!notice.content.contains("old_1"));
        assert!(notice.content.contains("Added tools: core_c, gh_c"));
        assert!(notice.content.contains("Removed tools: core_b, gh_b"));
        assert!(notice.content.contains(TOOL_CHANGES_SEARCH_HINT));

        // Without search_tools mounted, hint line MUST be omitted!
        let notice_no_hint = compute_tool_changes_notice(Some(&prev), &curr, false).unwrap();
        assert!(!notice_no_hint.content.contains(TOOL_CHANGES_SEARCH_HINT));

        // 2048-byte UTF-8 boundary truncation test
        let mut huge_curr = AnnouncedToolPool::default();
        huge_curr.standalone = (0..300)
            .map(|i| format!("extremely_long_tool_identifier_{i:04}"))
            .collect();
        let bounded = compute_tool_changes_notice(Some(&AnnouncedToolPool::default()), &huge_curr, true)
            .unwrap();
        assert!(
            bounded.content.len() <= MAX_TOOL_CHANGES_BYTES,
            "expected <= 2048 bytes, got {}",
            bounded.content.len()
        );
        assert!(bounded.content.contains("... and "));
        assert!(bounded.content.contains("</tool_changes>"));
    }
}
