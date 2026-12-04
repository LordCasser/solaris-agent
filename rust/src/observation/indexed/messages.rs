//! Branch-aware message paging, message outlines, branches, turns (with read-time retryability),
//! last-response lookup, and inspector views.

use std::collections::{BTreeMap, HashSet};
use std::ops::Bound;

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::records::conversation::{
    CONVERSATION_PREFIX, SESSION_META_KEY, SESSION_SCHEMA_VERSION,
};
use crate::records::interaction::load_interactions;
use crate::records::summary::{MAX_PREVIEW_CHARS, truncate_unicode_scalars};
use crate::records::timeline::checked_timeline;
use crate::storage::{Journal, MsgSlot};

use super::types::{
    BranchSummary, InspectorSessionView, MAX_MESSAGES_PAGE_LIMIT, MAX_SAFE_INTEGER,
    MAX_SUMMARIES_LIMIT, MessageSummariesOptions, MessageSummary, MessageSummaryPage, MessagesPage,
    MessagesPageOptions, MessagesPageQuery,
};
use super::{resolve_branch_view, resolve_conversation_in_branch};

fn validate_messages_page_options(opts: &MessagesPageOptions) -> Result<()> {
    if let Some(mb) = opts.max_bytes
        && mb < 1
    {
        return Err(Error::new("invalid-arguments", 400)
            .with_details(json!({"field": "maxBytes", "maxBytes": mb})));
    }
    match opts.query {
        MessagesPageQuery::Latest { limit } => {
            if !(1..=MAX_MESSAGES_PAGE_LIMIT).contains(&limit) {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "limit", "limit": limit})));
            }
        }
        MessagesPageQuery::Before { index, limit } | MessagesPageQuery::After { index, limit } => {
            if index > MAX_SAFE_INTEGER {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "index", "index": index})));
            }
            if !(1..=MAX_MESSAGES_PAGE_LIMIT).contains(&limit) {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "limit", "limit": limit})));
            }
        }
        MessagesPageQuery::Around {
            index,
            before,
            after,
        } => {
            if index > MAX_SAFE_INTEGER {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "index", "index": index})));
            }
            if before > MAX_MESSAGES_PAGE_LIMIT {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "before", "before": before})));
            }
            if after > MAX_MESSAGES_PAGE_LIMIT {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "after", "after": after})));
            }
        }
    }
    Ok(())
}

/// Branch-aware, compact UTF-8 JSON byte-budgeted, O(page) lazy message paging.
pub(crate) fn project_messages_page(
    journal: &mut Journal,
    opts: &MessagesPageOptions,
) -> Result<MessagesPage> {
    validate_messages_page_options(opts)?;
    let resolved = resolve_branch_view(journal, opts.branch_id.as_deref())?;
    let cid = resolve_conversation_in_branch(
        journal,
        opts.conversation_id.as_deref(),
        resolved.branch_seqs.as_ref(),
    )?;

    let commit_seq = journal.seq();
    let (total_messages, min_idx, max_idx, candidates) = {
        let owned_slots: Option<BTreeMap<u64, MsgSlot>>;
        let slots: &BTreeMap<u64, MsgSlot> = match resolved.branch_seqs.as_ref() {
            None => match journal.active_conversation_messages_meta(&cid) {
                Some(s) => s,
                None => {
                    owned_slots = Some(BTreeMap::new());
                    owned_slots.as_ref().unwrap()
                }
            },
            Some(seqs) => {
                owned_slots = Some(journal.resolve_branch_messages_meta(&cid, Some(seqs)));
                owned_slots.as_ref().unwrap()
            }
        };

        let total_messages = slots.len();
        if total_messages == 0 {
            return Ok(MessagesPage {
                conversation_id: cid,
                branch_id: resolved.branch_id,
                commit_seq,
                total_messages: 0,
                items: Vec::new(),
                has_older: false,
                has_newer: false,
            });
        }

        let min_idx = *slots.keys().next().unwrap();
        let max_idx = *slots.keys().next_back().unwrap();

        let candidates: Vec<(u64, u64)> = match opts.query {
            MessagesPageQuery::Latest { limit } => slots
                .iter()
                .rev()
                .take(limit)
                .map(|(&idx, s)| (idx, s.seq))
                .collect(),
            MessagesPageQuery::Before { index, limit } => slots
                .range(..index)
                .rev()
                .take(limit)
                .map(|(&idx, s)| (idx, s.seq))
                .collect(),
            MessagesPageQuery::After { index, limit } => slots
                .range((Bound::Excluded(index), Bound::Unbounded))
                .take(limit)
                .map(|(&idx, s)| (idx, s.seq))
                .collect(),
            MessagesPageQuery::Around {
                index,
                before,
                after,
            } => {
                let lo = index.saturating_sub(before as u64);
                let hi = index.saturating_add(after as u64);
                let mut order = Vec::new();
                if let Some(anchor) = slots.get(&index) {
                    order.push((index, anchor.seq));
                }
                let left_desc: Vec<(u64, u64)> = slots
                    .range(lo..index)
                    .rev()
                    .map(|(&idx, s)| (idx, s.seq))
                    .collect();
                let right_asc: Vec<(u64, u64)> = slots
                    .range((Bound::Excluded(index), Bound::Included(hi)))
                    .map(|(&idx, s)| (idx, s.seq))
                    .collect();
                let max_steps = left_desc.len().max(right_asc.len());
                for step in 0..max_steps {
                    if let Some(&item) = left_desc.get(step) {
                        order.push(item);
                    }
                    if let Some(&item) = right_asc.get(step) {
                        order.push(item);
                    }
                }
                order
            }
        };
        (total_messages, min_idx, max_idx, candidates)
    };

    let mut picked: Vec<(u64, Value)> = Vec::new();
    let mut used_bytes: usize = 0;

    for (idx, seq) in candidates {
        if !picked.is_empty()
            && let Some(cap) = opts.max_bytes
            && used_bytes >= cap
        {
            break;
        }
        let Some(msg) = journal.read_message_at_seq(&cid, idx, seq)? else {
            continue;
        };
        let item_bytes = serde_json::to_string(&msg)
            .map_err(|_| Error::new("corrupt-session", 503))?
            .len();
        if picked.is_empty() {
            used_bytes = used_bytes.saturating_add(item_bytes);
            picked.push((idx, msg));
            if let Some(cap) = opts.max_bytes
                && used_bytes > cap
            {
                break;
            }
        } else {
            if let Some(cap) = opts.max_bytes
                && used_bytes.saturating_add(item_bytes) > cap
            {
                break;
            }
            used_bytes = used_bytes.saturating_add(item_bytes);
            picked.push((idx, msg));
        }
    }

    picked.sort_by_key(|(idx, _)| *idx);
    let (has_older, has_newer) = if !picked.is_empty() {
        let first_idx = picked.first().unwrap().0;
        let last_idx = picked.last().unwrap().0;
        (first_idx > min_idx, last_idx < max_idx)
    } else {
        match opts.query {
            MessagesPageQuery::Before { index, .. } => (false, index <= max_idx),
            MessagesPageQuery::After { index, .. } => (index >= min_idx, false),
            MessagesPageQuery::Around {
                index,
                before,
                after,
            } => (
                index.saturating_sub(before as u64) > min_idx,
                index.saturating_add(after as u64) < max_idx,
            ),
            MessagesPageQuery::Latest { .. } => (false, false),
        }
    };

    let items: Vec<Value> = picked.into_iter().map(|(_, v)| v).collect();
    Ok(MessagesPage {
        conversation_id: cid,
        branch_id: resolved.branch_id,
        commit_seq,
        total_messages,
        items,
        has_older,
        has_newer,
    })
}

/// Zero-pread timeline branch topology enumeration sorted by `(createdSeq ASC, branchId ASCII ASC)`.
pub(crate) fn project_branches(journal: &Journal) -> Result<Vec<BranchSummary>> {
    let tl = checked_timeline(journal.working_set())?;
    let current_bid = tl.current.as_ref().map(|c| c.branch_id.as_str());
    let mut out = Vec::with_capacity(tl.branches.len());
    for (bid, br) in &tl.branches {
        let head_seq = tl
            .nodes
            .get(&br.head)
            .ok_or_else(|| Error::new("corrupt-session", 503))?
            .seq;
        let base_seq = tl
            .nodes
            .get(&br.base_head)
            .ok_or_else(|| Error::new("corrupt-session", 503))?
            .seq;
        out.push(BranchSummary {
            branch_id: bid.clone(),
            head: br.head.clone(),
            base_head: br.base_head.clone(),
            head_seq,
            base_seq,
            created_seq: br.created_seq,
            frozen: br.frozen,
            is_current: current_bid == Some(bid.as_str()),
        });
    }
    out.sort_by(|a, b| (a.created_seq, &a.branch_id).cmp(&(b.created_seq, &b.branch_id)));
    Ok(out)
}

/// Single-source 15-code read-time retryability classification for model protocol failures.
///
/// Never persisted to `journal.jsonl`; projected at read time onto failed turns in [`project_turns_in_branch`].
pub(crate) fn model_retryable(code: &str) -> Option<bool> {
    match code {
        "transport" | "rate-limit" | "incomplete-stream" | "stream-idle-timeout" => Some(true),
        "context-overflow"
        | "context-budget"
        | "model-auth"
        | "invalid-request"
        | "invalid-stream"
        | "invalid-usage"
        | "unsupported-finish-reason"
        | "protocol-closed"
        | "model-error"
        | "model-output-too-large"
        | "model-stream-too-large" => Some(false),
        _ => None,
    }
}

/// Branch-aware conversation turns projection:
/// - Omitted `conversation_id` resolves target branch's `foregroundConversationId`;
/// - Explicit unknown `conversation_id` returns `404 conversation-not-found`;
/// - Unknown `branch_id` returns `404 branch-not-found`;
/// - Failed turns project read-time `retryable` (for the 15 model codes only) and top-level
///   `details` (cloned from `error.details` when present, preserving `error` intact).
pub(crate) fn project_turns_in_branch(
    journal: &mut Journal,
    conversation_id: Option<&str>,
    branch_id: Option<&str>,
) -> Result<Vec<Value>> {
    let resolved = resolve_branch_view(journal, branch_id)?;
    let cid = resolve_conversation_in_branch(
        journal,
        conversation_id,
        resolved.branch_seqs.as_ref(),
    )?;
    let mut turns = journal.load_conversation_turns_in_branch(&cid, resolved.branch_seqs.as_ref())?;
    for turn in &mut turns {
        if turn["status"].as_str() == Some("failed") {
            let code = turn["code"]
                .as_str()
                .or_else(|| turn.pointer("/error/code").and_then(Value::as_str))
                .unwrap_or_default()
                .to_owned();
            let retryable = model_retryable(&code);
            let top_details = turn
                .pointer("/error/details")
                .filter(|v| v.is_object())
                .cloned();
            if let Some(obj) = turn.as_object_mut() {
                if let Some(r) = retryable {
                    obj.insert("retryable".to_owned(), json!(r));
                } else {
                    obj.remove("retryable");
                }
                if let Some(d) = top_details {
                    obj.insert("details".to_owned(), d);
                }
            }
        }
    }
    Ok(turns)
}

fn validate_summaries_options(opts: &MessageSummariesOptions) -> Result<Option<HashSet<&str>>> {
    if !(1..=MAX_SUMMARIES_LIMIT).contains(&opts.limit) {
        return Err(Error::new("invalid-arguments", 400)
            .with_details(json!({"field": "limit", "limit": opts.limit})));
    }
    if opts.max_preview_chars > MAX_PREVIEW_CHARS {
        return Err(Error::new("invalid-arguments", 400).with_details(json!({
            "field": "maxPreviewChars",
            "maxPreviewChars": opts.max_preview_chars,
        })));
    }
    if (opts.cursor as u64) > MAX_SAFE_INTEGER {
        return Err(Error::new("invalid-arguments", 400)
            .with_details(json!({"field": "cursor", "cursor": opts.cursor})));
    }
    if let Some(ref roles) = opts.roles {
        let mut set = HashSet::with_capacity(roles.len());
        for r in roles {
            if !matches!(r.as_str(), "user" | "assistant" | "tool" | "event" | "system") {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "roles", "role": r})));
            }
            set.insert(r.as_str());
        }
        Ok(Some(set))
    } else {
        Ok(None)
    }
}

/// Zero-body-pread message outline query strictly powered by `SecondaryMetaIndex`.
pub(crate) fn project_message_summaries(
    journal: &mut Journal,
    opts: &MessageSummariesOptions,
) -> Result<MessageSummaryPage> {
    let role_filter = validate_summaries_options(opts)?;
    let resolved = resolve_branch_view(journal, opts.branch_id.as_deref())?;
    let cid = resolve_conversation_in_branch(
        journal,
        opts.conversation_id.as_deref(),
        resolved.branch_seqs.as_ref(),
    )?;

    let owned_slots: Option<BTreeMap<u64, MsgSlot>>;
    let slots: &BTreeMap<u64, MsgSlot> = match resolved.branch_seqs.as_ref() {
        None => match journal.active_conversation_messages_meta(&cid) {
            Some(s) => s,
            None => {
                owned_slots = Some(BTreeMap::new());
                owned_slots.as_ref().unwrap()
            }
        },
        Some(seqs) => {
            owned_slots = Some(journal.resolve_branch_messages_meta(&cid, Some(seqs)));
            owned_slots.as_ref().unwrap()
        }
    };

    let total_messages = slots.len();
    let commit_seq = journal.seq();
    let matching: Vec<&MsgSlot> = slots
        .values()
        .filter(|s| {
            role_filter
                .as_ref()
                .is_none_or(|rf| rf.contains(s.meta.role.as_str()))
        })
        .collect();
    let total_matching = matching.len();

    if opts.cursor >= total_matching {
        return Ok(MessageSummaryPage {
            conversation_id: cid,
            branch_id: resolved.branch_id,
            commit_seq,
            total_messages,
            total_matching,
            items: Vec::new(),
            next_cursor: None,
        });
    }

    let end = (opts.cursor + opts.limit).min(total_matching);
    let next_cursor = if end < total_matching {
        Some(end)
    } else {
        None
    };

    let items: Vec<MessageSummary> = matching[opts.cursor..end]
        .iter()
        .map(|slot| {
            let m = &slot.meta;
            let is_tool = m.role == "tool";
            let is_event = m.role == "event";
            MessageSummary {
                index: m.index,
                role: m.role.clone(),
                event: if is_event { m.event.clone() } else { None },
                turn_id: m.turn_id.clone(),
                created_at: if is_tool { None } else { m.created_at.clone() },
                has_tool_calls: m.has_tool_calls,
                tool_call_count: m.tool_call_count as usize,
                content_bytes: m.content_bytes as usize,
                preview: truncate_unicode_scalars(&m.preview, opts.max_preview_chars),
                call_ref: if is_tool { m.call_ref.clone() } else { None },
                name: if is_tool { m.name.clone() } else { None },
                is_error: if is_tool { m.is_error } else { None },
            }
        })
        .collect();

    Ok(MessageSummaryPage {
        conversation_id: cid,
        branch_id: resolved.branch_id,
        commit_seq,
        total_messages,
        total_matching,
        items,
        next_cursor,
    })
}

/// O(1) last completed turn response lookup (at most 1 `pread` for the latest completed turn).
pub(crate) fn project_last_response_from_journal(
    journal: &mut Journal,
    conversation_id: &str,
) -> Result<Option<Value>> {
    let Some((key, seq)) = journal
        .find_last_turn_meta(conversation_id, |m| m.status == "completed")
        .map(|(k, s, _)| (k, s))
    else {
        return Ok(None);
    };
    let Some(t) = journal.read_record_at_seq(&key, seq)? else {
        return Ok(None);
    };
    if !t.is_object() {
        return Ok(None);
    }
    Ok(Some(json!({
        "turnId": t["turnId"],
        "requestId": t["requestId"],
        "output": t["output"],
        "responseRef": t["responseRef"],
        "finishedAt": t["finishedAt"],
    })))
}

/// Active-branch conversation summaries sorted by `(createdAt, conversationId)` (0 `pread`s).
pub(crate) fn project_conversations_summary(journal: &Journal) -> Vec<Value> {
    let mut convs: Vec<(&str, &str, Value)> = Vec::new();
    for (k, val) in journal.working_set() {
        if !k.starts_with(CONVERSATION_PREFIX) || !val.is_object() {
            continue;
        }
        let mut item = json!({
            "conversationId": val["conversationId"],
            "parentId": val["parentId"],
            "depth": val["depth"],
            "remainingDepth": val["remainingDepth"],
            "profileKey": val["profileKey"],
            "retention": val["retention"],
            "lifecycle": val["lifecycle"],
            "messageCount": val["messageCount"],
        });
        if let Some(pr) = val.get("pauseReason").filter(|v| !v.is_null()) {
            item["pauseReason"] = pr.clone();
        }
        if let Some(pn) = val.get("pauseNote").filter(|v| !v.is_null()) {
            item["pauseNote"] = pn.clone();
        }
        if let Some(meta) = val.get("metadata").filter(|v| v.is_object()) {
            item["metadata"] = meta.clone();
        }
        convs.push((
            val["createdAt"].as_str().unwrap_or_default(),
            val["conversationId"].as_str().unwrap_or_default(),
            item,
        ));
    }
    convs.sort_by(|a, b| (a.0, a.1).cmp(&(b.0, b.1)));
    convs.into_iter().map(|(_, _, v)| v).collect()
}

/// Dedicated 11-field read-only `InspectorSessionView` (0 `pread`s).
pub(crate) fn project_inspector_session_view(
    journal: &Journal,
    session_id: &str,
) -> Result<InspectorSessionView> {
    let ws = journal.working_set();
    let meta = ws.get(SESSION_META_KEY).unwrap_or(&Value::Null);
    let summary = journal.compute_summary();
    let tl = checked_timeline(ws)?;
    let branch = tl
        .current
        .as_ref()
        .map(|c| json!({"branchId": c.branch_id, "head": c.head}))
        .unwrap_or(Value::Null);
    let conversations = project_conversations_summary(journal);
    let pending_interaction_count = load_interactions(ws, None, Some("pending")).len();
    let schema_version = meta["schemaVersion"]
        .as_u64()
        .unwrap_or(SESSION_SCHEMA_VERSION);

    Ok(InspectorSessionView {
        session_id: session_id.to_owned(),
        schema_version,
        root_profile_id: Some(summary.root_profile_id).filter(|v| !v.is_empty()),
        foreground_conversation_id: if summary.foreground_conversation_id.is_empty() {
            "main".to_owned()
        } else {
            summary.foreground_conversation_id
        },
        created_at: Some(summary.created_at).filter(|v| !v.is_empty()),
        updated_at: Some(summary.updated_at).filter(|v| !v.is_empty()),
        commit_seq: journal.seq(),
        branch,
        metadata: summary.metadata,
        conversations,
        pending_interaction_count,
    })
}
