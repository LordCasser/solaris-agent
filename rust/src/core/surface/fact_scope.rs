//! Original input and frozen conversation-tree scope for pure tool facts.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::errors::{Error, Result};
use crate::records::checkpoint::INVESTIGATION_PREFIX;

type Records = BTreeMap<String, Value>;

#[derive(Clone, Copy)]
pub(crate) struct FactScope<'a> {
    pub(crate) request_id: &'a str,
    pub(crate) conversation_id: Option<&'a str>,
    pub(crate) investigation_ref: Option<&'a str>,
}

pub(super) struct Selection<'a> {
    pub(super) submission: &'a str,
    pub(super) known_turns: BTreeSet<&'a str>,
    pub(super) conversations: BTreeMap<&'a str, &'a str>,
}

#[derive(Clone, Copy)]
struct Node<'a> {
    key: &'a str,
    turn: &'a str,
    id: &'a str,
}

pub(super) fn select<'a>(records: &'a Records, scope: &FactScope<'_>) -> Result<Selection<'a>> {
    if scope.request_id.is_empty()
        || scope.conversation_id == Some("")
        || scope.investigation_ref == Some("")
        || scope.conversation_id.is_some() == scope.investigation_ref.is_some()
    {
        return Err(invalid());
    }
    let kind = text(record(records, "session")?, "kind")?;
    match (kind, scope.conversation_id, scope.investigation_ref) {
        ("interactive", Some(_), None) | ("workflow" | "loop", None, Some(_)) => {}
        ("interactive" | "workflow" | "loop" | "generation", _, _) => return Err(invalid()),
        _ => return Err(corrupt()),
    }
    let input = records
        .get(&format!("input:{}", scope.request_id))
        .ok_or_else(forbidden)?;
    if text(input, "requestId")? != scope.request_id {
        return Err(corrupt());
    }
    if kind == "interactive" && unbound_interactive(input)? {
        return Err(forbidden());
    }
    let main_turn = optional_text(input, "turnId")?;
    if kind == "interactive" && main_turn.is_none() {
        return Err(forbidden());
    }
    let submission = match main_turn {
        Some(turn) => turn_owner(records, turn)?,
        None => text(input, "requestId")?,
    };
    let canonical = record(records, &format!("input:{submission}"))?;
    if text(canonical, "requestId")? != submission
        || kind == "interactive" && optional_text(canonical, "turnId")? != main_turn
    {
        return Err(corrupt());
    }

    let nodes = nodes(
        records,
        submission,
        main_turn.filter(|_| kind == "interactive"),
    )?;
    let root = if let Some(reference) = scope.investigation_ref {
        if !reference.starts_with(INVESTIGATION_PREFIX) {
            return Err(forbidden());
        }
        let value = records.get(reference).ok_or_else(forbidden)?;
        if value.get("parent").is_some_and(|parent| !parent.is_null()) {
            return Err(corrupt());
        }
        if turn_owner(records, text(value, "turnId")?)? != submission {
            return Err(forbidden());
        }
        reference
    } else {
        "conversation:main"
    };
    let mut conversations = BTreeMap::new();
    for node in nodes.values() {
        if belongs(
            records,
            &nodes,
            *node,
            root,
            main_turn.filter(|_| kind == "interactive"),
        )? && scope.conversation_id.is_none_or(|id| id == node.id)
        {
            if conversations
                .insert(node.turn, node.id)
                .is_some_and(|old| old != node.id)
            {
                return Err(corrupt());
            }
        }
    }
    if conversations.is_empty() {
        return Err(forbidden());
    }
    Ok(Selection {
        submission,
        known_turns: nodes.values().map(|node| node.turn).collect(),
        conversations,
    })
}

/// pending / queued / 认领前 discarded 不进入工具事实。
///
/// 只有 `pending`，或带非空 `interrupt` 的记录，必须有目标 turnId。
/// 旧 queued / discarded 缺省或 `null` turnId 仍合法；queued 写了非空 turnId 是损坏。
/// 空串或其他类型仍是损坏（`optional_text`）。
fn unbound_interactive(input: &Value) -> Result<bool> {
    let status = text(input, "status")?;
    let turn = optional_text(input, "turnId")?;
    let interrupted = input.get("interrupt").is_some_and(|value| !value.is_null());
    if (status == "pending" || interrupted) && turn.is_none() {
        return Err(corrupt());
    }
    match status {
        "pending" => Ok(true),
        "queued" => {
            if turn.is_some() {
                return Err(corrupt());
            }
            Ok(true)
        }
        "discarded" => Ok(true),
        _ => Ok(false),
    }
}

fn nodes<'a>(
    records: &'a Records,
    submission: &str,
    main_turn: Option<&'a str>,
) -> Result<BTreeMap<(&'a str, &'a str), Node<'a>>> {
    let mut identities = BTreeMap::new();
    let mut pairs = BTreeSet::new();
    for (key, value) in records.iter().filter(|(key, _)| is_conversation(key)) {
        agrees(value, "key", key)?;
        let id = text(value, "conversationId")?;
        if identities.insert(id, key.as_str()).is_some() {
            return Err(corrupt());
        }
        if key == "conversation:main" {
            if value.get("parent").is_some_and(|parent| !parent.is_null()) {
                return Err(corrupt());
            }
            if let Some(turn) = main_turn {
                pairs.insert((key.as_str(), turn));
            }
        } else {
            let turn = text(value, "turnId")?;
            if turn_owner(records, turn)? == submission {
                agrees(value, "requestId", submission)?;
                pairs.insert((key.as_str(), turn));
            }
        }
    }
    // Frozen request owners preserve earlier investigation lifecycles after a
    // recovery replaces the mutable conversation checkpoint under the same key.
    for (key, value) in records
        .iter()
        .filter(|(key, _)| key.starts_with("request:"))
    {
        let reference = key.strip_prefix("request:").ok_or_else(corrupt)?;
        agrees(value, "requestRef", reference)?;
        if value["origin"] == "manual-compaction" {
            super::request::manual_owner(records, reference, value)?;
            continue;
        }
        let owner = value.get("owner").ok_or_else(corrupt)?;
        if owner.get("operationId").is_some() {
            return Err(corrupt());
        }
        let owner_submission = text(owner, "submissionId")?;
        let turn = optional_text(owner, "turnId")?;
        let conversation = optional_text(owner, "conversationKey")?;
        if turn.is_some() != conversation.is_some() {
            return Err(corrupt());
        }
        if let Some(turn) = turn {
            if turn_owner(records, turn)? != owner_submission {
                return Err(corrupt());
            }
            if owner_submission == submission {
                pairs.insert((conversation.ok_or_else(corrupt)?, turn));
            }
        }
    }
    let mut result = BTreeMap::new();
    let mut turn_identities = BTreeMap::new();
    for (key, turn) in pairs {
        let id = conversation_identity(records, key, turn, submission)?;
        if turn_identities
            .insert(turn, (key, id))
            .is_some_and(|prior| prior != (key, id))
        {
            return Err(corrupt());
        }
        result.insert((key, turn), Node { key, turn, id });
    }
    Ok(result)
}

fn belongs<'a>(
    records: &Records,
    nodes: &BTreeMap<(&str, &str), Node<'a>>,
    mut node: Node<'a>,
    root: &str,
    main_turn: Option<&str>,
) -> Result<bool> {
    let mut seen = BTreeSet::new();
    loop {
        if !seen.insert((node.key, node.turn)) {
            return Err(corrupt());
        }
        if node.key == root {
            return Ok(main_turn.is_none_or(|turn| turn == node.turn));
        }
        let value = record(records, node.key)?;
        let Some(parent) = value.get("parent").filter(|parent| !parent.is_null()) else {
            if node.key.starts_with("conversation:child:") {
                return Err(corrupt());
            }
            return Ok(false);
        };
        if !node.key.starts_with("conversation:child:") {
            return Err(corrupt());
        }
        let key = text(parent, "conversationKey")?;
        let turn = text(parent, "turnId")?;
        let ancestor = nodes.get(&(key, turn)).ok_or_else(corrupt)?;
        if ancestor.id != text(parent, "conversationId")? {
            return Err(corrupt());
        }
        node = *ancestor;
    }
}

fn conversation_identity<'a>(
    records: &'a Records,
    key: &str,
    turn: &str,
    submission: &str,
) -> Result<&'a str> {
    if !is_conversation(key) || turn_owner(records, turn)? != submission {
        return Err(corrupt());
    }
    let value = record(records, key)?;
    agrees(value, "key", key)?;
    let current = text(value, "conversationId")?;
    let main_turn = records
        .iter()
        .any(|(key, value)| key.starts_with("input:") && value["turnId"].as_str() == Some(turn));
    if key == "conversation:main" {
        return if main_turn {
            Ok(current)
        } else {
            Err(corrupt())
        };
    }
    if main_turn || turn_owner(records, text(value, "turnId")?)? != submission {
        return Err(corrupt());
    }
    agrees(value, "requestId", submission)?;
    if text(value, "turnId")? == turn {
        return Ok(current);
    }
    if !key.starts_with(INVESTIGATION_PREFIX)
        || records.iter().any(|(other_key, other)| {
            is_conversation(other_key) && other_key != key && other["turnId"].as_str() == Some(turn)
        })
    {
        return Err(corrupt());
    }
    let mut ids = BTreeSet::new();
    for (key, value) in records {
        if let Some((id, index)) = key
            .strip_prefix("message:")
            .and_then(|key| key.rsplit_once(':'))
            && index == "1"
            && value["index"] == 1
            && value["turnId"].as_str() == Some(turn)
        {
            ids.insert(id);
        }
    }
    for (_, child) in records
        .iter()
        .filter(|(child_key, _)| is_conversation(child_key))
    {
        if child["parent"]["conversationKey"].as_str() == Some(key)
            && child["parent"]["turnId"].as_str() == Some(turn)
        {
            ids.insert(text(&child["parent"], "conversationId")?);
        }
    }
    if ids.len() != 1 {
        return Err(corrupt());
    }
    let id = *ids.first().ok_or_else(corrupt)?;
    if records.iter().any(|(other_key, other)| {
        is_conversation(other_key)
            && other_key != key
            && other["conversationId"].as_str() == Some(id)
    }) {
        return Err(corrupt());
    }
    Ok(id)
}

fn is_conversation(key: &str) -> bool {
    key == "conversation:main"
        || key.starts_with(INVESTIGATION_PREFIX)
        || key.starts_with("conversation:child:")
}
pub(super) fn turn_owner<'a>(records: &'a Records, turn: &str) -> Result<&'a str> {
    let value = record(records, &format!("turn:{turn}"))?;
    if text(value, "turnId")? != turn {
        return Err(corrupt());
    }
    text(value, "requestId")
}
pub(super) fn record<'a>(records: &'a Records, key: &str) -> Result<&'a Value> {
    records
        .get(key)
        .filter(|value| value.is_object())
        .ok_or_else(corrupt)
}
pub(super) fn text<'a>(value: &'a Value, field: &str) -> Result<&'a str> {
    value
        .get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(corrupt)
}
fn optional_text<'a>(value: &'a Value, field: &str) -> Result<Option<&'a str>> {
    match value.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(_) => text(value, field).map(Some),
    }
}
fn agrees(value: &Value, field: &str, expected: &str) -> Result<()> {
    if value.get(field).is_some() && text(value, field)? != expected {
        return Err(corrupt());
    }
    Ok(())
}
pub(super) fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}
fn forbidden() -> Error {
    Error::new("investigation-forbidden", 403)
}
fn invalid() -> Error {
    Error::new("invalid-fact-scope", 400)
}
