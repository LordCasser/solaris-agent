//! Structural validation of send lineage on one fixed branch. No callbacks or attachment reads.
use crate::core::context::project_history;
use crate::core::conversation::RECORD_KEY;
use crate::core::tool::{evidence, receipt};
use crate::errors::{Error, Result};
use crate::records::read_sources;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) type Records = BTreeMap<String, Value>;
fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}
pub(super) fn text<'a>(v: &'a Value, k: &str) -> Result<&'a str> {
    v[k].as_str().filter(|s| !s.is_empty()).ok_or_else(corrupt)
}
fn get<'a>(r: &'a Records, k: &str) -> Result<&'a Value> {
    r.get(k).ok_or_else(corrupt)
}
fn conversation_key<'a>(r: &'a Records, cid: &str) -> Result<&'a str> {
    r.iter()
        .find(|(k, v)| k.starts_with("conversation:") && v["conversationId"] == cid)
        .map(|(k, _)| k.as_str())
        .ok_or_else(corrupt)
}
pub(super) fn root<'a>(
    r: &'a Records,
    mut key: &'a str,
    mut turn: &'a str,
    input: &str,
) -> Result<(&'a str, &'a str)> {
    let mut seen = BTreeSet::new();
    loop {
        let conv = get(r, key)?;
        let t = get(r, &format!("turn:{turn}"))?;
        if t["requestId"] != input || t["turnId"] != turn || !seen.insert(key) {
            return Err(corrupt());
        }
        if key == RECORD_KEY {
            if get(r, &format!("input:{input}"))?["turnId"] != turn {
                return Err(corrupt());
            }
            return Ok((key, turn));
        }
        if conv["key"] != key || conv["turnId"] != turn {
            return Err(corrupt());
        }
        if key.starts_with(crate::records::checkpoint::INVESTIGATION_PREFIX) {
            return Ok((key, turn));
        }
        if !key.starts_with(crate::session::CHILD_PREFIX) || conv["requestId"] != input {
            return Err(corrupt());
        }
        let parent = &conv["parent"];
        key = text(parent, "conversationKey")?;
        if get(r, key)?["conversationId"] != parent["conversationId"] {
            return Err(corrupt());
        }
        turn = text(parent, "turnId")?;
    }
}
pub(super) fn paired<'a>(r: &'a Records, key: &str, reference: &str) -> Result<&'a Value> {
    let call = get(r, &format!("call:{reference}"))?;
    let conv = get(r, key)?;
    let messages = project_history(r, conv)?;
    let mut declaration = None;
    let mut received = None;
    for m in &messages {
        for d in m["toolCalls"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|d| d["callRef"] == reference)
        {
            if m["role"] != "assistant"
                || m["turnId"] != call["turnId"]
                || d["name"] != call["name"]
                || declaration
                    .replace((m["index"].as_u64().ok_or_else(corrupt)?, text(d, "id")?))
                    .is_some()
            {
                return Err(corrupt());
            }
        }
        if m["role"] == "tool" && m["callRef"] == reference {
            if m["turnId"] != call["turnId"]
                || m["name"] != call["name"]
                || m["isError"].as_bool() != Some(call["status"] != "succeeded")
                || received
                    .replace((m["index"].as_u64().ok_or_else(corrupt)?, text(m, "callId")?))
                    .is_some()
            {
                return Err(corrupt());
            }
        }
    }
    let (di, did) = declaration.ok_or_else(corrupt)?;
    let (ri, rid) = received.ok_or_else(corrupt)?;
    if di >= ri || did != rid || call["callRef"] != reference || call["status"] == "running" {
        return Err(corrupt());
    }
    receipt::checked_continuation(call)?;
    Ok(call)
}
pub(super) fn locator(r: &Records, key: &str, call: &Value) -> Result<Value> {
    Ok(
        json!({"callRef":text(call,"callRef")?,"conversationKey":key,"conversationId":text(get(r,key)?,"conversationId")?,"sources":read_sources::frozen_sources(r,call)?}),
    )
}
pub(super) fn binding(r: &Records, loc: &Value, call: &Value) -> Result<Value> {
    let c = receipt::parse_continuation(&call["continuation"])?;
    if call["status"] != "succeeded"
        || c.p1
            != evidence::producer_ref(
                text(get(r, "session")?, "sessionId")?,
                text(call, "callRef")?,
                c.kind,
            )
        || (c.kind == evidence::ContinuationKind::Evidence
            && call["evidence"] != json!({"artifactRef":c.digest,"bytes":c.bytes}))
    {
        return Err(corrupt());
    }
    Ok(
        json!({"artifactRef":c.p1,"producerCallRef":call["callRef"],"conversationKey":loc["conversationKey"],"conversationId":loc["conversationId"],"bytes":c.bytes,"kind":c.kind.as_str(),"digest":c.digest}),
    )
}
pub(crate) fn inbox_producers<'a>(r: &Records, inbox: &'a Value) -> Result<&'a [Value]> {
    if inbox.get("producers").is_none() && inbox.get("handoff").is_none() {
        return Ok(&[]);
    }
    let producers = inbox["producers"].as_array().ok_or_else(corrupt)?;
    let sources = read_sources::call_sources(inbox)?.ok_or_else(corrupt)?;
    let sender = conversation_key(r, text(inbox, "senderConversationId")?)?;
    let id = text(inbox, "messageId")?;
    let send = paired(r, sender, id)?;
    let target = text(inbox, "targetKey")?;
    let input = text(send, "requestId")?;
    let tree = root(r, sender, text(send, "turnId")?, input)?;
    if root(r, target, text(inbox, "targetTurn")?, input)? != tree {
        return Err(corrupt());
    }
    let mut expected = json!({"mode":"send","conversationId":text(get(r,target)?,"conversationId")?,"content":text(inbox,"content")?});
    let mut accepted = json!({"accepted":true,"messageId":id});
    if let Some(h) = inbox.get("handoff") {
        expected["artifactRef"] = json!(text(h, "artifactRef")?);
        accepted["artifactRef"] = expected["artifactRef"].clone();
    }
    if send["name"] != "conversation_message"
        || send["status"] != "succeeded"
        || send["prepared"] != expected
        || send["evidence"] != json!({"value":accepted})
    {
        return Err(corrupt());
    }
    let messages = project_history(r, get(r, sender)?)?;
    if !messages
        .iter()
        .any(|m| m["role"] == "tool" && m["callRef"] == id && m["content"] == accepted.to_string())
    {
        return Err(corrupt());
    }
    let mut seen = BTreeSet::new();
    let mut found = false;
    for loc in producers {
        let key = text(loc, "conversationKey")?;
        let reference = text(loc, "callRef")?;
        let call = paired(r, key, reference)?;
        if !seen.insert(reference)
            || locator(r, key, call)? != *loc
            || read_sources::call_sources(loc)?
                .ok_or_else(corrupt)?
                .iter()
                .any(|s| !sources.contains(s))
            || root(r, key, text(call, "turnId")?, text(call, "requestId")?)? != tree
        {
            return Err(corrupt());
        }
        if let Some(h) = inbox.get("handoff")
            && h["producerCallRef"] == reference
        {
            if binding(r, loc, call)? != *h {
                return Err(corrupt());
            }
            found = true;
        }
    }
    if !found && inbox.get("handoff").is_some() {
        return Err(corrupt());
    }
    Ok(producers)
}
pub(crate) fn consumed<'a>(r: &'a Records, m: &Value, cid: &str) -> Result<&'a [Value]> {
    if ["inboxId", "producers", "handoff"]
        .iter()
        .all(|k| m.get(k).is_none())
    {
        return Ok(&[]);
    }
    let id = text(m, "inboxId")?;
    let inbox = get(r, &format!("inbox:{id}"))?;
    if m["role"] != "user"
        || inbox["delivery"] != "consumed"
        || inbox["messageId"] != id
        || inbox["targetKey"] != conversation_key(r, cid)?
        || inbox["targetTurn"] != m["turnId"]
        || !inbox["producers"].is_array()
        || inbox["producers"] != m["producers"]
        || inbox.get("handoff") != m.get("handoff")
        || inbox["sources"] != *m.get("sources").unwrap_or(&json!([]))
        || m["content"] != super::message::internal_text(inbox)
        || get(
            r,
            &format!("message:{cid}:{}", m["index"].as_u64().ok_or_else(corrupt)?),
        )? != m
    {
        return Err(corrupt());
    }
    inbox_producers(r, inbox)
}
pub(crate) fn received<'a>(
    r: &'a Records,
    messages: &[Value],
    cid: &str,
    input: &str,
    reference: &str,
) -> Result<Option<&'a Value>> {
    let mut owner = None;
    for m in messages
        .iter()
        .filter(|m| m["handoff"]["artifactRef"] == reference)
    {
        if get(r, &format!("turn:{}", text(m, "turnId")?))?["requestId"] != input {
            continue;
        }
        let loc = consumed(r, m, cid)?
            .iter()
            .find(|l| l["callRef"] == m["handoff"]["producerCallRef"])
            .ok_or_else(corrupt)?;
        if owner.replace(loc).is_some_and(|prior| prior != loc) {
            return Err(corrupt());
        }
    }
    Ok(owner)
}
