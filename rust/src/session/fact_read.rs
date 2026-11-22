//! Current material reads for original producers; no executable registry lookup.

use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

use super::facts::{corrupt, text};
use super::history::{self, HistorySnapshot};
use super::{Decision, Session};
use crate::core::context::{project_history, source_messages};
use crate::core::conversation::read_messages;
use crate::core::tool::{evidence, receipt};
use crate::errors::{Error, Result};
use crate::records::{read_sources, timeline};

type Identity = (Option<String>, u64, String);
type ArtifactIdentity = (String, u64);

pub(super) struct MaterialRead<'a> {
    session: &'a Session,
    owner: &'a Value,
    physical: &'a BTreeMap<String, Value>,
    prepared: BTreeMap<Identity, Value>,
    raw_artifacts: BTreeSet<ArtifactIdentity>,
    decoded_artifacts: BTreeSet<ArtifactIdentity>,
    retained_bytes: usize,
    original_bytes: bool,
}

impl<'a> MaterialRead<'a> {
    pub(super) fn new(
        session: &'a Session,
        owner: &'a Value,
        physical: &'a BTreeMap<String, Value>,
    ) -> Self {
        Self {
            session,
            owner,
            physical,
            prepared: BTreeMap::new(),
            raw_artifacts: BTreeSet::new(),
            decoded_artifacts: BTreeSet::new(),
            retained_bytes: 0,
            original_bytes: false,
        }
    }

    /// UTF-8 bytes temporarily retained for unique raw and decoded artifacts.
    pub(super) fn retained_bytes(&self) -> usize {
        self.retained_bytes
    }

    /// Value chunks validate JSON but preserve the artifact's exact committed
    /// bytes. Facts retain their existing canonical encoding check.
    pub(super) fn for_value(
        session: &'a Session,
        owner: &'a Value,
        physical: &'a BTreeMap<String, Value>,
    ) -> Self {
        Self {
            original_bytes: true,
            ..Self::new(session, owner, physical)
        }
    }

    /// The caller has already authorized this exact producer and its closure.
    pub(super) fn value_bytes(&mut self, call: &Value, field: &str) -> Result<Vec<u8>> {
        match field {
            "arguments" => {
                let value = call
                    .get("prepared")
                    .filter(|value| !value.is_null())
                    .ok_or_else(|| Error::new("tool-value-not-found", 404))?;
                if marker(value, "preparedRef") {
                    self.artifact_bytes(value, "preparedRef")
                } else {
                    Ok(evidence::serialize(value))
                }
            }
            "evidence" => {
                let value = call
                    .get("evidence")
                    .filter(|value| !value.is_null())
                    .ok_or_else(|| Error::new("tool-value-not-found", 404))?;
                let fields = value.as_object().ok_or_else(corrupt)?;
                if fields.len() == 1 && fields.contains_key("value") {
                    Ok(evidence::serialize(&value["value"]))
                } else if marker(value, "artifactRef") {
                    self.artifact_bytes(value, "artifactRef")
                } else {
                    Err(corrupt())
                }
            }
            _ => Err(Error::new("invalid-fact-range", 400)),
        }
    }

    pub(super) fn authorize(&mut self, view: &HistorySnapshot, items: &[Value]) -> Result<()> {
        let mut done = BTreeSet::new();
        let mut deferred = BTreeSet::new();
        for item in items {
            let reference = text(item, "callRef")?;
            let Some(call) = view.records.get(&format!("call:{reference}")) else {
                continue;
            };
            if call["name"].as_str() == Some("read_artifact")
                && call["status"].as_str() == Some("succeeded")
            {
                if let Some(producer) = call
                    .get("producerCallRef")
                    .and_then(Value::as_str)
                    .filter(|producer| !producer.is_empty() && *producer != reference)
                {
                    let cid = text(item, "conversationId")?;
                    deferred.insert((cid.to_owned(), producer.to_owned()));
                }
            }
        }
        let mut skipped = Vec::new();
        for item in items {
            let reference = text(item, "callRef")?;
            let Some(call) = view.records.get(&format!("call:{reference}")) else {
                // The page projected a declaration that never became a call
                // record. It has no prepared or evidence, so it exposes
                // metadata only and does not read sources.
                undeclared_metadata(view, item)?;
                continue;
            };
            let cid = text(item, "conversationId")?;
            if deferred.contains(&(cid.to_owned(), reference.to_owned())) {
                skipped.push((call, cid, reference));
                continue;
            }
            self.visit(view, call, cid, &mut BTreeSet::new(), &mut done)?;
        }
        for (call, cid, reference) in skipped {
            let identity = (view.head.clone(), view.until_commit, reference.to_owned());
            if !done.contains(&identity) {
                self.visit(view, call, cid, &mut BTreeSet::new(), &mut done)?;
            }
        }
        Ok(())
    }

    fn visit_calls(
        &mut self,
        view: &HistorySnapshot,
        calls: &[Value],
        visiting: &mut BTreeSet<String>,
        done: &mut BTreeSet<Identity>,
    ) -> Result<()> {
        let mut deferred = BTreeSet::new();
        for item in calls {
            let call = view
                .records
                .get(&format!("call:{}", text(item, "callRef")?))
                .ok_or_else(corrupt)?;
            let reference = text(call, "callRef")?;
            if call["name"].as_str() == Some("read_artifact")
                && call["status"].as_str() == Some("succeeded")
            {
                if let Some(producer) = call
                    .get("producerCallRef")
                    .and_then(Value::as_str)
                    .filter(|producer| !producer.is_empty() && *producer != reference)
                {
                    deferred.insert(producer.to_owned());
                }
            }
        }
        let mut skipped = Vec::new();
        for item in calls {
            let reference = text(item, "callRef")?;
            let call = view
                .records
                .get(&format!("call:{reference}"))
                .ok_or_else(corrupt)?;
            let cid = text(item, "conversationId")?;
            if deferred.contains(reference) {
                skipped.push((call, reference, cid));
                continue;
            }
            self.visit(view, call, cid, visiting, done)?;
        }
        for (call, reference, cid) in skipped {
            let identity = (view.head.clone(), view.until_commit, reference.to_owned());
            if !done.contains(&identity) {
                self.visit(view, call, cid, visiting, done)?;
            }
        }
        Ok(())
    }

    fn visit(
        &mut self,
        view: &HistorySnapshot,
        call: &Value,
        cid: &str,
        visiting: &mut BTreeSet<String>,
        done: &mut BTreeSet<Identity>,
    ) -> Result<()> {
        let reference = text(call, "callRef")?;
        let identity = (view.head.clone(), view.until_commit, reference.to_owned());
        if visiting.contains(reference) {
            return Err(corrupt());
        }
        if done.contains(&identity) {
            return Ok(());
        }
        receipt::checked_continuation(call)?;
        let is_succeeded_read =
            call["name"].as_str() == Some("read_artifact") && call["status"] == "succeeded";
        if absent(call, "prepared") && absent(call, "evidence") {
            if is_succeeded_read {
                return Err(corrupt());
            }
            // Unknown or parse-rejected declarations expose metadata only.
            done.insert(identity);
            return Ok(());
        }
        let name = text(call, "name")?;
        let sources = if matches!(
            name,
            "read_artifact" | "search_tools" | "search_skills" | "load_skill"
        ) {
            read_sources::frozen_sources(&view.records, call)?
        } else {
            let mut logged = read_sources::tool_sources(&view.records, name)?
                .ok_or_else(|| Error::new("authorization-unavailable", 503))?;
            if let Some(frozen) = read_sources::call_sources(call)? {
                for source in frozen {
                    if source.starts_with("skill:") && !logged.contains(&source) {
                        logged.push(source);
                    }
                }
            }
            logged
        };
        if absent(call, "prepared") {
            return Err(corrupt());
        }
        if !self.prepared.contains_key(&identity) {
            let saved = &call["prepared"];
            let prepared = if marker(saved, "preparedRef") {
                // No tool body and no artifact I/O precede this sources-only read.
                self.read(&sources, None)?;
                self.artifact(saved, "preparedRef")?
            } else {
                saved.clone()
            };
            self.prepared.insert(identity.clone(), prepared);
        }
        let prepared = self.prepared.get(&identity).ok_or_else(corrupt)?.clone();
        self.read(&sources, Some(json!({"name":name, "arguments":prepared})))?;
        visiting.insert(reference.to_owned());
        match name {
            "read_artifact" => {
                let artifact = text(&prepared, "artifactRef")?;
                let has_evidence = !absent(call, "evidence");
                if is_succeeded_read != has_evidence {
                    return Err(corrupt());
                }
                let full = self.messages(view, cid)?;
                let producer = if is_succeeded_read {
                    Some(history::resolve_succeeded_page_producer(
                        &view.records,
                        &full,
                        call,
                        artifact,
                    )?)
                } else {
                    history::resolve_unsettled_page_producer(&view.records, &full, call, artifact)?
                };
                if let Some(producer) = producer {
                    let origin = if is_succeeded_read && artifact.starts_with("p1.") {
                        history::page_handoff(&view.records, &full, call, artifact)?
                            .and_then(|loc| loc["conversationId"].as_str())
                            .unwrap_or(cid)
                    } else {
                        cid
                    };
                    let original = self.messages(view, origin)?;
                    self.verify_call_in_conversation(view, &original, &producer)?;
                    self.visit(view, &producer, origin, visiting, done)?;
                }
            }
            "conversation_observe" if !absent(call, "evidence") => {
                // Only after the system producer itself is allowed may evidence
                // be read to locate its actual receipt prefix dependencies.
                let value = self.evidence(&call["evidence"])?;
                for item in value["items"].as_array().ok_or_else(corrupt)? {
                    let target = text(item, "conversationId")?;
                    let messages = self.messages(view, target)?;
                    let receipts = history::observed_receipts(&messages, item)?;
                    let producers = self.message_producers(view, &receipts, target)?;
                    self.visit_calls(view, &producers, visiting, done)?;
                }
            }
            "conversation_message" if prepared["mode"] == "ask" && !absent(call, "evidence") => {
                let (request_key, request) =
                    history::ask_request(&view.records, &view.order, call)?;
                let original_view = self.ask_snapshot(view, request)?;
                if original_view.records.contains_key(request_key) {
                    return Err(corrupt());
                }
                let target = text(&prepared, "conversationId")?;
                let original = self.messages(&original_view, target)?;
                let frozen = request["messages"].as_array().ok_or_else(corrupt)?;
                if frozen.len() < 3
                    || frozen[frozen.len() - 2]["role"] != "system"
                    || frozen.last() != Some(&json!({"role":"user", "content":prepared["content"]}))
                {
                    return Err(corrupt());
                }
                let sources = source_messages(
                    &original_view.records,
                    &original,
                    &frozen[..frozen.len() - 2],
                    target,
                )?;
                let producers = self.message_producers(&original_view, &sources, target)?;
                self.visit_calls(&original_view, &producers, visiting, done)?;
            }
            "recall" if call.get("recallRequestRef").is_some() => {
                let recall_ref = text(call, "recallRequestRef")?;
                let request = view
                    .records
                    .get(&format!("request:{recall_ref}"))
                    .filter(|value| value.is_object())
                    .ok_or_else(corrupt)?;
                if request["purpose"] != "recall" {
                    return Err(corrupt());
                }
                let link = crate::core::model::parse_recall_link(
                    request.get("recallFor").ok_or_else(corrupt)?,
                )?;
                if link.call_ref != reference {
                    return Err(corrupt());
                }
                let source = request
                    .get("historySource")
                    .and_then(Value::as_object)
                    .ok_or_else(corrupt)?;
                let upper = source
                    .get("untilCommit")
                    .and_then(Value::as_u64)
                    .filter(|upper| (1..=view.until_commit).contains(upper))
                    .ok_or_else(corrupt)?;
                if source.get("conversationId").and_then(Value::as_str) != Some(cid) {
                    return Err(corrupt());
                }
                let original_view = self.snapshot_at(view, upper)?;
                let messages = self.messages(&original_view, cid)?;
                let picked = crate::core::recall::recall_candidate_messages(
                    &view.records,
                    &messages,
                    reference,
                    recall_ref,
                )?;
                let mut max_index = 0usize;
                let mut has_assistant = false;
                for message in &picked {
                    if let Some(index) = message.get("index").and_then(Value::as_u64) {
                        max_index = max_index.max(index as usize);
                    }
                    if message["role"] == "assistant" {
                        has_assistant = true;
                        if let Some(resp_ref) = message.get("responseRef").and_then(Value::as_str) {
                            let prod_req = original_view
                                .records
                                .get(&format!("request:{resp_ref}"))
                                .or_else(|| view.records.get(&format!("request:{resp_ref}")))
                                .filter(|value| value.is_object())
                                .ok_or_else(corrupt)?;
                            let sources = read_sources::call_sources(prod_req)?.unwrap_or_default();
                            if !sources.is_empty() {
                                self.read(&sources, None)?;
                            }
                        }
                    }
                }
                let selected = if has_assistant {
                    messages
                        .into_iter()
                        .filter(|m| {
                            m["index"]
                                .as_u64()
                                .is_some_and(|i| (i as usize) <= max_index)
                        })
                        .collect()
                } else {
                    picked
                };
                let producers = self.message_producers(&original_view, &selected, cid)?;
                self.visit_calls(&original_view, &producers, visiting, done)?;
            }
            _ => {}
        }
        let history = self.messages(view, cid)?;
        for message in history.iter().take_while(|m| {
            !m["toolCalls"]
                .as_array()
                .is_some_and(|ds| ds.iter().any(|d| d["callRef"] == reference))
        }) {
            for loc in crate::core::conversation::delegation::handoff::consumed(
                &view.records,
                message,
                cid,
            )? {
                self.visit_locator(view, loc, visiting, done)?;
            }
        }
        if name == "conversation_message"
            && prepared["mode"] == "send"
            && call["status"] == "succeeded"
        {
            let inbox = view
                .records
                .get(&format!("inbox:{reference}"))
                .ok_or_else(corrupt)?;
            for loc in crate::core::conversation::delegation::handoff::inbox_producers(
                &view.records,
                inbox,
            )? {
                self.visit_locator(view, loc, visiting, done)?;
            }
        }
        visiting.remove(reference);
        done.insert(identity);
        Ok(())
    }

    fn visit_locator(
        &mut self,
        view: &HistorySnapshot,
        loc: &Value,
        visiting: &mut BTreeSet<String>,
        done: &mut BTreeSet<Identity>,
    ) -> Result<()> {
        let original = view
            .records
            .get(&format!("call:{}", text(loc, "callRef")?))
            .ok_or_else(corrupt)?;
        self.visit(view, original, text(loc, "conversationId")?, visiting, done)
    }

    pub(super) fn authorize_model(&self, model: &str) -> Result<()> {
        let access = json!({"action":"read", "channel":self.session.channel().name(),
            "sessionId":self.session.session_id(), "principal":self.session.principal(),
            "sources":[], "model":model});
        self.decide(&access)
    }

    fn read(&self, sources: &[String], tool: Option<Value>) -> Result<()> {
        let mut access = json!({"action":"read", "channel":self.session.channel().name(),
            "sessionId":self.session.session_id(), "principal":self.session.principal(), "sources":sources});
        if let Some(tool) = tool {
            access["tool"] = tool;
        }
        self.decide(&access)
    }

    fn decide(&self, access: &Value) -> Result<()> {
        self.session.check_metadata_reader(self.owner)?;
        let decision = (self.session.authorize())(access);
        self.session.check_metadata_reader(self.owner)?;
        match decision {
            Decision::Allow => Ok(()),
            Decision::Deny => Err(Error::new("forbidden", 403)),
            Decision::Unknown => Err(Error::new("authorization-unavailable", 503)),
        }
    }

    fn artifact(&mut self, saved: &Value, key: &str) -> Result<Value> {
        let data = self.artifact_bytes(saved, key)?;
        let value = serde_json::from_slice(&data).map_err(|_| corrupt())?;
        if !self.original_bytes && evidence::serialize(&value) != data {
            return Err(corrupt());
        }
        let bytes = saved["bytes"]
            .as_u64()
            .filter(|bytes| *bytes > 0)
            .ok_or_else(corrupt)?;
        let identity = (text(saved, key)?.to_owned(), bytes);
        if self.decoded_artifacts.insert(identity) {
            self.retained_bytes = self
                .retained_bytes
                .saturating_add(usize::try_from(bytes).unwrap_or(usize::MAX));
        }
        Ok(value)
    }

    fn artifact_bytes(&mut self, saved: &Value, key: &str) -> Result<Vec<u8>> {
        self.session.check_metadata_reader(self.owner)?;
        let bytes = saved["bytes"]
            .as_u64()
            .filter(|bytes| *bytes > 0)
            .ok_or_else(corrupt)?;
        let reference = text(saved, key)?.to_owned();
        let data =
            evidence::read(&self.session.artifacts_dir(), &reference).map_err(|_| corrupt())?;
        self.session.check_metadata_reader(self.owner)?;
        if data.len() as u64 != bytes {
            return Err(corrupt());
        }
        std::str::from_utf8(&data).map_err(|_| corrupt())?;
        serde_json::from_slice::<Value>(&data).map_err(|_| corrupt())?;
        if self.raw_artifacts.insert((reference, bytes)) {
            self.retained_bytes = self.retained_bytes.saturating_add(data.len());
        }
        Ok(data)
    }

    fn evidence(&mut self, saved: &Value) -> Result<Value> {
        let fields = saved.as_object().ok_or_else(corrupt)?;
        if fields.len() == 1 && fields.contains_key("value") {
            return Ok(saved["value"].clone());
        }
        if marker(saved, "artifactRef") {
            return self.artifact(saved, "artifactRef");
        }
        Err(corrupt())
    }

    pub(super) fn messages(&self, view: &HistorySnapshot, cid: &str) -> Result<Vec<Value>> {
        let prefix = format!("message:{cid}:");
        let count = self
            .physical
            .keys()
            .filter(|key| key.starts_with(&prefix))
            .count();
        let conversation = json!({"conversationId":cid,"messageCount":count});
        // Validate the original physical namespace, including a superseded root
        // lifecycle. Path filtering may then retain sparse physical positions.
        read_messages(self.physical, &conversation)?;
        project_history(&view.records, &conversation)
    }

    fn verify_call_in_conversation(
        &self,
        view: &HistorySnapshot,
        original: &[Value],
        call: &Value,
    ) -> Result<()> {
        let reference = text(call, "callRef")?;
        let turn = view
            .records
            .get(&format!("turn:{}", text(call, "turnId")?))
            .ok_or_else(corrupt)?;
        if turn["requestId"] != call["requestId"] {
            return Err(corrupt());
        }
        // Require the call's declaration/receipt to stay in this exact
        // original conversation; no cross-conversation callRef relay.
        let mut declaration = None;
        let mut receipt = None;
        for entry in original {
            if let Some(calls) = entry.get("toolCalls") {
                for declared in calls.as_array().ok_or_else(corrupt)? {
                    if declared["callRef"] == reference {
                        if declared["name"] != call["name"]
                            || entry["turnId"] != call["turnId"]
                            || declaration
                                .replace((
                                    text(declared, "id")?,
                                    entry["index"].as_u64().ok_or_else(corrupt)?,
                                ))
                                .is_some()
                        {
                            return Err(corrupt());
                        }
                    }
                }
            }
            if entry["role"] == "tool" && entry["callRef"] == reference {
                if entry["name"] != call["name"]
                    || entry["turnId"] != call["turnId"]
                    || entry["isError"].as_bool().is_none()
                    || receipt
                        .replace((
                            text(entry, "callId")?,
                            entry["index"].as_u64().ok_or_else(corrupt)?,
                        ))
                        .is_some()
                {
                    return Err(corrupt());
                }
            }
        }
        if let Some((receipt_id, receipt_index)) = receipt {
            let (declared_id, declaration_index) = declaration.ok_or_else(corrupt)?;
            if receipt_id != declared_id || receipt_index <= declaration_index {
                return Err(corrupt());
            }
        }
        Ok(())
    }

    pub(super) fn message_producers(
        &self,
        view: &HistorySnapshot,
        messages: &[Value],
        cid: &str,
    ) -> Result<Vec<Value>> {
        let mut producers = Vec::new();
        let mut seen = BTreeSet::new();
        let mut original: Option<Vec<Value>> = None;
        for message in messages {
            for loc in crate::core::conversation::delegation::handoff::consumed(
                &view.records,
                message,
                cid,
            )? {
                if seen.insert(text(loc, "callRef")?.to_owned()) {
                    producers.push(loc.clone());
                }
            }
            let mut refs = Vec::new();
            if let Some(calls) = message.get("toolCalls") {
                for call in calls.as_array().ok_or_else(corrupt)? {
                    refs.push(text(call, "callRef")?);
                }
            }
            if message["role"] == "tool" {
                refs.push(text(message, "callRef")?);
            }
            for reference in refs {
                let Some(call) = view.records.get(&format!("call:{reference}")) else {
                    if message["role"] == "assistant" {
                        continue;
                    }
                    return Err(corrupt());
                };
                if call["callRef"] != reference || call["turnId"] != message["turnId"] {
                    return Err(corrupt());
                }
                let full = match &original {
                    Some(full) => full,
                    None => original.insert(self.messages(view, cid)?),
                };
                self.verify_call_in_conversation(view, full, call)?;
                if seen.insert(reference.to_owned()) {
                    producers.push(json!({"callRef":reference,"conversationId":cid}));
                }
            }
        }
        Ok(producers)
    }

    fn ask_snapshot(&self, view: &HistorySnapshot, request: &Value) -> Result<HistorySnapshot> {
        let upper = request["historyUntilCommit"]
            .as_u64()
            .filter(|upper| (1..=view.until_commit).contains(upper))
            .ok_or_else(corrupt)?;
        self.snapshot_at(view, upper)
    }

    fn snapshot_at(&self, view: &HistorySnapshot, upper: u64) -> Result<HistorySnapshot> {
        let mut seqs = None;
        for (key, value) in &view.records {
            if key.starts_with(timeline::NODE_PREFIX) {
                let seq = value["seq"].as_u64().ok_or_else(corrupt)?;
                if seq <= upper {
                    seqs.get_or_insert_with(BTreeSet::new).insert(seq);
                }
            }
        }
        let state = self.session.lock();
        if let Some(selected) = seqs.as_mut() {
            for key in view.records.keys() {
                if key.starts_with(super::state::COMPACTION_OP_PREFIX) {
                    for (seq, _) in state.journal.versions(key, Some(upper)) {
                        selected.insert(seq);
                    }
                }
            }
        }
        let records = state.journal.snapshot(seqs.as_ref(), Some(upper));
        let order = state
            .journal
            .order()
            .iter()
            .filter(|id| records.contains_key(*id))
            .cloned()
            .collect();
        Ok(HistorySnapshot {
            records,
            order,
            branch_id: view.branch_id.clone(),
            head: view.head.clone(),
            until_commit: upper,
        })
    }
}

/// A read-side fact with no call record is metadata only when one assistant
/// declaration in that turn and conversation names it and the item carries
/// no material. Anything else is a damaged page, not a source to authorize.
fn undeclared_metadata(view: &HistorySnapshot, item: &Value) -> Result<()> {
    if item["status"] != "not-executed"
        || item.get("prepared").is_some_and(|value| !value.is_null())
        || item.get("evidence").is_some_and(|value| !value.is_null())
        || item.get("sources").is_some()
    {
        return Err(corrupt());
    }
    let reference = text(item, "callRef")?;
    let name = text(item, "name")?;
    let turn = text(item, "turnId")?;
    let conversation = text(item, "conversationId")?;
    let mut found = false;
    for (key, message) in view
        .records
        .iter()
        .filter(|(key, _)| key.starts_with("message:"))
    {
        if message["role"] != "assistant" || message["turnId"] != turn {
            continue;
        }
        let Some(calls) = message.get("toolCalls").filter(|value| !value.is_null()) else {
            continue;
        };
        let (id, _) = key
            .strip_prefix("message:")
            .and_then(|key| key.rsplit_once(':'))
            .ok_or_else(corrupt)?;
        if id != conversation {
            continue;
        }
        for declared in calls.as_array().ok_or_else(corrupt)? {
            if declared["callRef"] != reference {
                continue;
            }
            if declared["name"] != name || found {
                return Err(corrupt());
            }
            found = true;
        }
    }
    if !found {
        return Err(corrupt());
    }
    Ok(())
}

fn absent(value: &Value, key: &str) -> bool {
    value.get(key).is_none_or(Value::is_null)
}
fn marker(value: &Value, key: &str) -> bool {
    value.as_object().is_some_and(|fields| {
        fields.len() == 2 && fields.contains_key(key) && fields.contains_key("bytes")
    })
}
