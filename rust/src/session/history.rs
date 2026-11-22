//! 固定分支历史:锁内解析路径与物理版本,锁外检查当前读取权并交付消息。

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

use super::{Session, SessionState, Target};
use crate::core::context::{project_history, project_messages, source_messages};
use crate::core::conversation::RECORD_KEY;
use crate::core::tool::{continuation_owners, dispatch, evidence, receipt, resolve_artifact_owner};
use crate::errors::{Error, Result};
use crate::records::timeline;

/// 主 conversation 的固定历史查询。缺省捕获当前分支及提交上界。
///
/// `cursor` 是上一页返回的不透明字符串;显式分支、head 与上界须与它一致。
/// `limit` 缺省 50,有效范围为 1..=200。非 interactive 返回 unsupported-capability。
#[derive(Clone, Debug, Default)]
pub struct MessageQuery {
    pub branch_id: Option<String>,
    pub head: Option<String>,
    pub cursor: Option<String>,
    pub limit: Option<u64>,
    pub until_commit: Option<u64>,
}

/// 一次模型历史准备的固定版本;原始物理历史与采用摘要后的模型消息分开交付。
///
/// records/order 来自同一次捕获,授权只沿 original 的原始来源展开。
pub(crate) struct ContextHistory {
    pub records: BTreeMap<String, Value>,
    pub order: Vec<String>,
    pub original: Vec<Value>,
    pub messages: Vec<Value>,
    pub compaction: Option<Value>,
    pub until_commit: u64,
    pub(crate) history_source: Value,
}

impl ContextHistory {
    /// 等待摘要等外部工作后,按当前权限复核本次固定原文的来源,不重取历史。
    pub(crate) fn authorize(&self, session: &Session, target: Target<'_>) -> Result<()> {
        authorize_messages(
            session,
            target,
            &self.records,
            &self.order,
            self.until_commit,
            &self.original,
        )
    }
}

/// 每个 id 都是所选路径中的固定版本。order 仍是 journal 的物理首插序。
pub(crate) struct HistorySnapshot {
    pub records: BTreeMap<String, Value>,
    pub branch_id: Option<String>,
    pub head: Option<String>,
    pub until_commit: u64,
    pub(crate) order: Vec<String>,
}

struct Cursor {
    branch_id: Option<String>,
    head: Option<String>,
    until_commit: u64,
    conversation_id: String,
    next_physical_index: u64,
}

impl HistorySnapshot {
    /// 调用方持有 session 锁;全卷 timeline 只解析关系,数据取祖先 seq 集合的版本。
    pub(crate) fn capture(state: &SessionState, query: &MessageQuery) -> Result<Self> {
        let index = timeline::checked_timeline(state.journal.records())?;
        let until = query.until_commit.unwrap_or(state.journal.seq());
        if until > state.journal.seq() || until == 0 {
            return Err(invalid_input());
        }
        let mut range = timeline::visible(&index, query.branch_id.as_deref(), None)?
            .ok_or_else(|| Error::new("invalid-branch-id", 400))?;
        if let Some(branch_id) = range.branch_id.as_deref() {
            if until < index.branches[branch_id].created_seq {
                return Err(invalid_input());
            }
        }
        let head = match query.head.as_deref() {
            Some(head) => Some(head),
            None => range
                .nodes
                .iter()
                .rev()
                .find(|node| index.nodes[*node].seq <= until)
                .map(String::as_str),
        };
        if query.head.is_some() && range.branch_id.is_none() {
            return Err(Error::new("invalid-head", 400));
        }
        if let Some(head) = head {
            range = timeline::visible(&index, range.branch_id.as_deref(), Some(head))?
                .ok_or_else(|| Error::new("invalid-head", 400))?;
        }
        if range.until_seq.is_some_and(|seq| seq > until) {
            return Err(invalid_input());
        }
        let seqs = history_seqs(&state.journal, &index, &range, until)?;
        let records = state.journal.snapshot(seqs.as_ref(), Some(until));
        let order = state
            .journal
            .order()
            .iter()
            .filter(|id| records.contains_key(*id))
            .cloned()
            .collect();
        Ok(Self {
            records,
            branch_id: range.branch_id,
            head: range.head,
            until_commit: until,
            order,
        })
    }

    pub(crate) fn messages(&self, target: Target<'_>) -> Result<Vec<Value>> {
        snapshot_messages(&self.records, target)
    }

    /// 只沿实际消息的 callRef 及协调调用的原冻结请求/回执展开,不扫描全卷 calls。
    pub(super) fn authorize(
        &self,
        session: &Session,
        target: Target<'_>,
        messages: &[Value],
    ) -> Result<()> {
        authorize_messages(
            session,
            target,
            &self.records,
            &self.order,
            self.until_commit,
            messages,
        )
    }
}

/// 分叉点上的非节点手动压缩批次只跟随执行它的那条分支继承。
pub(crate) fn history_seqs(
    journal: &crate::storage::Journal,
    index: &timeline::TimelineIndex,
    range: &timeline::VisibleRange,
    until_commit: u64,
) -> Result<Option<BTreeSet<u64>>> {
    let Some(mut seqs) = range.seqs.clone() else {
        return Ok(None);
    };
    let Some(branch_id) = range.branch_id.as_deref() else {
        return Ok(Some(seqs));
    };
    for (key, op) in journal.records() {
        if !key.starts_with(super::state::COMPACTION_OP_PREFIX) {
            continue;
        }
        let branch = op
            .as_object()
            .and_then(|obj| obj.get("branch"))
            .and_then(Value::as_object)
            .ok_or_else(corrupt)?;
        let op_branch = branch
            .get("branchId")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .ok_or_else(corrupt)?;
        let op_head = branch
            .get("head")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .ok_or_else(corrupt)?;
        let Some(at) = range.nodes.iter().position(|id| id == op_head) else {
            continue;
        };
        let owner = match range.nodes.get(at + 1) {
            None => branch_id.to_owned(),
            Some(next) => {
                let node = index.nodes.get(next).ok_or_else(corrupt)?;
                super::read::creating_branch(index, node, None)?.ok_or_else(corrupt)?
            }
        };
        if owner == op_branch {
            for (seq, _) in journal.versions(key, Some(until_commit)) {
                seqs.insert(seq);
            }
        }
    }
    Ok(Some(seqs))
}

fn snapshot_messages(records: &BTreeMap<String, Value>, target: Target<'_>) -> Result<Vec<Value>> {
    let conversation = records.get(&target.record_id()).ok_or_else(|| {
        if matches!(target, Target::Main) {
            corrupt()
        } else {
            conversation_forbidden()
        }
    })?;
    project_history(records, conversation)
}

fn authorize_messages(
    session: &Session,
    target: Target<'_>,
    records: &BTreeMap<String, Value>,
    order: &[String],
    until_commit: u64,
    messages: &[Value],
) -> Result<()> {
    session.check("read")?;
    let full = if records.contains_key(&target.record_id()) {
        snapshot_messages(records, target)?
    } else {
        messages.to_vec()
    };
    authorize_conversation_calls(
        session,
        records,
        order,
        until_commit,
        &full,
        messages,
        &mut BTreeSet::new(),
    )?;
    // 已披露技能目录生成的助手回复也依赖该次请求冻结的 `catalogSkills` 来源。
    let mut catalog_sources = Vec::new();
    for message in messages {
        if crate::core::context::is_interrupt_note(message) {
            continue;
        }
        if message["role"] == "assistant"
            && let Some(resp_ref) = message.get("responseRef").and_then(Value::as_str)
            && let Some(request) = records.get(&format!("request:{resp_ref}"))
        {
            for source in
                crate::core::model::skill_text::skill_source_names(request.get("catalogSkills"))
            {
                if !catalog_sources.contains(&source) {
                    catalog_sources.push(source);
                }
            }
        }
    }
    if !catalog_sources.is_empty() {
        crate::core::model::skill_text::authorize_skill_read(session, &catalog_sources)?;
    }
    // A child 的定位表可以包含兄弟路径,身份必须在所选版本中仍可达。
    if !matches!(target, Target::Main) && !records.contains_key(&target.record_id()) {
        return Err(conversation_forbidden());
    }
    Ok(())
}

/// 从所选路径目标对话的完整原始消息中收集 `current_call_ref` 之前的已提交调用
/// （含同批前项）以及该对话全部已提交调用（用于 `p1.` 唯一性与完整性校验）。
fn conversation_calls_around(
    records: &BTreeMap<String, Value>,
    full_messages: &[Value],
    current_call_ref: &str,
) -> Result<(Vec<Value>, Vec<Value>)> {
    let mut seen = BTreeSet::new();
    let mut preceding = Vec::new();
    let mut all = Vec::new();
    let mut found_self = false;
    for message in full_messages {
        if crate::core::context::is_interrupt_note(message) {
            continue;
        }
        let mut items: Vec<(&str, &Value)> = Vec::new();
        if let Some(calls) = message.get("toolCalls").filter(|value| !value.is_null()) {
            for declared in calls.as_array().ok_or_else(corrupt)? {
                let reference = declared["callRef"]
                    .as_str()
                    .filter(|value| !value.is_empty())
                    .ok_or_else(corrupt)?;
                items.push((reference, &declared["name"]));
            }
        }
        if message["role"] == "tool" {
            let reference = message["callRef"]
                .as_str()
                .filter(|value| !value.is_empty())
                .ok_or_else(corrupt)?;
            items.push((reference, &message["name"]));
        }
        for (reference, expected_name) in items {
            if reference == current_call_ref {
                found_self = true;
                continue;
            }
            if !seen.insert(reference.to_owned()) {
                continue;
            }
            let Some(candidate) = records.get(&format!("call:{reference}")) else {
                if message["role"] == "tool" {
                    return Err(corrupt());
                }
                continue;
            };
            if candidate["callRef"].as_str() != Some(reference)
                || candidate["turnId"] != message["turnId"]
                || &candidate["name"] != expected_name
            {
                return Err(corrupt());
            }
            if !found_self {
                preceding.push(candidate.clone());
            }
            all.push(candidate.clone());
        }
    }
    if !found_self {
        return Err(corrupt());
    }
    Ok((preceding, all))
}

/// 定位一条已提交成功 `read_artifact` 页的原生产者。
///
/// - `p1.` 引用必须带 `producerCallRef`，且该定位必须指向所选路径、目标对话中
///   位于当前页之前的真实 `succeeded` 生产者（`continuation.p1 == artifact_ref`，
///   无矛盾或重复 `p1`）；任何缺失、不一致、跨分支、跨对话或非 `succeeded` 均
///   返回 `corrupt-session`，绝不回退 `owned_refs` 首个匹配。
/// - 裸 64-hex 引用带 `producerCallRef` 时同样按该定位核验原生产者确实拥有该裸
///   引用；缺 `producerCallRef`（旧日志）沿所选路径目标对话当前页之前的既有
///   `owned_refs` 顺序取最早拥有者，找不到返回 `corrupt-session`。
pub(crate) fn resolve_succeeded_page_producer(
    records: &BTreeMap<String, Value>,
    full_messages: &[Value],
    page: &Value,
    artifact_ref: &str,
) -> Result<Value> {
    receipt::checked_continuation(page)?;
    if page["name"].as_str() != Some("read_artifact")
        || page["status"].as_str() != Some("succeeded")
    {
        return Err(corrupt());
    }
    let current_call_ref = page["callRef"]
        .as_str()
        .filter(|value| !value.is_empty())
        .ok_or_else(corrupt)?;
    let (preceding, all) = conversation_calls_around(records, full_messages, current_call_ref)?;
    let locator = page.get("producerCallRef").and_then(Value::as_str);

    if artifact_ref.starts_with("p1.") {
        let Some(producer_ref) = locator else {
            return Err(corrupt());
        };
        if !evidence::is_continuation_ref(artifact_ref) {
            return Err(corrupt());
        }
        let owners = continuation_owners(&all, current_call_ref)?;
        let relayed = page_handoff(records, full_messages, page, artifact_ref)?;
        let Some(owner) = owners.get(artifact_ref) else {
            let loc = relayed.ok_or_else(corrupt)?;
            return records
                .get(&format!(
                    "call:{}",
                    loc["callRef"].as_str().ok_or_else(corrupt)?
                ))
                .cloned()
                .ok_or_else(corrupt);
        };
        if owner.call_ref != producer_ref {
            return Err(corrupt());
        }
        if !preceding
            .iter()
            .any(|call| call["callRef"].as_str() == Some(producer_ref))
        {
            return Err(corrupt());
        }
        return Ok(owner.record.clone());
    }

    if let Some(producer_ref) = locator {
        let Some(producer) = preceding
            .iter()
            .find(|call| call["callRef"].as_str() == Some(producer_ref))
        else {
            return Err(corrupt());
        };
        if !producer["prepared"].is_object() {
            return Err(corrupt());
        }
        let owns = evidence::owned_refs(producer)
            .iter()
            .any(|owned| !owned.starts_with("p1.") && owned == artifact_ref);
        if !owns {
            return Err(corrupt());
        }
        return Ok(producer.clone());
    }

    // 旧日志兼容：裸 64-hex 页无 producerCallRef 时沿既有 owned_refs 首个匹配。
    let Some(owner) = resolve_artifact_owner(&preceding, artifact_ref, current_call_ref)? else {
        return Err(corrupt());
    };
    Ok(owner.record)
}

/// Return the original conversation for recursive material reads.
pub(crate) fn located_page<'a>(
    r: &'a BTreeMap<String, Value>,
    full: &[Value],
    page: &Value,
    reference: &str,
    key: &'a str,
) -> Result<(Value, &'a str)> {
    let call = resolve_succeeded_page_producer(r, full, page, reference)?;
    if reference.starts_with("p1.")
        && let Some(loc) = page_handoff(r, full, page, reference)?
    {
        return Ok((call, loc["conversationKey"].as_str().ok_or_else(corrupt)?));
    }
    Ok((call, key))
}
pub(crate) fn page_handoff<'a>(
    r: &'a BTreeMap<String, Value>,
    full: &[Value],
    page: &Value,
    reference: &str,
) -> Result<Option<&'a Value>> {
    let at = full
        .iter()
        .position(|m| {
            m["toolCalls"]
                .as_array()
                .is_some_and(|ds| ds.iter().any(|d| d["callRef"] == page["callRef"]))
        })
        .ok_or_else(corrupt)?;
    let before = &full[..at];
    let Some(m) = before
        .iter()
        .find(|m| m["handoff"]["artifactRef"] == reference)
    else {
        return Ok(None);
    };
    let inbox = r
        .get(&format!(
            "inbox:{}",
            m["inboxId"].as_str().ok_or_else(corrupt)?
        ))
        .ok_or_else(corrupt)?;
    let cid = r
        .get(inbox["targetKey"].as_str().ok_or_else(corrupt)?)
        .and_then(|v| v["conversationId"].as_str())
        .ok_or_else(corrupt)?;
    let loc = crate::core::conversation::delegation::handoff::received(
        r,
        before,
        cid,
        page["requestId"].as_str().ok_or_else(corrupt)?,
        reference,
    )?;
    if let Some(loc) = loc
        && (loc["callRef"] != page["producerCallRef"] || loc["sources"] != page["sources"])
    {
        return Err(corrupt());
    }
    Ok(loc)
}

/// 未成功 `read_artifact` 调用的可选生产者定位（供事实读取闭包复核）。
///
/// 不可寻址引用（例如兄弟分支、未知 `p1.` 或非法形状 `p1.bad`）返回 `Ok(None)`，
/// 不误判为 `corrupt-session`。
pub(super) fn resolve_unsettled_page_producer(
    records: &BTreeMap<String, Value>,
    full_messages: &[Value],
    page: &Value,
    artifact_ref: &str,
) -> Result<Option<Value>> {
    receipt::checked_continuation(page)?;
    let current_call_ref = page["callRef"]
        .as_str()
        .filter(|value| !value.is_empty())
        .ok_or_else(corrupt)?;
    let (preceding, _all) = conversation_calls_around(records, full_messages, current_call_ref)?;
    Ok(
        resolve_artifact_owner(&preceding, artifact_ref, current_call_ref)?
            .map(|owner| owner.record),
    )
}

fn authorize_conversation_calls(
    session: &Session,
    records: &BTreeMap<String, Value>,
    order: &[String],
    until_commit: u64,
    full_messages: &[Value],
    selected_messages: &[Value],
    checked: &mut BTreeSet<(u64, String)>,
) -> Result<()> {
    let mut refs_order = Vec::new();
    let mut required_map = BTreeMap::new();
    for (reference, required) in referenced_calls(selected_messages) {
        match required_map.get_mut(&reference) {
            Some(flag) => *flag |= required,
            None => {
                required_map.insert(reference.clone(), required);
                refs_order.push(reference);
            }
        }
    }
    // 挂起被成功 read_artifact 页指向的 producerCallRef，直到该页的第一道门通过后再递归，
    // 防止第一道门拒绝时提前解开原生产者的 preparedRef 附件。
    let mut deferred = BTreeSet::new();
    for reference in &refs_order {
        let Some(call) = records.get(&format!("call:{reference}")) else {
            continue;
        };
        if call["name"].as_str() == Some("read_artifact")
            && call["status"].as_str() == Some("succeeded")
        {
            if let Some(producer) = call
                .get("producerCallRef")
                .and_then(Value::as_str)
                .filter(|producer| !producer.is_empty() && *producer != reference.as_str())
            {
                deferred.insert(producer.to_owned());
            }
        }
    }
    let mut visiting = BTreeSet::new();
    for reference in &refs_order {
        if deferred.contains(reference) {
            continue;
        }
        authorize_call(
            session,
            records,
            order,
            until_commit,
            full_messages,
            reference,
            required_map[reference],
            &mut visiting,
            checked,
        )?;
    }
    // 兜底：若存在环状或异常 deferred 项未被任何成功页访问，仍须补查。
    for reference in &refs_order {
        if !deferred.contains(reference) || checked.contains(&(until_commit, reference.clone())) {
            continue;
        }
        authorize_call(
            session,
            records,
            order,
            until_commit,
            full_messages,
            reference,
            required_map[reference],
            &mut visiting,
            checked,
        )?;
    }
    for m in selected_messages {
        if let Some(id) = m.get("inboxId").and_then(Value::as_str) {
            let inbox = records.get(&format!("inbox:{id}")).ok_or_else(corrupt)?;
            let key = inbox["targetKey"].as_str().ok_or_else(corrupt)?;
            let cid = records
                .get(key)
                .and_then(|c| c["conversationId"].as_str())
                .ok_or_else(corrupt)?;
            for loc in crate::core::conversation::delegation::handoff::consumed(records, m, cid)? {
                let origin = records
                    .get(loc["conversationKey"].as_str().ok_or_else(corrupt)?)
                    .ok_or_else(corrupt)?;
                let history = project_history(records, origin)?;
                authorize_call(
                    session,
                    records,
                    order,
                    until_commit,
                    &history,
                    loc["callRef"].as_str().ok_or_else(corrupt)?,
                    true,
                    &mut visiting,
                    checked,
                )?;
            }
        } else if m.get("handoff").is_some() || m.get("producers").is_some() {
            return Err(corrupt());
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn authorize_call(
    session: &Session,
    records: &BTreeMap<String, Value>,
    order: &[String],
    until_commit: u64,
    full_messages: &[Value],
    reference: &str,
    required: bool,
    visiting: &mut BTreeSet<String>,
    checked: &mut BTreeSet<(u64, String)>,
) -> Result<()> {
    if visiting.contains(reference) {
        return Err(corrupt());
    }
    let key = (until_commit, reference.to_owned());
    if checked.contains(&key) {
        return Ok(());
    }
    let Some(call) = records.get(&format!("call:{reference}")) else {
        // 已保存 assistant 批中的调用可能尚未开始,故还没有 call 记录。
        if required {
            return Err(corrupt());
        }
        checked.insert(key);
        return Ok(());
    };
    receipt::checked_continuation(call)?;
    let name = call["name"].as_str().ok_or_else(corrupt)?;
    let is_succeeded_read = name == "read_artifact" && call["status"].as_str() == Some("succeeded");
    let has_evidence = call.get("evidence").is_some_and(|value| !value.is_null());
    if name == "read_artifact" && is_succeeded_read != has_evidence {
        return Err(corrupt());
    }
    let Some(prepared) = call.get("prepared").filter(|value| !value.is_null()) else {
        if is_succeeded_read {
            return Err(corrupt());
        }
        checked.insert(key);
        return Ok(());
    };
    let sources = crate::records::read_sources::frozen_sources(records, call)?;
    let prepared = if prepared.as_object().is_some_and(|fields| {
        fields.len() == 2 && fields.contains_key("preparedRef") && fields.contains_key("bytes")
    }) {
        let prepared_ref = prepared["preparedRef"].as_str().ok_or_else(corrupt)?;
        serde_json::from_slice(&evidence::read(&session.artifacts_dir(), prepared_ref)?)
            .map_err(|_| corrupt())?
    } else {
        prepared.clone()
    };
    dispatch::authorize(
        session,
        "read",
        json!({"name": name, "arguments": prepared}),
        &sources,
    )?;
    visiting.insert(reference.to_owned());
    if is_succeeded_read {
        let artifact_ref = prepared["artifactRef"].as_str().ok_or_else(corrupt)?;
        let producer = resolve_succeeded_page_producer(records, full_messages, call, artifact_ref)?;
        let producer_ref = producer["callRef"].as_str().ok_or_else(corrupt)?;
        authorize_call(
            session,
            records,
            order,
            until_commit,
            full_messages,
            producer_ref,
            true,
            visiting,
            checked,
        )?;
    } else if name == "conversation_message" && prepared["mode"] != "send" {
        // ask 的来源是当时实际冻结的目标闭合历史,不是 child 的最新历史。
        let identity = prepared["conversationId"].as_str().ok_or_else(corrupt)?;
        require_conversation(records, order, identity)?;
        if call.get("evidence").is_some() {
            let (request_key, request) = ask_request(records, order, call)?;
            let prepared_snapshot = ask_snapshot(session, records, until_commit, request)?;
            if prepared_snapshot.records.contains_key(request_key) {
                return Err(corrupt());
            }
            let conv_key = require_conversation(
                &prepared_snapshot.records,
                &prepared_snapshot.order,
                identity,
            )?;
            let target = target_for_key(conv_key);
            let original = prepared_snapshot.messages(target)?;
            let frozen = request["messages"].as_array().ok_or_else(corrupt)?;
            if frozen.len() < 3
                || frozen[frozen.len() - 2]["role"] != "system"
                || frozen.last() != Some(&json!({"role": "user", "content": prepared["content"]}))
            {
                return Err(corrupt());
            }
            let sources = source_messages(
                &prepared_snapshot.records,
                &original,
                &frozen[..frozen.len() - 2],
                identity,
            )?;
            authorize_conversation_calls(
                session,
                &prepared_snapshot.records,
                &prepared_snapshot.order,
                prepared_snapshot.until_commit,
                &original,
                &sources,
                checked,
            )?;
        }
    } else if name == "conversation_observe" {
        // 回执只引用这些目标当时已计入的消息,后续 child 消息不能扩大来源。
        if let Some(evidence) = call.get("evidence") {
            let value = crate::core::tool::evidence_value(evidence, &session.artifacts_dir())?;
            for item in value["items"].as_array().into_iter().flatten() {
                let identity = item["conversationId"].as_str().ok_or_else(corrupt)?;
                let conv_key = require_conversation(records, order, identity)?;
                let target = target_for_key(conv_key);
                let history = snapshot_messages(records, target)?;
                let receipts = observed_receipts(&history, item)?;
                authorize_conversation_calls(
                    session,
                    records,
                    order,
                    until_commit,
                    &history,
                    &receipts,
                    checked,
                )?;
            }
        }
    } else if name == "recall"
        && let Some(recall_ref) = call.get("recallRequestRef").and_then(Value::as_str)
    {
        // 成功合成的 recall 回执须按 recallRequestRef 复核送入辅助模型的全部候选(含未引用项)。
        let candidates = crate::core::recall::recall_candidate_messages(
            records,
            full_messages,
            reference,
            recall_ref,
        )?;
        for candidate in &candidates {
            if candidate["role"] == "tool"
                && let Some(candidate_ref) = candidate.get("callRef").and_then(Value::as_str)
                && candidate_ref != reference
            {
                authorize_call(
                    session,
                    records,
                    order,
                    until_commit,
                    full_messages,
                    candidate_ref,
                    true,
                    visiting,
                    checked,
                )?;
            } else if candidate["role"] == "assistant"
                && let Some(resp_ref) = candidate.get("responseRef").and_then(Value::as_str)
            {
                let producing = records
                    .get(&format!("request:{resp_ref}"))
                    .filter(|value| value.is_object())
                    .ok_or_else(corrupt)?;
                crate::core::model::skill_text::authorize_request_read(session, producing)?;
            }
        }
    }
    visiting.remove(reference);
    checked.insert(key);
    Ok(())
}

fn target_for_key(key: &str) -> Target<'_> {
    if key == RECORD_KEY {
        Target::Main
    } else if key.starts_with(super::CHILD_PREFIX) {
        Target::Child(key)
    } else {
        Target::Investigation(key)
    }
}

/// 协调 ask 串行执行,request 先于自身 call 首插;前一 call 或本批 assistant
/// 声明开始本次窗口。同 turn 的后续 ask 在本 call 之后,不能顶替旧请求。
pub(crate) fn ask_request<'a>(
    records: &'a BTreeMap<String, Value>,
    order: &'a [String],
    call: &Value,
) -> Result<(&'a str, &'a Value)> {
    let call_key = format!("call:{}", call["callRef"].as_str().ok_or_else(corrupt)?);
    let mut candidates: Vec<(&str, &Value)> = Vec::new();
    let mut caller_key = None;
    for id in order {
        if id == &call_key {
            let [(request_key, request)] = candidates.as_slice() else {
                return Err(corrupt());
            };
            if request["owner"]["conversationKey"].as_str() != caller_key
                || request["owner"]["submissionId"] != call["requestId"]
                || caller_key.is_none()
            {
                return Err(corrupt());
            }
            return Ok((request_key, request));
        }
        let record = &records[id];
        if record["turnId"] == call["turnId"] {
            if id.starts_with("call:") {
                candidates.clear();
            }
            if id.starts_with("message:") && record["role"] == "assistant" {
                candidates.clear();
                caller_key = None;
                if record["toolCalls"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|declared| declared["callRef"] == call["callRef"])
                {
                    let identity = id
                        .strip_prefix("message:")
                        .and_then(|rest| rest.rsplit_once(':'))
                        .map(|(identity, _)| identity)
                        .ok_or_else(corrupt)?;
                    caller_key = Some(require_conversation(records, order, identity)?);
                }
            }
        }
        if id.starts_with("request:")
            && record["purpose"] == "ask"
            && record["owner"]["turnId"] == call["turnId"]
        {
            candidates.push((id.as_str(), record));
        }
    }
    Err(corrupt())
}

/// 只从读取方已选路径的 node seq 会员集合重建旧准备版本;loop 没有 node,
/// 直接用物理上界。取值不重新解析 current,也不从摘要正文猜采用版本。
pub(crate) fn ask_snapshot(
    session: &Session,
    records: &BTreeMap<String, Value>,
    view_upper: u64,
    request: &Value,
) -> Result<HistorySnapshot> {
    let until_commit = request["historyUntilCommit"]
        .as_u64()
        .filter(|upper| (1..=view_upper).contains(upper))
        .ok_or_else(corrupt)?;
    let mut seqs = None;
    for (id, record) in records {
        if id.starts_with(timeline::NODE_PREFIX) {
            let seq = record["seq"].as_u64().ok_or_else(corrupt)?;
            let selected = seqs.get_or_insert_with(BTreeSet::new);
            if seq <= until_commit {
                selected.insert(seq);
            }
        }
    }
    let state = session.lock();
    if let Some(selected) = seqs.as_mut() {
        for key in records.keys() {
            if key.starts_with(super::state::COMPACTION_OP_PREFIX) {
                for (seq, _) in state.journal.versions(key, Some(until_commit)) {
                    selected.insert(seq);
                }
            }
        }
    }
    let records = state.journal.snapshot(seqs.as_ref(), Some(until_commit));
    let order = state
        .journal
        .order()
        .iter()
        .filter(|id| records.contains_key(*id))
        .cloned()
        .collect();
    let branch_id = records
        .get(timeline::CURRENT_KEY)
        .and_then(|current| current["branchId"].as_str())
        .map(str::to_owned);
    let head = records
        .get(timeline::CURRENT_KEY)
        .and_then(|current| current["head"].as_str())
        .map(str::to_owned);
    Ok(HistorySnapshot {
        records,
        order,
        branch_id,
        head,
        until_commit,
    })
}

fn require_conversation<'a>(
    records: &BTreeMap<String, Value>,
    order: &'a [String],
    identity: &str,
) -> Result<&'a str> {
    order
        .iter()
        .find(|id| {
            id.starts_with("conversation:")
                && records[*id]["conversationId"].as_str() == Some(identity)
        })
        .map(String::as_str)
        .ok_or_else(conversation_forbidden)
}

pub(super) fn messages(session: &Session, query: MessageQuery) -> Result<Value> {
    if !session.channel().is_interactive() {
        return Err(Error::new("unsupported-capability", 400));
    }
    let limit = query.limit.unwrap_or(50);
    if !(1..=200).contains(&limit) {
        return Err(invalid_input());
    }
    let state = session.lock();
    let journal_seq = state.journal.seq();
    if query.branch_id.as_deref() == Some("") {
        return Err(Error::new("invalid-branch-id", 400));
    }
    if query.head.as_deref() == Some("") {
        return Err(Error::new("invalid-head", 400));
    }
    if query
        .until_commit
        .is_some_and(|until| until == 0 || until > journal_seq)
    {
        return Err(invalid_input());
    }
    let cursor = query
        .cursor
        .as_deref()
        .map(|token| decode_cursor(session, token))
        .transpose()?;
    if let Some(cursor) = &cursor {
        if query
            .branch_id
            .as_ref()
            .is_some_and(|id| Some(id) != cursor.branch_id.as_ref())
            || query
                .head
                .as_ref()
                .is_some_and(|head| Some(head) != cursor.head.as_ref())
            || query
                .until_commit
                .is_some_and(|until| until != cursor.until_commit)
        {
            return Err(invalid_cursor());
        }
    }
    let bound = cursor.as_ref().map(|cursor| MessageQuery {
        branch_id: cursor.branch_id.clone(),
        head: cursor.head.clone(),
        until_commit: Some(cursor.until_commit),
        ..Default::default()
    });
    let snapshot =
        HistorySnapshot::capture(&state, bound.as_ref().unwrap_or(&query)).map_err(|error| {
            if cursor.is_some() && error.status == 400 {
                invalid_cursor()
            } else {
                error
            }
        })?;
    let conversation_id = snapshot
        .records
        .get(RECORD_KEY)
        .and_then(|conversation| conversation["conversationId"].as_str())
        .ok_or_else(corrupt)?
        .to_owned();
    if cursor.as_ref().is_some_and(|cursor| {
        cursor.conversation_id != conversation_id
            || cursor.branch_id != snapshot.branch_id
            || cursor.head != snapshot.head
    }) {
        return Err(invalid_cursor());
    }
    let history = snapshot.messages(Target::Main)?;
    drop(state);
    snapshot.authorize(session, Target::Main, &history)?;
    let start = cursor
        .as_ref()
        .map_or(0, |cursor| cursor.next_physical_index);
    let mut page = crate::core::surface::message_page(&history, start, limit)?;
    let next = page["nextCursor"]
        .as_u64()
        .map(|next| encode_cursor(session, &snapshot, &conversation_id, next));
    page["nextCursor"] = json!(next);
    page["branchId"] = json!(snapshot.branch_id);
    page["head"] = json!(snapshot.head);
    page["untilCommit"] = json!(snapshot.until_commit);
    Ok(page)
}

pub(super) fn history(session: &Session, target: Target<'_>) -> Result<Vec<Value>> {
    let state = session.lock();
    let snapshot = HistorySnapshot::capture(&state, &MessageQuery::default())?;
    let messages = snapshot.messages(target)?;
    drop(state);
    snapshot.authorize(session, target, &messages)?;
    Ok(messages)
}

/// 新模型请求的历史准备:一次捕获原文及记录,锁外授权后才采用摘要投影。
pub(super) fn context(session: &Session, target: Target<'_>) -> Result<ContextHistory> {
    prepare_context(session, target, None)
}

pub(super) fn context_through(
    session: &Session,
    target: Target<'_>,
    through_index: u64,
) -> Result<ContextHistory> {
    prepare_context(session, target, Some(through_index))
}

fn prepare_context(
    session: &Session,
    target: Target<'_>,
    through_index: Option<u64>,
) -> Result<ContextHistory> {
    let state = session.lock();
    let snapshot = HistorySnapshot::capture(&state, &MessageQuery::default())?;
    let mut original = snapshot.messages(target)?;
    if let Some(through) = through_index {
        original.retain(|message| {
            message["index"]
                .as_u64()
                .is_some_and(|index| index <= through)
        });
    }
    let conversation_id = snapshot
        .records
        .get(&target.record_id())
        .and_then(|conversation| conversation["conversationId"].as_str())
        .ok_or_else(corrupt)?;
    // Preserve the actual selection before any host authorization can reenter Session.
    let history_source = json!({
        "branchId": snapshot.branch_id,
        "head": snapshot.head,
        "untilCommit": snapshot.until_commit,
        "conversationKey": target.record_id(),
        "conversationId": conversation_id,
    });
    drop(state);
    snapshot.authorize(session, target, &original)?;
    let (messages, compaction) = project_messages(&snapshot.records, &original, conversation_id)?;
    Ok(ContextHistory {
        records: snapshot.records,
        order: snapshot.order,
        original,
        messages,
        compaction,
        until_commit: snapshot.until_commit,
        history_source,
    })
}

/// 当前路径目标对话实际声明或回执的已提交调用:只读派生,不发起授权。
///
/// 引用只取该对话消息里的 `callRef`;调用记录从同一次固定快照读取。已声明
/// 但尚未开始的调用没有记录,因此不提供材料归属。结果供执行层定位原产出,
/// 不把物理调用表或兄弟分支的引用带进来。
pub(super) fn artifact_calls(session: &Session, target: Target<'_>) -> Result<Vec<Value>> {
    let state = session.lock();
    let snapshot = HistorySnapshot::capture(&state, &MessageQuery::default())?;
    let messages = snapshot.messages(target)?;
    let mut seen = BTreeSet::new();
    let mut calls = Vec::new();
    for (reference, _) in referenced_calls(&messages) {
        if !seen.insert(reference.clone()) {
            continue;
        }
        if let Some(call) = snapshot.records.get(&format!("call:{reference}")) {
            calls.push(call.clone());
        }
    }
    Ok(calls)
}

/// 可定位并不等于可读取:供现有委派寻址在消费历史前作最小路径核对。
pub(crate) fn require_target(session: &Session, key: &str) -> Result<()> {
    let state = session.lock();
    let snapshot = HistorySnapshot::capture(&state, &MessageQuery::default())?;
    if snapshot.records.contains_key(key) {
        Ok(())
    } else {
        Err(conversation_forbidden())
    }
}

fn referenced_calls(messages: &[Value]) -> Vec<(String, bool)> {
    let mut calls = Vec::new();
    for message in messages {
        if crate::core::context::is_interrupt_note(message) {
            continue;
        }
        for call in message["toolCalls"].as_array().into_iter().flatten() {
            if let Some(reference) = call["callRef"].as_str() {
                calls.push((reference.to_owned(), false));
            }
        }
        if message["role"] == "tool" {
            if let Some(reference) = message["callRef"].as_str() {
                calls.push((reference.to_owned(), true));
            }
        }
    }
    calls
}

/// 原 observe 回执实际消费前缀里的 tool 回执。
///
/// model/tool 计数一起固定当时的消费边界:assistant 计数只用于定位和验证
/// 前缀,其中尚未配对的工具声明不能导入之后才出现的 prepared/result。计数
/// 缺失、前缀不足或结构越过边界都按损坏拒绝,不静默跳过。
pub(super) fn observed_receipts(history: &[Value], item: &Value) -> Result<Vec<Value>> {
    let mut model_left = item["modelCalls"].as_u64().ok_or_else(corrupt)?;
    let mut tool_left = item["toolCalls"].as_u64().ok_or_else(corrupt)?;
    let mut receipts = Vec::new();
    for message in history {
        if crate::core::context::is_interrupt_note(message) {
            continue;
        }
        if model_left == 0 && tool_left == 0 {
            break;
        }
        match message["role"].as_str() {
            Some("assistant") => {
                if model_left == 0 {
                    return Err(corrupt());
                }
                model_left -= 1;
            }
            Some("tool") => {
                if tool_left == 0 {
                    return Err(corrupt());
                }
                tool_left -= 1;
                receipts.push(message.clone());
            }
            _ => {}
        }
    }
    if model_left != 0 || tool_left != 0 {
        return Err(corrupt());
    }
    Ok(receipts)
}

/// 所有 session 游标共用的 JSON Value ↔ hex 原始编解码。
pub(super) fn encode_cursor_value(value: &Value) -> String {
    serde_json::to_vec(value)
        .expect("JSON value serializes")
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

pub(super) fn decode_cursor_value(token: &str) -> Option<Value> {
    if token.len() % 2 != 0 || !token.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let bytes: Vec<u8> = token
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| {
            let digit = |byte: u8| (byte as char).to_digit(16).unwrap_or_default() as u8;
            digit(pair[0]) * 16 + digit(pair[1])
        })
        .collect();
    serde_json::from_slice(&bytes).ok()
}

fn encode_cursor(
    session: &Session,
    snapshot: &HistorySnapshot,
    conversation_id: &str,
    next: u64,
) -> String {
    let value = json!({"channel": session.channel().name(), "sessionId": session.session_id(),
        "kind": "messages", "conversationId": conversation_id, "branchId": snapshot.branch_id,
        "head": snapshot.head, "untilCommit": snapshot.until_commit, "nextPhysicalIndex": next});
    encode_cursor_value(&value)
}

fn decode_cursor(session: &Session, token: &str) -> Result<Cursor> {
    let value = decode_cursor_value(token).ok_or_else(invalid_cursor)?;
    if value.as_object().is_none_or(|fields| fields.len() != 8)
        || value["channel"] != session.channel().name()
        || value["sessionId"] != session.session_id()
        || value["kind"] != "messages"
    {
        return Err(invalid_cursor());
    }
    let optional = |key| match &value[key] {
        Value::Null => Ok(None),
        Value::String(text) if !text.is_empty() => Ok(Some(text.clone())),
        _ => Err(invalid_cursor()),
    };
    let branch_id = optional("branchId")?;
    let head = optional("head")?;
    if branch_id.is_some() != head.is_some() {
        return Err(invalid_cursor());
    }
    Ok(Cursor {
        branch_id,
        head,
        until_commit: value["untilCommit"].as_u64().ok_or_else(invalid_cursor)?,
        conversation_id: value["conversationId"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or_else(invalid_cursor)?
            .to_owned(),
        next_physical_index: value["nextPhysicalIndex"]
            .as_u64()
            .ok_or_else(invalid_cursor)?,
    })
}

fn invalid_input() -> Error {
    Error::new("invalid-input", 400)
}
fn invalid_cursor() -> Error {
    Error::new("invalid-cursor", 400)
}
fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}
fn conversation_forbidden() -> Error {
    Error::new("conversation-forbidden", 403)
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::path::Path;
    use std::sync::atomic::{AtomicU8, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;
    use serde_json::{Value, json};
    use uuid::Uuid;

    use super::{HistorySnapshot, MessageQuery};
    use crate::core::context::{build_interactive_messages, replacement_messages};
    use crate::core::conversation::{RECORD_KEY, message_id};
    use crate::session::{Session, Target, change};
    use crate::{
        AgentServer, Authorize, Decision, Error, InteractiveChannel, ModelStream, Protocol, Replay,
        ServerOptions, ToolDefinition, define_interactive_channel, define_tool,
    };

    const WAIT: Duration = Duration::from_secs(5);
    type ReadAction = Box<dyn FnOnce() + Send>;

    #[derive(Default)]
    struct Policy {
        source_decision: AtomicU8,
        reads: Mutex<Vec<Value>>,
        on_read: Mutex<Option<ReadAction>>,
    }

    impl Policy {
        fn authorize(self: &Arc<Self>) -> Authorize {
            let policy = Arc::clone(self);
            Arc::new(move |access| {
                if access["action"] != "read" {
                    return Decision::Allow;
                }
                policy.reads.lock().unwrap().push(access.clone());
                let action = policy.on_read.lock().unwrap().take();
                if let Some(action) = action {
                    action();
                }
                if access["tool"]["name"] != "fetch" {
                    return Decision::Allow;
                }
                match policy.source_decision.load(Ordering::SeqCst) {
                    1 => Decision::Deny,
                    2 => Decision::Unknown,
                    _ => Decision::Allow,
                }
            })
        }
    }

    #[derive(Default)]
    struct Script(Mutex<VecDeque<Value>>);

    #[async_trait]
    impl Protocol for Script {
        async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
            let result = self
                .0
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected sampling");
            Ok(Box::pin(futures_util::stream::once(
                async move { Ok(result) },
            )))
        }
    }

    fn server(path: &Path, script: Arc<Script>, policy: &Arc<Policy>) -> AgentServer {
        let fetch = define_tool(ToolDefinition {
            name: "fetch".into(),
            description: "Read one source".into(),
            parameters: json!({"type": "object"}),
            parse: Some(Arc::new(|args| {
                let mut prepared = args.clone();
                prepared["normalized"] = json!(true);
                Ok(prepared)
            })),
            execute: Arc::new(|_| Box::pin(async { Ok(json!({"evidence": "source text"})) })),
            to_model: None,
            sources: vec!["documents".into()],
            replay: Replay::Safe,
        })
        .unwrap();
        let channel = define_interactive_channel(InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Keep the original instructions.".into(),
            tools: Some(vec!["fetch".into()]),
            ..Default::default()
        })
        .unwrap();
        AgentServer::create(ServerOptions {
            data_dir: path.into(),
            channels: vec![channel.into()],
            mcp_sources: Vec::new(),
            registered_tools: vec![fetch],
            providers: vec![json!({"id": "prov", "type": "chat-completions",
                "baseUrl": "https://example.invalid/v1",
                "auth": {"scheme": "bearer", "credentialRef": "key"},
                "models": [{"id": "text", "contextTokens": 200000, "maxOutputTokens": 512}]})],
            authorize: policy.authorize(),
            resolve_credential: Arc::new(|_, _| Ok("secret".into())),
            protocol: Some(script),
        })
        .unwrap()
    }

    async fn open(owner: &AgentServer, id: &str) -> Arc<Session> {
        tokio::time::timeout(
            WAIT,
            owner.create_session(
                "chat",
                id,
                json!({"namespace": "test", "id": "alice"}),
                None,
            ),
        )
        .await
        .unwrap()
        .unwrap()
    }

    async fn turn(session: &Arc<Session>, script: &Script, id: &str, fetch: bool) {
        if fetch {
            script.0.lock().unwrap().push_back(json!({"type": "result", "text": "", "stop": "tools",
                "toolCalls": [{"id": "call_0", "name": "fetch", "arguments": "{\"resource\":\"original\"}"}]}));
        }
        script
            .0
            .lock()
            .unwrap()
            .push_back(json!({"type": "result", "text": format!("{id}-answer"), "stop": "stop"}));
        let submission = session.submit(id, id).unwrap();
        assert_eq!(
            tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
            "completed"
        );
        tokio::time::timeout(WAIT, session.when_idle())
            .await
            .unwrap()
            .unwrap();
    }

    fn commit(session: &Session, changes: &[Value]) {
        let mut state = session.lock();
        state.append(changes).unwrap();
        state.apply(changes);
    }

    // 这里只提交合法的已有采用事实;摘要执行与原子采用由后续消费者验收。
    fn adoption(session: &Session, source: &str, to: usize, previous: Option<&str>) -> Vec<Value> {
        let state = session.lock();
        let snapshot = HistorySnapshot::capture(&state, &MessageQuery::default()).unwrap();
        let original = snapshot.messages(Target::Main).unwrap();
        let cid = snapshot.records[RECORD_KEY]["conversationId"]
            .as_str()
            .unwrap();
        let template = snapshot
            .order
            .iter()
            .rev()
            .find_map(|id| {
                let request = &snapshot.records[id];
                (id.starts_with("request:") && request["purpose"] == "answer")
                    .then(|| request.clone())
            })
            .unwrap();
        let summary = format!("a-summary-{source}");
        let replacement = format!("m-replacement-{source}");
        let mut span = json!({"source": source, "summary": summary, "historyId": cid,
            "from": 1, "to": to, "fromMessage": message_id(cid, 1),
            "toMessage": message_id(cid, to - 1), "replacement": replacement});
        if let Some(previous) = previous {
            span["previous"] = json!(previous);
        }
        let text = format!(
            "任务与约束\n{source}\n事实与证据\nobserved\n已完成动作\ndone\n未决问题\nnone\n当时的工作位置\nhere"
        );
        let projected = replacement_messages(&original, &span, &text).unwrap();
        let mut frozen = template.clone();
        frozen["messages"] = json!(build_interactive_messages(&original));
        let mut summarized = template.clone();
        summarized.as_object_mut().unwrap().remove("tools");
        summarized["purpose"] = json!("summary");
        summarized["summaryFor"] = json!(source);
        summarized["messages"] = json!([{"role": "system", "content": "Summarize historical source."},
            {"role": "user", "content": "Historical source only."}]);
        let mut replaced = template;
        replaced["replaces"] = json!(source);
        replaced["messages"] = json!(build_interactive_messages(&projected));
        vec![
            change(format!("request:{source}"), frozen),
            change(format!("request:{summary}"), summarized),
            change(format!("request:{replacement}"), replaced),
            change(format!("compaction:{source}"), span),
        ]
    }

    fn assert_source(
        context: &super::ContextHistory,
        snapshot: &HistorySnapshot,
        target: Target<'_>,
    ) {
        assert_eq!(
            context.history_source,
            json!({
                "branchId": snapshot.branch_id, "head": snapshot.head,
                "untilCommit": snapshot.until_commit, "conversationKey": target.record_id(),
                "conversationId": snapshot.records[&target.record_id()]["conversationId"],
            })
        );
        assert_eq!(context.history_source.as_object().unwrap().len(), 5);
    }

    fn bounded_action(action: impl FnOnce() + Send + 'static) -> ReadAction {
        Box::new(move || {
            let (send, receive) = std::sync::mpsc::sync_channel(1);
            let worker = std::thread::spawn(move || {
                action();
                let _ = send.send(());
            });
            receive
                .recv_timeout(WAIT)
                .expect("history authorization must run outside state lock");
            worker.join().unwrap();
        })
    }

    #[tokio::test]
    async fn context_keeps_original_public_history_and_physical_order_with_one_summary() {
        let directory = tempfile::tempdir().unwrap();
        let id = Uuid::new_v4().to_string();
        let script = Arc::new(Script::default());
        let policy = Arc::new(Policy::default());
        let owner = server(directory.path(), Arc::clone(&script), &policy);
        let session = open(&owner, &id).await;
        turn(&session, &script, "first", true).await;
        turn(&session, &script, "second", false).await;
        let raw = session.history().unwrap();
        let uncompressed = session.history_context(Target::Main).unwrap();
        let snapshot = HistorySnapshot::capture(&session.lock(), &MessageQuery::default()).unwrap();
        assert_source(&uncompressed, &snapshot, Target::Main);
        let mut through = super::context_through(&session, Target::Main, 1).unwrap();
        assert_source(&through, &snapshot, Target::Main);
        assert_eq!(through.original, raw[..2]);
        let bytes_before = std::fs::read(session.lock().journal.path()).unwrap();
        through.history_source["conversationId"] = json!("caller mutation");
        through.history_source["branchId"] = Value::Null;
        assert_source(
            &session.history_context(Target::Main).unwrap(),
            &snapshot,
            Target::Main,
        );
        assert_source(&uncompressed, &snapshot, Target::Main);
        assert_ne!(
            snapshot.records[RECORD_KEY]["conversationId"],
            "caller mutation"
        );
        assert_eq!(
            std::fs::read(session.lock().journal.path()).unwrap(),
            bytes_before
        );
        assert!(script.0.lock().unwrap().is_empty());
        assert_eq!(uncompressed.original, raw);
        assert_eq!(uncompressed.messages, raw);
        assert!(uncompressed.compaction.is_none());
        let public = session.messages(Default::default()).unwrap()["messages"].clone();
        commit(&session, &adoption(&session, "z-source", 5, None));
        let bytes = std::fs::read(session.lock().journal.path()).unwrap();
        let context = session.history_context(Target::Main).unwrap();
        assert_eq!(context.original, raw);
        assert_eq!(session.history().unwrap(), raw);
        assert_eq!(
            session.messages(Default::default()).unwrap()["messages"],
            public
        );
        assert_eq!(public, json!(&raw[1..]));
        assert_eq!(context.messages.len(), 4);
        assert_eq!(context.messages[0], raw[0]);
        assert_eq!(&context.messages[2..], &raw[5..]);
        let block = &context.messages[1];
        assert_eq!(block.as_object().unwrap().len(), 2);
        assert_eq!(block["role"], "user");
        assert!(block["content"].as_str().unwrap().contains("z-source"));
        assert!(block["content"].as_str().unwrap().contains("\nfirst"));
        assert_eq!(
            context
                .messages
                .iter()
                .filter(|message| message.get("index").is_none())
                .count(),
            1
        );
        assert_eq!(context.compaction.as_ref().unwrap()["source"], "z-source");
        {
            let state = session.lock();
            assert_eq!(context.records, *state.journal.records());
            assert_eq!(context.order, state.journal.order());
            assert_eq!(context.until_commit, state.journal.seq());
            assert_ne!(
                context.order,
                context.records.keys().cloned().collect::<Vec<_>>()
            );
            let z = context
                .order
                .iter()
                .position(|id| id == "request:z-source")
                .unwrap();
            let a = context
                .order
                .iter()
                .position(|id| id == "request:a-summary-z-source")
                .unwrap();
            assert!(z < a);
            assert_eq!(std::fs::read(state.journal.path()).unwrap(), bytes);
        }
        owner.close().await;
        let owner = server(directory.path(), script, &policy);
        let reopened = open(&owner, &id).await;
        let cold = reopened.history_context(Target::Main).unwrap();
        assert_eq!(cold.records, context.records);
        assert_eq!(cold.order, context.order);
        assert_eq!(cold.original, context.original);
        assert_eq!(cold.messages, context.messages);
        assert_eq!(cold.compaction, context.compaction);
        assert_eq!(cold.until_commit, context.until_commit);
        owner.close().await;
    }

    #[tokio::test]
    async fn context_does_not_follow_a_rolling_adoption_during_current_read_authorization() {
        let directory = tempfile::tempdir().unwrap();
        let script = Arc::new(Script::default());
        let policy = Arc::new(Policy::default());
        let owner = server(directory.path(), Arc::clone(&script), &policy);
        let session = open(&owner, &Uuid::new_v4().to_string()).await;
        turn(&session, &script, "first", false).await;
        turn(&session, &script, "second", false).await;
        commit(&session, &adoption(&session, "z-first", 3, None));
        let before = session.history_context(Target::Main).unwrap();
        let later = adoption(&session, "y-later", 5, Some("z-first"));
        let weak = Arc::downgrade(&session);
        *policy.on_read.lock().unwrap() = Some(bounded_action(move || {
            commit(&weak.upgrade().unwrap(), &later)
        }));
        let captured = session.history_context(Target::Main).unwrap();
        assert_eq!(captured.records, before.records);
        assert_eq!(captured.order, before.order);
        assert_eq!(captured.original, before.original);
        assert_eq!(captured.messages, before.messages);
        assert_eq!(captured.compaction, before.compaction);
        assert_eq!(captured.until_commit, before.until_commit);
        assert_eq!(captured.history_source, before.history_source);
        let latest = session.history_context(Target::Main).unwrap();
        assert_eq!(latest.original, captured.original);
        assert_eq!(latest.messages.len(), 2);
        assert_eq!(latest.compaction.unwrap()["source"], "y-later");
        assert!(latest.until_commit > captured.until_commit);
        owner.close().await;
    }

    #[tokio::test]
    async fn context_does_not_mix_a_sibling_adoption_into_the_captured_branch() {
        let directory = tempfile::tempdir().unwrap();
        let script = Arc::new(Script::default());
        let policy = Arc::new(Policy::default());
        let owner = server(directory.path(), Arc::clone(&script), &policy);
        let session = open(&owner, &Uuid::new_v4().to_string()).await;
        turn(&session, &script, "first", false).await;
        let point = session.safe_points(None, None, Some(200)).unwrap()["items"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()["pointId"]
            .as_str()
            .unwrap()
            .to_owned();
        turn(&session, &script, "second", false).await;
        commit(&session, &adoption(&session, "z-branch-a", 5, None));
        let before = session.history_context(Target::Main).unwrap();
        let position = session.messages(Default::default()).unwrap();
        let weak = Arc::downgrade(&session);
        *policy.on_read.lock().unwrap() = Some(bounded_action(move || {
            let session = weak.upgrade().unwrap();
            session
                .rewind(
                    "switch-during-read",
                    &point,
                    position["branchId"].as_str().unwrap(),
                    position["head"].as_str().unwrap(),
                )
                .unwrap();
            commit(&session, &adoption(&session, "x-branch-b", 3, None));
            // A recovery mirror can carry a new CID; the fixed source must retain the old one.
            session.lock().conversation.as_mut().unwrap()["conversationId"] =
                json!("later-root-mirror");
        }));
        let captured = session.history_context(Target::Main).unwrap();
        assert_eq!(captured.records, before.records);
        assert_eq!(captured.order, before.order);
        assert_eq!(captured.original, before.original);
        assert_eq!(captured.messages, before.messages);
        assert_eq!(captured.compaction, before.compaction);
        assert_eq!(captured.until_commit, before.until_commit);
        assert_eq!(captured.history_source, before.history_source);
        let sibling = session.history_context(Target::Main).unwrap();
        assert_eq!(sibling.original.len(), 3);
        assert_eq!(sibling.compaction.unwrap()["source"], "x-branch-b");
        assert!(!sibling.records.contains_key("compaction:z-branch-a"));
        assert!(!sibling.order.iter().any(|id| id == "request:z-branch-a"));
        owner.close().await;
    }

    #[tokio::test]
    async fn summarized_sources_still_require_the_original_prepared_read_authority() {
        let directory = tempfile::tempdir().unwrap();
        let script = Arc::new(Script::default());
        let policy = Arc::new(Policy::default());
        let owner = server(directory.path(), Arc::clone(&script), &policy);
        let session = open(&owner, &Uuid::new_v4().to_string()).await;
        turn(&session, &script, "first", true).await;
        commit(&session, &adoption(&session, "z-source", 5, None));
        let context = session.history_context(Target::Main).unwrap();
        assert!(
            !context
                .messages
                .iter()
                .any(|message| message["role"] == "tool")
        );
        policy.reads.lock().unwrap().clear();
        let bytes = std::fs::read(session.lock().journal.path()).unwrap();
        for (decision, code, status) in
            [(1, "forbidden", 403), (2, "authorization-unavailable", 503)]
        {
            policy.source_decision.store(decision, Ordering::SeqCst);
            let error = session.history_context(Target::Main).err().unwrap();
            assert_eq!((error.code.as_str(), error.status), (code, status));
            let rechecked = context.authorize(&session, Target::Main).unwrap_err();
            assert_eq!((rechecked.code.as_str(), rechecked.status), (code, status));
            assert_eq!(session.history().unwrap_err().code, code);
            assert_eq!(session.messages(Default::default()).unwrap_err().code, code);
        }
        assert!(policy.reads.lock().unwrap().iter().any(|access| {
            access["tool"]["arguments"] == json!({"resource": "original", "normalized": true})
                && access["sources"] == json!(["documents"])
        }));
        assert_eq!(std::fs::read(session.lock().journal.path()).unwrap(), bytes);
        policy.source_decision.store(0, Ordering::SeqCst);
        let position = session.messages(Default::default()).unwrap();
        let points = session.safe_points(None, None, Some(200)).unwrap();
        let root = points["items"][0]["pointId"].as_str().unwrap();
        session
            .rewind(
                "rewind-to-empty-prefix",
                root,
                position["branchId"].as_str().unwrap(),
                position["head"].as_str().unwrap(),
            )
            .unwrap();
        policy.source_decision.store(1, Ordering::SeqCst);
        assert_eq!(session.history().unwrap().len(), 1);
        assert_eq!(
            context.authorize(&session, Target::Main).unwrap_err().code,
            "forbidden"
        );
        owner.close().await;
    }

    #[tokio::test]
    async fn ask_snapshot_uses_the_selected_path_after_siblings_and_current_change() {
        let directory = tempfile::tempdir().unwrap();
        let script = Arc::new(Script::default());
        let policy = Arc::new(Policy::default());
        let owner = server(directory.path(), Arc::clone(&script), &policy);
        let session = open(&owner, &Uuid::new_v4().to_string()).await;
        turn(&session, &script, "first", false).await;
        commit(
            &session,
            &[change("shared-source".into(), json!({"version": "prefix"}))],
        );
        turn(&session, &script, "second", false).await;
        let points = session.safe_points(None, None, Some(200)).unwrap();
        let point = points["items"].as_array().unwrap().last().unwrap()["pointId"]
            .as_str()
            .unwrap();
        turn(&session, &script, "sibling", false).await;
        commit(
            &session,
            &[change(
                "shared-source".into(),
                json!({"version": "sibling"}),
            )],
        );
        let position = session.messages(Default::default()).unwrap();
        session
            .rewind(
                "select-ask-branch",
                point,
                position["branchId"].as_str().unwrap(),
                position["head"].as_str().unwrap(),
            )
            .unwrap();
        commit(&session, &[change("selected-tail".into(), json!(true))]);
        let view = HistorySnapshot::capture(&session.lock(), &MessageQuery::default()).unwrap();
        let request = json!({"historyUntilCommit": view.until_commit});
        // A physical [1, upper] window would include the excluded sibling revision.
        assert_eq!(
            session
                .lock()
                .journal
                .snapshot(None, Some(view.until_commit))["shared-source"]["version"],
            "sibling"
        );
        session
            .rewind(
                "switch-after-ask-view",
                point,
                view.branch_id.as_deref().unwrap(),
                view.head.as_deref().unwrap(),
            )
            .unwrap();
        commit(
            &session,
            &[change(
                "shared-source".into(),
                json!({"version": "current"}),
            )],
        );
        let restored =
            super::ask_snapshot(&session, &view.records, view.until_commit, &request).unwrap();
        assert_eq!(restored.records, view.records);
        assert_eq!(restored.order, view.order);
        assert_eq!(restored.records["shared-source"]["version"], "prefix");
        assert!(
            !restored
                .messages(Target::Main)
                .unwrap()
                .iter()
                .any(|message| message["content"] == "sibling")
        );
        owner.close().await;
    }

    #[tokio::test]
    async fn target_context_uses_its_own_conversation_and_keeps_the_raw_entry_points() {
        let directory = tempfile::tempdir().unwrap();
        let script = Arc::new(Script::default());
        let policy = Arc::new(Policy::default());
        let owner = server(directory.path(), Arc::clone(&script), &policy);
        let session = open(&owner, &Uuid::new_v4().to_string()).await;
        turn(&session, &script, "first", false).await;
        commit(&session, &adoption(&session, "z-main", 3, None));
        for (key, cid) in [
            ("conversation:investigation:probe", "investigation-id"),
            ("conversation:child:parent:probe", "child-id"),
        ] {
            let original = vec![
                json!({"index": 0, "role": "system", "content": cid}),
                json!({"index": 1, "role": "user", "content": "private original", "turnId": "private-turn"}),
            ];
            let mut changes = vec![change(
                key.to_owned(),
                json!({"conversationId": cid, "messageCount": 2}),
            )];
            changes.extend(
                original
                    .iter()
                    .enumerate()
                    .map(|(index, message)| change(message_id(cid, index), message.clone())),
            );
            commit(&session, &changes);
            let target = if key.starts_with("conversation:child:") {
                Target::Child(key)
            } else {
                Target::Investigation(key)
            };
            let context = session.history_context(target).unwrap();
            let snapshot =
                HistorySnapshot::capture(&session.lock(), &MessageQuery::default()).unwrap();
            assert_source(&context, &snapshot, target);
            assert_eq!(context.history_source["conversationId"], cid);
            assert_eq!(context.original, original);
            assert_eq!(context.messages, original);
            assert!(context.compaction.is_none());
            assert_eq!(session.history_of(target).unwrap(), original);
            if matches!(target, Target::Investigation(_)) {
                assert_eq!(session.investigation_history(key).unwrap(), original);
            }
        }
        assert_eq!(
            session
                .history_context(Target::Investigation("conversation:investigation:missing"))
                .err()
                .unwrap()
                .code,
            "conversation-forbidden"
        );
        owner.close().await;
    }
}

#[cfg(test)]
mod ask_compaction_sources {
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use serde_json::{Value, json};
    use tokio::sync::Notify;
    use uuid::Uuid;

    use super::{HistorySnapshot, MessageQuery};
    use crate::core::context::{build_interactive_messages, compaction};
    use crate::session::{
        DelegationBinding, ResolvedConfiguration, Session, SessionParts, Target, change,
    };
    use crate::storage::Journal;
    use crate::{
        Advance, AgentServer, Authorize, Channel, Decision, Delegation, Error, LoopChannel,
        ModelStream, Protocol, Replay, ServerOptions, ToolDefinition, WorkflowChannel,
        WorkflowConfiguration, WorkflowContext, define_delegation, define_loop_channel,
        define_tool, define_workflow_channel,
    };

    const PARENT: &str = "Parent frozen ask sources.";
    const CHILD: &str = "Child frozen ask sources.";
    const QUESTION: &str = "Ask original evidence";
    const WAIT: std::time::Duration = std::time::Duration::from_secs(5);

    fn commit(session: &Session, changes: &[Value]) {
        let mut state = session.lock();
        state.append(changes).unwrap();
        state.apply(changes);
    }

    #[derive(Default)]
    struct Policy {
        denied: Mutex<BTreeSet<String>>,
        unavailable: Mutex<BTreeSet<String>>,
        reads: Mutex<Vec<Value>>,
    }

    impl Policy {
        fn authorize(self: &Arc<Self>) -> Authorize {
            let policy = Arc::clone(self);
            Arc::new(move |access| {
                if access["action"] != "read" || access["tool"]["name"] != "fetch" {
                    return Decision::Allow;
                }
                policy.reads.lock().unwrap().push(access.clone());
                let resource = access["tool"]["arguments"]["resource"]
                    .as_str()
                    .unwrap()
                    .to_owned();
                if policy.unavailable.lock().unwrap().contains(&resource) {
                    Decision::Unknown
                } else if policy.denied.lock().unwrap().contains(&resource) {
                    Decision::Deny
                } else {
                    Decision::Allow
                }
            })
        }

        fn resources(&self) -> BTreeSet<String> {
            self.reads
                .lock()
                .unwrap()
                .iter()
                .map(|access| {
                    assert_eq!(access["sources"], json!(["notes"]));
                    assert_eq!(access["tool"]["arguments"]["normalized"], true);
                    access["tool"]["arguments"]["resource"]
                        .as_str()
                        .unwrap()
                        .to_owned()
                })
                .collect()
        }
    }

    #[derive(Default)]
    struct Script {
        parent_calls: AtomicUsize,
        child_calls: AtomicUsize,
        requests: Mutex<Vec<Value>>,
        parent_ready: Notify,
        parent_release: Arc<Notify>,
        parent_finish: Arc<Notify>,
        child_ready: Notify,
        ask_release: Arc<Notify>,
        ask_done: Notify,
        child_finish: Arc<Notify>,
        expanded: Notify,
    }

    fn tool(name: &str, arguments: Value) -> Value {
        json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [
            {"id": "call_0", "name": name, "arguments": arguments.to_string()}
        ]})
    }

    #[async_trait]
    impl Protocol for Script {
        async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
            self.requests.lock().unwrap().push(request.clone());
            let messages = request["payload"]["messages"].as_array().unwrap();
            let inquiry = messages.last().unwrap()["content"]
                .as_str()
                .unwrap_or_default();
            let prefix = messages[0]["content"].as_str().unwrap();
            let (gate, result) = if inquiry.starts_with(QUESTION) {
                (
                    None,
                    json!({"type": "result", "text": "frozen answer", "stop": "stop"}),
                )
            } else if prefix.contains(CHILD) {
                match self.child_calls.fetch_add(1, Ordering::SeqCst) {
                    0 => {
                        self.child_ready.notify_one();
                        let parent = prefix
                            .split("parent conversation ID is ")
                            .nth(1)
                            .unwrap()
                            .split('.')
                            .next()
                            .unwrap();
                        let calls: Vec<Value> = (0..2)
                            .map(|number| {
                                json!({
                                    "id": format!("ask_{number}"), "name": "conversation_message",
                                    "arguments": json!({"mode": "ask", "conversationId": parent,
                                        "content": format!("{QUESTION} {number}")}).to_string()
                                })
                            })
                            .collect();
                        (
                            Some(Arc::clone(&self.ask_release)),
                            json!({"type": "result", "text": "", "stop": "tools", "toolCalls": calls}),
                        )
                    }
                    1 => {
                        self.ask_done.notify_one();
                        (
                            Some(Arc::clone(&self.child_finish)),
                            tool("end", json!({"answer": "child done"})),
                        )
                    }
                    _ => panic!("unexpected child sampling"),
                }
            } else {
                assert!(prefix.contains(PARENT));
                match self.parent_calls.fetch_add(1, Ordering::SeqCst) {
                    0 => (None, tool("fetch", json!({"resource": "prefix"}))),
                    1 => (
                        None,
                        tool(
                            "conversation_create",
                            json!({"key": "reader", "target": "reader", "material": "inspect"}),
                        ),
                    ),
                    2 => {
                        self.parent_ready.notify_one();
                        (
                            Some(Arc::clone(&self.parent_release)),
                            tool("fetch", json!({"resource": "future"})),
                        )
                    }
                    3 => {
                        self.expanded.notify_one();
                        (
                            Some(Arc::clone(&self.parent_finish)),
                            tool("end", json!({"answer": "parent done"})),
                        )
                    }
                    _ => panic!("unexpected parent sampling"),
                }
            };
            Ok(Box::pin(futures_util::stream::once(async move {
                if let Some(gate) = gate {
                    gate.notified().await;
                }
                Ok(result)
            })))
        }
    }

    fn configuration(name: &str, instructions: &str) -> WorkflowConfiguration {
        WorkflowConfiguration {
            name: name.into(),
            model: "prov/text".into(),
            instructions: instructions.into(),
            tools: Some(vec!["fetch".into()]),
            end: Some(json!({"type": "object"})),
            ..Default::default()
        }
    }

    fn provider() -> Value {
        json!({"id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 200000, "maxOutputTokens": 512}]})
    }

    fn fetch() -> Arc<ToolDefinition> {
        Arc::new(
            define_tool(ToolDefinition {
                name: "fetch".into(),
                description: "Read original material.".into(),
                parameters: json!({"type": "object"}),
                parse: Some(Arc::new(|args| {
                    let mut prepared = args.clone();
                    prepared["normalized"] = json!(true);
                    Ok(prepared)
                })),
                execute: Arc::new(|context| {
                    Box::pin(async move { Ok(context["arguments"].clone()) })
                }),
                to_model: None,
                sources: vec!["notes".into()],
                replay: Replay::Safe,
            })
            .unwrap(),
        )
    }

    fn channel(looped: bool) -> Channel {
        let advance: Advance = Arc::new(|_: Value, context: WorkflowContext| {
            Box::pin(async move {
                let candidate = context
                    .investigate("k", "probe", Some("original question"))
                    .await?;
                context.finish(candidate)?;
                Ok(())
            })
        });
        let initial = Arc::new(|content: &str| Ok(json!(content)));
        let configurations = vec![configuration("probe", PARENT)];
        if looped {
            define_loop_channel(LoopChannel {
                recall: None,
                configuration: None,
                configuration_declaration: Default::default(),
                knowledge: Default::default(),
                name: "probe".into(),
                version: "1".into(),
                interval_ms: 3_600_000,
                configurations,
                timeout_ms: None,
                max_model_calls: None,
                max_tool_calls: None,
                max_concurrent_tools: None,
                progress: None,
                initial,
                advance,
                read_output: None,
                delegation: None,
            })
            .unwrap()
            .into()
        } else {
            define_workflow_channel(WorkflowChannel {
                recall: None,
                configuration: None,
                configuration_declaration: Default::default(),
                knowledge: Default::default(),
                name: "probe".into(),
                version: "1".into(),
                configurations,
                max_model_calls: None,
                max_tool_calls: None,
                max_concurrent_tools: None,
                progress: None,
                initial,
                advance,
                read_output: None,
                delegation: Some(
                    define_delegation(Delegation {
                        max_generation: 1,
                        max_children: 2,
                        targets: vec![configuration("reader", CHILD)],
                    })
                    .unwrap(),
                ),
                timeout_ms: None,
            })
            .unwrap()
            .into()
        }
    }

    fn server(path: &Path, script: Arc<Script>, policy: &Arc<Policy>) -> AgentServer {
        AgentServer::create(ServerOptions {
            data_dir: path.into(),
            channels: vec![channel(false)],
            providers: vec![provider()],
            mcp_sources: Vec::new(),
            registered_tools: vec![Arc::unwrap_or_clone(fetch())],
            authorize: policy.authorize(),
            resolve_credential: Arc::new(|_, _| Ok("secret".into())),
            protocol: Some(script),
        })
        .unwrap()
    }

    /// 真实初始化写进 `session` 记录的来源快照:有效用户工具取各自声明的
    /// sources,六个系统保留工具登记空集。本 fixture 没有 channel 级用户工具,
    /// 因此只取命名配置与委派目标两侧。
    ///
    /// 手工装配的 loop session 必须带上同一份快照:ask 的材料闭包对没有
    /// `sources` 的 call 记录(如 `conversation_create` 回执)回退到它,缺字段
    /// 按合同读成 `authorization-unavailable`,会把 child 直接收成 failed。
    fn tool_sources_snapshot(
        configurations: &[ResolvedConfiguration],
        targets: &[ResolvedConfiguration],
    ) -> Value {
        let mut sources = serde_json::Map::new();
        for tool in configurations
            .iter()
            .chain(targets)
            .flat_map(|resolved| &resolved.tools)
        {
            sources.insert(tool.name.clone(), json!(tool.sources.clone()));
        }
        for name in crate::definitions::RESERVED_TOOL_NAMES {
            sources.insert(name.to_owned(), json!([]));
        }
        Value::Object(sources)
    }

    // LoopChannel 不公开 delegation。按父代确认的边界,只在真实 SessionParts 注入
    // 已有绑定验证线性 loop 的实际 ask,不声称公开 loop 委派声明已交付。
    fn loop_session(
        path: &Path,
        id: &str,
        script: Arc<Script>,
        policy: &Arc<Policy>,
    ) -> Arc<Session> {
        let mut journal = Journal::open(path).unwrap();
        let fresh = journal.seq() == 0;
        let at = crate::util::now();
        let resolved = |configuration| ResolvedConfiguration {
            configuration,
            provider: provider(),
            model_entry: provider()["models"][0].clone(),
            tools: vec![fetch()],
        };
        let configurations = vec![resolved(configuration("probe", PARENT))];
        let targets = vec![resolved(configuration("reader", CHILD))];
        if fresh {
            journal
                .append(&[change(
                    "session".into(),
                    json!({"sessionId": id, "channel": "probe",
                "kind": "loop", "owner": {"namespace": "test", "id": "alice"}, "createdAt": at,
                "toolSources": tool_sources_snapshot(&configurations, &targets)}),
                )])
                .unwrap();
        }
        let parts = SessionParts {
            session_id: id.into(),
            channel: channel(true),
            provider: Value::Null,
            model_entry: Value::Null,
            available_hash: "h".into(),
            journal,
            protocol: Some(script as Arc<dyn Protocol>),
            authorize: policy.authorize(),
            resolve_credential: Arc::new(|_, _| Ok("secret".into())),
            principal: json!({"namespace": "test", "id": "alice"}),
            registry: Arc::new(crate::core::tool::Registry::new()),
            tools: Vec::new(),
            configurations,
            delegation: Some(DelegationBinding {
                max_generation: 1,
                max_children: 2,
                targets,
            }),
        };
        let session = Arc::new(
            if fresh {
                Session::new(parts, at)
            } else {
                Session::restore(parts)
            }
            .unwrap(),
        );
        Session::attach(&session);
        session
    }

    fn adopt(
        session: &Session,
        target: Target<'_>,
        to: usize,
        label: &str,
        previous: Option<&str>,
    ) -> Value {
        let state = session.lock();
        let snapshot = HistorySnapshot::capture(&state, &MessageQuery::default()).unwrap();
        let original = snapshot.messages(target).unwrap();
        let key = target.record_id();
        let cid = snapshot.records[&key]["conversationId"].as_str().unwrap();
        let (source_key, source) = snapshot
            .order
            .iter()
            .rev()
            .find_map(|id| {
                let request = &snapshot.records[id];
                (id.starts_with("request:")
                    && request["purpose"] == "answer"
                    && request["owner"]["conversationKey"] == key)
                    .then_some((id, request))
            })
            .unwrap();
        let source_ref = source_key.strip_prefix("request:").unwrap();
        let span = json!({"historyId": cid, "from": 1, "to": to,
            "fromMessage": crate::core::conversation::message_id(cid, 1),
            "toMessage": crate::core::conversation::message_id(cid, to - 1)});
        let summary_ref = format!("{label}-summary");
        let replacement_ref = format!("{label}-replacement");
        let mut summary = source.clone();
        summary.as_object_mut().unwrap().remove("tools");
        summary["purpose"] = json!("summary");
        summary["summaryFor"] = json!(source_ref);
        summary["messages"] =
            compaction::summary_input(&original, cid, &span).unwrap()["messages"].clone();
        let text = compaction::HEADINGS
            .iter()
            .map(|heading| format!("{heading}\n{label}"))
            .collect::<Vec<_>>()
            .join("\n");
        let projected = compaction::replacement_messages(&original, &span, &text).unwrap();
        let mut replacement = source.clone();
        replacement["replaces"] = json!(source_ref);
        replacement["messages"] = json!(build_interactive_messages(&projected));
        let adopted = compaction::adopted(
            &compaction::new_compaction(source_ref, &summary_ref, &span, previous, None),
            &replacement_ref,
        )
        .unwrap();
        let changes = vec![
            change(format!("request:{summary_ref}"), summary),
            change(format!("request:{replacement_ref}"), replacement),
            change(compaction::compaction_key(source_ref), adopted.clone()),
        ];
        drop(state);
        commit(session, &changes);
        adopted
    }

    fn originals(session: &Session) -> BTreeMap<String, Value> {
        session
            .lock()
            .journal
            .records()
            .iter()
            .filter(|(id, _)| id.starts_with("message:"))
            .map(|(id, value)| (id.clone(), value.clone()))
            .collect()
    }

    async fn rolling(looped: bool) {
        let directory = tempfile::tempdir().unwrap();
        let id = Uuid::new_v4().to_string();
        let script = Arc::new(Script::default());
        let policy = Arc::new(Policy::default());
        let mut owner = (!looped).then(|| server(directory.path(), Arc::clone(&script), &policy));
        let path = if looped {
            directory.path().join("loop.jsonl")
        } else {
            directory.path().join("probe").join(format!("{id}.jsonl"))
        };
        let session = if let Some(owner) = &owner {
            owner
                .create_session(
                    "probe",
                    &id,
                    json!({"namespace": "test", "id": "alice"}),
                    None,
                )
                .await
                .unwrap()
        } else {
            loop_session(&path, &id, Arc::clone(&script), &policy)
        };
        session.submit("r1", "investigate").unwrap();
        tokio::time::timeout(WAIT, script.parent_ready.notified())
            .await
            .unwrap();
        tokio::time::timeout(WAIT, script.child_ready.notified())
            .await
            .unwrap();
        let (parent_key, reader_key) = {
            let state = session.lock();
            (
                state.investigations.keys().next().unwrap().clone(),
                state.children.keys().next().unwrap().clone(),
            )
        };
        let first = adopt(
            &session,
            Target::Investigation(&parent_key),
            4,
            "first",
            None,
        );
        script.ask_release.notify_one();
        tokio::time::timeout(WAIT, script.ask_done.notified())
            .await
            .unwrap();
        let asks: BTreeMap<String, Value> = session
            .lock()
            .journal
            .records()
            .iter()
            .filter(|(id, value)| id.starts_with("request:") && value["purpose"] == "ask")
            .map(|(id, value)| (id.clone(), value.clone()))
            .collect();
        assert_eq!(
            asks.len(),
            2,
            "two serial asks in the same caller turn/batch"
        );
        for (key, request) in &asks {
            assert!(
                request["messages"][1]["content"]
                    .as_str()
                    .unwrap()
                    .contains("first"),
                "ask must use the adopted summary"
            );
            assert!(
                request["messages"][1]["content"]
                    .as_str()
                    .unwrap()
                    .contains("original question")
            );
            assert!(
                !request["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|message| message["role"] == "tool" && message["name"] == "fetch")
            );
            assert!(request.get("tools").is_none());
            let rows = std::fs::read_to_string(&path).unwrap();
            let seq = rows
                .lines()
                .find_map(|row| {
                    let row: Value = serde_json::from_str(row).unwrap();
                    row["changes"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|change| change["id"] == *key)
                        .then(|| row["seq"].as_u64().unwrap())
                })
                .unwrap();
            assert_eq!(request["historyUntilCommit"].as_u64(), Some(seq - 1));
        }
        let before = session.history_context(Target::Child(&reader_key)).unwrap();
        let selected = HistorySnapshot::capture(&session.lock(), &MessageQuery::default()).unwrap();
        for target in [
            Target::Investigation(&parent_key),
            Target::Child(&reader_key),
        ] {
            let context = super::context(&session, target).unwrap();
            let last = context.original.last().unwrap()["index"].as_u64().unwrap();
            let through = super::context_through(&session, target, last).unwrap();
            let expected = json!({"branchId": selected.branch_id, "head": selected.head,
                "untilCommit": selected.until_commit, "conversationKey": target.record_id(),
                "conversationId": selected.records[&target.record_id()]["conversationId"]});
            assert_eq!(context.history_source, expected);
            assert_eq!(through.history_source, expected);
            assert!(
                through
                    .original
                    .iter()
                    .all(|message| message["index"].as_u64().unwrap() <= last)
            );
            if looped {
                assert!(context.history_source["branchId"].is_null());
                assert!(context.history_source["head"].is_null());
            }
        }
        let frozen = originals(&session);
        script.parent_release.notify_one();
        tokio::time::timeout(WAIT, script.expanded.notified())
            .await
            .unwrap();
        let second = adopt(
            &session,
            Target::Investigation(&parent_key),
            8,
            "second",
            first["source"].as_str(),
        );
        assert!(second["to"].as_u64() > first["to"].as_u64());
        for (key, value) in frozen {
            assert_eq!(originals(&session)[&key], value);
        }
        // Freeze request values at the read-only verification boundary, after the
        // released parent has legitimately adopted its previous protocol result.
        let old_requests: BTreeMap<String, Value> = session
            .lock()
            .journal
            .records()
            .iter()
            .filter(|(id, _)| id.starts_with("request:"))
            .map(|(id, request)| (id.clone(), request.clone()))
            .collect();
        let raw = originals(&session);
        let bytes = std::fs::read(&path).unwrap();
        let calls = script.requests.lock().unwrap().len();
        let view = HistorySnapshot::capture(&session.lock(), &MessageQuery::default()).unwrap();
        for request in asks.values() {
            let mut missing = request.clone();
            missing
                .as_object_mut()
                .unwrap()
                .remove("historyUntilCommit");
            let mut invalid = vec![missing];
            for bound in [
                Value::Null,
                json!(true),
                json!("1"),
                json!(1.0),
                json!(0),
                json!(-1),
                json!(view.until_commit + 1),
            ] {
                let mut changed = request.clone();
                changed["historyUntilCommit"] = bound;
                invalid.push(changed);
            }
            for request in invalid {
                let error =
                    super::ask_snapshot(&session, &view.records, view.until_commit, &request)
                        .err()
                        .unwrap();
                assert_eq!(
                    (error.code.as_str(), error.status),
                    ("corrupt-session", 503)
                );
            }
        }
        policy.denied.lock().unwrap().insert("future".into());
        policy.reads.lock().unwrap().clear();
        before
            .authorize(&session, Target::Child(&reader_key))
            .unwrap();
        assert_eq!(policy.resources(), BTreeSet::from(["prefix".into()]));
        policy.reads.lock().unwrap().clear();
        let current = session.history_context(Target::Child(&reader_key)).unwrap();
        assert_eq!(current.messages, before.messages);
        assert_eq!(policy.resources(), BTreeSet::from(["prefix".into()]));
        for (unknown, code) in [(false, "forbidden"), (true, "authorization-unavailable")] {
            if unknown {
                policy.denied.lock().unwrap().remove("prefix");
                policy.unavailable.lock().unwrap().insert("prefix".into());
            } else {
                policy.denied.lock().unwrap().insert("prefix".into());
            }
            assert_eq!(
                before
                    .authorize(&session, Target::Child(&reader_key))
                    .unwrap_err()
                    .code,
                code
            );
            assert_eq!(
                session
                    .history_context(Target::Child(&reader_key))
                    .err()
                    .unwrap()
                    .code,
                code
            );
        }
        policy.unavailable.lock().unwrap().clear();
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        assert_eq!(script.requests.lock().unwrap().len(), calls);
        assert_eq!(originals(&session), raw);
        for (key, request) in asks.iter().chain(&old_requests) {
            assert_eq!(session.lock().journal.records()[key], *request);
        }
        if let Some(owner) = owner.take() {
            owner.close().await;
        } else {
            session.close().await;
        }
        let cold_script = Arc::new(Script::default());
        let cold_owner =
            (!looped).then(|| server(directory.path(), Arc::clone(&cold_script), &policy));
        let cold = if let Some(owner) = &cold_owner {
            owner
                .create_session(
                    "probe",
                    &id,
                    json!({"namespace": "test", "id": "alice"}),
                    None,
                )
                .await
                .unwrap()
        } else {
            loop_session(&path, &id, Arc::clone(&cold_script), &policy)
        };
        let cold_bytes = std::fs::read(&path).unwrap();
        assert_eq!(
            cold.history_context(Target::Child(&reader_key))
                .unwrap()
                .messages,
            before.messages
        );
        policy.denied.lock().unwrap().insert("prefix".into());
        assert_eq!(
            cold.history_context(Target::Child(&reader_key))
                .err()
                .unwrap()
                .code,
            "forbidden"
        );
        policy.denied.lock().unwrap().remove("prefix");
        policy.unavailable.lock().unwrap().insert("prefix".into());
        assert_eq!(
            cold.history_context(Target::Child(&reader_key))
                .err()
                .unwrap()
                .code,
            "authorization-unavailable"
        );
        assert_eq!(originals(&cold), raw);
        for (key, request) in asks.iter().chain(&old_requests) {
            assert_eq!(cold.lock().journal.records()[key], *request);
        }
        assert_eq!(std::fs::read(&path).unwrap(), cold_bytes);
        assert_eq!(cold_script.requests.lock().unwrap().len(), 0);
        if let Some(owner) = cold_owner {
            owner.close().await;
        } else {
            cold.close().await;
        }
    }

    #[tokio::test]
    async fn workflow_branch_rolling_keeps_the_frozen_ask_sources() {
        rolling(false).await;
    }

    #[tokio::test]
    async fn internal_linear_loop_rolling_keeps_the_frozen_ask_sources() {
        rolling(true).await;
    }
}
