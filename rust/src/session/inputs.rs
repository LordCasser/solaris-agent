//! Original input versions and current delivery qualification; no execution or writes.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

use super::fact_read::MaterialRead;
use super::facts::{self, ToolFactsQuery, corrupt, text};
use super::handle::validate_input;
use super::history::HistorySnapshot;
use super::{Session, SessionKind, SessionState};
use crate::core::surface::{FactScope, FactsRuntime, InputRuntime, input_view, tool_facts};
use crate::errors::{Error, Result};
use crate::records::{checkpoint, timeline};

type Records = BTreeMap<String, Value>;

/// Selected immutable input interval, independently of the physical read seq.
/// Future readers can reuse this capture without adopting another state owner.
pub(super) struct CapturedInput {
    pub(super) view: HistorySnapshot,
    pub(super) workflow: Option<Value>,
    pub(super) history_head: Option<String>,
}

pub(super) struct ProducerGroup {
    pub(super) view: HistorySnapshot,
    pub(super) items: Vec<Value>,
}
pub(super) struct PreparedInput {
    pub(super) value: Option<Value>,
    pub(super) producers: Vec<ProducerGroup>,
    /// interactive 主 turn 消息交付的固定原捕获：主 conversation 公开 id 与
    /// 原路径历史（records 只含该路径已提交版本）。find/list 不消费；观察流
    /// 据其选择该批 changed 消息并逐条构造"不晚于该消息"的前缀闭包。
    pub(super) messages: Option<InputMessages>,
}

pub(super) struct InputMessages {
    pub(super) view: HistorySnapshot,
    pub(super) conversation: String,
}

impl Session {
    /// Find one committed input by its original identity, or return `None`.
    ///
    /// Captures physical commit/runtime, birth branch, original terminal history
    /// head, checkpoint and material producers before any host read callback.
    /// Current basic read and material reads run outside the lock and are checked
    /// again before delivery. Cold reads never resume or invoke business code.
    ///
    /// Invalid IDs return `invalid-request-id` (400); closed handles return
    /// `session-closed` (503). Current Deny/Unknown return `forbidden` (403) /
    /// `authorization-unavailable` (503), before known/unknown location errors.
    /// Missing original content versions or inconsistent history are
    /// `corrupt-session` (503), never replaced by current deployment defaults.
    pub fn find_input(&self, request_id: &str) -> Result<Option<Value>> {
        let (owner, physical, prepared) = {
            let state = self.lock();
            if self.closing() || state.journal.closed() {
                return Err(Error::new("session-closed", 503));
            }
            let seq = state.journal.seq();
            let physical = state.journal.records().clone();
            let owner = physical.get("session").ok_or_else(corrupt)?["owner"].clone();
            let runtime = driving_runtime(&state);
            // Cache even validation/projection errors until basic read succeeds.
            let prepared = validate_input(request_id, "nonempty")
                .and_then(|_| prepare(self, &state, &physical, seq, request_id, &runtime, &owner));
            (owner, physical, prepared)
        };
        self.authorize_metadata_read(&owner)?;
        let prepared = prepared?;
        qualify_delivery(self, &owner, &physical, std::slice::from_ref(&prepared))?;
        Ok(prepared.value)
    }
}

pub(super) fn driving_runtime(state: &SessionState) -> InputRuntime {
    InputRuntime {
        driving_inputs: state
            .submissions
            .iter()
            .filter(|(_, submission)| submission.is_driving())
            .map(|(id, _)| id.clone())
            .collect(),
    }
}

/// One reader caches values for the whole delivery, never grants. The caller
/// already performed the first basic read before exposing preparation errors.
pub(super) fn qualify_delivery(
    session: &Session,
    owner: &Value,
    full: &Records,
    prepared: &[PreparedInput],
) -> Result<()> {
    qualify_delivery_metered(session, owner, full, prepared).map(|_| ())
}

/// Qualify one fixed input delivery and report unique raw plus decoded artifact
/// bytes retained by its material reader. Grants are never cached.
pub(super) fn qualify_delivery_metered(
    session: &Session,
    owner: &Value,
    full: &Records,
    prepared: &[PreparedInput],
) -> Result<usize> {
    let closures: Vec<_> = prepared
        .iter()
        .flat_map(|input| {
            input
                .producers
                .iter()
                .map(|group| (&group.view, &group.items[..]))
        })
        .collect();
    qualify_material(session, owner, full, &closures)
}

/// 一组原 producer 闭包 `(view, items)` 的当前计量资格：闭包→基础 read→闭包→
/// 生命周期，交付前后各一次；返回唯一 raw+decoded artifact 字节，grants 永不
/// 缓存。消息交付把该组 prepared 闭包与消息前缀闭包合并传入。
pub(super) fn qualify_material(
    session: &Session,
    owner: &Value,
    full: &Records,
    closures: &[(&HistorySnapshot, &[Value])],
) -> Result<usize> {
    let mut material = MaterialRead::new(session, owner, full);
    let authorize = |material: &mut MaterialRead<'_>| -> Result<()> {
        for (view, items) in closures {
            material.authorize(view, items)?;
        }
        Ok(())
    };
    authorize(&mut material)?;
    session.authorize_metadata_read(owner)?;
    authorize(&mut material)?;
    session.check_metadata_reader(owner)?;
    Ok(material.retained_bytes())
}

pub(super) fn prepare(
    session: &Session,
    state: &SessionState,
    full: &Records,
    seq: u64,
    request_id: &str,
    runtime: &InputRuntime,
    owner: &Value,
) -> Result<PreparedInput> {
    let Some(_) = input(full, request_id)? else {
        return Ok(PreparedInput {
            value: None,
            producers: Vec::new(),
            messages: None,
        });
    };
    let captured = capture(state, full, seq, request_id)?;
    let version = text(full.get("session").ok_or_else(corrupt)?, "contentVersion")?;
    let value = input_view(
        &captured.view.records,
        &captured.view.order,
        seq,
        request_id,
        version,
        runtime,
        captured.workflow.as_ref(),
        captured.history_head.as_deref(),
    )?;
    let producers = if value.as_ref().is_some_and(has_material) {
        producers(session, state, full, &captured, request_id, owner)?
    } else {
        Vec::new()
    };
    let messages = main_messages(state.kind, value.as_ref(), &captured);
    Ok(PreparedInput {
        value,
        producers,
        messages,
    })
}

/// interactive 已绑定主 turn 的消息交付上下文；否则 None（非 interactive、
/// 未绑定 turn 的 queued 输入，或主 conversation 缺失/损坏时不交付消息）。
fn main_messages(
    kind: SessionKind,
    value: Option<&Value>,
    captured: &CapturedInput,
) -> Option<InputMessages> {
    if kind != SessionKind::Interactive {
        return None;
    }
    let view = value?;
    if view.get("turnId").and_then(Value::as_str).is_none() {
        return None;
    }
    let conversation = captured
        .view
        .records
        .get("conversation:main")
        .and_then(|main| text(main, "conversationId").ok())
        .map(str::to_owned)?;
    Some(InputMessages {
        view: clone_view(&captured.view),
        conversation,
    })
}

fn has_material(value: &Value) -> bool {
    value.get("output").is_some()
        || value["progress"].get("details").is_some()
        || material_details(&value["error"])
}

/// 已保存的失败诊断是否要问材料读取权,而不是只带那个受控上游 token。
///
/// 上游 token 是 `{"upstream":{"type":…}}`:受控 ASCII 形状,结构上不可能携带
/// 会话材料,所以读取它不触发 `read` 问题。判据就是写入前那道门的同一问题——
/// 只有恰好被 `public_diagnostics` 接受的形状才算「不是材料」;其它任何形状
/// (含按键存在的 false/null 值、`upstream` 里多出的 `message`/`truncated`、
/// 非 SSE 的 `{status, code?}`)都保持原来的材料规则。
pub(crate) fn material_details(error: &Value) -> bool {
    match error.get("details") {
        None => false,
        Some(details) => crate::core::model::public_diagnostics(Some(details)).is_none(),
    }
}

/// Caller holds the original state lock. Only Journal in-memory versions and
/// ancestry determine birth/terminal/checkpoint boundaries; no callbacks or IO.
pub(super) fn capture(
    state: &SessionState,
    full: &Records,
    seq: u64,
    request_id: &str,
) -> Result<CapturedInput> {
    let versions = state
        .journal
        .versions(&format!("input:{request_id}"), Some(seq));
    let (birth_seq, birth) = versions.first().ok_or_else(corrupt)?;
    let latest = input(full, request_id)?.ok_or_else(corrupt)?;
    if text(birth, "requestId")? != request_id || birth.get("branchId") != latest.get("branchId") {
        return Err(corrupt());
    }
    let branch = match birth.get("branchId") {
        Some(Value::String(branch)) if !branch.is_empty() => Some(branch.as_str()),
        None if matches!(state.kind, SessionKind::Generation | SessionKind::Loop) => None,
        _ => return Err(corrupt()),
    };
    let index = timeline::checked_timeline(full)?;
    let range = timeline::visible(&index, branch, None)?.ok_or_else(corrupt)?;
    if range
        .seqs
        .as_ref()
        .is_some_and(|seqs| !seqs.contains(birth_seq))
    {
        return Err(corrupt());
    }
    let original = facts::capture_path(state, branch, None, seq)?;
    let item = input(&original.records, request_id)?.ok_or_else(corrupt)?;
    let turn = match item.get("turnId") {
        None | Some(Value::Null) => None,
        Some(Value::String(turn)) if !turn.is_empty() => Some(
            original
                .records
                .get(&format!("turn:{turn}"))
                .ok_or_else(corrupt)?,
        ),
        _ => return Err(corrupt()),
    };
    let boundary = if let Some(turn) = turn.filter(|turn| terminal(turn)) {
        first_terminal(
            &state
                .journal
                .versions(&format!("turn:{}", text(turn, "turnId")?), Some(seq)),
            range.seqs.as_ref(),
        )?
    } else if turn.is_none() && terminal(item) {
        first_terminal(&versions, range.seqs.as_ref())?
    } else if turn.is_none() && item["status"] == "queued" {
        *birth_seq
    } else {
        seq
    };
    let view = facts::capture_path(state, branch, None, boundary)?;
    let history_head = if state.kind == SessionKind::Interactive {
        if boundary != seq {
            let nodes: Vec<_> = index
                .nodes
                .values()
                .filter(|node| {
                    node.seq == boundary
                        && range
                            .seqs
                            .as_ref()
                            .is_some_and(|seqs| seqs.contains(&boundary))
                })
                .collect();
            if nodes.len() != 1 || view.head.as_deref() != Some(nodes[0].node_id.as_str()) {
                return Err(corrupt());
            }
        }
        Some(view.head.clone().ok_or_else(corrupt)?)
    } else {
        None
    };
    let workflow = if state.kind.is_flow() {
        let next_birth = if state.kind == SessionKind::Loop {
            full.keys()
                .filter(|key| key.starts_with("input:") && *key != &format!("input:{request_id}"))
                .filter_map(|key| {
                    state
                        .journal
                        .versions(key, Some(seq))
                        .first()
                        .map(|(seq, _)| *seq)
                })
                .filter(|next| next > birth_seq)
                .min()
        } else {
            None
        };
        let choices: Vec<_> = state
            .journal
            .versions(checkpoint::WORKFLOW_KEY, Some(boundary))
            .into_iter()
            .filter(|(seq, _)| {
                seq >= birth_seq
                    && next_birth.is_none_or(|next| *seq < next)
                    && range.seqs.as_ref().is_none_or(|seqs| seqs.contains(seq))
            })
            .collect();
        let first = checkpoint::checked(&choices.first().ok_or_else(corrupt)?.1)?;
        let last = checkpoint::checked(&choices.last().ok_or_else(corrupt)?.1)?;
        if state.kind == SessionKind::Loop
            && (first["round"] != last["round"] || first["round"].as_u64().is_none())
        {
            return Err(corrupt());
        }
        Some(last)
    } else {
        None
    };
    Ok(CapturedInput {
        view,
        workflow,
        history_head,
    })
}

fn producers(
    session: &Session,
    state: &SessionState,
    full: &Records,
    captured: &CapturedInput,
    request_id: &str,
    owner: &Value,
) -> Result<Vec<ProducerGroup>> {
    if state.kind == SessionKind::Interactive {
        let cid = text(
            captured
                .view
                .records
                .get("conversation:main")
                .ok_or_else(corrupt)?,
            "conversationId",
        )?;
        let material = MaterialRead::new(session, owner, full);
        let messages = material.messages(&captured.view, cid)?;
        let calls = material.message_producers(&captured.view, &messages, cid)?;
        let items = calls
            .iter()
            .map(|call| json!({"callRef":call["callRef"],"conversationId":cid}))
            .collect();
        return Ok(vec![ProducerGroup {
            view: clone_view(&captured.view),
            items,
        }]);
    }
    if !state.kind.is_flow() {
        return Ok(Vec::new());
    }
    let mut groups = Vec::new();
    let mut seen = BTreeSet::new();
    for (root, _) in captured.view.records.iter().filter(|(key, value)| {
        key.starts_with(checkpoint::INVESTIGATION_PREFIX)
            && value.get("parent").is_none_or(Value::is_null)
    }) {
        let mut origin = match facts::original_view(
            state,
            ToolFactsQuery {
                request_id,
                investigation_ref: Some(root),
                ..Default::default()
            },
        ) {
            Ok(origin) => origin,
            Err(error) if error.code == "investigation-forbidden" => continue,
            Err(error) => return Err(error),
        };
        let upper = origin.snapshot.until_commit.min(captured.view.until_commit);
        origin.snapshot =
            facts::capture_path(state, origin.snapshot.branch_id.as_deref(), None, upper)?;
        let scope = FactScope {
            request_id: &origin.request_id,
            conversation_id: None,
            investigation_ref: Some(root),
        };
        let mut cursor = 0;
        let mut items = Vec::new();
        loop {
            let page = match tool_facts(
                &origin.snapshot.records,
                &origin.snapshot.order,
                upper,
                &scope,
                &FactsRuntime::default(),
                cursor,
                100,
                true,
            ) {
                Ok(page) => page,
                Err(error) if error.code == "investigation-forbidden" => break,
                Err(error) => return Err(error),
            };
            for item in page["items"].as_array().ok_or_else(corrupt)? {
                if seen.insert(text(item, "callRef")?.to_owned()) {
                    items.push(item.clone());
                }
            }
            let Some(next) = page["nextCursor"].as_u64() else {
                break;
            };
            cursor = usize::try_from(next).map_err(|_| corrupt())?;
        }
        if !items.is_empty() {
            groups.push(ProducerGroup {
                view: origin.snapshot,
                items,
            });
        }
    }
    Ok(groups)
}

fn clone_view(view: &HistorySnapshot) -> HistorySnapshot {
    HistorySnapshot {
        records: view.records.clone(),
        order: view.order.clone(),
        branch_id: view.branch_id.clone(),
        head: view.head.clone(),
        until_commit: view.until_commit,
    }
}
fn input<'a>(records: &'a Records, request_id: &str) -> Result<Option<&'a Value>> {
    match records.get(&format!("input:{request_id}")) {
        Some(item) if text(item, "requestId")? == request_id => Ok(Some(item)),
        Some(_) => Err(corrupt()),
        None if records
            .iter()
            .any(|(key, value)| key.starts_with("input:") && value["requestId"] == request_id) =>
        {
            Err(corrupt())
        }
        None => Ok(None),
    }
}
fn first_terminal(versions: &[(u64, Value)], seqs: Option<&BTreeSet<u64>>) -> Result<u64> {
    for (seq, value) in versions {
        if seqs.is_none_or(|seqs| seqs.contains(seq)) {
            if !value.is_object() {
                return Err(corrupt());
            }
            if terminal(value) {
                return Ok(*seq);
            }
        }
    }
    Err(corrupt())
}
fn terminal(value: &Value) -> bool {
    matches!(
        value["status"].as_str(),
        Some("completed" | "failed" | "cancelled" | "discarded")
    )
}

#[cfg(test)]
mod tests {
    use super::has_material;
    use serde_json::json;

    /// 只有 token-only 的上游诊断不算材料;其它任何 details 形状仍要问材料权。
    #[test]
    fn only_the_upstream_token_stays_out_of_the_material_question() {
        let upstream = json!({"upstream": {"type": "api_error"}});
        for view in [
            json!({"status": "failed", "error": {"code": "model-error", "message": "model-error",
                                                 "details": upstream}}),
            json!({"status": "blocked", "error": {"code": "model-error", "message": "model-error",
                                                  "details": upstream}}),
            // 没有 details 的失败从来没有材料问题。
            json!({"status": "failed", "error": {"code": "deadline", "message": "deadline"}}),
        ] {
            assert!(!has_material(&view), "{view}");
        }
        for details in [
            // 上游散文不落盘,但一条含它的记录仍按受限材料处理。
            json!({"upstream": {"type": "api_error", "message": "secret"}}),
            json!({"upstream": {"type": "api_error", "truncated": true}}),
            json!({"upstream": {"type": "api_error"}, "constraint": "material-read"}),
            // 私有协议诊断与任何其它键(含 false/null 这类假值)。
            json!({"status": 200}),
            json!({"status": 200, "code": "x"}),
            json!(false),
            json!(null),
            json!({}),
        ] {
            let view = json!({"status": "failed",
                              "error": {"code": "model-error", "message": "model-error",
                                        "details": details}});
            assert!(has_material(&view), "{view}");
        }
    }

    /// 输出与进度详情是保存过的业务值,始终问材料权。
    #[test]
    fn output_and_progress_still_ask() {
        assert!(has_material(&json!({"status": "completed", "output": "a"})));
        assert!(has_material(
            &json!({"status": "running", "progress": {"phase": "conversation",
                                                      "details": {"k": 1}}})
        ));
        assert!(!has_material(&json!({"status": "running", "progress": {"phase": "accepted"}})));
    }
}
