//! 业务批的 timeline 装饰:只计算同批 node/head 与合格 point,不做 I/O 或状态镜像。

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use super::SessionKind;
use super::state::{
    CALL_PREFIX, CHILD_PREFIX, FINISHED, INBOX_PREFIX, INPUT_PREFIX, MESSAGE_PREFIX, OPEN_TURNS,
    TURN_PREFIX, change,
};
use crate::errors::{Error, Result};
use crate::records::timeline;

/// 为 interactive/workflow 的一次物理业务提交补齐 timeline 记录。
///
/// 首建批创建根;之后严格承接 current.head。point 意图由业务边界传入,
/// 辅助批只有 node。所有结果都只是候选,由调用方一次 append 成功后才可见。
pub(crate) fn decorate(
    kind: SessionKind,
    before: &BTreeMap<String, Value>,
    next_seq: u64,
    changes: &[Value],
    point_kind: Option<&str>,
) -> Result<Vec<Value>> {
    if changes.is_empty() || !matches!(kind, SessionKind::Interactive | SessionKind::Workflow) {
        return Ok(changes.to_vec());
    }
    let index = timeline::checked_timeline(before)?;
    // 身份只由本 session 的物理序号派生,装饰不分配运行态或随机身份。
    let node_id = format!("n{next_seq}");
    let (node, branch) = if next_seq == 1 {
        let node = timeline::new_node(&node_id, None, next_seq)?;
        let branch = timeline::new_branch("b1", &node_id, &node_id, next_seq)?;
        (node, branch)
    } else {
        let current = index.current.as_ref().ok_or_else(corrupt)?;
        let parent = &index.nodes[&current.head];
        let node = timeline::new_node(&node_id, Some(parent), next_seq)?;
        let branch = timeline::with_head(&index.branches[&current.branch_id], &node_id)?;
        (node, branch)
    };
    let mut decorated = changes.to_vec();
    decorated.extend([
        change(
            format!("{}{}", timeline::NODE_PREFIX, node.node_id),
            timeline::node_record(&node),
        ),
        change(
            format!("{}{}", timeline::BRANCH_PREFIX, branch.branch_id),
            timeline::branch_record(&branch),
        ),
        change(
            timeline::CURRENT_KEY.to_owned(),
            timeline::current_record(&timeline::new_current(&branch.branch_id, &node.node_id)),
        ),
    ]);
    let point_kind = if next_seq == 1 && kind == SessionKind::Interactive {
        Some(timeline::point_kind("interactive", true)?)
    } else {
        point_kind
    };
    if let Some(point_kind) = point_kind {
        let mut candidate = before.clone();
        for entry in changes {
            candidate.insert(
                entry["id"].as_str().unwrap_or_default().to_owned(),
                entry["value"].clone(),
            );
        }
        if settled_boundary(kind, &candidate) {
            let point = timeline::new_point(&format!("p{next_seq}"), &node.node_id, point_kind)?;
            decorated.push(change(
                format!("{}{}", timeline::POINT_PREFIX, point.point_id),
                timeline::point_record(&point),
            ));
        }
    }
    Ok(decorated)
}

/// point 采用本批之后的完整事实;workflow 的 accepted 父输入可在 save 时仍开放。
/// 调查/child turn、未配对调用、pending attempt、排队或 pending 打断输入与待消费材料必须已经收尾。
fn settled_boundary(kind: SessionKind, records: &BTreeMap<String, Value>) -> bool {
    let mut calls = BTreeSet::new();
    let mut receipts = BTreeSet::new();
    for (id, record) in records {
        let status = record["status"].as_str().unwrap_or_default();
        if id.starts_with(TURN_PREFIX) && OPEN_TURNS.contains(&status) {
            return false;
        }
        if id.starts_with(INPUT_PREFIX) {
            if status == "queued" || status == "pending" {
                return false;
            }
            if record["turnId"].is_null()
                && !FINISHED.contains(&status)
                && !(kind == SessionKind::Workflow && status == "accepted")
            {
                return false;
            }
        }
        if (id.starts_with(CALL_PREFIX) && status == "running")
            || (id.starts_with("attempt:") && status == "pending")
            || (id.starts_with(CHILD_PREFIX) && status == "working")
            || (id.starts_with(INBOX_PREFIX) && record["delivery"] == "pending")
        {
            return false;
        }
        if id.starts_with(MESSAGE_PREFIX) {
            for call in record["toolCalls"].as_array().into_iter().flatten() {
                if let Some(reference) = call["callRef"].as_str() {
                    calls.insert(reference);
                }
            }
            if record["role"] == "tool" {
                if let Some(reference) = record["callRef"].as_str() {
                    receipts.insert(reference);
                }
            }
        }
    }
    calls.is_subset(&receipts)
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}
