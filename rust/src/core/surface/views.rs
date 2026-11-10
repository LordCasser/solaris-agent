//! 已提交事实的只读投影:submission 终态、session 摘要与消息分页。

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::util::clone;

/// 默认分页大小。
pub(crate) const DEFAULT_LIMIT: u64 = 50;
/// 公开消息只要 user/assistant/tool 三种角色:system 前缀是会话私有事实。
/// tool 条目携带的是有界投影文本,不是原始证据值。
const PUBLIC_ROLES: [&str; 3] = ["user", "assistant", "tool"];
/// 能分叉的 channel kind,与 Python/TS `REWIND_KINDS` 相同。
/// 判据是 kind,不是日志里是否已有分支记录(design-f9 六节)。
const REWIND_KINDS: [&str; 2] = ["interactive", "workflow"];

/// 把一条已收尾事实投影成 `Submission::wait()` 的结果。
///
/// 输入绑定了 turn 时终态归 turn:`completed` 携带业务输出,`cancelled`
/// 表示已保存的停止决定,`failed`/`blocked`/`discarded` 各带稳定 code——
/// blocked 是可恢复检查点,不是失败;`turn` 缺省时以输入自己的投递态为源
/// (被丢弃的排队输入,或输入即处理记录的 kind)。
pub(crate) fn submission_view(record: &Value, turn: Option<&Value>) -> Value {
    let source = turn.unwrap_or(record);
    match source["status"].as_str() {
        Some("completed") => json!({"status": "completed", "output": source["output"]}),
        Some("cancelled") => json!({"status": "cancelled"}),
        status => json!({"status": status, "code": source["code"]}),
    }
}

/// 投影最小的 `Session::view()` 摘要;`status` 缺省时是 open。
///
/// `status` 是调用方自己的状态推导(interactive 是开放 turn → 队列 →
/// turn 终态),投影只流出状态字符串,不携带任何轮的正文。`schedule` 是
/// loop session 的调度投影:只有它给出时才附上,因此其他 kind 的形状
/// 保持不变。`capabilities` 对每种 kind 都在,只声明由 kind 决定的开关:
/// `rewind` 在 interactive/workflow 为 true,generation/loop 为 false。
pub(crate) fn session_view(
    session_id: &str,
    channel: &str,
    kind: &str,
    status: Option<&str>,
    created_at: &str,
    schedule: Option<Value>,
) -> Value {
    let mut view = json!({
        "sessionId": session_id,
        "channel": channel,
        "kind": kind,
        "status": status.unwrap_or("open"),
        "createdAt": created_at,
        "capabilities": {"rewind": REWIND_KINDS.contains(&kind)},
    });
    if let Some(schedule) = schedule {
        view["loop"] = schedule;
    }
    view
}

/// 投影 loop 调度:`session.loop` 只流出调度状态、轮数与时点,不流出任何一轮正文。
///
/// `record` 是已校验的调度记录(见 [records/loop](../../records/loop.rs));未镜像
/// 到调度时没有这一段,所以其他 kind 的 view 形状不变。
pub(crate) fn loop_view(record: Option<&Value>) -> Option<Value> {
    let record = record?;
    // 首次接纳前的停止没有锚点:不把缺失字段补成 null。
    if record.get("rounds").and_then(Value::as_i64) == Some(0) {
        return Some(json!({
            "status": "stopped",
            "active": Value::Null,
            "rounds": 0,
            "stoppedAt": record.get("stoppedAt").cloned().unwrap_or(Value::Null),
        }));
    }
    let mut section = json!({
        "status": crate::records::r#loop::schedule_status(record),
        "active": record["active"].clone(),
        "rounds": record["rounds"].clone(),
        "anchorAt": record["anchorAt"].clone(),
        "intervalMs": record["intervalMs"].clone(),
        "nextAt": record["nextAt"].clone(),
    });
    for field in ["stoppedAt", "blocked"] {
        if let Some(value) = record.get(field) {
            section[field] = value.clone();
        }
    }
    Some(section)
}

/// 按物理下标分页公开的 turn 消息;0 号前缀不返回。
///
/// `messages` 是完整物理历史(含 0 号 system 前缀)。`cursor` 是起始物理下标,
/// `limit` 是本页上限,`nextCursor` 只在还有更多公开消息时给出。
pub(crate) fn message_page(messages: &[Value], cursor: u64, limit: u64) -> Result<Value> {
    if limit < 1 {
        return Err(Error::new("invalid-input", 400));
    }
    let start = cursor.max(1);
    let public: Vec<&Value> = messages
        .iter()
        .filter(|message| {
            let index = message["index"].as_u64().unwrap_or_default();
            index >= start && PUBLIC_ROLES.contains(&message["role"].as_str().unwrap_or_default())
        })
        .collect();
    let page: Vec<Value> = public
        .iter()
        .take(limit as usize)
        .map(|message| clone(message))
        .collect();
    let next_cursor = match page.last() {
        Some(last) if public.len() as u64 > limit => {
            json!(last["index"].as_u64().unwrap_or_default() + 1)
        }
        _ => Value::Null,
    };
    Ok(json!({"messages": Value::Array(page), "nextCursor": next_cursor}))
}

#[cfg(test)]
mod tests {
    use super::{loop_view, message_page, session_view, submission_view};
    use serde_json::json;

    fn history() -> Vec<serde_json::Value> {
        vec![
            json!({"index": 0, "role": "system", "content": "prefix"}),
            json!({"index": 1, "role": "user", "content": "q1", "turnId": "t1"}),
            json!({"index": 2, "role": "assistant", "content": "a1", "turnId": "t1"}),
            json!({"index": 3, "role": "user", "content": "q2", "turnId": "t2"}),
            json!({"index": 4, "role": "assistant", "content": "a2", "turnId": "t2"}),
        ]
    }

    #[test]
    fn terminal_records_project_without_internal_fields() {
        let completed = json!({"status": "completed", "output": {"text": "A"}, "requestId": "r1"});
        assert_eq!(
            submission_view(&completed, None),
            json!({"status": "completed", "output": {"text": "A"}})
        );
        let failed = json!({"status": "failed", "code": "model-auth"});
        assert_eq!(
            submission_view(&failed, None),
            json!({"status": "failed", "code": "model-auth"})
        );
        // 绑定了 turn 的输入以 turn 为终态源:输入只报投递态。
        let delivered = json!({"status": "accepted", "requestId": "r1", "turnId": "t1"});
        let turn = json!({"status": "completed", "output": "answer", "requestId": "r1"});
        assert_eq!(
            submission_view(&delivered, Some(&turn)),
            json!({"status": "completed", "output": "answer"})
        );
        let blocked = json!({"status": "blocked", "code": "authorization-unavailable"});
        assert_eq!(
            submission_view(&delivered, Some(&blocked)),
            json!({"status": "blocked", "code": "authorization-unavailable"})
        );
    }

    #[test]
    fn stop_and_checkpoint_records_project_their_stable_shapes() {
        let cancelled = json!({"status": "cancelled", "cancelledAt": "t0"});
        assert_eq!(
            submission_view(&cancelled, None),
            json!({"status": "cancelled"})
        );
        let blocked = json!({"status": "blocked", "code": "authorization-unavailable"});
        assert_eq!(
            submission_view(&blocked, None),
            json!({"status": "blocked", "code": "authorization-unavailable"})
        );
        let discarded = json!({"status": "discarded", "code": "cancelled"});
        assert_eq!(
            submission_view(&discarded, None),
            json!({"status": "discarded", "code": "cancelled"})
        );
    }

    #[test]
    fn session_view_reports_open_until_a_status_exists() {
        let open = session_view("s1", "gen", "generation", None, "t0", None);
        assert_eq!(open["status"], "open");
        assert_eq!(
            session_view("s1", "gen", "generation", Some("accepted"), "t0", None)["status"],
            "accepted"
        );
        // loop 的调度段只在给出时出现,且不流出轮正文。
        let looped = session_view(
            "s2",
            "tick",
            "loop",
            Some("accepted"),
            "t0",
            Some(json!({"status": "waiting", "nextAt": "t1"})),
        );
        assert_eq!(looped["loop"]["nextAt"], "t1");
        assert!(
            session_view("s2", "tick", "loop", None, "t0", None)
                .get("loop")
                .is_none()
        );
        assert_eq!(open["capabilities"], json!({"rewind": false}));
        assert_eq!(looped["capabilities"], json!({"rewind": false}));
        for kind in ["interactive", "workflow"] {
            assert_eq!(
                session_view("s3", "named", kind, None, "t0", None)["capabilities"],
                json!({"rewind": true}),
                "{kind}"
            );
        }
    }

    /// loop 的调度段只流出调度事实,不流出轮正文。
    #[test]
    fn the_loop_section_projects_schedule_facts_only() {
        let record = json!({"anchorAt": "t0", "intervalMs": 3_600_000, "nextAt": "t1",
                           "active": null, "rounds": 2, "first": "r1"});
        let section = loop_view(Some(&record)).unwrap();
        assert_eq!(
            section,
            json!({"status": "waiting", "active": null, "rounds": 2, "anchorAt": "t0",
                   "intervalMs": 3_600_000, "nextAt": "t1"})
        );
        assert!(section.get("first").is_none(), "固定输入的 id 不进入投影");
        let blocked = loop_view(Some(
            &json!({"anchorAt": "t0", "intervalMs": 1, "nextAt": "t1",
                                            "active": null, "rounds": 1, "first": "r1",
                                            "blocked": "invalid-input"}),
        ))
        .unwrap();
        assert_eq!(
            (blocked["status"].as_str(), blocked["blocked"].as_str()),
            (Some("blocked"), Some("invalid-input"))
        );
        assert!(loop_view(None).is_none(), "没有调度就没有这一段");
        let unadmitted = loop_view(Some(&json!({"stoppedAt": "t0", "rounds": 0}))).unwrap();
        assert_eq!(
            unadmitted,
            json!({"status": "stopped", "active": null, "rounds": 0, "stoppedAt": "t0"})
        );
        assert!(unadmitted.get("anchorAt").is_none());
    }

    #[test]
    fn pages_skip_the_private_prefix_and_continue_by_physical_index() {
        let first = message_page(&history(), 0, 2).unwrap();
        assert_eq!(first["messages"].as_array().unwrap().len(), 2);
        assert_eq!(first["messages"][0]["index"], 1);
        assert_eq!(first["messages"][1]["index"], 2);
        assert_eq!(first["nextCursor"], 3);
        let second = message_page(&history(), 3, 50).unwrap();
        assert_eq!(second["messages"][0]["index"], 3);
        assert_eq!(second["nextCursor"], serde_json::Value::Null);
        let empty = message_page(&history(), 9, 50).unwrap();
        assert!(empty["messages"].as_array().unwrap().is_empty());
        assert_eq!(empty["nextCursor"], serde_json::Value::Null);
    }

    #[test]
    fn a_zero_limit_is_rejected() {
        assert_eq!(
            message_page(&history(), 0, 0).unwrap_err().code,
            "invalid-input"
        );
    }
}
