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

/// 公开面唯一的重试分类表。
///
/// 只有对**本次模型请求**的判定才有 `retryable`:三类为 true——`transport` 与
/// `rate-limit` 从未拿到可用答复,`incomplete-stream` 的流在产出结果前中断——
/// 再发同一请求仍可能有不同结果。其余模型码是本次请求或其结果上的确定判定,
/// 重发只会复现同一终态,因此为 false。其它能收尾输入的原因(宿主期限、模型/
/// 工具额度、恢复结果未知、工具参数或执行失败、授权、存储、会话损坏)都不是对
/// 模型请求的判定,不写该字段。
///
/// `retryable` 不落盘:事实按 code 保存,判定在读取时由本函数派生,词表调整因此
/// 不会让历史记录与当前分类产生两套结论。
const RETRYABLE_MODEL_CODES: [&str; 3] = ["transport", "rate-limit", "incomplete-stream"];
/// 不重试的模型码:一次发送的协议分类(`llm/README` 的 `TOKEN_CLASSES` 与
/// `model_error(...)` 字面码),加上本 SDK 在同一请求上作出的两个大小判定
/// (派发前的 `context-budget`、派发后的 `model-output-too-large`)。
const UNRETRYABLE_MODEL_CODES: [&str; 11] = [
    "context-overflow",
    "context-budget",
    "model-auth",
    "invalid-request",
    "invalid-stream",
    "invalid-usage",
    "unsupported-finish-reason",
    "protocol-closed",
    "model-error",
    "model-output-too-large",
    "model-stream-too-large",
];

/// 一次失败的公开重试分类;不是模型请求上的判定时返回 `None`(不写键)。
///
/// 它只回答「宿主再发同一请求是否有意义」,不表示终态可原地恢复、远端副作用
/// 可重做,也不表示 SDK 已自动重试。
pub(crate) fn model_retryable(code: &str) -> Option<bool> {
    if RETRYABLE_MODEL_CODES.contains(&code) {
        return Some(true);
    }
    UNRETRYABLE_MODEL_CODES.contains(&code).then_some(false)
}

/// 把一条已收尾事实投影成 `Submission::wait()` 的结果。
///
/// 输入绑定了 turn 时终态归 turn:`completed` 携带业务输出,`cancelled`
/// 表示已保存的停止决定,`failed`/`blocked`/`discarded` 各带稳定 code——
/// blocked 是可恢复检查点,不是失败;`turn` 缺省时以输入自己的投递态为源
/// (被丢弃的排队输入,或输入即处理记录的 kind)。
///
/// `failed` 另带记录里保存的可选诊断 `details`(原样复制,没有就不写)与按 code
/// 派生的 `retryable`(见 [`model_retryable`]),二者与 `code` 并列而不嵌套 `error`。
/// 只有 `failed` 带它们:`blocked` 是检查点、`discarded` 是输入从未执行的级联、
/// `cancelled` 是决定,都不带诊断或重试分类。
pub(crate) fn submission_view(record: &Value, turn: Option<&Value>) -> Value {
    let source = turn.unwrap_or(record);
    match source["status"].as_str() {
        Some("completed") => json!({"status": "completed", "output": source["output"]}),
        Some("cancelled") => json!({"status": "cancelled"}),
        Some("failed") => {
            let mut view = json!({"status": "failed", "code": source["code"]});
            if let Some(details) = source.get("details") {
                view["details"] = details.clone();
            }
            if let Some(code) = source["code"].as_str()
                && let Some(retryable) = model_retryable(code)
            {
                view["retryable"] = json!(retryable);
            }
            view
        }
        status => json!({"status": status, "code": source["code"]}),
    }
}

/// 投影最小的 `Session::view()` 摘要;`status` 缺省时是 open。
///
/// `status` 是调用方自己的状态推导(interactive 是开放 turn → 队列 →
/// turn 终态),投影只流出状态字符串,不携带任何轮的正文。`schedule` 是
/// loop session 的调度投影:只有它给出时才附上,因此其他 kind 的形状
/// 保持不变。`capabilities` 对每种 kind 都在,只声明由 kind 决定的开关:
/// `rewind` 在 interactive/workflow 为 true,generation/loop 为 false;
/// `manualCompact` 与 `interruptInTurn` 在 interactive 为 true,其余为 false。
/// 能力位只说明通道支持该操作,采样资格仍由接纳决定。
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
        "capabilities": {
            "rewind": REWIND_KINDS.contains(&kind),
            "manualCompact": kind == "interactive",
            "interruptInTurn": kind == "interactive",
        },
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

/// 同轮打断说明的固定公开正文。日志里存的必须是同一句。
const INTERRUPT_NOTE: &str = "本轮回答采样已被打断。";

/// 按物理下标分页公开的 turn 消息;0 号前缀不返回。
///
/// `messages` 是完整物理历史(含 0 号 system 前缀)。`cursor` 是起始物理下标,
/// `limit` 是本页上限,`nextCursor` 只在还有更多公开消息时给出。
/// 打断说明占自己的物理 index,投影一次为 system/interrupt 与固定文案;
/// 其它 system 仍然不公开。槽位形状不对是 `corrupt-session`。
pub(crate) fn message_page(messages: &[Value], cursor: u64, limit: u64) -> Result<Value> {
    if limit < 1 {
        return Err(Error::new("invalid-input", 400));
    }
    let start = cursor.max(1);
    let mut public = Vec::new();
    for message in messages {
        let index = message["index"].as_u64().unwrap_or_default();
        if index < start {
            continue;
        }
        if let Some(projected) = project_public(message)? {
            public.push(projected);
        }
    }
    let next_cursor = if (public.len() as u64) > limit {
        json!(
            public[limit as usize - 1]["index"]
                .as_u64()
                .unwrap_or_default()
                + 1
        )
    } else {
        Value::Null
    };
    public.truncate(limit as usize);
    Ok(json!({"messages": Value::Array(public), "nextCursor": next_cursor}))
}

/// 一条可公开的消息。普通角色原样复制;打断槽只流出六个固定字段。
fn project_public(message: &Value) -> Result<Option<Value>> {
    if message.get("kind").and_then(Value::as_str) == Some("interrupt") {
        return Ok(Some(interrupt_message(message)?));
    }
    if PUBLIC_ROLES.contains(&message["role"].as_str().unwrap_or_default()) {
        return Ok(Some(clone(message)));
    }
    Ok(None)
}

/// 物理打断槽的公开形状。角色、正文、requestId 或 turnId 任一不符都是损坏。
fn interrupt_message(message: &Value) -> Result<Value> {
    let request_id = message
        .get("requestId")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty());
    let turn_id = message
        .get("turnId")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty());
    if message["role"] != "system"
        || message["content"] != INTERRUPT_NOTE
        || request_id.is_none()
        || turn_id.is_none()
        || !message["index"].is_u64()
    {
        return Err(Error::new("corrupt-session", 503));
    }
    Ok(json!({
        "index": message["index"],
        "role": "system",
        "kind": "interrupt",
        "content": INTERRUPT_NOTE,
        "requestId": request_id,
        "turnId": turn_id,
    }))
}

#[cfg(test)]
mod tests {
    use super::{loop_view, message_page, model_retryable, session_view, submission_view};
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
            json!({"status": "failed", "code": "model-auth", "retryable": false})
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

    /// 失败终态带记录里保存的诊断与派生的重试分类;其余终态都不带。
    #[test]
    fn a_failed_terminal_carries_its_diagnostic_and_retry_class() {
        let failed = json!({"status": "failed", "code": "model-error",
                            "details": {"upstream": {"type": "api_error"}}});
        assert_eq!(
            submission_view(&failed, None),
            json!({"status": "failed", "code": "model-error",
                   "details": {"upstream": {"type": "api_error"}},
                   "retryable": false})
        );
        // 没有诊断的失败仍然有分类;不是模型判定的失败两者都没有。
        let plain = json!({"status": "failed", "code": "transport"});
        assert_eq!(
            submission_view(&plain, None),
            json!({"status": "failed", "code": "transport", "retryable": true})
        );
        let deadline = json!({"status": "failed", "code": "deadline"});
        assert_eq!(
            submission_view(&deadline, None),
            json!({"status": "failed", "code": "deadline"})
        );
        for status in ["cancelled", "blocked", "discarded"] {
            let view = submission_view(
                &json!({"status": status, "code": "model-error",
                        "details": {"upstream": {"type": "api_error"}}}),
                None,
            );
            assert_eq!(
                (view.get("details"), view.get("retryable")),
                (None, None),
                "{status}"
            );
        }
    }

    /// 重试表覆盖协议层会产出的每个模型码:llm 源码里每个字面
    /// `model_error("…", <bool>)` / `Error::model("…", <bool>)` 都必须在本表得到
    /// 同一个布尔值,不得返回 `None`——否则协议可重试而公开面静默不写该键。
    #[test]
    fn the_retry_table_answers_for_every_protocol_code() {
        let source = include_str!("../../llm/chat_completions.rs");
        let mut found: Vec<(String, bool)> = Vec::new();
        for marker in ["model_error(\"", "Error::model(\""] {
            let mut rest = source;
            while let Some(index) = rest.find(marker) {
                rest = &rest[index + marker.len()..];
                let end = rest.find('"').expect("closed code literal");
                let code = rest[..end].to_owned();
                let after = &rest[end + 1..];
                let retry = after
                    .strip_prefix(", true")
                    .is_some_and(|tail| tail.starts_with(')'));
                let unretry = after
                    .strip_prefix(", false")
                    .is_some_and(|tail| tail.starts_with(')'));
                assert!(retry || unretry, "unreadable literal for {code}");
                found.push((code, retry));
                rest = after;
            }
        }
        for code in [
            "transport",
            "rate-limit",
            "incomplete-stream",
            "model-error",
            "invalid-stream",
            "model-output-too-large",
        ] {
            assert!(found.iter().any(|(seen, _)| seen == code), "{code}");
        }
        for (code, expected) in &found {
            assert_eq!(model_retryable(code), Some(*expected), "{code}");
        }
        // 表里其余码不由协议层产出,逐条写明来源,避免「表比协议宽」被当成覆盖。
        for code in ["context-budget", "protocol-closed"] {
            assert!(
                !found.iter().any(|(seen, _)| seen == code),
                "{code} 当前不由协议层产出"
            );
        }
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
        assert_eq!(
            open["capabilities"],
            json!({"rewind": false, "manualCompact": false, "interruptInTurn": false})
        );
        assert_eq!(
            looped["capabilities"],
            json!({"rewind": false, "manualCompact": false, "interruptInTurn": false})
        );
        for kind in ["interactive", "workflow"] {
            assert_eq!(
                session_view("s3", "named", kind, None, "t0", None)["capabilities"],
                json!({
                    "rewind": true,
                    "manualCompact": kind == "interactive",
                    "interruptInTurn": kind == "interactive",
                }),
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
    fn an_interrupt_slot_stays_at_its_physical_index_and_hides_private_fields() {
        let mut messages = history();
        messages.insert(
            3,
            json!({
                "index": 3, "role": "system", "kind": "interrupt",
                "content": "本轮回答采样已被打断。",
                "requestId": "intr", "turnId": "t1", "private": "SECRET",
            }),
        );
        messages[4]["index"] = json!(4);
        messages[5]["index"] = json!(5);
        let page = message_page(&messages, 2, 2).unwrap();
        assert_eq!(
            page["messages"],
            json!([
                {"index": 2, "role": "assistant", "content": "a1", "turnId": "t1"},
                {
                    "index": 3, "role": "system", "kind": "interrupt",
                    "content": "本轮回答采样已被打断。",
                    "requestId": "intr", "turnId": "t1",
                },
            ])
        );
        assert_eq!(page["nextCursor"], 4);
        assert!(!page.to_string().contains("SECRET"));
        messages[3]["content"] = json!("别的说明");
        assert_eq!(
            message_page(&messages, 0, 10).unwrap_err().code,
            "corrupt-session"
        );
    }

    #[test]
    fn a_zero_limit_is_rejected() {
        assert_eq!(
            message_page(&history(), 0, 0).unwrap_err().code,
            "invalid-input"
        );
    }
}
