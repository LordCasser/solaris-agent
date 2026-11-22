//! 主 conversation:持久记录、物理消息历史与 turn 记录。

use serde_json::{Value, json};

use crate::core::context::init_message;
use crate::errors::{Error, Result};
use crate::util::{new_ref, now};

/// 主 conversation 记录在日志里的变更 id:一个 session 只有一条。
pub(crate) const RECORD_KEY: &str = "conversation:main";
/// 同轮原位打断生效时写入物理消息槽的固定说明正文。
pub(crate) const INTERRUPT_NOTE: &str = "本轮回答采样已被打断。";
/// 前缀消息恒为物理 0 号条目,由首建批次写入且不参与公开分页。
const PREFIX_INDEX: usize = 0;

/// 一条物理有序消息的日志变更 id。
pub(crate) fn message_id(conversation_id: &str, index: usize) -> String {
    format!("message:{conversation_id}:{index}")
}

/// 首建主 conversation 的变更:记录本身加 0 号前缀消息。
///
/// 前缀是围栏加声明指令,与 generation 基线同形,因此历史从第一条起就是
/// 完整模型输入,后续 turn 不再重复前置它。
pub(crate) fn init_changes(instructions: &str) -> Vec<Value> {
    let conversation_id = new_ref();
    let prefix =
        json!({"index": PREFIX_INDEX, "role": "system", "content": init_message(instructions)});
    vec![
        json!({"id": RECORD_KEY, "value": {"conversationId": conversation_id, "messageCount": 1}}),
        json!({"id": message_id(&conversation_id, PREFIX_INDEX), "value": prefix}),
    ]
}

/// 一个输入纳入时启动的 turn:running 是进行中的唯一开放状态。
///
/// turn 只在纳入时存在:排队输入是投递事实,没有 turn,它的 turn 与
/// 输入绑定、用户消息在同一批里创建。
pub(crate) fn new_turn(request_id: &str) -> (String, Value) {
    let turn_id = new_ref();
    let value = json!({
        "turnId": turn_id,
        "requestId": request_id,
        "status": "running",
        "startedAt": now(),
    });
    (turn_id, value)
}

/// 用终态与结果关闭一条 turn 记录。
///
/// turn 拥有终态:`output` 是 completed turn 的业务结果,`code` 是 failed
/// 的稳定原因。基础字段整体重建,已收尾的记录因此不会残留更早检查点的
/// 原因(与 Python `closed_turn` 同形)。
pub(crate) fn closed_turn(
    turn: &Value,
    status: &str,
    output: Option<&Value>,
    code: Option<&str>,
) -> Value {
    closed_turn_at(turn, status, output, code, &now())
}

/// 同一终态形状，使用调用方已在锁外读取的时间。
pub(crate) fn closed_turn_at(
    turn: &Value,
    status: &str,
    output: Option<&Value>,
    code: Option<&'_ str>,
    at: &str,
) -> Value {
    let mut closed = json!({
        "turnId": turn["turnId"].clone(),
        "requestId": turn["requestId"].clone(),
        "status": status,
        "startedAt": turn["startedAt"].clone(),
        "endedAt": at,
    });
    if let Some(deadline) = turn.get("deadlineAt") {
        closed["deadlineAt"] = deadline.clone();
    }
    if let Some(resume) = turn.get("resumeAfterInterrupt") {
        closed["resumeAfterInterrupt"] = resume.clone();
    }
    if let Some(output) = output {
        closed["output"] = output.clone();
    }
    if let Some(code) = code {
        closed["code"] = json!(code);
    }
    closed
}

/// 在下一条物理位置追加一条对话消息的变更。
pub(crate) fn message_change(
    conversation: &Value,
    role: &str,
    content: &str,
    turn_id: &str,
) -> Value {
    let index = conversation["messageCount"].as_u64().unwrap_or_default() as usize;
    let conversation_id = conversation["conversationId"].as_str().unwrap_or_default();
    let value = json!({"index": index, "role": role, "content": content, "turnId": turn_id});
    json!({"id": message_id(conversation_id, index), "value": value})
}

/// 连续追加若干条完整消息值,整批共享一次最终计数递增。
///
/// 每个值补上物理下标与 turn;一个批次只能携带一条 conversation 记录,所以
/// 多条消息追加时由最后一次计数变更承载终值,冷重放看不到半条历史。`record`
/// 是该对话记录在日志里的变更 id:主 conversation 与隔离调查各自一条。
pub(crate) fn append_messages(
    changes: &mut Vec<Value>,
    record: &str,
    conversation: &Value,
    values: Vec<Value>,
    turn_id: &str,
) {
    if values.is_empty() {
        return;
    }
    let mut bumped = conversation.clone();
    for mut value in values {
        let index = bumped["messageCount"].as_u64().unwrap_or_default();
        let conversation_id = bumped["conversationId"].as_str().unwrap_or_default();
        value["index"] = json!(index);
        value["turnId"] = json!(turn_id);
        changes.push(json!({"id": message_id(conversation_id, index as usize), "value": value}));
        bumped["messageCount"] = json!(index + 1);
    }
    changes.push(json!({"id": record, "value": bumped}));
}

/// 读出已提交消息的物理列表;缺号即会话损坏。
pub(crate) fn read_messages(
    records: &std::collections::BTreeMap<String, Value>,
    conversation: &Value,
) -> Result<Vec<Value>> {
    let corrupt = || Error::new("corrupt-session", 503);
    let conversation_id = conversation["conversationId"]
        .as_str()
        .ok_or_else(corrupt)?;
    let count = conversation["messageCount"]
        .as_u64()
        .filter(|count| *count >= 1)
        .ok_or_else(corrupt)?;
    let mut messages = Vec::with_capacity(count as usize);
    for index in 0..count as usize {
        let message = records
            .get(&message_id(conversation_id, index))
            .ok_or_else(corrupt)?;
        if message["index"].as_u64() != Some(index as u64) {
            return Err(corrupt());
        }
        messages.push(message.clone());
    }
    Ok(messages)
}

#[cfg(test)]
mod tests {
    use super::{
        RECORD_KEY, append_messages, closed_turn, init_changes, message_change, message_id,
        new_turn, read_messages,
    };
    use std::collections::BTreeMap;

    use serde_json::json;

    #[test]
    fn init_batch_carries_the_conversation_and_its_prefix_message() {
        let changes = init_changes("Chat briefly.");
        assert_eq!(changes[0]["id"], RECORD_KEY);
        assert_eq!(changes[0]["value"]["messageCount"], 1);
        let id = changes[0]["value"]["conversationId"].as_str().unwrap();
        assert_eq!(changes[1]["id"], message_id(id, 0));
        assert_eq!(changes[1]["value"]["index"], 0);
        assert_eq!(changes[1]["value"]["role"], "system");
        assert!(
            changes[1]["value"]["content"]
                .as_str()
                .unwrap()
                .contains("Chat briefly.")
        );
    }

    #[test]
    fn turns_run_from_inclusion_and_close_with_their_outcome() {
        let (turn_id, running) = new_turn("r1");
        assert_eq!(running["status"], "running");
        assert!(running["startedAt"].is_string());
        let completed = closed_turn(&running, "completed", Some(&json!("answer")), None);
        assert_eq!(
            (
                completed["turnId"].clone(),
                completed["requestId"].clone(),
                completed["status"].clone()
            ),
            (running["turnId"].clone(), json!("r1"), json!("completed"))
        );
        assert_eq!(completed["output"], "answer");
        assert!(completed.get("code").is_none());
        assert!(completed["endedAt"].is_string());
        let failed = closed_turn(&running, "failed", None, Some("model-auth"));
        assert_eq!(failed["code"], "model-auth");
        assert!(failed.get("output").is_none());
        assert_ne!(turn_id, "");
    }

    #[test]
    fn messages_append_at_the_next_physical_index() {
        let conversation = json!({"conversationId": "c1", "messageCount": 1});
        let change = message_change(&conversation, "user", "hi", "t1");
        assert_eq!(change["id"], "message:c1:1");
        assert_eq!(change["value"]["index"], 1);
        assert_eq!(change["value"]["turnId"], "t1");
    }

    #[test]
    fn grouped_appends_share_one_final_count_bump() {
        let conversation = json!({"conversationId": "c1", "messageCount": 1});
        let mut changes = Vec::new();
        append_messages(
            &mut changes,
            RECORD_KEY,
            &conversation,
            vec![
                json!({"role": "assistant", "content": "", "toolCalls": []}),
                json!({"role": "tool", "callRef": "a"}),
            ],
            "t1",
        );
        let ids: Vec<&str> = changes
            .iter()
            .map(|change| change["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["message:c1:1", "message:c1:2", "conversation:main"]);
        assert_eq!(changes[0]["value"]["turnId"], "t1");
        assert_eq!(changes[1]["value"]["callRef"], "a");
        assert_eq!(changes[2]["value"]["messageCount"], 3, "终值计数只写一次");
    }

    #[test]
    fn reading_messages_reports_a_gap_as_corruption() {
        let conversation = json!({"conversationId": "c1", "messageCount": 2});
        let mut records = BTreeMap::new();
        records.insert("message:c1:0".into(), json!({"index": 0, "role": "system"}));
        assert_eq!(
            read_messages(&records, &conversation).unwrap_err().code,
            "corrupt-session"
        );
        records.insert("message:c1:1".into(), json!({"index": 1, "role": "user"}));
        assert_eq!(read_messages(&records, &conversation).unwrap().len(), 2);
    }
}
