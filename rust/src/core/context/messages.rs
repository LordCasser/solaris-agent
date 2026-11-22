//! 模型输入组装:generation 围栏基线与 interactive 主 conversation 投影。

use std::collections::{BTreeSet, HashMap};

use serde_json::{Value, json};

use super::prompts::foundation;
use crate::errors::{Error, Result};

/// 从固定版本中只取目标对话消息,保留物理 index;兄弟分支产生的间隙合法。
/// 完整日志的连续性仍由 conversation::read_messages 校验。
pub(crate) fn project_history(
    records: &std::collections::BTreeMap<String, Value>,
    conversation: &Value,
) -> Result<Vec<Value>> {
    let corrupt = || Error::new("corrupt-session", 503);
    let identity = conversation["conversationId"]
        .as_str()
        .ok_or_else(corrupt)?;
    let count = conversation["messageCount"]
        .as_u64()
        .filter(|count| *count > 0)
        .ok_or_else(corrupt)?;
    let prefix = format!("message:{identity}:");
    let mut messages = Vec::new();
    for (key, message) in records.range(prefix.clone()..) {
        let Some(index) = key.strip_prefix(&prefix) else {
            break;
        };
        let index: u64 = index.parse().map_err(|_| corrupt())?;
        if message["index"].as_u64() != Some(index) || index >= count {
            return Err(corrupt());
        }
        messages.push(message.clone());
    }
    messages.sort_by_key(|message| message["index"].as_u64());
    if messages.first().is_none_or(|message| message["index"] != 0) {
        return Err(corrupt());
    }
    Ok(messages)
}

/// 返回无工具 L0 围栏文本。
pub(crate) fn load_fence() -> &'static str {
    foundation::BASELINE.trim()
}

/// 组装持久前缀文本:围栏加声明指令。
///
/// interactive 首建时把它写成 0 号物理消息,因此每个 turn 的请求不必再前置。
pub(crate) fn init_message(instructions: &str) -> String {
    let mut system = load_fence().to_owned();
    if !instructions.is_empty() {
        system.push_str("\n\n");
        system.push_str(instructions);
    }
    system
}

/// 组装一次 generation 请求的冻结消息列表。
pub(crate) fn build_generation_messages(instructions: &str, content: &str) -> Vec<Value> {
    vec![
        json!({"role": "system", "content": init_message(instructions)}),
        json!({"role": "user", "content": content}),
    ]
}

/// 持久打断说明的 `kind`。它占稠密物理槽,不是模型输入。
pub(crate) fn is_interrupt_note(message: &Value) -> bool {
    message.get("kind").and_then(Value::as_str) == Some("interrupt")
}

/// 丢掉打断说明,不重排、不改写存活消息的物理 index。
pub(crate) fn without_interrupt_notes(messages: &[Value]) -> Vec<Value> {
    messages
        .iter()
        .filter(|message| !is_interrupt_note(message))
        .cloned()
        .collect()
}

/// 投影注入的停止说明,不是已存储的来源消息。
///
/// 只承认按捕获字段原样重建的那一句,避免把普通 system 正文当成可跳过的注入。
pub(crate) fn is_stop_explanation(message: &Value) -> bool {
    if message.get("role").and_then(Value::as_str) != Some("system") {
        return false;
    }
    let Some(content) = message.get("content").and_then(Value::as_str) else {
        return false;
    };
    let Some(rest) = content.strip_prefix("停止说明 turnId=") else {
        return false;
    };
    let Some((head, receipts)) = rest.rsplit_once(" stopReceipts=") else {
        return false;
    };
    let Some((turn_id, code)) = head.split_once(" code=") else {
        return false;
    };
    if turn_id.is_empty()
        || turn_id.chars().any(char::is_whitespace)
        || code.is_empty()
        || receipts.parse::<u64>().is_err()
    {
        return false;
    }
    content == format!("停止说明 turnId={turn_id} code={code} stopReceipts={receipts}")
}

/// 把已提交的主 conversation 历史投影成模型 payload。
///
/// `history` 物理上以 0 号前缀消息开头:payload 保留它恰好一次,再按顺序
/// 追加已提交的 turn 消息。消息正文不改写:turn 只追加,不回改早先条目。
/// assistant 显式带 responseRef 时保留完整原消息身份与正文,供冻结 payload
/// 后续核对原来源;无引用时沿旧字段投影,但保留显式 blocks。tool 配对字段
/// 仍随历史进入下一请求。端点 wire 的字段白名单由 adapter 负责。
///
/// 打断说明在 provider 配对和停止说明插入之前按 `kind` 滤除,存活消息不跳号。
/// 公开页仍从物理槽投影这一条;这里不把它插回去。
///
/// 不传 turn/call 记录时不插入停止说明。压缩 replacement 的 prefix/tail
/// 比较走这个入口,因此说明不进入已保存的 replacement。主回答的来源前缀
/// 另由 [`answer_source_prefix`] 与含说明的 payload 对齐。
pub(crate) fn build_interactive_messages(history: &[Value]) -> Vec<Value> {
    project_interactive_messages(history, None, None)
}

/// 投影已提交历史,并在符合条件时插入一条停止说明。
///
/// `turns` 与 `calls` 是调用方此刻读到的持久记录,按 turnId / callRef 索引。
/// 只在紧邻当前 turn 的上一个 turn 为 `cancelled` 且其工具调用都已有回执时,
/// 在当前 turn 首条消息前插入一条 system 说明。说明只有 role/content,按
/// 滤除打断槽之后的 turn 间隙定位,不改已提交消息的投影,也不写回历史。
pub(crate) fn project_interactive_messages(
    history: &[Value],
    turns: Option<&HashMap<String, Value>>,
    calls: Option<&HashMap<String, Value>>,
) -> Vec<Value> {
    let filtered;
    let history = if history.iter().any(is_interrupt_note) {
        filtered = without_interrupt_notes(history);
        filtered.as_slice()
    } else {
        history
    };
    let mut messages: Vec<Value> = history.iter().map(project_message).collect();
    let Some(note) = adjacent_stop_note(history, turns, calls) else {
        return messages;
    };
    let Some(current) = turn_ids(history).last().cloned() else {
        return messages;
    };
    let Some(index) = history
        .iter()
        .position(|message| message["turnId"] == current.as_str())
    else {
        return messages;
    };
    messages.insert(index, note);
    messages
}

/// 主回答冻结前缀与 payload 使用同一投影(含停止说明)。
///
/// `prepared` 是这次快照已经采用摘要后的历史。`frozen` 必须是
/// `project_interactive_messages` 的前缀;说明对不上就是 `corrupt-session`。
/// 说明不是原始消息:核对通过后从副本里去掉它,调用方仍用无说明的 wire
/// 下标找回原来源,尾部不会因为这一条注入多算或少算。
pub(crate) fn answer_source_prefix(
    records: &std::collections::BTreeMap<String, Value>,
    prepared: &[Value],
    frozen: &[Value],
) -> Result<Vec<Value>> {
    let turns = record_index(records, "turn:");
    let calls = record_index(records, "call:");
    let projected = project_interactive_messages(prepared, Some(&turns), Some(&calls));
    if !projected.starts_with(frozen) {
        return Err(Error::new("corrupt-session", 503));
    }
    let plain = build_interactive_messages(prepared);
    if projected.len() == plain.len() {
        return Ok(frozen.to_vec());
    }
    if projected.len() != plain.len() + 1 {
        return Err(Error::new("corrupt-session", 503));
    }
    let index = (0..plain.len())
        .find(|index| projected.get(*index) != Some(&plain[*index]))
        .ok_or_else(|| Error::new("corrupt-session", 503))?;
    if projected.get(index + 1) != Some(&plain[index]) {
        return Err(Error::new("corrupt-session", 503));
    }
    if frozen.len() <= index {
        return Ok(frozen.to_vec());
    }
    let mut aligned = frozen.to_vec();
    aligned.remove(index);
    Ok(aligned)
}

/// 日志键 `prefix + id` 收成投影用的 id → 记录表。
fn record_index(
    records: &std::collections::BTreeMap<String, Value>,
    prefix: &str,
) -> HashMap<String, Value> {
    records
        .iter()
        .filter_map(|(key, value)| {
            key.strip_prefix(prefix)
                .map(|id| (id.to_owned(), value.clone()))
        })
        .collect()
}

/// 一条已提交消息的模型投影。停止说明不从这里产生。
fn project_message(message: &Value) -> Value {
    if message["role"] == "assistant" && message.get("responseRef").is_some() {
        return message.clone();
    }
    let mut projected = json!({"role": message["role"], "content": message["content"]});
    if message["role"] == "assistant" {
        for key in ["toolCalls", "blocks"] {
            if let Some(value) = message.get(key) {
                projected[key] = value.clone();
            }
        }
    } else if message["role"] == "tool" {
        for key in ["callRef", "callId", "name", "isError"] {
            if message.get(key).is_some() {
                projected[key] = message[key].clone();
            }
        }
    }
    projected
}

/// 按消息首次出现的顺序收集 turnId,跳过没有归属的前缀。
fn turn_ids(messages: &[Value]) -> Vec<String> {
    let mut found = Vec::new();
    for message in messages {
        let Some(turn_id) = message["turnId"]
            .as_str()
            .filter(|turn_id| !turn_id.is_empty())
        else {
            continue;
        };
        if found.last().is_none_or(|previous| previous != turn_id) {
            found.push(turn_id.to_owned());
        }
    }
    found
}

/// 紧邻当前 turn 的上一个 turn 已取消且工具都已回执时,返回那一条说明。
fn adjacent_stop_note(
    messages: &[Value],
    turns: Option<&HashMap<String, Value>>,
    calls: Option<&HashMap<String, Value>>,
) -> Option<Value> {
    let turns = turns?;
    let turn_ids = turn_ids(messages);
    let previous = turn_ids.get(turn_ids.len().checked_sub(2)?)?;
    let record = turns.get(previous)?;
    if record["status"] != "cancelled"
        || record["turnId"].as_str() != Some(previous.as_str())
        || !calls_paired(messages, previous)
    {
        return None;
    }
    let code = record["code"]
        .as_str()
        .filter(|code| !code.is_empty())
        .or_else(|| record["status"].as_str())
        .unwrap_or("cancelled");
    Some(json!({
        "role": "system",
        "content": format!(
            "停止说明 turnId={previous} code={code} stopReceipts={}",
            stop_receipts(messages, previous, code, calls)
        ),
    }))
}

/// 该 turn 的每个 assistant 调用是否都已有 tool 回执。
fn calls_paired(messages: &[Value], turn_id: &str) -> bool {
    let mut receipts = BTreeSet::new();
    let mut calls = Vec::new();
    for message in messages
        .iter()
        .filter(|message| message["turnId"] == turn_id)
    {
        match message["role"].as_str() {
            Some("tool") => receipts.extend(identifiers(message, &["callRef", "callId"])),
            Some("assistant") => {
                for call in message["toolCalls"].as_array().into_iter().flatten() {
                    calls.extend(identifiers(call, &["callRef", "id"]));
                }
            }
            _ => {}
        }
    }
    calls.iter().all(|reference| receipts.contains(reference))
}

/// 一条调用或回执上第一个非空字符串身份。
fn identifiers(record: &Value, keys: &[&str]) -> Vec<String> {
    keys.iter()
        .find_map(|key| {
            record[*key]
                .as_str()
                .filter(|value| !value.is_empty())
                .map(str::to_owned)
        })
        .into_iter()
        .collect()
}

/// 已配对且 `isError` 的调用中,已提交 `error.code` 等于停止码的个数。
///
/// 计数只看 call 记录,不读回执正文;同一 callRef 只计一次。
fn stop_receipts(
    messages: &[Value],
    turn_id: &str,
    code: &str,
    calls: Option<&HashMap<String, Value>>,
) -> usize {
    let Some(calls) = calls else {
        return 0;
    };
    let mut counted = BTreeSet::new();
    for message in messages {
        if message["turnId"] != turn_id || message["role"] != "tool" || message["isError"] != true {
            continue;
        }
        let Some(reference) = message["callRef"].as_str() else {
            continue;
        };
        let error_code = calls
            .get(reference)
            .and_then(|record| record.get("error"))
            .and_then(|error| error["code"].as_str());
        if error_code == Some(code) {
            counted.insert(reference.to_owned());
        }
    }
    counted.len()
}

#[cfg(test)]
mod tests {
    use super::{build_generation_messages, build_interactive_messages, init_message, load_fence};
    use serde_json::json;

    #[test]
    fn fence_and_declared_instructions_form_the_system_message() {
        let messages = build_generation_messages("Answer briefly.", "hello");
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[1]["content"], "hello");
        let system = messages[0]["content"].as_str().unwrap();
        assert!(system.starts_with("<baseline_conduct>"));
        assert!(system.ends_with("Answer briefly."));
    }

    #[test]
    fn empty_instructions_keep_the_bare_fence() {
        let messages = build_generation_messages("", "hello");
        assert_eq!(messages[0]["content"], super::load_fence());
        assert_eq!(init_message(""), load_fence());
    }

    #[test]
    fn interactive_projection_keeps_the_prefix_exactly_once() {
        let history = vec![
            json!({"index": 0, "role": "system", "content": init_message("Chat briefly.")}),
            json!({"index": 1, "role": "user", "content": "question-1", "turnId": "t1"}),
            json!({"index": 2, "role": "assistant", "content": "reply-1", "turnId": "t1"}),
        ];
        let payload = build_interactive_messages(&history);
        let roles: Vec<&str> = payload
            .iter()
            .map(|message| message["role"].as_str().unwrap())
            .collect();
        assert_eq!(roles, ["system", "user", "assistant"]);
        assert_eq!(payload[1]["content"], "question-1");
        assert_eq!(payload[2]["content"], "reply-1");
        assert!(
            payload[0]["content"]
                .as_str()
                .unwrap()
                .contains("Chat briefly.")
        );
        assert!(payload[0].get("index").is_none(), "只投影模型可见字段");
    }

    #[test]
    fn tool_pairing_fields_ride_along_into_the_next_request() {
        let history = vec![
            json!({"index": 1, "role": "assistant", "content": "", "turnId": "t1",
                   "toolCalls": [{"callRef": "c1", "id": "call_0", "name": "echo", "arguments": "{}"}]}),
            json!({"index": 2, "role": "tool", "content": "ok", "turnId": "t1",
                   "callRef": "c1", "callId": "call_0", "name": "echo", "isError": false}),
        ];
        let payload = build_interactive_messages(&history);
        assert_eq!(payload[0]["toolCalls"][0]["id"], "call_0");
        assert_eq!(payload[0]["toolCalls"][0]["arguments"], "{}");
        assert_eq!(payload[1]["callId"], "call_0");
        assert_eq!(payload[1]["isError"], false);
        assert!(payload[0].get("index").is_none() && payload[1].get("index").is_none());
    }
}

#[cfg(test)]
mod frozen_history_tests {
    use super::{build_interactive_messages, project_history};
    use crate::core::context::source_messages;
    use serde_json::{Value, json};
    use std::collections::BTreeMap;

    fn referenced() -> Value {
        json!({"role":"assistant","content":"答🙂","index":7,"turnId":"old-turn",
            "requestId":"old-input","createdAt":"original-time","responseRef":"original-request",
            "blocks":[{"type":"reasoning","text":"first"},{"type":"text","text":"答"},
                {"type":"reasoning","text":""},{"type":"text","text":"🙂"},
                {"type":"reasoning","text":"last"}],
            "toolCalls":[{"callRef":"call:old-turn:0","id":"provider-0","name":"fetch","arguments":"{}"}],
            "callRef":"call:old-turn:0","future":{"false":false,"null":null,"list":[0,"x",false,null],
                "business":{"role":"assistant","responseRef":"opaque","blocks":false}}})
    }

    #[test]
    fn explicit_reference_preserves_the_exact_original_json() {
        let original = referenced();
        assert_eq!(
            build_interactive_messages(&[original.clone()]),
            vec![original]
        );
        // Context copies the explicit field; canonical validation belongs to Session/codec.
        let explicit_null =
            json!({"role":"assistant","responseRef":null,"index":3,"content":"x","blocks":[]});
        assert_eq!(
            build_interactive_messages(&[explicit_null.clone()]),
            vec![explicit_null]
        );
    }

    #[test]
    fn returned_values_and_history_are_independent_in_both_directions() {
        let mut history = vec![referenced()];
        let frozen = build_interactive_messages(&history);
        let mut next = build_interactive_messages(&history);
        next[0]["blocks"][0]["text"] = json!("caller changed");
        next[0]["future"]["list"][0] = json!(99);
        next[0]["toolCalls"][0]["callRef"] = json!("caller-call");
        assert_eq!(history[0], referenced());
        assert_eq!(frozen[0], referenced());
        history[0]["blocks"][1]["text"] = json!("history changed");
        history[0]["future"]["list"][1] = Value::Null;
        assert_eq!(frozen[0], referenced());
        assert_eq!(next[0]["blocks"][1]["text"], "答");
    }

    #[test]
    fn unreferenced_blocks_keep_empty_values_and_legacy_shape() {
        let mut history = vec![
            json!({"role":"assistant","content":"","index":1,"blocks":[]}),
            json!({"role":"assistant","content":"x","turnId":"t","blocks":[{"type":"reasoning","text":""},{"type":"text","text":"x"}],"toolCalls":[]}),
            json!({"role":"assistant","content":"legacy","index":3,"future":false}),
        ];
        let mut projected = build_interactive_messages(&history);
        assert_eq!(
            projected,
            vec![
                json!({"role":"assistant","content":"","blocks":[]}),
                json!({"role":"assistant","content":"x","blocks":[{"type":"reasoning","text":""},{"type":"text","text":"x"}],"toolCalls":[]}),
                json!({"role":"assistant","content":"legacy"}),
            ]
        );
        projected[1]["blocks"][0]["text"] = json!("changed");
        assert_eq!(history[1]["blocks"][0]["text"], "");
        history[1]["blocks"][1]["text"] = json!("changed history");
        assert_eq!(projected[1]["blocks"][1]["text"], "x");
    }

    #[test]
    fn other_roles_keep_the_existing_projection_and_opaque_content() {
        let business = json!({"role":"assistant","responseRef":"business-only","blocks":false});
        let history = vec![
            json!({"role":"system","content":"prefix","index":0,"blocks":[],"responseRef":"ignored"}),
            json!({"role":"user","content":business,"index":1,"blocks":[],"responseRef":"ignored"}),
            json!({"role":"tool","content":"receipt","index":8,"turnId":"old-turn","callRef":"call:old-turn:0","callId":"provider-0","name":"fetch","isError":false,"blocks":[],"future":null}),
        ];
        assert_eq!(
            build_interactive_messages(&history),
            vec![
                json!({"role":"system","content":"prefix"}),
                json!({"role":"user","content":business}),
                json!({"role":"tool","content":"receipt","callRef":"call:old-turn:0","callId":"provider-0","name":"fetch","isError":false}),
            ]
        );
    }

    #[test]
    fn original_source_matching_uses_full_metadata_on_the_original_cid_path() {
        let original = vec![
            json!({"role":"system","content":"prefix","index":0}),
            referenced(),
        ];
        let records = BTreeMap::from([
            ("message:original-cid:0".into(), original[0].clone()),
            ("message:original-cid:7".into(), original[1].clone()),
            (
                "message:other-cid:7".into(),
                json!({"role":"assistant","index":7,"content":"other lifecycle"}),
            ),
        ]);
        let selected = project_history(
            &records,
            &json!({"conversationId":"original-cid","messageCount":8}),
        )
        .unwrap();
        assert_eq!(selected, original);
        let frozen = build_interactive_messages(&selected);
        assert_eq!(
            source_messages(&records, &original, &frozen, "original-cid").unwrap(),
            original
        );
        for field in [
            "index",
            "turnId",
            "requestId",
            "createdAt",
            "responseRef",
            "blocks",
            "future",
            "toolCalls",
            "callRef",
        ] {
            let mut changed = frozen.clone();
            changed[1][field] = json!("different");
            let error = source_messages(&records, &original, &changed, "original-cid").unwrap_err();
            assert_eq!(
                (error.code.as_str(), error.status),
                ("corrupt-session", 503),
                "{field}"
            );
        }
        assert_eq!(original[1], referenced());
    }
}

#[cfg(test)]
mod stop_explanation {
    use super::project_interactive_messages;
    use serde_json::{Value, json};
    use std::collections::HashMap;

    fn history() -> Vec<Value> {
        vec![
            json!({"index": 0, "role": "system", "content": "prefix"}),
            json!({"index": 1, "role": "user", "content": "question-1", "turnId": "t1"}),
            json!({"index": 2, "role": "assistant", "content": "partial", "turnId": "t1",
                "responseRef": "req-1",
                "blocks": [{"type": "reasoning", "text": "think"}, {"type": "text", "text": "partial"}],
                "toolCalls": [{"callRef": "c1", "id": "call_1", "name": "echo", "arguments": "{}"}]}),
            json!({"index": 3, "role": "tool", "turnId": "t1", "callRef": "c1", "callId": "call_1",
                "name": "echo", "isError": true,
                "content": "{\"error\":{\"code\":\"cancelled\",\"message\":\"Tool error: cancelled.\",\"details\":{\"phase\":\"execute\"}}}"}),
            json!({"index": 4, "role": "user", "content": "question-3", "turnId": "t2"}),
        ]
    }

    fn turns() -> HashMap<String, Value> {
        HashMap::from([
            (
                "t1".into(),
                json!({"turnId": "t1", "requestId": "r1", "status": "cancelled", "code": "cancelled", "output": "CANDIDATE-ANSWER"}),
            ),
            (
                "t2".into(),
                json!({"turnId": "t2", "requestId": "r3", "status": "running"}),
            ),
        ])
    }

    fn calls() -> HashMap<String, Value> {
        HashMap::from([(
            "c1".into(),
            json!({"callRef": "c1", "turnId": "t1", "status": "failed",
                "error": {"code": "cancelled", "message": "Tool error: cancelled.", "details": {"phase": "execute"}}}),
        )])
    }

    fn note(projected: &[Value]) -> &Value {
        projected
            .iter()
            .skip(1)
            .find(|message| message["role"] == "system")
            .unwrap()
    }

    #[test]
    fn cancelled_turn_projects_one_stop_note_and_keeps_identity() {
        let history = history();
        let original = history.clone();
        let projected = project_interactive_messages(&history, Some(&turns()), Some(&calls()));
        let roles: Vec<&str> = projected
            .iter()
            .map(|message| message["role"].as_str().unwrap())
            .collect();
        assert_eq!(
            roles,
            ["system", "user", "assistant", "tool", "system", "user"]
        );
        assert_eq!(
            projected[4],
            json!({"role": "system", "content": "停止说明 turnId=t1 code=cancelled stopReceipts=1"})
        );
        assert!(
            !projected[4]["content"]
                .as_str()
                .unwrap()
                .contains("CANDIDATE-ANSWER")
        );
        let plain = project_interactive_messages(&history, None, None);
        assert_eq!(&projected[..4], &plain[..4]);
        assert_eq!(projected[5], plain[4]);
        assert_eq!(projected[2]["blocks"], history[2]["blocks"]);
        assert_eq!(projected[2]["responseRef"], "req-1");
        assert_eq!(history, original);
    }

    #[test]
    fn normal_and_unclosed_history_have_no_stop_note() {
        let history = history();
        let mut completed = turns();
        completed.get_mut("t1").unwrap()["status"] = json!("completed");
        let mut failed = turns();
        failed.get_mut("t1").unwrap()["status"] = json!("failed");
        failed.get_mut("t1").unwrap()["code"] = json!("result-unknown");
        let mut running = turns();
        running.get_mut("t1").unwrap()["status"] = json!("running");
        let mut unpaired = history.clone();
        unpaired.remove(3);
        let plain = project_interactive_messages(&history, None, None);
        assert_eq!(
            project_interactive_messages(&history, Some(&completed), Some(&calls())),
            plain
        );
        assert_eq!(
            project_interactive_messages(&history, Some(&failed), Some(&calls())),
            plain
        );
        assert_eq!(
            project_interactive_messages(&history, Some(&running), Some(&calls())),
            plain
        );
        assert_eq!(
            project_interactive_messages(&unpaired, Some(&turns()), Some(&calls())),
            project_interactive_messages(&unpaired, None, None)
        );
        let prefix = project_interactive_messages(&history[..2], Some(&turns()), Some(&calls()));
        assert_eq!(
            prefix
                .iter()
                .map(|message| message["role"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["system", "user"]
        );
    }

    #[test]
    fn details_receipt_counts_by_call_error_not_body() {
        let history = vec![
            json!({"role": "system", "content": "prefix"}),
            json!({"role": "assistant", "turnId": "t1", "content": "", "toolCalls": [
                {"callRef": "stop-json", "id": "a", "name": "echo", "arguments": "{}"},
                {"callRef": "stop-text", "id": "b", "name": "echo", "arguments": "{}"},
                {"callRef": "other", "id": "c", "name": "echo", "arguments": "{}"},
                {"callRef": "ok", "id": "d", "name": "echo", "arguments": "{}"},
                {"callRef": "orphan", "id": "e", "name": "echo", "arguments": "{}"}
            ]}),
            json!({"role": "tool", "turnId": "t1", "callRef": "stop-json", "isError": true,
                "content": "{\"error\":{\"code\":\"cancelled\",\"details\":{\"why\":\"x\"}}}"}),
            json!({"role": "tool", "turnId": "t1", "callRef": "stop-text", "isError": true,
                "content": "Tool error: cancelled."}),
            json!({"role": "tool", "turnId": "t1", "callRef": "other", "isError": true,
                "content": "{\"error\":{\"code\":\"cancelled\",\"details\":{\"why\":\"x\"}}}"}),
            json!({"role": "tool", "turnId": "t1", "callRef": "ok", "isError": false, "content": "ok"}),
            json!({"role": "tool", "turnId": "t1", "callRef": "orphan", "isError": true,
                "content": "{\"error\":{\"code\":\"cancelled\",\"details\":{\"why\":\"x\"}}}"}),
            json!({"role": "user", "turnId": "t2", "content": "next"}),
        ];
        let calls = HashMap::from([
            (
                "stop-json".into(),
                json!({"error": {"code": "cancelled", "details": {"why": "x"}}}),
            ),
            ("stop-text".into(), json!({"error": {"code": "cancelled"}})),
            (
                "other".into(),
                json!({"error": {"code": "tool-failed", "details": {"why": "x"}}}),
            ),
            ("ok".into(), json!({"error": {"code": "cancelled"}})),
        ]);
        let turns = HashMap::from([
            ("t1".into(), json!({"turnId": "t1", "status": "cancelled"})),
            ("t2".into(), json!({"turnId": "t2", "status": "running"})),
        ]);
        let projected = project_interactive_messages(&history, Some(&turns), Some(&calls));
        assert_eq!(
            note(&projected)["content"],
            "停止说明 turnId=t1 code=cancelled stopReceipts=2"
        );
    }

    #[test]
    fn only_the_adjacent_cancelled_turn_is_explained() {
        let history = vec![
            json!({"role": "system", "content": "prefix"}),
            json!({"role": "user", "content": "old", "turnId": "t0"}),
            json!({"role": "user", "content": "mid", "turnId": "t1"}),
            json!({"role": "user", "content": "new", "turnId": "t2"}),
        ];
        let mut turns = HashMap::from([
            ("t0".into(), json!({"turnId": "t0", "status": "cancelled"})),
            ("t1".into(), json!({"turnId": "t1", "status": "cancelled"})),
            ("t2".into(), json!({"turnId": "t2", "status": "running"})),
        ]);
        let projected = project_interactive_messages(&history, Some(&turns), None);
        assert_eq!(
            note(&projected)["content"],
            "停止说明 turnId=t1 code=cancelled stopReceipts=0"
        );
        turns.insert("t1".into(), json!({"turnId": "t1", "status": "completed"}));
        assert_eq!(
            project_interactive_messages(&history, Some(&turns), None),
            project_interactive_messages(&history, None, None)
        );
    }

    #[test]
    fn an_interrupt_note_is_removed_before_pairing_and_does_not_renumber_survivors() {
        let mut history = history();
        history.insert(
            2,
            json!({
                "index": 2, "role": "system", "kind": "interrupt",
                "content": "本轮回答采样已被打断。", "turnId": "t1", "requestId": "intr",
            }),
        );
        let projected = project_interactive_messages(&history, Some(&turns()), Some(&calls()));
        assert!(
            projected
                .iter()
                .all(|message| message.get("kind").and_then(|kind| kind.as_str())
                    != Some("interrupt"))
        );
        assert_eq!(projected[2]["content"], "partial");
        assert_eq!(projected[2]["responseRef"], "req-1");
        let roles: Vec<&str> = projected
            .iter()
            .map(|message| message["role"].as_str().unwrap())
            .collect();
        assert_eq!(
            roles,
            ["system", "user", "assistant", "tool", "system", "user"]
        );
    }

    #[test]
    fn rebuilding_the_same_history_is_identical_and_does_not_write_back() {
        let history = history();
        let original = history.clone();
        let turns = turns();
        let calls = calls();
        let first = project_interactive_messages(&history, Some(&turns), Some(&calls));
        let second = project_interactive_messages(&history, Some(&turns), Some(&calls));
        assert_eq!(first, second);
        assert_eq!(history, original);
    }

    #[test]
    fn answer_prefix_matches_the_payload_note_without_shifting_sources() {
        use super::answer_source_prefix;
        use crate::core::context::source_messages;
        use std::collections::BTreeMap;

        let history = history();
        let mut records = BTreeMap::new();
        records.insert("turn:t1".into(), turns().remove("t1").unwrap());
        records.insert("turn:t2".into(), turns().remove("t2").unwrap());
        records.insert("call:c1".into(), calls().remove("c1").unwrap());
        let frozen = project_interactive_messages(&history, Some(&turns()), Some(&calls()));
        assert!(frozen.iter().any(|message| {
            message["content"]
                .as_str()
                .is_some_and(|content| content.starts_with("停止说明 "))
        }));
        let aligned = answer_source_prefix(&records, &history, &frozen).unwrap();
        assert_eq!(aligned, project_interactive_messages(&history, None, None));
        assert_eq!(
            source_messages(&records, &history, &aligned, "cid").unwrap(),
            history
        );
        let mut tampered = frozen.clone();
        tampered[4]["content"] = json!("停止说明 turnId=t1 code=cancelled stopReceipts=0");
        assert_eq!(
            answer_source_prefix(&records, &history, &tampered)
                .unwrap_err()
                .code,
            "corrupt-session"
        );
    }
}
