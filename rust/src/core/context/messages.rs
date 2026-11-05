//! 模型输入组装:generation 围栏基线与 interactive 主 conversation 投影。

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
    let identity = conversation["conversationId"].as_str().ok_or_else(corrupt)?;
    let count = conversation["messageCount"].as_u64()
        .filter(|count| *count > 0).ok_or_else(corrupt)?;
    let prefix = format!("message:{identity}:");
    let mut messages = Vec::new();
    for (key, message) in records.range(prefix.clone()..) {
        let Some(index) = key.strip_prefix(&prefix) else { break; };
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

/// 把已提交的主 conversation 历史投影成模型 payload。
///
/// `history` 物理上以 0 号前缀消息开头:payload 保留它恰好一次,再按顺序
/// 追加已提交的 turn 消息。消息正文不改写:turn 只追加,不回改早先条目。
/// assistant 的 toolCalls 与 tool 回执的配对字段随历史进入下一请求,模型
/// 才能把工具结果与它的调用配对;其余物理字段(index/turnId)是会话私有。
pub(crate) fn build_interactive_messages(history: &[Value]) -> Vec<Value> {
    history
        .iter()
        .map(|message| {
            let mut projected = json!({"role": message["role"], "content": message["content"]});
            if message["role"] == "assistant" && message.get("toolCalls").is_some() {
                projected["toolCalls"] = message["toolCalls"].clone();
            } else if message["role"] == "tool" {
                for key in ["callRef", "callId", "name", "isError"] {
                    if message.get(key).is_some() {
                        projected[key] = message[key].clone();
                    }
                }
            }
            projected
        })
        .collect()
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
