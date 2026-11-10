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

/// 把已提交的主 conversation 历史投影成模型 payload。
///
/// `history` 物理上以 0 号前缀消息开头:payload 保留它恰好一次,再按顺序
/// 追加已提交的 turn 消息。消息正文不改写:turn 只追加,不回改早先条目。
/// assistant 显式带 responseRef 时保留完整原消息身份与正文,供冻结 payload
/// 后续核对原来源;无引用时沿旧字段投影,但保留显式 blocks。tool 配对字段
/// 仍随历史进入下一请求。端点 wire 的字段白名单由 adapter 负责。
pub(crate) fn build_interactive_messages(history: &[Value]) -> Vec<Value> {
    history
        .iter()
        .map(|message| {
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
