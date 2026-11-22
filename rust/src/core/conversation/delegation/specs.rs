//! 委派系统工具的 schema 与固定指引;名称保留,普通工具不得覆盖。

use std::sync::LazyLock;

use serde_json::{Value, json};

use crate::session::Session;

/// conversation_create:创建受监督 child 并立即返回身份与等待参数。
static CREATE_SPEC: LazyLock<Value> = LazyLock::new(|| {
    json!({
        "name": "conversation_create",
        "description": "Create an independent supervised child conversation and return immediately with its conversationId and wait parameters. Do independent work first, then pass the returned wait object to conversation_observe; do not create sleep tasks or poll snapshots.",
        "parameters": {"type": "object",
                       "properties": {"key": {"type": "string"},
                                      "target": {"type": "string"},
                                      "material": {"type": "string"}},
                       "required": ["key", "target"]},
    })
});

/// conversation_observe:同树有界摘要,wait=true 持久阻塞等待。
static OBSERVE_SPEC: LazyLock<Value> = LazyLock::new(|| {
    json!({
        "name": "conversation_observe",
        "description": "Observe same-tree conversations without reading their history. Omit conversationIds for direct children. wait=true suspends this call without model calls until a target finishes or a message arrives. Wait on the original dependency ids only when they are needed next; independent work may continue first. Do not create sleep tasks or poll snapshots.",
        "parameters": {"type": "object",
                       "properties": {"conversationIds": {"type": "array", "items": {"type": "string"}},
                                      "wait": {"type": "boolean"}}},
    })
});

/// conversation_cancel:停止本 turn 的一个直接 child 及其后代。
static CANCEL_SPEC: LazyLock<Value> = LazyLock::new(|| {
    json!({
        "name": "conversation_cancel",
        "description": "Cancel a direct child of this turn and its descendants. Local cancellation does not undo external side effects.",
        "parameters": {"type": "object",
                       "properties": {"conversationId": {"type": "string"}},
                       "required": ["conversationId"]},
    })
});

/// conversation_message:ask 从闭合快照独立问答;send 补充材料。
static MESSAGE_SPEC: LazyLock<Value> = LazyLock::new(|| {
    json!({
        "name": "conversation_message",
        "description": "ask makes one independent, tool-free inquiry against the target's closed context; send durably supplies information for the target's next safe model boundary. Neither grants permissions.",
        "parameters": {"type": "object",
                       "properties": {"mode": {"type": "string", "enum": ["ask", "send"]},
                                      "conversationId": {"type": "string"},
                                      "content": {"type": "string"},
                                      "artifactRef": {"type":"string", "pattern":"^p1\\.[0-9a-f]{64}$", "description":"Send only. Explicitly hand off one reachable artifact to the target."}},
                       "required": ["mode", "conversationId", "content"]},
    })
});

/// 四个保留名的锁定 schema。
fn all() -> [&'static Value; 4] {
    [&CREATE_SPEC, &OBSERVE_SPEC, &CANCEL_SPEC, &MESSAGE_SPEC]
}

/// 一个保留名的工具 schema;未知名字不是委派调用。
pub(crate) fn spec_of(name: &str) -> Option<&'static Value> {
    all()
        .into_iter()
        .find(|spec| spec["name"].as_str() == Some(name))
}

/// 是否为四个保留名之一。
pub(crate) fn is_system_tool(name: &str) -> bool {
    all()
        .into_iter()
        .any(|spec| spec["name"].as_str() == Some(name))
}

/// 提供给一个对话的委派系统工具;最深一代不再看到 create。
pub(crate) fn offer(max_generation: u64, generation: u64) -> Vec<Value> {
    let mut offered = vec![
        OBSERVE_SPEC.clone(),
        CANCEL_SPEC.clone(),
        MESSAGE_SPEC.clone(),
    ];
    if generation < max_generation {
        offered.insert(0, CREATE_SPEC.clone());
    }
    offered
}

/// 一个 session 提供给某代对话的系统工具;未声明委派的 channel 为空。
pub(crate) fn specs_for(session: &Session, generation: u64) -> Vec<Value> {
    match session.delegation() {
        Some(binding) => offer(binding.max_generation, generation),
        None => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::{CREATE_SPEC, is_system_tool, offer, spec_of};

    #[test]
    fn the_four_names_resolve_to_their_locked_specs() {
        for name in [
            "conversation_create",
            "conversation_observe",
            "conversation_cancel",
            "conversation_message",
        ] {
            assert!(is_system_tool(name));
            assert_eq!(spec_of(name).unwrap()["name"], name);
        }
        assert!(!is_system_tool("conversation_other"));
        assert!(spec_of("echo").is_none());
        assert!(CREATE_SPEC["parameters"]["required"].is_array());
    }
    #[test]
    fn deep_generations_lose_create_but_keep_coordination() {
        let deep = offer(2, 2);
        let names: Vec<&str> = deep
            .iter()
            .filter_map(|spec| spec["name"].as_str())
            .collect();
        assert_eq!(
            names,
            [
                "conversation_observe",
                "conversation_cancel",
                "conversation_message"
            ]
        );
        let shallow = offer(2, 1);
        assert_eq!(shallow[0]["name"], "conversation_create");
        assert_eq!(shallow.len(), 4);
    }
}
