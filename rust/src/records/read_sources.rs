//! 原初始化工具来源的纯解释，不依赖当前可执行定义。

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::errors::{Error, Result};

pub(crate) fn tool_sources(
    records: &BTreeMap<String, Value>,
    name: &str,
) -> Result<Option<Vec<String>>> {
    let session = records
        .get("session")
        .and_then(Value::as_object)
        .ok_or_else(corrupt_session)?;
    let saved = session
        .get("toolSources")
        .ok_or_else(|| Error::new("authorization-unavailable", 503))?
        .as_object()
        .ok_or_else(corrupt_session)?;
    for (tool, sources) in saved {
        if !valid_tool_name(tool) {
            return Err(corrupt_session());
        }
        let sources = sources.as_array().ok_or_else(corrupt_session)?;
        let mut seen = BTreeSet::new();
        for source in sources {
            let source = source
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(corrupt_session)?;
            if !seen.insert(source) {
                return Err(corrupt_session());
            }
        }
    }
    Ok(saved.get(name).map(|sources| {
        sources
            .as_array()
            .expect("validated sources")
            .iter()
            .map(|source| source.as_str().expect("validated source").to_owned())
            .collect()
    }))
}

/// 一条已提交调用在当前读取时必须问询的冻结来源。
///
/// 优先采用该 call 记录上的 `sources`。该字段出现之前的记录回退到日志
/// `session.toolSources` 里同名工具的原快照。两条路径都不读当前可执行注册表:
/// 名字已经不在注册表、或快照里根本没有这个名字,都不能收成空集放行。缺快照字段
/// 或名字未登记是 `authorization-unavailable`;call 或快照形状损坏是
/// `corrupt-session`。
pub(crate) fn frozen_sources(
    records: &BTreeMap<String, Value>,
    call: &Value,
) -> Result<Vec<String>> {
    // 快照缺失或整表损坏时，不能用 call 上的一份来源把坏日志读成已授权。
    // 查询名不在表里只说明没有声明回退，不把合法快照判坏。
    tool_sources(records, "")?;
    match call_sources(call)? {
        Some(sources) => Ok(sources),
        None => {
            let name = call["name"]
                .as_str()
                .filter(|name| valid_tool_name(name))
                .ok_or_else(corrupt_session)?;
            tool_sources(records, name)?.ok_or_else(|| Error::new("authorization-unavailable", 503))
        }
    }
}

/// 一条 call 记录上已保存的可选材料来源。
///
/// 缺字段是**派发保存来源之前**写下的记录,由调用方回退到工具声明;存在时就是
/// 当时生效的精确集合,必须是去重非空字符串数组,其他形状按会话损坏处理,不静默
/// 收窄材料闭包。
pub(crate) fn call_sources(call: &Value) -> Result<Option<Vec<String>>> {
    if !call.is_object() {
        return Err(corrupt_session());
    }
    let Some(sources) = call.get("sources") else {
        return Ok(None);
    };
    let sources = sources.as_array().ok_or_else(corrupt_session)?;
    let mut seen = BTreeSet::new();
    let mut found = Vec::with_capacity(sources.len());
    for source in sources {
        let source = source
            .as_str()
            .filter(|source| !source.is_empty())
            .ok_or_else(corrupt_session)?;
        if !seen.insert(source) {
            return Err(corrupt_session());
        }
        found.push(source.to_owned());
    }
    Ok(Some(found))
}

fn valid_tool_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    (1..=64).contains(&bytes.len())
        && bytes[0].is_ascii_alphanumeric()
        && bytes[1..]
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

fn corrupt_session() -> Error {
    Error::new("corrupt-session", 503)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    use crate::{
        AgentServer, Channel, Decision, Delegation, GenerationChannel, InteractiveChannel,
        LoopChannel, Replay, ServerOptions, ToolDefinition, WorkflowChannel, WorkflowConfiguration,
    };
    use std::sync::Arc;

    struct NoModel;

    #[async_trait::async_trait]
    impl crate::Protocol for NoModel {
        async fn stream(&self, _: Value) -> Result<crate::ModelStream> {
            panic!("source snapshot reads must not call a model");
        }
    }

    fn tool(name: &str, source: &str) -> ToolDefinition {
        ToolDefinition {
            name: name.into(),
            description: "test".into(),
            parameters: json!({"type":"object"}),
            parse: Some(Arc::new(|_| panic!("parse must not run"))),
            execute: Arc::new(|_| panic!("execute must not run")),
            to_model: Some(Arc::new(|_| panic!("projection must not run"))),
            sources: vec![source.into()],
            replay: Replay::Unsafe,
        }
    }

    fn config(name: &str, tools: &[&str]) -> WorkflowConfiguration {
        WorkflowConfiguration {
            name: name.into(),
            model: "prov/text".into(),
            instructions: "test".into(),
            tools: Some(tools.iter().map(|s| (*s).into()).collect()),
            end: Some(json!({"type":"object"})),
            ..Default::default()
        }
    }

    fn channels() -> Vec<Channel> {
        let delegation = Some(Delegation {
            max_generation: 1,
            max_children: 2,
            targets: vec![
                config("child", &["child_tool"]),
                config("child2", &["child2_tool"]),
            ],
        });
        vec![
            GenerationChannel {
                name: "gen".into(),
                version: "1".into(),
                model: "prov/text".into(),
                ..Default::default()
            }
            .into(),
            InteractiveChannel {
                name: "chat".into(),
                version: "1".into(),
                model: "prov/text".into(),
                // 委派目标的显式名单与 channel 面求交:目标工具也要在上限内。
                tools: Some(vec![
                    "main_tool".into(),
                    "child_tool".into(),
                    "child2_tool".into(),
                ]),
                delegation: delegation.clone(),
                ..Default::default()
            }
            .into(),
            WorkflowChannel {
                configuration: None,
                configuration_declaration: Default::default(),
                knowledge: Default::default(),
                name: "flow".into(),
                version: "1".into(),
                configurations: vec![
                    config("left", &["left_tool"]),
                    config("right", &["right_tool"]),
                ],
                progress: None,
                initial: Arc::new(|_| panic!("initial must not run")),
                advance: Arc::new(|_, _| panic!("advance must not run")),
                read_output: None,
                max_model_calls: None,
                max_tool_calls: None,
                max_concurrent_tools: None,
                delegation,
                timeout_ms: None,
            }
            .into(),
            LoopChannel {
                configuration: None,
                configuration_declaration: Default::default(),
                knowledge: Default::default(),
                name: "loop".into(),
                version: "1".into(),
                interval_ms: 1000,
                configurations: vec![
                    config("left", &["left_tool"]),
                    config("right", &["right_tool"]),
                ],
                progress: None,
                initial: Arc::new(|_| panic!("initial must not run")),
                advance: Arc::new(|_, _| panic!("advance must not run")),
                read_output: None,
                timeout_ms: None,
                max_model_calls: None,
                max_tool_calls: None,
                max_concurrent_tools: None,
                delegation: None,
            }
            .into(),
        ]
    }

    fn server(
        path: &std::path::Path,
        channels: Vec<Channel>,
        tools: Vec<ToolDefinition>,
    ) -> AgentServer {
        AgentServer::create(ServerOptions {
            data_dir: path.into(),
            channels,
            mcp_sources: Vec::new(), registered_tools: tools,
            providers: vec![
                json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
                "auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]}),
            ],
            authorize: Arc::new(|access| {
                assert_eq!(access["action"], "create");
                Decision::Allow
            }),
            resolve_credential: Arc::new(|_, _| panic!("credential must not run")),
            protocol: Some(Arc::new(NoModel)),
        })
        .unwrap()
    }

    fn saved(path: &std::path::Path) -> BTreeMap<String, Value> {
        // This is an internal persistence assertion, not a public Journal consumer.
        let bytes = std::fs::read(path).unwrap();
        let lines: Vec<_> = bytes
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .collect();
        assert_eq!(
            lines.len(),
            1,
            "initialization must be one real Journal batch"
        );
        let row: Value = serde_json::from_slice(lines[0]).unwrap();
        assert_eq!(row["seq"], 1);
        row["changes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|change| {
                (
                    change["id"].as_str().unwrap().into(),
                    change["value"].clone(),
                )
            })
            .collect()
    }

    #[tokio::test]
    async fn real_initialization_saves_selected_surfaces_for_all_four_kinds_and_cold_open_preserves_them()
     {
        let directory = tempfile::tempdir().unwrap();
        let names = [
            "main_tool",
            "left_tool",
            "right_tool",
            "child_tool",
            "child2_tool",
            "unused",
        ];
        let tools = names
            .iter()
            .map(|name| tool(name, &format!("original:{name}")))
            .collect();
        let owner = server(directory.path(), channels(), tools);
        let id = uuid::Uuid::new_v4().to_string();
        let principal = json!({"namespace":"test","id":"owner"});
        let mut before = Vec::new();
        for (kind, expected) in [
            ("gen", vec![]),
            ("chat", vec!["main_tool", "child_tool", "child2_tool"]),
            (
                "flow",
                vec!["left_tool", "right_tool", "child_tool", "child2_tool"],
            ),
            ("loop", vec!["left_tool", "right_tool"]),
        ] {
            owner
                .create_session(kind, &id, principal.clone(), None)
                .await
                .unwrap();
            let path = directory.path().join(kind).join(format!("{id}.jsonl"));
            let records = saved(&path);
            for name in &expected {
                assert_eq!(
                    tool_sources(&records, name).unwrap(),
                    Some(vec![format!("original:{name}")])
                );
            }
            assert_eq!(
                records["session"]["toolSources"].as_object().unwrap().len(),
                6 + expected.len()
            );
            assert_eq!(tool_sources(&records, "unused").unwrap(), None);
            for name in [
                "end",
                "read_artifact",
                "conversation_create",
                "conversation_observe",
                "conversation_cancel",
                "conversation_message",
            ] {
                assert_eq!(tool_sources(&records, name).unwrap(), Some(vec![]));
            }
            before.push((kind, path.clone(), std::fs::read(&path).unwrap()));
        }
        owner.close().await;
        let mut redeployed = channels();
        // Remove the original main tool entirely; retain other names with changed sources.
        if let Channel::Interactive(chat) = &mut redeployed[1] {
            chat.tools = None;
        }
        let tools = names
            .iter()
            .filter(|name| **name != "main_tool")
            .map(|name| tool(name, "changed"))
            .collect();
        let owner = server(directory.path(), redeployed, tools);
        for (kind, path, bytes) in before {
            owner
                .create_session(kind, &id, principal.clone(), None)
                .await
                .unwrap();
            assert_eq!(
                std::fs::read(&path).unwrap(),
                bytes,
                "cold open must neither replace nor supplement sources"
            );
            let records = saved(&path);
            if kind == "chat" {
                assert_eq!(
                    tool_sources(&records, "main_tool").unwrap(),
                    Some(vec!["original:main_tool".into()])
                );
                assert_eq!(
                    tool_sources(&records, "child_tool").unwrap(),
                    Some(vec!["original:child_tool".into()])
                );
            }
        }
        owner.close().await;
    }

    #[tokio::test]
    async fn oversized_original_sources_reject_the_whole_initial_batch_and_allow_a_smaller_retry() {
        let directory = tempfile::tempdir().unwrap();
        let chat = || {
            InteractiveChannel {
                name: "chat".into(),
                version: "1".into(),
                model: "prov/text".into(),
                tools: Some(vec!["main_tool".into()]),
                ..Default::default()
            }
            .into()
        };
        let owner = server(
            directory.path(),
            vec![chat()],
            vec![tool("main_tool", &"x".repeat(1024 * 1024))],
        );
        let id = uuid::Uuid::new_v4().to_string();
        let principal = json!({"namespace":"test","id":"owner"});
        let path = directory.path().join("chat").join(format!("{id}.jsonl"));
        let error = owner
            .create_session("chat", &id, principal.clone(), None)
            .await
            .err()
            .unwrap();
        assert_eq!(
            (error.code.as_str(), error.status),
            ("record-too-large", 413)
        );
        assert!(std::fs::read(&path).unwrap().is_empty());
        // A repeated create must fail again: no live Session was adopted on rejection.
        assert_eq!(
            owner
                .create_session("chat", &id, principal.clone(), None)
                .await
                .err()
                .unwrap()
                .code,
            "record-too-large"
        );
        assert!(std::fs::read(&path).unwrap().is_empty());
        owner.close().await;
        let owner = server(
            directory.path(),
            vec![chat()],
            vec![tool("main_tool", "small")],
        );
        owner
            .create_session("chat", &id, principal, None)
            .await
            .unwrap();
        assert_eq!(
            tool_sources(&saved(&path), "main_tool").unwrap(),
            Some(vec!["small".into()])
        );
        owner.close().await;
    }

    #[tokio::test]
    async fn cold_open_of_a_legacy_session_does_not_backfill_sources() {
        let directory = tempfile::tempdir().unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        let principal = json!({"namespace":"test","id":"owner"});
        let path = directory.path().join("gen").join(format!("{id}.jsonl"));
        let mut journal = crate::storage::Journal::open(&path).unwrap();
        journal
            .append(&[json!({"id":"session","value":{
            "sessionId":id,"channel":"gen","kind":"generation","owner":principal,
            "createdAt":"2026-01-01T00:00:00.000Z"}})])
            .unwrap();
        journal.close();
        let before = std::fs::read(&path).unwrap();
        let owner = server(
            directory.path(),
            channels(),
            [
                "main_tool",
                "left_tool",
                "right_tool",
                "child_tool",
                "child2_tool",
            ]
            .iter()
            .map(|name| tool(name, "current"))
            .collect(),
        );
        owner
            .create_session("gen", &id, principal, None)
            .await
            .unwrap();
        let error = tool_sources(&saved(&path), "end").unwrap_err();
        assert_eq!(
            (error.code.as_str(), error.status),
            ("authorization-unavailable", 503)
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
        owner.close().await;
    }

    fn records(session: Value) -> BTreeMap<String, Value> {
        BTreeMap::from([("session".into(), session)])
    }

    #[test]
    fn distinguishes_absent_unknown_empty_and_returns_an_isolated_copy() {
        let saved = records(json!({"toolSources":{"search":["b","a"],"end":[]}}));
        assert_eq!(tool_sources(&saved, "unknown").unwrap(), None);
        assert_eq!(tool_sources(&saved, "end").unwrap(), Some(vec![]));
        let mut copy = tool_sources(&saved, "search").unwrap().unwrap();
        assert_eq!(copy, vec!["b", "a"]);
        copy[0] = "changed".into();
        assert_eq!(
            tool_sources(&saved, "search").unwrap(),
            Some(vec!["b".into(), "a".into()])
        );
        let error = tool_sources(&records(json!({})), "search").unwrap_err();
        assert_eq!(
            (error.code.as_str(), error.status),
            ("authorization-unavailable", 503)
        );
    }

    #[test]
    fn optional_call_sources_stay_absent_empty_or_an_isolated_copy() {
        assert_eq!(call_sources(&json!({"callRef": "ref"})).unwrap(), None);
        assert_eq!(call_sources(&json!({"sources": []})).unwrap(), Some(vec![]));
        let mut copy = call_sources(&json!({"sources": ["doc:a", "doc:b"]}))
            .unwrap()
            .unwrap();
        assert_eq!(copy, vec!["doc:a", "doc:b"]);
        copy[0] = "changed".into();
        assert_eq!(
            call_sources(&json!({"sources": ["doc:a"]})).unwrap(),
            Some(vec!["doc:a".into()])
        );
        for bad in [
            json!(null),
            json!([]),
            json!({"sources": null}),
            json!({"sources": "doc:a"}),
            json!({"sources": ["doc:a", "doc:a"]}),
            json!({"sources": [""]}),
            json!({"sources": [1]}),
        ] {
            assert_eq!(
                call_sources(&bad).unwrap_err().code,
                "corrupt-session",
                "{bad}"
            );
        }
    }

    #[test]
    fn validates_the_entire_map_even_for_unknown_or_other_valid_names() {
        for bad in [
            json!(null),
            json!([]),
            json!({"bad name":[]}),
            json!({"é":[]}),
            json!({"_bad":[]}),
            json!({"x":null}),
            json!({"x":[""]}),
            json!({"x":["a","a"]}),
            json!({"x":[1]}),
            json!({"x".repeat(65):[]}),
        ] {
            let saved = records(json!({"toolSources":bad}));
            for name in ["unknown", "x"] {
                let error = tool_sources(&saved, name).unwrap_err();
                assert_eq!(
                    (error.code.as_str(), error.status),
                    ("corrupt-session", 503)
                );
            }
        }
        for saved in [BTreeMap::new(), records(json!(null)), records(json!([]))] {
            assert_eq!(
                tool_sources(&saved, "x").unwrap_err().code,
                "corrupt-session"
            );
        }
        let saved = records(json!({"toolSources":{"good":[],"other":[false]}}));
        assert_eq!(
            tool_sources(&saved, "good").unwrap_err().code,
            "corrupt-session"
        );
    }
}
