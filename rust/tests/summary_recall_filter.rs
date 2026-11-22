//! 召回第 3 段：版本化摘要过滤与派生材料传播（Tier 2/3 真实入口验收）。
//!
//! 覆盖：
//! - 混合批（系统 recall + 普通工具 + 独立正文）滚动再压缩：去掉系统 recall 声明与回执，
//!   保留普通配对与正文，物理 span `[from, to)` 不变，`summaryMaterialVersion = 1` 不入出向协议；
//! - 旧摘要（无 `summaryMaterialVersion`）按未过滤正文精确重放，版本与正文矛盾或未知版本判 `corrupt-session`；
//! - 撤销未引用召回候选后，实时与冷开的 `messages`、`tool_facts`、`read_tool_value` 均 `forbidden` 且零采样；
//! - 委派子对话中转（`send`）复核全部召回候选（含未引用项），撤权后拒发 `conversation-forbidden` 零投递；
//! - 仅当前输入预选的技能展开 `SKILL.md` 正文，辅助合成与中转携带的 `skill:` 标签不自动注入正文。

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Channel, Decision, Delegation, Error, InteractiveChannel, MessageQuery,
    ModelStream, Protocol, RecallDeclaration, Replay, ResolveCredential, ServerOptions, Session,
    ToolDefinition, ToolFactsQuery, ToolValueQuery, WorkflowConfiguration,
    define_interactive_channel, define_tool,
};

const WAIT: Duration = Duration::from_secs(10);

fn short_summary() -> String {
    [
        "任务与约束",
        "事实与证据",
        "已完成动作",
        "未决问题",
        "当时的工作位置",
    ]
    .map(|heading| format!("{heading}\n无记录"))
    .join("\n")
}

fn principal() -> Value {
    json!({"namespace": "test", "id": "alice"})
}

fn provider(context_tokens: u64) -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": context_tokens, "maxOutputTokens": 200}],
    })
}

fn is_summary(request: &Value) -> bool {
    request["payload"]["messages"]
        .as_array()
        .is_some_and(|messages| {
            messages.iter().any(|message| {
                message["role"] == "user"
                    && message["content"]
                        .as_str()
                        .is_some_and(|text| text.starts_with("Historical source only"))
            })
        })
}

fn is_recall_synthesis(request: &Value) -> bool {
    request["payload"]["messages"]
        .as_array()
        .is_some_and(|messages| {
            messages.iter().any(|message| {
                message["role"] == "system"
                    && message["content"]
                        .as_str()
                        .is_some_and(|text| text.starts_with("You synthesize"))
            })
        })
}

fn has_system_recall_tool(request: &Value) -> bool {
    request["payload"]["tools"].as_array().is_some_and(|tools| {
        tools.iter().any(|tool| {
            tool["name"] == "recall"
                && tool["description"]
                    .as_str()
                    .is_some_and(|d| d.contains("查询已压缩掉的事实"))
        })
    })
}

fn text_result(value: &str) -> Value {
    json!({"type": "result", "text": value, "stop": "stop"})
}

fn call_result(name: &str, args: &Value, id: &str) -> Value {
    json!({
        "type": "result",
        "text": "",
        "stop": "tools",
        "toolCalls": [{"id": id, "name": name, "arguments": args.to_string()}],
    })
}

fn summary_payload(content: &str) -> Value {
    let (_, rest) = content.split_once('\n').expect("summary header newline");
    serde_json::from_str(rest).expect("valid summary JSON payload")
}

struct Drive {
    answer: Arc<dyn Fn(&Value) -> Value + Send + Sync>,
    requests: Mutex<Vec<Value>>,
}

impl Drive {
    fn new(answer: impl Fn(&Value) -> Value + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            answer: Arc::new(answer),
            requests: Mutex::new(Vec::new()),
        })
    }

    fn recorded(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }
}

#[async_trait]
impl Protocol for Drive {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.requests.lock().unwrap().push(request.clone());
        let event = (self.answer)(&request);
        Ok(Box::pin(futures_util::stream::iter([Ok(event)])))
    }
}

struct PanicProtocol;

#[async_trait]
impl Protocol for PanicProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        panic!("cold open must not sample the model");
    }
}

fn journal_path(data_dir: &Path, channel: &str, session_id: &str) -> std::path::PathBuf {
    data_dir.join(channel).join(format!("{session_id}.jsonl"))
}

fn journal_rows(data_dir: &Path, channel: &str, session_id: &str) -> Vec<Value> {
    let raw = std::fs::read_to_string(journal_path(data_dir, channel, session_id)).unwrap();
    raw.lines()
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn write_journal_rows(data_dir: &Path, channel: &str, session_id: &str, rows: &[Value]) {
    let content: String = rows.iter().map(|row| format!("{row}\n")).collect();
    std::fs::write(journal_path(data_dir, channel, session_id), content).unwrap();
}

fn journal_records(data_dir: &Path, channel: &str, session_id: &str) -> BTreeMap<String, Value> {
    let mut records = BTreeMap::new();
    for row in journal_rows(data_dir, channel, session_id) {
        for change in row["changes"].as_array().unwrap() {
            records.insert(
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            );
        }
    }
    records
}

fn records_until(
    data_dir: &Path,
    channel: &str,
    session_id: &str,
    until_seq: u64,
) -> BTreeMap<String, Value> {
    let mut records = BTreeMap::new();
    for row in journal_rows(data_dir, channel, session_id) {
        if row["seq"].as_u64().unwrap() > until_seq {
            break;
        }
        for change in row["changes"].as_array().unwrap() {
            records.insert(
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            );
        }
    }
    records
}

fn make_fetch_tool(handler: impl Fn(&Value) -> String + Send + Sync + 'static) -> ToolDefinition {
    let handler = Arc::new(handler);
    define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch material.".into(),
        parameters: json!({
            "type": "object",
            "properties": {"q": {"type": "string"}},
            "required": ["q"]
        }),
        parse: None,
        sources: vec!["vault".into()],
        replay: Replay::Safe,
        execute: Arc::new(move |context: Value| {
            let text = handler(&context["arguments"]);
            Box::pin(async move { Ok(json!(text)) })
        }),
        to_model: Some(Arc::new(|value| {
            Ok(value.as_str().unwrap_or_default().to_owned())
        })),
    })
    .unwrap()
}

fn make_server(
    data_dir: &Path,
    protocol: Arc<dyn Protocol>,
    recall: Option<RecallDeclaration>,
    authorize: Authorize,
    fetch: ToolDefinition,
) -> AgentServer {
    let channel: Channel = define_interactive_channel(InteractiveChannel {
        name: "interactive".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        tools: Some(vec!["fetch".into()]),
        recall,
        ..Default::default()
    })
    .unwrap()
    .into();
    let resolve: ResolveCredential = Arc::new(|_, _| Ok("secret".into()));
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel],
        providers: vec![provider(6000)],
        registered_tools: vec![fetch],
        mcp_sources: Vec::new(),
        authorize,
        resolve_credential: resolve,
        protocol: Some(protocol),
    })
    .unwrap()
}

fn build_mixed_rolling_protocol() -> Arc<Drive> {
    let phase = Arc::new(Mutex::new("seed"));
    let reply = "a".repeat(12000);
    Drive::new(move |request| {
        if is_summary(request) {
            return text_result(&short_summary());
        }
        let messages = request["payload"]["messages"].as_array().unwrap();
        if has_system_recall_tool(request) {
            let recalled = messages.iter().any(|m| {
                m["role"] == "tool"
                    && m["content"]
                        .as_str()
                        .is_some_and(|c| c.contains("\"evidence\""))
            });
            let mut guard = phase.lock().unwrap();
            if !recalled && *guard == "mixed" {
                *guard = "after";
                return json!({
                    "type": "result",
                    "text": "mixed-body",
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "prov-recall", "name": "recall", "arguments": "{\"query\":\"seed\"}"},
                        {"id": "prov-fetch", "name": "fetch", "arguments": "{\"q\":\"keep\"}"}
                    ]
                });
            }
            return text_result("settled");
        }
        let mut guard = phase.lock().unwrap();
        if *guard == "seed" && !messages.iter().any(|m| m["role"] == "tool") {
            return call_result("fetch", &json!({"q": "seed"}), "prov-seed");
        }
        if *guard == "seed" {
            *guard = "mixed";
            return text_result(&reply);
        }
        text_result("tail")
    })
}

async fn run_mixed_rolling_session(
    data_dir: &Path,
    session_id: &str,
) -> (AgentServer, Arc<Session>, Arc<Drive>) {
    let protocol = build_mixed_rolling_protocol();
    let fetch = make_fetch_tool(|args| {
        if args["q"] == "keep" {
            "kept-receipt".into()
        } else {
            "seed-receipt".into()
        }
    });
    let server = make_server(
        data_dir,
        protocol.clone(),
        None,
        Arc::new(|_| Decision::Allow),
        fetch,
    );
    let session = server
        .create_session("interactive", session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    assert_eq!(
        tokio::time::timeout(
            WAIT,
            session.submit("r2", &"u".repeat(6000)).unwrap().wait(),
        )
        .await
        .unwrap()["status"],
        "completed"
    );
    let third = tokio::time::timeout(
        WAIT,
        session.submit("r3", &"u".repeat(10000)).unwrap().wait(),
    )
    .await
    .unwrap();
    assert!(
        third["status"] == "completed"
            || (third["status"] == "failed" && third["code"] == "context-budget"),
        "unexpected r3 outcome: {third}"
    );
    (server, session, protocol)
}

#[tokio::test]
async fn later_rolling_summary_drops_system_recall_pair_keeps_ordinary_pair_and_preserves_span() {
    let dir = tempfile::tempdir().unwrap();
    let session_id = uuid::Uuid::new_v4().to_string();
    let (server, _session, protocol) = run_mixed_rolling_session(dir.path(), &session_id).await;
    server.close().await;

    let records = journal_records(dir.path(), "interactive", &session_id);
    let summaries: Vec<(&String, &Value)> = records
        .iter()
        .filter(|(k, v)| k.starts_with("request:") && v["purpose"] == "summary")
        .collect();
    assert!(
        summaries.len() >= 2,
        "expected a rolling summary, saw {}",
        summaries.len()
    );
    for (_, summary) in &summaries {
        assert_eq!(summary["summaryMaterialVersion"], 1);
    }

    // Outbound protocol payloads must never leak `summaryMaterialVersion`.
    for sent in protocol.recorded() {
        assert!(
            sent["payload"].get("summaryMaterialVersion").is_none(),
            "summaryMaterialVersion leaked to outbound payload: {sent}"
        );
        for msg in sent["payload"]["messages"].as_array().unwrap() {
            if msg["role"] == "user" {
                assert!(
                    !msg["content"]
                        .as_str()
                        .unwrap_or_default()
                        .contains("summaryMaterialVersion")
                );
            }
        }
    }

    let filtered = summaries
        .iter()
        .map(|(_, s)| summary_payload(s["messages"][1]["content"].as_str().unwrap()))
        .find(|body| {
            let msgs = body["messages"].as_array().unwrap();
            msgs.iter()
                .any(|m| m["role"] == "tool" && m["content"] == "kept-receipt")
                && msgs
                    .iter()
                    .any(|m| m["role"] == "assistant" && m.to_string().contains("mixed-body"))
        })
        .expect("rolling summary covering mixed batch");
    let filtered_msgs = filtered["messages"].as_array().unwrap();
    assert!(!json!(filtered_msgs).to_string().contains("prov-recall"));
    assert!(
        !filtered_msgs
            .iter()
            .any(|m| m["role"] == "tool" && m["name"] == "recall")
    );
    assert!(
        filtered_msgs
            .iter()
            .any(|m| m["role"] == "tool" && m["content"] == "kept-receipt")
    );

    // The physical compaction span still covers both the recall receipt and the ordinary receipt.
    let main_cid = records["conversation:main"]["conversationId"]
        .as_str()
        .unwrap();
    let prefix = format!("message:{main_cid}:");
    let all_messages: Vec<&Value> = records
        .iter()
        .filter(|(k, _)| k.starts_with(&prefix))
        .map(|(_, v)| v)
        .collect();
    let has_covering_span = records
        .iter()
        .filter(|(k, _)| k.starts_with("compaction:"))
        .any(|(_, span)| {
            let from = span["from"].as_u64().unwrap();
            let to = span["to"].as_u64().unwrap();
            let covered: Vec<&&Value> = all_messages
                .iter()
                .filter(|m| {
                    let idx = m["index"].as_u64().unwrap();
                    idx >= from && idx < to
                })
                .collect();
            covered
                .iter()
                .any(|m| m["role"] == "tool" && m["name"] == "recall")
                && covered
                    .iter()
                    .any(|m| m["role"] == "tool" && m["content"] == "kept-receipt")
        });
    assert!(
        has_covering_span,
        "physical span must still cover the system recall receipt"
    );
}

#[tokio::test]
async fn summary_without_version_replays_unfiltered_body_and_mismatched_version_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let session_id = uuid::Uuid::new_v4().to_string();
    let (server, session, _) = run_mixed_rolling_session(dir.path(), &session_id).await;

    let records = journal_records(dir.path(), "interactive", &session_id);
    let (summary_key, frozen) = records
        .iter()
        .find(|(k, v)| {
            k.starts_with("request:")
                && v["purpose"] == "summary"
                && v["messages"][1]["content"]
                    .as_str()
                    .is_some_and(|c| c.contains("mixed-body"))
        })
        .expect("stored mixed summary");
    let summary_ref = summary_key.strip_prefix("request:").unwrap().to_owned();
    let frozen = frozen.clone();

    // Baseline: original version 1 summary response is readable.
    assert!(
        !session.response(&summary_ref).unwrap()["text"]
            .as_str()
            .unwrap()
            .is_empty()
    );
    server.close().await;

    let open_cold = || async {
        let server = make_server(
            dir.path(),
            Arc::new(PanicProtocol),
            None,
            Arc::new(|_| Decision::Allow),
            make_fetch_tool(|_| "unused".into()),
        );
        let cold = server
            .open_session("interactive", &session_id, principal())
            .await
            .unwrap();
        (server, cold)
    };

    let original_rows = journal_rows(dir.path(), "interactive", &session_id);

    let replace_summary = |mutated: Value| {
        let mut rows = original_rows.clone();
        let mut replaced = false;
        for row in &mut rows {
            for change in row["changes"].as_array_mut().unwrap() {
                if change["id"] == summary_key.as_str() {
                    change["value"] = mutated.clone();
                    replaced = true;
                }
            }
        }
        assert!(replaced, "summary request row must exist");
        write_journal_rows(dir.path(), "interactive", &session_id, &rows);
    };

    // 1. Removing `summaryMaterialVersion` while keeping the filtered body is corrupt-session.
    let mut legacy_mismatch = frozen.clone();
    legacy_mismatch
        .as_object_mut()
        .unwrap()
        .remove("summaryMaterialVersion");
    replace_summary(legacy_mismatch.clone());
    let (s, cold) = open_cold().await;
    assert_eq!(
        cold.response(&summary_ref).unwrap_err().code,
        "corrupt-session"
    );
    s.close().await;

    // 2. Rebuilding the legacy unfiltered body (with no `summaryMaterialVersion`) replays cleanly.
    let span = records
        .iter()
        .find(|(k, v)| k.starts_with("compaction:") && v["summary"] == summary_ref)
        .unwrap()
        .1;
    let until_commit = frozen["historySource"]["untilCommit"].as_u64().unwrap();
    let cid = frozen["historySource"]["conversationId"].as_str().unwrap();
    let snapshot = records_until(dir.path(), "interactive", &session_id, until_commit);
    let msg_prefix = format!("message:{cid}:");
    let mut original_msgs: Vec<Value> = snapshot
        .iter()
        .filter(|(k, _)| k.starts_with(&msg_prefix))
        .map(|(_, v)| v.clone())
        .collect();
    original_msgs.sort_by_key(|m| m["index"].as_u64().unwrap());

    // Reconstruct the unfiltered rolling visible messages: adopted block from prior replacement + newly covered originals.
    let from = span["from"].as_u64().unwrap();
    let to = span["to"].as_u64().unwrap();
    let prev_compaction = snapshot
        .iter()
        .filter(|(k, v)| {
            k.starts_with("compaction:") && v["historyId"] == cid && v.get("replacement").is_some()
        })
        .max_by_key(|(_, v)| v["to"].as_u64().unwrap())
        .map(|(_, v)| v.clone())
        .expect("prior adoption in rolling snapshot");
    let prev_from = prev_compaction["from"].as_u64().unwrap();
    let prev_to = prev_compaction["to"].as_u64().unwrap();
    let prev_rep_ref = prev_compaction["replacement"].as_str().unwrap();
    let prev_rep = &snapshot[&format!("request:{prev_rep_ref}")];
    let prev_start = original_msgs
        .iter()
        .position(|m| m["index"].as_u64() == Some(prev_from))
        .unwrap();
    let adopted_block = prev_rep["messages"][prev_start].clone();

    let mut unfiltered_visible = vec![adopted_block];
    for m in &original_msgs {
        let idx = m["index"].as_u64().unwrap();
        if idx >= prev_to && idx < to && idx >= from {
            let mut copy = m.clone();
            if copy["role"] == "assistant" {
                if let Some(resp_ref) = copy.get("responseRef").and_then(Value::as_str)
                    && let Some(req) = snapshot.get(&format!("request:{resp_ref}"))
                    && let Some(blocks) = req.get("result").and_then(|r| r.get("blocks"))
                {
                    copy["blocks"] = blocks.clone();
                    copy.as_object_mut().unwrap().remove("content");
                } else if copy.get("blocks").is_some() {
                    copy.as_object_mut().unwrap().remove("content");
                }
            }
            unfiltered_visible.push(copy);
        }
    }
    let old_content = frozen["messages"][1]["content"].as_str().unwrap();
    let (header, _) = old_content.split_once('\n').unwrap();
    let references = summary_payload(old_content)["references"].clone();
    let mut legacy_valid = legacy_mismatch;
    legacy_valid["messages"][1]["content"] = json!(format!(
        "{header}\n{}",
        json!({"references": references, "messages": unfiltered_visible})
    ));
    replace_summary(legacy_valid.clone());
    let (s, cold) = open_cold().await;
    assert!(
        !cold.response(&summary_ref).unwrap()["text"]
            .as_str()
            .unwrap()
            .is_empty()
    );
    s.close().await;

    // 3. Stamping `summaryMaterialVersion = 1` onto that unfiltered body is corrupt-session.
    let mut version_mismatch = legacy_valid.clone();
    version_mismatch["summaryMaterialVersion"] = json!(1);
    replace_summary(version_mismatch);
    let (s, cold) = open_cold().await;
    assert_eq!(
        cold.response(&summary_ref).unwrap_err().code,
        "corrupt-session"
    );
    s.close().await;

    // 4. Unknown `summaryMaterialVersion = 2` is corrupt-session.
    let mut unknown_version = frozen.clone();
    unknown_version["summaryMaterialVersion"] = json!(2);
    replace_summary(unknown_version);
    let (s, cold) = open_cold().await;
    assert_eq!(
        cold.response(&summary_ref).unwrap_err().code,
        "corrupt-session"
    );
    s.close().await;

    // 5. Restoring the original version 1 summary succeeds again.
    replace_summary(frozen);
    let (s, cold) = open_cold().await;
    assert!(
        !cold.response(&summary_ref).unwrap()["text"]
            .as_str()
            .unwrap()
            .is_empty()
    );
    s.close().await;
}

#[tokio::test]
async fn revoking_uncited_recall_candidate_blocks_history_facts_value_and_cold_open() {
    let dir = tempfile::tempdir().unwrap();
    let session_id = uuid::Uuid::new_v4().to_string();
    let revoke = Arc::new(AtomicBool::new(false));
    let reply = "a".repeat(12000);
    let protocol = Drive::new(move |request| {
        if is_recall_synthesis(request) {
            let user = request["payload"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|m| m["role"] == "user")
                .unwrap();
            let content = user["content"].as_str().unwrap();
            assert!(!content.contains("SKILLBODY"));
            let (_, body) = content.split_once('\n').unwrap();
            let parsed: Value = serde_json::from_str(body).unwrap();
            let first_ref = parsed["candidates"][0]["ref"].as_str().unwrap();
            return text_result(
                &json!({
                    "status": "answered",
                    "answer": "cited only",
                    "citations": [first_ref]
                })
                .to_string(),
            );
        }
        if is_summary(request) {
            return text_result(&short_summary());
        }
        let messages = request["payload"]["messages"].as_array().unwrap();
        if has_system_recall_tool(request) {
            let has_synth = messages.iter().any(|m| {
                m["role"] == "tool"
                    && m["content"]
                        .as_str()
                        .is_some_and(|c| c.contains("\"synthesis\""))
            });
            if !has_synth {
                return call_result("recall", &json!({"query": "耗时"}), "prov-recall");
            }
            return text_result("done");
        }
        if !messages.iter().any(|m| m["role"] == "tool") {
            return call_result("fetch", &json!({"q": "cited"}), "p1");
        }
        if !messages.iter().any(|m| {
            m["role"] == "tool" && m["content"].as_str().is_some_and(|c| c.contains("uncited"))
        }) {
            return call_result("fetch", &json!({"q": "uncited"}), "p2");
        }
        if !messages
            .iter()
            .any(|m| m["role"] == "assistant" && m["content"] == reply)
        {
            return text_result(&reply);
        }
        text_result("tail")
    });

    let make_auth = |flag: Arc<AtomicBool>| -> Authorize {
        Arc::new(move |access| {
            if flag.load(Ordering::SeqCst)
                && access["action"] == "read"
                && access["tool"]["name"] == "fetch"
                && access["tool"]["arguments"]["q"] == "uncited"
            {
                return Decision::Deny;
            }
            Decision::Allow
        })
    };

    let fetch = make_fetch_tool(|args| {
        if args["q"] == "uncited" {
            "uncited 耗时5秒".into()
        } else {
            "cited 耗时17秒".into()
        }
    });
    let server = make_server(
        dir.path(),
        protocol,
        Some(RecallDeclaration { synthesis: true }),
        make_auth(revoke.clone()),
        fetch,
    );
    let session = server
        .create_session("interactive", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    assert_eq!(
        tokio::time::timeout(
            WAIT,
            session.submit("r2", &"u".repeat(6000)).unwrap().wait(),
        )
        .await
        .unwrap()["status"],
        "completed"
    );

    let records = journal_records(dir.path(), "interactive", &session_id);
    let main_cid = records["conversation:main"]["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    let recall_call = records
        .iter()
        .find(|(k, v)| k.starts_with("call:") && v["name"] == "recall")
        .unwrap()
        .1;
    let recall_call_ref = recall_call["callRef"].as_str().unwrap().to_owned();
    assert!(recall_call["recallRequestRef"].is_string());

    // Revoke ONLY the uncited candidate; live reads must all fail with `forbidden`.
    revoke.store(true, Ordering::SeqCst);
    assert_eq!(
        session.messages(MessageQuery::default()).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(
        session
            .tool_facts(ToolFactsQuery {
                request_id: "r2",
                conversation_id: Some(&main_cid),
                ..Default::default()
            })
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        session
            .read_tool_value(ToolValueQuery {
                request_id: "r2",
                call_ref: &recall_call_ref,
                field: "evidence",
                conversation_id: Some(&main_cid),
                ..Default::default()
            })
            .unwrap_err()
            .code,
        "forbidden"
    );
    server.close().await;

    // Cold open must also refuse all reads without sampling.
    let cold_server = make_server(
        dir.path(),
        Arc::new(PanicProtocol),
        Some(RecallDeclaration { synthesis: true }),
        make_auth(revoke),
        make_fetch_tool(|_| "unused".into()),
    );
    let cold = cold_server
        .open_session("interactive", &session_id, principal())
        .await
        .unwrap();
    assert_eq!(
        cold.messages(MessageQuery::default()).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(
        cold.read_tool_value(ToolValueQuery {
            request_id: "r2",
            call_ref: &recall_call_ref,
            field: "evidence",
            conversation_id: Some(&main_cid),
            ..Default::default()
        })
        .unwrap_err()
        .code,
        "forbidden"
    );
    cold_server.close().await;
}

struct WaitDrive {
    inner: Arc<Drive>,
    wait_for_main: Arc<tokio::sync::Notify>,
    ready: Arc<AtomicBool>,
}

#[async_trait]
impl Protocol for WaitDrive {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let messages = request["payload"]["messages"].as_array().unwrap();
        let is_child = messages.first().is_some_and(|m| {
            m["role"] == "system"
                && m["content"]
                    .as_str()
                    .is_some_and(|c| c.contains("Child researcher."))
        });
        let main_after_create = !is_child
            && !is_summary(&request)
            && !is_recall_synthesis(&request)
            && messages.iter().any(|m| {
                m["role"] == "tool"
                    && m["content"]
                        .as_str()
                        .is_some_and(|c| c.contains("conversationId"))
            });
        if main_after_create {
            if !self.ready.load(Ordering::SeqCst) {
                let _ = tokio::time::timeout(Duration::from_secs(6), self.wait_for_main.notified())
                    .await;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        self.inner.stream(request).await
    }
}

#[tokio::test]
async fn revoking_uncited_recall_candidate_blocks_delegated_send_relay_with_zero_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let session_id = uuid::Uuid::new_v4().to_string();
    let revoke = Arc::new(AtomicBool::new(false));
    let revoke_in_proto = revoke.clone();
    let send_refused = Arc::new(AtomicBool::new(false));
    let send_refused_in_auth = send_refused.clone();
    let notify_main = Arc::new(tokio::sync::Notify::new());
    let notify_in_auth = notify_main.clone();
    let parent_cid_slot: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let parent_cid_proto = parent_cid_slot.clone();
    let child_stage = Arc::new(AtomicUsize::new(0));

    let drive = Drive::new(move |request| {
        if is_recall_synthesis(request) {
            let user = request["payload"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|m| m["role"] == "user")
                .unwrap();
            let (_, body) = user["content"].as_str().unwrap().split_once('\n').unwrap();
            let parsed: Value = serde_json::from_str(body).unwrap();
            let first_ref = parsed["candidates"][0]["ref"].as_str().unwrap();
            return text_result(
                &json!({
                    "status": "answered",
                    "answer": "cited only",
                    "citations": [first_ref]
                })
                .to_string(),
            );
        }
        if is_summary(request) {
            return text_result(&short_summary());
        }
        let messages = request["payload"]["messages"].as_array().unwrap();
        let is_child = messages.first().is_some_and(|m| {
            m["role"] == "system"
                && m["content"]
                    .as_str()
                    .is_some_and(|c| c.contains("Child researcher."))
        });
        if !is_child {
            let has_create = messages.iter().any(|m| {
                m["role"] == "tool"
                    && m["content"]
                        .as_str()
                        .is_some_and(|c| c.contains("conversationId"))
            });
            if !has_create {
                return call_result(
                    "conversation_create",
                    &json!({"key": "sub", "target": "worker", "material": "investigate"}),
                    "c-create",
                );
            }
            return text_result("main-done");
        }

        // Child conversation: fetch cited + uncited -> pad to force compaction -> recall -> revoke uncited -> send to parent.
        if has_system_recall_tool(request) {
            let has_synth = messages.iter().any(|m| {
                m["role"] == "tool"
                    && m["content"]
                        .as_str()
                        .is_some_and(|c| c.contains("\"synthesis\""))
            });
            if !has_synth {
                return call_result("recall", &json!({"query": "耗时"}), "ch-recall");
            }
            let has_send_error = messages.iter().any(|m| {
                m["role"] == "tool"
                    && m["content"]
                        .as_str()
                        .is_some_and(|c| c.contains("conversation-forbidden"))
            });
            if !has_send_error {
                // Revoke the uncited candidate right before the child attempts to relay via `send`.
                revoke_in_proto.store(true, Ordering::SeqCst);
                let target_cid = parent_cid_proto.lock().unwrap().clone().unwrap();
                return call_result(
                    "conversation_message",
                    &json!({"mode": "send", "conversationId": target_cid, "content": "relayed finding"}),
                    "ch-send",
                );
            }
            return call_result("end", &json!({"answer": "child-done"}), "ch-end");
        }

        let step = child_stage.fetch_add(1, Ordering::SeqCst);
        match step {
            0 => call_result("fetch", &json!({"q": "cited"}), "ch-f1"),
            1 => call_result("fetch", &json!({"q": "uncited"}), "ch-f2"),
            2 => json!({
                "type": "result",
                "text": "a".repeat(12000),
                "stop": "tools",
                "toolCalls": [{"id": "ch-f3", "name": "fetch", "arguments": "{\"q\":\"pad1\"}"}],
            }),
            3 => json!({
                "type": "result",
                "text": "b".repeat(5400),
                "stop": "tools",
                "toolCalls": [{"id": "ch-f4", "name": "fetch", "arguments": "{\"q\":\"pad2\"}"}],
            }),
            _ => call_result("end", &json!({"answer": "fallback"}), "ch-end-fallback"),
        }
    });
    let protocol: Arc<dyn Protocol> = Arc::new(WaitDrive {
        inner: drive,
        wait_for_main: notify_main,
        ready: send_refused,
    });

    let fetch = make_fetch_tool(|args| match args["q"].as_str().unwrap_or_default() {
        "cited" => "cited 耗时17秒".into(),
        "uncited" => "uncited 耗时5秒".into(),
        other => format!("pad-{other}"),
    });
    let channel: Channel = define_interactive_channel(InteractiveChannel {
        name: "interactive".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Main coordinator.".into(),
        tools: Some(vec!["fetch".into()]),
        recall: Some(RecallDeclaration { synthesis: true }),
        delegation: Some(Delegation {
            max_generation: 2,
            max_children: 2,
            targets: vec![WorkflowConfiguration {
                name: "worker".into(),
                model: "prov/text".into(),
                instructions: "Child researcher.".into(),
                tools: Some(vec!["fetch".into()]),
                end: Some(json!({
                    "type": "object",
                    "properties": {"answer": {"type": "string"}},
                    "required": ["answer"]
                })),
                ..Default::default()
            }],
        }),
        ..Default::default()
    })
    .unwrap()
    .into();

    let revoke_auth = revoke.clone();
    let server = AgentServer::create(ServerOptions {
        data_dir: dir.path().to_path_buf(),
        channels: vec![channel],
        providers: vec![provider(6000)],
        registered_tools: vec![fetch],
        mcp_sources: Vec::new(),
        authorize: Arc::new(move |access| {
            if revoke_auth.load(Ordering::SeqCst)
                && access["action"] == "read"
                && access["tool"]["name"] == "fetch"
                && access["tool"]["arguments"]["q"] == "uncited"
            {
                send_refused_in_auth.store(true, Ordering::SeqCst);
                notify_in_auth.notify_one();
                return Decision::Deny;
            }
            Decision::Allow
        }),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    })
    .unwrap();

    let session = server
        .create_session("interactive", &session_id, principal(), None)
        .await
        .unwrap();
    let init_records = journal_records(dir.path(), "interactive", &session_id);
    let main_cid = init_records["conversation:main"]["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    *parent_cid_slot.lock().unwrap() = Some(main_cid);

    let outcome = tokio::time::timeout(WAIT, session.submit("r1", "start").unwrap().wait())
        .await
        .unwrap();
    server.close().await;
    let records = journal_records(dir.path(), "interactive", &session_id);
    assert_eq!(
        outcome["status"],
        "completed",
        "outcome: {outcome}; calls={:#?}",
        records
            .iter()
            .filter(|(k, _)| k.starts_with("call:")
                || k.starts_with("conversation:")
                || k.starts_with("inbox:"))
            .collect::<Vec<_>>()
    );
    // Child ran synthesized recall, then its send relay failed with `conversation-forbidden` and wrote zero inbox records.
    let send_call = records
        .iter()
        .find(|(k, v)| k.starts_with("call:") && v["name"] == "conversation_message")
        .unwrap_or_else(|| {
            let calls: Vec<_> = records
                .iter()
                .filter(|(k, _)| k.starts_with("call:") || k.starts_with("conversation:"))
                .collect();
            panic!("missing child send call; calls={calls:#?}");
        })
        .1;
    assert_eq!(send_call["status"], "failed");
    assert_eq!(send_call["error"]["code"], "conversation-forbidden");
    let recall_call = records
        .iter()
        .find(|(k, v)| k.starts_with("call:") && v["name"] == "recall")
        .expect("child recall call")
        .1;
    assert_eq!(recall_call["status"], "succeeded");
    assert!(recall_call["recallRequestRef"].is_string());
    let inbox_entries: Vec<_> = records.keys().filter(|k| k.starts_with("inbox:")).collect();
    assert!(
        inbox_entries.is_empty(),
        "revoked uncited recall candidate must block relay with zero inbox delivery"
    );
}

#[tokio::test]
async fn only_preselected_skill_expands_body_while_synthesis_and_unselected_keep_bodies_out() {
    let dir = tempfile::tempdir().unwrap();
    let skill_root = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(skill_root.path().join("doc")).unwrap();
    std::fs::create_dir_all(skill_root.path().join("secret")).unwrap();
    std::fs::write(
        skill_root.path().join("doc").join("SKILL.md"),
        "---\nname: doc\ndescription: Doc skill\n---\nSKILLBODY_DOC",
    )
    .unwrap();
    std::fs::write(
        skill_root.path().join("secret").join("SKILL.md"),
        "---\nname: secret\ndescription: Secret skill\n---\nSKILLBODY_SECRET",
    )
    .unwrap();

    let session_id = uuid::Uuid::new_v4().to_string();
    let reply = "a".repeat(12000);
    let protocol = Drive::new(move |request| {
        if is_recall_synthesis(request) {
            let user = request["payload"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|m| m["role"] == "user")
                .unwrap();
            let (_, body) = user["content"].as_str().unwrap().split_once('\n').unwrap();
            let parsed: Value = serde_json::from_str(body).unwrap();
            let first_ref = parsed["candidates"][0]["ref"].as_str().unwrap();
            return text_result(
                &json!({
                    "status": "answered",
                    "answer": "from history",
                    "citations": [first_ref]
                })
                .to_string(),
            );
        }
        if is_summary(request) {
            return text_result(&short_summary());
        }
        let messages = request["payload"]["messages"].as_array().unwrap();
        if has_system_recall_tool(request) {
            let has_synth = messages.iter().any(|m| {
                m["role"] == "tool"
                    && m["content"]
                        .as_str()
                        .is_some_and(|c| c.contains("\"synthesis\""))
            });
            if !has_synth {
                return call_result("recall", &json!({"query": "秘密结论"}), "p-recall");
            }
            return text_result("recalled-ok");
        }
        if !messages.iter().any(|m| {
            m["role"] == "assistant"
                && m["content"]
                    .as_str()
                    .is_some_and(|c| c.contains("秘密结论"))
        }) {
            return text_result(&format!("秘密结论 {reply}"));
        }
        text_result("plain-ok")
    });

    let channel: Channel = define_interactive_channel(InteractiveChannel {
        name: "interactive".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        recall: Some(RecallDeclaration { synthesis: true }),
        configuration: Some(json!({
            "knowledge": {
                "directory": skill_root.path().to_str().unwrap(),
                "ids": ["doc", "secret"]
            }
        })),
        ..Default::default()
    })
    .unwrap()
    .into();

    let server = AgentServer::create(ServerOptions {
        data_dir: dir.path().to_path_buf(),
        channels: vec![channel],
        providers: vec![provider(6000)],
        registered_tools: Vec::new(),
        mcp_sources: Vec::new(),
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol.clone()),
    })
    .unwrap();

    let session = server
        .create_session("interactive", &session_id, principal(), None)
        .await
        .unwrap();
    let branch_id = session.view().unwrap()["branch"]["branchId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Turn 1 preselects ONLY `secret`, producing a compacted assistant answer backed by `skill:secret`.
    session
        .configure(&json!({"knowledge": ["secret"]}), Some(&branch_id))
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );

    // Turn 2 switches preselection to ONLY `doc`, compacts turn 1, and triggers synthesized recall.
    session
        .configure(&json!({"knowledge": ["doc"]}), Some(&branch_id))
        .unwrap();
    assert_eq!(
        tokio::time::timeout(
            WAIT,
            session.submit("r2", &"u".repeat(6000)).unwrap().wait(),
        )
        .await
        .unwrap()["status"],
        "completed"
    );

    let sent = protocol.recorded();
    let synth_reqs: Vec<&Value> = sent.iter().filter(|r| is_recall_synthesis(r)).collect();
    assert_eq!(synth_reqs.len(), 1);
    let synth_body = json!(synth_reqs[0]["payload"]["messages"]).to_string();
    assert!(
        !synth_body.contains("SKILLBODY_SECRET") && !synth_body.contains("SKILLBODY_DOC"),
        "auxiliary recall synthesis must never receive full skill bodies: {synth_body}"
    );

    let r2_answers: Vec<&Value> = sent
        .iter()
        .filter(|r| !is_summary(r) && !is_recall_synthesis(r) && has_system_recall_tool(r))
        .collect();
    assert!(!r2_answers.is_empty());
    for req in r2_answers {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        assert!(
            msgs.iter().any(|m| m["content"]
                .as_str()
                .is_some_and(|c| c.contains("SKILLBODY_DOC"))),
            "preselected skill `doc` must expand in r2 answer"
        );
        assert!(
            !msgs.iter().any(|m| m["content"]
                .as_str()
                .is_some_and(|c| c.contains("SKILLBODY_SECRET"))),
            "unselected skill `secret` must not expand in r2 answer"
        );
    }
    server.close().await;
}
