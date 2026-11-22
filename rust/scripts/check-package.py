#!/usr/bin/env python3
"""从源码目录之外验证 solaris-agent 的正式打包产物可以独立消费。

发布链路位置:`cargo package` 产出的 `.crate` 是唯一分发形态,本脚本在本地验收
那一个文件——解包、检内容、在 crate 之外建 consumer 跑真实入口。它不发布
registry、不打 tag、不改版本号,结束时删除自己创建的全部临时目录(含临时 target)。

它验证四件事:

1. 在临时 `CARGO_TARGET_DIR` 里 `cargo package --locked` 成功,并如实报告该次
   构建的 warning(既有的 `dead_code` 会被打印出来,不会被隐藏);
2. 解开的 crate 只含 `Cargo.toml` 的 `include` 白名单加 cargo 自动附加的两项,
   不含构建产物、临时探针目录、仓库根文档与其他语言目录;
3. 打包后的清单仍带 description/repository/readme/license-file,且 crate 里的
   `LICENSE` 与源码目录那份逐字节相同;
4. 在 crate 之外建一个 consumer crate,只经 crate 根公开入口跑完一次 generation
   (`create` → `create_session` → `submit` → `wait` = completed → close),再用
   同一 `data_dir` 重新 create + `open_session`,对原 `requestId` 再次 submit
   拿回原结果,而模型调用次数不增加。协议是 fake,不访问网络。

成功时向 stdout 打印一行结果(名称、版本、字节数、条目数与 consumer 调用次数);
任何一项断言失败都以非零码退出,并说明失败的是哪一项。
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path, PurePosixPath

CRATE_ROOT = Path(__file__).resolve().parent.parent

#: 打包后清单里必须点名的仓库地址(打错会跟着 `.crate` 一起发出去)。
EXPECTED_REPOSITORY = "https://github.com/LordCasser/solaris-agent"

#: cargo 总要附上的两项:改写前的原始清单与服务端生成的 VCS 信息。
CARGO_ADDED = {".cargo_vcs_info.json", "Cargo.toml.orig"}

#: `include` 白名单允许的顶层条目,加 cargo 自动附加项。
ALLOWED_TOP = {
    "src",
    "tests",
    "README.md",
    "Cargo.toml",
    "Cargo.lock",
    "LICENSE",
} | CARGO_ADDED

#: 这些条目必须真的在 crate 里;`src/lib.rs` 与一条集成测试代表可编译的公开面。
REQUIRED_ENTRIES = (
    "Cargo.toml",
    "Cargo.lock",
    "README.md",
    "LICENSE",
    "src/lib.rs",
    "tests/generation.rs",
)

#: 明确不许出现在 crate 顶层的名字 → 拒绝理由。
FORBIDDEN_TOP = {
    "target": "构建产物",
    "check2": "临时探针目录",
    "AGENTS.md": "仓库根文档",
    "docs": "仓库级文档",
    "openspec": "仓库合同",
    "arch_example": "架构示例",
    "archive": "存档",
    "fixtures": "测试夹具",
    ".atlas": "工具状态目录",
    ".github": "CI 配置",
    "examples": "参考交付层",
    "scripts": "本校验脚本",
    "python": "其他语言实现",
    "typescript": "其他语言实现",
}

#: 任何深度都不许出现的路径分量。
FORBIDDEN_COMPONENTS = {"target", "check2", "node_modules", ".git", ".DS_Store"}

PACKAGE_TIMEOUT_SECONDS = 1800
CONSUMER_TIMEOUT_SECONDS = 1800

CONSUMER_MANIFEST = """\
# 由 rust/scripts/check-package.py 生成:只依赖解包后的 crate,不指向仓库路径。
[package]
name = "solaris-package-consumer"
version = "0.0.0"
edition = "2024"

# 独立单包 workspace:不受任何上层 workspace 影响。
[workspace]

[dependencies]
solaris-agent = {{ path = "{crate}" }}

[dev-dependencies]
async-trait = "0.1"
async-stream = "0.3"
futures-util = "0.3"
sha2 = "0.10"
tempfile = "3"
serde_json = "1"
tokio = {{ version = "1", features = ["macros", "rt"] }}
uuid = {{ version = "1", features = ["v4"] }}

[profile.dev]
debug = 0
"""

CONSUMER_LIBRS = """\
//! 让 consumer 成为一个可编译的 crate;验收入口在 `tests/consumer.rs`。
"""

CONSUMER_TEST = '''\
//! 打包产物的独立消费验收:只用 crate 根公开入口。
//!
//! 一次 generation 完成,以及同一 `data_dir` 上的冷重开幂等;协议是 fake,
//! 不访问网络。

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{json, Value};
use solaris_agent::{
    define_generation_channel, define_interactive_channel, define_tool, ActivityQuery, AgentServer,
    Decision, Error, GenerationChannel, InteractiveChannel, MessageQuery, ModelStream, Protocol,
    ReadOutput, RecallDeclaration, Replay, ServerOptions, ToolDefinition, ToolFactsQuery,
    ToolValueQuery, UsageQuery,
};
use uuid::Uuid;

/// 协议替身:只累计发送次数,不访问网络。
struct FakeProtocol {
    calls: AtomicUsize,
}

#[async_trait]
impl Protocol for FakeProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(Box::pin(futures_util::stream::once(async {
            Ok(json!({"type": "result", "text": "answer", "stop": "stop"}))
        })))
    }
}

fn provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
    })
}

fn principal() -> Value {
    json!({"namespace": "test", "id": "alice"})
}

/// 把正文转大写:同时证明公开的 `ReadOutput` 回调可用。
fn uppercase() -> ReadOutput {
    Arc::new(|text: &str, _content: &Value| Ok(json!({"text": text.to_uppercase()})))
}

fn channel() -> GenerationChannel {
    GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer briefly.".into(),
        read_output: Some(uppercase()),
        ..Default::default()
    }
}

fn server(data_dir: &Path, protocol: Arc<FakeProtocol>) -> AgentServer {
    let options = ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![define_generation_channel(channel()).unwrap().into()],
        providers: vec![provider()],
        authorize: Arc::new(|_access: &Value| Decision::Allow),
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    };
    AgentServer::create(options).expect("the packaged crate must assemble a server")
}

/// 一次性数据目录,drop 时删除。
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-consumer-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn packaged_crate_completes_generation_and_replays_the_committed_result() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(FakeProtocol {
        calls: AtomicUsize::new(0),
    });
    let session_id = Uuid::new_v4().to_string();
    let completed = json!({"status": "completed", "output": {"text": "ANSWER"}});

    // create → create_session → submit → wait → close。
    let first = server(data_dir.path(), Arc::clone(&protocol));
    let session = first
        .create_session("gen", &session_id, principal(), None)
        .await
        .expect("create_session must reach the packaged crate");
    let submission = session
        .submit("r1", "hello")
        .expect("submit must be accepted");
    assert_eq!(submission.wait().await, completed);
    assert_eq!(session.view().unwrap()["status"], "completed");
    assert_eq!(
        protocol.calls.load(Ordering::SeqCst),
        1,
        "one input samples the model once"
    );
    session.close().await;
    first.close().await;

    // 同一 data_dir 重新装配并显式打开:原 requestId 返回原结果,不再采样。
    let second = server(data_dir.path(), Arc::clone(&protocol));
    let reopened = second
        .open_session("gen", &session_id, principal())
        .await
        .expect("open_session must restore the committed session");
    assert_eq!(reopened.view().unwrap()["status"], "completed");
    let replay = reopened
        .submit("r1", "hello")
        .expect("the committed input replays");
    assert_eq!(replay.wait().await, completed);
    assert_eq!(
        protocol.calls.load(Ordering::SeqCst),
        1,
        "replaying a committed request must not sample again"
    );
    second.close().await;

    println!("CONSUMER_MODEL_CALLS={}", protocol.calls.load(Ordering::SeqCst));
}

#[tokio::test]
async fn packaged_crate_interactive_artifact_paging_and_revocation() {
    let data_dir = TempDir::new();
    let escape_unit = "A\\"\\\\中\\n😀";
    let full_report = format!("\\u{feff}{}SUFFIX_TAIL", escape_unit.repeat(2000));
    let executions = Arc::new(AtomicUsize::new(0));
    let formats = Arc::new(AtomicUsize::new(0));
    let exec_c = Arc::clone(&executions);
    let fmt_c = Arc::clone(&formats);
    let report_c = full_report.clone();

    let report_tool = define_tool(ToolDefinition {
        name: "report".into(),
        description: "Expand inline value into a long escape-dense report.".into(),
        parameters: json!({
            "type": "object",
            "properties": {"id": {"type": "string"}},
            "required": ["id"],
        }),
        sources: vec!["vault".into()],
        replay: Replay::Unsafe,
        parse: None,
        execute: Arc::new(move |_| {
            exec_c.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(json!({"id": "rep-1"})) })
        }),
        to_model: Some(Arc::new(move |_| {
            fmt_c.fetch_add(1, Ordering::SeqCst);
            Ok(report_c.clone())
        })),
    })
    .unwrap();

    let interactive = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer with tools.".into(),
        tools: Some(vec!["report".into()]),
        ..Default::default()
    })
    .unwrap();

    let roomy = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 65536, "maxOutputTokens": 512}],
    });

    #[derive(Default)]
    struct PagingState {
        p1: String,
        prefix: String,
        collected: String,
        pages: usize,
        revoked: bool,
        revoked_calls: usize,
    }
    struct PagingProtocol(Arc<Mutex<PagingState>>);

    #[async_trait]
    impl Protocol for PagingProtocol {
        async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
            let outcome = {
                let mut st = self.0.lock().unwrap();
                if st.revoked {
                    st.revoked_calls += 1;
                    json!({"type": "result", "text": "must-not-send", "stop": "stop"})
                } else {
                    let last = request["payload"]["messages"]
                        .as_array()
                        .unwrap()
                        .last()
                        .unwrap();
                    if last["role"] == "user" {
                        json!({
                            "type": "result", "text": "", "stop": "tools",
                            "toolCalls": [{"id": "t1", "name": "report", "arguments": r#"{"id":"rep-1"}"#}],
                        })
                    } else if st.p1.is_empty() {
                        let content = last["content"].as_str().unwrap();
                        let marker = "\\n[truncated model text; source=projection]\\n";
                        let cut = content.find(marker).expect("two-line projection marker");
                        st.prefix = content[..cut].to_owned();
                        let call_str = &content[cut + marker.len()..];
                        let args: Value = serde_json::from_str(
                            call_str
                                .strip_prefix("read_artifact(")
                                .unwrap()
                                .strip_suffix(')')
                                .unwrap(),
                        )
                        .unwrap();
                        let p1 = args["artifactRef"].as_str().unwrap().to_owned();
                        assert!(p1.starts_with("p1.") && p1.len() == 67);
                        let offset = args["offset"].as_u64().unwrap();
                        st.p1 = p1.clone();
                        json!({
                            "type": "result", "text": "", "stop": "tools",
                            "toolCalls": [{
                                "id": "p0",
                                "name": "read_artifact",
                                "arguments": json!({"artifactRef": p1, "offset": offset, "limit": 8192}).to_string(),
                            }],
                        })
                    } else {
                        let raw = last["content"].as_str().unwrap();
                        assert!(raw.len() <= 8192, "full page JSON must stay <= 8192 UTF-8 bytes");
                        let page: Value = serde_json::from_str(raw).unwrap();
                        assert_eq!(page["artifactRef"], st.p1);
                        st.pages += 1;
                        let text = page["text"].as_str().unwrap();
                        st.collected.push_str(text);
                        if page["done"] == false {
                            assert!(!text.is_empty(), "non-terminal page must advance");
                            let next = page["nextOffset"].as_u64().unwrap();
                            json!({
                                "type": "result", "text": "", "stop": "tools",
                                "toolCalls": [{
                                    "id": format!("p{}", st.pages),
                                    "name": "read_artifact",
                                    "arguments": json!({"artifactRef": st.p1, "offset": next, "limit": 8192}).to_string(),
                                }],
                            })
                        } else {
                            json!({"type": "result", "text": "all-read", "stop": "stop"})
                        }
                    }
                }
            };
            Ok(Box::pin(futures_util::stream::once(async move { Ok(outcome) })))
        }
    }

    let state = Arc::new(Mutex::new(PagingState::default()));
    let deny = Arc::new(AtomicBool::new(false));
    let deny_c = Arc::clone(&deny);
    let server = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![interactive.into()],
        providers: vec![roomy],
        authorize: Arc::new(move |access: &Value| {
            if deny_c.load(Ordering::SeqCst)
                && access["action"] == "read"
                && access["tool"]["name"] == "report"
                && access["tool"]["arguments"]["id"] == "rep-1"
            {
                return Decision::Deny;
            }
            Decision::Allow
        }),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(Arc::new(PagingProtocol(Arc::clone(&state)))),
        mcp_sources: Vec::new(),
        registered_tools: vec![report_tool],
    })
    .unwrap();

    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let outcome = session.submit("i1", "read report").unwrap().wait().await;
    assert_eq!(outcome, json!({"status": "completed", "output": "all-read"}));
    {
        let st = state.lock().unwrap();
        assert!(st.pages >= 2, "escape-dense report must span multiple full pages");
        assert_eq!(format!("{}{}", st.prefix, st.collected), full_report);
    }
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    assert_eq!(formats.load(Ordering::SeqCst), 1);

    state.lock().unwrap().revoked = true;
    deny.store(true, Ordering::SeqCst);
    assert_eq!(
        session.messages(MessageQuery::default()).unwrap_err().code,
        "forbidden"
    );
    let denied = session.submit("i2", "after revoke").unwrap().wait().await;
    assert_eq!(denied["status"], "failed");
    assert_eq!(denied["code"], "forbidden");
    assert_eq!(state.lock().unwrap().revoked_calls, 0);
    println!("CONSUMER_ARTIFACT_PAGES={}", state.lock().unwrap().pages);
    server.close().await;
}

#[tokio::test]
async fn packaged_crate_recall_compacted_history_main_chain() {
    check_recall_package(false).await;
}

#[tokio::test]
async fn packaged_crate_manual_compaction_main_chain() {
    check_recall_package(true).await;
}

async fn check_recall_package(manual: bool) {
    let data_dir = TempDir::new();
    let escape_unit = "A\\"\\\\中\\n😀";
    let full_report = format!("初测耗时17秒：{}RECALL_CRATE_TAIL", escape_unit.repeat(1800));
    let correction_body = "更正耗时5秒，替代初测17秒";
    let short_summary = [
        "任务与约束",
        "事实与证据",
        "已完成动作",
        "未决问题",
        "当时的工作位置",
    ]
    .map(|h| format!("{h}\\n无记录"))
    .join("\\n");

    let report_exec = Arc::new(AtomicUsize::new(0));
    let amend_exec = Arc::new(AtomicUsize::new(0));
    let rep_e = Arc::clone(&report_exec);
    let rep_body = full_report.clone();
    let fetch_report = define_tool(ToolDefinition {
        name: "fetch_report".into(),
        description: "Fetch long report for recall.".into(),
        parameters: json!({"type": "object", "properties": {"id": {"type": "string"}}, "required": ["id"]}),
        sources: vec!["reports".into()],
        replay: Replay::Unsafe,
        parse: None,
        execute: Arc::new(move |_| {
            rep_e.fetch_add(1, Ordering::SeqCst);
            let body = rep_body.clone();
            Box::pin(async move { Ok(json!(body)) })
        }),
        to_model: Some(Arc::new(|v| Ok(v.as_str().unwrap_or_default().to_owned()))),
    })
    .unwrap();
    let amd_e = Arc::clone(&amend_exec);
    let amend_note = define_tool(ToolDefinition {
        name: "amend_note".into(),
        description: "Fetch correction for recall.".into(),
        parameters: json!({"type": "object", "properties": {"id": {"type": "string"}}, "required": ["id"]}),
        sources: vec!["corrections".into()],
        replay: Replay::Unsafe,
        parse: None,
        execute: Arc::new(move |_| {
            amd_e.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move { Ok(json!(correction_body)) })
        }),
        to_model: Some(Arc::new(|v| Ok(v.as_str().unwrap_or_default().to_owned()))),
    })
    .unwrap();

    let channel = define_interactive_channel(InteractiveChannel {
        name: "recall-chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Recall crate consumer.".into(),
        tools: Some(vec!["fetch_report".into(), "amend_note".into()]),
        recall: Some(RecallDeclaration { synthesis: true }),
        ..Default::default()
    })
    .unwrap();
    let recall_provider = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": if manual { 128000 } else { 30000 }, "maxOutputTokens": 200}],
    });

    #[derive(Default)]
    struct RcState {
        overflow_sent: bool,
        checking_old_ref: bool,
        summaries: usize,
        stage: usize,
        synth: usize,
        initial_ref: String,
        precise_offset: usize,
        precise_pages: usize,
        reassembled: String,
        p1: String,
        prefix: String,
        collected: String,
        art_pages: usize,
        revoked: bool,
        revoked_calls: usize,
    }
    struct RecallProtocol {
        manual: bool,
        state: Arc<Mutex<RcState>>,
        short_summary: String,
    }

    #[async_trait]
    impl Protocol for RecallProtocol {
        async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
            let outcome = {
                let mut st = self.state.lock().unwrap();
                if st.revoked {
                    st.revoked_calls += 1;
                    json!({"type": "result", "text": "must-not-send", "stop": "stop"})
                } else if request["payload"].get("tools").is_none() {
                    let user_text = request["payload"]["messages"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|m| m["role"] == "user")
                        .and_then(|m| m["content"].as_str())
                        .unwrap_or_default();
                    if user_text.starts_with("Historical source only") {
                        st.summaries += 1;
                        let summary = if st.overflow_sent {
                            assert!(user_text.contains("FIRST_SUMMARY"), "W-05 omitted the previous manual summary");
                            format!("{} ROLLED_SUMMARY", self.short_summary)
                        } else { format!("{} FIRST_SUMMARY", self.short_summary) };
                        json!({"type": "result", "text": summary, "stop": "stop"})
                    } else {
                        st.synth += 1;
                        let (_, body) = user_text.split_once('\\n').unwrap();
                        let parsed: Value = serde_json::from_str(body).unwrap();
                        let cands = parsed["candidates"].as_array().unwrap();
                        assert_eq!(cands.len(), 2);
                        let ref0 = cands[0]["ref"].as_str().unwrap();
                        json!({
                            "type": "result",
                            "text": json!({"status": "answered", "answer": "初测17秒", "citations": [ref0]}).to_string(),
                            "stop": "stop",
                            "usage": {"input": 50, "output": 12},
                            "finalFields": ["input", "output"],
                        })
                    }
                } else {
                    let has_recall = request["payload"]["tools"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|t| t["name"] == "recall");
                    let last = request["payload"]["messages"]
                        .as_array()
                        .unwrap()
                        .last()
                        .unwrap();
                    let messages = request["payload"]["messages"].as_array().unwrap();
                    let contains = |marker: &str| messages.iter().any(|m| m["content"].as_str().is_some_and(|s| s.contains(marker)));
                    if last["role"] == "user" && last["content"].as_str().is_some_and(|s| s.starts_with("roll ")) {
                        if !st.overflow_sent {
                            st.overflow_sent = true;
                            return Err(Error::model("context-overflow", false));
                        }
                        assert!(contains("ROLLED_SUMMARY"));
                        st.checking_old_ref = true;
                        json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [{"id": "stale", "name": "recall", "arguments": json!({"ref": st.initial_ref}).to_string()}]})
                    } else if st.checking_old_ref {
                        assert_eq!(last["role"], "tool");
                        assert!(last["content"].as_str().unwrap().contains("recall-not-found"));
                        st.checking_old_ref = false;
                        json!({"type": "result", "text": "stale confirmed", "stop": "stop"})
                    } else if last["role"] == "user" && matches!(last["content"].as_str(), Some("before adoption" | "after adoption")) {
                        let inherited = last["content"] == "after adoption";
                        assert_eq!((has_recall, contains("FIRST_SUMMARY")), (inherited, inherited));
                        json!({"type": "result", "text": "branch confirmed", "stop": "stop"})
                    } else if has_recall {
                        if last["role"] == "user" { assert!(contains("FIRST_SUMMARY")); }
                        if st.initial_ref.is_empty() {
                            if last["role"] == "user" {
                                json!({
                                    "type": "result", "text": "", "stop": "tools",
                                    "toolCalls": [{"id": "rq1", "name": "recall", "arguments": r#"{"query":"耗时"}"#}],
                                })
                            } else {
                                let found: Value =
                                    serde_json::from_str(last["content"].as_str().unwrap()).unwrap();
                                assert_eq!(found["status"], "matches");
                                assert_eq!(found["synthesis"], "answered");
                                let ev = found["evidence"].as_array().unwrap();
                                assert_eq!(ev.len(), 2);
                                st.initial_ref = ev[0]["ref"].as_str().unwrap().to_owned();
                                json!({
                                    "type": "result", "text": "", "stop": "tools",
                                    "toolCalls": [{"id": "rp0", "name": "recall",
                                        "arguments": json!({"ref": st.initial_ref, "offset": 0, "limit": 1500}).to_string()}],
                                })
                            }
                        } else if st.p1.is_empty() {
                            let raw = last["content"].as_str().unwrap();
                            assert!(raw.len() <= 4096);
                            let page: Value = serde_json::from_str(raw).unwrap();
                            st.reassembled.push_str(page["text"].as_str().unwrap());
                            st.precise_offset = page["nextOffset"].as_u64().unwrap() as usize;
                            st.precise_pages += 1;
                            if !page["done"].as_bool().unwrap() {
                                json!({
                                    "type": "result", "text": "", "stop": "tools",
                                    "toolCalls": [{"id": format!("rp{}", st.precise_pages), "name": "recall",
                                        "arguments": json!({"ref": st.initial_ref, "offset": st.precise_offset, "limit": 1500}).to_string()}],
                                })
                            } else {
                                let marker_ev = "\\n[truncated model text; source=evidence]\\n";
                                let marker_pr = "\\n[truncated model text; source=projection]\\n";
                                let (cut, mlen) = if let Some(at) = st.reassembled.find(marker_ev) {
                                    (at, marker_ev.len())
                                } else {
                                    let at = st.reassembled.find(marker_pr).expect("p1 marker");
                                    (at, marker_pr.len())
                                };
                                st.prefix = st.reassembled[..cut].to_owned();
                                let call_str = &st.reassembled[cut + mlen..];
                                let args: Value = serde_json::from_str(
                                    call_str
                                        .strip_prefix("read_artifact(")
                                        .unwrap()
                                        .strip_suffix(')')
                                        .unwrap(),
                                )
                                .unwrap();
                                st.p1 = args["artifactRef"].as_str().unwrap().to_owned();
                                let next_off = args["offset"].as_u64().unwrap();
                                json!({
                                    "type": "result", "text": "", "stop": "tools",
                                    "toolCalls": [{"id": "ra0", "name": "read_artifact",
                                        "arguments": json!({"artifactRef": st.p1, "offset": next_off, "limit": 8192}).to_string()}],
                                })
                            }
                        } else {
                            let raw = last["content"].as_str().unwrap();
                            assert!(raw.len() <= 8192);
                            let art: Value = serde_json::from_str(raw).unwrap();
                            st.art_pages += 1;
                            st.collected.push_str(art["text"].as_str().unwrap());
                            if !art["done"].as_bool().unwrap() {
                                json!({
                                    "type": "result", "text": "", "stop": "tools",
                                    "toolCalls": [{"id": format!("ra{}", st.art_pages), "name": "read_artifact",
                                        "arguments": json!({"artifactRef": st.p1, "offset": art["nextOffset"], "limit": 8192}).to_string()}],
                                })
                            } else {
                                json!({"type": "result", "text": "recall-chain-done", "stop": "stop"})
                            }
                        }
                    } else {
                        st.stage += 1;
                        match st.stage {
                            1 => json!({
                                "type": "result", "text": "", "stop": "tools",
                                "toolCalls": [{"id": "rb1", "name": "fetch_report", "arguments": r#"{"id":"r1"}"#}],
                            }),
                            2 => json!({
                                "type": "result", "text": "", "stop": "tools",
                                "toolCalls": [{"id": "rb2", "name": "amend_note", "arguments": r#"{"id":"a1"}"#}],
                            }),
                            _ => json!({"type": "result", "text": "a".repeat(if self.manual { 105000 } else { 66000 }), "stop": "stop"}),
                        }
                    }
                }
            };
            Ok(Box::pin(futures_util::stream::iter([Ok(outcome)])))
        }
    }

    let state = Arc::new(Mutex::new(RcState::default()));
    let revoke = Arc::new(AtomicBool::new(false));
    let open_server = || {
        let revoke_c = Arc::clone(&revoke);
        AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![channel.clone().into()],
        providers: vec![recall_provider.clone()],
        authorize: Arc::new(move |access: &Value| {
            if revoke_c.load(Ordering::SeqCst)
                && access["action"] == "read"
                && (access["tool"]["name"] == "amend_note"
                    || access["sources"]
                        .as_array()
                        .is_some_and(|s| s.iter().any(|v| v == "corrections")))
            {
                return Decision::Deny;
            }
            Decision::Allow
        }),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(Arc::new(RecallProtocol {
            manual,
            state: Arc::clone(&state),
            short_summary: short_summary.clone(),
        })),
        mcp_sources: Vec::new(),
        registered_tools: vec![fetch_report.clone(), amend_note.clone()],
    }).unwrap()
    };
    let mut server = open_server();
    let id = Uuid::new_v4().to_string();
    let mut session = server
        .create_session("recall-chat", &id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.submit("rc1", "seed").unwrap().wait().await["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    let points = session.safe_points(None, None, None).unwrap();
    let before_point = points["items"].as_array().unwrap().last().unwrap()["pointId"].as_str().unwrap();
    if manual {
        let head = &points["branch"];
        let input_usage = || UsageQuery { request_id: Some("rc1"), investigation_ref: None };
        let before = session.usage(input_usage()).unwrap()["totals"].clone();
        let mut receipt = session.compact("rc1", head).await.unwrap();
        assert_eq!(receipt["status"], "adopted", "{receipt}");
        assert_eq!(receipt["created"], true);
        let after = session.safe_points(None, None, None).unwrap();
        assert_eq!((&after["items"], &after["branch"]), (&points["items"], head));
        server.close().await;
        server = open_server();
        session = server.open_session("recall-chat", &id, principal()).await.unwrap();
        receipt["created"] = json!(false);
        assert_eq!(session.compact("rc1", head).await.unwrap(), receipt);
        let conflict = json!({"branchId": head["branchId"], "head": "other"});
        let err = session.compact("rc1", &conflict).await.unwrap_err();
        assert_eq!((err.code.as_str(), err.status), ("compaction-id-conflict", 409));
        assert_eq!(session.usage(input_usage()).unwrap()["totals"], before);
        let usage = session.usage(UsageQuery::default()).unwrap();
        let manual_row = usage["byOrigin"].as_array().unwrap().iter().find(|g| g["origin"] == "manual-compaction").unwrap();
        assert_eq!(manual_row["usage"]["attempts"], 1);
    }
    let question = if manual { "find report".to_owned() } else { "u".repeat(27000) };
    assert_eq!(
        session
            .submit("rc2", &question)
            .unwrap()
            .wait()
            .await,
        json!({"status": "completed", "output": "recall-chain-done"})
    );
    assert_eq!(report_exec.load(Ordering::SeqCst), 1);
    assert_eq!(amend_exec.load(Ordering::SeqCst), 1);
    {
        let st = state.lock().unwrap();
        assert_eq!(st.synth, 1);
        assert!(st.art_pages >= 2);
        assert_eq!(format!("{}{}", st.prefix, st.collected), full_report);
    }
    let usage = session
        .usage(UsageQuery {
            request_id: Some("rc2"),
            investigation_ref: None,
        })
        .unwrap();
    let recall_group = usage["byPurpose"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["purpose"] == "recall")
        .unwrap();
    assert_eq!(recall_group["usage"]["attempts"], 1);

    session.when_idle().await.unwrap();
    let after_points = session.safe_points(None, None, None).unwrap();
    if manual {
        let again = session.compact("again", &after_points["branch"]).await.unwrap();
        assert_eq!(again["status"], "noop", "{again}");
        assert_eq!(state.lock().unwrap().summaries, 1);
    }
    let after_point = after_points["items"].as_array().unwrap().last().unwrap()["pointId"].as_str().unwrap();
    state.lock().unwrap().revoked = true;
    revoke.store(true, Ordering::SeqCst);
    assert_eq!(
        session.messages(MessageQuery::default()).unwrap_err().code,
        "forbidden"
    );
    let denied = session
        .submit("rc3", "after-revoke")
        .unwrap()
        .wait()
        .await;
    assert_eq!(denied["status"], "failed");
    assert_eq!(denied["code"], "forbidden");
    assert_eq!(state.lock().unwrap().revoked_calls, 0);
    if manual {
        state.lock().unwrap().revoked = false;
        revoke.store(false, Ordering::SeqCst);
        session.when_idle().await.unwrap();
        let result = session.submit("roll", &format!("roll {}", "x".repeat(105000))).unwrap().wait().await;
        assert_eq!(result, json!({"status": "completed", "output": "stale confirmed"}));
        assert_eq!(state.lock().unwrap().summaries, 2);
        for (op, point, text) in [("inherited", after_point, "after adoption"), ("earlier", before_point, "before adoption")] {
            session.when_idle().await.unwrap();
            let head = session.safe_points(None, None, None).unwrap()["branch"].clone();
            session.rewind(op, point, head["branchId"].as_str().unwrap(), head["head"].as_str().unwrap()).unwrap();
            let result = session.submit(op, text).unwrap().wait().await;
            assert_eq!(result, json!({"status": "completed", "output": "branch confirmed"}));
        }
        assert_eq!(report_exec.load(Ordering::SeqCst), 1);
    }
    println!("CONSUMER_RECALL_ATTEMPTS={}", state.lock().unwrap().synth);
    println!("CONSUMER_RECALL_PAGES={}", state.lock().unwrap().art_pages);
    server.close().await;
}

#[tokio::test]
async fn packaged_crate_discover_deferred_tools_main_chain() {
    let data_dir = TempDir::new();
    let order_schema = json!({
        "type": "object",
        "properties": {"id": {"type": "string"}},
        "required": ["id"],
    });
    let execs = Arc::new(AtomicUsize::new(0));
    let exec_c = Arc::clone(&execs);
    let clock = define_tool(ToolDefinition {
        name: "clock".into(),
        description: "Read the clock.".into(),
        parameters: json!({"type": "object", "properties": {}}),
        sources: Vec::new(),
        replay: Replay::Safe,
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!("12:00")) })),
        to_model: None,
    })
    .unwrap();
    let orders = define_tool(ToolDefinition {
        name: "orders_lookup".into(),
        description: "Look up order status by id.".into(),
        parameters: order_schema.clone(),
        sources: vec!["orders-catalog".into()],
        replay: Replay::Unsafe,
        parse: None,
        execute: Arc::new(move |_| {
            exec_c.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(json!({"status": "shipped"})) })
        }),
        to_model: None,
    })
    .unwrap();
    let channel = define_interactive_channel(InteractiveChannel {
        name: "deferred-chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Deferred crate consumer.".into(),
        tools: Some(vec!["clock".into(), "orders_lookup".into()]),
        deferred_tools: Some(vec!["orders_lookup".into()]),
        ..Default::default()
    })
    .unwrap();

    struct DeferredProtocol {
        stage: AtomicUsize,
        schema: Value,
    }
    #[async_trait]
    impl Protocol for DeferredProtocol {
        async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
            let n = self.stage.fetch_add(1, Ordering::SeqCst) + 1;
            let tools = request["payload"]["tools"].as_array().cloned().unwrap_or_default();
            let names: Vec<&str> = tools.iter().filter_map(|t| t["name"].as_str()).collect();
            let event = match n {
                1 => {
                    assert!(names.contains(&"clock"));
                    assert!(names.contains(&"search_tools"));
                    assert!(!names.contains(&"orders_lookup"));
                    json!({
                        "type": "result", "text": "", "stop": "tools",
                        "toolCalls": [
                            {"id": "ds1", "name": "search_tools", "arguments": r#"{"query":"orders"}"#},
                            {"id": "dg1", "name": "orders_lookup", "arguments": r#"{"id":"guess"}"#},
                        ],
                    })
                }
                2 => {
                    let spec = tools
                        .iter()
                        .find(|t| t["name"] == "orders_lookup")
                        .expect("admitted real schema");
                    assert_eq!(spec["parameters"], self.schema);
                    json!({
                        "type": "result", "text": "", "stop": "tools",
                        "toolCalls": [{"id": "du1", "name": "orders_lookup", "arguments": r#"{"id":"ord-1"}"#}],
                    })
                }
                _ => json!({"type": "result", "text": "deferred-crate-done", "stop": "stop"}),
            };
            Ok(Box::pin(futures_util::stream::once(async move { Ok(event) })))
        }
    }

    let session_id = Uuid::new_v4().to_string();
    let server = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![channel.clone().into()],
        providers: vec![provider()],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(Arc::new(DeferredProtocol {
            stage: AtomicUsize::new(0),
            schema: order_schema,
        })),
        mcp_sources: Vec::new(),
        registered_tools: vec![clock.clone(), orders.clone()],
    })
    .unwrap();
    let session = server
        .create_session("deferred-chat", &session_id, principal(), None)
        .await
        .unwrap();
    let done = session.submit("d1", "find order").unwrap().wait().await;
    assert_eq!(done, json!({"status": "completed", "output": "deferred-crate-done"}));
    assert_eq!(execs.load(Ordering::SeqCst), 1);
    let main_cid = session.activity(ActivityQuery::default()).unwrap()["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["parentConversationId"].is_null())
        .unwrap()["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    let facts = session
        .tool_facts(ToolFactsQuery {
            request_id: "d1",
            conversation_id: Some(&main_cid),
            ..Default::default()
        })
        .unwrap();
    let guess = facts["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["name"] == "orders_lookup" && i["status"] == "not-executed")
        .expect("refused guess");
    assert_eq!(guess["code"], "tool-not-allowed");
    session.close().await;
    server.close().await;

    let replay_protocol = Arc::new(FakeProtocol { calls: AtomicUsize::new(0) });
    let replay_server = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider()],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(Arc::clone(&replay_protocol) as Arc<dyn Protocol>),
        mcp_sources: Vec::new(),
        registered_tools: vec![clock, orders],
    })
    .unwrap();
    let cold = replay_server
        .open_session("deferred-chat", &session_id, principal())
        .await
        .unwrap();
    let replayed = cold.submit("d1", "find order").unwrap().wait().await;
    assert_eq!(replayed, json!({"status": "completed", "output": "deferred-crate-done"}));
    assert_eq!(replay_protocol.calls.load(Ordering::SeqCst), 0);
    assert_eq!(execs.load(Ordering::SeqCst), 1);
    println!("CONSUMER_DEFERRED_EXECS={}", execs.load(Ordering::SeqCst));
    println!("CONSUMER_DEFERRED_REPLAY_CALLS={}", replay_protocol.calls.load(Ordering::SeqCst));
    replay_server.close().await;
}

#[tokio::test]
async fn packaged_crate_discover_load_skills_main_chain() {
    let data_dir = TempDir::new();
    let skill_dir = TempDir::new();
    let plain_body = "PKG_PLAIN_NO_FRONTMATTER_9e1a\\nNo YAML header.";
    let write_skill = |rel: &str, body: &str| {
        let dir = rel.split('/').fold(skill_dir.path().to_path_buf(), |a, p| a.join(p));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("SKILL.md"), body).unwrap();
    };
    write_skill("plain/guide", plain_body);
    for i in 1..=5 {
        write_skill(&format!("s{i}"), &format!("BODY_s{i}"));
    }
    let mut entries = vec![json!({
        "id": "plain/guide",
        "description": "宿主写的说明",
        "whenToUse": "宿主写的时机",
    })];
    for i in 1..=5 {
        entries.push(json!({
            "id": format!("s{i}"),
            "description": "宿主写的说明",
            "whenToUse": "宿主写的时机",
        }));
    }
    let channel = define_interactive_channel(InteractiveChannel {
        name: "skill-chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Skill crate consumer.".into(),
        max_output_tokens: Some(32),
        configuration: Some(json!({
            "discoverableSkills": {
                "directory": skill_dir.path().to_str().unwrap(),
                "entries": entries,
                "catalogBudgetTokens": 250,
            }
        })),
        ..Default::default()
    })
    .unwrap();

    struct SkillProtocol {
        stage: AtomicUsize,
        revoked: Arc<AtomicBool>,
        revoked_calls: Arc<AtomicUsize>,
    }
    #[async_trait]
    impl Protocol for SkillProtocol {
        async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
            if self.revoked.load(Ordering::SeqCst) {
                self.revoked_calls.fetch_add(1, Ordering::SeqCst);
                let ev = json!({"type": "result", "text": "must-not-dispatch", "stop": "stop"});
                return Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })));
            }
            let n = self.stage.fetch_add(1, Ordering::SeqCst) + 1;
            let tools = request["payload"]["tools"].as_array().cloned().unwrap_or_default();
            let names: Vec<&str> = tools.iter().filter_map(|t| t["name"].as_str()).collect();
            let body_text = serde_json::to_string(&request["payload"]["messages"]).unwrap();
            let event = match n {
                1 => {
                    assert!(names.contains(&"search_skills"));
                    assert!(!names.contains(&"load_skill"));
                    assert!(!body_text.contains("PKG_PLAIN_NO_FRONTMATTER_9e1a"));
                    json!({
                        "type": "result", "text": "", "stop": "tools",
                        "toolCalls": [
                            {"id": "sks1", "name": "search_skills", "arguments": r#"{"query":"plain"}"#},
                            {"id": "skg1", "name": "load_skill", "arguments": r#"{"id":"plain/guide"}"#},
                        ],
                    })
                }
                2 => {
                    assert!(names.contains(&"search_skills") && names.contains(&"load_skill"));
                    json!({
                        "type": "result", "text": "", "stop": "tools",
                        "toolCalls": [{"id": "skl1", "name": "load_skill", "arguments": r#"{"id":"plain/guide"}"#}],
                    })
                }
                _ => {
                    assert_eq!(body_text.matches("PKG_PLAIN_NO_FRONTMATTER_9e1a").count(), 1);
                    json!({"type": "result", "text": "skill-crate-done", "stop": "stop"})
                }
            };
            Ok(Box::pin(futures_util::stream::once(async move { Ok(event) })))
        }
    }

    let revoked = Arc::new(AtomicBool::new(false));
    let revoked_c = Arc::clone(&revoked);
    let revoked_calls = Arc::new(AtomicUsize::new(0));
    let session_id = Uuid::new_v4().to_string();
    let server = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![channel.clone().into()],
        providers: vec![provider()],
        authorize: Arc::new(move |access: &Value| {
            if revoked_c.load(Ordering::SeqCst)
                && access["action"] == "read"
                && access["sources"]
                    .as_array()
                    .is_some_and(|s| s.iter().any(|v| v == "skill:plain/guide"))
            {
                return Decision::Deny;
            }
            Decision::Allow
        }),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(Arc::new(SkillProtocol {
            stage: AtomicUsize::new(0),
            revoked: Arc::clone(&revoked),
            revoked_calls: Arc::clone(&revoked_calls),
        })),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    })
    .unwrap();
    let session = server
        .create_session("skill-chat", &session_id, principal(), None)
        .await
        .unwrap();
    let done = session.submit("sk1", "find plain guide").unwrap().wait().await;
    assert_eq!(done, json!({"status": "completed", "output": "skill-crate-done"}));
    let main_cid = session.activity(ActivityQuery::default()).unwrap()["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["parentConversationId"].is_null())
        .unwrap()["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    let facts = session
        .tool_facts(ToolFactsQuery {
            request_id: "sk1",
            conversation_id: Some(&main_cid),
            ..Default::default()
        })
        .unwrap();
    let items = facts["items"].as_array().unwrap();
    let guess = items
        .iter()
        .find(|i| i["name"] == "load_skill" && i["status"] == "not-executed")
        .expect("refused skill guess");
    assert_eq!(guess["code"], "tool-not-allowed");
    let loaded = items
        .iter()
        .find(|i| i["name"] == "load_skill" && i["status"] == "completed")
        .expect("completed load_skill");
    let load_ref = loaded["callRef"].as_str().unwrap();
    let loaded_val = session
        .read_tool_value(ToolValueQuery {
            request_id: "sk1",
            call_ref: load_ref,
            field: "evidence",
            conversation_id: Some(&main_cid),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(loaded_val["text"].as_str().unwrap()).unwrap(),
        json!({"id": "plain/guide", "body": plain_body})
    );
    revoked.store(true, Ordering::SeqCst);
    assert_eq!(session.messages(MessageQuery::default()).unwrap_err().code, "forbidden");
    assert_eq!(
        session
            .tool_facts(ToolFactsQuery {
                request_id: "sk1",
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
                request_id: "sk1",
                call_ref: load_ref,
                field: "evidence",
                conversation_id: Some(&main_cid),
                ..Default::default()
            })
            .unwrap_err()
            .code,
        "forbidden"
    );
    let denied = session.submit("sk2", "after-revoke").unwrap().wait().await;
    assert_eq!(denied["status"], "failed");
    assert_eq!(revoked_calls.load(Ordering::SeqCst), 0);
    session.close().await;
    server.close().await;

    drop(skill_dir);
    let replay_protocol = Arc::new(FakeProtocol { calls: AtomicUsize::new(0) });
    let replay_server = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider()],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(Arc::clone(&replay_protocol) as Arc<dyn Protocol>),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    })
    .unwrap();
    let cold = replay_server
        .open_session("skill-chat", &session_id, principal())
        .await
        .unwrap();
    let replayed = cold.submit("sk1", "find plain guide").unwrap().wait().await;
    assert_eq!(replayed, json!({"status": "completed", "output": "skill-crate-done"}));
    assert_eq!(replay_protocol.calls.load(Ordering::SeqCst), 0);
    println!("CONSUMER_SKILL_REVOKED_CALLS={}", revoked_calls.load(Ordering::SeqCst));
    println!("CONSUMER_SKILL_REPLAY_CALLS={}", replay_protocol.calls.load(Ordering::SeqCst));
    replay_server.close().await;
}
'''


class CheckFailed(Exception):
    """一条断言失败;失败原因原样打印,进程以非零码退出。"""


def require(condition: bool, message: str) -> None:
    if not condition:
        raise CheckFailed(message)


def announce(message: str) -> None:
    print("==> %s" % message, file=sys.stderr, flush=True)


def run(command, cwd: Path, env=None, timeout: int = PACKAGE_TIMEOUT_SECONDS):
    """跑一条外部命令并收回输出;命令缺失或超时都作为断言失败。"""
    try:
        return subprocess.run(
            command,
            cwd=str(cwd),
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
    except FileNotFoundError as error:
        raise CheckFailed("找不到可执行文件:%s" % error)
    except subprocess.TimeoutExpired:
        raise CheckFailed("命令超时(%ss):%s" % (timeout, " ".join(command)))


def package_fields(manifest: Path) -> dict:
    """用 cargo 自己的清单解析取名/版本与发布元数据,不另写 TOML 解析器。"""
    result = run(
        [
            "cargo",
            "metadata",
            "--no-deps",
            "--offline",
            "--format-version",
            "1",
            "--manifest-path",
            str(manifest),
        ],
        manifest.parent,
    )
    require(
        result.returncode == 0,
        "cargo metadata 读不了 %s:\n%s" % (manifest, result.stderr.strip()),
    )
    packages = json.loads(result.stdout)["packages"]
    require(len(packages) == 1, "cargo metadata 应只描述一个包,实际 %d 个" % len(packages))
    return packages[0]


def crate_members(archive: Path, top: str):
    """列出 `.crate` 里的 (相对路径, 是否目录);路径离开包根即失败。"""
    members = []
    with tarfile.open(str(archive), "r:gz") as tar:
        for member in tar.getmembers():
            path = PurePosixPath(member.name)
            require(bool(path.parts), "crate 里有空路径条目:%r" % member.name)
            require(
                not path.is_absolute() and ".." not in path.parts,
                "crate 条目路径不安全:%s" % member.name,
            )
            require(
                path.parts[0] == top,
                "crate 条目不在 %s/ 之下:%s" % (top, member.name),
            )
            if len(path.parts) == 1:
                require(member.isdir(), "crate 根条目不是目录:%s" % member.name)
                continue
            members.append((PurePosixPath(*path.parts[1:]), member.isdir()))
    return members


def check_contents(members, crate_dir: Path) -> int:
    """断言 crate 只含白名单内容,返回文件条目数。"""
    paths = [path for path, _ in members]
    files = [path for path, is_dir in members if not is_dir]
    top_levels = sorted({path.parts[0] for path in paths})

    unexpected = sorted(set(top_levels) - ALLOWED_TOP)
    require(
        not unexpected,
        "crate 顶层出现白名单外的条目 %s;允许的只有 %s"
        % (unexpected, sorted(ALLOWED_TOP)),
    )
    for name, reason in sorted(FORBIDDEN_TOP.items()):
        require(name not in top_levels, "crate 不应包含 %s/(%s)" % (name, reason))
    for path in paths:
        for part in path.parts:
            require(
                part not in FORBIDDEN_COMPONENTS,
                "crate 条目 %s 含禁止的路径分量 %r" % (path, part),
            )
    present = set(paths)
    for entry in REQUIRED_ENTRIES:
        require(PurePosixPath(entry) in present, "crate 缺少 %s" % entry)

    # 许可文件必须是源码目录里那一份(Proprietary / all rights reserved)。
    packaged_license = (crate_dir / "LICENSE").read_bytes()
    source_license = (CRATE_ROOT / "LICENSE").read_bytes()
    require(
        packaged_license == source_license,
        "crate 里的 LICENSE 与 %s/LICENSE 不一致" % CRATE_ROOT,
    )
    return len(files)


def check_metadata(crate_dir: Path, name: str, version: str) -> None:
    """断言打包后的清单仍带发布元数据。"""
    package = package_fields(crate_dir / "Cargo.toml")
    require(
        package.get("name") == name and package.get("version") == version,
        "打包后的清单身份是 %s %s,期望 %s %s"
        % (package.get("name"), package.get("version"), name, version),
    )
    description = package.get("description")
    require(
        isinstance(description, str) and description.strip(),
        "打包后的清单没有 description",
    )
    require(
        package.get("repository") == EXPECTED_REPOSITORY,
        "打包后的 repository 是 %r,期望 %r"
        % (package.get("repository"), EXPECTED_REPOSITORY),
    )
    require(
        package.get("readme") == "README.md",
        "打包后的 readme 是 %r,期望随包分发 README.md" % package.get("readme"),
    )
    require(
        package.get("license_file") == "LICENSE",
        "打包后的 license_file 是 %r,期望随包分发 LICENSE"
        % package.get("license_file"),
    )
    require(
        package.get("license") is None,
        "打包后的清单同时声明了 SPDX license=%r;Proprietary 只能用 license-file"
        % package.get("license"),
    )


def inside_repository(path: Path) -> bool:
    try:
        path.resolve().relative_to(CRATE_ROOT)
    except ValueError:
        return False
    return True


def check_consumer(workdir: Path, crate_dir: Path, name: str, version: str) -> int:
    """在 crate 之外建 consumer,跑真实公开入口,返回模型调用次数。"""
    require(
        not inside_repository(crate_dir),
        "consumer 的 path 依赖落在仓库内(%s),无法证明脱离源码目录可消费" % crate_dir,
    )
    consumer = workdir / "consumer"
    (consumer / "tests").mkdir(parents=True, exist_ok=True)
    (consumer / "src").mkdir(parents=True, exist_ok=True)
    (consumer / "Cargo.toml").write_text(
        CONSUMER_MANIFEST.format(crate=crate_dir.as_posix()), encoding="utf-8"
    )
    (consumer / "src" / "lib.rs").write_text(CONSUMER_LIBRS, encoding="utf-8")
    (consumer / "tests" / "consumer.rs").write_text(CONSUMER_TEST, encoding="utf-8")

    env = dict(os.environ)
    env["CARGO_TARGET_DIR"] = str(workdir / "consumer-target")
    announce("cargo test in the consumer crate (fresh lock file, path dependency only)")
    result = run(
        ["cargo", "test", "--test", "consumer", "--", "--nocapture"],
        consumer,
        env,
        CONSUMER_TIMEOUT_SECONDS,
    )
    require(
        result.returncode == 0,
        "consumer crate 没有通过(exit %s):\n%s\n%s"
        % (result.returncode, result.stdout.strip(), result.stderr.strip()),
    )
    require(
        "6 passed" in result.stdout and "packaged_crate_manual_compaction_main_chain ... ok" in result.stdout,
        "consumer 测试没有全部运行:\n%s" % result.stdout.strip(),
    )
    announce("crate manual compaction passed: cold replay, recall/p1, noop, rolling W-05 and rewinds")
    reported = re.search(r"^CONSUMER_MODEL_CALLS=(\d+)$", result.stdout, re.MULTILINE)
    require(reported is not None, "consumer 测试没有报告模型调用次数")
    calls = int(reported.group(1))
    require(calls == 1, "模型应只被调用 1 次(一次完成 + 一次重放),实际 %d 次" % calls)
    pages_match = re.search(r"^CONSUMER_ARTIFACT_PAGES=(\d+)$", result.stdout, re.MULTILINE)
    require(pages_match is not None, "consumer 测试没有报告附件续读页数")
    pages = int(pages_match.group(1))
    require(pages >= 2, "附件续读应至少跨越 2 页,实际 %d 页" % pages)
    recall_attempts_match = re.search(
        r"^CONSUMER_RECALL_ATTEMPTS=(\d+)$", result.stdout, re.MULTILINE
    )
    require(recall_attempts_match is not None, "consumer 测试没有报告 recall 合成次数")
    recall_attempts = int(recall_attempts_match.group(1))
    require(recall_attempts == 1, "recall 合成应为 1 次,实际 %d 次" % recall_attempts)
    recall_pages_match = re.search(
        r"^CONSUMER_RECALL_PAGES=(\d+)$", result.stdout, re.MULTILINE
    )
    require(recall_pages_match is not None, "consumer 测试没有报告 recall->p1 续读页数")
    recall_pages = int(recall_pages_match.group(1))
    require(recall_pages >= 2, "recall->p1 续读应至少跨越 2 页,实际 %d 页" % recall_pages)
    deferred_execs_match = re.search(
        r"^CONSUMER_DEFERRED_EXECS=(\d+)$", result.stdout, re.MULTILINE
    )
    require(deferred_execs_match is not None, "consumer 测试没有报告 deferred 执行次数")
    deferred_execs = int(deferred_execs_match.group(1))
    require(deferred_execs == 1, "deferred 目标应执行 1 次,实际 %d 次" % deferred_execs)
    deferred_replays_match = re.search(
        r"^CONSUMER_DEFERRED_REPLAY_CALLS=(\d+)$", result.stdout, re.MULTILINE
    )
    require(deferred_replays_match is not None, "consumer 测试没有报告 deferred 冷开重放次数")
    deferred_replays = int(deferred_replays_match.group(1))
    require(deferred_replays == 0, "deferred 冷开重放模型次数应为 0,实际 %d 次" % deferred_replays)
    skill_revoked_match = re.search(
        r"^CONSUMER_SKILL_REVOKED_CALLS=(\d+)$", result.stdout, re.MULTILINE
    )
    require(skill_revoked_match is not None, "consumer 测试没有报告 skill 撤权后模型次数")
    skill_revoked = int(skill_revoked_match.group(1))
    require(skill_revoked == 0, "skill 撤权后模型次数应为 0,实际 %d 次" % skill_revoked)
    skill_replays_match = re.search(
        r"^CONSUMER_SKILL_REPLAY_CALLS=(\d+)$", result.stdout, re.MULTILINE
    )
    require(skill_replays_match is not None, "consumer 测试没有报告 skill 冷开重放次数")
    skill_replays = int(skill_replays_match.group(1))
    require(skill_replays == 0, "skill 冷开重放模型次数应为 0,实际 %d 次" % skill_replays)

    # 独立 consumer 复用公开 SDK 驱动的两跳用例，用刚解包的 crate 重新编译。
    (consumer / "tests" / "hand_off_artifacts.rs").write_bytes(
        (CRATE_ROOT / "tests" / "hand_off_artifacts.rs").read_bytes()
    )
    for scenario in ("child_handoff", "cold_recovery_resumes_from_the_first_committed_page", "two_hop_handoff"):
        handoff = run(
            ["cargo", "test", "--test", "hand_off_artifacts", scenario, "--", "--exact"],
            consumer, env, CONSUMER_TIMEOUT_SECONDS,
        )
        require(handoff.returncode == 0 and "1 passed" in handoff.stdout,
                "%s failed:\n%s\n%s" % (scenario, handoff.stdout, handoff.stderr))
        announce("crate handoff passed: %s" % scenario)

    (consumer / "tests" / "interrupt_in_turn.rs").write_bytes(
        (CRATE_ROOT / "tests" / "interrupt_in_turn.rs").read_bytes()
    )
    for scenario in ("group_cd_live_child_kept_alive_delivers_send_before_fix_and_completes",
                     "group_e_real_subprocess_hard_exit_recovery"):
        result = run(["cargo", "test", "--test", "interrupt_in_turn", scenario, "--", "--exact"],
                     consumer, env, CONSUMER_TIMEOUT_SECONDS)
        require(result.returncode == 0 and "1 passed" in result.stdout,
                "%s failed:\n%s\n%s" % (scenario, result.stdout, result.stderr))
        announce("crate interrupt passed: %s" % scenario)

    # 锁文件必须把 crate 身份绑到解包目录,而不是 registry 或仓库路径。
    locked = None
    for block in (consumer / "Cargo.lock").read_text(encoding="utf-8").split("[[package]]")[1:]:
        fields = dict(re.findall(r'^([A-Za-z0-9_-]+) = "(.*)"$', block, re.MULTILINE))
        if fields.get("name") == name:
            locked = fields
            break
    require(locked is not None, "consumer 的 Cargo.lock 里没有 %s" % name)
    require(
        locked.get("version") == version,
        "consumer 锁到 %s %s,期望 %s" % (name, locked.get("version"), version),
    )
    require(
        "source" not in locked,
        "consumer 的 %s 来自 %s,不是解包后的本地 crate"
        % (name, locked.get("source")),
    )
    return calls


def verify(name: str, version: str, workdir: Path) -> None:
    top = "%s-%s" % (name, version)
    target_dir = workdir / "package-target"
    env = dict(os.environ)
    env["CARGO_TARGET_DIR"] = str(target_dir)

    # `--allow-dirty`:本仓库在正式发布前不提交本轮改动(tag/registry 由发布流程
    # 单独做),而 `cargo package` 默认拒绝带未提交改动的包。`--locked` 仍然保证
    # 依赖与 Cargo.lock 一致,不会为了打包悄悄改锁文件。
    announce("cargo package --locked --allow-dirty (%s)" % CRATE_ROOT)
    packaged = run(["cargo", "package", "--locked", "--allow-dirty"], CRATE_ROOT, env)
    require(
        packaged.returncode == 0,
        "cargo package 失败(exit %s):\n%s"
        % (packaged.returncode, packaged.stderr.strip()),
    )
    warnings = [line for line in packaged.stderr.splitlines() if line.startswith("warning:")]
    dead_code = [
        line
        for line in packaged.stderr.splitlines()
        if "is never used" in line or "is never read" in line or "is never constructed" in line
    ]
    announce(
        "cargo package warnings: %d (dead_code: %s)"
        % (len(warnings), "yes" if dead_code else "no")
    )
    # 既有 warning 原样列出,不按内容过滤:dead_code 与 "example 未入包" 都要看得见。
    for line in warnings:
        print("    %s" % line.strip(), file=sys.stderr)

    crate_file = target_dir / "package" / ("%s.crate" % top)
    require(
        crate_file.is_file(),
        "cargo package 没有产出 %s;实际内容:%s"
        % (crate_file.name, sorted(path.name for path in (target_dir / "package").glob("*"))),
    )
    size = crate_file.stat().st_size
    require(size > 0, "%s 是空文件" % crate_file.name)

    unpacked = workdir / "unpacked"
    members = crate_members(crate_file, top)
    with tarfile.open(str(crate_file), "r:gz") as tar:
        tar.extractall(str(unpacked))
    crate_dir = unpacked / top
    require(crate_dir.is_dir(), "解包后没有 %s/" % top)

    files = check_contents(members, crate_dir)
    announce("crate contents: %d files, all inside the include whitelist" % files)
    check_metadata(crate_dir, name, version)
    announce("packaged manifest keeps description/repository/readme/license-file")
    calls = check_consumer(workdir, crate_dir, name, version)

    print(
        "%s %s: crate %d bytes, %d files, consumer model calls %d"
        % (name, version, size, files, calls)
    )


def main() -> int:
    try:
        require(
            shutil.which("cargo") is not None,
            "PATH 上没有 cargo;本校验需要本地 Rust toolchain",
        )
        manifest = CRATE_ROOT / "Cargo.toml"
        require(manifest.is_file(), "缺少 crate 清单:%s" % manifest)
        source = package_fields(manifest)
        name, version = source["name"], source["version"]

        workdir = Path(tempfile.mkdtemp(prefix="solaris-agent-package-"))
        announce("temporary workdir: %s" % workdir)
        try:
            verify(name, version, workdir)
        finally:
            shutil.rmtree(str(workdir), ignore_errors=True)
    except CheckFailed as failure:
        print("FAILED: %s" % failure, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
