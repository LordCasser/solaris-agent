//! 安全点 item 保留创建该 node 的分支，以及该 node 自己的提交序号。
//!
//! `page.branch` 仍是这次查询选中的分支。`requestId` 不在这次派生里。

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Decision, Error, InteractiveChannel, ModelStream, Protocol,
    ResolveCredential, ServerOptions, Session, define_interactive_channel,
};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(5);

struct Answer;

#[async_trait]
impl Protocol for Answer {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        Ok(Box::pin(futures_util::stream::once(async {
            Ok(json!({"type": "result", "text": "answer", "stop": "stop"}))
        })))
    }
}

fn allow_all() -> Authorize {
    Arc::new(|_access: &Value| Decision::Allow)
}

fn secret() -> ResolveCredential {
    Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into()))
}

fn server(data_dir: &Path) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![
            define_interactive_channel(InteractiveChannel {
                name: "chat".into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: "Chat.".into(),
                ..Default::default()
            })
            .unwrap()
            .into(),
        ],
        providers: vec![json!({
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
        })],
        authorize: allow_all(),
        resolve_credential: secret(),
        protocol: Some(Arc::new(Answer)),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    })
    .unwrap()
}

async fn open(owner: &AgentServer, session_id: &str) -> Arc<Session> {
    owner
        .create_session(
            "chat",
            session_id,
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap()
}

async fn turn(session: &Arc<Session>, request_id: &str) {
    let submission = session.submit(request_id, request_id).unwrap();
    tokio::time::timeout(WAIT, submission.wait()).await.unwrap();
}

fn journal_path(data_dir: &Path, session_id: &str) -> std::path::PathBuf {
    data_dir.join("chat").join(format!("{session_id}.jsonl"))
}

fn changes(data_dir: &Path, session_id: &str) -> Vec<Value> {
    std::fs::read_to_string(journal_path(data_dir, session_id))
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .flat_map(|row| row["changes"].as_array().cloned().unwrap_or_default())
        .collect()
}

fn record<'a>(changes: &'a [Value], id: &str) -> &'a Value {
    changes
        .iter()
        .rev()
        .find(|change| change["id"] == id)
        .unwrap_or_else(|| panic!("missing {id}"))
}

fn node_seq(changes: &[Value], node_id: &str) -> u64 {
    record(changes, &format!("node:{node_id}"))["value"]["seq"]
        .as_u64()
        .unwrap()
}

fn ids(page: &Value) -> Vec<String> {
    page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["pointId"].as_str().unwrap().to_owned())
        .collect()
}

fn keys(value: &Value) -> Vec<&str> {
    let mut names: Vec<&str> = value
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    names.sort_unstable();
    names
}

/// 在已关闭的日志后追加一批非时间线记录，使页上界晚于最后一个 node。
fn append_note(data_dir: &Path, session_id: &str) {
    let text = std::fs::read_to_string(journal_path(data_dir, session_id)).unwrap();
    let seq = text
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter_map(|row| row["seq"].as_u64())
        .max()
        .unwrap()
        + 1;
    let line = json!({
        "version": 1,
        "seq": seq,
        "changes": [{"id": "note:tail", "value": {"ok": true}}],
    });
    use std::io::Write;
    let mut handle = std::fs::OpenOptions::new()
        .append(true)
        .open(journal_path(data_dir, session_id))
        .unwrap();
    writeln!(handle, "{line}").unwrap();
    handle.sync_all().unwrap();
}

#[tokio::test]
async fn one_branch_stamps_each_node_seq_not_the_page_bound() {
    let directory = tempfile::tempdir().unwrap();
    let session_id = Uuid::new_v4().to_string();
    let owner = server(directory.path());
    let session = open(&owner, &session_id).await;
    turn(&session, "t1").await;
    turn(&session, "t2").await;
    drop(session);
    owner.close().await;
    append_note(directory.path(), &session_id);

    let owner = server(directory.path());
    let session = open(&owner, &session_id).await;
    let page = session.safe_points(None, None, None).unwrap();
    let rows = changes(directory.path(), &session_id);
    let branch_id = page["branch"]["branchId"].as_str().unwrap();
    assert_eq!(
        keys(&page),
        ["branch", "cursor", "items", "untilCommit"],
        "页形状不变"
    );
    assert!(page["cursor"].is_null());
    assert!(page["items"].as_array().unwrap().len() >= 3);
    let mut seqs = Vec::new();
    for item in page["items"].as_array().unwrap() {
        let seq = node_seq(&rows, item["nodeId"].as_str().unwrap());
        assert_eq!(item["commitSeq"], seq, "commitSeq 是该 node 的 seq");
        assert_ne!(item["commitSeq"], page["untilCommit"], "不是页的物理上界");
        assert_eq!(item["branchId"], branch_id, "单分支上创建者就是该分支");
        assert!(item.get("requestId").is_none(), "requestId 仍不派生");
        assert_eq!(
            keys(item),
            ["branchId", "commitSeq", "kind", "nodeId", "pointId"]
        );
        seqs.push(seq);
    }
    assert_eq!(
        seqs.iter().collect::<std::collections::BTreeSet<_>>().len(),
        seqs.len()
    );
    assert_ne!(seqs[0], *seqs.last().unwrap());
    owner.close().await;
}

#[tokio::test]
async fn a_fork_keeps_the_branch_that_created_each_point() {
    let directory = tempfile::tempdir().unwrap();
    let session_id = Uuid::new_v4().to_string();
    let owner = server(directory.path());
    let session = open(&owner, &session_id).await;
    for request_id in ["t1", "t2", "t3"] {
        turn(&session, request_id).await;
    }
    let before = session.safe_points(None, None, None).unwrap();
    let items = before["items"].as_array().unwrap();
    assert!(items.len() >= 4, "起点加上三轮");
    let fork_point = items[items.len() - 2].clone();
    let later = items[items.len() - 1].clone();
    let ancestors: Vec<String> = items[..items.len() - 1]
        .iter()
        .map(|item| item["pointId"].as_str().unwrap().to_owned())
        .collect();
    let branch_a = before["branch"]["branchId"].as_str().unwrap().to_owned();
    let head_a = before["branch"]["head"].as_str().unwrap().to_owned();
    let receipt = session
        .rewind(
            "fork-a3",
            fork_point["pointId"].as_str().unwrap(),
            &branch_a,
            &head_a,
        )
        .unwrap();
    let branch_b = receipt["branch"]["branchId"].as_str().unwrap().to_owned();
    assert_ne!(branch_b, branch_a);
    turn(&session, "on-b").await;

    let on_b = session.safe_points(Some(&branch_b), None, None).unwrap();
    assert_eq!(
        on_b["branch"]["branchId"], branch_b,
        "page.branch 是查询分支"
    );
    assert_eq!(ids(&on_b)[..ids(&on_b).len() - 1], ancestors);
    assert!(!ids(&on_b).contains(&later["pointId"].as_str().unwrap().to_owned()));
    let rows = changes(directory.path(), &session_id);
    let on_b_items = on_b["items"].as_array().unwrap();
    for item in &on_b_items[..on_b_items.len() - 1] {
        assert_eq!(item["branchId"], branch_a, "祖先点仍属于 A");
        assert_eq!(
            item["commitSeq"],
            node_seq(&rows, item["nodeId"].as_str().unwrap())
        );
        assert_ne!(item["branchId"], on_b["branch"]["branchId"]);
    }
    let fork_item = on_b_items
        .iter()
        .find(|item| item["pointId"] == fork_point["pointId"])
        .unwrap();
    assert_eq!(fork_item["branchId"], branch_a, "分叉点 A3 仍属于 A");
    let created = on_b_items.last().unwrap();
    assert_eq!(created["branchId"], branch_b, "B 上的新点属于 B");
    assert_eq!(
        created["commitSeq"],
        node_seq(&rows, created["nodeId"].as_str().unwrap())
    );
    assert_ne!(created["commitSeq"], fork_item["commitSeq"]);
    assert!(
        record(&rows, &format!("branch:{branch_b}"))["value"]["createdSeq"]
            .as_u64()
            .unwrap()
            > fork_item["commitSeq"].as_u64().unwrap(),
        "后建的 B 不抢走更早的点"
    );

    let on_a = session.safe_points(Some(&branch_a), None, None).unwrap();
    assert_eq!(
        on_a["branch"]["branchId"], branch_a,
        "查旧分支时 page.branch 仍是 A"
    );
    assert_eq!(on_a["branch"]["head"], head_a);
    assert!(ids(&on_a).contains(&later["pointId"].as_str().unwrap().to_owned()));
    assert!(!ids(&on_a).contains(&created["pointId"].as_str().unwrap().to_owned()));
    for item in on_a["items"].as_array().unwrap() {
        assert_eq!(item["branchId"], branch_a);
        assert_eq!(
            item["commitSeq"],
            node_seq(&rows, item["nodeId"].as_str().unwrap())
        );
        assert_ne!(item["commitSeq"], on_a["untilCommit"]);
    }
    owner.close().await;
}

#[tokio::test]
async fn later_pages_and_a_cold_open_keep_each_point() {
    let directory = tempfile::tempdir().unwrap();
    let session_id = Uuid::new_v4().to_string();
    let owner = server(directory.path());
    let session = open(&owner, &session_id).await;
    for request_id in ["t1", "t2", "t3"] {
        turn(&session, request_id).await;
    }
    let full = session.safe_points(None, None, None).unwrap();
    let rows = changes(directory.path(), &session_id);
    assert!(full["items"].as_array().unwrap().len() >= 4);
    for item in full["items"].as_array().unwrap() {
        assert_eq!(
            item["commitSeq"],
            node_seq(&rows, item["nodeId"].as_str().unwrap())
        );
    }
    assert_ne!(full["items"][0]["commitSeq"], full["items"][1]["commitSeq"]);

    let first = session.safe_points(None, None, Some(2)).unwrap();
    let cursor = first["cursor"].as_str().unwrap().to_owned();
    let second = session.safe_points(None, Some(&cursor), Some(2)).unwrap();
    assert_eq!(
        first["items"].as_array().unwrap().as_slice(),
        &full["items"].as_array().unwrap()[..2]
    );
    assert_eq!(
        second["items"].as_array().unwrap().as_slice(),
        &full["items"].as_array().unwrap()[2..4]
    );
    assert_eq!(second["branch"], first["branch"]);
    assert_eq!(second["untilCommit"], first["untilCommit"]);

    let mut walked = Vec::new();
    let mut cursor = None;
    loop {
        let page = session
            .safe_points(None, cursor.as_deref(), Some(2))
            .unwrap();
        walked.extend(ids(&page));
        cursor = page["cursor"].as_str().map(str::to_owned);
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(walked, ids(&full));

    let receipt = session
        .rewind(
            "page-fork",
            full["items"][0]["pointId"].as_str().unwrap(),
            first["branch"]["branchId"].as_str().unwrap(),
            first["branch"]["head"].as_str().unwrap(),
        )
        .unwrap();
    turn(&session, "after-page").await;
    let journal_seq = std::fs::read_to_string(journal_path(directory.path(), &session_id))
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter_map(|row| row["seq"].as_u64())
        .max()
        .unwrap();
    assert!(journal_seq > first["untilCommit"].as_u64().unwrap());
    assert_ne!(
        session.view().unwrap()["branch"]["branchId"],
        first["branch"]["branchId"]
    );
    assert_ne!(receipt["branch"]["branchId"], first["branch"]["branchId"]);
    let again = session
        .safe_points(None, Some(first["cursor"].as_str().unwrap()), Some(2))
        .unwrap();
    assert_eq!(
        again["items"], second["items"],
        "续页 item 不随之后的分叉漂移"
    );
    assert_eq!(again["branch"], first["branch"]);
    assert_eq!(again["untilCommit"], first["untilCommit"]);
    let stamp = |item: &Value| (item["branchId"].clone(), item["commitSeq"].clone());
    assert_eq!(
        again["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(stamp)
            .collect::<Vec<_>>(),
        second["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(stamp)
            .collect::<Vec<_>>()
    );

    drop(session);
    owner.close().await;
    let owner = server(directory.path());
    let reopened = open(&owner, &session_id).await;
    let cold = reopened
        .safe_points(None, Some(first["cursor"].as_str().unwrap()), Some(2))
        .unwrap();
    assert_eq!(cold, again);
    owner.close().await;
}
