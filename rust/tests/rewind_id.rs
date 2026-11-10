//! Rewind owns operationId validation independently of Journal record namespaces.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Decision, Error, InteractiveChannel, ModelStream, Protocol,
    ServerOptions, Session, define_interactive_channel,
};

const WAIT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Script(AtomicUsize);

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(Box::pin(futures_util::stream::once(async {
            Ok(json!({"type": "result", "text": "answer", "stop": "stop"}))
        })))
    }
}

async fn open(
    directory: &Path,
    id: &str,
    script: Arc<Script>,
    authorize: Authorize,
) -> (AgentServer, Arc<Session>) {
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat".into(),
        ..Default::default()
    })
    .unwrap();
    let owner = AgentServer::create(ServerOptions {
        data_dir: directory.into(),
        channels: vec![channel.into()],
        mcp_sources: Vec::new(), registered_tools: vec![],
        providers: vec![json!({"id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}]})],
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(script),
    })
    .unwrap();
    let session = tokio::time::timeout(
        WAIT,
        owner.create_session(
            "chat",
            id,
            json!({"namespace": "test", "id": "alice"}),
            None,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    (owner, session)
}

fn records(bytes: &[u8]) -> BTreeMap<String, Value> {
    let mut records = BTreeMap::new();
    for line in std::str::from_utf8(bytes).unwrap().lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        for change in row["changes"].as_array().unwrap() {
            records.insert(
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            );
        }
    }
    records
}

#[tokio::test]
async fn legal_operation_ids_keep_their_full_identity_in_receipts() {
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let script = Arc::new(Script::default());
    let (owner, session) = open(
        directory.path(),
        &id,
        script.clone(),
        Arc::new(|_| Decision::Allow),
    )
    .await;
    let submission = session.submit("source", "original input").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    let file = directory.path().join("chat").join(format!("{id}.jsonl"));

    for length in [1, 120, 121, 128] {
        let operation_id = if length == 1 {
            "0".into()
        } else {
            format!("A_.:-{}", "z".repeat(length - 5))
        };
        let points = session.safe_points(None, None, None).unwrap();
        let point = points["items"].as_array().unwrap().last().unwrap();
        let before = std::fs::read(&file).unwrap();
        let receipt = session
            .rewind(
                &operation_id,
                point["pointId"].as_str().unwrap(),
                points["branch"]["branchId"].as_str().unwrap(),
                points["branch"]["head"].as_str().unwrap(),
            )
            .unwrap();
        assert_eq!(receipt["operationId"], operation_id, "{length}");
        assert_eq!(receipt["created"], true);
        assert_eq!(receipt["from"], points["branch"]);
        assert_eq!(receipt["branch"]["head"], point["nodeId"]);
        let after = std::fs::read(&file).unwrap();
        let last: Value = serde_json::from_slice(after[before.len()..].trim_ascii()).unwrap();
        assert_eq!(last["changes"].as_array().unwrap().len(), 4);
        let stored = records(&after);
        let key = format!("rewind:{operation_id}");
        let mut expected = receipt.clone();
        expected.as_object_mut().unwrap().remove("created");
        assert_eq!(
            stored[&key], expected,
            "{length}: original identity is durable"
        );
        assert_eq!(stored["current"], receipt["branch"]);
        assert_eq!(
            stored
                .keys()
                .filter(|key| key.starts_with("input:"))
                .count(),
            1
        );
        assert_eq!(
            session.safe_points(None, None, None).unwrap()["branch"],
            receipt["branch"]
        );
        assert_eq!(
            script.0.load(Ordering::SeqCst),
            1,
            "rewind does not dispatch"
        );
    }
    tokio::time::timeout(WAIT, owner.close()).await.unwrap();
}

#[tokio::test]
async fn invalid_operation_ids_return_one_error_without_publishing() {
    let mut failures = Vec::new();
    for operation_id in [
        "r".repeat(129),
        "".into(),
        "_first".into(),
        ".first".into(),
        ":first".into(),
        "-first".into(),
        "bad/id".into(),
        "bad id".into(),
        "é".into(),
        "r汉".into(),
        "bad\nid".into(),
        "id\n".into(),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        let script = Arc::new(Script::default());
        let (owner, session) = open(
            directory.path(),
            &id,
            script.clone(),
            Arc::new(|_| Decision::Allow),
        )
        .await;
        let points = session.safe_points(None, None, None).unwrap();
        let point = points["items"][0]["pointId"].as_str().unwrap();
        let file = directory.path().join("chat").join(format!("{id}.jsonl"));
        let before = std::fs::read(&file).unwrap();
        let result = session.rewind(
            &operation_id,
            point,
            points["branch"]["branchId"].as_str().unwrap(),
            points["branch"]["head"].as_str().unwrap(),
        );
        if !matches!(&result, Err(error) if error.code == "invalid-request-id" && error.status == 400)
        {
            failures.push(format!("{operation_id:?}: {result:?}"));
        }
        let after = std::fs::read(&file).unwrap();
        if after != before
            || session.safe_points(None, None, None).unwrap() != points
            || records(&after).keys().any(|key| key.starts_with("rewind:"))
            || script.0.load(Ordering::SeqCst) != 0
        {
            failures.push(format!(
                "{operation_id:?}: changed journal/head/receipt or dispatched"
            ));
        }
        tokio::time::timeout(WAIT, owner.close()).await.unwrap();
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
async fn longest_operation_id_replay_keeps_current_authority_and_cold_receipt() {
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let operation_id = format!("A_.:-{}", "z".repeat(123));
    let script = Arc::new(Script::default());
    let policy = Arc::new(Mutex::new((String::new(), 0)));
    let actions = Arc::new(Mutex::new(Vec::<String>::new()));
    let authorize: Authorize = {
        let policy = Arc::clone(&policy);
        let actions = Arc::clone(&actions);
        Arc::new(move |access| {
            let action = access["action"].as_str().unwrap();
            actions.lock().unwrap().push(action.into());
            let policy = policy.lock().unwrap();
            if action == policy.0 {
                match policy.1 {
                    1 => Decision::Deny,
                    2 => Decision::Unknown,
                    _ => Decision::Allow,
                }
            } else {
                Decision::Allow
            }
        })
    };
    let (owner, session) = open(directory.path(), &id, script.clone(), authorize.clone()).await;
    let submission = session.submit("source", "original input").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    let points = session.safe_points(None, None, None).unwrap();
    let items = points["items"].as_array().unwrap();
    let start = items.first().unwrap()["pointId"].as_str().unwrap();
    let point = items.last().unwrap()["pointId"].as_str().unwrap();
    assert_ne!(start, point);
    let branch = points["branch"]["branchId"].as_str().unwrap();
    let head = points["branch"]["head"].as_str().unwrap();
    let first = session.rewind(&operation_id, point, branch, head).unwrap();
    let later = session
        .rewind(
            "later",
            start,
            first["branch"]["branchId"].as_str().unwrap(),
            first["branch"]["head"].as_str().unwrap(),
        )
        .unwrap();
    let current = later["branch"].clone();
    assert_ne!(first["branch"], current);
    let file = directory.path().join("chat").join(format!("{id}.jsonl"));
    let stable = std::fs::read(&file).unwrap();
    let mut expected = first;
    expected["created"] = json!(false);
    assert_eq!(
        session.rewind(&operation_id, point, branch, head).unwrap(),
        expected
    );
    assert_eq!(
        session.safe_points(None, None, None).unwrap()["branch"],
        current
    );
    assert_eq!(std::fs::read(&file).unwrap(), stable);
    tokio::time::timeout(WAIT, owner.close()).await.unwrap();
    drop(session);

    let (owner, session) = open(directory.path(), &id, script.clone(), authorize).await;
    assert_eq!(std::fs::read(&file).unwrap(), stable);
    assert_eq!(
        session.safe_points(None, None, None).unwrap()["branch"],
        current
    );
    for action in ["rewind", "read"] {
        for (decision, code, status) in [
            (0, "", 0),
            (1, "forbidden", 403),
            (2, "authorization-unavailable", 503),
        ] {
            *policy.lock().unwrap() = (action.into(), decision);
            actions.lock().unwrap().clear();
            let result = session.rewind(&operation_id, point, branch, head);
            if decision == 0 {
                assert_eq!(result.unwrap(), expected);
            } else {
                let error = result.unwrap_err();
                assert_eq!(
                    (error.code.as_str(), error.status),
                    (code, status),
                    "{action}/{decision}"
                );
            }
            let observed = actions.lock().unwrap().clone();
            assert_eq!(observed.first().map(String::as_str), Some("rewind"));
            assert_eq!(
                observed.iter().any(|action| action == "read"),
                action != "rewind" || decision == 0
            );
            assert_eq!(std::fs::read(&file).unwrap(), stable);
            assert_eq!(script.0.load(Ordering::SeqCst), 1);
        }
    }
    for decision in [1, 2] {
        *policy.lock().unwrap() = ("rewind".into(), decision);
        let error = session
            .rewind(&operation_id, start, branch, head)
            .unwrap_err();
        assert_eq!(
            error.code,
            if decision == 1 {
                "forbidden"
            } else {
                "authorization-unavailable"
            }
        );
        *policy.lock().unwrap() = ("read".into(), decision);
        for (point, branch, head) in [
            (start, branch, head),
            (point, "different-branch", head),
            (point, branch, "different-head"),
        ] {
            actions.lock().unwrap().clear();
            let error = session
                .rewind(&operation_id, point, branch, head)
                .unwrap_err();
            assert_eq!(
                (error.code.as_str(), error.status),
                ("rewind-id-conflict", 409)
            );
            assert_eq!(
                *actions.lock().unwrap(),
                ["rewind"],
                "conflict precedes target reads"
            );
            assert_eq!(std::fs::read(&file).unwrap(), stable);
        }
    }
    *policy.lock().unwrap() = (String::new(), 0);
    assert_eq!(
        session.rewind(&operation_id, point, branch, head).unwrap(),
        expected
    );
    assert_eq!(
        session.safe_points(None, None, None).unwrap()["branch"],
        current
    );
    assert_eq!(records(&std::fs::read(&file).unwrap())["current"], current);
    assert_eq!(std::fs::read(&file).unwrap(), stable);
    assert_eq!(script.0.load(Ordering::SeqCst), 1);
    tokio::time::timeout(WAIT, owner.close()).await.unwrap();
}
