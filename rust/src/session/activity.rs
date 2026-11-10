//! Fixed-path activity reads: one Journal boundary and the actual local runtime at that boundary.

use std::collections::BTreeMap;

use serde_json::{Value, json};

use super::fact_read::MaterialRead;
use super::facts::corrupt;
use super::history::HistorySnapshot;
use super::{MessageQuery, OPEN_TURNS, Session, SessionKind, SessionState};
use crate::core::model::observation;
use crate::core::surface::{ActivityRuntime, activity_view};
use crate::errors::{Error, Result};
use crate::records::attempt::select_attempts;
use crate::records::checkpoint::INVESTIGATION_PREFIX;

/// Optional conversation and fixed branch/head scope for an activity snapshot.
#[derive(Default, Debug, Clone, Copy)]
pub struct ActivityQuery<'a> {
    pub conversation_id: Option<&'a str>,
    pub branch_id: Option<&'a str>,
    pub head: Option<&'a str>,
}

impl Session {
    /// Read metadata activity from one selected path and the same local runtime boundary.
    ///
    /// The default selects the current path. Generation and loop reject explicit
    /// branch/head scopes. An absent conversation returns `conversation-not-found`
    /// (404); empty conversation, branch and head return `invalid-activity-scope`,
    /// `invalid-branch-id` and `invalid-head` (400), respectively.
    ///
    /// Current ownership, lifecycle and basic read permission are checked before
    /// projection and delivery, outside the state lock. Reentrant host callbacks
    /// cannot move this read to a newer commit or another branch. This operation
    /// does not read message bodies, artifacts or credentials, dispatch work or
    /// resume a cold session. Local content previews are not produced here.
    pub fn activity(&self, query: ActivityQuery<'_>) -> Result<Value> {
        let (snapshot, runtime) = {
            let state = self.lock();
            if self.closing() || state.journal.closed() {
                return Err(Error::new("session-closed", 503));
            }
            if matches!(state.kind, SessionKind::Generation | SessionKind::Loop)
                && (query.branch_id.is_some() || query.head.is_some())
            {
                return Err(Error::new("unsupported-capability", 400));
            }
            if query.conversation_id == Some("") {
                return Err(Error::new("invalid-activity-scope", 400));
            }
            if query.branch_id == Some("") {
                return Err(Error::new("invalid-branch-id", 400));
            }
            if query.head == Some("") {
                return Err(Error::new("invalid-head", 400));
            }
            let snapshot = HistorySnapshot::capture(
                &state,
                &MessageQuery {
                    branch_id: query.branch_id.map(str::to_owned),
                    head: query.head.map(str::to_owned),
                    ..Default::default()
                },
            )?;
            let runtime = capture_runtime(&state, &snapshot.records, &snapshot.order, &[])?;
            (snapshot, runtime)
        };
        let owner = &snapshot
            .records
            .get("session")
            .ok_or_else(|| Error::new("corrupt-session", 503))?["owner"];
        self.authorize_metadata_read(owner)?;
        let view = activity_view(
            &snapshot.records,
            &snapshot.order,
            snapshot.until_commit,
            &runtime,
            query.conversation_id,
        )?;
        // 真实预览:活草稿是进程状态,其材料闭包取当前日志边界——显式旧
        // head 的 activity 读取不因流式请求已提交而失败。
        self.authorize_read_partials(&view, owner)?;
        self.authorize_metadata_read(owner)?;
        Ok(view)
    }

    /// 读路径 partials 的逐项当前授权:每个 requestRef 复用原 model read 与
    /// 原 producers,全部复核,最后 owner 与生命周期;一次读取共享一份
    /// MaterialRead。空数组或无预览不授权。
    fn authorize_read_partials(&self, view: &Value, owner: &Value) -> Result<()> {
        let Some(partials) = view["partials"]
            .as_array()
            .filter(|partials| !partials.is_empty())
        else {
            return Ok(());
        };
        let (physical, order, seq) = {
            let state = self.lock();
            let order = state.journal.order().to_vec();
            let physical = state.journal.snapshot(None, None);
            let seq = state.journal.seq();
            (physical, order, seq)
        };
        let mut material = MaterialRead::new(self, owner, &physical);
        for preview in partials {
            let reference = preview["requestRef"].as_str().ok_or_else(corrupt)?;
            super::request_material::authorize_preview(
                self,
                reference,
                seq,
                &physical,
                &order,
                owner,
                &mut material,
            )?;
        }
        Ok(())
    }
}

/// Called under the original state lock; observations use state→observation order.
///
/// The records/order are one canonical boundary: the fixed branch snapshot for a
/// read, or the full physical commit for a success notice. 原终态 writer 已持锁
/// 的句柄经 `held` 的普通副本读取,不得重复加锁(不可重入)。
pub(super) fn capture_runtime(
    state: &SessionState,
    records: &BTreeMap<String, Value>,
    order: &[String],
    held: &[super::watch::HeldPreview],
) -> Result<ActivityRuntime> {
    let mut runtime = ActivityRuntime {
        active_tool_calls: state.active_tool_calls.clone(),
        ..Default::default()
    };
    let mut latest = BTreeMap::new();
    for attempt in select_attempts(records, order)? {
        let selected = latest.entry(attempt.request_reference).or_insert(attempt);
        if attempt.number > selected.number {
            *selected = attempt;
        }
    }
    for (reference, attempt) in &latest {
        let reference = *reference;
        if attempt.value["status"] == "pending"
            && state
                .attempt_observations
                .get(&(reference.to_owned(), attempt.number))
                .is_some_and(|handle| observation::lock(handle).active)
        {
            runtime.active_requests.insert(reference.to_owned());
        }
    }
    for (key, conversation) in records {
        if key == "conversation:main" {
            // A retained Submission or a persisted running turn alone is not a driver.
            let Some(request) = state.active.as_deref() else {
                continue;
            };
            let Some(input) = state.inputs.get(request) else {
                continue;
            };
            let Some(turn) = input["turnId"].as_str() else {
                continue;
            };
            if state
                .conversation
                .as_ref()
                .is_some_and(|live| live["conversationId"] == conversation["conversationId"])
                && records
                    .get(&format!("input:{request}"))
                    .is_some_and(|fixed| fixed["turnId"].as_str() == Some(turn))
                && driven_turn(state, records, turn)
            {
                runtime.active_turns.insert(turn.to_owned());
            }
        } else if key.starts_with(INVESTIGATION_PREFIX) {
            let Some(turn) = conversation["turnId"].as_str() else {
                continue;
            };
            if state
                .investigations
                .get(key)
                .is_some_and(|live| same_conversation(&live.conversation, conversation))
                && driven_turn(state, records, turn)
            {
                runtime.active_turns.insert(turn.to_owned());
            }
        } else if key.starts_with("conversation:child:") {
            let Some(turn) = conversation["turnId"].as_str() else {
                continue;
            };
            if state.children.get(key).is_some_and(|live| {
                same_conversation(&live.conversation, conversation)
                    && live.task.as_ref().is_some_and(|task| !task.is_finished())
            }) && open_turn(state, records, turn).is_some()
            {
                runtime.active_turns.insert(turn.to_owned());
            }
        }
    }
    // 本进程仍持有的预览草稿:保留资格由句柄自己决定(未丢弃且草稿非空),
    // 不以 pending/running 或 dispatch 活性为必要条件;只保留仍绑定该 ref
    // 当前 attempt 的草稿。writer 已持锁的句柄经 held 的普通副本读取。
    for (identity, handle) in &state.attempt_observations {
        if latest
            .get(identity.0.as_str())
            .is_none_or(|attempt| attempt.number != identity.1)
        {
            continue;
        }
        let blocks = match held.iter().find(|held| &held.identity == identity) {
            Some(held) => held.retained.then(|| held.blocks.clone()).flatten(),
            None => observation::lock(handle).preview().map(<[Value]>::to_vec),
        };
        if let Some(blocks) = blocks {
            runtime.partials.push(json!({
                "requestRef": identity.0,
                "attempt": identity.1,
                "blocks": blocks,
            }));
        }
    }
    Ok(runtime)
}

fn same_conversation(live: &Value, fixed: &Value) -> bool {
    live["conversationId"] == fixed["conversationId"] && live["turnId"] == fixed["turnId"]
}

fn open_turn<'a>(
    state: &'a SessionState,
    records: &BTreeMap<String, Value>,
    turn: &str,
) -> Option<&'a Value> {
    let live = state.turns.get(turn)?;
    let fixed = records.get(&format!("turn:{turn}"))?;
    (live["requestId"] == fixed["requestId"]
        && live["status"]
            .as_str()
            .is_some_and(|status| OPEN_TURNS.contains(&status))
        && fixed["status"]
            .as_str()
            .is_some_and(|status| OPEN_TURNS.contains(&status)))
    .then_some(live)
}

fn driven_turn(state: &SessionState, records: &BTreeMap<String, Value>, turn: &str) -> bool {
    open_turn(state, records, turn)
        .and_then(|turn| turn["requestId"].as_str())
        .and_then(|request| state.submissions.get(request))
        .is_some_and(|submission| submission.is_driving())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::json;

    use super::*;
    use crate::storage::Journal;
    use crate::{
        AgentServer, Decision, GenerationChannel, ServerOptions, define_generation_channel,
    };

    fn change(id: &str, value: Value) -> Value {
        json!({"id":id,"value":value})
    }

    #[test]
    fn stale_or_inactive_observations_cannot_mark_the_current_attempt_running() {
        let directory = tempfile::tempdir().unwrap();
        let mut journal = Journal::open(directory.path().join("session.jsonl")).unwrap();
        journal
            .append(&[
                change("session", json!({"kind":"generation"})),
                change("attempt:a:1", json!({"number":1,"status":"pending"})),
                change("attempt:a", json!({"number":2,"status":"pending"})),
                change("attempt:a:2", json!({"number":2,"status":"pending"})),
            ])
            .unwrap();
        let mut state = SessionState::new(journal, SessionKind::Generation);
        let stale = state.observe_attempt("a", 1).unwrap();
        observation::lock(&stale).active = true;
        let fixed = HistorySnapshot::capture(&state, &MessageQuery::default()).unwrap();
        assert!(
            capture_runtime(&state, &fixed.records, &fixed.order, &[])
                .unwrap()
                .active_requests
                .is_empty()
        );
        let current = state.observe_attempt("a", 2).unwrap();
        assert!(
            capture_runtime(&state, &fixed.records, &fixed.order, &[])
                .unwrap()
                .active_requests
                .is_empty()
        );
        observation::lock(&current).active = true;
        assert_eq!(
            capture_runtime(&state, &fixed.records, &fixed.order, &[])
                .unwrap()
                .active_requests,
            ["a".to_owned()].into_iter().collect()
        );
        // The authoritative terminal wins over the legacy pending form, even
        // when the previous local handle has not yet been cleaned up.
        state
            .journal
            .append(&[change(
                "attempt:a:2",
                json!({"number":2,"status":"succeeded"}),
            )])
            .unwrap();
        let terminal = HistorySnapshot::capture(&state, &MessageQuery::default()).unwrap();
        assert!(
            capture_runtime(&state, &terminal.records, &terminal.order, &[])
                .unwrap()
                .active_requests
                .is_empty()
        );
    }

    #[tokio::test]
    async fn fixed_persistent_owner_is_required_even_when_live_principal_would_authorize() {
        for (owner, expected) in [
            (
                json!({"namespace":"test","id":"alice","display":"other"}),
                None,
            ),
            (
                json!({"namespace":"test","id":"bob"}),
                Some(("forbidden", 403)),
            ),
            (
                json!({"namespace":"other","id":"alice"}),
                Some(("forbidden", 403)),
            ),
            (
                json!({"namespace":"test","id":null}),
                Some(("corrupt-session", 503)),
            ),
            (Value::Null, Some(("corrupt-session", 503))),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let server = AgentServer::create(ServerOptions {
                data_dir:directory.path().into(), channels:vec![define_generation_channel(GenerationChannel {
                    name:"gen".into(), version:"1".into(), model:"prov/text".into(), instructions:"Answer".into(),
                    ..Default::default()
                }).unwrap().into()], mcp_sources: Vec::new(), registered_tools:vec![],
                providers:vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
                    "auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]})],
                authorize:Arc::new(|_| Decision::Allow),
                resolve_credential:Arc::new(|_, _| panic!("metadata must not resolve credentials")), protocol:None,
            }).unwrap();
            let session = server
                .create_session(
                    "gen",
                    &uuid::Uuid::new_v4().to_string(),
                    json!({"namespace":"test","id":"alice"}),
                    None,
                )
                .await
                .unwrap();
            let mut record = session.lock().journal.records()["session"].clone();
            record["owner"] = owner;
            session
                .lock()
                .journal
                .append(&[change("session", record)])
                .unwrap();
            let before = std::fs::read(session.lock().journal.path()).unwrap();
            match expected {
                Some((code, status)) => {
                    let error = session.activity(ActivityQuery::default()).unwrap_err();
                    assert_eq!((error.code.as_str(), error.status), (code, status));
                }
                None => {
                    session.activity(ActivityQuery::default()).unwrap();
                }
            }
            assert_eq!(
                std::fs::read(session.lock().journal.path()).unwrap(),
                before
            );
            server.close().await;
        }
    }
}
