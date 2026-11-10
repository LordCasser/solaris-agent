//! Public usage reads capture one physical snapshot and authorize it outside the state lock.

use serde_json::{Value, json};

use super::{Decision, Session};
use crate::core::surface::usage_view;
use crate::errors::{Error, Result};

/// Optional input and program investigation scope for a session usage read.
#[derive(Default, Debug, Clone, Copy)]
pub struct UsageQuery<'a> {
    pub request_id: Option<&'a str>,
    pub investigation_ref: Option<&'a str>,
}

impl Session {
    /// Read committed usage from every physical branch at one fixed commit sequence.
    ///
    /// Requires current ownership and basic session read permission before projection
    /// and delivery. Authorization callbacks run outside the state lock and may
    /// reenter the session; their commits never enter this response. This read does
    /// not load message bodies, artifacts, credentials or execution configuration.
    ///
    /// Closed sessions return `session-closed` (503); current read denial returns
    /// `forbidden` (403), and an unknown decision returns `authorization-unavailable`
    /// (503). Invalid scopes return `invalid-usage-scope` (400), absent scopes return
    /// `usage-scope-not-found` (404), and corrupt facts or overflowing sums return
    /// `corrupt-session` or `usage-overflow` (503).
    pub fn usage(&self, query: UsageQuery<'_>) -> Result<Value> {
        let (records, order, seq) = {
            let state = self.lock();
            if self.closing() || state.journal.closed() {
                return Err(Error::new("session-closed", 503));
            }
            (
                state.journal.records().clone(),
                state.journal.order().to_vec(),
                state.journal.seq(),
            )
        };
        let owner = &records.get("session").ok_or_else(corrupt)?["owner"];
        self.authorize_metadata_read(owner)?;
        let view = usage_view(
            &records,
            &order,
            seq,
            query.request_id,
            query.investigation_ref,
        )?;
        self.authorize_metadata_read(owner)?;
        Ok(view)
    }

    pub(super) fn authorize_metadata_read(&self, owner: &Value) -> Result<()> {
        self.check_metadata_reader(owner)?;
        let access = json!({
            "action": "read",
            "channel": self.channel().name(),
            "sessionId": self.session_id(),
            "principal": self.principal(),
            "sources": [],
        });
        let decision = (self.authorize())(&access);
        // The host may synchronously close the session while authorizing. Keep
        // ownership tied to the original snapshot, never a newer Journal value.
        self.check_metadata_reader(owner)?;
        match decision {
            Decision::Allow => Ok(()),
            Decision::Deny => Err(Error::new("forbidden", 403)),
            Decision::Unknown => Err(Error::new("authorization-unavailable", 503)),
        }
    }

    pub(super) fn check_metadata_reader(&self, owner: &Value) -> Result<()> {
        if self.closing() || self.lock().journal.closed() {
            return Err(Error::new("session-closed", 503));
        }
        let namespace = owner["namespace"].as_str();
        let id = owner["id"].as_str();
        let (Some(namespace), Some(id)) = (namespace, id) else {
            return Err(corrupt());
        };
        if self.principal()["namespace"].as_str() != Some(namespace)
            || self.principal()["id"].as_str() != Some(id)
        {
            return Err(Error::new("forbidden", 403));
        }
        Ok(())
    }
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, Weak};

    use async_trait::async_trait;
    use serde_json::{Value, json};

    use super::UsageQuery;
    use crate::{
        AgentServer, Authorize, Decision, Error, GenerationChannel, ModelStream, Protocol,
        ServerOptions, Session, define_generation_channel,
    };

    struct NeverDispatch;

    #[async_trait]
    impl Protocol for NeverDispatch {
        async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
            panic!("usage must never dispatch a model");
        }
    }

    async fn open(path: &Path, authorize: Authorize) -> (AgentServer, Arc<Session>) {
        let server = AgentServer::create(ServerOptions {
            data_dir: path.into(),
            channels: vec![define_generation_channel(GenerationChannel {
                name: "gen".into(), version: "1".into(), model: "prov/text".into(),
                instructions: "Answer".into(), ..Default::default()
            }).unwrap().into()],
            providers: vec![json!({"id":"prov", "type":"chat-completions",
                "baseUrl":"https://example.invalid/v1", "auth":{"scheme":"bearer","credentialRef":"key"}, "models":[{"id":"text", "contextTokens":8192, "maxOutputTokens":512}]})],
            authorize,
            resolve_credential: Arc::new(|_, _| panic!("usage must never resolve credentials")),
            protocol: Some(Arc::new(NeverDispatch)), mcp_sources: Vec::new(), registered_tools: vec![],
        }).unwrap();
        let session = server
            .create_session(
                "gen",
                &uuid::Uuid::new_v4().to_string(),
                json!({"namespace":"test", "id":"alice", "display":"original"}),
                None,
            )
            .await
            .unwrap();
        (server, session)
    }

    fn change(id: &str, value: Value) -> Value {
        json!({"id": id, "value": value})
    }

    fn attempt(input: u64) -> Value {
        json!({"number":1, "status":"failed", "error":{"code":"transport"},
            "usage":{"input":input,"output":0}, "finalFields":["input","output"]})
    }

    fn seed(session: &Session) {
        // Actual Journal commits exercise the public reader without depending on
        // the concurrent model observation writer. Body references deliberately
        // have no corresponding artifacts; usage must only read numeric facts.
        session.lock().journal.append(&[
            change("input:r1", json!({"requestId":"r1", "status":"failed", "content":{"textRef":"missing"}})),
            change("request:a", json!({"requestRef":"a", "model":"original/catalog", "origin":"generation",
                "purpose":"answer", "owner":{"submissionId":"r1"}, "messages":{"valueRef":"missing"}})),
            change("attempt:a:1", attempt(2)),
        ]).unwrap();
    }

    fn bytes(session: &Session) -> Vec<u8> {
        std::fs::read(session.lock().journal.path()).unwrap()
    }

    #[tokio::test]
    async fn callbacks_reenter_real_commits_without_changing_the_fixed_snapshot() {
        let directory = tempfile::tempdir().unwrap();
        let target = Arc::new(Mutex::new(Weak::<Session>::new()));
        let reads = Arc::new(AtomicUsize::new(0));
        let observed = Arc::new(Mutex::new(Vec::new()));
        let authorize: Authorize = {
            let target = Arc::clone(&target);
            let reads = Arc::clone(&reads);
            let observed = Arc::clone(&observed);
            Arc::new(move |access| {
                if access["action"] == "read" {
                    observed.lock().unwrap().push(access.clone());
                    if reads.fetch_add(1, Ordering::SeqCst) == 0 {
                        let session = target.lock().unwrap().upgrade().unwrap();
                        session
                            .lock()
                            .journal
                            .append(&[change("attempt:a:1", attempt(9))])
                            .unwrap();
                    }
                }
                Decision::Allow
            })
        };
        let (server, session) = open(directory.path(), authorize).await;
        *target.lock().unwrap() = Arc::downgrade(&session);
        seed(&session);
        let seq = session.lock().journal.seq();
        let view = session.usage(UsageQuery::default()).unwrap();
        assert_eq!(view["snapshot"]["commitSeq"], seq);
        assert_eq!(view["totals"]["tokens"]["total"], 2);
        assert_eq!(session.lock().journal.seq(), seq + 1);
        assert_eq!(reads.load(Ordering::SeqCst), 2);
        assert_eq!(
            session.usage(UsageQuery::default()).unwrap()["totals"]["tokens"]["total"],
            9
        );
        for access in observed.lock().unwrap().iter() {
            assert_eq!(access["sources"], json!([]));
            assert!(access.get("model").is_none());
            assert!(access.get("tool").is_none());
            assert_eq!(
                access["principal"],
                json!({"namespace":"test","id":"alice","display":"original"})
            );
        }
        server.close().await;
    }

    #[tokio::test]
    async fn either_authorization_can_deny_or_be_unknown_without_writing_business_state() {
        for at in [1, 2] {
            for (decision, code, status) in [
                (Decision::Deny, "forbidden", 403),
                (Decision::Unknown, "authorization-unavailable", 503),
            ] {
                let directory = tempfile::tempdir().unwrap();
                let reads = Arc::new(AtomicUsize::new(0));
                let authorize: Authorize = {
                    let reads = Arc::clone(&reads);
                    Arc::new(move |access| {
                        if access["action"] == "read"
                            && reads.fetch_add(1, Ordering::SeqCst) + 1 == at
                        {
                            decision
                        } else {
                            Decision::Allow
                        }
                    })
                };
                let (server, session) = open(directory.path(), authorize).await;
                seed(&session);
                let before = bytes(&session);
                let records = session.lock().journal.records().clone();
                let error = session.usage(UsageQuery::default()).unwrap_err();
                assert_eq!((error.code.as_str(), error.status), (code, status));
                assert_eq!(reads.load(Ordering::SeqCst), at);
                assert_eq!(bytes(&session), before);
                assert_eq!(session.lock().journal.records(), &records);
                server.close().await;
            }
        }
    }

    #[tokio::test]
    async fn callbacks_closing_or_closed_at_either_check_never_deliver_or_mutate_records() {
        for at in [1, 2] {
            for close_journal in [false, true] {
                let directory = tempfile::tempdir().unwrap();
                let target = Arc::new(Mutex::new(Weak::<Session>::new()));
                let reads = Arc::new(AtomicUsize::new(0));
                let authorize: Authorize = {
                    let target = Arc::clone(&target);
                    let reads = Arc::clone(&reads);
                    Arc::new(move |access| {
                        if access["action"] == "read"
                            && reads.fetch_add(1, Ordering::SeqCst) + 1 == at
                        {
                            let session = target.lock().unwrap().upgrade().unwrap();
                            if close_journal {
                                session.lock().journal.close();
                            } else {
                                session.begin_close();
                            }
                        }
                        Decision::Allow
                    })
                };
                let (server, session) = open(directory.path(), authorize).await;
                *target.lock().unwrap() = Arc::downgrade(&session);
                seed(&session);
                let before = bytes(&session);
                let records = session.lock().journal.records().clone();
                let error = session.usage(UsageQuery::default()).unwrap_err();
                assert_eq!((error.code.as_str(), error.status), ("session-closed", 503));
                assert_eq!(reads.load(Ordering::SeqCst), at);
                assert_eq!(bytes(&session), before);
                assert_eq!(session.lock().journal.records(), &records);
                // Closed before entry also rejects without another host callback.
                assert_eq!(
                    session.usage(UsageQuery::default()).unwrap_err().code,
                    "session-closed"
                );
                assert_eq!(reads.load(Ordering::SeqCst), at);
                server.close().await;
            }
        }
    }

    #[tokio::test]
    async fn public_constructor_empty_string_identities_can_read_usage() {
        for principal in [
            json!({"namespace":"", "id":"alice"}),
            json!({"namespace":"test", "id":""}),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let (server, _) = open(directory.path(), Arc::new(|_| Decision::Allow)).await;
            let session = server
                .create_session("gen", &uuid::Uuid::new_v4().to_string(), principal, None)
                .await
                .unwrap();
            let before = bytes(&session);
            let usage = session.usage(UsageQuery::default()).unwrap();
            assert_eq!(usage["totals"]["attempts"], 0);
            assert_eq!(usage["totals"]["tokens"]["total"], 0);
            assert_eq!(bytes(&session), before);
            server.close().await;
        }
    }

    #[tokio::test]
    async fn the_original_owner_requires_valid_identity_and_matches_only_namespace_and_id() {
        for (owner, expected) in [
            (
                json!({"namespace":"test","id":"alice","display":"different"}),
                None,
            ),
            (
                json!({"namespace":"other","id":"alice"}),
                Some(("forbidden", 403)),
            ),
            (
                json!({"namespace":"test","id":"bob"}),
                Some(("forbidden", 403)),
            ),
            (
                json!({"namespace":"","id":"alice"}),
                Some(("forbidden", 403)),
            ),
            (
                json!({"namespace":"test","id":null}),
                Some(("corrupt-session", 503)),
            ),
            (Value::Null, Some(("corrupt-session", 503))),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let reads = Arc::new(AtomicUsize::new(0));
            let authorize: Authorize = {
                let reads = Arc::clone(&reads);
                Arc::new(move |access| {
                    if access["action"] == "read" {
                        reads.fetch_add(1, Ordering::SeqCst);
                    }
                    Decision::Allow
                })
            };
            let (server, session) = open(directory.path(), authorize).await;
            let mut record = session.lock().journal.records()["session"].clone();
            record["owner"] = owner;
            session
                .lock()
                .journal
                .append(&[change("session", record)])
                .unwrap();
            let before = bytes(&session);
            match expected {
                Some((code, status)) => {
                    let error = session.usage(UsageQuery::default()).unwrap_err();
                    assert_eq!((error.code.as_str(), error.status), (code, status));
                    assert_eq!(reads.load(Ordering::SeqCst), 0);
                }
                None => {
                    session.usage(UsageQuery::default()).unwrap();
                }
            }
            assert_eq!(bytes(&session), before);
            server.close().await;
        }
    }
}
