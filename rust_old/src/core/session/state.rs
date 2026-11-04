//! Session runtime state and the durable commit pipeline.

use crate::{
    Error, Result,
    core::{
        context::history::{Changes, history_changes},
        execution::delegation::{self, scoped_live},
        projection::{project_input, public_message},
        records::{
            binding::{
                binding_config, config_for_input, input_binding_config, input_for_submission,
            },
            timeline::{branched, current_branch, on_current},
        },
        server::{AgentServer, Authorization, Inner},
        storage::journal::{Journal, Records},
    },
    util::{array, err, now, number, owned, record, set, text, uid},
};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::{Arc, Mutex, Weak},
};
use tokio::{
    sync::{broadcast, watch},
    task::JoinHandle,
};

tokio::task_local! {
    pub(crate) static CONVERSATION_SCOPE: String;
}

fn shared_limit(records: &Records, input: &Value, name: &str) -> Option<u64> {
    let init = records.get("init")?;
    let config = input_binding_config(init, records, input).ok()?;
    config["configuration"]["limits"].get(name)?;
    Some(
        input["configuration"]["limits"][name]
            .as_u64()
            .unwrap_or(number(&config["limits"][name])),
    )
}
pub(crate) fn shared_budget_exceeded(
    records: &Records,
    id: &str,
    changes: &Changes,
) -> Option<&'static str> {
    let input = records.get(&format!("input:{id}"))?;
    let submission = &input["submissionId"];
    let model_limit = shared_limit(records, input, "maxModelCalls");
    let model_count = records
        .iter()
        .filter(|(key, request)| {
            key.starts_with("request:")
                && request["owner"]["submissionId"] == *submission
                && request["replaces"].is_null()
        })
        .count() as u64;
    let new_models = changes
        .iter()
        .filter(|(key, request)| {
            key.starts_with("request:")
                && !records.contains_key(key)
                && request["owner"]["submissionId"] == *submission
                && request["replaces"].is_null()
        })
        .count() as u64;
    if model_limit.is_some_and(|limit| model_count.saturating_add(new_models) > limit) {
        return Some("model-call-limit");
    }
    let tool_limit = shared_limit(records, input, "maxToolCalls");
    let tool_count = records
        .iter()
        .filter(|(key, call)| key.starts_with("call:") && call["submissionId"] == *submission)
        .count() as u64;
    let new_tools = changes
        .iter()
        .filter(|(key, call)| {
            key.starts_with("call:")
                && !records.contains_key(key)
                && call["submissionId"] == *submission
        })
        .count() as u64;
    tool_limit
        .is_some_and(|limit| tool_count.saturating_add(new_tools) > limit)
        .then_some("tool-call-limit")
}
pub(crate) fn root_stop_changes(records: &Records, id: &str, status: &str, code: &str) -> Changes {
    let Some(input) = records.get(&format!("input:{id}")) else {
        return vec![];
    };
    if !input["stop"].is_null() || !input["terminal"].is_null() {
        return vec![];
    }
    let (status, code) = if number(&input["deadlineAt"]) <= now() {
        ("cancelled", "deadline")
    } else {
        (status, code)
    };
    let stop = json!({"status":status,"code":code});
    let mut changes = vec![(format!("input:{id}"), set(input, "stop", stop.clone()))];
    if records["init"]["kind"] == "interactive" {
        for (key, queued) in records
            .iter()
            .filter(|(key, item)| key.starts_with("input:") && item["delivery"] == "queued")
        {
            let mut discarded = queued.clone();
            discarded["delivery"] = json!("discarded");
            discarded["terminal"] = json!({"status":"discarded","code":code});
            discarded["terminalAt"] = json!(now());
            changes.push((key.clone(), discarded));
        }
    }
    changes
}
pub(crate) fn conversation_changes(c: &Value, mut messages: Vec<Value>) -> Result<Changes> {
    let count = number(&c["messageCount"]) as usize;
    for m in &mut messages {
        if !c["turn"].is_null() {
            m["turnId"] = c["turn"]["id"].clone();
        }
    }
    let mut changes = vec![(
        format!("conversation:{}", text(&c["key"])),
        set(c, "messageCount", json!(count + messages.len())),
    )];
    changes.extend(history_changes(text(&c["id"]), count, messages));
    Ok(changes)
}
pub(crate) struct Runtime {
    pub(crate) journal: Journal,
    pub(crate) ready: bool,
    pub(crate) blocked: String,
    pub(crate) deleted: bool,
    pub(crate) epoch: u64,
    pub(crate) observer_generation: u64,
    pub(crate) worker: Option<JoinHandle<()>>,
    pub(crate) timer: Option<JoinHandle<()>>,
    pub(crate) partial: Value,
    pub(crate) previews: HashMap<String, Value>,
}
pub(crate) fn state_notice(state: &Runtime, changed: &[String], messages: Vec<Value>) -> Value {
    let inputs = state
        .journal
        .records
        .iter()
        .filter(|(k, i)| {
            k.starts_with("input:") && (i["terminal"].is_null() || changed.contains(k))
        })
        .map(|(_, i)| project_input(state, i))
        .collect::<Vec<_>>();
    json!({"type":"change","changed":changed,"inputs":inputs,"messages":messages,"partial":state.partial})
}
pub(crate) fn add_timeline(records: &Records, changes: &mut Changes, seq: u64) -> Result<()> {
    let init = changes
        .iter()
        .find(|(k, _)| k == "init")
        .map(|(_, v)| v)
        .or_else(|| records.get("init"))
        .cloned();
    if !init
        .as_ref()
        .is_some_and(|i| ["interactive", "workflow"].contains(&text(&i["kind"])))
        || changes.iter().any(|(k, _)| k == "timeline-current")
    {
        return Ok(());
    }
    let first = !records.contains_key("timeline-current");
    let branch = if first {
        json!({"branchId":uid(),"head":Value::Null})
    } else {
        current_branch(records)
    };
    let head = uid();
    for (key, value) in changes.iter_mut() {
        if key.starts_with("input:")
            && !value["terminal"].is_null()
            && value["historyHead"].is_null()
        {
            value["historyHead"] = json!(head);
        }
    }
    let main = changes
        .iter()
        .find(|(k, _)| k == "conversation:main")
        .map(|(_, v)| v)
        .or_else(|| records.get("conversation:main"))
        .cloned()
        .unwrap_or(Value::Null);
    let auth_refs = changes
        .iter()
        .filter(|(k, v)| {
            k.starts_with("call:")
                && !v["evidence"].is_null()
                && records.get(k).is_none_or(|old| old["evidence"].is_null())
        })
        .map(|(k, _)| k.clone())
        .collect::<Vec<_>>();
    let binding_id = changes
        .iter()
        .find(|(key, _)| key == "session-binding")
        .and_then(|(_, binding)| binding["bindingId"].as_str())
        .or_else(|| {
            changes
                .iter()
                .find(|(key, value)| key.starts_with("input:") && !value["bindingId"].is_null())
                .and_then(|(_, input)| input["bindingId"].as_str())
        })
        .or_else(|| {
            records
                .get("session-binding")
                .and_then(|binding| binding["bindingId"].as_str())
        })
        .unwrap_or("initial");
    let mut saved = json!({"authRefs":auth_refs,"head":head,"parent":branch["head"],"branchId":branch["branchId"],"commitSeq":seq,"conversation":main,"bindingId":binding_id});
    let configuration = changes
        .iter()
        .find(|(key, _)| key == "session-configuration")
        .map(|(_, value)| value)
        .or_else(|| records.get("session-configuration"))
        .cloned()
        .unwrap_or_else(|| json!({}));
    saved["configuration"] = configuration.clone();
    let mut safe = None;
    if first && init.as_ref().unwrap()["kind"] == "interactive" {
        safe = Some(("interactive-start", Value::Null, Value::Null));
    }
    for (key, value) in changes.iter() {
        if key.starts_with("input:")
            && !value["terminal"].is_null()
            && init.as_ref().unwrap()["kind"] == "interactive"
            && value["delivery"] != "discarded"
            && !main["turn"]["terminal"].is_null()
        {
            safe = Some(("interactive-turn", value.clone(), Value::Null));
        }
        if key.starts_with("workflow:") && value["active"].is_null() && value["candidate"].is_null()
        {
            let changed = records
                .get(key)
                .is_none_or(|old| old["revision"] != value["revision"]);
            if changed {
                let submission = key.strip_prefix("workflow:").unwrap();
                let input = changes
                    .iter()
                    .find(|(k, v)| k.starts_with("input:") && v["submissionId"] == submission)
                    .map(|(_, v)| v.clone())
                    .or_else(|| {
                        records
                            .iter()
                            .find(|(k, v)| {
                                k.starts_with("input:") && v["submissionId"] == submission
                            })
                            .map(|(_, v)| v.clone())
                    });
                if let Some(input) = input {
                    safe = Some((
                        if number(&value["revision"]) == 0 {
                            "workflow-start"
                        } else {
                            "workflow-checkpoint"
                        },
                        input,
                        value.clone(),
                    ));
                }
            }
        }
    }
    if let Some((kind, input, workflow)) = safe {
        let point = uid();
        saved["pointId"] = json!(point);
        saved["safeKind"] = json!(kind);
        let point_binding = input
            .get("bindingId")
            .and_then(Value::as_str)
            .unwrap_or(binding_id);
        changes.push((format!("safe-point:{point}"),json!({"pointId":point,"branchId":branch["branchId"],"head":head,"commitSeq":seq,"kind":kind,"requestId":input["requestId"],"input":input,"workflow":workflow,"conversation":main,"configuration":configuration,"bindingId":point_binding})));
    }
    changes.push((format!("timeline-node:{head}"), saved));
    changes.push((
        "timeline-current".into(),
        json!({"branchId":branch["branchId"],"head":head}),
    ));
    let key = format!("timeline-branch:{}", text(&branch["branchId"]));
    let mut metadata = records
        .get(&key)
        .cloned()
        .unwrap_or(json!({"branchId":branch["branchId"],"createdSeq":seq,"frozen":false}));
    metadata["head"] = json!(head);
    changes.push((key, metadata));
    Ok(())
}
pub(crate) fn publish_commit(
    state: &mut Runtime,
    mut changes: Changes,
    notices: &broadcast::Sender<Value>,
) -> Result<u64> {
    let interactive = state
        .journal
        .records
        .get("init")
        .is_some_and(|i| i["kind"] == "interactive");
    let main = changes
        .iter()
        .find(|(key, _)| key == "conversation:main")
        .map(|(_, value)| value)
        .or_else(|| state.journal.records.get("conversation:main"));
    let main_prefix = main
        .map(|c| format!("message:{}:", text(&c["id"])))
        .unwrap_or_default();
    let mut index = 0;
    for (k, v) in &mut changes {
        if k.starts_with("call:") && !v["outcome"].is_null() && v["terminalCommitSeq"].is_null() {
            v["terminalCommitSeq"] = json!(state.journal.seq + 1);
        }
        if interactive
            && !main_prefix.is_empty()
            && k.starts_with(&main_prefix)
            && !v["turnId"].is_null()
        {
            if v["messageId"].is_null() {
                v["messageId"] = json!(uid());
            }
            v["position"] = json!({"commitSeq":state.journal.seq+1,"index":index});
            index += 1;
        }
    }
    add_timeline(&state.journal.records, &mut changes, state.journal.seq + 1)?;
    let changed = changes.iter().map(|(k, _)| k.clone()).collect::<Vec<_>>();
    let published = changes
        .iter()
        .filter(|(k, m)| {
            interactive
                && !main_prefix.is_empty()
                && k.starts_with(&main_prefix)
                && !m["position"].is_null()
        })
        .map(|(_, m)| public_message(m))
        .collect::<Vec<_>>();
    let stopping = changes
        .iter()
        .any(|(k, i)| k.starts_with("input:") && !i["stop"].is_null());
    let switching = state
        .journal
        .records
        .get("timeline-current")
        .is_some_and(|old| {
            changes.iter().any(|(key, value)| {
                key == "timeline-current" && old["branchId"] != value["branchId"]
            })
        });
    if switching || stopping {
        state.partial = Value::Null;
        state.previews.clear();
    } else if !published.is_empty() {
        state.partial = Value::Null;
    }
    let result = state.journal.commit(changes);
    if result.is_ok() {
        if switching {
            state.epoch += 1;
            state.observer_generation += 1;
        }
        let _ = notices.send(state_notice(state, &changed, published));
    }
    if result.is_err() && state.journal.faulted {
        state.ready = false;
        state.epoch += 1;
        let _ = notices.send(json!({"type":"error","code":"storage-failed"}));
    }
    result
}
// Disk operations own the session lock until publication, even if their caller is cancelled.
// Async contenders wait on Tokio's mutex rather than blocking an executor thread.
pub(crate) struct State(Arc<tokio::sync::Mutex<Runtime>>);
pub(crate) struct StateGuard(Option<tokio::sync::OwnedMutexGuard<Runtime>>);
impl State {
    pub(crate) fn new(runtime: Runtime) -> Self {
        Self(Arc::new(tokio::sync::Mutex::new(runtime)))
    }
    pub(crate) async fn lock(&self) -> StateGuard {
        StateGuard(Some(self.0.clone().lock_owned().await))
    }
}
impl std::ops::Deref for StateGuard {
    type Target = Runtime;
    fn deref(&self) -> &Runtime {
        self.0.as_ref().unwrap()
    }
}
impl std::ops::DerefMut for StateGuard {
    fn deref_mut(&mut self) -> &mut Runtime {
        self.0.as_mut().unwrap()
    }
}
impl StateGuard {
    pub(crate) async fn blocking<T: Send + 'static>(
        &mut self,
        operation: impl FnOnce(&mut Runtime) -> T + Send + 'static,
    ) -> T {
        let mut state = self.0.take().unwrap();
        let (state, result) = tokio::task::spawn_blocking(move || {
            let result = operation(&mut state);
            (state, result)
        })
        .await
        .expect("storage task panicked");
        self.0 = Some(state);
        result
    }
}
pub(crate) async fn commit_locked(
    state: &mut StateGuard,
    changes: Changes,
    notices: &broadcast::Sender<Value>,
) -> Result<u64> {
    let notices = notices.clone();
    state
        .blocking(move |state| publish_commit(state, changes, &notices))
        .await
}
pub(crate) struct Stored {
    pub(crate) server: Weak<Inner>,
    pub(crate) folder: PathBuf,
    pub(crate) state: State,
    pub(crate) notices: broadcast::Sender<Value>,
    pub(crate) signal: watch::Sender<bool>,
    pub(crate) resuming: tokio::sync::Mutex<()>,
    pub(crate) child_jobs: tokio::sync::Mutex<HashMap<String, delegation::ChildJob>>,
    pub(crate) active_calls: Arc<Mutex<HashSet<String>>>,
    pub(crate) active_requests: Arc<Mutex<HashSet<String>>>,
}
pub(crate) struct ActiveCall(Arc<Mutex<HashSet<String>>>, String);
impl ActiveCall {
    pub(crate) fn new(active: Arc<Mutex<HashSet<String>>>, call_ref: &str) -> Self {
        active.lock().unwrap().insert(call_ref.to_owned());
        Self(active, call_ref.to_owned())
    }
}
impl Drop for ActiveCall {
    fn drop(&mut self) {
        self.0.lock().unwrap().remove(&self.1);
    }
}
pub(crate) struct ActiveRequest(Arc<Mutex<HashSet<String>>>, String);
impl ActiveRequest {
    pub(crate) fn new(active: Arc<Mutex<HashSet<String>>>, request_ref: &str) -> Self {
        active.lock().unwrap().insert(request_ref.to_owned());
        Self(active, request_ref.to_owned())
    }
}
impl Drop for ActiveRequest {
    fn drop(&mut self) {
        self.0.lock().unwrap().remove(&self.1);
    }
}
impl Stored {
    pub(crate) fn server(&self) -> Result<AgentServer> {
        self.server
            .upgrade()
            .map(AgentServer)
            .ok_or_else(|| Error::new("server-closed", 503))
    }
    pub(crate) async fn records(&self) -> Records {
        self.state.lock().await.journal.records.clone()
    }
    pub(crate) async fn init(&self) -> Option<Value> {
        self.state.lock().await.journal.records.get("init").cloned()
    }
    pub(crate) async fn config(&self) -> Value {
        let state = self.state.lock().await;
        let records = &state.journal.records;
        let init = &records["init"];
        let input = CONVERSATION_SCOPE
            .try_with(Clone::clone)
            .ok()
            .and_then(|key| records.get(&format!("conversation:{key}")))
            .and_then(|conversation| {
                input_for_submission(records, text(&conversation["ownerSubmissionId"]))
            })
            .or_else(|| {
                records
                    .iter()
                    .find(|(key, input)| {
                        key.starts_with("input:")
                            && input["terminal"].is_null()
                            && input["delivery"] != "queued"
                    })
                    .map(|(_, input)| input)
            });
        input.map_or_else(
            || binding_config(init, records, None).unwrap_or_else(|_| init["config"].clone()),
            |input| {
                input_binding_config(init, records, input)
                    .unwrap_or_else(|_| init["config"].clone())
            },
        )
    }
    pub(crate) async fn input(&self, id: &str) -> Option<Value> {
        self.state
            .lock()
            .await
            .journal
            .records
            .get(&format!("input:{id}"))
            .cloned()
    }
    pub(crate) async fn inputs(&self) -> Vec<Value> {
        let mut inputs = self
            .records()
            .await
            .iter()
            .filter(|(k, _)| k.starts_with("input:"))
            .map(|(_, v)| v.clone())
            .collect::<Vec<_>>();
        inputs.sort_by_key(|v| number(&v["acceptedSeq"]));
        inputs
    }
    pub(crate) async fn active(&self) -> Option<Value> {
        self.inputs()
            .await
            .into_iter()
            .find(|i| i["terminal"].is_null() && i["delivery"] != "queued")
    }
    pub(crate) async fn current(&self) -> Option<Value> {
        if self.init().await?["kind"] == "interactive" {
            let records = self.records().await;
            return self
                .input(text(
                    &records.get("conversation:main")?["turn"]["requestId"],
                ))
                .await;
        }
        let records = self.records().await;
        self.inputs()
            .await
            .into_iter()
            .filter(|i| on_current(&records, i))
            .last()
    }
    pub(crate) async fn epoch(&self) -> u64 {
        self.state.lock().await.epoch
    }
    pub(crate) async fn live(&self, epoch: u64, id: &str) -> bool {
        let Ok(server) = self.server() else {
            return false;
        };
        let state = self.state.lock().await;
        state.ready
            && scoped_live(&state.journal.records)
            && !server.closed()
            && !state.journal.faulted
            && state.epoch == epoch
            && state
                .journal
                .records
                .get(&format!("input:{id}"))
                .is_some_and(|i| {
                    on_current(&state.journal.records, i)
                        && i["stop"].is_null()
                        && i["terminal"].is_null()
                })
    }
    pub(crate) async fn active_commit(
        &self,
        epoch: u64,
        id: &str,
        changes: Changes,
    ) -> Result<bool> {
        self.checked_commit(epoch, id, changes, |_| Ok(())).await
    }
    pub(crate) async fn checked_commit(
        &self,
        epoch: u64,
        id: &str,
        changes: Changes,
        check: impl FnOnce(&Records) -> Result<()>,
    ) -> Result<bool> {
        let server = self.server()?;
        let mut state = self.state.lock().await;
        let input = state.journal.records.get(&format!("input:{id}"));
        if !state.ready
            || !scoped_live(&state.journal.records)
            || server.closed()
            || state.journal.faulted
            || state.epoch != epoch
            || input.is_none_or(|i| {
                !on_current(&state.journal.records, i)
                    || !i["terminal"].is_null()
                    || !i["stop"].is_null()
            })
        {
            return Ok(false);
        }
        if number(&input.unwrap()["deadlineAt"]) <= now()
            || delegation::scope_deadline(&state.journal.records)
                .is_some_and(|deadline| deadline <= now())
        {
            drop(state);
            self.save_stop(id, "cancelled", "deadline", epoch).await?;
            return Ok(false);
        }
        check(&state.journal.records)?;
        if let Some(code) = shared_budget_exceeded(&state.journal.records, id, &changes) {
            let mut stopped = if code == "model-call-limit" {
                Vec::new()
            } else {
                changes
            };
            stopped.extend(root_stop_changes(
                &state.journal.records,
                id,
                "failed",
                code,
            ));
            if !stopped.is_empty() {
                state.partial = Value::Null;
                state.previews.clear();
                commit_locked(&mut state, stopped, &self.notices).await?;
                state.epoch += 1;
                drop(state);
                let _ = self.signal.send_replace(true);
            }
            return Ok(false);
        }
        commit_locked(&mut state, changes, &self.notices).await?;
        Ok(true)
    }
    pub(crate) async fn access(
        &self,
        owner: &Value,
        action: &str,
        input: Option<&Value>,
        model: Option<&Value>,
    ) -> Result<(Value, Vec<Value>)> {
        let init = self.init().await.unwrap();
        let records = self.records().await;
        let selected = if input.is_none() && action == "execute" {
            records
                .get("session-configuration")
                .cloned()
                .unwrap_or_else(|| json!({}))
        } else {
            json!({})
        };
        let pending = json!({"configuration":selected});
        let base_config = if let Some(input) = input {
            input_binding_config(&init, &records, input)?
        } else {
            binding_config(&init, &records, None)?
        };
        let effective = if input.is_some() || action == "execute" {
            config_for_input(&base_config, input.unwrap_or(&pending))
        } else {
            base_config
        };
        let config = &effective;
        let mut sources = array(&config["knowledge"])
            .iter()
            .map(|k| k["source"].clone())
            .collect::<Vec<_>>();
        if let Some(input) = input {
            for id in array(&input["configuration"]["knowledge"]) {
                let source = json!(format!("skill:{}", text(&id)));
                if !sources.contains(&source) {
                    sources.push(source);
                }
            }
            for source in array(&input["inheritedSources"]) {
                let source = json!(format!("skill:{}", text(&source)));
                if !sources.contains(&source) {
                    sources.push(source);
                }
            }
        }
        if init["kind"] == "interactive" && ["read", "execute", "tool"].contains(&action) {
            if let Some(main) = records.get("conversation:main") {
                if let Some(history) = records.history(text(&main["id"])) {
                    for (_, entry) in history.range(0, number(&main["messageCount"]) as usize, true)
                    {
                        if entry.value["role"] != "user" {
                            continue;
                        }
                        let Some(item) = entry.value["turnId"]
                            .as_str()
                            .and_then(|turn| records.input_by_turn(turn))
                        else {
                            continue;
                        };
                        if item["delivery"] != "included" {
                            continue;
                        }
                        let item_config = input_binding_config(&init, &records, item)?;
                        for id in array(&item["configuration"]["knowledge"]) {
                            let source = json!(format!("skill:{}", text(&id)));
                            if !sources.contains(&source) {
                                sources.push(source);
                            }
                        }
                        for material in array(&item_config["knowledge"]) {
                            let source = material["source"].clone();
                            if !sources.contains(&source) {
                                sources.push(source);
                            }
                        }
                    }
                }
            }
        }
        let calls = if action == "configure" {
            vec![]
        } else if let Ok(key) = CONVERSATION_SCOPE.try_with(Clone::clone) {
            let conversation = record(&records, &format!("conversation:{key}"))?;
            let mut calls = records
                .prefix("call:")
                .filter(|(_, call)| call["conversationKey"] == key && !call["evidence"].is_null())
                .map(|(_, call)| call.clone())
                .collect::<Vec<_>>();
            let mut seen = calls
                .iter()
                .map(|call| text(&call["callRef"]).to_owned())
                .collect::<std::collections::HashSet<_>>();
            for call in delegation::context_sources(&records, &conversation)? {
                if seen.insert(text(&call["callRef"]).to_owned()) {
                    calls.push(call);
                }
            }
            calls
        } else {
            let head = input
                .and_then(|i| i["historyHead"].as_str())
                .or_else(|| {
                    input
                        .and_then(|i| i["branchId"].as_str())
                        .and_then(|id| records.get(&format!("timeline-branch:{id}")))
                        .and_then(|b| b["head"].as_str())
                })
                .unwrap_or(text(
                    &records.get("timeline-current").unwrap_or(&Value::Null)["head"],
                ));
            if branched(&records) {
                if ["read", "rewind"].contains(&action) && input.is_none() {
                    vec![]
                } else {
                    records
                        .resources(head)
                        .map(|r| {
                            r.range(0, r.len(), false)
                                .into_iter()
                                .map(|(_, e)| e.value.as_ref().clone())
                                .collect::<Vec<_>>()
                        })
                        .unwrap_or_default()
                }
            } else {
                records
                    .iter()
                    .filter(|(k, v)| {
                        k.starts_with("call:")
                            && !v["evidence"].is_null()
                            && (init["kind"] != "loop"
                                || input.is_some_and(|i| i["submissionId"] == v["submissionId"]))
                    })
                    .map(|(_, v)| v.clone())
                    .collect::<Vec<_>>()
            }
        };
        for c in &calls {
            let call_input = input_for_submission(&records, text(&c["submissionId"]));
            let call_config = if let Some(call_input) = call_input {
                input_binding_config(&init, &records, call_input)?
            } else {
                config.clone()
            };
            if let Some(spec) = array(&call_config["registeredTools"])
                .into_iter()
                .find(|t| t["name"] == c["name"])
            {
                for source in array(&spec["sources"]) {
                    if !sources.contains(&source) {
                        sources.push(source);
                    }
                }
            }
        }
        let mut access = json!({"principal":owner,"owner":init["owner"],"action":action,"channel":init["channel"],"sources":if action=="cancel"{vec![]}else{sources}});
        if let Some(model) = model {
            access["model"] = model.clone();
        } else if input.is_some() || action == "execute" {
            if init["kind"] == "generation" {
                access["model"] = config["generate"]["model"].clone();
            } else if init["kind"] == "interactive" {
                access["model"] = config["configurations"]["main"]["model"].clone();
            }
        }
        Ok((access, calls))
    }
    pub(crate) async fn authorize_configuration(
        &self,
        principal: &Value,
        init: &Value,
        base_config: &Value,
        values: &Value,
    ) -> Result<()> {
        let config = config_for_input(base_config, &json!({"configuration":values}));
        let mut sources = array(&base_config["knowledge"])
            .iter()
            .map(|material| material["source"].clone())
            .collect::<Vec<_>>();
        sources.extend(
            values["knowledge"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|id| json!(format!("skill:{}", text(id)))),
        );
        sources.sort_by_key(Value::to_string);
        sources.dedup();
        let mut models = match text(&init["kind"]) {
            "generation" => vec![config["generate"]["model"].clone()],
            "interactive" => vec![config["configurations"]["main"]["model"].clone()],
            _ => {
                let selected = values["conversations"]
                    .as_object()
                    .into_iter()
                    .flatten()
                    .filter_map(|(_, selection)| selection.get("model"))
                    .cloned()
                    .collect::<Vec<_>>();
                if selected.is_empty() {
                    config["configurations"]
                        .as_object()
                        .into_iter()
                        .flatten()
                        .filter_map(|(_, role)| role.get("model"))
                        .cloned()
                        .collect()
                } else {
                    selected
                }
            }
        };
        models.sort_by_key(Value::to_string);
        models.dedup();
        if models.is_empty() {
            models.push(Value::Null);
        }
        let server = self.server()?;
        for model in models {
            let mut access = json!({"principal":principal,"owner":init["owner"],"channel":init["channel"],"action":"execute","sources":sources});
            if !model.is_null() {
                access["model"] = model;
            }
            match server.allowed(access).await {
                Authorization::Allowed => (),
                Authorization::Denied => return Err(Error::new("forbidden", 403)),
                Authorization::Unknown => {
                    return Err(Error::new("authorization-unavailable", 503));
                }
            }
        }
        Ok(())
    }
    pub(crate) async fn allowed(
        &self,
        owner: &Value,
        action: &str,
        input: Option<&Value>,
        model: Option<&Value>,
    ) -> Result<Authorization> {
        let server = self.server()?;
        let (access, calls) = self.access(owner, action, input, model).await?;
        let result = server.allowed(access.clone()).await;
        if result != Authorization::Allowed {
            return Ok(result);
        }
        if ["read", "execute"].contains(&action) {
            for call in calls {
                let mut read = set(&access, "action", json!("read"));
                read["tool"] = json!({"name":call["name"],"arguments":call["prepared"]});
                let result = server.allowed(read).await;
                if result != Authorization::Allowed {
                    return Ok(result);
                }
            }
        }
        Ok(Authorization::Allowed)
    }
    pub(crate) async fn require(
        &self,
        owner: &Value,
        action: &str,
        input: Option<&Value>,
    ) -> Result<()> {
        let server = self.server()?;
        if server.closed() {
            return Err(Error::new("server-closed", 503));
        }
        if !owned(owner, &self.init().await.unwrap()["owner"]) {
            return Err(Error::new("forbidden", 403));
        }
        {
            let state = self.state.lock().await;
            if state.deleted {
                return Err(Error::new("session-closed", 503));
            }
            if state.journal.faulted {
                return Err(Error::new("storage-failed", 503));
            }
        }
        match self.allowed(owner, action, input, None).await? {
            Authorization::Allowed => {}
            Authorization::Denied => return Err(Error::new("forbidden", 403)),
            Authorization::Unknown => return Err(Error::new("authorization-unavailable", 503)),
        }
        if server.closed() {
            return Err(Error::new("server-closed", 503));
        }
        {
            let state = self.state.lock().await;
            if state.deleted {
                return Err(Error::new("session-closed", 503));
            }
            if state.journal.faulted {
                return Err(Error::new("storage-failed", 503));
            }
        }
        Ok(())
    }
    pub(crate) async fn effective_tools(
        &self,
        role: &Value,
        init: Option<&Value>,
    ) -> Result<Vec<Value>> {
        let own;
        let config;
        let init = if let Some(init) = init {
            config = init["config"].clone();
            init
        } else {
            own = self.init().await.unwrap();
            config = self.config().await;
            &own
        };
        let mut tools = vec![];
        let names = role
            .get("tools")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_else(|| array(&config["tools"]));
        for name in names {
            if !array(&config["tools"]).contains(&name) {
                continue;
            }
            let spec = array(&config["registeredTools"])
                .into_iter()
                .find(|t| t["name"] == name)
                .ok_or_else(|| err("unknown-tool"))?;
            let mut sources = array(&config["knowledge"])
                .iter()
                .map(|k| k["source"].clone())
                .collect::<Vec<_>>();
            sources.extend(array(&role["configurationSources"]));
            sources.extend(array(&spec["sources"]));
            match self.server()?.allowed(json!({"principal":init["owner"],"owner":init["owner"],"channel":init["channel"],"action":"tool","tool":{"name":name},"sources":sources})).await{Authorization::Allowed=>tools.push(name),Authorization::Denied=>{},Authorization::Unknown=>return Err(Error::new("authorization-unavailable",503))}
        }
        Ok(tools)
    }
    pub(crate) async fn execution_allowed(
        &self,
        epoch: u64,
        id: &str,
        model: Option<&Value>,
    ) -> Result<bool> {
        self.execution_allowed_until(epoch, id, model, None).await
    }
    pub(crate) async fn execution_allowed_until(
        &self,
        epoch: u64,
        id: &str,
        model: Option<&Value>,
        deadline: Option<u64>,
    ) -> Result<bool> {
        if !self.live(epoch, id).await {
            return Ok(false);
        }
        let item = self.input(id).await.unwrap();
        let deadline = deadline
            .unwrap_or(number(&item["deadlineAt"]))
            .min(number(&item["deadlineAt"]))
            .min(delegation::scope_deadline(&self.records().await).unwrap_or(u64::MAX));
        if deadline <= now() {
            self.save_stop(id, "cancelled", "deadline", epoch).await?;
            return Ok(false);
        }
        let result = self
            .allowed(
                &self.init().await.unwrap()["owner"],
                "execute",
                Some(&item),
                model,
            )
            .await?;
        if !self.live(epoch, id).await {
            return Ok(false);
        }
        if deadline <= now() {
            self.save_stop(id, "cancelled", "deadline", epoch).await?;
            return Ok(false);
        }
        match result {
            Authorization::Allowed => Ok(true),
            Authorization::Denied => {
                self.save_stop(id, "failed", "authorization-revoked", epoch)
                    .await?;
                Ok(false)
            }
            Authorization::Unknown => {
                self.block("authorization-unavailable", epoch).await?;
                Ok(false)
            }
        }
    }
}
#[cfg(test)]
mod storage_tests {
    use super::*;
    use crate::core::server::{Authorizer, CredentialResolver, ServerOptions};
    use async_trait::async_trait;
    use std::sync::mpsc;
    use std::time::Duration;

    struct TempDir(PathBuf);
    impl TempDir {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!("solaris-storage-{}", uid()));
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    fn stored(folder: &std::path::Path) -> Arc<Stored> {
        let mut journal = Journal::open(folder.join("main.jsonl")).unwrap();
        journal.repair_tail().unwrap();
        let (notices, _) = broadcast::channel(32);
        let (signal, _) = watch::channel(false);
        Arc::new(Stored {
            server: Weak::new(),
            folder: folder.to_owned(),
            state: State::new(Runtime {
                journal,
                ready: true,
                blocked: String::new(),
                deleted: false,
                epoch: 0,
                observer_generation: 0,
                worker: None,
                timer: None,
                partial: Value::Null,
                previews: HashMap::new(),
            }),
            notices,
            signal,
            resuming: tokio::sync::Mutex::new(()),
            child_jobs: tokio::sync::Mutex::new(HashMap::new()),
            active_calls: Arc::new(Mutex::new(HashSet::new())),
            active_requests: Arc::new(Mutex::new(HashSet::new())),
        })
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_waiter_keeps_commit_ownership_and_close_waits_in_order() {
        let temp = TempDir::new();
        let stored = stored(&temp.0);
        let before = stored.records().await;
        let mut notices = stored.notices.subscribe();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let writer = {
            let stored = stored.clone();
            tokio::spawn(async move {
                let mut state = stored.state.lock().await;
                let notices = stored.notices.clone();
                state
                    .blocking(move |state| {
                        entered_tx.send(()).unwrap();
                        release_rx.recv().unwrap();
                        publish_commit(
                            state,
                            vec![
                                ("first".into(), json!(1)),
                                ("init".into(), json!({"kind":"interactive"})),
                                (
                                    "conversation:main".into(),
                                    json!({"id":"owned","key":"main","messageCount":1}),
                                ),
                                (
                                    "message:owned:0".into(),
                                    json!({"role":"system","content":"frozen"}),
                                ),
                            ],
                            &notices,
                        )
                    })
                    .await
                    .unwrap();
            })
        };
        entered_rx.await.unwrap();
        assert!(notices.try_recv().is_err());
        assert!(before.is_empty());
        writer.abort();
        assert!(writer.await.unwrap_err().is_cancelled());
        let second = {
            let stored = stored.clone();
            tokio::spawn(async move {
                let mut state = stored.state.lock().await;
                assert!(state.ready);
                assert_eq!(state.journal.seq, 1);
                commit_locked(
                    &mut state,
                    vec![("second".into(), json!(2))],
                    &stored.notices,
                )
                .await
                .unwrap()
            })
        };
        tokio::task::yield_now().await;
        let close = {
            let stored = stored.clone();
            tokio::spawn(async move {
                stored.close().await;
            })
        };
        tokio::time::sleep(Duration::from_millis(15)).await;
        assert!(!second.is_finished());
        assert!(!close.is_finished());
        release_tx.send(()).unwrap();
        assert_eq!(second.await.unwrap(), 2);
        close.await.unwrap();
        let state = stored.state.lock().await;
        assert_eq!(state.epoch, 1);
        assert!(!state.ready);
        assert_eq!(state.journal.seq, 2);
        assert_eq!(state.journal.records["first"], 1);
        assert_eq!(state.journal.records["second"], 2);
        assert_eq!(state.journal.records.history("owned").unwrap().len(), 1);
        assert_eq!(
            state
                .journal
                .records
                .path(text(&state.journal.records["timeline-current"]["head"]))
                .unwrap()
                .len(),
            2
        );
        assert!(before.is_empty());
        drop(state);
        assert_eq!(notices.try_recv().unwrap()["type"], "change");
        assert_eq!(notices.try_recv().unwrap()["type"], "change");
        assert_eq!(notices.try_recv().unwrap()["type"], "closed");
        assert!(notices.try_recv().is_err());
        let replayed = Journal::open(temp.0.join("main.jsonl")).unwrap();
        assert_eq!(replayed.seq, 2);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_rewind_publication_invalidates_generation_before_close_obtains_guard() {
        let temp = TempDir::new();
        let stored = stored(&temp.0);
        {
            let mut state = stored.state.lock().await;
            commit_locked(
                &mut state,
                vec![
                    ("init".into(), json!({"kind":"interactive"})),
                    (
                        "conversation:main".into(),
                        json!({"id":"owned","key":"main","messageCount":1}),
                    ),
                    (
                        "message:owned:0".into(),
                        json!({"role":"system","content":"frozen"}),
                    ),
                ],
                &stored.notices,
            )
            .await
            .unwrap();
        }
        let before = stored.records().await;
        let original = current_branch(&before);
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let writer = {
            let stored = stored.clone();
            let original = original.clone();
            tokio::spawn(async move {
                let mut guard = stored.state.lock().await;
                let notices = stored.notices.clone();
                guard
                    .blocking(move |state| {
                        entered_tx.send(()).unwrap();
                        release_rx.recv().unwrap();
                        publish_commit(
                            state,
                            vec![
                                (
                                    "timeline-current".into(),
                                    json!({"branchId":"fork","head":original["head"]}),
                                ),
                                ("rewind:owned".into(), json!({"operationId":"owned"})),
                            ],
                            &notices,
                        )
                    })
                    .await
                    .unwrap();
            })
        };
        entered_rx.await.unwrap();
        writer.abort();
        assert!(writer.await.unwrap_err().is_cancelled());
        let close = {
            let stored = stored.clone();
            tokio::spawn(async move { stored.close().await })
        };
        tokio::task::yield_now().await;
        assert!(!close.is_finished());
        release_tx.send(()).unwrap();
        close.await.unwrap();
        let state = stored.state.lock().await;
        assert_eq!(state.epoch, 2);
        assert_eq!(state.observer_generation, 2);
        assert_eq!(
            state.journal.records["timeline-current"]["branchId"],
            "fork"
        );
        assert_eq!(before["timeline-current"], original);
        assert_eq!(state.journal.records.history("owned").unwrap().len(), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn faulted_commit_does_not_publish_and_invalidates_execution() {
        let temp = TempDir::new();
        let stored = stored(&temp.0);
        let mut notices = stored.notices.subscribe();
        let mut state = stored.state.lock().await;
        state.journal.faulted = true;
        let before = state.journal.records.clone();
        let error = commit_locked(
            &mut state,
            vec![("unpublished".into(), json!(true))],
            &stored.notices,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "storage-failed");
        assert!(!state.ready);
        assert_eq!(state.epoch, 1);
        assert_eq!(state.journal.seq, 0);
        assert!(state.journal.records.is_empty());
        assert!(before.is_empty());
        assert_eq!(notices.try_recv().unwrap()["type"], "error");
        assert!(notices.try_recv().is_err());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn close_wins_over_a_stale_commit_waiting_for_storage_ownership() {
        let temp = TempDir::new();
        let server = AgentServer::create(ServerOptions::new(
            temp.0.join("server"),
            vec![],
            vec![],
            HashMap::new(),
            Arc::new(Allow),
            Arc::new(Allow),
        ))
        .await
        .unwrap();
        let mut stored = stored(&temp.0);
        Arc::get_mut(&mut stored).unwrap().server = Arc::downgrade(&server.0);
        {
            let mut state = stored.state.lock().await;
            commit_locked(
                &mut state,
                vec![
                    ("init".into(), json!({"kind":"generation"})),
                    (
                        "input:turn".into(),
                        json!({"requestId":"turn","deadlineAt":now()+60_000}),
                    ),
                ],
                &stored.notices,
            )
            .await
            .unwrap();
        }
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let owner = {
            let stored = stored.clone();
            tokio::spawn(async move {
                stored
                    .state
                    .lock()
                    .await
                    .blocking(move |_| {
                        entered_tx.send(()).unwrap();
                        release_rx.recv().unwrap();
                    })
                    .await;
            })
        };
        entered_rx.await.unwrap();
        let close = {
            let stored = stored.clone();
            tokio::spawn(async move {
                stored.close().await;
            })
        };
        tokio::task::yield_now().await;
        let stale = {
            let stored = stored.clone();
            tokio::spawn(async move {
                stored
                    .active_commit(0, "turn", vec![("late".into(), json!(true))])
                    .await
            })
        };
        tokio::task::yield_now().await;
        release_tx.send(()).unwrap();
        owner.await.unwrap();
        close.await.unwrap();
        assert!(!stale.await.unwrap().unwrap());
        assert!(!stored.records().await.contains_key("late"));
        assert_eq!(stored.state.lock().await.journal.seq, 1);
        server.close().await.unwrap();
    }

    struct Allow;
    #[async_trait]
    impl Authorizer for Allow {
        async fn authorize(&self, _: Value) -> Authorization {
            Authorization::Allowed
        }
    }
    #[async_trait]
    impl CredentialResolver for Allow {
        async fn resolve(&self, _: Value, _: &str) -> Result<String> {
            Ok(String::new())
        }
    }

    // A FIFO makes the actual replay read wait for EOF without production delay hooks.
    #[cfg(unix)]
    #[tokio::test(flavor = "current_thread")]
    async fn slow_replay_leaves_other_session_open_and_timers_runnable() {
        use std::io::Write;
        let temp = TempDir::new();
        let baseline_path = temp.0.join("baseline.jsonl");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&baseline_path)
                .status()
                .unwrap()
                .success()
        );
        let writer_path = baseline_path.clone();
        let baseline_writer = std::thread::spawn(move || {
            let file = std::fs::OpenOptions::new()
                .write(true)
                .open(writer_path)
                .unwrap();
            std::thread::sleep(Duration::from_millis(100));
            drop(file);
        });
        let tick = tokio::spawn(async {
            tokio::time::sleep(Duration::from_millis(10)).await;
        });
        tokio::task::yield_now().await;
        let baseline_start = std::time::Instant::now();
        Journal::open(baseline_path).unwrap();
        let baseline_elapsed = baseline_start.elapsed();
        assert!(!tick.is_finished());
        baseline_writer.join().unwrap();
        tick.await.unwrap();
        eprintln!(
            "synchronous FIFO replay occupied executor for {:?}",
            baseline_elapsed
        );

        let server = AgentServer::create(ServerOptions::new(
            temp.0.clone(),
            vec![],
            vec![],
            HashMap::new(),
            Arc::new(Allow),
            Arc::new(Allow),
        ))
        .await
        .unwrap();
        let fast = server
            .load("fast", "11111111-1111-4111-8111-111111111111")
            .await
            .unwrap();
        {
            let mut state = fast.state.lock().await;
            state
                .blocking(|state| state.journal.repair_tail())
                .await
                .unwrap();
            commit_locked(&mut state, vec![("init".into(), json!({"kind":"generation","config":{"generate":{"model":"fixture/model","provider":{"id":"fixture","models":[{"id":"model"}]}}},"channel":"fast","sessionId":"11111111-1111-4111-8111-111111111111","owner":{"id":"alice","namespace":"test","scope":"team"}}))], &fast.notices).await.unwrap();
        }
        let folder = temp
            .0
            .join("slow/sessions/22222222-2222-4222-8222-222222222222");
        std::fs::create_dir_all(&folder).unwrap();
        let path = folder.join("main.jsonl");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&path)
                .status()
                .unwrap()
                .success()
        );
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let fifo = tokio::task::spawn_blocking(move || {
            let mut file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            file.flush().unwrap();
        });
        let replay = {
            let server = server.clone();
            tokio::spawn(async move {
                server
                    .load("slow", "22222222-2222-4222-8222-222222222222")
                    .await
            })
        };
        entered_rx.await.unwrap();
        let started = std::time::Instant::now();
        tokio::time::timeout(Duration::from_millis(200), async {
            let principal = json!({"id":"alice","namespace":"test","scope":"team"});
            server
                .open_session("fast", "11111111-1111-4111-8111-111111111111", principal)
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
            let first = server.load("other", "33333333-3333-4333-8333-333333333333");
            let second = server.load("other", "33333333-3333-4333-8333-333333333333");
            let (first, second) = tokio::join!(first, second);
            assert!(Arc::ptr_eq(&first.unwrap(), &second.unwrap()));
        })
        .await
        .unwrap();
        eprintln!(
            "blocked FIFO replay: other session open + timer + concurrent load completed in {:?}",
            started.elapsed()
        );
        assert!(!replay.is_finished());
        release_tx.send(()).unwrap();
        fifo.await.unwrap();
        replay.await.unwrap().unwrap();
        server.close().await.unwrap();
    }
}
