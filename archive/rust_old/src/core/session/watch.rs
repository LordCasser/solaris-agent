//! Streaming observation of inputs and activity.

use crate::{
    Error, Result,
    core::projection::{
        activity_projection, activity_tool_projection, loop_activity_request_id, project_input,
        runtime_partials, terminal_view, tool_fingerprint,
    },
    llm::ModelStream,
    util::{array, text},
};
use serde_json::{Value, json};
use std::collections::HashMap;

use super::{Session, Stored};

impl Session {
    /// Observe the session projection without selecting an input.
    pub async fn watch_activity(&self, conversation_id: Option<&str>) -> Result<ModelStream> {
        let stored = self.stored.clone();
        let owner = self.principal.clone();
        let scope = conversation_id.map(str::to_owned);
        let (initial, generation, mut notices, initial_tools, mut fingerprints) = {
            let state = stored.state.lock().await;
            let notices = stored.notices.subscribe();
            let records = &state.journal.records;
            let loop_request_id = loop_activity_request_id(records);
            let active_requests = stored.active_requests.lock().unwrap().clone();
            let value = activity_projection(
                records,
                state.journal.seq,
                state.ready,
                scope.as_deref(),
                &active_requests,
            )?;
            let mut value = value;
            let partials = runtime_partials(&state, scope.as_deref());
            if !partials.is_empty() {
                value["partials"] = json!(partials);
            }
            let active_calls = stored.active_calls.lock().unwrap().clone();
            let mut call_refs = records
                .iter()
                .filter(|(key, _)| key.starts_with("call:"))
                .map(|(key, _)| key[5..].to_owned())
                .collect::<Vec<_>>();
            call_refs.sort();
            let tools = call_refs
                .iter()
                .filter_map(|call_ref| {
                    activity_tool_projection(
                        records,
                        state.journal.seq,
                        call_ref,
                        scope.as_deref(),
                        &active_calls,
                        loop_request_id.as_deref(),
                    )
                })
                .collect::<Vec<_>>();
            let fingerprints = tools
                .iter()
                .map(|tool| (text(&tool["callRef"]).to_owned(), tool_fingerprint(tool)))
                .collect::<HashMap<_, _>>();
            (
                value,
                state.observer_generation,
                notices,
                tools,
                fingerprints,
            )
        };
        stored.authorize_activity_watch(&owner, generation).await?;
        Ok(Box::pin(async_stream::try_stream! {
            let mut event = initial;
            event["type"] = json!("snapshot");
            yield event;
            for tool in initial_tools {
                stored.authorize_activity_watch(&owner, generation).await?;
                yield tool;
            }
            while let Ok(notice) = notices.recv().await {
                if notice["type"] == "closed" { Err(Error::new("session-closed",503))?; }
                if notice["type"] == "error" { Err(Error::new(text(&notice["code"]),503))?; }
                if matches!(text(&notice["type"]), "delta" | "content-delta") {
                    if !notice["sessionDelta"].is_null()
                        && scope.as_deref().is_none_or(|scope| notice["sessionDelta"]["conversationId"] == scope)
                    {
                        stored.authorize_activity_watch(&owner, generation).await?;
                        yield notice["sessionDelta"].clone();
                    }
                    continue;
                }
                if notice["type"] != "change" { continue; }
                let (projection, tool_events) = {
                    let state = stored.state.lock().await;
                    let records = &state.journal.records;
                    let loop_request_id = loop_activity_request_id(records);
                    let active_requests = stored.active_requests.lock().unwrap().clone();
                    let projection = activity_projection(records, state.journal.seq, state.ready, scope.as_deref(), &active_requests)?;
                    let mut projection = projection;
                    let partials = runtime_partials(&state, scope.as_deref());
                    projection["partials"] = json!(partials);
                    let active_calls = stored.active_calls.lock().unwrap().clone();
                    let tools = array(&notice["changed"]).into_iter().filter_map(|key| {
                        let key = key.as_str().filter(|key| key.starts_with("call:"))?;
                        activity_tool_projection(records, state.journal.seq, &key[5..], scope.as_deref(), &active_calls, loop_request_id.as_deref())
                    }).collect::<Vec<_>>();
                    (projection, tools)
                };
                stored.authorize_activity_watch(&owner, generation).await?;
                for tool in tool_events {
                    let call_ref = text(&tool["callRef"]).to_owned();
                    let fingerprint = tool_fingerprint(&tool);
                    if fingerprints.get(&call_ref) != Some(&fingerprint) {
                        fingerprints.insert(call_ref, fingerprint);
                        stored.authorize_activity_watch(&owner, generation).await?;
                        yield tool;
                    }
                }
                let mut event = projection;
                event["type"] = json!("activity");
                yield event;
            }
            Err(Error::new("slow-observer",503))?;
        }))
    }

    pub async fn watch(&self, id: &str) -> Result<ModelStream> {
        if self.find_input(id).await?.is_none() {
            return Err(Error::new("input-not-found", 404));
        }
        let stored = self.stored.clone();
        let owner = self.principal.clone();
        let id = id.to_owned();
        let mut notices = stored.notices.subscribe();
        let (initial, partial, generation, interactive) = {
            let state = stored.state.lock().await;
            let item = state
                .journal
                .records
                .get(&format!("input:{id}"))
                .ok_or_else(|| Error::new("input-not-found", 404))?;
            (
                project_input(&state, item),
                state.partial.clone(),
                state.observer_generation,
                state.journal.records["init"]["kind"] == "interactive",
            )
        };
        Ok(Box::pin(async_stream::try_stream! {
            stored.authorize_watch(&owner,&id,generation).await?;
            let mut snapshot=json!({"type":"snapshot","input":initial});
            if interactive{snapshot["partial"]=if partial["turnId"]==initial["turnId"]{partial}else{Value::Null};}
            yield snapshot;
            if terminal_view(&initial){stored.authorize_watch(&owner,&id,generation).await?;yield json!({"type":"result","input":initial});return;}
            while let Ok(notice)=notices.recv().await {
                if notice["type"]=="closed"{Err(Error::new("session-closed",503))?;}
                if notice["type"]=="error"{Err(Error::new(text(&notice["code"]),503))?;}
                if notice["type"]=="delta" {
                    if notice["input"]["requestId"]==id{stored.authorize_watch(&owner,&id,generation).await?;yield json!({"type":"delta","input":notice["input"],"delta":notice["delta"]});}
                    continue;
                }
                for view in array(&notice["inputs"]).into_iter().filter(|v|v["requestId"]==id){
                    for message in array(&notice["messages"]).into_iter().filter(|m|m["turnId"]==view["turnId"]){stored.authorize_watch(&owner,&id,generation).await?;yield json!({"type":"message","input":view,"message":message});}
                    stored.authorize_watch(&owner,&id,generation).await?;
                    let mut event=json!({"type":if interactive{"snapshot"}else{"progress"},"input":view});
                    if interactive{event["partial"]=if notice["partial"]["turnId"]==view["turnId"]{notice["partial"].clone()}else{Value::Null};}
                    yield event;
                    if terminal_view(&view){stored.authorize_watch(&owner,&id,generation).await?;yield json!({"type":"result","input":view});return;}
                }
            }
            Err(Error::new("slow-observer",503))?;
        }))
    }

    pub async fn watch_scope(
        &self,
        request_id: Option<&str>,
        conversation_id: Option<&str>,
    ) -> Result<ModelStream> {
        match (request_id, conversation_id) {
            (Some(_), Some(_)) => Err(Error::new("invalid-activity-scope", 400)),
            (Some(id), None) => self.watch(id).await,
            (None, scope) => self.watch_activity(scope).await,
        }
    }
}

impl Stored {
    async fn authorize_watch(&self, owner: &Value, id: &str, generation: u64) -> Result<()> {
        if self.state.lock().await.observer_generation != generation {
            return Err(Error::new("session-closed", 503));
        }
        self.require(owner, "read", self.input(id).await.as_ref())
            .await?;
        if self.state.lock().await.observer_generation != generation {
            return Err(Error::new("session-closed", 503));
        }
        Ok(())
    }
    async fn authorize_activity_watch(&self, owner: &Value, generation: u64) -> Result<()> {
        if self.state.lock().await.observer_generation != generation {
            return Err(Error::new("session-closed", 503));
        }
        self.require(owner, "read", None).await?;
        if self.state.lock().await.observer_generation != generation {
            return Err(Error::new("session-closed", 503));
        }
        Ok(())
    }
    pub(super) async fn input_view(&self, input: &Value) -> Value {
        project_input(&*self.state.lock().await, input)
    }
}
