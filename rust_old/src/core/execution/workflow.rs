//! Workflow-channel execution: business handler advance with durable checkpoints.

use crate::{
    Error, Result,
    core::{
        context::messages::{identity_messages, model_messages},
        execution::remove,
        projection::public_tool_value,
        records::binding::config_for_input,
        server::Authorization,
        session::{Session, Stored, ToolFactsOptions, ToolValueField, conversation_changes},
        storage::journal::Records,
    },
    definitions::identifier,
    util::{array, err, now, number, record, text, uid},
};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::watch;

use super::delegation::{conversation_role, system_tools};

#[derive(Clone)]
pub struct WorkflowContext {
    stored: Arc<Stored>,
    key: String,
    request_id: String,
    epoch: u64,
    revision: u64,
    invocation: Arc<Mutex<Invocation>>,
    pub input: Value,
    pub deadline_at: u64,
    pub scheduled_at: Option<u64>,
    pub signal: watch::Receiver<bool>,
}

struct Invocation {
    open: bool,
    changed: bool,
    requested: bool,
    observed: bool,
}

impl WorkflowContext {
    async fn check(&self) -> Result<()> {
        let usable = {
            let invocation = self.invocation.lock().unwrap();
            invocation.open && !invocation.changed
        };
        if !usable
            || !self.stored.live(self.epoch, &self.request_id).await
            || number(&self.stored.records().await[&self.key]["revision"]) != self.revision
        {
            return Err(Error::new("stale-invocation", 503));
        }
        Ok(())
    }
    async fn authorized(&self) -> Result<()> {
        self.check().await?;
        if !self
            .stored
            .execution_allowed(self.epoch, &self.request_id, None)
            .await?
        {
            return Err(Error::new("stale-invocation", 503));
        }
        self.check().await
    }
    async fn settled(&self) -> bool {
        self.settled_in(&self.stored.records().await)
    }
    fn settled_in(&self, records: &Records) -> bool {
        let workflow = records[&self.key].clone();
        let active = &workflow["active"];
        if active.is_null() {
            return true;
        }
        let record = records
            .get(text(&active["ref"]))
            .cloned()
            .unwrap_or(Value::Null);
        self.invocation.lock().unwrap().observed
            && if active["kind"] == "request" {
                !record["result"].is_null()
            } else {
                !record["turn"]["terminal"].is_null()
            }
    }
    pub async fn request(
        &self,
        key: &str,
        configuration_key: &str,
        material: &str,
    ) -> Result<Value> {
        self.obtain(
            "request",
            key,
            configuration_key,
            material,
            self.deadline_at,
        )
        .await
    }
    pub async fn investigate(
        &self,
        key: &str,
        configuration_key: &str,
        material: &str,
        deadline_at: Option<u64>,
    ) -> Result<Value> {
        self.obtain(
            "conversation",
            key,
            configuration_key,
            material,
            deadline_at.unwrap_or(self.deadline_at),
        )
        .await
    }
    async fn obtain(
        &self,
        kind: &str,
        key: &str,
        configuration_key: &str,
        material: &str,
        deadline: u64,
    ) -> Result<Value> {
        self.authorized().await?;
        identifier(key, true)?;
        if key.len() > 64 || material.trim().is_empty() {
            return Err(err("invalid-workflow-call"));
        }
        let stored = &self.stored;
        let base_config = stored.config().await;
        // The persisted input record owns the frozen execution selections; the
        // business `parsed` payload on `self.input` never selects configuration.
        let input = stored.input(&self.request_id).await.unwrap();
        let config = config_for_input(&base_config, &input);
        let role_name_selector = if input["configuration"]["conversations"]
            [format!("delegate:{configuration_key}")]
        .is_object()
        {
            format!("delegate:{configuration_key}")
        } else {
            configuration_key.to_owned()
        };
        let persisted_configuration_key = role_name_selector
            .strip_prefix("delegate:")
            .map(|target| format!("delegation:{target}"))
            .unwrap_or_else(|| configuration_key.to_owned());
        let role = if role_name_selector.starts_with("delegate:") {
            &config["delegation"]["targets"][configuration_key]
        } else {
            &config["configurations"][configuration_key]
        };
        if role.is_null() {
            return Err(err("invalid-workflow-call"));
        }
        if kind == "request"
            && role
                .get("tools")
                .and_then(Value::as_array)
                .is_some_and(|tools| !tools.is_empty())
        {
            return Err(err("direct-request-tools"));
        }
        let prefix = format!("{}:{key}", text(&input["submissionId"]));
        let ref_key = format!(
            "{}:{prefix}",
            if kind == "request" {
                "request:w"
            } else {
                "conversation"
            }
        );
        let other = format!(
            "{}:{prefix}",
            if kind == "request" {
                "conversation"
            } else {
                "request:w"
            }
        );
        let records = stored.records().await;
        if records.contains_key(&other) {
            return Err(err("workflow-key-conflict"));
        }
        let workflow = &records[&self.key];
        if !workflow["active"].is_null() && workflow["active"]["ref"] != ref_key {
            return Err(err("workflow-active-call"));
        }
        let deadline = deadline.min(self.deadline_at);
        if let Some(existing) = records.get(&ref_key) {
            let owner = if kind == "request" {
                &existing["owner"]
            } else {
                existing
            };
            let original_deadline = if kind == "request" {
                number(&owner["deadlineAt"])
            } else {
                number(&existing["turn"]["deadlineAt"])
            };
            if owner["configurationKey"] != persisted_configuration_key
                || owner["material"] != material
                || number(&owner["revision"]) != self.revision
                || original_deadline != deadline
            {
                return Err(err("workflow-key-conflict"));
            }
            let result = if kind == "request" {
                &existing["result"]
            } else {
                &existing["turn"]["terminal"]
            };
            let mut invocation = self.invocation.lock().unwrap();
            invocation.requested = true;
            if kind == "conversation" && result["status"] == "completed" {
                invocation.observed = true;
                let call = record(&records, &format!("call:{}", text(&result["callRef"])))?;
                if call["conversationKey"] != existing["key"]
                    || call["submissionId"] != input["submissionId"]
                    || call["name"] != "end"
                    || call["outcome"] != "completed"
                    || call["evidence"].is_null()
                    || call["evidence"]["isError"] == true
                {
                    return Err(Error::new("corrupt-session", 503));
                }
                let inline = number(&config["limits"]["maxModelOutputBytes"]).min(8192) as usize;
                return Ok(
                    json!({"status":"completed","ref":ref_key,"candidate":public_tool_value(&call,"evidence",inline),"callRef":result["callRef"]}),
                );
            }
            if result["text"].is_string() {
                invocation.observed = true;
                return Ok(json!({"status":"completed","ref":ref_key,"text":result["text"]}));
            }
            return Ok(json!({"status":"working","ref":ref_key}));
        }
        if !stored
            .execution_allowed(self.epoch, &self.request_id, Some(&role["model"]))
            .await?
        {
            return Err(Error::new("stale-invocation", 503));
        }
        if kind == "conversation" && role["end"].is_null() {
            return Err(err("missing-end-schema"));
        }
        let tools = if kind == "conversation" {
            let mut tools = stored.effective_tools(role, None).await?;
            let init = stored.init().await.unwrap();
            let (mut access, _) = stored
                .access(&init["owner"], "tool", Some(&input), None)
                .await?;
            access["tool"] = json!({"name":"end"});
            match stored.server()?.allowed(access).await {
                Authorization::Allowed => tools.push(json!("end")),
                Authorization::Denied => return Err(err("tool-permission-denied")),
                Authorization::Unknown => {
                    stored
                        .block("authorization-unavailable", self.epoch)
                        .await?;
                    return Err(Error::new("authorization-unavailable", 503));
                }
            }
            tools
        } else {
            vec![]
        };
        self.authorized().await?;
        if now() >= deadline {
            stored
                .save_stop(&self.request_id, "cancelled", "deadline", self.epoch)
                .await?;
            return Err(err("deadline"));
        }
        let (record, mut changes) = if kind == "request" {
            stored.prepare_request(role,json!(model_messages(&config,role,&[],Some(material),Some(&input))),json!({"configurationKey":persisted_configuration_key,"material":material,"revision":self.revision,"deadlineAt":deadline,"submissionId":input["submissionId"]}),&[]).await?
        } else {
            let mut tools = tools;
            let mut visible = tools.clone();
            let intrinsic = system_tools(&config, 0);
            tools.extend(intrinsic.clone());
            visible.extend(intrinsic);
            let c = json!({"id":uid(),"key":prefix,"configurationKey":persisted_configuration_key,"generation":0,"material":material,"revision":self.revision,"ownerSubmissionId":input["submissionId"],"tools":tools,"messageCount":0,"turn":{"id":uid(),"requestId":self.request_id,"deadlineAt":deadline,"modelCalls":0,"toolCalls":0}});
            let mut changes = conversation_changes(
                &c,
                identity_messages(
                    &config,
                    &c,
                    None,
                    model_messages(&config, role, &visible, Some(material), Some(&input)),
                ),
            )?;
            let (_, c) = changes.remove(0);
            (c, changes)
        };
        changes.push((ref_key.clone(), record));
        let mut next = workflow.clone();
        next["active"] = json!({"kind":kind,"key":prefix,"ref":ref_key});
        changes.push((self.key.clone(), next));
        stored
            .checked_commit(self.epoch, &self.request_id, changes, |records| {
                if number(&records[&self.key]["revision"]) != self.revision
                    || !records[&self.key]["candidate"].is_null()
                {
                    return Err(Error::new("stale-invocation", 503));
                }
                if !records[&self.key]["active"].is_null()
                    || records.contains_key(&ref_key)
                    || records.contains_key(&other)
                {
                    return Err(err("workflow-active-call"));
                }
                Ok(())
            })
            .await?;
        self.invocation.lock().unwrap().requested = true;
        Ok(json!({"status":"working","ref":ref_key}))
    }
    pub async fn save(&self, checkpoint: Value) -> Result<()> {
        self.authorized().await?;
        let changed = self.invocation.lock().unwrap().changed;
        if changed || !self.settled().await {
            return Err(err("workflow-unsettled"));
        }
        let base_config = self.stored.config().await;
        let input = self.stored.input(&self.request_id).await.unwrap();
        let config = config_for_input(&base_config, &input);
        if self.revision >= number(&config["limits"]["maxTransitions"]) {
            return Err(err("workflow-transition-limit"));
        }
        let server = self.stored.server()?;
        let progress = server.0.channels[text(&self.stored.init().await.unwrap()["channel"])]
            .handler
            .progress(checkpoint.clone())?;
        self.stored
            .checked_commit(
                self.epoch,
                &self.request_id,
                vec![(
                    self.key.clone(),
                    json!({"checkpoint":checkpoint,"progress":progress,"revision":self.revision+1,"seedHead":self.stored.records().await[&self.key]["seedHead"]}),
                )],
                |records| {
                    if number(&records[&self.key]["revision"]) != self.revision
                        || !records[&self.key]["candidate"].is_null()
                    {
                        return Err(Error::new("stale-invocation", 503));
                    }
                    if !self.settled_in(records) {
                        return Err(err("workflow-unsettled"));
                    }
                    Ok(())
                },
            )
            .await?;
        self.invocation.lock().unwrap().changed = true;
        Ok(())
    }
    pub async fn finish(&self, candidate: &str) -> Result<()> {
        self.authorized().await?;
        let changed = self.invocation.lock().unwrap().changed;
        if changed || !self.settled().await {
            return Err(err("workflow-unsettled"));
        }
        let mut workflow = self.stored.records().await[&self.key].clone();
        remove(&mut workflow, "active");
        workflow["candidate"] = json!(candidate);
        self.stored
            .checked_commit(
                self.epoch,
                &self.request_id,
                vec![(self.key.clone(), workflow)],
                |records| {
                    if number(&records[&self.key]["revision"]) != self.revision
                        || !records[&self.key]["candidate"].is_null()
                    {
                        return Err(Error::new("stale-invocation", 503));
                    }
                    if !self.settled_in(records) {
                        return Err(err("workflow-unsettled"));
                    }
                    Ok(())
                },
            )
            .await?;
        self.invocation.lock().unwrap().changed = true;
        Ok(())
    }
}

impl Stored {
    pub(super) async fn workflow(self: &Arc<Self>, id: &str, epoch: u64) -> Result<()> {
        let server = self.server()?;
        let init = self.init().await.unwrap();
        let handler = &server.0.channels[text(&init["channel"])].handler;
        let input = self.input(id).await.unwrap();
        let base_config = self.config().await;
        let config = config_for_input(&base_config, &input);
        let key = format!("workflow:{}", text(&input["submissionId"]));
        while self.execution_allowed(epoch, id, None).await? {
            let workflow = record(&self.records().await, &key)?;
            if let Some(candidate) = workflow["candidate"].as_str() {
                return self.complete(candidate, id, epoch).await;
            }
            if !workflow["active"].is_null() {
                let active = &workflow["active"];
                if active["kind"] == "conversation" {
                    self.investigate(text(&active["key"]), id, epoch).await?;
                } else {
                    let request = record(&self.records().await, text(&active["ref"]))?;
                    if let Some(result) = self
                        .sample(
                            text(&active["ref"]),
                            conversation_role(&config, text(&request["owner"]["configurationKey"])),
                            id,
                            epoch,
                        )
                        .await?
                    {
                        if result["stop"] != "stop" || !array(&result["toolCalls"]).is_empty() {
                            return Err(err(if result["stop"] == "length" {
                                "truncated-output"
                            } else {
                                "unexpected-tool-call"
                            }));
                        }
                    }
                }
            }
            if !self.execution_allowed(epoch, id, None).await? {
                return Ok(());
            }
            let workflow = record(&self.records().await, &key)?;
            let invocation = Arc::new(Mutex::new(Invocation {
                open: true,
                changed: false,
                requested: false,
                observed: false,
            }));
            let ctx = WorkflowContext {
                stored: self.clone(),
                key: key.clone(),
                request_id: id.into(),
                epoch,
                revision: number(&workflow["revision"]),
                invocation: invocation.clone(),
                input: input["parsed"].clone(),
                deadline_at: number(&input["deadlineAt"]),
                scheduled_at: input["scheduledAt"].as_u64(),
                signal: self.execution_signal().await,
            };
            let result = tokio::time::timeout(
                Duration::from_millis(number(&input["deadlineAt"]).saturating_sub(now()).max(1)),
                handler.advance(workflow["checkpoint"].clone(), ctx.clone()),
            )
            .await
            .map_err(|_| err("deadline"))?;
            invocation.lock().unwrap().open = false;
            result?;
            if !self.live(epoch, id).await {
                return Ok(());
            }
            let (changed, requested) = {
                let status = invocation.lock().unwrap();
                (status.changed, status.requested)
            };
            if !changed && (!requested || ctx.settled().await) {
                return Err(err("workflow-no-progress"));
            }
        }
        Ok(())
    }
}

impl WorkflowContext {
    async fn reader(&self) -> Session {
        Session {
            stored: self.stored.clone(),
            principal: self.stored.init().await.unwrap()["owner"].clone(),
            created: false,
        }
    }
    pub async fn tool_facts(
        &self,
        investigation_ref: &str,
        mut options: ToolFactsOptions,
    ) -> Result<Value> {
        self.check().await?;
        options.request_id = self.request_id.clone();
        let session = self.reader().await;
        let value = session.tool_facts(investigation_ref, options).await?;
        self.check().await?;
        Ok(value)
    }
    pub async fn read_tool_value(
        &self,
        investigation_ref: &str,
        call_ref: &str,
        field: ToolValueField,
        offset: usize,
        max_bytes: usize,
        until_commit: Option<u64>,
    ) -> Result<Value> {
        self.check().await?;
        let session = self.reader().await;
        let value = session
            .read_tool_value(
                investigation_ref,
                &self.request_id,
                call_ref,
                field,
                offset,
                max_bytes,
                until_commit,
            )
            .await?;
        self.check().await?;
        Ok(value)
    }
}
