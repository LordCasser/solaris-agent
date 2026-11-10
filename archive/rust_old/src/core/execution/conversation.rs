//! Conversation execution loop for interactive and child investigations.

use crate::{
    Error, Result,
    core::{
        context::history::model_history,
        execution::remove,
        records::binding::input_effective_config,
        session::{CONVERSATION_SCOPE, Stored, conversation_changes},
    },
    definitions::tools::system_tool_name,
    util::{array, err, now, number, record, text, uid},
};
use serde_json::json;
use std::collections::HashSet;
use std::sync::Arc;

use super::delegation::conversation_role;

impl Stored {
    pub(super) async fn investigate(
        self: &Arc<Self>,
        conversation_key: &str,
        id: &str,
        epoch: u64,
    ) -> Result<()> {
        CONVERSATION_SCOPE
            .scope(
                conversation_key.to_owned(),
                self.run_conversation(conversation_key, id, epoch),
            )
            .await
    }

    pub(super) async fn run_conversation(
        self: &Arc<Self>,
        conversation_key: &str,
        id: &str,
        epoch: u64,
    ) -> Result<()> {
        let key = format!("conversation:{conversation_key}");
        let config = {
            let records = self.records().await;
            let input = records
                .get(&format!("input:{id}"))
                .ok_or_else(|| Error::new("corrupt-session", 503))?;
            input_effective_config(&records["init"], &records, input)?
        };
        let limits = &config["limits"];
        let initial = record(&self.records().await, &key)?;
        let investigation =
            self.init().await.unwrap()["kind"] != "interactive" || !initial["parent"].is_null();
        self.start_children(id, epoch).await;
        loop {
            let mut c = record(&self.records().await, &key)?;
            let deadline = c["turn"]["terminal"]
                .is_null()
                .then(|| number(&c["turn"]["deadlineAt"]));
            if !self
                .execution_allowed_until(epoch, id, None, deadline)
                .await?
            {
                return Ok(());
            }
            if !c["turn"]["terminal"].is_null() {
                return Ok(());
            }
            let role = conversation_role(&config, text(&c["configurationKey"]));
            if let Some(batch) = c["turn"]["batch"].as_array() {
                let records = self.records().await;
                let invalid_end_batch = investigation
                    && batch.len() > 1
                    && batch
                        .iter()
                        .any(|r| records[&format!("call:{}", text(r))]["name"] == "end");
                for call in batch {
                    if invalid_end_batch {
                        self.tool_message(
                            text(call),
                            "Tool error: end-exclusive-batch.",
                            "failed",
                            Some("end-exclusive-batch"),
                            id,
                            epoch,
                        )
                        .await?;
                    } else {
                        self.execute_tool(text(call), id, epoch).await?;
                    }
                    if !self.live(epoch, id).await {
                        return Ok(());
                    }
                }
                c = record(&self.records().await, &key)?;
                let records = self.records().await;
                if array(&c["turn"]["batch"])
                    .iter()
                    .any(|r| records[&format!("call:{}", text(r))]["outcome"].is_null())
                {
                    return Err(err("unclosed-tool-batch"));
                }
                let end_call = array(&c["turn"]["batch"]).iter().find_map(|r| {
                    let call = &records[&format!("call:{}", text(r))];
                    (investigation && call["name"] == "end" && call["outcome"] == "completed")
                        .then(|| call.clone())
                });
                let mut completing_end = end_call.is_some();
                if completing_end && !self.children_settled(&c, id, epoch).await? {
                    if !self.live(epoch, id).await {
                        return Ok(());
                    }
                    completing_end = false;
                }
                if let Some(call) = end_call.filter(|_| completing_end) {
                    if !self.tool_allowed(&call, id, epoch).await? {
                        if self.live(epoch, id).await {
                            self.save_stop(id, "failed", "tool-permission-denied", epoch)
                                .await?;
                        }
                        return Ok(());
                    }
                    c["turn"]["terminal"] = json!({"status":"completed","callRef":call["callRef"]});
                    c["turn"]["terminalAt"] = json!(now());
                }
                remove(&mut c["turn"], "batch");
                let committed = self
                    .checked_commit(epoch, id, vec![(key.clone(), c)], |records| {
                        if completing_end && self.completion_pending(records, &records[&key]) {
                            return Err(err("coordination-pending"));
                        }
                        if completing_end && now() >= number(&records[&key]["turn"]["deadlineAt"]) {
                            return Err(err("deadline"));
                        }
                        Ok(())
                    })
                    .await;
                match committed {
                    Err(error) if error.code == "coordination-pending" => {
                        let mut current = record(&self.records().await, &key)?;
                        remove(&mut current["turn"], "batch");
                        self.active_commit(epoch, id, vec![(key.clone(), current)])
                            .await?;
                    }
                    Err(error) if error.code == "deadline" => {
                        self.save_stop(id, "cancelled", "deadline", epoch).await?;
                        return Ok(());
                    }
                    result => {
                        result?;
                    }
                }
                continue;
            }
            if c["turn"]["request"].is_null() {
                if self.consume_messages(conversation_key, id, epoch).await? {
                    continue;
                }
                if number(&c["turn"]["modelCalls"]) >= number(&limits["maxModelCalls"]) {
                    return Err(err("model-call-limit"));
                }
                let history = model_history(&self.records().await, &c)?;
                let(request,mut changes)=self.prepare_request(role,history,json!({"conversationKey":conversation_key,"turnId":c["turn"]["id"],"configurationKey":c["configurationKey"],"deadlineAt":c["turn"]["deadlineAt"],"submissionId":self.input(id).await.unwrap()["submissionId"]}),&array(&c["tools"])).await?;
                let mut request = request;
                if self.init().await.unwrap()["kind"] == "interactive" && conversation_key == "main"
                {
                    request["messageId"] = json!(uid());
                }
                let ref_key = format!("request:{}", text(&request["requestRef"]));
                c["turn"]["modelCalls"] = json!(number(&c["turn"]["modelCalls"]) + 1);
                c["turn"]["request"] = json!(ref_key);
                changes.extend([(ref_key, request), (key.clone(), c)]);
                self.active_commit(epoch, id, changes).await?;
                continue;
            }
            let Some(result) = self
                .sample(text(&c["turn"]["request"]), role, id, epoch)
                .await?
            else {
                return Ok(());
            };
            if !self
                .execution_allowed_until(
                    epoch,
                    id,
                    Some(&role["model"]),
                    Some(number(&c["turn"]["deadlineAt"])),
                )
                .await?
            {
                return Ok(());
            }
            c = record(&self.records().await, &key)?;
            let original_turn = c["turn"].clone();
            let request = record(&self.records().await, text(&c["turn"]["request"]))?;
            remove(&mut c["turn"], "request");
            if result["stop"] == "length" {
                return Err(err("truncated-output"));
            }
            let mut message = json!({"role":"assistant","content":result["text"],"blocks":result["blocks"],"responseRef":request["requestRef"]});
            if !request["messageId"].is_null() {
                message["messageId"] = request["messageId"].clone();
            }
            if result["stop"] == "stop" {
                if !array(&result["toolCalls"]).is_empty() {
                    return Err(err("invalid-output"));
                }
                if investigation {
                    let mut messages = vec![];
                    if !text(&result["text"]).trim().is_empty() {
                        messages.push(message);
                    }
                    messages.push(json!({"role":"system","content":"Runtime feedback: The investigation is not complete because end was not called. Continue using the existing evidence and call end alone with arguments matching its schema when ready. Do not repeat completed tool calls merely to finish."}));
                    let changes = conversation_changes(&c, messages)?;
                    let committed = self
                        .checked_commit(epoch, id, changes, |records| {
                            let current = &records[&key];
                            if current["turn"] != original_turn
                                || records[text(&original_turn["request"])]["result"] != result
                            {
                                return Err(Error::new("stale-invocation", 503));
                            }
                            if now() >= number(&current["turn"]["deadlineAt"]) {
                                return Err(err("deadline"));
                            }
                            Ok(())
                        })
                        .await;
                    match committed {
                        Err(error) if error.code == "deadline" => {
                            self.save_stop(id, "cancelled", "deadline", epoch).await?;
                            return Ok(());
                        }
                        result => {
                            if !result? {
                                return Ok(());
                            }
                        }
                    }
                    continue;
                }
                if text(&result["text"]).trim().is_empty() {
                    return Err(err("invalid-output"));
                }
                if !self.children_settled(&c, id, epoch).await? {
                    if !self.live(epoch, id).await {
                        return Ok(());
                    }
                    self.active_commit(epoch, id, vec![(key.clone(), c)])
                        .await?;
                    continue;
                }
                c["turn"]["terminal"] = json!({"status":"completed","text":result["text"],"responseRef":request["requestRef"]});
                c["turn"]["terminalAt"] = json!(now());
                let mut changes = conversation_changes(&c, vec![message])?;
                if self.init().await.unwrap()["kind"] == "interactive" {
                    let mut terminal = self.input(id).await.unwrap();
                    terminal["terminal"] = json!({"status":"completed","output":result["text"],"responseRef":request["requestRef"]});
                    terminal["terminalAt"] = json!(now());
                    changes.push((format!("input:{id}"), terminal));
                }
                let committed = self
                    .checked_commit(epoch, id, changes, |records| {
                        if self.completion_pending(records, &records[&key]) {
                            return Err(err("coordination-pending"));
                        }
                        Ok(())
                    })
                    .await;
                if let Err(error) = committed {
                    if error.code != "coordination-pending" {
                        return Err(error);
                    }
                    let mut current = record(&self.records().await, &key)?;
                    remove(&mut current["turn"], "request");
                    self.active_commit(epoch, id, vec![(key.clone(), current)])
                        .await?;
                    continue;
                }
                return Ok(());
            }
            let calls = array(&result["toolCalls"]);
            let ids = calls.iter().map(|v| text(&v["id"])).collect::<HashSet<_>>();
            if calls.is_empty()
                || calls.len() > 64
                || ids.len() != calls.len()
                || calls.iter().any(|v| {
                    text(&v["id"]).is_empty()
                        || text(&v["name"]).is_empty()
                        || !v["arguments"].is_string()
                })
            {
                return Err(err("invalid-tool-calls"));
            }
            let submission_id = self.input(id).await.unwrap()["submissionId"].clone();
            let batch=calls.iter().map(|v|json!({"callRef":uid(),"responseRef":request["requestRef"],"conversationKey":conversation_key,"turnId":c["turn"]["id"],"submissionId":submission_id,"providerCallId":v["id"],"name":v["name"],"rawArguments":v["arguments"],"deadlineAt":if system_tool_name(text(&v["name"])) || v["name"] == "end" {number(&c["turn"]["deadlineAt"])} else {number(&c["turn"]["deadlineAt"]).min(now()+number(&limits["toolTimeoutMs"]))},"attempts":0})).collect::<Vec<_>>();
            c["turn"]["batch"] = json!(
                batch
                    .iter()
                    .map(|v| v["callRef"].clone())
                    .collect::<Vec<_>>()
            );
            c["turn"]["toolCalls"] = json!(number(&c["turn"]["toolCalls"]) + batch.len() as u64);
            message["toolCalls"] = json!(calls);
            message["callRefs"] = json!(
                batch
                    .iter()
                    .map(|call| call["callRef"].clone())
                    .collect::<Vec<_>>()
            );
            let mut changes = conversation_changes(&c, vec![message])?;
            changes.extend(
                batch
                    .iter()
                    .map(|v| (format!("call:{}", text(&v["callRef"])), v.clone())),
            );
            if !self.active_commit(epoch, id, changes).await? {
                return Ok(());
            }
            if number(&c["turn"]["toolCalls"]) > number(&limits["maxToolCalls"]) {
                return Err(err("tool-call-limit"));
            }
        }
    }
}
