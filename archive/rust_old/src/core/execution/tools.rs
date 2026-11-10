//! Tool execution, evidence artifacts and bounded tool output.

use crate::{
    Error, Result,
    core::{
        records::binding::config_for_input,
        server::Authorization,
        session::{ActiveCall, Stored, conversation_changes},
    },
    definitions::{
        session_id,
        tools::{ToolContext, system_tool_name},
    },
    util::{array, err, now, number, record, set, text, uid},
};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;

use super::delegation::{conversation_role, system_spec};

pub(crate) fn artifact_spec() -> Value {
    json!({"name":"read_artifact","description":"Read a bounded UTF-8 slice of retained evidence. References are not authorization.","parameters":{"type":"object","properties":{"artifactRef":{"type":"string"},"offset":{"type":"integer","minimum":0},"maxBytes":{"type":"integer","minimum":1}},"required":["artifactRef","offset","maxBytes"],"additionalProperties":false},"replay":"safe","sources":[]})
}

pub(super) fn end_spec(schema: &Value) -> Value {
    json!({"name":"end","description":"Submit the structured candidate and complete this investigation. Call alone.","parameters":schema,"replay":"safe","sources":[]})
}

fn call_spec(config: &Value, conversation: &Value, name: &Value) -> Option<Value> {
    if system_tool_name(text(name)) {
        system_spec(config, conversation, text(name))
    } else if name == "end"
        && !conversation_role(config, text(&conversation["configurationKey"]))["end"].is_null()
    {
        Some(end_spec(
            &conversation_role(config, text(&conversation["configurationKey"]))["end"],
        ))
    } else {
        array(&config["registeredTools"])
            .into_iter()
            .find(|t| t["name"] == *name)
    }
}

pub(crate) fn bounded_text(text: &str, limit: usize, reference: Option<&str>) -> Result<String> {
    let suffix = reference.map_or(String::new(), |r| {
        format!("\n[Saved evidence: artifactRef={r}]")
    });
    if text.len() + suffix.len() <= limit {
        return Ok(format!("{text}{suffix}"));
    }
    let suffix = reference.map_or(
        "\n[Omitted; evidence retained in the session]".into(),
        |r| format!("\n[Omitted; artifactRef={r}]"),
    );
    let mut end = limit
        .checked_sub(suffix.len())
        .ok_or_else(|| err("tool-output-budget"))?;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    Ok(format!("{}{suffix}", &text[..end]))
}

impl Stored {
    pub(super) async fn tool_allowed(&self, call: &Value, id: &str, epoch: u64) -> Result<bool> {
        if !self.execution_allowed(epoch, id, None).await? {
            return Ok(false);
        }
        let base_config = self.config().await;
        let input = self
            .input(id)
            .await
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        let config = config_for_input(&base_config, &input);
        let c = record(
            &self.records().await,
            &format!("conversation:{}", text(&call["conversationKey"])),
        )?;
        let spec = call_spec(&config, &c, &call["name"]).ok_or_else(|| err("unknown-tool"))?;
        let (mut access, _) = self
            .access(
                &self.init().await.unwrap()["owner"],
                "tool",
                self.input(id).await.as_ref(),
                None,
            )
            .await?;
        let mut sources = array(&access["sources"]);
        for source in array(&spec["sources"]) {
            if !sources.contains(&source) {
                sources.push(source);
            }
        }
        access["sources"] = json!(sources);
        access["tool"] = json!({"name":call["name"]});
        if !call["prepared"].is_null() {
            access["tool"]["arguments"] = call["prepared"].clone();
        }
        let result = self.server()?.allowed(access).await;
        if !self.live(epoch, id).await {
            return Ok(false);
        }
        if result == Authorization::Unknown {
            self.block("authorization-unavailable", epoch).await?;
        }
        Ok(result == Authorization::Allowed)
    }

    pub(super) async fn tool_message(
        &self,
        ref_id: &str,
        message: &str,
        outcome: &str,
        reason: Option<&str>,
        id: &str,
        epoch: u64,
    ) -> Result<()> {
        self.tool_message_with_details(ref_id, message, outcome, reason, None, id, epoch)
            .await
    }

    pub(super) async fn tool_message_with_details(
        &self,
        ref_id: &str,
        message: &str,
        outcome: &str,
        reason: Option<&str>,
        details: Option<&Value>,
        id: &str,
        epoch: u64,
    ) -> Result<()> {
        let message = if let (Some(reason), Some(details)) = (reason, details) {
            json!({"error":{"code":reason,"message":reason,"details":details}}).to_string()
        } else {
            message.to_owned()
        };
        let records = self.records().await;
        let key = format!("call:{ref_id}");
        let mut call = record(&records, &key)?;
        if !call["outcome"].is_null() {
            return Ok(());
        }
        let c = &records[&format!("conversation:{}", text(&call["conversationKey"]))];
        call["message"] = json!(message);
        call["outcome"] = json!(outcome);
        if let Some(reason) = reason {
            call["reason"] = json!(reason);
        }
        if let Some(details) = details {
            call["details"] = details.clone();
        }
        call["executionState"] = json!(if outcome == "completed" {
            "success"
        } else if number(&call["attempts"]) == 0 {
            "not-executed"
        } else if call["evidence"].is_null() {
            "unknown"
        } else {
            "failed"
        });
        call["terminalAt"] = json!(now());
        let mut changes = conversation_changes(
            c,
            vec![
                json!({"role":"tool","content":message,"callId":call["providerCallId"],"callRef":call["callRef"]}),
            ],
        )?;
        changes.push((key, call));
        self.active_commit(epoch, id, changes).await?;
        Ok(())
    }

    pub(super) async fn execute_tool(
        self: &Arc<Self>,
        ref_id: &str,
        id: &str,
        epoch: u64,
    ) -> Result<()> {
        use sha2::{Digest, Sha256};
        let server = self.server()?;
        let base_config = self.config().await;
        let input = self
            .input(id)
            .await
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        let config = config_for_input(&base_config, &input);
        let limits = &config["limits"];
        let key = format!("call:{ref_id}");
        let mut call = record(&self.records().await, &key)?;
        if !call["outcome"].is_null() {
            return Ok(());
        }
        let c_key = format!("conversation:{}", text(&call["conversationKey"]));
        let c = record(&self.records().await, &c_key)?;
        let spec = call_spec(&config, &c, &call["name"]);
        let tool = server.0.tools.get(text(&call["name"]));
        let is_end = call["name"] == "end";
        if system_tool_name(text(&call["name"])) {
            let _active_call = ActiveCall::new(self.active_calls.clone(), ref_id);
            return self.execute_system_tool(ref_id, id, epoch).await;
        }
        if is_end && self.pending_messages(&c).await {
            return self
                .tool_message(
                    ref_id,
                    "Tool error: pending-parent-message.",
                    "failed",
                    Some("pending-parent-message"),
                    id,
                    epoch,
                )
                .await;
        }
        let fail = async |code: &str| {
            self.tool_message(
                ref_id,
                &format!("Tool error: {code}."),
                "failed",
                Some(code),
                id,
                epoch,
            )
            .await?;
            if is_end && code == "tool-permission-denied" {
                self.save_stop(id, "failed", code, epoch).await?;
            }
            Ok(())
        };
        let fail_error = async |error: &Error| {
            self.tool_message_with_details(
                ref_id,
                &format!("Tool error: {}.", error.code),
                "failed",
                Some(&error.code),
                error.details.as_ref(),
                id,
                epoch,
            )
            .await?;
            if is_end && error.code == "tool-permission-denied" {
                self.save_stop_error(id, "failed", error, epoch).await?;
            }
            Ok::<(), Error>(())
        };
        if spec.is_none()
            || !array(&c["tools"]).contains(&call["name"])
            || tool.is_none() && call["name"] != "read_artifact" && call["name"] != "end"
        {
            let details = json!({"constraint":"conversation-tools","tool":call["name"],"conversationId":c["id"],"callRef":call["callRef"]});
            return self
                .tool_message_with_details(
                    ref_id,
                    "Tool error: tool-not-allowed.",
                    "failed",
                    Some("tool-not-allowed"),
                    Some(&details),
                    id,
                    epoch,
                )
                .await;
        }
        let spec = spec.unwrap();
        if now() >= number(&call["deadlineAt"]) {
            return fail(if number(&call["attempts"]) > 0 {
                "tool-timeout-outcome-unknown"
            } else {
                "tool-timeout-not-executed"
            })
            .await;
        }
        if call["prepared"].is_null() {
            let parsed = serde_json::from_str::<Value>(text(&call["rawArguments"]))
                .map_err(|_| err("invalid-tool-arguments"))
                .and_then(|v| {
                    if let Some(tool) = tool {
                        tool.parse_arguments(v)
                    } else {
                        let validator = jsonschema::validator_for(&spec["parameters"])
                            .map_err(|_| err("invalid-tool-schema"))?;
                        validator
                            .validate(&v)
                            .map_err(|_| err("invalid-tool-arguments"))?;
                        Ok(v)
                    }
                });
            let parsed = match parsed {
                Ok(v) => v,
                Err(_) => return fail("invalid-tool-arguments").await,
            };
            let prepared_bytes =
                serde_json::to_vec(&parsed).map_err(|_| Error::new("storage-failed", 503))?;
            if prepared_bytes.len() > number(&limits["maxArtifactBytes"]) as usize {
                return fail_error(&err("tool-arguments-too-large")).await;
            }
            let inline_limit = number(&limits["maxModelOutputBytes"]).min(8192) as usize;
            if prepared_bytes.len() > inline_limit {
                call["preparedArtifact"] =
                    match self.store_prepared_artifact(prepared_bytes, epoch).await {
                        Ok(artifact) => artifact,
                        Err(error) if self.live(epoch, id).await => {
                            fail_error(&error).await?;
                            return Ok(());
                        }
                        Err(_) => return Ok(()),
                    };
            }
            call["prepared"] = parsed;
            self.active_commit(epoch, id, vec![(key.clone(), call.clone())])
                .await?;
        }
        if !self.tool_allowed(&call, id, epoch).await? {
            if self.live(epoch, id).await {
                fail("tool-permission-denied").await?;
            }
            return Ok(());
        }
        if call["evidence"].is_null() {
            if number(&call["attempts"]) > 0 && spec["replay"] != "safe" {
                return fail("external-outcome-unknown").await;
            }
            if number(&call["attempts"]) >= number(&limits["maxToolAttempts"])
                || number(&call["attempts"]) > 0
                    && number(&c["turn"]["toolCalls"]) >= number(&limits["maxToolCalls"])
            {
                return fail("tool-attempt-limit").await;
            }
            let execute = async {
                let _permit = server.0.tool_permits.acquire().await?;
                if !self.tool_allowed(&call, id, epoch).await? {
                    if self.live(epoch, id).await {
                        fail("tool-permission-denied").await?;
                    }
                    return Ok(());
                }
                let context = ToolContext {
                    principal: self.init().await.unwrap()["owner"].clone(),
                    channel: text(&self.init().await.unwrap()["channel"]).into(),
                    session_id: text(&self.init().await.unwrap()["sessionId"]).into(),
                    conversation_id: text(&c["id"]).into(),
                    configuration_key: text(&c["configurationKey"]).into(),
                    generation: number(&c["generation"]),
                    parent_conversation_id: if c["parent"].is_null() {
                        None
                    } else {
                        self.records()
                            .await
                            .get(&format!("conversation:{}", text(&c["parent"]["key"])))
                            .map(|parent| text(&parent["id"]).to_owned())
                    },
                    turn_id: text(&c["turn"]["id"]).into(),
                    call_ref: ref_id.into(),
                    deadline_at: number(&call["deadlineAt"]),
                    signal: self.execution_signal().await,
                };
                let mut binding = if let Some(tool) = tool {
                    tool.handler.bind(context.clone()).await?
                } else {
                    None
                };
                let outcome=async {
                if !self.tool_allowed(&call,id,epoch).await?{if self.live(epoch,id).await{fail("tool-permission-denied").await?;}return Ok(());}
                let _active_call = ActiveCall::new(self.active_calls.clone(), ref_id);
                let mut current=record(&self.records().await,&key)?;let mut changes=vec![];if number(&current["attempts"])>0{let mut c=record(&self.records().await,&c_key)?;c["turn"]["toolCalls"]=json!(number(&c["turn"]["toolCalls"])+1);changes.push((c_key.clone(),c));}if current["startedAt"].is_null(){current["startedAt"]=json!(now());}current["attempts"]=json!(number(&current["attempts"])+1);changes.push((key.clone(),current));if !self.active_commit(epoch,id,changes).await?{return Ok(());}if !self.tool_allowed(&call,id,epoch).await?{if self.live(epoch,id).await{fail("tool-permission-denied").await?;}return Ok(());}
                let result=if call["name"]=="end"{json!({"data":call["prepared"]})}else if call["name"]=="read_artifact"{self.artifact_slice(text(&call["conversationKey"]),&call["prepared"],id,epoch).await?}else if let Some(bound)=binding.as_mut(){bound.execute(call["prepared"].clone()).await?}else{tool.unwrap().handler.execute(call["prepared"].clone(),context).await?};
                if !self.live(epoch,id).await{return Ok(());}if result.get("data").is_none()||result.get("isError").is_some_and(|v|!v.is_boolean()){return Err(err("invalid-tool-result"));}let data=serde_json::to_vec(&result["data"]).map_err(|_|err("invalid-tool-result"))?;if data.len()>number(&limits["maxArtifactBytes"]) as usize{return Err(err("tool-evidence-too-large"));}
                let model_limit=spec["maxModelOutputBytes"].as_u64().unwrap_or(u64::MAX).min(number(&limits["maxModelOutputBytes"])) as usize;let mut evidence=json!({"isError":result["isError"]==true});
                if data.len()>model_limit {
                    let folder = self.folder.join("artifacts");
                    let artifact_ref = uid();
                    evidence["artifact"] = json!({"ref":artifact_ref,"bytes":data.len(),"sha256":format!("{:x}",Sha256::digest(&data))});
                    let mut state = self.state.lock().await;
                    if !state.ready || state.epoch != epoch || server.closed() {
                        return Ok(());
                    }
                    state.blocking(move |_state| -> Result<()> {
                        std::fs::create_dir_all(&folder)?;
                        let temp = folder.join(format!("{artifact_ref}.tmp"));
                        std::fs::write(&temp, &data)?;
                        std::fs::rename(temp, folder.join(format!("{artifact_ref}.json")))?;
                        Ok(())
                    }).await?;
                }else{evidence["data"]=result["data"].clone();}let receipt=set(&record(&self.records().await,&key)?,"evidence",evidence);self.active_commit(epoch,id,vec![(key.clone(),receipt)]).await?;Ok(())
                }.await;
                if let Some(bound) = binding.as_mut() {
                    let _ = bound.close().await;
                }
                outcome
            };
            let result = tokio::time::timeout(
                Duration::from_millis(number(&call["deadlineAt"]).saturating_sub(now()).max(1)),
                execute,
            )
            .await
            .unwrap_or_else(|_| Err(err("external-outcome-unknown")));
            if let Err(error) = result {
                if self.live(epoch, id).await {
                    fail_error(&error).await?;
                }
                return Ok(());
            }
        }
        if !self.live(epoch, id).await {
            return Ok(());
        }
        call = record(&self.records().await, &key)?;
        if !call["outcome"].is_null() || call["evidence"].is_null() {
            return Ok(());
        }
        if !self.tool_allowed(&call, id, epoch).await? {
            if self.live(epoch, id).await {
                fail("tool-permission-denied").await?;
            }
            return Ok(());
        }
        let evidence = &call["evidence"];
        let value = if evidence["artifact"].is_null() {
            evidence["data"].clone()
        } else {
            match self
                .read_artifact(&evidence["artifact"])
                .await
                .and_then(|b| {
                    serde_json::from_slice(&b).map_err(|_| err("tool-result-unavailable"))
                }) {
                Ok(v) => v,
                Err(_) => return fail("tool-result-unavailable").await,
            }
        };
        let projected = if let Some(tool) = tool {
            tool.handler.to_model(value)
        } else {
            Ok(value.to_string())
        };
        let text = match projected {
            Ok(text) => text,
            Err(_) => return fail("tool-result-unavailable").await,
        };
        let text = if evidence["isError"] == true {
            format!("Tool returned an error: {text}")
        } else {
            text
        };
        let limit = spec["maxModelOutputBytes"]
            .as_u64()
            .unwrap_or(u64::MAX)
            .min(number(&limits["maxModelOutputBytes"])) as usize;
        let text = bounded_text(&text, limit, evidence["artifact"]["ref"].as_str())?;
        if self.tool_allowed(&call, id, epoch).await? {
            self.tool_message(
                ref_id,
                &text,
                if evidence["isError"] == true {
                    "failed"
                } else {
                    "completed"
                },
                if evidence["isError"] == true {
                    Some("tool-returned-error")
                } else {
                    None
                },
                id,
                epoch,
            )
            .await?;
        } else if self.live(epoch, id).await {
            fail("tool-permission-denied").await?;
        }
        Ok(())
    }

    pub(crate) async fn read_artifact(&self, artifact: &Value) -> Result<Vec<u8>> {
        use sha2::{Digest, Sha256};
        session_id(text(&artifact["ref"]))?;
        let path = self
            .folder
            .join("artifacts")
            .join(format!("{}.json", text(&artifact["ref"])));
        let mut state = self.state.lock().await;
        if state.blocked == "session-closed" || self.server()?.closed() {
            return Err(Error::new("session-closed", 503));
        }
        let bytes = state
            .blocking(move |_state| std::fs::read(path))
            .await
            .map_err(|_| Error::new("artifact-unavailable", 503))?;
        if bytes.len() != number(&artifact["bytes"]) as usize
            || format!("{:x}", Sha256::digest(&bytes)) != text(&artifact["sha256"])
        {
            return Err(Error::new("artifact-corrupt", 503));
        }
        Ok(bytes)
    }

    pub(super) async fn store_response_body(
        &self,
        request_ref: &str,
        blocks: &Value,
        tool_calls: &Value,
        epoch: u64,
    ) -> Result<Option<Value>> {
        let folder = self.folder.clone();
        let request_ref = request_ref.to_owned();
        let blocks = blocks.clone();
        let tool_calls = tool_calls.clone();
        let mut state = self.state.lock().await;
        if !state.ready || state.epoch != epoch || self.server()?.closed() {
            return Err(Error::new("session-closed", 503));
        }
        state
            .blocking(move |_state| {
                crate::core::storage::native_codec::store_response_body(
                    &folder,
                    &request_ref,
                    &blocks,
                    &tool_calls,
                )
            })
            .await
    }

    async fn store_prepared_artifact(&self, bytes: Vec<u8>, epoch: u64) -> Result<Value> {
        let folder = self.folder.clone();
        let mut state = self.state.lock().await;
        if !state.ready || state.epoch != epoch || self.server()?.closed() {
            return Err(Error::new("session-closed", 503));
        }
        state
            .blocking(move |_state| {
                crate::core::storage::native_codec::store_value_artifact(&folder, &bytes)
            })
            .await
    }

    async fn artifact_slice(&self, key: &str, args: &Value, id: &str, epoch: u64) -> Result<Value> {
        let config = self.config().await;
        let limit = number(&config["limits"]["maxModelOutputBytes"]) as usize;
        let offset = args["offset"]
            .as_u64()
            .ok_or_else(|| err("invalid-artifact-range"))? as usize;
        let count = args["maxBytes"]
            .as_u64()
            .ok_or_else(|| err("invalid-artifact-range"))? as usize;
        if count == 0 || count > limit {
            return Err(err("invalid-artifact-range"));
        }
        let call = self
            .records()
            .await
            .iter()
            .find(|(k, c)| {
                k.starts_with("call:")
                    && c["conversationKey"] == key
                    && !c["outcome"].is_null()
                    && c["evidence"]["artifact"]["ref"] == args["artifactRef"]
            })
            .map(|(_, c)| c.clone())
            .ok_or_else(|| err("artifact-forbidden"))?;
        if !self.execution_allowed(epoch, id, None).await? {
            return Err(err("artifact-forbidden"));
        }
        let bytes = self.read_artifact(&call["evidence"]["artifact"]).await?;
        let text = std::str::from_utf8(&bytes).map_err(|_| err("artifact-corrupt"))?;
        if !text.is_char_boundary(offset) {
            return Err(err("invalid-artifact-range"));
        }
        let mut end = (offset + count).min(bytes.len());
        while end >= offset {
            if text.is_char_boundary(end) {
                let value = json!({"artifactRef":args["artifactRef"],"text":&text[offset..end],"nextOffset":end,"done":end==bytes.len()});
                if value.to_string().len() <= limit {
                    if end == offset && end < bytes.len() {
                        break;
                    }
                    return Ok(json!({"data":value}));
                }
            }
            if end == 0 {
                break;
            }
            end -= 1;
        }
        Err(err("artifact-page-too-small"))
    }
}
