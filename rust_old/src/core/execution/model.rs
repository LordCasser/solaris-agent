//! Model access: catalog/budget helpers, request preparation, sampling, compaction.

use crate::{
    Error, Result,
    core::{
        context::{
            compaction::{select_range, summary_payload, valid_summary},
            history::{Changes, history_changes, read_payload},
        },
        projection::{normalize_response_with_preview, project_input},
        records::binding::{config_for_input, input_for_submission},
        session::{ActiveRequest, Runtime, Stored},
        storage::attempt::{Attempt, AttemptOutcome},
    },
    definitions::{providers::model_parts, tools::system_tool_name},
    llm::{MAX_MODEL_TEXT_BYTES, chat_completions::estimate_input_tokens},
    util::{array, err, now, number, record, set, text, uid},
};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::time::Duration;

use super::delegation::system_spec;
use super::tools::end_spec;

pub(crate) fn remove(v: &mut Value, key: &str) {
    if let Some(o) = v.as_object_mut() {
        o.remove(key);
    }
}

pub(crate) fn model_catalog(role: &Value) -> Result<&Value> {
    let (provider_id, model_id) = model_parts(&role["model"])?;
    if role["provider"]["id"] != provider_id {
        return Err(err("unknown-model"));
    }
    role["provider"]["models"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|m| m["id"] == model_id)
        .ok_or_else(|| err("unknown-model"))
}

pub(crate) fn budget(role: &Value, limits: &Value) -> Result<(usize, usize)> {
    let catalog = model_catalog(role)?;
    let head = role["context"]["headroomTokens"]
        .as_u64()
        .unwrap_or(number(&limits["headroomTokens"]));
    let available = number(&catalog["contextTokens"])
        .checked_sub(number(&role["sampling"]["maxOutputTokens"]) + head)
        .ok_or_else(|| err("invalid-budget"))? as usize;
    let recent = role["context"]["keepRecentTokens"]
        .as_u64()
        .map_or(available / 4, |v| v as usize);
    if recent == 0 || recent >= available {
        return Err(err("invalid-budget"));
    }
    Ok((available, recent))
}

pub(crate) fn append_preview_block(
    blocks: &mut Vec<Value>,
    kind: &str,
    text: &str,
    requested: Option<usize>,
) -> Result<usize> {
    let expected = if blocks.last().is_some_and(|block| block["type"] == kind) {
        blocks.len() - 1
    } else {
        blocks.len()
    };
    if requested.is_some_and(|index| index != expected) {
        return Err(Error::model("invalid-stream", false));
    }
    if expected < blocks.len() {
        let prior = crate::util::text(&blocks[expected]["text"]).to_owned();
        blocks[expected]["text"] = json!(format!("{prior}{text}"));
    } else {
        blocks.push(json!({"type":kind,"text":text}));
    }
    Ok(expected)
}

impl Stored {
    pub(super) async fn prepare_request(
        &self,
        role: &Value,
        messages: Value,
        owner: Value,
        tools: &[Value],
    ) -> Result<(Value, Changes)> {
        let base_config = self.config().await;
        let records = self.records().await;
        let input = owner["submissionId"]
            .as_str()
            .and_then(|submission| input_for_submission(&records, submission))
            .cloned()
            .unwrap_or(Value::Null);
        let config = config_for_input(&base_config, &input);
        let request_ref = uid();
        let catalog = model_catalog(role)?;
        let mut fixed = json!({"model":catalog.get("wireModelId").unwrap_or(&catalog["id"]),"maxOutputTokens":role["sampling"]["maxOutputTokens"]});
        if !tools.is_empty() {
            fixed["tools"]=json!(array(&config["registeredTools"]).iter().filter(|t|tools.contains(&t["name"])).map(|t|json!({"name":t["name"],"description":t["description"],"parameters":t["parameters"]})).collect::<Vec<_>>());
        }
        for name in tools.iter().filter(|name| system_tool_name(text(name))) {
            let c = if let Some(key) = owner["conversationKey"].as_str() {
                record(&self.records().await, &format!("conversation:{key}"))?
            } else {
                json!({"generation":0})
            };
            if let Some(spec) = system_spec(&config, &c, text(name)) {
                fixed["tools"].as_array_mut().unwrap().push(spec);
            }
        }
        if tools.contains(&json!("end")) {
            fixed["tools"]
                .as_array_mut()
                .unwrap()
                .push(end_spec(&role["end"]));
        }
        let (payload, changes) = if let Some(messages) = messages.as_array() {
            fixed["history"] = json!({"id":request_ref,"count":messages.len()});
            (fixed, history_changes(&request_ref, 0, messages.clone()))
        } else {
            fixed["history"] = messages.clone();
            (fixed, vec![])
        };
        let mut candidate = self.records().await;
        for (k, v) in &changes {
            candidate.insert(k.clone(), v.clone());
        }
        let estimated = estimate_input_tokens(&read_payload(&candidate, &payload)?);
        if messages.is_array() && estimated >= budget(role, &config["limits"])?.0 {
            return Err(err("context-budget"));
        }
        Ok((
            json!({"requestRef":request_ref,"model":role["model"],"payload":payload,"estimatedInputTokens":estimated,"owner":owner,"purpose":"answer"}),
            changes,
        ))
    }

    async fn attempts(&self, request_ref: &str) -> Result<Vec<Attempt>> {
        let mut attempts = self
            .records()
            .await
            .iter()
            .filter(|(k, _)| k.starts_with("attempt:"))
            .map(|(_, v)| Attempt::read(v))
            .collect::<Result<Vec<_>>>()?;
        attempts.retain(|attempt| attempt.request_ref == request_ref);
        attempts.sort_by_key(|attempt| attempt.number);
        Ok(attempts)
    }

    pub(super) async fn sample(
        &self,
        original_key: &str,
        role: &Value,
        id: &str,
        epoch: u64,
    ) -> Result<Option<Value>> {
        let server = self.server()?;
        let base_config = self.config().await;
        let records = self.records().await;
        let request_owner = records
            .get(original_key)
            .map(|request| request["owner"].clone())
            .unwrap_or(Value::Null);
        let input = request_owner["submissionId"]
            .as_str()
            .and_then(|submission| input_for_submission(&records, submission))
            .cloned()
            .unwrap_or(Value::Null);
        let config = config_for_input(&base_config, &input);
        let limits = &config["limits"];
        if server.0.providers.get(text(&role["provider"]["id"])) != Some(&role["provider"]) {
            self.block("implementation-unavailable", epoch).await?;
            return Ok(None);
        }
        let mut key = original_key.to_owned();
        loop {
            let request = record(&self.records().await, &key)?;
            if request["model"] != role["model"] {
                return Err(Error::new("corrupt-session", 503));
            }
            let deadline = number(&request["owner"]["deadlineAt"]);
            let authorization_deadline = (!request["owner"]["conversationKey"].is_null()
                || request["purpose"] == "summary"
                || request["purpose"] == "ask")
                .then_some(deadline);
            if !self
                .execution_allowed_until(epoch, id, Some(&request["model"]), authorization_deadline)
                .await?
            {
                return Ok(None);
            }
            if let Some(next) = request["replacedBy"].as_str() {
                key = format!("request:{next}");
                continue;
            }
            if now() >= deadline {
                self.save_stop(id, "cancelled", "deadline", epoch).await?;
                return Ok(None);
            }
            if !request["result"].is_null() {
                return Ok(Some(request["result"].clone()));
            }
            let attempts = self.attempts(text(&request["requestRef"])).await?;
            let previous = attempts.last().and_then(|attempt| attempt.outcome.as_ref());
            let failure = match previous {
                Some(AttemptOutcome::Error {
                    code,
                    retryable,
                    retry_at,
                    details,
                }) => Some((code.as_str(), *retryable, *retry_at, details.clone())),
                _ => None,
            };
            if request["purpose"] == "answer"
                && !request["owner"]["conversationKey"].is_null()
                && (self
                    .records()
                    .await
                    .contains_key(&format!("compaction:{}", text(&request["requestRef"])))
                    || number(&request["estimatedInputTokens"]) as usize >= budget(role, limits)?.0
                    || failure
                        .as_ref()
                        .is_some_and(|(code, _, _, _)| *code == "context-overflow")
                        && request["compactionAttempted"] != true)
            {
                self.compact(&key, role, id, epoch).await?;
                if !self.live(epoch, id).await
                    || record(&self.records().await, &key)?["replacedBy"].is_null()
                {
                    return Ok(None);
                }
                continue;
            }
            if request["purpose"] == "summary"
                && (failure
                    .as_ref()
                    .is_some_and(|(_, retryable, _, _)| !retryable)
                    || attempts.len() >= 2)
            {
                let error = err(
                    if failure.as_ref().is_some_and(|(code, retryable, _, _)| {
                        *code == "storage-failed" && !retryable
                    }) {
                        "storage-failed"
                    } else {
                        "context-budget"
                    },
                );
                return Err(match failure.and_then(|(_, _, _, details)| details) {
                    Some(details) => error.with_details(details),
                    None => error,
                });
            }
            if let Some((code, false, _, details)) = failure {
                let error = err(code);
                return Err(match details {
                    Some(details) => error.with_details(details),
                    None => error,
                });
            }
            if attempts.len()
                >= request["attemptLimit"]
                    .as_u64()
                    .unwrap_or(number(&limits["maxAttempts"])) as usize
            {
                let error = err(failure
                    .as_ref()
                    .map_or("attempt-limit", |(code, _, _, _)| code));
                return Err(match failure.and_then(|(_, _, _, details)| details) {
                    Some(details) => error.with_details(details),
                    None => error,
                });
            }
            let retry_at = failure.as_ref().map_or(0, |(_, _, retry_at, _)| *retry_at);
            if retry_at > now() {
                tokio::time::sleep(Duration::from_millis(
                    retry_at
                        .saturating_sub(now())
                        .min(deadline.saturating_sub(now())),
                ))
                .await;
            }
            let _permit = server.0.requests.acquire().await?;
            if !self
                .execution_allowed_until(epoch, id, Some(&role["model"]), authorization_deadline)
                .await?
            {
                return Ok(None);
            }
            let secret = tokio::time::timeout(
                Duration::from_millis(server.0.options.authorization_timeout_ms),
                server.0.options.resolve_credential.resolve(
                    self.init().await.unwrap()["owner"].clone(),
                    text(&role["provider"]["auth"]["credentialRef"]),
                ),
            )
            .await;
            let secret = match secret {
                Ok(Ok(secret)) if !secret.is_empty() => secret,
                _ => {
                    if self.live(epoch, id).await {
                        self.block("credential-unavailable", epoch).await?;
                    }
                    return Ok(None);
                }
            };
            if !self
                .execution_allowed_until(epoch, id, Some(&role["model"]), authorization_deadline)
                .await?
            {
                return Ok(None);
            }
            let number = attempts.len() + 1;
            let attempt = Attempt::new(text(&request["requestRef"]).to_owned(), number, now());
            let attempt_key = attempt.key();
            {
                let mut state = self.state.lock().await;
                state.previews.remove(text(&request["requestRef"]));
                if !request["messageId"].is_null() {
                    state.partial = Value::Null;
                }
            }
            if !self
                .active_commit(epoch, id, vec![(attempt_key.clone(), attempt.into_value())])
                .await?
            {
                return Ok(None);
            }
            if !self
                .execution_allowed_until(epoch, id, Some(&role["model"]), authorization_deadline)
                .await?
            {
                return Ok(None);
            }
            let payload = read_payload(&self.records().await, &request["payload"])?;
            let mut sequence = 0u64;
            let mut result = None;
            let sampling = async {
                if config["delegation"].is_object()
                    && !request["owner"]["conversationKey"].is_null()
                {
                    if let Some(details) = self.ask_request_allowed(&request, id, epoch).await? {
                        return Err(err("conversation-forbidden").with_details(details));
                    }
                }
                let _active_request =
                    ActiveRequest::new(self.active_requests.clone(), text(&request["requestRef"]));
                let mut stream = server
                    .0
                    .options
                    .protocol
                    .stream(json!({"provider":role["provider"],"payload":payload,"secret":secret}))
                    .await?;
                while let Some(event) = stream.next().await {
                    let event = event?;
                    if !self.live(epoch, id).await {
                        return Ok(());
                    }
                    if result.is_some() {
                        return Err(Error::model("invalid-stream", false));
                    }
                    if event["type"] == "delta" {
                        let part = event["text"]
                            .as_str()
                            .ok_or_else(|| Error::model("invalid-stream", false))?;
                        if part.is_empty() {
                            continue;
                        }
                        let kind = event["kind"].as_str().unwrap_or("text");
                        if !matches!(kind, "text" | "reasoning") {
                            return Err(Error::model("invalid-stream", false));
                        }
                        let requested_index =
                            event["blockIndex"].as_u64().map(|index| index as usize);
                        let mut state = self.state.lock().await;
                        let input = self.input_without_lock(&state, id)?.clone();
                        if !state.ready
                            || server.closed()
                            || state.epoch != epoch
                            || !input["stop"].is_null()
                            || !input["terminal"].is_null()
                        {
                            return Ok(());
                        }
                        let request_ref = text(&request["requestRef"]).to_owned();
                        let conversation_id = request["owner"]["conversationKey"]
                            .as_str()
                            .and_then(|key| {
                                state.journal.records.get(&format!("conversation:{key}"))
                            })
                            .map_or(Value::Null, |conversation| conversation["id"].clone());
                        let turn_id = request["owner"]["turnId"]
                            .as_str()
                            .map_or(Value::Null, |turn| json!(turn));
                        let (block_index, blocks, text) = {
                            let preview = state
                                .previews
                                .entry(request_ref.clone())
                                .or_insert_with(|| {
                                    json!({"requestRef":request_ref,"attempt":number,"conversationId":conversation_id,"turnId":turn_id,"blocks":[]})
                                });
                            if crate::util::number(&preview["attempt"]) != number as u64 {
                                *preview = json!({"requestRef":request_ref,"attempt":number,"conversationId":conversation_id,"turnId":turn_id,"blocks":[]});
                            }
                            let mut blocks = array(&preview["blocks"]);
                            let block_index =
                                append_preview_block(&mut blocks, kind, part, requested_index)?;
                            let output_bytes = blocks
                                .iter()
                                .map(|block| text(&block["text"]).len())
                                .sum::<usize>();
                            if output_bytes > MAX_MODEL_TEXT_BYTES {
                                return Err(Error::model("model-output-too-large", false));
                            }
                            preview["blocks"] = json!(blocks);
                            let text = array(&preview["blocks"])
                                .iter()
                                .filter(|block| block["type"] == "text")
                                .map(|block| text(&block["text"]))
                                .collect::<String>();
                            (block_index, preview["blocks"].clone(), text)
                        };
                        sequence += 1;
                        let input_delta = json!({"turnId":input["turnId"],"requestRef":request_ref,"attempt":number,"messageId":request["messageId"],"kind":kind,"blockIndex":block_index,"text":part,"sequence":sequence});
                        let session_delta = json!({
                            "type":"delta",
                            "sessionId":state.journal.records["init"]["sessionId"],
                            "commitSeq":state.journal.seq,
                            "conversationId":conversation_id,
                            "turnId":turn_id,
                            "delta":{"requestRef":request_ref,"attempt":number,"kind":kind,"blockIndex":block_index,"text":part,"sequence":sequence}
                        });
                        let notice = if !request["messageId"].is_null() {
                            state.partial = json!({"turnId":input["turnId"],"requestRef":request_ref,"attempt":number,"messageId":request["messageId"],"text":text,"blocks":blocks});
                            let input_view = project_input(&state, &input);
                            json!({"type":"delta","delta":input_delta,"input":input_view,"sessionDelta":session_delta})
                        } else {
                            json!({"type":"content-delta","sessionDelta":session_delta})
                        };
                        drop(state);
                        let _ = self.notices.send(notice);
                        continue;
                    }
                    if event.get("usage").is_some() || event.get("finalFields").is_some() {
                        let mut attempt =
                            Attempt::read(&record(&self.records().await, &attempt_key)?)?;
                        attempt.merge_usage(&event)?;
                        self.active_commit(
                            epoch,
                            id,
                            vec![(attempt_key.clone(), attempt.into_value())],
                        )
                        .await?;
                    }
                    if event["type"] == "result" {
                        let mut saved = event.clone();
                        remove(&mut saved, "type");
                        let preview = self
                            .state
                            .lock()
                            .await
                            .previews
                            .get(text(&request["requestRef"]))
                            .filter(|preview| {
                                crate::util::number(&preview["attempt"]) == number as u64
                            })
                            .cloned();
                        saved = normalize_response_with_preview(saved, preview.as_ref())?;
                        let output_bytes = array(&saved["blocks"])
                            .iter()
                            .map(|block| text(&block["text"]).len())
                            .sum::<usize>();
                        if output_bytes > MAX_MODEL_TEXT_BYTES {
                            return Err(Error::model("model-output-too-large", false));
                        }
                        result = Some(saved);
                    }
                }
                if result.is_none() {
                    return Err(Error::model("incomplete-stream", true));
                }
                Ok(())
            };
            let sampled = tokio::time::timeout(
                Duration::from_millis(
                    crate::util::number(&limits["requestTimeoutMs"])
                        .min(deadline.saturating_sub(now()))
                        .max(1),
                ),
                sampling,
            )
            .await
            .unwrap_or_else(|_| Err(Error::model("transport", true)));
            if !self.live(epoch, id).await {
                let mut state = self.state.lock().await;
                let request_ref = text(&request["requestRef"]);
                state.previews.remove(request_ref);
                if state.partial["requestRef"] == request_ref {
                    state.partial = Value::Null;
                }
                return Ok(None);
            }
            let mut attempt = Attempt::read(&record(&self.records().await, &attempt_key)?)?;
            match sampled {
                Ok(()) => {
                    {
                        let mut state = self.state.lock().await;
                        state.previews.remove(text(&request["requestRef"]));
                        if !request["messageId"].is_null() {
                            state.partial = Value::Null;
                        }
                    }
                    let result = result.unwrap();
                    let tool_calls = result
                        .get("toolCalls")
                        .filter(|calls| calls.is_array())
                        .cloned()
                        .unwrap_or_else(|| json!([]));
                    let body = match self
                        .store_response_body(
                            text(&request["requestRef"]),
                            &result["blocks"],
                            &tool_calls,
                            epoch,
                        )
                        .await
                    {
                        Ok(body) => body,
                        Err(error) => {
                            attempt.outcome = Some(AttemptOutcome::Error {
                                code: error.code.clone(),
                                retryable: false,
                                retry_at: now(),
                                details: error.details.clone(),
                            });
                            self.active_commit(
                                epoch,
                                id,
                                vec![(attempt_key, attempt.into_value())],
                            )
                            .await?;
                            return Err(error);
                        }
                    };
                    attempt.outcome = Some(AttemptOutcome::Result);
                    let mut saved_request = request.clone();
                    if let Some(body) = body {
                        saved_request["resultBody"] = body;
                    }
                    self.active_commit(
                        epoch,
                        id,
                        vec![
                            (attempt_key, attempt.into_value()),
                            (key.clone(), set(&saved_request, "result", result)),
                        ],
                    )
                    .await?;
                }
                Err(error) => {
                    {
                        let mut state = self.state.lock().await;
                        state.previews.remove(text(&request["requestRef"]));
                        if !request["messageId"].is_null() {
                            state.partial = Value::Null;
                        }
                    }
                    attempt.outcome = Some(AttemptOutcome::Error {
                        code: error.code,
                        retryable: error.retryable,
                        retry_at: now() + error.retry_after_ms.clamp(100, 30000),
                        details: error.details.clone(),
                    });
                    self.active_commit(epoch, id, vec![(attempt_key, attempt.into_value())])
                        .await?;
                }
            }
        }
    }

    fn input_without_lock<'a>(&self, state: &'a Runtime, id: &str) -> Result<&'a Value> {
        state
            .journal
            .records
            .get(&format!("input:{id}"))
            .ok_or_else(|| Error::new("corrupt-session", 503))
    }

    async fn compact(&self, key: &str, role: &Value, id: &str, epoch: u64) -> Result<()> {
        let base_config = self.config().await;
        let original = record(&self.records().await, key)?;
        let input = input_for_submission(
            &self.records().await,
            text(&original["owner"]["submissionId"]),
        )
        .cloned()
        .ok_or_else(|| Error::new("corrupt-session", 503))?;
        let config = config_for_input(&base_config, &input);
        let limits = &config["limits"];
        let mut source = record(&self.records().await, key)?;
        let remaining = source["attemptLimit"]
            .as_u64()
            .unwrap_or(number(&limits["maxAttempts"]))
            .saturating_sub(self.attempts(text(&source["requestRef"])).await?.len() as u64);
        if remaining == 0 {
            return Err(err("context-budget"));
        }
        let span_key = format!("compaction:{}", text(&source["requestRef"]));
        let span = if let Some(span) = self.records().await.get(&span_key) {
            span.clone()
        } else {
            if source["compactionAttempted"] == true {
                return Err(err("context-budget"));
            }
            let selected = select_range(
                &self.records().await,
                &source["payload"],
                1 + array(&config["knowledge"]).len(),
                text(&source["owner"]["turnId"]),
                budget(role, limits)?.1,
            )?
            .ok_or_else(|| err("context-budget"))?;
            let payload = summary_payload(&self.records().await, &source["payload"], &selected)?;
            let ref_id = uid();
            let mut stored = payload.clone();
            remove(&mut stored, "messages");
            stored["history"] = json!({"id":ref_id,"count":array(&payload["messages"]).len()});
            let estimate = estimate_input_tokens(&payload);
            let catalog = model_catalog(role)?;
            let available = number(&catalog["contextTokens"]).saturating_sub(
                number(&payload["maxOutputTokens"])
                    + role["context"]["headroomTokens"]
                        .as_u64()
                        .unwrap_or(number(&limits["headroomTokens"])),
            );
            if estimate >= available as usize {
                return Err(err("context-budget"));
            }
            let mut owner = source["owner"].clone();
            remove(&mut owner, "conversationKey");
            let summary = json!({"requestRef":ref_id,"model":source["model"],"payload":stored,"estimatedInputTokens":estimate,"owner":owner,"purpose":"summary","summaryFor":source["requestRef"],"attemptLimit":2});
            let mut span = json!({"source":source["requestRef"],"summary":ref_id,"historyId":source["payload"]["history"]["id"],"from":selected["from"],"to":selected["to"]});
            if !source["payload"]["history"]["compaction"].is_null() {
                span["previous"] = source["payload"]["history"]["compaction"].clone();
            }
            let mut changes = history_changes(&ref_id, 0, array(&payload["messages"]));
            changes.extend([
                (
                    key.to_owned(),
                    set(&source, "compactionAttempted", json!(true)),
                ),
                (span_key.clone(), span.clone()),
                (format!("request:{ref_id}"), summary),
            ]);
            if !self.active_commit(epoch, id, changes).await? {
                return Ok(());
            }
            span
        };
        let Some(result) = Box::pin(self.sample(
            &format!("request:{}", text(&span["summary"])),
            role,
            id,
            epoch,
        ))
        .await?
        else {
            return Ok(());
        };
        if !self
            .execution_allowed_until(
                epoch,
                id,
                Some(&role["model"]),
                Some(number(&source["owner"]["deadlineAt"])),
            )
            .await?
        {
            return Ok(());
        }
        source = record(&self.records().await, key)?;
        let c_key = format!("conversation:{}", text(&source["owner"]["conversationKey"]));
        let mut c = record(&self.records().await, &c_key)?;
        if c["turn"]["request"] != key
            || c["turn"]["id"] != source["owner"]["turnId"]
            || c["compaction"] != span["previous"]
        {
            return Ok(());
        }
        let summary = record(
            &self.records().await,
            &format!("request:{}", text(&span["summary"])),
        )?;
        if !valid_summary(
            &result,
            &read_payload(&self.records().await, &summary["payload"])?,
        ) {
            return Err(err("context-budget"));
        }
        let ref_id = uid();
        let adopted = set(&span, "replacement", json!(ref_id));
        let mut payload = source["payload"].clone();
        payload["history"]["compaction"] = source["requestRef"].clone();
        let mut candidate = self.records().await;
        candidate.insert(span_key.clone(), adopted.clone());
        let estimated = estimate_input_tokens(&read_payload(&candidate, &payload)?);
        if estimated >= budget(role, limits)?.0
            || estimated >= number(&source["estimatedInputTokens"]) as usize
        {
            return Err(err("context-budget"));
        }
        let mut replacement = source.clone();
        replacement["requestRef"] = json!(ref_id);
        replacement["payload"] = payload;
        replacement["estimatedInputTokens"] = json!(estimated);
        replacement["replaces"] = source["requestRef"].clone();
        replacement["attemptLimit"] = json!(remaining);
        c["compaction"] = source["requestRef"].clone();
        c["turn"]["request"] = json!(format!("request:{ref_id}"));
        self.active_commit(
            epoch,
            id,
            vec![
                (span_key, adopted),
                (key.into(), set(&source, "replacedBy", json!(ref_id))),
                (format!("request:{ref_id}"), replacement),
                (c_key, c),
            ],
        )
        .await?;
        Ok(())
    }
}
