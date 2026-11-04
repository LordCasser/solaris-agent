//! Read-only session queries over committed snapshots.

use crate::{
    Error, Result,
    core::{
        context::history::read_payload,
        execution::{delegation::conversation_role, model_catalog, remove},
        projection::{
            activity_projection, after, inputs_from, page, page_limit, project_input,
            public_message, public_tool_value, runtime_partials,
        },
        records::{
            binding::{
                binding_config, config_for_input, input_binding_config, input_for_submission,
            },
            options::options as configuration_options,
            timeline::{branched, current_branch, node, reachable},
        },
        server::Authorization,
        storage::journal::Records,
    },
    definitions::identifier,
    util::{array, err, number, owned, text},
};
use serde_json::{Value, json};
use std::collections::HashSet;

use super::{HistoryOptions, SafePointsOptions, Session, ToolFactsOptions, ToolValueField};

struct RequestSnapshot {
    seq: u64,
    init: Value,
    request: Value,
    input: Value,
    config: Value,
    read_access: Value,
    source_checks: Vec<(Value, Value)>,
}

fn boundary_cursor(
    session: &str,
    records: &Records,
    branch: &Value,
    until: u64,
    after: usize,
    resource: &str,
) -> String {
    json!({"session":session,"channel":records["init"]["channel"],"branchId":branch["branchId"],"head":branch["head"],"untilCommit":until,"after":after,"resource":resource}).to_string()
}

fn read_boundary(
    records: &Records,
    seq: u64,
    session: &str,
    branch_id: Option<&str>,
    head: Option<&str>,
    until: Option<u64>,
    cursor: Option<&str>,
    resource: &str,
) -> Result<(Value, u64, usize)> {
    let parsed = cursor
        .map(|v| serde_json::from_str::<Value>(v).map_err(|_| err("invalid-cursor")))
        .transpose()?;
    let cursor = parsed.as_ref();
    if let Some(c) = cursor {
        if c["session"] != session
            || c["channel"] != records["init"]["channel"]
            || c["resource"] != resource
            || branch_id.is_some_and(|b| c["branchId"] != b)
            || head.is_some_and(|h| c["head"] != h)
            || until.is_some_and(|u| c["untilCommit"] != u)
            || c["after"].as_u64().is_none()
        {
            return Err(err("invalid-cursor"));
        }
    }
    let id = branch_id
        .or_else(|| cursor.and_then(|c| c["branchId"].as_str()))
        .unwrap_or(text(&records["timeline-current"]["branchId"]));
    let metadata = records
        .get(&format!("timeline-branch:{id}"))
        .ok_or_else(|| err("invalid-branch"))?;
    let until = until
        .or_else(|| cursor.and_then(|c| c["untilCommit"].as_u64()))
        .unwrap_or(seq);
    if until > seq || until < number(&metadata["createdSeq"]) {
        return Err(err("invalid-commit"));
    }
    let selected = if let Some(head) = head.or_else(|| cursor.and_then(|c| c["head"].as_str())) {
        let selected = node(records, head).map_err(|_| err("invalid-head"))?;
        if !reachable(
            records,
            text(&metadata["head"]),
            number(&selected["commitSeq"]),
        ) || number(&selected["commitSeq"]) > until
        {
            return Err(err("invalid-head"));
        }
        head.to_owned()
    } else {
        records
            .path(text(&metadata["head"]))
            .and_then(|p| p.floor(until))
            .map(|e| text(&e.value["head"]).to_owned())
            .ok_or_else(|| err("invalid-head"))?
    };
    Ok((
        json!({"branchId":id,"head":selected}),
        until,
        cursor.map_or(0, |c| number(&c["after"]) as usize),
    ))
}

impl Session {
    pub async fn usage(&self, options: crate::UsageOptions) -> Result<Value> {
        let (records, seq, generation) = {
            let state = self.stored.state.lock().await;
            (
                state.journal.records.clone(),
                state.journal.seq,
                state.observer_generation,
            )
        };
        let init = records
            .get("init")
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        let access = self.basic_read_access(init)?;
        self.authorize_read(access.clone()).await?;
        let value = crate::usage::project(&records, seq, &options)?;
        self.authorize_read(access).await?;
        if self.stored.state.lock().await.observer_generation != generation {
            return Err(Error::new("observation-ended", 503));
        }
        Ok(value)
    }

    async fn request_snapshot(&self, request_ref: &str) -> Result<RequestSnapshot> {
        let (records, seq) = {
            let state = self.stored.state.lock().await;
            (state.journal.records.clone(), state.journal.seq)
        };
        let init = records
            .get("init")
            .ok_or_else(|| Error::new("session-not-found", 404))?;
        let access = self.basic_read_access(init)?;
        self.authorize_read(access).await?;
        let request = records
            .iter()
            .find(|(key, value)| key.starts_with("request:") && value["requestRef"] == request_ref)
            .map(|(_, request)| request)
            .ok_or_else(|| Error::new("request-not-found", 404))?;
        let input = input_for_submission(&records, text(&request["owner"]["submissionId"]))
            .ok_or_else(|| Error::new("request-not-found", 404))?;
        let config = input_binding_config(init, &records, input)?;
        let mut sources = array(&config["knowledge"])
            .iter()
            .map(|material| material["source"].clone())
            .collect::<Vec<_>>();
        for skill in array(&input["configuration"]["knowledge"]) {
            let source = json!(format!("skill:{}", text(&skill)));
            if !sources.contains(&source) {
                sources.push(source);
            }
        }
        for skill in array(&input["inheritedSources"]) {
            let source = json!(format!("skill:{}", text(&skill)));
            if !sources.contains(&source) {
                sources.push(source);
            }
        }
        let read_access = json!({
            "principal":self.principal,
            "owner":init["owner"],
            "action":"read",
            "channel":init["channel"],
            "sources":sources
        });
        self.authorize_read(read_access.clone()).await?;

        let mut source_refs = array(&request["sourceCallRefs"])
            .into_iter()
            .map(|value| text(&value).to_owned())
            .collect::<HashSet<_>>();
        let payload_messages = if request["payload"]["history"].is_object() {
            read_payload(&records, &request["payload"])?["messages"]
                .as_array()
                .cloned()
                .unwrap_or_default()
        } else {
            array(&request["payload"]["messages"])
        };
        for message in payload_messages {
            for tool_call in array(&message["toolCalls"]) {
                if let Some(call) = records
                    .call_by_provider_call_id(text(&message["turnId"]), text(&tool_call["id"]))
                {
                    source_refs.insert(text(&call["callRef"]).to_owned());
                }
            }
        }
        let mut source_checks = vec![];
        for reference in source_refs {
            let Some(call) = records.get(&format!("call:{reference}")) else {
                continue;
            };
            if call["evidence"].is_null() {
                continue;
            }
            let source_input =
                input_for_submission(&records, text(&call["submissionId"])).unwrap_or(input);
            source_checks.push((call.clone(), source_input.clone()));
            self.authorize_fact(call, source_input).await?;
        }

        Ok(RequestSnapshot {
            seq,
            init: init.clone(),
            request: request.clone(),
            input: input.clone(),
            config,
            read_access,
            source_checks,
        })
    }

    async fn reauthorize_request_snapshot(&self, snapshot: &RequestSnapshot) -> Result<()> {
        self.authorize_read(snapshot.read_access.clone()).await?;
        for (call, source_input) in &snapshot.source_checks {
            self.authorize_fact(call, source_input).await?;
        }
        Ok(())
    }

    pub async fn context(&self, request_ref: &str) -> Result<Value> {
        if request_ref.is_empty() {
            return Err(Error::new("invalid-context-scope", 400));
        }
        let snapshot = self.request_snapshot(request_ref).await?;
        let effective = config_for_input(&snapshot.config, &snapshot.input);
        let role = if snapshot.init["kind"] == "generation" {
            &effective["generate"]
        } else {
            conversation_role(
                &effective,
                text(&snapshot.request["owner"]["configurationKey"]),
            )
        };
        let catalog = model_catalog(role).ok();
        let context_tokens = catalog
            .and_then(|catalog| catalog.get("contextTokens"))
            .and_then(Value::as_u64);
        let estimated_input_tokens = snapshot.request["estimatedInputTokens"].as_u64();
        let reserved_output_tokens = snapshot.request["payload"]["maxOutputTokens"].as_u64();
        let headroom_tokens = role["context"]["headroomTokens"]
            .as_u64()
            .or_else(|| effective["limits"]["headroomTokens"].as_u64());
        let remaining_input_tokens = match (
            context_tokens,
            estimated_input_tokens,
            reserved_output_tokens,
            headroom_tokens,
        ) {
            (Some(window), Some(estimated), Some(reserved), Some(headroom)) => Some(
                window.saturating_sub(estimated.saturating_add(reserved).saturating_add(headroom)),
            ),
            _ => None,
        };
        let value = json!({
            "sessionId":snapshot.init["sessionId"],
            "requestRef":request_ref,
            "commitSeq":snapshot.seq,
            "model":snapshot.request["model"],
            "contextTokens":context_tokens,
            "estimatedInputTokens":estimated_input_tokens,
            "reservedOutputTokens":reserved_output_tokens,
            "headroomTokens":headroom_tokens,
            "remainingInputTokens":remaining_input_tokens
        });
        self.reauthorize_request_snapshot(&snapshot).await?;
        Ok(value)
    }

    pub async fn response(&self, request_ref: &str) -> Result<Value> {
        let snapshot = self.request_snapshot(request_ref).await.map_err(|error| {
            if error.code == "request-not-found" {
                Error::new("response-not-found", 404)
            } else {
                error
            }
        })?;
        let result = snapshot
            .request
            .get("result")
            .filter(|result| !result.is_null())
            .ok_or_else(|| Error::new("response-not-found", 404))?;
        let blocks = result
            .get("blocks")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_else(|| {
                let text = text(&result["text"]);
                if text.is_empty() {
                    vec![]
                } else {
                    vec![json!({"type":"text","text":text})]
                }
            });
        let value = json!({
            "sessionId":snapshot.init["sessionId"],
            "requestRef":request_ref,
            "commitSeq":snapshot.seq,
            "model":snapshot.request["model"],
            "text":result["text"],
            "stop":result["stop"],
            "blocks":blocks
        });
        self.reauthorize_request_snapshot(&snapshot).await?;
        Ok(value)
    }

    pub async fn view(&self) -> Result<Value> {
        let stored = &self.stored;
        let (mut view, latest, is_loop) = {
            let state = stored.state.lock().await;
            let records = &state.journal.records;
            let init = &records["init"];
            let inputs = inputs_from(records);
            let active = inputs
                .iter()
                .any(|i| i["terminal"].is_null() && i["delivery"] != "queued");
            let interactive = init["kind"] == "interactive";
            let rewind = interactive || init["kind"] == "workflow";
            let binding_id = records
                .get("session-binding")
                .and_then(|binding| binding["bindingId"].as_str());
            let binding = binding_id.and_then(|id| records.get(&format!("binding:{id}")));
            let bound_hash = binding
                .map_or_else(
                    || text(&init["implementationHash"]),
                    |binding| text(&binding["implementationHash"]),
                )
                .to_owned();
            let bound_config = binding_config(init, records, binding_id)?;
            let server = stored.server()?;
            let available_hash = server
                .0
                .options
                .implementation_hashes
                .get(text(&init["channel"]))
                .cloned();
            let compatible = available_hash.as_deref().is_some_and(|available| {
                server.binding_compatible(
                    text(&init["channel"]),
                    text(&init["kind"]),
                    &bound_config,
                    &bound_hash,
                ) && available == bound_hash
            });
            let latest = if interactive {
                records
                    .get(&format!(
                        "input:{}",
                        text(&records["conversation:main"]["turn"]["requestId"])
                    ))
                    .cloned()
            } else {
                inputs.last().cloned()
            };
            let mut view = json!({"sessionId":init["sessionId"],"channel":init["channel"],"kind":init["kind"],"commitSeq":state.journal.seq,"capabilities":{"queue":interactive,"steer":false,"interrupt":false,"textStream":interactive,"manualCompact":false,"rewind":rewind},"active":active,"cancelRequested":latest.as_ref().is_some_and(|i|i["stop"]["status"]=="cancelled")});
            if let Some(metadata) = init.get("metadata") {
                view["metadata"] = metadata.clone();
            }
            view["implementation"] = json!({"boundHash":bound_hash,"availableHash":available_hash,"compatible":compatible});
            if branched(records) {
                view["branch"] = current_branch(records);
            }
            if let Some(input) = &latest {
                view["latestInput"] = project_input(&state, input);
            }
            if interactive {
                let c = &records["conversation:main"];
                view["conversationId"] = c["id"].clone();
                view["queuedRequestIds"] = json!(
                    inputs
                        .iter()
                        .filter(|i| i["delivery"] == "queued")
                        .map(|i| i["requestId"].clone())
                        .collect::<Vec<_>>()
                );
                if !c["turn"].is_null() && c["turn"]["terminal"].is_null() {
                    view["activeTurnId"] = c["turn"]["id"].clone();
                }
            }
            if init["kind"] == "loop" {
                let l = &records["loop"];
                let status = if !l["stoppedAt"].is_null() {
                    if active { "stopping" } else { "stopped" }
                } else if !state.ready || !l["blocked"].is_null() {
                    "blocked"
                } else if active {
                    "working"
                } else if !l["first"].is_null() {
                    "waiting"
                } else {
                    "idle"
                };
                view["loop"] = json!({"status":status,"intervalMs":init["config"]["intervalMs"]});
                view["cancelRequested"] = json!(!l["stoppedAt"].is_null());
                if status == "waiting" {
                    view["loop"]["nextAt"] = l["nextAt"].clone();
                }
                if status == "blocked" {
                    view["loop"]["reason"] =
                        l.get("blocked").cloned().unwrap_or(json!(state.blocked));
                }
            }
            (view, latest, init["kind"] == "loop")
        };
        let fixed = view
            .get("branch")
            .map(|b| json!({"branchId":b["branchId"],"historyHead":b["head"]}));
        stored
            .require(&self.principal, "read", fixed.as_ref())
            .await?;
        if let Some(latest) = latest {
            if let Err(error) = stored.require(&self.principal, "read", Some(&latest)).await {
                if is_loop && error.code == "forbidden" {
                    remove(&mut view, "latestInput");
                } else {
                    return Err(error);
                }
            }
        }
        Ok(view)
    }

    /// Read the channel's public configuration choices and this session's current selections.
    pub async fn configuration(&self) -> Result<Value> {
        let (init, options, values, seq, branch) = {
            let state = self.stored.state.lock().await;
            let records = &state.journal.records;
            let init = records
                .get("init")
                .ok_or_else(|| Error::new("session-not-found", 404))?;
            let config = binding_config(
                init,
                records,
                records
                    .get("session-binding")
                    .and_then(|binding| binding["bindingId"].as_str()),
            )?;
            let declaration = &config["configuration"];
            let options = configuration_options(declaration);
            let values = records
                .get("session-configuration")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let branch = records
                .get("timeline-current")
                .and_then(|b| b["branchId"].as_str())
                .map(str::to_owned);
            (init.clone(), options, values, state.journal.seq, branch)
        };
        self.authorize_read(self.basic_read_access(&init)?).await?;
        let mut result = json!({"sessionId":init["sessionId"],"commitSeq":seq,"options":options,"values":values});
        if let Some(branch) = branch {
            result["branchId"] = json!(branch);
        }
        Ok(result)
    }

    /// Derive current activity from the committed journal snapshot.
    pub async fn activity(&self, conversation_id: Option<&str>) -> Result<Value> {
        let (records, seq, ready, partials) = {
            let state = self.stored.state.lock().await;
            (
                state.journal.records.clone(),
                state.journal.seq,
                state.ready,
                runtime_partials(&state, conversation_id),
            )
        };
        self.stored.require(&self.principal, "read", None).await?;
        let active_requests = self.stored.active_requests.lock().unwrap().clone();
        let mut value =
            activity_projection(&records, seq, ready, conversation_id, &active_requests)?;
        if !partials.is_empty() {
            value["partials"] = json!(partials);
        }
        self.stored.require(&self.principal, "read", None).await?;
        Ok(value)
    }

    pub async fn find_input(&self, id: &str) -> Result<Option<Value>> {
        identifier(id, true)?;
        let (item, view) = {
            let state = self.stored.state.lock().await;
            let item = state.journal.records.get(&format!("input:{id}")).cloned();
            let view = item.as_ref().map(|i| project_input(&state, i));
            (item, view)
        };
        self.stored
            .require(&self.principal, "read", item.as_ref())
            .await?;
        Ok(view)
    }

    pub async fn list_inputs(&self, limit: usize, cursor: Option<&str>) -> Result<Value> {
        page_limit(limit)?;
        let (captured, is_loop) = {
            let state = self.stored.state.lock().await;
            let inputs = inputs_from(&state.journal.records);
            let start = after(&inputs, cursor, "requestId")?;
            (
                inputs
                    .into_iter()
                    .skip(start)
                    .map(|item| {
                        let view = project_input(&state, &item);
                        (item, view)
                    })
                    .collect::<Vec<_>>(),
                state.journal.records["init"]["kind"] == "loop",
            )
        };
        self.stored.require(&self.principal, "read", None).await?;
        let mut visible = vec![];
        for (item, view) in captured {
            match self
                .stored
                .require(&self.principal, "read", Some(&item))
                .await
            {
                Ok(()) => visible.push(view),
                Err(e) if is_loop && e.code == "forbidden" => {}
                Err(e) => return Err(e),
            }
            if visible.len() > limit {
                break;
            }
        }
        Ok(page(visible, limit, "requestId"))
    }

    pub async fn messages(&self, options: HistoryOptions) -> Result<Value> {
        let limit = options.limit;
        page_limit(limit)?;
        let (records, seq) = {
            let state = self.stored.state.lock().await;
            (state.journal.records.clone(), state.journal.seq)
        };
        if records["init"]["kind"] != "interactive" {
            return Err(err("unsupported-capability"));
        }
        let (branch, until, start) = read_boundary(
            &records,
            seq,
            &self.session_id(),
            options.branch_id.as_deref(),
            options.head.as_deref(),
            options.until_commit,
            options.cursor.as_deref(),
            "messages",
        )?;
        let saved = node(&records, text(&branch["head"]))?;
        let c = &saved["conversation"];
        let sequence = records
            .history(text(&c["id"]))
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        let count = number(&c["messageCount"]) as usize;
        if start > count {
            return Err(err("invalid-cursor"));
        }
        let entries = sequence.query(start, count, 2, limit + 1);
        let historical_inputs = sequence
            .range(0, count, false)
            .into_iter()
            .filter_map(|(_, entry)| {
                entry.value["turnId"]
                    .as_str()
                    .and_then(|turn| records.input_by_turn(turn))
                    .cloned()
            })
            .collect::<Vec<_>>();
        let public = entries
            .iter()
            .filter(|(_, e)| !e.value["position"].is_null())
            .take(limit + 1)
            .collect::<Vec<_>>();
        let items = public
            .iter()
            .take(limit)
            .map(|(_, e)| public_message(&e.value))
            .collect::<Vec<_>>();
        let mut result = json!({"items":items,"branchId":branch["branchId"],"head":branch["head"],"untilCommit":until});
        if public.len() > limit {
            let after = public[limit - 1].0 + 1;
            result["cursor"] = json!(boundary_cursor(
                &self.session_id(),
                &records,
                &branch,
                until,
                after,
                "messages"
            ));
        }
        self.stored
            .require(
                &self.principal,
                "read",
                Some(&json!({"branchId":branch["branchId"],"historyHead":branch["head"]})),
            )
            .await?;
        for input in historical_inputs {
            self.stored
                .require(&self.principal, "read", Some(&input))
                .await?;
        }
        Ok(result)
    }

    pub async fn safe_points(&self, options: SafePointsOptions) -> Result<Value> {
        let limit = options.limit;
        page_limit(limit)?;
        let (records, seq) = {
            let state = self.stored.state.lock().await;
            (state.journal.records.clone(), state.journal.seq)
        };
        if !branched(&records) {
            return Err(err("unsupported-capability"));
        }
        let (branch, until, start) = read_boundary(
            &records,
            seq,
            &self.session_id(),
            options.branch_id.as_deref(),
            None,
            None,
            options.cursor.as_deref(),
            "safe-points",
        )?;
        let path = records
            .path(text(&branch["head"]))
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        if start > path.len() {
            return Err(err("invalid-cursor"));
        }
        let points = path.query(start, path.len(), 1, limit + 1);
        let items=points.iter().take(limit).map(|(_,e)|{let p=&records[&format!("safe-point:{}",text(&e.value["pointId"]))];let mut item=json!({"pointId":p["pointId"],"branchId":p["branchId"],"commitSeq":p["commitSeq"],"kind":p["kind"]});if !p["requestId"].is_null(){item["requestId"]=p["requestId"].clone();}item}).collect::<Vec<_>>();
        let mut result = json!({"items":items,"branch":branch,"untilCommit":until});
        if points.len() > limit {
            result["cursor"] = json!(boundary_cursor(
                &self.session_id(),
                &records,
                &branch,
                until,
                points[limit - 1].0 + 1,
                "safe-points"
            ));
        }
        self.stored
            .require(
                &self.principal,
                "read",
                Some(&json!({"branchId":branch["branchId"],"historyHead":branch["head"]})),
            )
            .await?;
        Ok(result)
    }
}

impl Session {
    async fn interactive_conversation(
        &self,
        conversation_id: &str,
        request_id: &str,
    ) -> Result<(Records, Value, Value, u64)> {
        let (records, seq) = {
            let state = self.stored.state.lock().await;
            (state.journal.records.clone(), state.journal.seq)
        };
        let input = records
            .get(&format!("input:{request_id}"))
            .cloned()
            .ok_or_else(|| Error::new("conversation-forbidden", 403))?;
        let c = records
            .iter()
            .find(|(key, c)| key.starts_with("conversation:") && c["id"] == conversation_id)
            .map(|(_, c)| c.clone())
            .ok_or_else(|| Error::new("conversation-forbidden", 403))?;
        if records["init"]["kind"] != "interactive"
            || input["turnId"].is_null()
            || !c["id"].is_string()
            || text(&c["key"]) != "main" && c["ownerSubmissionId"] != input["submissionId"]
        {
            return Err(Error::new("conversation-forbidden", 403));
        }
        self.stored
            .require(&self.principal, "read", Some(&input))
            .await?;
        Ok((records, c, input, seq))
    }

    async fn investigation(
        &self,
        reference: &str,
        request_id: &str,
    ) -> Result<(Records, Value, u64)> {
        let (records, seq) = {
            let state = self.stored.state.lock().await;
            (state.journal.records.clone(), state.journal.seq)
        };
        let input = records
            .get(&format!("input:{request_id}"))
            .ok_or_else(|| Error::new("investigation-forbidden", 403))?;
        let c = records
            .get(reference)
            .filter(|c| {
                reference.starts_with("conversation:")
                    && (c["ownerSubmissionId"] == input["submissionId"]
                        || input["seedHead"].as_str().is_some_and(|head| {
                            c["turn"]["terminal"]["status"] == "completed"
                                && records
                                    .get(&format!(
                                        "call:{}",
                                        text(&c["turn"]["terminal"]["callRef"])
                                    ))
                                    .is_some_and(|call| {
                                        reachable(
                                            &records,
                                            head,
                                            number(&call["terminalCommitSeq"]),
                                        )
                                    })
                        }))
                    && records["init"]["kind"] != "interactive"
            })
            .ok_or_else(|| Error::new("investigation-forbidden", 403))?;
        self.authorize_investigation().await?;
        Ok((records.clone(), c.clone(), seq))
    }

    async fn authorize_investigation(&self) -> Result<()> {
        let init = self.stored.init().await.unwrap();
        if !owned(&self.principal, &init["owner"]) {
            return Err(Error::new("forbidden", 403));
        }
        let access = json!({"principal":self.principal,"owner":init["owner"],"action":"read","channel":init["channel"],"sources":array(&init["config"]["knowledge"]).iter().map(|k|k["source"].clone()).collect::<Vec<_>>()});
        self.authorize_read(access).await
    }

    pub(crate) async fn authorize_read(&self, access: Value) -> Result<()> {
        let server = self.stored.server()?;
        if server.closed() {
            return Err(Error::new("server-closed", 503));
        }
        match server.allowed(access).await {
            Authorization::Allowed => {}
            Authorization::Denied => return Err(Error::new("forbidden", 403)),
            Authorization::Unknown => return Err(Error::new("authorization-unavailable", 503)),
        }
        let state = self.stored.state.lock().await;
        if server.closed() || state.blocked == "session-closed" {
            return Err(Error::new("session-closed", 503));
        }
        if state.journal.faulted {
            return Err(Error::new("storage-failed", 503));
        }
        Ok(())
    }

    async fn authorize_fact(&self, call: &Value, input: &Value) -> Result<()> {
        let init = self.stored.init().await.unwrap();
        let records = self.stored.records().await;
        let config = input_binding_config(&init, &records, input)?;
        let mut sources = array(&config["knowledge"])
            .iter()
            .map(|k| k["source"].clone())
            .collect::<Vec<_>>();
        if let Some(spec) = array(&config["registeredTools"])
            .iter()
            .find(|t| t["name"] == call["name"])
        {
            for source in array(&spec["sources"]) {
                if !sources.contains(&source) {
                    sources.push(source);
                }
            }
        }
        let mut access = json!({"principal":self.principal,"owner":init["owner"],"action":"read","channel":init["channel"],"sources":sources,"tool":{"name":call["name"]}});
        if !call["prepared"].is_null() {
            access["tool"]["arguments"] = call["prepared"].clone();
        }
        self.authorize_read(access).await
    }

    pub async fn tool_facts(
        &self,
        investigation_ref: &str,
        options: ToolFactsOptions,
    ) -> Result<Value> {
        if options.limit == 0
            || options.limit > 100
            || options.max_bytes < 256
            || options.max_bytes > 65536
        {
            return Err(err("invalid-fact-range"));
        }
        if options.conversation_id.is_some() && !investigation_ref.is_empty() {
            return Err(err("invalid-fact-scope"));
        }
        let (records, c, input, seq, interactive) =
            if let Some(conversation_id) = options.conversation_id.as_deref() {
                let (records, c, input, seq) = self
                    .interactive_conversation(conversation_id, &options.request_id)
                    .await?;
                (records, c, input, seq, true)
            } else {
                let (records, c, seq) = self
                    .investigation(investigation_ref, &options.request_id)
                    .await?;
                let input = records[&format!("input:{}", options.request_id)].clone();
                (records, c, input, seq, false)
            };
        let mut until = options.until_commit.unwrap_or(seq);
        let mut after = String::new();
        if let Some(cursor) = options.cursor {
            let cursor: Value = serde_json::from_str(&cursor).map_err(|_| err("invalid-cursor"))?;
            if cursor["session"] != records["init"]["sessionId"]
                || if interactive {
                    cursor["conversationId"].as_str() != options.conversation_id.as_deref()
                } else {
                    cursor["investigationRef"] != investigation_ref
                }
                || cursor["requestId"] != options.request_id
                || options
                    .until_commit
                    .is_some_and(|n| cursor["untilCommit"] != n)
                || !cursor["after"].is_string()
            {
                return Err(err("invalid-cursor"));
            }
            until = number(&cursor["untilCommit"]);
            after = text(&cursor["after"]).into();
        }
        if until == 0 || until > seq {
            return Err(err("invalid-commit"));
        }
        let input = &input;
        let mut calls = records
            .iter()
            .filter(|(key, call)| {
                key.starts_with("call:")
                    && call["conversationKey"] == c["key"]
                    && if interactive {
                        if text(&c["key"]) == "main" {
                            call["turnId"] == input["turnId"]
                        } else {
                            call["submissionId"] == input["submissionId"]
                        }
                    } else {
                        call["submissionId"] == c["ownerSubmissionId"]
                    }
                    && !call["outcome"].is_null()
                    && number(&call["terminalCommitSeq"]) <= until
            })
            .map(|(_, call)| call)
            .collect::<Vec<_>>();
        calls.sort_by_key(|call| (number(&call["terminalCommitSeq"]), text(&call["callRef"])));
        if !after.is_empty() && !calls.iter().any(|call| call["callRef"] == after) {
            return Err(err("invalid-cursor"));
        }
        let inline =
            number(&records["init"]["config"]["limits"]["maxModelOutputBytes"]).min(8192) as usize;
        let mut items = vec![];
        let mut last = after.clone();
        let mut more = false;
        let start = if after.is_empty() {
            0
        } else {
            calls
                .iter()
                .position(|call| call["callRef"] == after)
                .unwrap()
                + 1
        };
        let remaining = calls.len().saturating_sub(start);
        for (index, call) in calls.into_iter().skip(start).enumerate() {
            self.authorize_fact(call, input).await?;
            let outcome = if call["evidence"]["isError"] == true {
                json!("failed")
            } else if call["executionState"] == "success" {
                json!("succeeded")
            } else {
                call["executionState"].clone()
            };
            let mut item = json!({"submissionId":call["submissionId"],"callRef":call["callRef"],"name":call["name"],"outcome":outcome,"commitSeq":call["terminalCommitSeq"]});
            item["conversationId"] = c["id"].clone();
            if !interactive {
                item["investigationRef"] = json!(investigation_ref);
            }
            if !call["prepared"].is_null() {
                item["arguments"] = public_tool_value(call, "arguments", inline);
            }
            if !call["reason"].is_null() {
                item["code"] = call["reason"].clone();
            }
            if !call["details"].is_null() {
                item["details"] = call["details"].clone();
            }
            if !call["evidence"].is_null() {
                item["evidence"] = public_tool_value(call, "evidence", inline);
                item["isError"] = call["evidence"]["isError"].clone();
            }
            let mut cursor_value = json!({"session":records["init"]["sessionId"],"requestId":options.request_id,"untilCommit":until,"after":call["callRef"]});
            cursor_value["conversationId"] = c["id"].clone();
            if !interactive {
                cursor_value["investigationRef"] = json!(investigation_ref);
            }
            let cursor = cursor_value.to_string();
            let fits = |item: &Value| {
                let mut candidate = items.clone();
                candidate.push(item.clone());
                let mut page = json!({"items":candidate,"untilCommit":until});
                if index + 1 < remaining {
                    page["cursor"] = json!(cursor);
                }
                page.to_string().len() <= options.max_bytes
            };
            if !fits(&item) {
                if item.get("arguments").is_some() {
                    item["arguments"] = public_tool_value(call, "arguments", 0);
                }
                if item.get("evidence").is_some() {
                    item["evidence"] = public_tool_value(call, "evidence", 0);
                }
            }
            if items.len() >= options.limit || !fits(&item) {
                more = true;
                break;
            }
            last = text(&call["callRef"]).into();
            items.push(item);
        }
        if more && items.is_empty() {
            return Err(err("fact-page-too-small"));
        }
        let mut result = json!({"items":items,"untilCommit":until});
        if more {
            let mut cursor_value = json!({"session":records["init"]["sessionId"],"requestId":options.request_id,"untilCommit":until,"after":last});
            cursor_value["conversationId"] = c["id"].clone();
            if !interactive {
                cursor_value["investigationRef"] = json!(investigation_ref);
            }
            result["cursor"] = json!(cursor_value.to_string());
        }
        for item in result["items"].as_array().unwrap() {
            self.authorize_fact(&records[&format!("call:{}", text(&item["callRef"]))], input)
                .await?;
        }
        if interactive {
            self.stored
                .require(&self.principal, "read", Some(input))
                .await?;
        } else {
            self.authorize_investigation().await?;
        }
        Ok(result)
    }

    pub async fn read_tool_value(
        &self,
        investigation_ref: &str,
        request_id: &str,
        call_ref: &str,
        field: ToolValueField,
        offset: usize,
        max_bytes: usize,
        until_commit: Option<u64>,
    ) -> Result<Value> {
        self.read_tool_value_scope(
            investigation_ref,
            None,
            request_id,
            call_ref,
            field,
            offset,
            max_bytes,
            until_commit,
        )
        .await
    }

    pub async fn read_conversation_tool_value(
        &self,
        conversation_id: &str,
        request_id: &str,
        call_ref: &str,
        field: ToolValueField,
        offset: usize,
        max_bytes: usize,
        until_commit: Option<u64>,
    ) -> Result<Value> {
        self.read_tool_value_scope(
            "",
            Some(conversation_id),
            request_id,
            call_ref,
            field,
            offset,
            max_bytes,
            until_commit,
        )
        .await
    }

    async fn read_tool_value_scope(
        &self,
        investigation_ref: &str,
        conversation_id: Option<&str>,
        request_id: &str,
        call_ref: &str,
        field: ToolValueField,
        offset: usize,
        max_bytes: usize,
        until_commit: Option<u64>,
    ) -> Result<Value> {
        use sha2::{Digest, Sha256};
        if max_bytes == 0 || max_bytes > 65536 {
            return Err(err("invalid-fact-range"));
        }
        let (records, c, input, seq, interactive) = if let Some(conversation_id) = conversation_id {
            if !investigation_ref.is_empty() {
                return Err(err("invalid-fact-scope"));
            }
            let (records, c, input, seq) = self
                .interactive_conversation(conversation_id, request_id)
                .await?;
            (records, c, input, seq, true)
        } else {
            let (records, c, seq) = self.investigation(investigation_ref, request_id).await?;
            let input = records[&format!("input:{request_id}")].clone();
            (records, c, input, seq, false)
        };
        let until = until_commit.unwrap_or(seq);
        if until == 0 || until > seq {
            return Err(err("invalid-commit"));
        }
        let call = records
            .get(&format!("call:{call_ref}"))
            .filter(|call| {
                call["conversationKey"] == c["key"]
                    && if interactive {
                        if text(&c["key"]) == "main" {
                            call["turnId"] == input["turnId"]
                        } else {
                            call["submissionId"] == input["submissionId"]
                        }
                    } else {
                        call["submissionId"] == c["ownerSubmissionId"]
                    }
                    && !call["outcome"].is_null()
                    && number(&call["terminalCommitSeq"]) <= until
            })
            .ok_or_else(|| Error::new("investigation-forbidden", 403))?;
        self.authorize_fact(call, &input).await?;
        let bytes = match field {
            ToolValueField::Arguments if !call["prepared"].is_null() => {
                if call["preparedArtifact"].is_null() {
                    serde_json::to_vec(&call["prepared"]).unwrap()
                } else {
                    self.stored.read_artifact(&call["preparedArtifact"]).await?
                }
            }
            ToolValueField::Evidence if !call["evidence"].is_null() => {
                if call["evidence"]["artifact"].is_null() {
                    serde_json::to_vec(&call["evidence"]["data"]).unwrap()
                } else {
                    self.stored
                        .read_artifact(&call["evidence"]["artifact"])
                        .await?
                }
            }
            _ => return Err(Error::new("investigation-forbidden", 403)),
        };
        let text = std::str::from_utf8(&bytes).map_err(|_| err("artifact-corrupt"))?;
        if offset > bytes.len() || !text.is_char_boundary(offset) {
            return Err(err("invalid-fact-range"));
        }
        let mut end = offset.saturating_add(max_bytes).min(bytes.len());
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        if end == offset && offset < bytes.len() {
            return Err(err("fact-page-too-small"));
        }
        let result = json!({"text":&text[offset..end],"nextOffset":end,"done":end==bytes.len(),"bytes":bytes.len(),"sha256":format!("{:x}",Sha256::digest(&bytes))});
        self.authorize_fact(call, &input).await?;
        if interactive {
            self.stored
                .require(&self.principal, "read", Some(&input))
                .await?;
        } else {
            self.authorize_investigation().await?;
        }
        Ok(result)
    }
}
