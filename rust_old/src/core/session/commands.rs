//! Input admission and session-mutating commands.

use crate::{
    Error, Result,
    core::{
        execution::{delegation::system_tools, remove},
        projection::inputs_from,
        records::{
            binding::{binding_config, config_for_input},
            timeline::{branched, current_branch, on_current},
        },
        server::Authorization,
    },
    definitions::{identifier, session_id},
    util::{array, err, now, number, set, text, uid},
};
use serde_json::{Value, json};

use super::{
    CONVERSATION_SCOPE, CancelOptions, InputOptions, RebindOptions, RewindOptions, Session,
    Submission, commit_locked, conversation_changes,
};

fn configuration_options(declaration: &Value) -> Value {
    crate::core::records::options::options(declaration)
}

impl Session {
    pub async fn rebind(&self, options: RebindOptions) -> Result<Value> {
        self.stored
            .require(&self.principal, "configure", None)
            .await?;
        let init = self
            .stored
            .init()
            .await
            .ok_or_else(|| Error::new("session-not-found", 404))?;
        if init["kind"] != "interactive" {
            return Err(err("unsupported-capability"));
        }
        let server = self.stored.server()?;
        let channel = text(&init["channel"]);
        let available_hash = server
            .0
            .options
            .implementation_hashes
            .get(channel)
            .cloned()
            .ok_or_else(|| Error::new("implementation-unavailable", 503))?;
        if options.implementation_hash != available_hash {
            return Err(Error::new("implementation-conflict", 409));
        }
        let definition = server
            .0
            .channels
            .get(channel)
            .ok_or_else(|| Error::new("implementation-unavailable", 503))?;
        let config = server.channel_snapshot(definition, true)?;
        if !server.binding_compatible(channel, "interactive", &config, &available_hash) {
            return Err(Error::new("implementation-unavailable", 503));
        }
        let mut current_init = init.clone();
        current_init["config"] = config.clone();
        let tools = self
            .stored
            .effective_tools(&config["configurations"]["main"], Some(&current_init))
            .await?;
        let mut state = self.stored.state.lock().await;
        if state.journal.faulted || server.closed() || state.blocked == "session-closed" {
            return Err(Error::new("session-closed", 503));
        }
        if current_branch(&state.journal.records)
            != serde_json::to_value(&options.expected_head).map_err(|_| err("invalid-input"))?
        {
            return Err(Error::new("stale-branch", 409));
        }
        let records = &state.journal.records;
        let has_unfinished_input = records
            .iter()
            .any(|(key, input)| key.starts_with("input:") && input["terminal"].is_null());
        let has_active_child = records.iter().any(|(key, conversation)| {
            key.starts_with("conversation:")
                && conversation["key"] != "main"
                && conversation["parent"].is_object()
                && conversation["turn"]["terminal"].is_null()
        });
        if has_unfinished_input
            || has_active_child
            || state
                .worker
                .as_ref()
                .is_some_and(|worker| !worker.is_finished())
            || state
                .timer
                .as_ref()
                .is_some_and(|timer| !timer.is_finished())
            || CONVERSATION_SCOPE.try_with(|_| ()).is_ok()
        {
            return Err(Error::new("session-busy", 409));
        }
        if !state.ready
            && !["recovery-required", "implementation-unavailable"]
                .contains(&state.blocked.as_str())
        {
            return Err(Error::new("session-blocked", 503));
        }
        let epoch = state.epoch;
        state.blocking(|state| state.journal.repair_tail()).await?;
        if state.epoch != epoch || server.closed() || state.blocked == "session-closed" {
            return Err(Error::new("session-closed", 503));
        }
        let binding_id = uid();
        let seq = state.journal.seq + 1;
        let mut conversation = state.journal.records["conversation:main"].clone();
        conversation["birthTools"] = json!(tools);
        let changes = vec![
            (
                format!("binding:{binding_id}"),
                json!({"bindingId":binding_id,"implementationHash":available_hash,"config":config,"createdSeq":seq}),
            ),
            ("session-binding".into(), json!({"bindingId":binding_id})),
            ("session-configuration".into(), json!({})),
            ("conversation:main".into(), conversation),
        ];
        commit_locked(&mut state, changes, &self.stored.notices).await?;
        if ["recovery-required", "implementation-unavailable"].contains(&state.blocked.as_str()) {
            state.ready = true;
            state.blocked.clear();
            let _ = self.stored.signal.send_replace(false);
        }
        drop(state);
        self.view().await
    }

    async fn authorize_admission_configuration(
        &self,
        init: &Value,
        config: &Value,
        values: &Value,
    ) -> Result<()> {
        if !config["configuration"].is_object() {
            return Ok(());
        }
        self.stored
            .authorize_configuration(&self.principal, init, &config, values)
            .await
    }

    /// Atomically replace session-default selections. They apply only to future input admissions.
    pub async fn configure(&self, values: Value, branch_id: Option<String>) -> Result<Value> {
        let (init, base_config, binding_id, declaration, expected_branch, epoch) = {
            let state = self.stored.state.lock().await;
            let records = &state.journal.records;
            let init = records
                .get("init")
                .cloned()
                .ok_or_else(|| Error::new("session-not-found", 404))?;
            let binding_id = records
                .get("session-binding")
                .and_then(|binding| binding["bindingId"].as_str())
                .unwrap_or("initial")
                .to_owned();
            let base_config = binding_config(&init, records, Some(&binding_id))?;
            (
                init.clone(),
                base_config.clone(),
                binding_id,
                base_config["configuration"].clone(),
                records
                    .get("timeline-current")
                    .and_then(|b| b["branchId"].as_str())
                    .map(str::to_owned),
                state.epoch,
            )
        };
        if expected_branch.is_some() && branch_id.is_none() {
            return Err(Error::new("invalid-branch-id", 400));
        }
        self.stored
            .require(&self.principal, "configure", None)
            .await?;
        let validate_configuration_values = crate::core::records::options::validate_values;
        validate_configuration_values(&declaration, &values, &base_config)?;
        let server = self.stored.server()?;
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
        let models = values["conversations"]
            .as_object()
            .into_iter()
            .flatten()
            .filter_map(|(_, selection)| selection.get("model"))
            .cloned()
            .collect::<Vec<_>>();
        let mut models = models;
        models.sort_by_key(|model| model.to_string());
        models.dedup();
        let models = if models.is_empty() {
            vec![Value::Null]
        } else {
            models
        };
        for model in models {
            let mut access = json!({"principal":self.principal,"owner":init["owner"],"channel":init["channel"],"action":"configure","sources":sources});
            if !model.is_null() {
                access["model"] = model;
            }
            match server.allowed(access).await {
                Authorization::Allowed => (),
                Authorization::Denied => return Err(Error::new("forbidden", 403)),
                Authorization::Unknown => return Err(Error::new("authorization-unavailable", 503)),
            }
        }
        if let Some(current) = expected_branch.as_deref() {
            if branch_id.as_deref() != Some(current) {
                return Err(Error::new("stale-branch", 409));
            }
        }
        let mut state = self.stored.state.lock().await;
        if let Some(current) = state
            .journal
            .records
            .get("timeline-current")
            .and_then(|b| b["branchId"].as_str())
        {
            if branch_id.is_none() {
                return Err(Error::new("invalid-branch-id", 400));
            }
            if branch_id.as_deref() != Some(current) {
                return Err(Error::new("stale-branch", 409));
            }
        }
        let current_binding_id = state
            .journal
            .records
            .get("session-binding")
            .and_then(|binding| binding["bindingId"].as_str())
            .unwrap_or("initial");
        if current_binding_id != binding_id {
            return Err(Error::new("stale-branch", 409));
        }
        if state.epoch != epoch || state.journal.faulted || self.stored.server()?.closed() {
            return Err(Error::new("session-blocked", 503));
        }
        let current = state
            .journal
            .records
            .get("session-configuration")
            .cloned()
            .unwrap_or_else(|| json!({}));
        if current != values {
            state.blocking(|state| state.journal.repair_tail()).await?;
            commit_locked(
                &mut state,
                vec![("session-configuration".into(), values.clone())],
                &self.stored.notices,
            )
            .await?;
        }
        let commit_seq = state.journal.seq;
        let branch = state
            .journal
            .records
            .get("timeline-current")
            .and_then(|value| value["branchId"].as_str())
            .map(str::to_owned);
        drop(state);
        let mut result = json!({"sessionId":init["sessionId"],"commitSeq":commit_seq,"options":configuration_options(&declaration),"values":values});
        if let Some(branch) = branch {
            result["branchId"] = json!(branch);
        }
        Ok(result)
    }

    async fn existing_submission_or(&self, id: &str, error: Error) -> Result<Submission> {
        if let Some(input) = self.find_input(id).await? {
            Ok(Submission {
                session: self.clone(),
                request_id: id.into(),
                input,
                created: false,
            })
        } else {
            Err(error)
        }
    }

    pub async fn submit(
        &self,
        id: &str,
        content: Value,
        options: InputOptions,
    ) -> Result<Submission> {
        let mode = options.mode.as_deref();
        identifier(id, true)?;
        let stored = &self.stored;
        let init = stored.init().await.unwrap();
        let epoch = stored.epoch().await;
        if mode.is_some_and(|m| m != "followUp" || init["kind"] != "interactive") {
            return Err(err("unsupported-input-mode"));
        }
        if let Some(input) = self.find_input(id).await? {
            return Ok(Submission {
                session: self.clone(),
                request_id: id.into(),
                input,
                created: false,
            });
        }
        if let Err(error) = stored.require(&self.principal, "execute", None).await {
            return self.existing_submission_or(id, error).await;
        }
        if stored
            .records()
            .await
            .get("loop")
            .is_some_and(|l| !l["stoppedAt"].is_null())
        {
            return Err(Error::new("loop-stopped", 409));
        }
        if !stored.state.lock().await.ready || epoch != stored.epoch().await {
            return Err(Error::new("session-blocked", 503));
        }
        if init["kind"] == "loop" && id.starts_with("loop-") {
            return Err(err("reserved-request-id"));
        }
        let captured = stored.records().await;
        if branched(&captured) && options.branch_id.is_none() {
            return Err(err("invalid-branch"));
        }
        if branched(&captured)
            && options.branch_id.as_deref() != captured["timeline-current"]["branchId"].as_str()
        {
            return Err(Error::new("stale-branch", 409));
        }
        let seed = if branched(&captured) {
            captured
                .get(&format!(
                    "timeline-branch:{}",
                    text(&captured["timeline-current"]["branchId"])
                ))
                .and_then(|b| b["seed"].as_str())
                .and_then(|id| captured.get(&format!("safe-point:{id}")))
                .cloned()
        } else {
            None
        };
        if options.continuation {
            if init["kind"] != "workflow" || seed.is_none() || !content.is_null() || mode.is_some()
            {
                return Err(err("invalid-input"));
            }
        } else if init["kind"] == "workflow" && seed.is_some() {
            return Err(err("invalid-input"));
        }
        if init["kind"] != "interactive"
            && stored
                .inputs()
                .await
                .iter()
                .any(|i| on_current(&captured, i))
        {
            return Err(Error::new("input-limit", 409));
        }
        if serde_json::to_vec(&content)
            .map_err(|_| err("invalid-json"))?
            .len()
            > 64 * 1024
        {
            return Err(Error::new("input-too-large", 413));
        }
        let server = stored.server()?;
        let handler = &server.0.channels[text(&init["channel"])].handler;
        let parsed = if options.continuation {
            seed.as_ref().unwrap()["input"]["parsed"].clone()
        } else if init["kind"] == "interactive" {
            if content.as_str().is_none_or(|text| text.trim().is_empty()) {
                return Err(err("invalid-input"));
            }
            content.clone()
        } else {
            handler
                .parse_input(content.clone())
                .map_err(|_| err("invalid-input"))?
        };
        let rendered = if init["kind"] == "generation" {
            Some(
                handler
                    .render_input(parsed.clone())
                    .map_err(|_| err("invalid-input"))?,
            )
        } else {
            None
        };
        let workflow = if options.continuation {
            let seed = seed.as_ref().unwrap();
            Some(
                json!({"checkpoint":seed["workflow"]["checkpoint"],"progress":seed["workflow"]["progress"],"revision":0,"seedHead":seed["head"]}),
            )
        } else if ["workflow", "loop"].contains(&text(&init["kind"])) {
            let checkpoint = handler
                .initial(parsed.clone())
                .map_err(|_| err("invalid-input"))?;
            Some(
                json!({"checkpoint":checkpoint,"progress":handler.progress(checkpoint.clone())?,"revision":0}),
            )
        } else {
            None
        };
        if let Err(error) = stored.require(&self.principal, "execute", None).await {
            return self.existing_submission_or(id, error).await;
        }
        loop {
            let (selected_configuration, binding_id, binding_config) = {
                let state = stored.state.lock().await;
                let records = &state.journal.records;
                let binding_id = records
                    .get("session-binding")
                    .and_then(|binding| binding["bindingId"].as_str())
                    .unwrap_or("initial")
                    .to_owned();
                let binding_config = binding_config(&init, records, Some(&binding_id))?;
                let selected_configuration = records
                    .get("session-configuration")
                    .cloned()
                    .unwrap_or_else(|| json!({}));
                (selected_configuration, binding_id, binding_config)
            };
            if let Err(error) = stored.require(&self.principal, "execute", None).await {
                return self.existing_submission_or(id, error).await;
            }
            if let Err(error) = self
                .authorize_admission_configuration(&init, &binding_config, &selected_configuration)
                .await
            {
                return self.existing_submission_or(id, error).await;
            }
            // Admission and a competing stop/close share the same state lock.
            let mut state = stored.state.lock().await;
            if let Some(item) = state.journal.records.get(&format!("input:{id}")).cloned() {
                drop(state);
                stored.require(&self.principal, "read", Some(&item)).await?;
                return Ok(Submission {
                    session: self.clone(),
                    request_id: id.into(),
                    input: stored.input_view(&item).await,
                    created: false,
                });
            }
            if branched(&state.journal.records)
                && options.branch_id.as_deref()
                    != state.journal.records["timeline-current"]["branchId"].as_str()
            {
                return Err(Error::new("stale-branch", 409));
            }
            let current_binding_id = state
                .journal
                .records
                .get("session-binding")
                .and_then(|binding| binding["bindingId"].as_str())
                .unwrap_or("initial");
            if current_binding_id != binding_id {
                drop(state);
                continue;
            }
            if !state.ready || epoch != state.epoch || server.closed() {
                return Err(Error::new("session-blocked", 503));
            }
            if init["kind"] != "interactive"
                && inputs_from(&state.journal.records)
                    .iter()
                    .any(|i| on_current(&state.journal.records, i))
            {
                return Err(Error::new("input-limit", 409));
            }
            let current_configuration = state
                .journal
                .records
                .get("session-configuration")
                .cloned()
                .unwrap_or_else(|| json!({}));
            if current_configuration != selected_configuration {
                drop(state);
                continue;
            }
            let effective_config = config_for_input(
                &binding_config,
                &json!({"configuration":selected_configuration}),
            );
            let item = json!({"submissionId":uid(),"requestId":id,"content":content,"parsed":parsed,"acceptedAt":now(),"acceptedSeq":state.journal.seq+1,"deadlineAt":now()+number(&effective_config["limits"]["timeoutMs"]),"configuration":selected_configuration,"bindingId":binding_id});
            let mut item = item;
            if branched(&state.journal.records) {
                item["branchId"] = state.journal.records["timeline-current"]["branchId"].clone();
            }
            if options.continuation {
                let seed = seed.as_ref().unwrap();
                item["seedHead"] = seed["head"].clone();
                item["content"] = seed["input"]["content"].clone();
                item["inheritedSources"] = seed["input"]["configuration"]["knowledge"].clone();
            }
            let mut changes = vec![];
            if let Some(rendered) = rendered.clone() {
                if rendered.trim().is_empty() {
                    return Err(err("invalid-input"));
                }
                item["rendered"] = json!(rendered);
            }
            if init["kind"] == "interactive" {
                let current = state
                    .journal
                    .records
                    .iter()
                    .find(|(k, i)| {
                        k.starts_with("input:")
                            && i["terminal"].is_null()
                            && i["delivery"] != "queued"
                    })
                    .map(|(_, v)| v.clone());
                if current.as_ref().is_some_and(|i| !i["stop"].is_null()) {
                    return Err(Error::new("session-stopping", 409));
                }
                let queued = state
                    .journal
                    .records
                    .iter()
                    .filter(|(k, i)| k.starts_with("input:") && i["delivery"] == "queued")
                    .count();
                let busy = current.is_some() || queued > 0;
                if busy && queued >= number(&effective_config["limits"]["maxQueuedInputs"]) as usize
                {
                    return Err(Error::new("queue-full", 429));
                }
                item["delivery"] = json!("queued");
                if !busy {
                    let mut c = state.journal.records["conversation:main"].clone();
                    let turn = uid();
                    item["delivery"] = json!("included");
                    item["turnId"] = json!(turn);
                    c["ownerSubmissionId"] = item["submissionId"].clone();
                    c["material"] = item["content"].clone();
                    c["turn"] = json!({"id":turn,"requestId":id,"deadlineAt":item["deadlineAt"],"modelCalls":0,"toolCalls":0});
                    let turn_config = config_for_input(&binding_config, &item);
                    let role = &turn_config["configurations"]["main"];
                    let intrinsic = system_tools(&turn_config, 0);
                    let configured = role
                        .get("tools")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_else(|| array(&binding_config["tools"]));
                    let mut tools = array(&c["birthTools"])
                        .into_iter()
                        .filter(|tool| configured.contains(tool))
                        .collect::<Vec<_>>();
                    tools.extend(intrinsic);
                    c["tools"] = json!(tools);
                    c["turn"]["tools"] = c["tools"].clone();
                    changes.extend(conversation_changes(
                        &c,
                        vec![json!({"role":"user","content":item["content"]})],
                    )?);
                }
            }
            if init["kind"] == "loop" {
                let at = now();
                if at
                    .checked_add(number(&init["config"]["intervalMs"]))
                    .is_none_or(|next| next > 9_007_199_254_740_991)
                {
                    return Err(err("loop-time-overflow"));
                }
                item["source"] = json!("external");
                item["scheduledAt"] = json!(at);
                changes.push(("loop".into(),json!({"first":id,"anchorAt":at,"nextAt":at+number(&init["config"]["intervalMs"]),"active":id})));
            }
            if let Some(workflow) = workflow.clone() {
                changes.push((
                    format!("workflow:{}", text(&item["submissionId"])),
                    workflow,
                ));
            }
            changes.push((format!("input:{id}"), item.clone()));
            let seq = commit_locked(&mut state, changes, &stored.notices).await?;
            drop(state);
            let mut receipt = stored.input_view(&item).await;
            receipt["status"] = json!("accepted");
            receipt["commitSeq"] = json!(seq);
            receipt["progress"]["phase"] = json!("accepted");
            stored.schedule().await;
            stored.arm_timer().await;
            return Ok(Submission {
                session: self.clone(),
                request_id: id.into(),
                input: receipt,
                created: true,
            });
        }
    }

    pub async fn rewind(&self, options: RewindOptions) -> Result<Value> {
        identifier(&options.operation_id, true)?;
        let records = self.stored.records().await;
        if !branched(&records) {
            return Err(err("unsupported-capability"));
        }
        let point = records
            .get(&format!("safe-point:{}", options.point_id))
            .cloned()
            .ok_or_else(|| Error::new("rewind-point-not-found", 404))?;
        self.stored
            .require(
                &self.principal,
                "rewind",
                Some(&json!({"branchId":point["branchId"],"historyHead":point["head"]})),
            )
            .await?;
        self.stored
            .require(
                &self.principal,
                "read",
                Some(&json!({"branchId":point["branchId"],"historyHead":point["head"]})),
            )
            .await?;
        let signature = serde_json::to_value(&options).map_err(|_| err("invalid-input"))?;
        let mut state = self.stored.state.lock().await;
        let key = format!("rewind:{}", options.operation_id);
        if let Some(old) = state.journal.records.get(&key) {
            if old["parameters"] != signature {
                return Err(Error::new("rewind-id-conflict", 409));
            }
            let mut receipt = old["receipt"].clone();
            receipt["created"] = json!(false);
            return Ok(receipt);
        }
        if current_branch(&state.journal.records)
            != serde_json::to_value(&options.expected_head).unwrap()
        {
            return Err(Error::new("stale-branch", 409));
        }
        if inputs_from(&state.journal.records)
            .iter()
            .any(|i| on_current(&state.journal.records, i) && i["terminal"].is_null())
            || state.worker.as_ref().is_some_and(|w| !w.is_finished())
        {
            return Err(Error::new("rewind-busy", 409));
        }
        if state.journal.faulted
            || self.stored.server()?.closed()
            || state.blocked == "session-closed"
        {
            return Err(Error::new("session-closed", 503));
        }
        state.blocking(|state| state.journal.repair_tail()).await?;
        let from = current_branch(&state.journal.records);
        let branch = json!({"branchId":uid(),"head":point["head"]});
        let seq = state.journal.seq + 1;
        let receipt = json!({"operationId":options.operation_id,"pointId":options.point_id,"from":from,"branch":branch,"commitSeq":seq});
        let old_key = format!("timeline-branch:{}", text(&from["branchId"]));
        let mut old = state.journal.records[&old_key].clone();
        old["frozen"] = json!(true);
        let mut changes = vec![
            (old_key, old),
            (
                format!("timeline-branch:{}", text(&branch["branchId"])),
                json!({"branchId":branch["branchId"],"head":branch["head"],"createdSeq":seq,"frozen":false,"seed":point["pointId"]}),
            ),
            ("timeline-current".into(), branch.clone()),
            (
                "session-configuration".into(),
                point["configuration"].clone(),
            ),
            (
                "session-binding".into(),
                json!({"bindingId":point["bindingId"]}),
            ),
            (key, json!({"parameters":signature,"receipt":receipt})),
        ];
        if state.journal.records["init"]["kind"] == "interactive" {
            let current = state.journal.records["conversation:main"].clone();
            let source = &point["conversation"];
            let mut conversation = source.clone();
            let id = uid();
            conversation["id"] = json!(id);
            remove(&mut conversation, "turn");
            remove(&mut conversation, "ownerSubmissionId");
            remove(&mut conversation, "material");
            changes.insert(0,(format!("history-base:{id}"),json!({"source":source["id"],"count":source["messageCount"],"pointId":point["pointId"]})));
            changes.push((
                format!("conversation:archived:{}", text(&current["id"])),
                current,
            ));
            changes.push(("conversation:main".into(), conversation));
        }
        commit_locked(&mut state, changes, &self.stored.notices).await?;
        let mut receipt = receipt;
        receipt["created"] = json!(true);
        Ok(receipt)
    }

    pub async fn cancel(&self, options: CancelOptions) -> Result<Value> {
        let turn_id = options.turn_id.as_deref();
        let stored = &self.stored;
        let generation = stored.state.lock().await.observer_generation;
        stored.require(&self.principal, "cancel", None).await?;
        if let Some(turn) = turn_id {
            session_id(turn)?;
        }
        let (init, target, worker, timer) = {
            let mut state = stored.state.lock().await;
            if state.blocked == "session-closed" || stored.server()?.closed() {
                return Err(Error::new("session-closed", 503));
            }
            state.blocking(|state| state.journal.repair_tail()).await?;
            let init = state.journal.records["init"].clone();
            let inputs = inputs_from(&state.journal.records);
            let active = inputs
                .iter()
                .find(|i| i["terminal"].is_null() && i["delivery"] != "queued");
            let target = if let Some(turn) = turn_id {
                if init["kind"] != "interactive" {
                    return Err(err("unsupported-capability"));
                }
                Some(
                    inputs
                        .iter()
                        .find(|i| i["turnId"] == turn)
                        .cloned()
                        .ok_or_else(|| Error::new("turn-not-found", 404))?,
                )
            } else if let Some(active) = active {
                Some(active.clone())
            } else if init["kind"] == "interactive" {
                state
                    .journal
                    .records
                    .get(&format!(
                        "input:{}",
                        text(&state.journal.records["conversation:main"]["turn"]["requestId"])
                    ))
                    .cloned()
            } else {
                inputs.last().cloned()
            };
            if branched(&state.journal.records) {
                if options.branch_id.is_none() {
                    return Err(err("invalid-branch"));
                }
                let exact_terminal = turn_id.is_some()
                    && target.as_ref().is_some_and(|i| {
                        !i["terminal"].is_null()
                            && i["branchId"].as_str() == options.branch_id.as_deref()
                    });
                if !exact_terminal
                    && options.branch_id.as_deref()
                        != state.journal.records["timeline-current"]["branchId"].as_str()
                {
                    return Err(Error::new("stale-branch", 409));
                }
                if turn_id.is_some()
                    && target
                        .as_ref()
                        .is_some_and(|i| i["branchId"].as_str() != options.branch_id.as_deref())
                {
                    return Err(Error::new("stale-branch", 409));
                }
            }
            if state.observer_generation != generation
                && (!branched(&state.journal.records)
                    || options.branch_id.as_deref()
                        == state.journal.records["timeline-current"]["branchId"].as_str())
            {
                return Err(Error::new("session-closed", 503));
            }
            let stopping = target.as_ref().is_some_and(|i| i["terminal"].is_null());
            let mut changes = vec![];
            if init["kind"] == "loop" {
                let loop_state = &state.journal.records["loop"];
                if loop_state["stoppedAt"].is_null() {
                    changes.push(("loop".into(), set(loop_state, "stoppedAt", json!(now()))));
                }
            }
            let stop=target.as_ref().map(|i|if i["stop"].is_null(){json!({"status":"cancelled","code":if now()>=number(&i["deadlineAt"]){"deadline"}else{"cancelled"}})}else{i["stop"].clone()});
            if stopping {
                let input = target.as_ref().unwrap();
                if input["stop"].is_null() {
                    changes.push((
                        format!("input:{}", text(&input["requestId"])),
                        set(input, "stop", stop.clone().unwrap()),
                    ));
                }
            }
            if init["kind"] == "interactive" && (turn_id.is_none() || stopping) {
                for queued in inputs.iter().filter(|i| i["delivery"] == "queued") {
                    let mut discarded = queued.clone();
                    discarded["delivery"] = json!("discarded");
                    discarded["terminal"] = json!({"status":"discarded","code":if stopping{text(&stop.as_ref().unwrap()["code"])}else{"cancelled"}});
                    discarded["terminalAt"] = json!(now());
                    changes.push((format!("input:{}", text(&queued["requestId"])), discarded));
                }
            }
            if stopping || init["kind"] == "loop" {
                state.partial = Value::Null;
                state.previews.clear();
            }
            if !changes.is_empty() {
                commit_locked(&mut state, changes, &stored.notices).await?;
            }
            let cancel_worker = stopping || init["kind"] == "loop";
            let (worker, timer) = if cancel_worker {
                state.epoch += 1;
                if init["kind"] == "loop" {
                    state.ready = false;
                }
                stored.signal.send_replace(true);
                (
                    state.worker.take(),
                    if init["kind"] == "loop" {
                        state.timer.take()
                    } else {
                        None
                    },
                )
            } else {
                (None, None)
            };
            (init, target, worker, timer)
        };
        for task in [worker, timer].into_iter().flatten() {
            task.abort();
            let _ = task.await;
        }
        stored.finish_stops(generation).await?;
        stored.arm_timer().await;
        if init["kind"] == "loop" {
            return Ok(
                json!({"sessionId":init["sessionId"],"status":"stopped","cancelRequested":true}),
            );
        }
        let current = if let Some(item) = &target {
            stored.input(text(&item["requestId"])).await
        } else {
            None
        };
        let status = current
            .as_ref()
            .and_then(|i| i["terminal"]["status"].as_str())
            .unwrap_or("idle");
        let mut result = json!({"sessionId":init["sessionId"],"status":status,"cancelRequested":status=="cancelled"});
        if let Some(turn) = turn_id {
            result["turnId"] = json!(turn);
        }
        Ok(result)
    }
}
