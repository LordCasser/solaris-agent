//! Stored-side session lifecycle: resume, close, stops and expiry.

use crate::{
    Error, Result,
    core::{
        context::history::Changes,
        execution::{delegation::pending, loop_time, remove},
        records::binding::{binding_config, input_binding_config},
        server::Authorization,
    },
    util::{now, number, set, text},
};
use serde_json::{Value, json};
use std::sync::Arc;

use super::{CONVERSATION_SCOPE, Stored, commit_locked, conversation_changes, state_notice};

impl Stored {
    pub(crate) async fn resume(self: &Arc<Self>) -> Result<()> {
        let _guard = self.resuming.lock().await;
        let server = self.server()?;
        if server.closed() {
            return Err(Error::new("server-closed", 503));
        }
        let generation = self.state.lock().await.observer_generation;
        {
            let mut state = self.state.lock().await;
            if state.observer_generation != generation || server.closed() {
                return Ok(());
            }
            if state.deleted {
                return Err(Error::new("session-closed", 503));
            }
            if !state.journal.records.contains_key("init") {
                return Ok(());
            }
            if state.ready
                && state.journal.records["init"]["kind"] == "loop"
                && state.journal.records["loop"]["blocked"].is_null()
            {
                return Ok(());
            }
            if state.ready && state.worker.as_ref().is_some_and(|w| !w.is_finished()) {
                return Ok(());
            }
            state.blocking(|state| state.journal.repair_tail()).await?;
        }
        self.expire(generation).await?;
        self.finish_stops(generation).await?;
        if self.state.lock().await.observer_generation != generation || server.closed() {
            return Ok(());
        }
        let epoch = self.epoch().await;
        if self
            .init()
            .await
            .is_some_and(|i| ["generation", "workflow"].contains(&text(&i["kind"])))
            && self
                .current()
                .await
                .is_some_and(|i| !i["terminal"].is_null())
        {
            return Ok(());
        }
        if self
            .records()
            .await
            .get("loop")
            .is_some_and(|l| !l["stoppedAt"].is_null())
        {
            return Ok(());
        }
        self.arm_timer().await;
        let init = self.init().await.unwrap();
        let records = self.records().await;
        let binding_id = records
            .get("session-binding")
            .and_then(|binding| binding["bindingId"].as_str());
        let config = binding_config(&init, &records, binding_id)?;
        let implementation_hash = binding_id
            .and_then(|id| records.get(&format!("binding:{id}")))
            .map_or_else(
                || text(&init["implementationHash"]),
                |binding| text(&binding["implementationHash"]),
            )
            .to_owned();
        let definition = server.0.channels.get(text(&init["channel"]));
        if let Some(input) = self.active().await {
            let input_config = input_binding_config(&init, &records, &input)?;
            let input_binding_id = input["bindingId"].as_str().unwrap_or("initial");
            let input_hash = records
                .get(&format!("binding:{input_binding_id}"))
                .map_or_else(
                    || text(&init["implementationHash"]),
                    |binding| text(&binding["implementationHash"]),
                );
            if !server.binding_compatible(
                text(&init["channel"]),
                text(&init["kind"]),
                &input_config,
                input_hash,
            ) {
                self.block("implementation-unavailable", epoch).await?;
                return Ok(());
            }
        }
        if definition.is_none()
            || !server.binding_compatible(
                text(&init["channel"]),
                text(&init["kind"]),
                &config,
                &implementation_hash,
            )
        {
            self.block("implementation-unavailable", epoch).await?;
            return Ok(());
        }
        let allowed = self
            .allowed(
                &init["owner"],
                "execute",
                self.active().await.as_ref(),
                None,
            )
            .await?;
        if epoch != self.epoch().await || server.closed() {
            return Ok(());
        }
        self.expire(generation).await?;
        self.finish_stops(generation).await?;
        if self.state.lock().await.observer_generation != generation || server.closed() {
            return Ok(());
        }
        let epoch = self.epoch().await;
        if allowed != Authorization::Allowed {
            self.block("authorization-unavailable", epoch).await?;
            return Ok(());
        }
        {
            let mut state = self.state.lock().await;
            if state.epoch != epoch || server.closed() {
                return Ok(());
            }
            if init["kind"] == "loop" {
                let mut loop_state = state.journal.records["loop"].clone();
                if !loop_state["stoppedAt"].is_null() {
                    return Ok(());
                }
                remove(&mut loop_state, "blocked");
                let active = state.journal.records.iter().any(|(k, i)| {
                    k.starts_with("input:") && i["terminal"].is_null() && i["delivery"] != "queued"
                });
                if !loop_state["first"].is_null() && !active {
                    loop_state["nextAt"] = json!(loop_time(&loop_state, &config, true)?);
                }
                commit_locked(&mut state, vec![("loop".into(), loop_state)], &self.notices).await?;
            }
            state.ready = true;
            state.blocked.clear();
        }
        let _ = self.signal.send_replace(false);
        let notice = state_notice(&*self.state.lock().await, &[], vec![]);
        let _ = self.notices.send(notice);
        self.schedule().await;
        self.arm_timer().await;
        Ok(())
    }

    pub(crate) async fn close(&self) {
        let (worker, timer) = {
            let mut state = self.state.lock().await;
            state.ready = false;
            state.blocked = "session-closed".into();
            state.epoch += 1;
            state.observer_generation += 1;
            state.partial = Value::Null;
            state.previews.clear();
            (state.worker.take(), state.timer.take())
        };
        let _ = self.signal.send_replace(true);
        let _ = self.notices.send(json!({"type":"closed"}));
        self.close_children().await;
        for task in [worker, timer].into_iter().flatten() {
            task.abort();
            let _ = task.await;
        }
    }

    pub(crate) async fn save_stop(
        &self,
        id: &str,
        status: &str,
        code: &str,
        epoch: u64,
    ) -> Result<()> {
        self.save_stop_details(id, status, code, None, epoch).await
    }

    pub(crate) async fn save_stop_error(
        &self,
        id: &str,
        status: &str,
        error: &Error,
        epoch: u64,
    ) -> Result<()> {
        self.save_stop_details(id, status, &error.code, error.details.clone(), epoch)
            .await
    }

    async fn save_stop_details(
        &self,
        id: &str,
        status: &str,
        code: &str,
        details: Option<Value>,
        epoch: u64,
    ) -> Result<()> {
        if let Ok(key) = CONVERSATION_SCOPE.try_with(Clone::clone) {
            let records = self.records().await;
            if records
                .get(&format!("conversation:{key}"))
                .is_some_and(|c| !c["parent"].is_null())
            {
                return self
                    .stop_child(&key, id, status, code, details, epoch)
                    .await;
            }
        }
        let mut state = self.state.lock().await;
        if state.epoch != epoch || self.server()?.closed() {
            return Ok(());
        }
        let records = state.journal.records.clone();
        let Some(item) = records.get(&format!("input:{id}")) else {
            return Ok(());
        };
        if !item["terminal"].is_null() || !item["stop"].is_null() {
            return Ok(());
        }
        let mut stop = if now() >= number(&item["deadlineAt"]) {
            json!({"status":"cancelled","code":"deadline"})
        } else {
            json!({"status":status,"code":code})
        };
        if stop["code"] == code {
            if let Some(details) = details {
                stop["details"] = details;
            }
        }
        let mut changes = vec![(format!("input:{id}"), set(item, "stop", stop.clone()))];
        if records["init"]["kind"] == "interactive" {
            for (key, queued) in records
                .iter()
                .filter(|(k, i)| k.starts_with("input:") && i["delivery"] == "queued")
            {
                let mut discarded = queued.clone();
                discarded["delivery"] = json!("discarded");
                discarded["terminal"] = json!({"status":"discarded","code":stop["code"]});
                discarded["terminalAt"] = json!(now());
                changes.push((key.clone(), discarded));
            }
        }
        if records["init"]["kind"] == "loop" && code == "authorization-revoked" {
            changes.push(("loop".into(), set(&records["loop"], "blocked", json!(code))));
        }
        state.partial = Value::Null;
        state.previews.clear();
        commit_locked(&mut state, changes, &self.notices).await?;
        state.epoch += 1;
        drop(state);
        let _ = self.signal.send_replace(true);
        Ok(())
    }

    pub(crate) async fn finish_stops(&self, generation: u64) -> Result<()> {
        let mut state = self.state.lock().await;
        if state.observer_generation != generation || self.server()?.closed() {
            return Ok(());
        }
        let ids = state
            .journal
            .records
            .iter()
            .filter(|(k, i)| {
                k.starts_with("input:") && !i["stop"].is_null() && i["terminal"].is_null()
            })
            .map(|(k, _)| k.clone())
            .collect::<Vec<_>>();
        for input_key in ids {
            let records = state.journal.records.clone();
            let input = &records[&input_key];
            let mut changes = vec![];
            for (_, c) in records.iter().filter(|(k, c)| {
                k.starts_with("conversation:")
                    && c["ownerSubmissionId"] == input["submissionId"]
                    && c["turn"]["terminal"].is_null()
            }) {
                let mut appended = vec![];
                for (call_key, call) in records.iter().filter(|(k, call)| {
                    k.starts_with("call:")
                        && call["turnId"] == c["turn"]["id"]
                        && call["outcome"].is_null()
                }) {
                    let message = format!(
                        "Stopped ({}); {}.",
                        text(&input["stop"]["code"]),
                        if !call["evidence"].is_null() {
                            "evidence retained, result not adopted"
                        } else if number(&call["attempts"]) > 0 {
                            "external outcome unknown"
                        } else {
                            "not executed"
                        }
                    );
                    let mut receipt = call.clone();
                    receipt["message"] = json!(message);
                    receipt["outcome"] = input["stop"]["status"].clone();
                    receipt["reason"] = input["stop"]["code"].clone();
                    receipt["executionState"] = json!(if input["stop"]["status"] == "cancelled" {
                        "cancelled"
                    } else if number(&call["attempts"]) == 0 {
                        "not-executed"
                    } else if call["evidence"].is_null() {
                        "unknown"
                    } else {
                        "failed"
                    });
                    receipt["terminalAt"] = json!(now());
                    changes.push((call_key.clone(), receipt));
                    appended
                        .push(json!({"role":"tool","content":message,"callId":call["providerCallId"],"callRef":call["callRef"]}));
                }
                for (message_key, message) in pending(&records, c) {
                    changes.push((message_key, set(&message, "status", json!("discarded"))));
                }
                let mut next = c.clone();
                remove(&mut next["turn"], "request");
                remove(&mut next["turn"], "batch");
                next["turn"]["terminal"] = input["stop"].clone();
                next["turn"]["terminalAt"] = json!(now());
                changes.extend(conversation_changes(&next, appended)?);
            }
            let mut terminal = input.clone();
            terminal["terminal"] = input["stop"].clone();
            terminal["terminalAt"] = json!(now());
            changes.push((input_key, terminal));
            if records["init"]["kind"] == "loop" {
                let mut l = records["loop"].clone();
                remove(&mut l, "active");
                l["nextAt"] = json!(loop_time(&l, &records["init"]["config"], true)?);
                changes.push(("loop".into(), l));
            }
            commit_locked(&mut state, changes, &self.notices).await?;
        }
        drop(state);
        Ok(())
    }

    pub(crate) async fn finish_round(&self, changes: &mut Changes) -> Result<()> {
        if self.init().await.unwrap()["kind"] == "loop" {
            let mut loop_state = self.records().await["loop"].clone();
            remove(&mut loop_state, "active");
            loop_state["nextAt"] = json!(loop_time(&loop_state, &self.config().await, true)?);
            changes.push(("loop".into(), loop_state));
        }
        Ok(())
    }

    pub(crate) async fn expire(&self, generation: u64) -> Result<()> {
        for item in self
            .inputs()
            .await
            .iter()
            .filter(|i| i["terminal"].is_null() && number(&i["deadlineAt"]) <= now())
        {
            let key = format!("input:{}", text(&item["requestId"]));
            let mut state = self.state.lock().await;
            if state.observer_generation != generation || self.server()?.closed() {
                return Ok(());
            }
            let epoch = state.epoch;
            let current = state.journal.records[&key].clone();
            if !current["terminal"].is_null() || number(&current["deadlineAt"]) > now() {
                continue;
            }
            if current["delivery"] == "queued" {
                let mut discarded = current;
                discarded["delivery"] = json!("discarded");
                discarded["terminal"] = json!({"status":"discarded","code":"deadline"});
                discarded["terminalAt"] = json!(now());
                commit_locked(&mut state, vec![(key, discarded)], &self.notices).await?;
                drop(state);
            } else {
                drop(state);
                self.save_stop(text(&current["requestId"]), "cancelled", "deadline", epoch)
                    .await?;
            }
        }
        Ok(())
    }

    pub(crate) async fn block(&self, code: &str, epoch: u64) -> Result<()> {
        let mut state = self.state.lock().await;
        if state.epoch != epoch || self.server()?.closed() {
            return Ok(());
        }
        state.ready = false;
        state.blocked = code.into();
        state.epoch += 1;
        state.partial = Value::Null;
        state.previews.clear();
        if state.journal.records["init"]["kind"] == "loop" {
            let loop_state = state.journal.records["loop"].clone();
            if loop_state["stoppedAt"].is_null() {
                commit_locked(
                    &mut state,
                    vec![("loop".into(), set(&loop_state, "blocked", json!(code)))],
                    &self.notices,
                )
                .await?;
            }
        }
        let notice = state_notice(&state, &[], vec![]);
        drop(state);
        self.signal.send_replace(true);
        let _ = self.notices.send(notice);
        Ok(())
    }
}
