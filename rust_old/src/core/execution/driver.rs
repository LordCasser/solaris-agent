//! Work selection: schedule the session worker, drive inputs, arm the timer.

use crate::{
    Result,
    core::{
        context::history::Changes,
        projection::inputs_from,
        records::timeline::on_current,
        session::{Stored, commit_locked, conversation_changes},
        storage::journal::Records,
    },
    util::{now, number, text, uid},
};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;

impl Stored {
    pub(crate) fn schedule(self: &Arc<Self>) -> futures_util::future::BoxFuture<'_, ()> {
        Box::pin(async move {
            let mut state = self.state.lock().await;
            if !state.ready
                || self.server().is_err()
                || state.worker.as_ref().is_some_and(|w| !w.is_finished())
            {
                return;
            }
            if !state
                .journal
                .records
                .iter()
                .any(|(k, v)| k.starts_with("input:") && v["terminal"].is_null())
            {
                return;
            }
            let stored = self.clone();
            let generation = state.observer_generation;
            self.signal.send_replace(false);
            let mut stopped = self.signal.subscribe();
            state.worker = Some(tokio::spawn(async move {
                let result = tokio::select! {
                    biased;
                    _ = stopped.changed() => Ok(()),
                    result = stored.drive() => result,
                };
                let result = match result {
                    Ok(()) => stored.finish_stops(generation).await,
                    Err(error) => Err(error),
                };
                if let Err(error) = result {
                    {
                        let mut state = stored.state.lock().await;
                        state.ready = false;
                        state.blocked = error.code.clone();
                        state.epoch += 1;
                    }
                    let _ = stored.signal.send_replace(true);
                    let _ = stored
                        .notices
                        .send(json!({"type":"error","code":error.code}));
                }
                {
                    let mut state = stored.state.lock().await;
                    if state
                        .worker
                        .as_ref()
                        .is_none_or(|worker| worker.id() != tokio::task::id())
                    {
                        return;
                    }
                    state.worker = None;
                }
                stored.arm_timer().await;
                stored.schedule().await;
            }));
        })
    }

    async fn drive(self: &Arc<Self>) -> Result<()> {
        loop {
            let generation = {
                let state = self.state.lock().await;
                if !state.ready || self.server()?.closed() {
                    return Ok(());
                }
                state.observer_generation
            };
            self.expire(generation).await?;
            self.finish_stops(generation).await?;
            let item = {
                let mut state = self.state.lock().await;
                if !state.ready || self.server()?.closed() {
                    return Ok(());
                }
                let inputs = inputs_from(&state.journal.records);
                if let Some(item) = inputs
                    .iter()
                    .find(|i| i["terminal"].is_null() && i["delivery"] != "queued")
                {
                    item.clone()
                } else if let Some(item) = inputs
                    .iter()
                    .find(|i| i["delivery"] == "queued" && number(&i["deadlineAt"]) > now())
                {
                    let changes = inclusion_changes(&state.journal.records, item)?;
                    commit_locked(&mut state, changes, &self.notices).await?;
                    let included = state.journal.records
                        [&format!("input:{}", text(&item["requestId"]))]
                        .clone();
                    let _ = self.notices.send(json!({"type":"change"}));
                    included
                } else {
                    return Ok(());
                }
            };
            let id = text(&item["requestId"]).to_owned();
            let epoch = self.epoch().await;
            let result = match text(&self.init().await.unwrap()["kind"]) {
                "generation" => self.generation(&id, epoch).await,
                "interactive" => self.investigate("main", &id, epoch).await,
                _ => self.workflow(&id, epoch).await,
            };
            if let Err(error) = result {
                if self.live(epoch, &id).await {
                    self.save_stop_error(&id, "failed", &error, epoch).await?;
                }
            }
            self.finish_stops(generation).await?;
            if self.active().await.is_some() {
                return Ok(());
            }
        }
    }

    pub(crate) fn arm_timer(self: &Arc<Self>) -> futures_util::future::BoxFuture<'_, ()> {
        Box::pin(async move {
            let server = match self.server() {
                Ok(s) => s,
                Err(_) => return,
            };
            let mut state = self.state.lock().await;
            let records = &state.journal.records;
            if server.closed()
                || records.is_empty()
                || state.journal.faulted
                || state.blocked == "session-closed"
            {
                return;
            }
            let inputs = inputs_from(records)
                .into_iter()
                .filter(|i| on_current(records, i))
                .collect::<Vec<_>>();
            let mut times = inputs
                .iter()
                .filter(|i| i["terminal"].is_null())
                .map(|i| number(&i["deadlineAt"]))
                .collect::<Vec<_>>();
            if let Some(l) = records.get("loop") {
                if state.ready
                    && l["blocked"].is_null()
                    && l["stoppedAt"].is_null()
                    && !l["first"].is_null()
                    && !inputs
                        .iter()
                        .any(|i| i["terminal"].is_null() && i["delivery"] != "queued")
                {
                    times.push(number(&l["nextAt"]));
                }
            }
            if let Some(timer) = state.timer.take() {
                timer.abort();
            }
            let Some(at) = times.into_iter().min() else {
                return;
            };
            let stored = self.clone();
            let generation = state.observer_generation;
            state.timer = Some(tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(at.saturating_sub(now()))).await;
                if stored.state.lock().await.observer_generation != generation
                    || stored.server().map_or(true, |s| s.closed())
                {
                    return;
                }
                let maintenance = async {
                    stored.expire(generation).await?;
                    stored.finish_stops(generation).await
                }
                .await;
                if let Err(error) = maintenance {
                    let _ = stored
                        .notices
                        .send(json!({"type":"error","code":error.code}));
                    return;
                }
                let epoch = stored.epoch().await;
                if let Err(error) = stored.tick_loop(epoch).await {
                    if stored.epoch().await == epoch
                        && !stored.server().map_or(true, |s| s.closed())
                        && !stored.state.lock().await.journal.faulted
                    {
                        let _ = stored.block(&error.code, epoch).await;
                    }
                }
                {
                    let mut state = stored.state.lock().await;
                    if state.observer_generation != generation {
                        return;
                    }
                    state.timer = None;
                }
                stored.schedule().await;
                stored.arm_timer().await;
            }));
        })
    }
}

fn inclusion_changes(records: &Records, item: &Value) -> Result<Changes> {
    let mut c = records["conversation:main"].clone();
    let turn = uid();
    let mut item = item.clone();
    item["turnId"] = json!(turn);
    item["delivery"] = json!("included");
    c["ownerSubmissionId"] = item["submissionId"].clone();
    c["material"] = item["content"].clone();
    c["turn"] = json!({"id":turn,"requestId":item["requestId"],"deadlineAt":item["deadlineAt"],"modelCalls":0,"toolCalls":0});
    let mut changes = vec![(format!("input:{}", text(&item["requestId"])), item.clone())];
    changes.extend(conversation_changes(
        &c,
        vec![json!({"role":"user","content":item["content"]})],
    )?);
    Ok(changes)
}
