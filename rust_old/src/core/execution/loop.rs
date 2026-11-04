//! Loop-channel scheduling: timer ticks, admission and next-run computation.

use crate::{
    Error, Result,
    core::{
        records::binding::config_for_input,
        session::{Stored, commit_locked},
    },
    util::{err, now, number, text, uid},
};
use serde_json::{Value, json};

pub(crate) fn loop_time(loop_state: &Value, config: &Value, future: bool) -> Result<u64> {
    let anchor = number(&loop_state["anchorAt"]);
    let interval = number(&config["intervalMs"]);
    if interval == 0 {
        return Err(err("invalid-limit"));
    }
    let offset = now().saturating_sub(anchor) / interval + u64::from(future);
    let at = number(&loop_state["nextAt"]).max(
        anchor
            .checked_add(
                offset
                    .checked_mul(interval)
                    .ok_or_else(|| err("loop-time-overflow"))?,
            )
            .ok_or_else(|| err("loop-time-overflow"))?,
    );
    if at
        .checked_add(interval)
        .is_none_or(|v| v > 9_007_199_254_740_991)
    {
        return Err(err("loop-time-overflow"));
    }
    Ok(at)
}

impl Stored {
    pub(crate) async fn tick_loop(&self, epoch: u64) -> Result<()> {
        let records = self.records().await;
        let Some(loop_state) = records.get("loop") else {
            return Ok(());
        };
        if !self.state.lock().await.ready
            || !loop_state["stoppedAt"].is_null()
            || !loop_state["blocked"].is_null()
            || self.active().await.is_some()
            || loop_state["first"].is_null()
            || number(&loop_state["nextAt"]) > now()
        {
            return Ok(());
        }
        let init = self.init().await.unwrap();
        let server = self.server()?;
        let handler = &server.0.channels[text(&init["channel"])].handler;
        let original = self
            .input(text(&loop_state["first"]))
            .await
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        let checkpoint = handler
            .initial(original["parsed"].clone())
            .map_err(|_| err("loop-initialization-failed"))?;
        let workflow = json!({"checkpoint":checkpoint,"progress":handler.progress(checkpoint.clone())?,"revision":0});
        self.admit_loop(
            original["content"].clone(),
            original["parsed"].clone(),
            workflow,
            epoch,
        )
        .await?;
        Ok(())
    }

    async fn admit_loop(
        &self,
        content: Value,
        parsed: Value,
        workflow: Value,
        epoch: u64,
    ) -> Result<()> {
        let server = self.server()?;
        let init = self.init().await.unwrap();
        let config = self.config().await;
        loop {
            let selected = {
                let state = self.state.lock().await;
                let loop_state = &state.journal.records["loop"];
                if state.epoch != epoch
                    || !state.ready
                    || server.closed()
                    || !loop_state["blocked"].is_null()
                    || !loop_state["stoppedAt"].is_null()
                    || !loop_state["active"].is_null()
                    || number(&loop_state["nextAt"]) > now()
                {
                    return Ok(());
                }
                state
                    .journal
                    .records
                    .get("session-configuration")
                    .cloned()
                    .unwrap_or_else(|| json!({}))
            };
            if let Err(error) = self
                .authorize_configuration(&init["owner"], &init, &config, &selected)
                .await
            {
                let code = if error.status == 403 {
                    "authorization-revoked"
                } else if error.status == 503 {
                    "authorization-unavailable"
                } else {
                    return Err(error);
                };
                self.block(code, epoch).await?;
                return Ok(());
            }
            let mut state = self.state.lock().await;
            let loop_state = &state.journal.records["loop"];
            if state.epoch != epoch
                || !state.ready
                || server.closed()
                || !loop_state["blocked"].is_null()
                || !loop_state["stoppedAt"].is_null()
                || !loop_state["active"].is_null()
                || number(&loop_state["nextAt"]) > now()
            {
                return Ok(());
            }
            let latest = state
                .journal
                .records
                .get("session-configuration")
                .cloned()
                .unwrap_or_else(|| json!({}));
            if latest != selected {
                drop(state);
                continue;
            }
            let mut loop_state = loop_state.clone();
            let config = &state.journal.records["init"]["config"];
            let at = loop_time(&loop_state, config, false)?;
            let id = format!("loop-{at}");
            if state.journal.records.contains_key(&format!("input:{id}")) {
                return Ok(());
            }
            let effective_config = config_for_input(config, &json!({"configuration":selected}));
            let item = json!({"submissionId":uid(),"requestId":id,"content":content,"parsed":parsed,"acceptedAt":now(),"acceptedSeq":state.journal.seq+1,"deadlineAt":now()+number(&effective_config["limits"]["timeoutMs"]),"source":"schedule","scheduledAt":at,"configuration":selected});
            loop_state["nextAt"] = json!(at + number(&config["intervalMs"]));
            loop_state["active"] = json!(id);
            commit_locked(
                &mut state,
                vec![
                    ("loop".into(), loop_state),
                    (format!("input:{id}"), item.clone()),
                    (
                        format!("workflow:{}", text(&item["submissionId"])),
                        workflow,
                    ),
                ],
                &self.notices,
            )
            .await?;
            drop(state);
            return Ok(());
        }
    }
}
