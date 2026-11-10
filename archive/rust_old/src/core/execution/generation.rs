//! Generation-channel execution: single request, then structured completion.

use crate::{
    Result,
    core::{
        context::messages::model_messages, records::binding::config_for_input, session::Stored,
    },
    util::{array, err, now, text},
};
use serde_json::json;

impl Stored {
    pub(super) async fn generation(&self, id: &str, epoch: u64) -> Result<()> {
        if !self.execution_allowed(epoch, id, None).await? {
            return Ok(());
        }
        let item = self.input(id).await.unwrap();
        let base_config = self.config().await;
        let config = config_for_input(&base_config, &item);
        let role = &config["generate"];
        let key = format!("request:g:{}", text(&item["submissionId"]));
        if !self.records().await.contains_key(&key) {
            let (request, mut changes) = self
                .prepare_request(
                    role,
                    json!(model_messages(
                        &config,
                        role,
                        &[],
                        Some(text(&item["rendered"])),
                        Some(&item)
                    )),
                    json!({"deadlineAt":item["deadlineAt"],"submissionId":item["submissionId"]}),
                    &[],
                )
                .await?;
            changes.push((key.clone(), request));
            self.active_commit(epoch, id, changes).await?;
        }
        if let Some(result) = self.sample(&key, role, id, epoch).await? {
            if self.execution_allowed(epoch, id, None).await? {
                if result["stop"] != "stop" || !array(&result["toolCalls"]).is_empty() {
                    return Err(err(if result["stop"] == "length" {
                        "truncated-output"
                    } else {
                        "unexpected-tool-call"
                    }));
                }
                self.complete(text(&result["text"]), id, epoch).await?;
            }
        }
        Ok(())
    }

    pub(super) async fn complete(&self, text: &str, id: &str, epoch: u64) -> Result<()> {
        let server = self.server()?;
        let init = self.init().await.unwrap();
        let item = self.input(id).await.unwrap();
        let handler = &server.0.channels[crate::util::text(&init["channel"])].handler;
        let output = handler
            .read_output(text, item["parsed"].clone())
            .map_err(|_| err("invalid-output"))?;
        if !self.execution_allowed(epoch, id, None).await? {
            return Ok(());
        }
        let mut terminal = self.input(id).await.unwrap();
        terminal["terminal"] = json!({"status":"completed","output":output});
        terminal["terminalAt"] = json!(now());
        let mut changes = vec![(format!("input:{id}"), terminal)];
        self.finish_round(&mut changes).await?;
        self.active_commit(epoch, id, changes).await?;
        Ok(())
    }
}
