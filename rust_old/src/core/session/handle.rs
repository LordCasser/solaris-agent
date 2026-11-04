//! Public session handle: types, option DTOs and thin lifecycle forwards.

use crate::{Error, Result, util::owned};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::sync::Arc;

use super::Stored;

#[derive(Clone)]
pub struct Session {
    pub(crate) stored: Arc<Stored>,
    pub(crate) principal: Value,
    pub created: bool,
}

/// Input admission is tied to the branch observed by the caller.
#[derive(Clone, Debug, Default)]
pub struct InputOptions {
    pub branch_id: Option<String>,
    pub mode: Option<String>,
    pub continuation: bool,
}
#[derive(Clone, Debug)]
pub struct HistoryOptions {
    pub branch_id: Option<String>,
    pub head: Option<String>,
    pub until_commit: Option<u64>,
    pub limit: usize,
    pub cursor: Option<String>,
}
#[derive(Clone, Debug)]
pub struct SafePointsOptions {
    pub branch_id: Option<String>,
    pub limit: usize,
    pub cursor: Option<String>,
}
impl Default for HistoryOptions {
    fn default() -> Self {
        Self {
            branch_id: None,
            head: None,
            until_commit: None,
            limit: 50,
            cursor: None,
        }
    }
}
impl Default for SafePointsOptions {
    fn default() -> Self {
        Self {
            branch_id: None,
            limit: 50,
            cursor: None,
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BranchHead {
    pub branch_id: String,
    pub head: String,
}
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RewindOptions {
    pub operation_id: String,
    pub point_id: String,
    pub expected_head: BranchHead,
}
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RebindOptions {
    pub expected_head: BranchHead,
    pub implementation_hash: String,
}
#[derive(Clone, Debug, Default)]
pub struct CancelOptions {
    pub branch_id: Option<String>,
    pub turn_id: Option<String>,
}

impl Session {
    pub(crate) fn basic_read_access(&self, init: &Value) -> Result<Value> {
        if !owned(&self.principal, &init["owner"]) {
            return Err(Error::new("forbidden", 403));
        }
        Ok(
            json!({"principal":self.principal,"owner":init["owner"],"action":"read","channel":init["channel"],"sources":[]}),
        )
    }

    pub fn session_id(&self) -> String {
        self.stored
            .folder
            .file_name()
            .unwrap()
            .to_string_lossy()
            .into_owned()
    }

    pub fn submission(&self, id: &str) -> Submission {
        Submission {
            session: self.clone(),
            request_id: id.into(),
            input: Value::Null,
            created: false,
        }
    }

    pub async fn resume(&self) -> Result<()> {
        self.stored.resume().await
    }

    pub async fn close(&self) {
        self.stored.close().await;
    }
}

#[derive(Clone)]
pub struct Submission {
    pub(crate) session: Session,
    pub request_id: String,
    pub input: Value,
    pub created: bool,
}

impl Submission {
    pub async fn wait(&self) -> Result<Value> {
        let mut events = self.session.watch(&self.request_id).await?;
        while let Some(event) = events.next().await {
            let event = event?;
            if event["type"] == "result" {
                let view = &event["input"];
                return Ok(if view["status"] == "completed" {
                    json!({"status":"completed","output":view["output"]})
                } else {
                    let mut result = json!({"status":view["status"],"code":view["error"]["code"]});
                    if !view["error"]["details"].is_null() {
                        result["details"] = view["error"]["details"].clone();
                    }
                    result
                });
            }
        }
        Err(Error::new("observation-ended", 503))
    }
}

/// A bounded page of committed calls belonging to one workflow submission.
#[derive(Debug, Clone)]
pub struct ToolFactsOptions {
    pub request_id: String,
    pub conversation_id: Option<String>,
    pub until_commit: Option<u64>,
    pub cursor: Option<String>,
    pub limit: usize,
    pub max_bytes: usize,
}
impl ToolFactsOptions {
    pub fn new(request_id: impl Into<String>) -> Self {
        Self {
            request_id: request_id.into(),
            conversation_id: None,
            until_commit: None,
            cursor: None,
            limit: 50,
            max_bytes: 65536,
        }
    }
    pub fn conversation(mut self, conversation_id: impl Into<String>) -> Self {
        self.conversation_id = Some(conversation_id.into());
        self
    }
}
#[derive(Debug, Clone, Copy)]
pub enum ToolValueField {
    Arguments,
    Evidence,
}
