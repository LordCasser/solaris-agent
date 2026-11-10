//! Outbound model protocol abstraction. Implementations translate internal
//! request payloads into a provider wire format and stream model events.

pub(crate) mod chat_completions;

pub use chat_completions::ChatCompletions;

use std::pin::Pin;

use async_trait::async_trait;
use futures_util::Stream;
use serde_json::Value;

use crate::error::Result;

pub type ModelStream = Pin<Box<dyn Stream<Item = Result<Value>> + Send>>;
pub(crate) const MAX_MODEL_TEXT_BYTES: usize = 1024 * 1024;

#[async_trait]
pub trait Protocol: Send + Sync {
    async fn stream(&self, request: Value) -> Result<ModelStream>;
}
