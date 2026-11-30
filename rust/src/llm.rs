//! 单次模型协议:可注入的 [`Protocol`] 与内置三协议（Chat Completions / OpenAI Responses / Anthropic Messages）分发。
//!
//! 协议层只负责一次发送与解码:不重读历史、不选择其他模型、不提交业务
//! 成功;重试裁决与 attempt 计量归 runtime/execution。未注入协议时,按 `provider.type`
//! 路由到对应内置 wire 适配器;测试可通过注入实现替换 wire。

pub(crate) mod anthropic_messages;
pub(crate) mod attempt;
pub(crate) mod chat_completions;
pub(crate) mod openai_responses;
pub(crate) mod transport_diagnostics;

#[cfg(test)]
pub use chat_completions::ChatCompletions;

use std::pin::Pin;

use async_trait::async_trait;
use futures_util::Stream;
use serde_json::Value;

use crate::errors::{Error, Result};

/// 协议事件流:delta/usage/result 事件,失败以 [`crate::errors::Error`] 结束。
pub type ModelStream = Pin<Box<dyn Stream<Item = Result<Value>> + Send>>;

/// 一次发送协议:输入 `{provider, payload, secret}`,输出事件流。
#[async_trait]
pub trait Protocol: Send + Sync {
    async fn stream(&self, request: Value) -> Result<ModelStream>;
}

/// Built-in multi-provider wire protocol (`chat-completions`, `openai-responses`, `anthropic-messages`).
///
/// Host consumers may wrap [`DefaultProtocol`] inside a custom [`Protocol`] decorator (for tracing,
/// payload recording, rate-limiting, or custom routing) and delegate live wire transport via
/// `DefaultProtocol.stream(request).await`.
#[derive(Debug, Default, Clone, Copy)]
pub struct DefaultProtocol;

#[async_trait]
impl Protocol for DefaultProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        let entry = chat_completions::unique_wire_model(&request["provider"], &request["payload"])?
            .cloned()
            .unwrap_or(Value::Null);
        stream_selected(request, &entry).await
    }
}

/// 按 `provider.type` 将已选定目录项的冻结请求路由至内置 wire 适配器。
pub(crate) async fn stream_selected(request: Value, entry: &Value) -> Result<ModelStream> {
    let kind = request
        .pointer("/provider/type")
        .and_then(Value::as_str)
        .unwrap_or("chat-completions");
    match kind {
        "chat-completions" => chat_completions::stream_selected(request, entry).await,
        "openai-responses" => openai_responses::stream_selected(request, entry).await,
        "anthropic-messages" => anthropic_messages::stream_selected(request, entry).await,
        _ => Err(Error::new("unsupported-provider", 400)),
    }
}
