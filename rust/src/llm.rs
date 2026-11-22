//! 单次模型协议:可注入的 [`Protocol`] 与 Chat Completions wire 实现。
//!
//! 协议层只负责一次发送与解码:不重读历史、不选择其他模型、不提交业务
//! 成功;重试裁决与 attempt 计量归 core/model。未注入协议时,内置 Chat 接收
//! 已选中的目录项;测试通过注入实现替换 wire。
//! `transport` 归因 seam 留在本模块内,不进 crate 根。

pub(crate) mod chat_completions;
pub(crate) mod transport_diagnostics;

#[cfg(test)]
pub use chat_completions::ChatCompletions;

use std::pin::Pin;

use async_trait::async_trait;
use futures_util::Stream;
use serde_json::Value;

use crate::errors::Result;

/// 协议事件流:delta/usage/result 事件,失败以 [`crate::errors::Error`] 结束。
pub type ModelStream = Pin<Box<dyn Stream<Item = Result<Value>> + Send>>;

/// 一次发送协议:输入 `{provider, payload, secret}`,输出事件流。
#[async_trait]
pub trait Protocol: Send + Sync {
    async fn stream(&self, request: Value) -> Result<ModelStream>;
}
