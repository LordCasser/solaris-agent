//! 错误合同:一个带稳定 code、HTTP 中性 status 与可选 details 的轻量错误。
//!
//! 服务错误与模型协议失败在本 crate 共用一个类型:服务侧错误由调用方
//! 声明的 code/status 决定,协议失败用 [`Error::model`] 标出是否可重试。
//! `details` 只携带定位字段(如卷锁的 `{"constraint":"storage-owner"}`、
//! 工具失败的约束对象、2xx 非 SSE 的 `invalid-stream` 上的 `{status, code?}`、
//! 流内 `error` 帧落到 `model-error` 时的 `{upstream:{type?, message?, truncated?}}`),
//! 不承载参数或结果正文;唯一进入 details 的上游自由文本是流内 `error` 帧
//! `message` 至多 512 字节的 UTF-8 前缀,且只在该帧落到 `model-error` 时保留。
//! 重试裁决与持久错误投影归各自所有者(session、core/model、core/tool)。
//! 输入树额度用尽时写在输入上的终态 code 是 `model-call-limit` 与
//! `tool-call-limit`：超额模型请求不冻结，超额工具批次先保存为未执行再整单失败。

use std::fmt;

use serde_json::Value;

/// 稳定错误:code 是可观察合同,status 只是 HTTP 中性提示,details 携带定位字段。
#[derive(Debug, Clone, PartialEq)]
pub struct Error {
    pub code: String,
    pub status: u16,
    pub retryable: bool,
    pub retry_after_ms: u64,
    pub details: Option<Value>,
}

impl Error {
    pub fn new(code: impl Into<String>, status: u16) -> Self {
        Self {
            code: code.into(),
            status,
            retryable: false,
            retry_after_ms: 0,
            details: None,
        }
    }

    /// 模型协议失败:不可重试映射 502,可重试映射 503。
    pub fn model(code: impl Into<String>, retryable: bool) -> Self {
        let status = if retryable { 503 } else { 502 };
        Self {
            code: code.into(),
            status,
            retryable,
            retry_after_ms: 0,
            details: None,
        }
    }

    /// 期限到达:持久化的终态原因 code,不作为对外服务错误抛出。
    pub(crate) fn deadline() -> Self {
        Self::new("deadline", 503)
    }

    /// 附上结构化定位详情;它和 code 一样属于可观察错误合同。
    pub fn with_details(mut self, details: Value) -> Self {
        self.details = Some(details);
        self
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.code)
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(_: std::io::Error) -> Self {
        Self::new("storage-failed", 503)
    }
}

pub type Result<T> = std::result::Result<T, Error>;
