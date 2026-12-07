//! 错误合同:一个带稳定 code、HTTP 中性 status 与可选 details 的轻量错误。
//!
//! 服务错误与模型协议失败在本 crate 共用一个类型:服务侧错误由调用方
//! 声明的 code/status 决定,协议失败用 [`Error::model`] 标出是否可重试。
//! `details` 只携带定位与受控诊断字段(如卷锁的 `{"constraint":"storage-owner"}`、
//! 工具失败的约束对象、`invalid-stream` 上的互斥 `{status, code?, upstream?}`（2xx 非 SSE）或 `{reason}`（SSE/L2 校验失败封闭 16 枚举）、
//! 以及各模型失败码经 `public_diagnostics` 白名单清洗后的 `status`/`retryAfterMs`/`transport`/有界 `upstream.{type?, code?, message?}`
//! ［`upstream.message` 按 UTF-8 码点边界截断至 `<= 4096` 字节且不做 SDK 侧脱敏改写］),
//! 不承载请求参数或模型正常结果正文。
//! 重试裁决与持久错误投影归各自所有者(session、runtime/execution、runtime/tools)。
//! 三层配额保护（Layer 2）的 Turn 级硬限 code 为 `turn-step-limit`、`turn-model-limit`、
//! `turn-tool-limit`、`turn-duration-exceeded`；工具级超时在单个调用上记 `tool-timeout`；
//! 会话级累计 Token 水位触发 `Paused(quota_paused)` 而非硬失败。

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
    pub is_model_error: bool,
}

impl Error {
    pub fn new(code: impl Into<String>, status: u16) -> Self {
        Self {
            code: code.into(),
            status,
            retryable: false,
            retry_after_ms: 0,
            details: None,
            is_model_error: false,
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
            is_model_error: true,
        }
    }

    /// 附上结构化定位详情;它和 code 一样属于可观察错误合同。
    pub fn with_details(mut self, details: Value) -> Self {
        self.details = Some(details);
        self
    }

    /// 附上模型协议解析出的有界退避提示毫秒数（`<= 300_000 ms`）。
    pub fn with_retry_after_ms(mut self, retry_after_ms: u64) -> Self {
        self.retry_after_ms = retry_after_ms;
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
