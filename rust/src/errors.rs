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

/// Bounded, zero-barrier snapshot of an upstream wire or transport error (Layer 0 / Layer 2).
///
/// Attached orthogonally to [`Error::raw`] on built-in wire error paths while keeping
/// [`Error::details`] and persisted `public_diagnostics` strictly unchanged. Never written
/// to the durable JSONL journal; delivered in-memory to [`crate::ModelErrorPolicy`] callbacks
/// and direct callers inspecting [`Error`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct UpstreamRawError {
    pub http_status: Option<u16>,
    pub content_type: Option<String>,
    pub retry_after: Option<String>,
    pub request_id: Option<String>,
    pub body: Option<String>,
    pub truncated: bool,
    pub json: Option<Value>,
    pub cause: Option<String>,
}

/// 稳定错误:code 是可观察合同,status 只是 HTTP 中性提示,details 携带定位字段。
#[derive(Clone, PartialEq)]
pub struct Error {
    pub code: String,
    pub status: u16,
    pub retryable: bool,
    pub retry_after_ms: u64,
    pub details: Option<Value>,
    pub is_model_error: bool,
    /// Orthogonal bounded raw upstream wire/transport error snapshot (in-memory only).
    pub raw: Option<UpstreamRawError>,
}

struct RawDebugSummary<'a>(&'a UpstreamRawError);

impl fmt::Debug for RawDebugSummary<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UpstreamRawError")
            .field("http_status", &self.0.http_status)
            .field("truncated", &self.0.truncated)
            .field("body_len", &self.0.body.as_ref().map(String::len))
            .field("has_json", &self.0.json.is_some())
            .field("has_cause", &self.0.cause.is_some())
            .finish()
    }
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Error")
            .field("code", &self.code)
            .field("status", &self.status)
            .field("retryable", &self.retryable)
            .field("retry_after_ms", &self.retry_after_ms)
            .field("details", &self.details)
            .field("is_model_error", &self.is_model_error)
            .field("raw", &self.raw.as_ref().map(RawDebugSummary))
            .finish()
    }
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
            raw: None,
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
            raw: None,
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

    /// 附上正交有界的上游原始错误快照（仅驻留内存，不写入持久化日志）。
    pub fn with_raw(mut self, raw: UpstreamRawError) -> Self {
        self.raw = Some(raw);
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
