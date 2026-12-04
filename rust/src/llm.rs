//! 单次模型协议:可注入的 [`Protocol`] 与内置三协议（Chat Completions / OpenAI Responses / Anthropic Messages）分发。
//!
//! 协议层只负责一次发送与解码:不重读历史、不选择其他模型、不提交业务
//! 成功;重试裁决与 attempt 计量归 runtime/execution。未注入协议时,按 `provider.type`
//! 路由到对应内置 wire 适配器;测试可通过注入实现替换 wire。

pub(crate) mod anthropic_messages;
pub(crate) mod attempt;
pub(crate) mod chat_completions;
pub(crate) mod openai_responses;
pub(crate) mod projection;
pub(crate) mod proxy;
pub(crate) mod sse;
pub(crate) mod transport_diagnostics;
pub(crate) mod usage;
pub(crate) mod wire;

#[cfg(test)]
pub use chat_completions::ChatCompletions;
pub use proxy::{CustomProxyConfig, ProxyConfig};

use std::fmt;
use std::pin::Pin;

use async_trait::async_trait;
use futures_util::Stream;
use serde_json::Value;

use crate::definitions::provider::{resolve_effective_provider, strip_model_transport_overrides};
use crate::errors::{Error, Result};
use proxy::TransportClient;

/// 协议事件流:delta/usage/result 事件,失败以 [`crate::errors::Error`] 结束。
pub type ModelStream = Pin<Box<dyn Stream<Item = Result<Value>> + Send>>;

/// 一次发送协议:输入 `{provider, payload, secret}`,输出事件流。
#[async_trait]
pub trait Protocol: Send + Sync {
    async fn stream(&self, request: Value) -> Result<ModelStream>;

    /// Dispatch a frozen request together with the already-selected catalog model entry.
    ///
    /// Custom [`Protocol`] decorators do not need to implement this method: the default
    /// implementation delegates to [`Protocol::stream`]. [`DefaultProtocol`] overrides this
    /// method to pass the selected catalog entry (and its configured transport client)
    /// directly to the wire adapters, disambiguating entries that share a `wireModelId`.
    async fn stream_with_entry(&self, request: Value, _entry: &Value) -> Result<ModelStream> {
        self.stream(request).await
    }
}

/// Built-in multi-provider wire protocol (`chat-completions`, `openai-responses`, `anthropic-messages`)
/// with optional HTTP(S) proxy support (`ProxyConfig::None`, `ProxyConfig::Env`, `ProxyConfig::Custom`).
///
/// Host consumers may construct [`DefaultProtocol::new()`] (direct, ignoring env/OS proxies),
/// [`DefaultProtocol::from_env_proxy()`], or [`DefaultProtocol::with_proxy(...)`], or wrap it inside
/// a custom [`Protocol`] decorator and delegate live wire transport via `inner.stream(request).await`
/// or `inner.stream_with_entry(request, entry).await`.
#[derive(Clone)]
pub struct DefaultProtocol {
    proxy: ProxyConfig,
    transport: TransportClient,
}

impl DefaultProtocol {
    /// Construct a direct [`DefaultProtocol`] (`ProxyConfig::None`), ignoring proxy environment
    /// variables and OS system proxies. Infallible; shares a lazy pooled direct HTTP client.
    pub fn new() -> Self {
        Self {
            proxy: ProxyConfig::None,
            transport: TransportClient::DirectLazy,
        }
    }

    /// Construct a [`DefaultProtocol`] that resolves standard proxy environment variables
    /// (`http_proxy`/`HTTP_PROXY`, `https_proxy`/`HTTPS_PROXY`, `all_proxy`/`ALL_PROXY`,
    /// `no_proxy`/`NO_PROXY`) per request with fail-closed validation (no OS system proxy fallback).
    pub fn from_env_proxy() -> Result<Self> {
        Self::with_proxy(ProxyConfig::Env)
    }

    /// Construct a [`DefaultProtocol`] with explicit [`ProxyConfig`].
    ///
    /// Validates `ProxyConfig::Custom` eagerly (`400 invalid-proxy`) and builds a reusable pooled
    /// HTTP client.
    pub fn with_proxy(proxy: ProxyConfig) -> Result<Self> {
        let transport = TransportClient::from_proxy_config(&proxy)?;
        Ok(Self { proxy, transport })
    }

    /// Inspect the configured [`ProxyConfig`] for this protocol instance.
    pub fn proxy_config(&self) -> &ProxyConfig {
        &self.proxy
    }
}

impl Default for DefaultProtocol {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for DefaultProtocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DefaultProtocol")
            .field("proxy", &self.proxy)
            .finish()
    }
}

#[async_trait]
impl Protocol for DefaultProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        let entry = wire::unique_wire_model(&request["provider"], &request["payload"])?
            .cloned()
            .unwrap_or(Value::Null);
        stream_selected_with_transport(request, &entry, &self.transport).await
    }

    async fn stream_with_entry(&self, request: Value, entry: &Value) -> Result<ModelStream> {
        stream_selected_with_transport(request, entry, &self.transport).await
    }
}

/// Derive the canonical `<providerId>/<modelId>` key for L2 same-origin reasoning checks.
///
/// Prefers explicit `payload.activeModelKey` when present; otherwise falls back to
/// `<provider.id>/<entry.id ?? payload.model>` for direct adapter calls.
pub(crate) fn active_model_key(
    provider: &Value,
    entry: &Value,
    payload: &Value,
) -> Option<String> {
    if let Some(explicit) = payload
        .get("activeModelKey")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        return Some(explicit.to_owned());
    }
    let pid = provider
        .get("id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())?;
    let mid = entry
        .get("id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            payload
                .get("model")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        })?;
    Some(format!("{pid}/{mid}"))
}

/// Extract optional `activeModelBindingHash` carried on a neutral `ModelPayload`.
pub(crate) fn active_model_binding_hash(payload: &Value) -> Option<&str> {
    payload
        .get("activeModelBindingHash")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
}

/// L2 defense-in-depth same-origin check for opaque reasoning replay across all three protocols.
///
/// - Rejects `synthetic: true`, empty/missing `active_model_key`, empty/missing `msg.model`, or
///   `msg.model != active_model_key`.
/// - When both `msg.modelBindingHash` and `active_model_binding_hash` are non-empty, requires
///   exact equality (catching same-key gateway/upstream hot-swaps); when either is absent,
///   falls back to `msg.model == active_model_key` for legacy v6 compatibility.
pub(crate) fn is_same_origin_model(
    msg: &Value,
    active_model_key: Option<&str>,
    active_model_binding_hash: Option<&str>,
) -> bool {
    if msg.get("synthetic").and_then(Value::as_bool) == Some(true) {
        return false;
    }
    let Some(target) = active_model_key.filter(|s| !s.is_empty()) else {
        return false;
    };
    let Some(origin) = msg
        .get("model")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    else {
        return false;
    };
    if origin != target {
        return false;
    }
    if let (Some(msg_hash), Some(target_hash)) = (
        msg.get("modelBindingHash")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty()),
        active_model_binding_hash.filter(|s| !s.is_empty()),
    ) {
        return msg_hash == target_hash;
    }
    true
}

/// 按 `provider.type` 将已选定目录项的冻结请求路由至内置 wire 适配器（使用共享直连池）。
pub(crate) async fn stream_selected(request: Value, entry: &Value) -> Result<ModelStream> {
    stream_selected_with_transport(request, entry, &TransportClient::DirectLazy).await
}

/// 按有效 `provider.type` 与显式 [`TransportClient`] 将已选定目录项的冻结请求路由至内置 wire 适配器。
pub(crate) async fn stream_selected_with_transport(
    mut request: Value,
    entry: &Value,
    transport: &TransportClient,
) -> Result<ModelStream> {
    let stripped_owned;
    let effective_entry = if entry.is_object() {
        if let Some(raw_provider) = request.get("provider") {
            let eff = resolve_effective_provider(raw_provider, entry);
            if let Some(obj) = request.as_object_mut() {
                obj.insert("provider".into(), eff);
            }
        }
        stripped_owned = strip_model_transport_overrides(entry);
        &stripped_owned
    } else {
        entry
    };
    let kind = request
        .pointer("/provider/type")
        .and_then(Value::as_str)
        .unwrap_or("chat-completions");
    match kind {
        "chat-completions" => {
            chat_completions::stream_selected_with_transport(request, effective_entry, transport)
                .await
        }
        "openai-responses" => {
            openai_responses::stream_selected_with_transport(request, effective_entry, transport)
                .await
        }
        "anthropic-messages" => {
            anthropic_messages::stream_selected_with_transport(request, effective_entry, transport)
                .await
        }
        _ => Err(Error::new("unsupported-provider", 400)),
    }
}
