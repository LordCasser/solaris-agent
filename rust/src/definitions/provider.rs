//! provider 声明校验与 `provider/model` 目录身份。
//!
//! 本模块校验宿主 JSON 声明并返回独立副本，也从已选目录项和有效接入配置计算绑定指纹。

use std::collections::{BTreeMap, HashSet};

use reqwest::header::HeaderName;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::errors::{Error, Result};

const PROVIDER_KEYS: [&str; 7] = [
    "id",
    "type",
    "baseUrl",
    "endpoint",
    "auth",
    "models",
    "outputLimitField",
];
const ENDPOINT_KEYS: [&str; 3] = ["url", "query", "headers"];
const AUTH_KEYS: [&str; 3] = ["scheme", "credentialRef", "header"];
const RESERVED_HEADERS: &[&str] = &[
    "authorization",
    "content-type",
    "accept",
    "host",
    "content-length",
    "transfer-encoding",
    "connection",
    "proxy-connection",
    "proxy-authorization",
    "keep-alive",
    "te",
    "trailer",
    "upgrade",
    "expect",
];
const MODEL_KEYS: [&str; 13] = [
    "id",
    "wireModelId",
    "contextTokens",
    "maxOutputTokens",
    "streamByteLimit",
    "reasoningEfforts",
    "inputModalities",
    "thinkingBudgets",
    "type",
    "auth",
    "baseUrl",
    "endpoint",
    "outputLimitField",
];
pub(crate) const MODEL_TRANSPORT_OVERRIDE_KEYS: [&str; 5] = [
    "type",
    "auth",
    "baseUrl",
    "endpoint",
    "outputLimitField",
];
pub(crate) const PROVIDER_TYPES: [&str; 3] = [
    "chat-completions",
    "openai-responses",
    "anthropic-messages",
];
pub(crate) const REASONING_EFFORTS: [&str; 7] = [
    "none", "minimal", "low", "medium", "high", "xhigh", "max",
];
const THINKING_EFFORTS: [&str; 6] = ["minimal", "low", "medium", "high", "xhigh", "max"];
const INPUT_MODALITIES: [&str; 2] = ["text", "image"];
/// `streamByteLimit` 只替换传输上限,不得超过合同里的 64 MiB。
const MAX_STREAM_BYTES: u64 = 64 * 1024 * 1024;
const SCHEMES: [&str; 2] = ["bearer", "x-api-key"];
const CHAT_LIMIT_FIELDS: [&str; 2] = ["max_tokens", "max_completion_tokens"];
/// JSON 安全整数上界;限额与期限共用。
pub(crate) const SAFE_INTEGER: u64 = 9_007_199_254_740_991;

/// 把 `provider/model` 拆成两个非空部分。
pub(crate) fn split_model(model: &str) -> Result<(&str, &str)> {
    match model.split_once('/') {
        Some((provider, id)) if !provider.is_empty() && !id.is_empty() => Ok((provider, id)),
        _ => Err(Error::new("invalid-model", 400)),
    }
}

/// Protocol-specific default `outputLimitField` wire name.
pub(crate) fn default_output_limit_field(kind: &str) -> &'static str {
    match kind {
        "openai-responses" => "max_output_tokens",
        "anthropic-messages" => "max_tokens",
        _ => "max_completion_tokens",
    }
}

fn is_valid_output_limit_field(kind: &str, field: &str) -> bool {
    match kind {
        "chat-completions" => CHAT_LIMIT_FIELDS.contains(&field),
        "openai-responses" => field == "max_output_tokens",
        "anthropic-messages" => field == "max_tokens",
        _ => false,
    }
}

/// Strip the 5 model-level transport override keys, keeping all capability/identity keys verbatim.
pub(crate) fn strip_model_transport_overrides(entry: &Value) -> Value {
    let Some(obj) = entry.as_object() else {
        return entry.clone();
    };
    let mut out = Map::new();
    for (k, v) in obj {
        if !MODEL_TRANSPORT_OVERRIDE_KEYS.contains(&k.as_str()) {
            out.insert(k.clone(), v.clone());
        }
    }
    Value::Object(out)
}

/// Deterministically and idempotently resolve the effective provider configuration for `entry`.
///
/// Defensive on partial/synthetic inputs (never panics on `Value::Null` or non-object subfields).
/// Preserves logical `provider.id`, strips the 5 transport override keys from every entry in
/// `eff["models"]`, resets `outputLimitField` when `entry.type` differs from `provider.type`,
/// replaces `auth` whole-object, and resolves `baseUrl`/`endpoint.{url,query,headers}`.
pub(crate) fn resolve_effective_provider(provider: &Value, entry: &Value) -> Value {
    let mut out = Map::new();

    if let Some(id) = provider.get("id").filter(|v| !v.is_null()) {
        out.insert("id".into(), id.clone());
    }

    let provider_type = provider
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("chat-completions");
    let effective_type = entry
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or(provider_type);
    out.insert("type".into(), Value::String(effective_type.to_owned()));

    if let Some(entry_lf) = entry.get("outputLimitField").and_then(Value::as_str) {
        out.insert("outputLimitField".into(), Value::String(entry_lf.to_owned()));
    } else if effective_type == provider_type
        && let Some(prov_lf) = provider.get("outputLimitField").and_then(Value::as_str)
    {
        out.insert("outputLimitField".into(), Value::String(prov_lf.to_owned()));
    }

    if let Some(auth) = entry
        .get("auth")
        .filter(|v| v.is_object())
        .or_else(|| provider.get("auth").filter(|v| v.is_object()))
    {
        out.insert("auth".into(), auth.clone());
    }

    let prov_ep = provider.get("endpoint").and_then(Value::as_object);
    let entry_ep = entry.get("endpoint").and_then(Value::as_object);

    let effective_query = entry_ep
        .and_then(|e| e.get("query"))
        .filter(|v| v.is_object())
        .or_else(|| prov_ep.and_then(|e| e.get("query")).filter(|v| v.is_object()))
        .cloned();
    let effective_headers = entry_ep
        .and_then(|e| e.get("headers"))
        .filter(|v| v.is_object())
        .or_else(|| {
            prov_ep
                .and_then(|e| e.get("headers"))
                .filter(|v| v.is_object())
        })
        .cloned();

    let entry_base_url = entry.get("baseUrl").and_then(Value::as_str);
    let entry_ep_url = entry_ep.and_then(|e| e.get("url")).and_then(Value::as_str);
    let prov_base_url = provider.get("baseUrl").and_then(Value::as_str);
    let prov_ep_url = prov_ep.and_then(|e| e.get("url")).and_then(Value::as_str);

    if let Some(base_url) = entry_base_url {
        out.insert("baseUrl".into(), Value::String(base_url.to_owned()));
        let mut ep = Map::new();
        if let Some(q) = effective_query {
            ep.insert("query".into(), q);
        }
        if let Some(h) = effective_headers {
            ep.insert("headers".into(), h);
        }
        if !ep.is_empty() {
            out.insert("endpoint".into(), Value::Object(ep));
        }
    } else if let Some(ep_url) = entry_ep_url {
        let mut ep = Map::new();
        ep.insert("url".into(), Value::String(ep_url.to_owned()));
        if let Some(q) = effective_query {
            ep.insert("query".into(), q);
        }
        if let Some(h) = effective_headers {
            ep.insert("headers".into(), h);
        }
        out.insert("endpoint".into(), Value::Object(ep));
    } else if let Some(ep_url) = prov_ep_url {
        let mut ep = Map::new();
        ep.insert("url".into(), Value::String(ep_url.to_owned()));
        if let Some(q) = effective_query {
            ep.insert("query".into(), q);
        }
        if let Some(h) = effective_headers {
            ep.insert("headers".into(), h);
        }
        out.insert("endpoint".into(), Value::Object(ep));
    } else {
        if let Some(base_url) = prov_base_url {
            out.insert("baseUrl".into(), Value::String(base_url.to_owned()));
        }
        let mut ep = Map::new();
        if let Some(q) = effective_query {
            ep.insert("query".into(), q);
        }
        if let Some(h) = effective_headers {
            ep.insert("headers".into(), h);
        }
        if !ep.is_empty() {
            out.insert("endpoint".into(), Value::Object(ep));
        }
    }

    if let Some(models) = provider.get("models").and_then(Value::as_array) {
        let stripped: Vec<Value> = models.iter().map(strip_model_transport_overrides).collect();
        out.insert("models".into(), Value::Array(stripped));
    }

    Value::Object(out)
}

/// 从已解析的完整 key、目录项和接入配置计算冻结请求的绑定指纹。
pub(crate) fn model_binding_hash(model: &str, provider: &Value, entry: &Value) -> String {
    let eff = resolve_effective_provider(provider, entry);
    let mut selected_entry = strip_model_transport_overrides(entry);
    if let (Some(fields), Some(id)) = (selected_entry.as_object_mut(), entry["id"].as_str()) {
        fields.entry("wireModelId").or_insert_with(|| json!(id));
    }

    let endpoint = &eff["endpoint"];
    let address = match endpoint["url"].as_str() {
        Some(url) => json!({"url": url}),
        None => json!({"baseUrl": eff["baseUrl"].as_str()}),
    };
    let empty_query = Map::new();
    let query = endpoint["query"].as_object().unwrap_or(&empty_query);
    let headers: BTreeMap<_, _> = endpoint["headers"]
        .as_object()
        .into_iter()
        .flatten()
        .map(|(name, value)| (name.to_ascii_lowercase(), value))
        .collect();
    let auth = &eff["auth"];
    let scheme = auth["scheme"].as_str().unwrap_or("bearer");
    let header = if scheme == "bearer" {
        "authorization".to_owned()
    } else {
        auth["header"]
            .as_str()
            .unwrap_or("x-api-key")
            .to_ascii_lowercase()
    };

    let kind = eff["type"].as_str().unwrap_or("chat-completions");
    let default_limit_field = default_output_limit_field(kind);
    let descriptor = json!({
        "model": model,
        "entry": selected_entry,
        "address": address,
        "query": query,
        "headers": headers,
        "type": kind,
        "outputLimitField": eff["outputLimitField"].as_str().unwrap_or(default_limit_field),
        "auth": {"scheme": scheme, "header": header, "credentialRef": auth["credentialRef"].as_str()},
    });
    format!(
        "{:x}",
        Sha256::digest(&crate::util::canonical_json_bytes(&descriptor))
    )
}

/// 校验一份 provider 声明并返回独立副本。
pub(crate) fn validate_provider(provider: &Value) -> Result<Value> {
    only_keys(provider, &PROVIDER_KEYS, "invalid-provider")?;
    let id = provider["id"].as_str().unwrap_or_default();
    if id.is_empty() || id.contains('/') {
        return Err(Error::new("invalid-provider-id", 400));
    }
    let kind = provider
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("chat-completions");
    if provider.get("type").is_some_and(|v| !v.is_string()) || !PROVIDER_TYPES.contains(&kind) {
        return Err(Error::new("unsupported-provider", 400));
    }
    let endpoint = provider.get("endpoint");
    if let Some(endpoint) = endpoint {
        only_keys(endpoint, &ENDPOINT_KEYS, "invalid-endpoint")?;
    }
    let endpoint_url = endpoint.and_then(|endpoint| endpoint.get("url"));
    match (provider.get("baseUrl"), endpoint_url) {
        (Some(url), None) | (None, Some(url)) => http_url(url)?,
        _ => return Err(invalid_url()),
    }
    let auth_header = validate_auth(&provider["auth"])?;
    if let Some(endpoint) = endpoint {
        validate_endpoint_options(endpoint, auth_header.as_ref())?;
    }
    if let Some(raw_limit_field) = provider.get("outputLimitField") {
        let lf = raw_limit_field
            .as_str()
            .ok_or_else(|| Error::new("invalid-output-limit-field", 400))?;
        if !is_valid_output_limit_field(kind, lf) {
            return Err(Error::new("invalid-output-limit-field", 400));
        }
    }
    validate_models(&provider["models"], kind, auth_header.as_ref(), endpoint)?;
    Ok(provider.clone())
}

fn validate_auth(auth: &Value) -> Result<Option<HeaderName>> {
    let invalid_auth = || Error::new("invalid-auth", 400);
    only_keys(auth, &AUTH_KEYS, "invalid-auth")?;
    let scheme = auth["scheme"].as_str().unwrap_or_default();
    if !SCHEMES.contains(&scheme) || auth["credentialRef"].as_str().is_none_or(str::is_empty) {
        return Err(invalid_auth());
    }
    let Some(header) = auth.get("header") else {
        return Ok(None);
    };
    let name: HeaderName = header
        .as_str()
        .and_then(|name| name.parse().ok())
        .ok_or_else(invalid_auth)?;
    if scheme != "x-api-key"
        || RESERVED_HEADERS.contains(&name.as_str())
        || matches!(name.as_str(), "cookie" | "set-cookie")
    {
        return Err(invalid_auth());
    }
    Ok(Some(name))
}

fn validate_endpoint_options(endpoint: &Value, auth_header: Option<&HeaderName>) -> Result<()> {
    let invalid_endpoint = || Error::new("invalid-endpoint", 400);
    if let Some(query) = endpoint.get("query") {
        let query = query.as_object().ok_or_else(invalid_endpoint)?;
        if query
            .iter()
            .any(|(key, value)| key.is_empty() || !value.is_string())
        {
            return Err(invalid_endpoint());
        }
    }
    if let Some(headers) = endpoint.get("headers") {
        let headers = headers.as_object().ok_or_else(invalid_endpoint)?;
        let mut seen = HashSet::new();
        for (name, value) in headers {
            // HeaderName validates the field name and compares its ASCII lowercase form.
            let name: HeaderName = name.parse().map_err(|_| invalid_endpoint())?;
            if RESERVED_HEADERS.contains(&name.as_str())
                || name.as_str() == "x-api-key"
                || auth_header == Some(&name)
                || !seen.insert(name)
                || !value.as_str().is_some_and(valid_header_value)
            {
                return Err(invalid_endpoint());
            }
        }
    }
    Ok(())
}

fn valid_header_value(value: &str) -> bool {
    !value.is_empty()
        && !value.starts_with(' ')
        && !value.ends_with(' ')
        && value.bytes().all(|byte| (b' '..=b'~').contains(&byte))
}

fn validate_models(
    models: &Value,
    provider_kind: &str,
    provider_auth_header: Option<&HeaderName>,
    provider_endpoint: Option<&Value>,
) -> Result<()> {
    let entries = models.as_array().filter(|list| !list.is_empty());
    let entries = entries.ok_or_else(|| Error::new("invalid-models", 400))?;
    let mut seen = Vec::new();
    for entry in entries {
        let id = entry["id"].as_str().unwrap_or_default();
        if id.is_empty() || seen.contains(&id) {
            return Err(Error::new("invalid-models", 400));
        }
        seen.push(id);
        only_keys(entry, &MODEL_KEYS, "invalid-model")?;
        if entry
            .get("wireModelId")
            .is_some_and(|wire| wire.as_str().is_none_or(str::is_empty))
        {
            return Err(Error::new("invalid-model", 400));
        }
        positive(&entry["contextTokens"], "invalid-model")?;
        positive(&entry["maxOutputTokens"], "invalid-model")?;
        if let Some(limit) = entry.get("streamByteLimit") {
            positive(limit, "invalid-model")?;
            if config_integer(limit).is_none_or(|value| value > MAX_STREAM_BYTES) {
                return Err(Error::new("invalid-model", 400));
            }
        }
        if let Some(efforts) = entry.get("reasoningEfforts") {
            let list = efforts
                .as_array()
                .filter(|arr| !arr.is_empty())
                .ok_or_else(|| Error::new("invalid-model", 400))?;
            let mut seen_eff = HashSet::new();
            for item in list {
                let s = item
                    .as_str()
                    .filter(|v| REASONING_EFFORTS.contains(v))
                    .ok_or_else(|| Error::new("invalid-model", 400))?;
                if !seen_eff.insert(s) {
                    return Err(Error::new("invalid-model", 400));
                }
            }
        }
        if let Some(modalities) = entry.get("inputModalities") {
            let list = modalities
                .as_array()
                .filter(|arr| !arr.is_empty())
                .ok_or_else(|| Error::new("invalid-model", 400))?;
            let mut seen_mod = HashSet::new();
            for item in list {
                let m = item
                    .as_str()
                    .filter(|v| INPUT_MODALITIES.contains(v))
                    .ok_or_else(|| Error::new("invalid-model", 400))?;
                if !seen_mod.insert(m) {
                    return Err(Error::new("invalid-model", 400));
                }
            }
            if !seen_mod.contains("text") {
                return Err(Error::new("invalid-model", 400));
            }
        }
        if let Some(budgets) = entry.get("thinkingBudgets") {
            let map = budgets
                .as_object()
                .ok_or_else(|| Error::new("invalid-model", 400))?;
            for (k, v) in map {
                if !THINKING_EFFORTS.contains(&k.as_str()) {
                    return Err(Error::new("invalid-model", 400));
                }
                if config_integer(v).is_none_or(|n| n < 1024) {
                    return Err(Error::new("invalid-model", 400));
                }
            }
        }

        // Step 3: optional per-model protocol type override (explicit null rejected).
        let effective_kind = if let Some(raw_type) = entry.get("type") {
            let kind = raw_type
                .as_str()
                .ok_or_else(|| Error::new("unsupported-provider", 400))?;
            if !PROVIDER_TYPES.contains(&kind) {
                return Err(Error::new("unsupported-provider", 400));
            }
            kind
        } else {
            provider_kind
        };

        // Step 4: optional per-model whole-object auth override (explicit null rejected).
        let entry_auth_header = if let Some(raw_auth) = entry.get("auth") {
            Some(validate_auth(raw_auth)?)
        } else {
            None
        };
        let effective_auth_header: Option<&HeaderName> = match &entry_auth_header {
            Some(overridden) => overridden.as_ref(),
            None => provider_auth_header,
        };

        // Step 5: optional per-model endpoint shape (explicit null rejected; empty `{}` allowed).
        let entry_endpoint = entry.get("endpoint");
        if let Some(ep) = entry_endpoint {
            only_keys(ep, &ENDPOINT_KEYS, "invalid-endpoint")?;
        }

        // Step 6: optional per-model baseUrl / endpoint.url (mutually exclusive; explicit null rejected).
        let entry_base_url = entry.get("baseUrl");
        let entry_ep_url = entry_endpoint.and_then(|ep| ep.get("url"));
        match (entry_base_url, entry_ep_url) {
            (Some(_), Some(_)) => return Err(invalid_url()),
            (Some(url), None) | (None, Some(url)) => http_url(url)?,
            (None, None) => {}
        }

        // Step 7: per-model endpoint.query / endpoint.headers syntax & managed headers ONLY
        // (do NOT pass provider.auth.header here; cross-level auth header conflict runs in step 9).
        if let Some(ep) = entry_endpoint {
            validate_endpoint_options(ep, None)?;
        }

        // Step 8: optional per-model outputLimitField validated against effective_kind (explicit null rejected).
        if let Some(raw_limit_field) = entry.get("outputLimitField") {
            let lf = raw_limit_field
                .as_str()
                .ok_or_else(|| Error::new("invalid-output-limit-field", 400))?;
            if !is_valid_output_limit_field(effective_kind, lf) {
                return Err(Error::new("invalid-output-limit-field", 400));
            }
        }

        // Step 9: cross-level conflict check on resolved (effective_auth, effective_headers).
        if let Some(auth_hdr) = effective_auth_header {
            let effective_headers = entry_endpoint
                .and_then(|ep| ep.get("headers"))
                .or_else(|| provider_endpoint.and_then(|ep| ep.get("headers")))
                .and_then(Value::as_object);
            if let Some(headers) = effective_headers
                && headers
                    .keys()
                    .any(|k| k.eq_ignore_ascii_case(auth_hdr.as_str()))
            {
                return Err(Error::new("invalid-endpoint", 400));
            }
        }
    }
    Ok(())
}

/// 只接受形如 `http(s)://host[:port]/path` 的地址:无用户信息、查询与片段。
///
/// 两种地址都先检查原始串，以拒绝可能被解析器修复或吞掉的形态。
/// `baseUrl` 后续会补 `/` 并拼接 `chat/completions`，`endpoint.url` 则直接用作目标。
fn http_url(value: &Value) -> Result<()> {
    let raw = value.as_str().ok_or_else(invalid_url)?;
    // 首尾 C0 与空格被裁掉、路径内空白被百分号编码,而原始串组合时保留它们。
    if raw.chars().any(|character| character <= '\u{20}') {
        return Err(invalid_url());
    }
    // `?` 和 `#` 即使后面没有内容，也会引入 query 或 fragment。
    if raw.contains(['?', '#']) || illegal_character(raw) || illegal_percent_escape(raw) {
        return Err(invalid_url());
    }
    let authority = raw_authority(raw).ok_or_else(invalid_url)?;
    // 没有 `//authority` 时解析器把第一段路径读成 host(`http:/example` 到
    // `example`);authority 里的 `@` 是 userinfo,`http://@h/` 的
    // `username`/`password` 都是空串,从解析结果看不出它存在。
    if authority.is_empty() || authority.contains('@') {
        return Err(invalid_url());
    }
    // 端口越界、非 IPv6 字面量与解析器拒绝的 host 只在这里可见;host 位置
    // 的非 ASCII 字符(IDN)解析成功,按合同保持可接受,不做字符集收敛。
    let url = url::Url::parse(raw).map_err(|_| invalid_url())?;
    if url.host_str().is_none_or(str::is_empty) || !matches!(url.scheme(), "http" | "https") {
        return Err(invalid_url());
    }
    Ok(())
}

/// RFC 3986 没有产生式、解析器却会修复或吞掉的字符。
///
/// 反斜杠在 http(s) 里被读成路径分隔符(`https://h\evil/v1` 到 host `h`、
/// path `/evil/v1`);DEL、C1 与 NBSP 被百分号编码;零宽字符 U+200B–U+200E 与
/// U+FEFF 在 host 位置被直接丢弃(`https://h\u{200b}x/v1` 到 host `hx`)。
/// 三种都让发出的地址不是声明的那个,修复后的结果也不再显示原因。
fn illegal_character(raw: &str) -> bool {
    raw.chars().any(|character| {
        matches!(
            character,
            '\\' | '\u{7f}'..='\u{9f}' | '\u{a0}' | '\u{200b}'..='\u{200e}' | '\u{feff}'
        )
    })
}

/// `%` 必须开一个两位十六进制的转义;其余形态被解析器当普通文本留在地址里,
/// 由接收方按自己的解释读取。
fn illegal_percent_escape(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] != b'%' {
            index += 1;
            continue;
        }
        let escape = bytes.get(index + 1..index + 3);
        if !escape.is_some_and(|pair| pair.iter().all(u8::is_ascii_hexdigit)) {
            return true;
        }
        index += 3;
    }
    false
}

/// 原始串里的 scheme 与显式 `//authority`,截到路径为止;没有这一段时返回
/// `None`。解析器会替缺失的 authority 补一个 host,所以判定必须在此之前。
fn raw_authority(raw: &str) -> Option<&str> {
    let (scheme, rest) = raw.split_once("://")?;
    let mut characters = scheme.chars();
    let shaped = characters
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic())
        && characters.all(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '+' | '-' | '.')
        });
    if !shaped {
        return None;
    }
    Some(rest.split(['/', '?', '#']).next().unwrap_or_default())
}

/// 声明期唯一的 URL 拒绝码;三语言同码。
fn invalid_url() -> Error {
    Error::new("invalid-provider-url", 400)
}

fn positive(value: &Value, code: &str) -> Result<()> {
    match config_integer(value).filter(|number| *number >= 1) {
        Some(_) => Ok(()),
        None => Err(Error::new(code, 400)),
    }
}

/// 声明期 JSON 整数:只接受 `as_u64` 语义的非负安全整数。
///
/// `8192.0` 与 `8192e0` 是浮点,不是整数。usage 回包不走这里——合同把
/// `1`、`1.0` 与 `1e0` 视为同一个整数,仍由 [`safe_integer`] 解读。
fn config_integer(value: &Value) -> Option<u64> {
    value.as_u64().filter(|number| *number <= SAFE_INTEGER)
}

/// 把 JSON 数值读成安全非负整数,供 usage 回包使用。
///
/// 小数部分为 0 的有限浮点与整数等价。声明期限额见 [`config_integer`]。
#[cfg(test)]
pub(crate) fn safe_integer(value: &Value) -> Option<u64> {
    value
        .as_u64()
        .filter(|number| *number <= SAFE_INTEGER)
        .or_else(|| {
            value
                .as_f64()
                .filter(|number| {
                    number.is_finite()
                        && *number >= 0.0
                        && number.fract() == 0.0
                        && *number <= SAFE_INTEGER as f64
                })
                .map(|number| number as u64)
        })
}

fn only_keys(value: &Value, allowed: &[&str], code: &str) -> Result<()> {
    if !value.is_object() || !has_only(value, allowed) {
        return Err(Error::new(code, 400));
    }
    Ok(())
}

fn has_only(value: &Value, allowed: &[&str]) -> bool {
    let keys: &Map<String, Value> = match value.as_object() {
        Some(keys) => keys,
        None => return false,
    };
    keys.keys().all(|key| allowed.contains(&key.as_str()))
}

/// Look up `(provider, model_entry)` in the validated provider catalog by `<providerId>/<modelId>`.
pub(crate) fn lookup_catalog_model<'a>(
    providers: &'a std::collections::BTreeMap<String, Value>,
    model_key: &str,
) -> Result<(&'a Value, &'a Value)> {
    let (provider_id, model_id) = split_model(model_key)?;
    let provider = providers
        .get(provider_id)
        .ok_or_else(|| Error::new("unknown-provider", 400).with_details(json!({"provider": provider_id})))?;
    let models = provider["models"]
        .as_array()
        .ok_or_else(|| Error::new("invalid-model", 400))?;
    let entry = models
        .iter()
        .find(|m| m["id"].as_str() == Some(model_id))
        .ok_or_else(|| Error::new("invalid-model", 400).with_details(json!({"model": model_key})))?;
    Ok((provider, entry))
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::{
        SAFE_INTEGER, config_integer, model_binding_hash, resolve_effective_provider, safe_integer,
        strip_model_transport_overrides, validate_provider,
    };

    #[test]
    fn model_binding_hash_normalizes_equivalent_settings() {
        let entry = json!({"id": "org/Text", "contextTokens": 8192, "maxOutputTokens": 512});
        let explicit_entry = json!({
            "maxOutputTokens": 512, "id": "org/Text", "wireModelId": "org/Text", "contextTokens": 8192,
        });
        let mut implicit = json!({
            "id": "prov", "baseUrl": "https://example.test/v1",
            "auth": {"scheme": "x-api-key", "credentialRef": "key"}, "models": [entry],
        });
        let mut explicit = json!({
            "id": "prov", "baseUrl": "https://example.test/v1",
            "type": "chat-completions", "outputLimitField": "max_completion_tokens",
            "endpoint": {"query": {}, "headers": {}},
            "auth": {"scheme": "x-api-key", "header": "X-Api-Key", "credentialRef": "key"},
            "models": [explicit_entry],
        });
        let model = "prov/org/Text";
        assert_eq!(
            model_binding_hash(model, &implicit, &entry),
            model_binding_hash(model, &explicit, &explicit_entry)
        );

        implicit["endpoint"] = json!({
            "query": {"region": "", "locale": "汉字"},
            "headers": {"X-Tenant": "A", "X-Region": "West"},
        });
        explicit["endpoint"] = json!({
            "headers": {"x-region": "West", "x-tenant": "A"},
            "query": {"locale": "汉字", "region": ""},
        });
        let hash = model_binding_hash(model, &implicit, &entry);
        assert_eq!(hash, model_binding_hash(model, &explicit, &explicit_entry));
        assert_eq!(
            hash,
            "558807ab4c0d095d02c1964a9de651fd519ba78791a4d21f1e27f3446772e275"
        );

        implicit["auth"]["header"] = json!("Api-Key");
        explicit["auth"]["header"] = json!("api-key");
        assert_eq!(
            model_binding_hash(model, &implicit, &entry),
            model_binding_hash(model, &explicit, &explicit_entry)
        );
    }

    #[test]
    fn model_binding_hash_changes_with_identity_and_effective_settings() {
        let entry = json!({
            "id": "org/Text", "wireModelId": "wire", "contextTokens": 8192,
            "maxOutputTokens": 512, "streamByteLimit": 1024,
        });
        let provider = json!({
            "id": "prov", "type": "chat-completions", "outputLimitField": "max_completion_tokens",
            "endpoint": {
                "url": "https://example.test/v1/chat/completions",
                "query": {"api-version": "1"}, "headers": {"X-Region": "West"},
            },
            "auth": {"scheme": "x-api-key", "header": "api-key", "credentialRef": "key"},
            "models": [entry],
        });
        let model = "prov/org/Text";
        let hash = model_binding_hash(model, &provider, &entry);
        for other_model in ["other/org/Text", "prov/org/text"] {
            assert_ne!(hash, model_binding_hash(other_model, &provider, &entry));
        }
        for (field, value) in [
            ("id", json!("org/Other")),
            ("wireModelId", json!("different-wire")),
            ("contextTokens", json!(16384)),
            ("maxOutputTokens", json!(1024)),
            ("streamByteLimit", json!(2048)),
        ] {
            let mut changed = entry.clone();
            changed[field] = value;
            assert_ne!(
                hash,
                model_binding_hash(model, &provider, &changed),
                "{field}"
            );
        }
        for (pointer, value) in [
            (
                "/endpoint/url",
                json!("https://example.test:443/v1/chat/completions"),
            ),
            ("/endpoint/query/api-version", json!("2")),
            ("/endpoint/headers/X-Region", json!("west")),
            ("/type", json!("other-protocol")),
            ("/outputLimitField", json!("max_tokens")),
            ("/auth/scheme", json!("other-scheme")),
            ("/auth/header", json!("different-api-key")),
            ("/auth/credentialRef", json!("different-key")),
        ] {
            let mut changed = provider.clone();
            *changed.pointer_mut(pointer).unwrap() = value;
            assert_ne!(
                hash,
                model_binding_hash(model, &changed, &entry),
                "{pointer}"
            );
        }

        let mut base = provider.clone();
        let url = base["endpoint"]
            .as_object_mut()
            .unwrap()
            .remove("url")
            .unwrap();
        base["baseUrl"] = url;
        assert_ne!(hash, model_binding_hash(model, &base, &entry));
    }

    #[test]
    fn model_binding_hash_ignores_other_entries_and_credential_values() {
        let entry = json!({
            "id": "text", "wireModelId": "shared-wire", "contextTokens": 8192, "maxOutputTokens": 512,
        });
        let provider = json!({
            "id": "prov", "baseUrl": "https://example.test/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [entry, {
                "id": "other", "wireModelId": "shared-wire", "contextTokens": 4096, "maxOutputTokens": 512,
            }],
        });
        let mut changed = provider.clone();
        changed["models"] = json!([{
            "id": "other", "wireModelId": "shared-wire", "contextTokens": 2048, "maxOutputTokens": 1024,
        }, entry]);
        changed["secret"] = json!("synthetic secret");
        changed["auth"]["secret"] = json!("synthetic auth secret");
        assert_eq!(
            model_binding_hash("prov/text", &provider, &entry),
            model_binding_hash("prov/text", &changed, &entry)
        );
    }

    #[test]
    fn model_binding_hash_handles_synthetic_values() {
        let provider = json!({"endpoint": true, "auth": {"scheme": "bearer", "header": "ignored"}});
        assert_eq!(
            model_binding_hash("prov/text", &provider, &Value::Null),
            model_binding_hash("prov/text", &Value::Null, &Value::Null)
        );
    }

    fn provider(field: &str, value: serde_json::Value) -> serde_json::Value {
        let mut model = serde_json::json!({
            "id": "text",
            "contextTokens": 8192,
            "maxOutputTokens": 512,
        });
        model[field] = value;
        serde_json::json!({
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://example.test/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [model],
        })
    }

    fn rejected(field: &str, raw: &str) -> String {
        let value = serde_json::from_str(raw).unwrap();
        validate_provider(&provider(field, value)).unwrap_err().code
    }

    #[test]
    fn model_integer_fields_reject_json_floats() {
        assert_eq!(rejected("maxOutputTokens", "8192.0"), "invalid-model");
        assert_eq!(rejected("contextTokens", "8192.0"), "invalid-model");
        assert_eq!(rejected("streamByteLimit", "1024.0"), "invalid-model");
        assert_eq!(rejected("maxOutputTokens", "8192e0"), "invalid-model");
    }

    #[test]
    fn model_integer_fields_accept_safe_json_integers_and_reject_unsafe() {
        let safe = SAFE_INTEGER.to_string();
        for raw in ["1", "8192", safe.as_str()] {
            let value = serde_json::from_str(raw).unwrap();
            let declared = validate_provider(&provider("maxOutputTokens", value)).unwrap();
            assert_eq!(
                declared["models"][0]["maxOutputTokens"],
                serde_json::from_str::<serde_json::Value>(raw).unwrap()
            );
        }
        assert_eq!(
            rejected("maxOutputTokens", &(SAFE_INTEGER + 1).to_string()),
            "invalid-model"
        );
        assert_eq!(rejected("maxOutputTokens", "0"), "invalid-model");
        assert_eq!(rejected("maxOutputTokens", "true"), "invalid-model");
        assert_eq!(rejected("maxOutputTokens", "1.5"), "invalid-model");
    }

    #[test]
    fn declaration_integer_includes_both_ends_and_usage_keeps_whole_floats() {
        let whole = serde_json::json!(8192.0);
        let exponent = serde_json::from_str("1e0").unwrap();
        assert_eq!(config_integer(&serde_json::json!(0)), Some(0));
        assert_eq!(
            config_integer(&serde_json::json!(SAFE_INTEGER)),
            Some(SAFE_INTEGER)
        );
        assert_eq!(config_integer(&whole), None);
        assert_eq!(config_integer(&serde_json::json!(SAFE_INTEGER + 1)), None);

        assert_eq!(safe_integer(&serde_json::json!(0)), Some(0));
        assert_eq!(safe_integer(&whole), Some(8192));
        assert_eq!(
            safe_integer(&serde_json::json!(SAFE_INTEGER)),
            Some(SAFE_INTEGER)
        );
        assert_eq!(safe_integer(&exponent), Some(1));
        assert_eq!(safe_integer(&serde_json::json!(1.5)), None);
        assert_eq!(safe_integer(&serde_json::json!(SAFE_INTEGER + 1)), None);
    }

    #[test]
    fn resolve_effective_provider_validates_strips_and_is_idempotent() {
        let multi = json!({
            "id": "router",
            "type": "chat-completions",
            "baseUrl": "https://gw.example.test/v1",
            "outputLimitField": "max_completion_tokens",
            "endpoint": {
                "query": {"env": "prod"},
                "headers": {"X-Shared": "base", "X-GW-Key": "base-tag"},
            },
            "auth": {"scheme": "bearer", "credentialRef": "cred-base"},
            "models": [
                {
                    "id": "chat-base",
                    "contextTokens": 32768,
                    "maxOutputTokens": 4096,
                },
                {
                    "id": "gpt-resp",
                    "wireModelId": "gpt-5",
                    "contextTokens": 128000,
                    "maxOutputTokens": 8192,
                    "type": "openai-responses",
                    "baseUrl": "https://resp.example.test/v1",
                    "auth": {"scheme": "bearer", "credentialRef": "cred-openai"},
                    "endpoint": {"headers": {"X-Resp": "1"}},
                },
                {
                    "id": "claude-msg",
                    "wireModelId": "claude-opus",
                    "contextTokens": 200000,
                    "maxOutputTokens": 8192,
                    "thinkingBudgets": {"high": 4096},
                    "type": "anthropic-messages",
                    "auth": {"scheme": "x-api-key", "header": "X-GW-Key", "credentialRef": "cred-anth"},
                    "endpoint": {
                        "url": "https://anth.example.test/v1/messages",
                        "headers": {},
                        "query": {},
                    },
                },
            ],
        });
        let validated = validate_provider(&multi).unwrap();
        let models = validated["models"].as_array().unwrap();
        for entry in models {
            let eff = resolve_effective_provider(&validated, entry);
            // Every resolved effective provider MUST pass validate_provider (sibling overrides stripped).
            assert!(validate_provider(&eff).is_ok(), "eff={eff}");
            // Logical provider id stays unchanged.
            assert_eq!(eff["id"], json!("router"));
            // Idempotency against both raw and stripped entries.
            assert_eq!(resolve_effective_provider(&eff, entry), eff);
            let stripped = strip_model_transport_overrides(entry);
            assert_eq!(resolve_effective_provider(&eff, &stripped), eff);
            // Every model entry inside eff.models has zero transport override keys.
            for m in eff["models"].as_array().unwrap() {
                for key in ["type", "auth", "baseUrl", "endpoint", "outputLimitField"] {
                    assert!(m.get(key).is_none(), "leaked {key} on {m}");
                }
            }
        }

        // Cross-protocol type override resets incompatible provider outputLimitField.
        let eff_resp = resolve_effective_provider(&validated, &models[1]);
        assert_eq!(eff_resp["type"], json!("openai-responses"));
        assert!(eff_resp.get("outputLimitField").is_none());
        assert_eq!(eff_resp["baseUrl"], json!("https://resp.example.test/v1"));
        assert_eq!(eff_resp["endpoint"]["query"], json!({"env": "prod"}));
        assert_eq!(eff_resp["endpoint"]["headers"], json!({"X-Resp": "1"}));

        let eff_anth = resolve_effective_provider(&validated, &models[2]);
        assert_eq!(eff_anth["type"], json!("anthropic-messages"));
        assert!(eff_anth.get("outputLimitField").is_none());
        assert!(eff_anth.get("baseUrl").is_none());
        assert_eq!(
            eff_anth["endpoint"]["url"],
            json!("https://anth.example.test/v1/messages")
        );
        assert_eq!(eff_anth["endpoint"]["headers"], json!({}));
        assert_eq!(eff_anth["endpoint"]["query"], json!({}));
        assert_eq!(eff_anth["models"][2]["thinkingBudgets"]["high"], json!(4096));

        // Inherited vs identical inline overrides produce identical model_binding_hash.
        let inline_resp_prov = json!({
            "id": "router",
            "type": "openai-responses",
            "baseUrl": "https://resp.example.test/v1",
            "endpoint": {"query": {"env": "prod"}, "headers": {"x-resp": "1"}},
            "auth": {"scheme": "bearer", "credentialRef": "cred-openai"},
            "models": [{
                "id": "gpt-resp",
                "wireModelId": "gpt-5",
                "contextTokens": 128000,
                "maxOutputTokens": 8192,
            }],
        });
        assert_eq!(
            model_binding_hash("router/gpt-resp", &validated, &models[1]),
            model_binding_hash("router/gpt-resp", &inline_resp_prov, &inline_resp_prov["models"][0])
        );
    }

    #[test]
    fn model_overrides_validation_order_nulls_and_cross_level_rules() {
        // Explicit null rejections on every override key and endpoint subfield.
        assert_eq!(rejected("type", "null"), "unsupported-provider");
        assert_eq!(rejected("auth", "null"), "invalid-auth");
        assert_eq!(rejected("baseUrl", "null"), "invalid-provider-url");
        assert_eq!(rejected("endpoint", "null"), "invalid-endpoint");
        assert_eq!(rejected("outputLimitField", "null"), "invalid-output-limit-field");
        assert_eq!(rejected("endpoint", r#"{"url": null}"#), "invalid-provider-url");
        assert_eq!(rejected("endpoint", r#"{"query": null}"#), "invalid-endpoint");
        assert_eq!(rejected("endpoint", r#"{"headers": null}"#), "invalid-endpoint");

        // Empty endpoint `{}` is valid and inherits provider defaults.
        let ok_empty = validate_provider(&provider("endpoint", json!({}))).unwrap();
        let eff = resolve_effective_provider(&ok_empty, &ok_empty["models"][0]);
        assert_eq!(eff["baseUrl"], json!("https://example.test/v1"));
        assert!(eff.get("endpoint").is_none());

        // Single-level simultaneous baseUrl + endpoint.url rejected.
        let mut both_urls = provider("baseUrl", json!("https://a.test/v1"));
        both_urls["models"][0]["endpoint"] = json!({"url": "https://b.test/v1/chat"});
        assert_eq!(
            validate_provider(&both_urls).unwrap_err().code,
            "invalid-provider-url"
        );

        // Cross-level auth.header conflict rejected; overriding auth to bearer accepts provider.auth.header in headers.
        let conflict_inherit_headers = json!({
            "id": "prov",
            "baseUrl": "https://example.test/v1",
            "endpoint": {"headers": {"x-gw-auth": "v"}},
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{
                "id": "m",
                "contextTokens": 8192,
                "maxOutputTokens": 512,
                "auth": {"scheme": "x-api-key", "header": "X-GW-Auth", "credentialRef": "k2"},
            }],
        });
        assert_eq!(
            validate_provider(&conflict_inherit_headers).unwrap_err().code,
            "invalid-endpoint"
        );

        let override_to_bearer_ok = json!({
            "id": "prov",
            "baseUrl": "https://example.test/v1",
            "auth": {"scheme": "x-api-key", "header": "X-GW-Key", "credentialRef": "k1"},
            "models": [{
                "id": "m",
                "contextTokens": 8192,
                "maxOutputTokens": 512,
                "auth": {"scheme": "bearer", "credentialRef": "k2"},
                "endpoint": {"headers": {"X-GW-Key": "tag"}},
            }],
        });
        assert!(validate_provider(&override_to_bearer_ok).is_ok());

        // Entry baseUrl clears inherited provider.endpoint.url while preserving inherited query/headers.
        let base_replaces_url = json!({
            "id": "prov",
            "endpoint": {
                "url": "https://old.test/v1/chat/completions",
                "query": {"v": "1"},
                "headers": {"X-Org": "acme"},
            },
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{
                "id": "m",
                "contextTokens": 8192,
                "maxOutputTokens": 512,
                "baseUrl": "https://new.test/v1",
            }],
        });
        let v = validate_provider(&base_replaces_url).unwrap();
        let eff = resolve_effective_provider(&v, &v["models"][0]);
        assert_eq!(eff["baseUrl"], json!("https://new.test/v1"));
        assert!(eff["endpoint"].get("url").is_none());
        assert_eq!(eff["endpoint"]["query"], json!({"v": "1"}));
        assert_eq!(eff["endpoint"]["headers"], json!({"X-Org": "acme"}));
        assert!(validate_provider(&eff).is_ok());

        // Reverse cross-protocol outputLimitField reset (openai-responses -> chat-completions)
        // and implicit provider type inheritance + explicit chat-completions override.
        let resp_to_chat = validate_provider(&json!({
            "id": "prov",
            "type": "openai-responses",
            "outputLimitField": "max_output_tokens",
            "baseUrl": "https://example.test/v1",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{
                "id": "m",
                "contextTokens": 8192,
                "maxOutputTokens": 512,
                "type": "chat-completions",
            }],
        }))
        .unwrap();
        let eff_rc = resolve_effective_provider(&resp_to_chat, &resp_to_chat["models"][0]);
        assert_eq!(eff_rc["type"], json!("chat-completions"));
        assert!(eff_rc.get("outputLimitField").is_none());
        assert!(validate_provider(&eff_rc).is_ok());

        let implicit_same_type = validate_provider(&json!({
            "id": "prov",
            "outputLimitField": "max_tokens",
            "baseUrl": "https://example.test/v1",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [
                {
                    "id": "inherit-lf",
                    "contextTokens": 8192,
                    "maxOutputTokens": 512,
                    "type": "chat-completions",
                },
                {
                    "id": "override-lf",
                    "contextTokens": 8192,
                    "maxOutputTokens": 512,
                    "outputLimitField": "max_completion_tokens",
                },
            ],
        }))
        .unwrap();
        let eff_inh = resolve_effective_provider(&implicit_same_type, &implicit_same_type["models"][0]);
        assert_eq!(eff_inh["outputLimitField"], json!("max_tokens"));
        let eff_ovr = resolve_effective_provider(&implicit_same_type, &implicit_same_type["models"][1]);
        assert_eq!(eff_ovr["outputLimitField"], json!("max_completion_tokens"));

        // Exact validation order between steps 1, 3, 4, 5, 6, 7, 8, 9.
        let bad_order = |patch: Value| {
            let mut p = json!({
                "id": "prov",
                "baseUrl": "https://example.test/v1",
                "endpoint": {"headers": {"x-gw-auth": "v"}},
                "auth": {"scheme": "bearer", "credentialRef": "k"},
                "models": [{
                    "id": "m",
                    "contextTokens": 8192,
                    "maxOutputTokens": 512,
                }],
            });
            for (k, v) in patch.as_object().unwrap() {
                p["models"][0][k] = v.clone();
            }
            validate_provider(&p).unwrap_err().code
        };
        assert_eq!(
            bad_order(json!({"unknown": 1, "type": "bad"})),
            "invalid-model"
        );
        assert_eq!(
            bad_order(json!({"type": "bad", "auth": null})),
            "unsupported-provider"
        );
        assert_eq!(
            bad_order(json!({"auth": null, "endpoint": {"bad": 1}})),
            "invalid-auth"
        );
        assert_eq!(
            bad_order(json!({"endpoint": {"bad": 1}, "baseUrl": "ftp://bad"})),
            "invalid-endpoint"
        );
        assert_eq!(
            bad_order(json!({"baseUrl": "ftp://bad", "endpoint": {"headers": {"Authorization": "x"}}})),
            "invalid-provider-url"
        );
        assert_eq!(
            bad_order(json!({"endpoint": {"headers": {"Authorization": "x"}}, "outputLimitField": "bad"})),
            "invalid-endpoint"
        );
        assert_eq!(
            bad_order(json!({
                "auth": {"scheme": "x-api-key", "header": "X-GW-Auth", "credentialRef": "k2"},
                "outputLimitField": "bad",
            })),
            "invalid-output-limit-field"
        );
    }
}
