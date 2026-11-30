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
const MODEL_KEYS: [&str; 8] = [
    "id",
    "wireModelId",
    "contextTokens",
    "maxOutputTokens",
    "streamByteLimit",
    "reasoningEfforts",
    "inputModalities",
    "thinkingBudgets",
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

/// Optional ordinary-tool batch concurrency must remain an exact positive JSON integer.
pub(crate) fn valid_max_concurrent_tools(limit: Option<u64>) -> bool {
    limit.is_none_or(|value| (1..=SAFE_INTEGER).contains(&value))
}

/// 把 `provider/model` 拆成两个非空部分。
pub(crate) fn split_model(model: &str) -> Result<(&str, &str)> {
    match model.split_once('/') {
        Some((provider, id)) if !provider.is_empty() && !id.is_empty() => Ok((provider, id)),
        _ => Err(Error::new("invalid-model", 400)),
    }
}

/// 从已解析的完整 key、目录项和接入配置计算冻结请求的绑定指纹。
pub(crate) fn model_binding_hash(model: &str, provider: &Value, entry: &Value) -> String {
    let mut selected_entry = entry.clone();
    if let (Some(fields), Some(id)) = (selected_entry.as_object_mut(), entry["id"].as_str()) {
        fields.entry("wireModelId").or_insert_with(|| json!(id));
    }

    let endpoint = &provider["endpoint"];
    let address = match endpoint["url"].as_str() {
        Some(url) => json!({"url": url}),
        None => json!({"baseUrl": provider["baseUrl"].as_str()}),
    };
    let empty_query = Map::new();
    let query = endpoint["query"].as_object().unwrap_or(&empty_query);
    let headers: BTreeMap<_, _> = endpoint["headers"]
        .as_object()
        .into_iter()
        .flatten()
        .map(|(name, value)| (name.to_ascii_lowercase(), value))
        .collect();
    let auth = &provider["auth"];
    let scheme = auth["scheme"].as_str().unwrap_or("bearer");
    let header = if scheme == "bearer" {
        "authorization".to_owned()
    } else {
        auth["header"]
            .as_str()
            .unwrap_or("x-api-key")
            .to_ascii_lowercase()
    };

    let kind = provider["type"].as_str().unwrap_or("chat-completions");
    let default_limit_field = match kind {
        "openai-responses" => "max_output_tokens",
        "anthropic-messages" => "max_tokens",
        _ => "max_completion_tokens",
    };
    let mut descriptor = json!({
        "model": model,
        "entry": selected_entry,
        "address": address,
        "query": query,
        "headers": headers,
        "type": kind,
        "outputLimitField": provider["outputLimitField"].as_str().unwrap_or(default_limit_field),
        "auth": {"scheme": scheme, "header": header, "credentialRef": auth["credentialRef"].as_str()},
    });
    // 下游 crate 可以统一启用 serde_json 的 preserve_order 特性。
    descriptor.sort_all_objects();
    format!("{:x}", Sha256::digest(descriptor.to_string().as_bytes()))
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
        let valid_lf = match kind {
            "chat-completions" => CHAT_LIMIT_FIELDS.contains(&lf),
            "openai-responses" => lf == "max_output_tokens",
            "anthropic-messages" => lf == "max_tokens",
            _ => false,
        };
        if !valid_lf {
            return Err(Error::new("invalid-output-limit-field", 400));
        }
    }
    validate_models(&provider["models"])?;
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

fn validate_models(models: &Value) -> Result<()> {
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
        SAFE_INTEGER, config_integer, model_binding_hash, safe_integer, validate_provider,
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
}
