//! provider 声明校验与 `provider/model` 目录身份。
//!
//! provider 是宿主提供的 JSON 声明:这里只校验形状与取值并返回独立副本,
//! 不解析凭证、不缓存连接。

use serde_json::{Map, Value};

use crate::errors::{Error, Result};

const PROVIDER_KEYS: [&str; 6] = [
    "id",
    "type",
    "baseUrl",
    "auth",
    "models",
    "outputLimitField",
];
const AUTH_KEYS: [&str; 2] = ["scheme", "credentialRef"];
const MODEL_KEYS: [&str; 5] = [
    "id",
    "wireModelId",
    "contextTokens",
    "maxOutputTokens",
    "streamByteLimit",
];
/// `streamByteLimit` 只替换传输上限,不得超过合同里的 64 MiB。
const MAX_STREAM_BYTES: u64 = 64 * 1024 * 1024;
const SCHEMES: [&str; 2] = ["bearer", "x-api-key"];
const LIMIT_FIELDS: [&str; 2] = ["max_tokens", "max_completion_tokens"];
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
    if kind != "chat-completions" {
        return Err(Error::new("unsupported-provider", 400));
    }
    http_url(&provider["baseUrl"])?;
    validate_auth(&provider["auth"])?;
    let limit_field = provider
        .get("outputLimitField")
        .and_then(Value::as_str)
        .unwrap_or("max_completion_tokens");
    if !LIMIT_FIELDS.contains(&limit_field) {
        return Err(Error::new("invalid-output-limit-field", 400));
    }
    validate_models(&provider["models"])?;
    Ok(provider.clone())
}

fn validate_auth(auth: &Value) -> Result<()> {
    if !AUTH_KEYS.iter().all(|key| auth.get(key).is_some()) || !has_only(auth, &AUTH_KEYS) {
        return Err(Error::new("invalid-auth", 400));
    }
    if !SCHEMES.contains(&auth["scheme"].as_str().unwrap_or_default()) {
        return Err(Error::new("invalid-auth", 400));
    }
    if auth["credentialRef"].as_str().is_none_or(str::is_empty) {
        return Err(Error::new("invalid-auth", 400));
    }
    Ok(())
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
    }
    Ok(())
}

/// 只接受形如 `http(s)://host[:port]/path` 的地址:无用户信息、查询与片段。
///
/// 协议层把 `chat/completions` 解析到**原始串**(补 `/` 后再解析,见
/// [llm/chat_completions.rs](../llm/chat_completions.rs)),而解析器会修复或吞掉
/// 其中一部分形态,因此判定落在原始串上;解析只判定原始串看不出的部分。
fn http_url(value: &Value) -> Result<()> {
    let raw = value.as_str().ok_or_else(invalid_url)?;
    // 首尾 C0 与空格被裁掉、路径内空白被百分号编码,而原始串组合时保留它们。
    if raw.chars().any(|character| character <= '\u{20}') {
        return Err(invalid_url());
    }
    // `https://h/v1?` 解析后丢掉声明的路径;任何 `?`/`#` 都开一个 query 或
    // fragment,空的也不例外,所以解析结果里没有留得下的 query 可供判定。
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

#[cfg(test)]
mod tests {
    use super::{SAFE_INTEGER, config_integer, safe_integer, validate_provider};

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
