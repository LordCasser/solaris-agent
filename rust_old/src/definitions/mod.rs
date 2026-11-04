pub(crate) mod channels;
pub(crate) mod providers;
pub(crate) mod tools;

use crate::error::{Error, Result};
use serde_json::{Map, Value};

pub(crate) fn invalid(code: &str) -> Error {
    Error::new(code, 400)
}
pub(crate) fn object<'a>(value: &'a Value, code: &str) -> Result<&'a Map<String, Value>> {
    value.as_object().ok_or_else(|| invalid(code))
}
pub(crate) fn string<'a>(value: &'a Value, key: &str, code: &str) -> Result<&'a str> {
    value
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| invalid(code))
}

pub(crate) fn keys(value: &Value, allowed: &[&str], code: &str) -> Result<()> {
    if object(value, code)?
        .keys()
        .any(|key| !allowed.contains(&key.as_str()))
    {
        return Err(invalid("unsupported-configuration"));
    }
    Ok(())
}

pub fn identifier(value: &str, request: bool) -> Result<()> {
    let valid = if request {
        !value.is_empty()
            && value.len() <= 128
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
            && value != "."
            && value != ".."
    } else {
        !value.is_empty()
            && value.len() <= 64
            && value.as_bytes()[0].is_ascii_alphanumeric()
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
    };
    if valid {
        Ok(())
    } else {
        Err(invalid(if request {
            "invalid-request-id"
        } else {
            "invalid-channel-id"
        }))
    }
}

pub fn session_id(value: &str) -> Result<()> {
    let valid = value.len() == 36
        && value.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_digit() || (b'a'..=b'f').contains(&b),
        });
    if valid {
        Ok(())
    } else {
        Err(invalid("invalid-session-id"))
    }
}

pub fn positive(value: u64) -> Result<()> {
    if value == 0 || value > 9_007_199_254_740_991 {
        Err(invalid("invalid-limit"))
    } else {
        Ok(())
    }
}

pub(crate) fn nonnegative(value: &Value) -> bool {
    safe_integer(value).is_some()
}

pub(crate) fn safe_integer(value: &Value) -> Option<u64> {
    value
        .as_u64()
        .filter(|n| *n <= 9_007_199_254_740_991)
        .or_else(|| {
            value
                .as_f64()
                .filter(|n| {
                    n.is_finite() && *n >= 0.0 && n.fract() == 0.0 && *n <= 9_007_199_254_740_991.0
                })
                .map(|n| n as u64)
        })
}
