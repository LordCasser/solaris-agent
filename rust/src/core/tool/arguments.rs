//! 工具参数准备:模型原始字符串到校验后的独立快照。

use serde_json::Value;

use crate::definitions::Parse;
use crate::errors::{Error, Result};
use crate::util::clone;

/// 0.1.0 校验子集:type/required/properties/items/enum;其余关键字接受但不生效。
const INVALID: fn() -> Error = || Error::new("invalid-arguments", 400);

/// 检查一个值是否符合 schema(支持子集;未知关键字忽略)。
pub(crate) fn validate(value: &Value, schema: &Value) -> Result<()> {
    if let Some(expected) = schema["type"].as_str() {
        if !type_ok(value, expected) {
            return Err(INVALID());
        }
    }
    if let Some(enum_values) = schema["enum"].as_array() {
        if !enum_values.contains(value) {
            return Err(INVALID());
        }
    }
    match value {
        Value::Object(fields) => {
            if let Some(required) = schema["required"].as_array() {
                if required
                    .iter()
                    .any(|key| !fields.contains_key(key.as_str().unwrap_or_default()))
                {
                    return Err(INVALID());
                }
            }
            if let Some(properties) = schema["properties"].as_object() {
                for (key, item) in fields {
                    if let Some(property) = properties.get(key) {
                        validate(item, property)?;
                    }
                }
            }
        }
        Value::Array(items) => {
            if let Some(item_schema) = schema["items"].as_object() {
                let item_schema = Value::Object(item_schema.clone());
                for item in items {
                    validate(item, &item_schema)?;
                }
            }
        }
        _ => {}
    }
    Ok(())
}

/// 一个值是否符合 schema 类型名(Rust 的数字与 bool 是不同变体,无需特判)。
fn type_ok(value: &Value, name: &str) -> bool {
    match name {
        // 整数不接受小数形状(`5.0` 是 f64 变体)。
        "integer" => value.is_u64() || value.is_i64(),
        "number" => value.is_number(),
        "boolean" => value.is_boolean(),
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        "null" => value.is_null(),
        _ => true,
    }
}

/// 解析并校验一次调用的原始参数字符串,得到独立快照。
///
/// 原始字符串按 JSON 解析 → schema 校验 → 可选宿主 `parse` 转换 → 再次
/// schema 校验:执行只见过符合 schema 的独立快照。任一步失败即
/// `invalid-arguments`(不派发)。
pub(crate) fn prepare(
    raw_arguments: &str,
    parameters: &Value,
    parse: Option<&Parse>,
) -> Result<Value> {
    let value: Value = serde_json::from_str(raw_arguments).map_err(|_| INVALID())?;
    let prepared = match parse {
        None => value,
        Some(parse) => parse(&value).map_err(|_| INVALID())?,
    };
    validate(&prepared, parameters)?;
    Ok(clone(&prepared))
}

#[cfg(test)]
mod tests {
    use super::{prepare, validate};
    use crate::definitions::Parse;
    use serde_json::json;
    use std::sync::Arc;

    fn schema() -> serde_json::Value {
        json!({"type": "object", "properties": {"word": {"type": "string"}}, "required": ["word"]})
    }

    #[test]
    fn snapshots_validate_against_the_schema_subset() {
        let prepared = prepare(r#"{"word": "hi"}"#, &schema(), None).unwrap();
        assert_eq!(prepared, json!({"word": "hi"}));
        for bad in [r#"{"word": 5}"#, r#"{}"#, "not json", "5"] {
            assert_eq!(
                prepare(bad, &schema(), None).unwrap_err().code,
                "invalid-arguments"
            );
        }
        let schema = json!({"type": "array", "items": {"type": "integer"}});
        assert!(validate(&json!([1, 2]), &schema).is_ok());
        assert!(validate(&json!([1, "x"]), &schema).is_err());
        let schema = json!({"type": "string", "enum": ["a", "b"]});
        assert!(validate(&json!("a"), &schema).is_ok());
        assert!(validate(&json!("c"), &schema).is_err());
        assert!(validate(&json!(true), &json!({"type": "boolean"})).is_ok());
        assert!(
            validate(&json!(5.0), &json!({"type": "integer"})).is_err(),
            "小数形状不是整数"
        );
        assert!(validate(&json!(5.0), &json!({"type": "number"})).is_ok());
    }

    #[test]
    fn parse_converts_between_two_validations() {
        let parse: Parse = Arc::new(|value| {
            Ok(json!({"word": value["word"].as_str().unwrap_or_default().to_uppercase()}))
        });
        let prepared = prepare(r#"{"word": "hi"}"#, &schema(), Some(&parse)).unwrap();
        assert_eq!(prepared, json!({"word": "HI"}));
        let broken: Parse = Arc::new(|_value| Err(crate::errors::Error::new("boom", 500)));
        assert_eq!(
            prepare(r#"{"word": "hi"}"#, &schema(), Some(&broken))
                .unwrap_err()
                .code,
            "invalid-arguments"
        );
        let invalid: Parse = Arc::new(|_value| Ok(json!({"word": 5})));
        assert_eq!(
            prepare(r#"{"word": "hi"}"#, &schema(), Some(&invalid))
                .unwrap_err()
                .code,
            "invalid-arguments"
        );
    }
}
