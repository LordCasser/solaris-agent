//! Lightweight JSON Schema validation for tool arguments, submit_turn_output, and sideband outputSchema.

use serde_json::Value;

#[derive(Clone, Debug)]
pub(crate) struct SchemaViolation {
    pub field: String,
    pub message: String,
}

fn matches_type(declared: &str, value: &Value) -> bool {
    match declared {
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
        "number" => value.is_number(),
        "boolean" => value.is_boolean(),
        "null" => value.is_null(),
        _ => true,
    }
}

pub(crate) fn argument_violation(
    schema: &Value,
    value: &Value,
    path: &str,
) -> Option<SchemaViolation> {
    let obj = schema.as_object()?;

    if let Some(any_of) = obj.get("anyOf").and_then(Value::as_array) {
        if any_of
            .iter()
            .any(|sub| argument_violation(sub, value, path).is_none())
        {
            return None;
        }
        return Some(SchemaViolation {
            field: path.to_owned(),
            message: "does not match anyOf schema".to_owned(),
        });
    }

    if let Some(one_of) = obj.get("oneOf").and_then(Value::as_array) {
        let count = one_of
            .iter()
            .filter(|sub| argument_violation(sub, value, path).is_none())
            .count();
        if count == 1 {
            return None;
        }
        return Some(SchemaViolation {
            field: path.to_owned(),
            message: "does not match oneOf schema".to_owned(),
        });
    }

    if let Some(declared) = obj.get("type") {
        if let Some(t) = declared.as_str() {
            if !matches_type(t, value) {
                return Some(SchemaViolation {
                    field: path.to_owned(),
                    message: format!("expected {t}"),
                });
            }
        } else if let Some(list) = declared.as_array() {
            if !list
                .iter()
                .filter_map(Value::as_str)
                .any(|t| matches_type(t, value))
            {
                return Some(SchemaViolation {
                    field: path.to_owned(),
                    message: "unexpected value type".to_owned(),
                });
            }
        }
    }

    if let Some(en) = obj.get("enum").and_then(Value::as_array)
        && !en.contains(value)
    {
        return Some(SchemaViolation {
            field: path.to_owned(),
            message: "value not in enum".to_owned(),
        });
    }

    if let Some(s) = value.as_str() {
        let len = s.chars().count();
        if let Some(min_l) = obj.get("minLength").and_then(Value::as_u64)
            && (len as u64) < min_l
        {
            return Some(SchemaViolation {
                field: path.to_owned(),
                message: format!("string shorter than minLength {min_l}"),
            });
        }
        if let Some(max_l) = obj.get("maxLength").and_then(Value::as_u64)
            && (len as u64) > max_l
        {
            return Some(SchemaViolation {
                field: path.to_owned(),
                message: format!("string exceeds maxLength {max_l}"),
            });
        }
    }

    if let Some(num) = value.as_f64() {
        if let Some(min_v) = obj.get("minimum").and_then(Value::as_f64)
            && num < min_v
        {
            return Some(SchemaViolation {
                field: path.to_owned(),
                message: format!("value below minimum {min_v}"),
            });
        }
        if let Some(max_v) = obj.get("maximum").and_then(Value::as_f64)
            && num > max_v
        {
            return Some(SchemaViolation {
                field: path.to_owned(),
                message: format!("value above maximum {max_v}"),
            });
        }
    }

    if let Some(map) = value.as_object() {
        if let Some(req) = obj.get("required").and_then(Value::as_array) {
            for r in req.iter().filter_map(Value::as_str) {
                if !map.contains_key(r) {
                    return Some(SchemaViolation {
                        field: format!("{path}.{r}"),
                        message: "missing required property".to_owned(),
                    });
                }
            }
        }
        let props = obj.get("properties").and_then(Value::as_object);
        let addl = obj.get("additionalProperties");
        for (k, v) in map {
            let child_path = format!("{path}.{k}");
            if let Some(sub) = props.and_then(|p| p.get(k)) {
                if let Some(err) = argument_violation(sub, v, &child_path) {
                    return Some(err);
                }
            } else if addl == Some(&Value::Bool(false)) {
                return Some(SchemaViolation {
                    field: child_path,
                    message: "unexpected additional property".to_owned(),
                });
            } else if let Some(addl_schema) = addl.filter(|a| a.is_object())
                && let Some(err) = argument_violation(addl_schema, v, &child_path)
            {
                return Some(err);
            }
        }
    }

    if let Some(arr) = value.as_array() {
        if let Some(min_i) = obj.get("minItems").and_then(Value::as_u64)
            && (arr.len() as u64) < min_i
        {
            return Some(SchemaViolation {
                field: path.to_owned(),
                message: format!("array shorter than minItems {min_i}"),
            });
        }
        if let Some(max_i) = obj.get("maxItems").and_then(Value::as_u64)
            && (arr.len() as u64) > max_i
        {
            return Some(SchemaViolation {
                field: path.to_owned(),
                message: format!("array exceeds maxItems {max_i}"),
            });
        }
        if let Some(items_schema) = obj.get("items").filter(|i| i.is_object()) {
            for (idx, item) in arr.iter().enumerate() {
                if let Some(err) = argument_violation(items_schema, item, &format!("{path}[{idx}]"))
                {
                    return Some(err);
                }
            }
        }
    }

    None
}
