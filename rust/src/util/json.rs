//! Key-order-independent canonical JSON serialization for deterministic hashing and digests.
//!
//! Never assumes `serde_json::Map` is backed by a sorted `BTreeMap`: downstream Cargo workspaces
//! can unify `serde_json/preserve_order` (`IndexMap`), which would otherwise make
//! `serde_json::to_string(&value)` depend on map insertion order.

use serde_json::Value;

fn write_canonical_json(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Null => out.extend_from_slice(b"null"),
        Value::Bool(true) => out.extend_from_slice(b"true"),
        Value::Bool(false) => out.extend_from_slice(b"false"),
        Value::Number(n) => {
            let _ = serde_json::to_writer(&mut *out, n);
        }
        Value::String(s) => {
            let _ = serde_json::to_writer(&mut *out, s);
        }
        Value::Array(items) => {
            out.push(b'[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(b',');
                }
                write_canonical_json(item, out);
            }
            out.push(b']');
        }
        Value::Object(map) => {
            out.push(b'{');
            let mut entries: Vec<(&str, &Value)> =
                map.iter().map(|(k, v)| (k.as_str(), v)).collect();
            entries.sort_unstable_by(|a, b| a.0.cmp(b.0));
            for (idx, (k, v)) in entries.into_iter().enumerate() {
                if idx > 0 {
                    out.push(b',');
                }
                let _ = serde_json::to_writer(&mut *out, k);
                out.push(b':');
                write_canonical_json(v, out);
            }
            out.push(b'}');
        }
    }
}

/// Serialize `value` as compact canonical UTF-8 JSON bytes with all nested object keys sorted
/// in lexicographical UTF-8 byte order (matching `BTreeMap<String, Value>` regardless of
/// whether `serde_json/preserve_order` is enabled via Cargo feature unification).
pub(crate) fn canonical_json_bytes(value: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    write_canonical_json(value, &mut out);
    out
}

/// Serialize `value` as a compact canonical JSON string with all nested object keys sorted.
#[cfg(test)]
pub(crate) fn canonical_json_string(value: &Value) -> String {
    String::from_utf8(canonical_json_bytes(value)).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Map, json};

    #[test]
    fn canonical_json_sorts_nested_objects_regardless_of_insertion_order() {
        let mut inner_a = Map::new();
        inner_a.insert("z".into(), json!(1));
        inner_a.insert("a".into(), json!("hi\n\"there\""));

        let mut inner_b = Map::new();
        inner_b.insert("a".into(), json!("hi\n\"there\""));
        inner_b.insert("z".into(), json!(1));

        let mut outer_a = Map::new();
        outer_a.insert("turnId".into(), json!("t1"));
        outer_a.insert("blocks".into(), json!([Value::Object(inner_a), null, true, false, -42, 3.5]));
        outer_a.insert("content".into(), json!("ok"));
        outer_a.insert("index".into(), json!(1));

        let mut outer_b = Map::new();
        outer_b.insert("index".into(), json!(1));
        outer_b.insert("content".into(), json!("ok"));
        outer_b.insert("turnId".into(), json!("t1"));
        outer_b.insert("blocks".into(), json!([Value::Object(inner_b), null, true, false, -42, 3.5]));

        let ca = canonical_json_string(&Value::Object(outer_a));
        let cb = canonical_json_string(&Value::Object(outer_b));
        assert_eq!(ca, cb);
        assert_eq!(
            ca,
            r#"{"blocks":[{"a":"hi\n\"there\"","z":1},null,true,false,-42,3.5],"content":"ok","index":1,"turnId":"t1"}"#
        );
    }

    #[test]
    fn canonical_json_matches_sorted_serde_json_primitives() {
        for v in [
            json!(null),
            json!(true),
            json!(false),
            json!(0),
            json!(-1234567890123456789i64),
            json!(1.25),
            json!("ascii + 中文 + \u{0007}\t\r\n\\\""),
            json!([]),
            json!({}),
        ] {
            assert_eq!(
                canonical_json_string(&v),
                serde_json::to_string(&v).unwrap()
            );
        }
    }
}
