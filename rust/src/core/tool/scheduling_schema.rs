//! Zero-copy schema passthrough under unified single-mode async tool scheduling (Layer 2).

use serde_json::Value;

pub(crate) fn project_scheduling_schema(schema: &Value) -> Value {
    schema.clone()
}
