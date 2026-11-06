//! 证据的模型可见投影:有界文本,绝不是新证据。

use serde_json::Value;

use super::evidence;
use crate::definitions::ToolDefinition;
use crate::errors::{Error, Result};
use crate::util::clone;

/// 模型可见文本的 UTF-8 字节上限。
pub(crate) const PROJECTION_LIMIT: usize = 8192;

/// 把一段文本压到字节上限内;截断时附上标记(artifact 证据附引用)。
///
/// 切点回退到完整的 UTF-8 字符边界,不产生替换字符。
pub(crate) fn bound_text(text: &str, artifact_ref: Option<&str>) -> String {
    let marker = match artifact_ref {
        None => "\n[truncated]".to_owned(),
        Some(reference) => format!("\n[truncated; artifactRef={reference}]"),
    };
    let data = text.as_bytes();
    if data.len() <= PROJECTION_LIMIT {
        return text.to_owned();
    }
    let room = PROJECTION_LIMIT
        .saturating_sub(marker.len())
        .min(data.len());
    let cut = &data[..room];
    match std::str::from_utf8(cut) {
        // 切点恰好在字符边界上。
        Ok(text) => format!("{text}{marker}"),
        // 切点落在字符中间:回退到最长的完整前缀。
        Err(error) => format!("{}{marker}", &text[..error.valid_up_to()]),
    }
}

/// 从证据副本派生模型可见文本。
///
/// 有 `to_model` 用其返回文本;否则字符串原样、其余取 JSON 文本。投影只
/// 影响本轮可见,不改已保存证据;`to_model` 失败即 `invalid-tool-projection`。
/// 内联证据的投影超出上限时,先把同一值物化为 artifact:截断标记携带模型
/// 实际可读回的引用,而不是一个死标记。
pub(crate) fn project(
    evidence_record: &Value,
    definition: Option<&ToolDefinition>,
    directory: &std::path::Path,
) -> Result<String> {
    project_with(evidence_record, definition, directory, |value| {
        evidence::materialize(value, directory)
    })
}

/// Investigation projection rechecks its captured qualification after the host callback.
pub(crate) fn project_qualified(
    session: &crate::session::Session,
    qualification: Option<&dyn crate::core::execution::qualification::Qualification>,
    evidence_record: &Value,
    definition: Option<&ToolDefinition>,
    directory: &std::path::Path,
) -> Result<String> {
    use crate::core::execution::qualification;
    qualification::check(session, qualification)?;
    let text = project_with(evidence_record, definition, directory, |value| {
        qualification::qualified(session, qualification, |_| {
            evidence::materialize(value, directory)
        })
    })?;
    qualification::check(session, qualification)?;
    Ok(text)
}

fn project_with(
    evidence_record: &Value,
    definition: Option<&ToolDefinition>,
    directory: &std::path::Path,
    materialize: impl FnOnce(&Value) -> Result<String>,
) -> Result<String> {
    let value = value(evidence_record, directory)?;
    let text = match definition.and_then(|definition| definition.to_model.as_ref()) {
        Some(to_model) => {
            to_model(&value).map_err(|_| Error::new("invalid-tool-projection", 400))?
        }
        None => match &value {
            Value::String(text) => text.clone(),
            other => serde_json::to_string(other).unwrap_or_default(),
        },
    };
    let materialized;
    let reference = match evidence_record["artifactRef"].as_str() {
        Some(reference) => Some(reference),
        None if over_bound(&text) => {
            materialized = materialize(&value)?;
            Some(materialized.as_str())
        }
        None => None,
    };
    Ok(bound_text(&text, reference))
}

/// 一段文本是否超出模型可见字节上限。
fn over_bound(text: &str) -> bool {
    text.len() > PROJECTION_LIMIT
}

/// 从内联副本或 artifact 文件还原证据原值(给父流程读回已提交取值)。
pub(crate) fn value(evidence_record: &Value, directory: &std::path::Path) -> Result<Value> {
    if evidence_record.get("value").is_some() {
        return Ok(clone(&evidence_record["value"]));
    }
    let reference = evidence_record["artifactRef"].as_str().unwrap_or_default();
    let data = evidence::read(directory, reference)?;
    serde_json::from_slice(&data).map_err(|_| Error::new("invalid-tool-projection", 400))
}

#[cfg(test)]
mod tests {
    use super::{PROJECTION_LIMIT, bound_text, project};
    use crate::definitions::{Execute, ToolDefinition};
    use serde_json::json;
    use sha2::{Digest, Sha256};
    use std::sync::Arc;

    #[test]
    fn texts_within_the_limit_pass_through_unchanged() {
        assert_eq!(bound_text("hello", None), "hello");
        let long = "x".repeat(PROJECTION_LIMIT + 10);
        let bounded = bound_text(&long, None);
        assert!(bounded.ends_with("\n[truncated]"));
        assert!(bounded.len() <= PROJECTION_LIMIT);
        let reference = format!("{:x}", Sha256::digest(b"r"));
        let referenced = bound_text(&long, Some(&reference));
        assert!(referenced.ends_with(&format!("\n[truncated; artifactRef={reference}]")));
        assert!(referenced.len() <= PROJECTION_LIMIT);
    }

    #[test]
    fn multibyte_boundaries_never_split_a_character() {
        let text = "é".repeat(PROJECTION_LIMIT);
        let bounded = bound_text(&text, None);
        assert!(bounded.len() <= PROJECTION_LIMIT);
        let content = bounded.strip_suffix("\n[truncated]").unwrap_or(&bounded);
        assert!(content.chars().all(|c| c == 'é'), "截断不产生替换字符");
    }

    #[test]
    fn to_model_shapes_only_the_view_and_failures_are_projection_errors() {
        let directory = tempfile::tempdir().unwrap();
        let evidence = json!({"value": {"echo": "hi"}});
        let projecting = ToolDefinition {
            to_model: Some(Arc::new(|value: &serde_json::Value| {
                Ok(format!(
                    "seen:{}",
                    value["echo"].as_str().unwrap_or_default()
                ))
            })),
            ..plain_tool()
        };
        assert_eq!(
            project(&evidence, Some(&projecting), directory.path()).unwrap(),
            "seen:hi"
        );
        assert_eq!(
            project(&evidence, None, directory.path()).unwrap(),
            r#"{"echo":"hi"}"#
        );
        let failing = ToolDefinition {
            to_model: Some(Arc::new(|_value: &serde_json::Value| {
                Err(crate::errors::Error::new("boom", 500))
            })),
            ..plain_tool()
        };
        assert_eq!(
            project(&evidence, Some(&failing), directory.path())
                .unwrap_err()
                .code,
            "invalid-tool-projection"
        );
        let string_evidence = json!({"value": "plain"});
        assert_eq!(
            project(&string_evidence, None, directory.path()).unwrap(),
            "plain"
        );
    }

    fn plain_tool() -> ToolDefinition {
        let execute: Execute = Arc::new(|_context| Box::pin(async { Ok(json!({})) }));
        ToolDefinition {
            name: "echo".into(),
            description: "Echo.".into(),
            parameters: json!({"type": "object"}),
            parse: None,
            execute,
            to_model: None,
            sources: Vec::new(),
            replay: crate::definitions::Replay::Unsafe,
        }
    }
}
