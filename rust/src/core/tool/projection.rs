//! 证据的模型可见投影:有界文本,绝不是新证据。

use serde_json::Value;

use super::evidence;
pub(crate) use super::evidence::Continuation;
use crate::definitions::ToolDefinition;
use crate::errors::{Error, Result};
use crate::util::clone;

/// 模型可见文本的 UTF-8 字节上限。
pub(crate) const PROJECTION_LIMIT: usize = 8192;

/// 写入续读定位符所用的 session id。日志里没有可用 id 就是会话损坏。
///
/// 只在展示正文确实放不下时调用,所以放得下的回执不读取它。
pub(crate) fn committed_session_id(session: &crate::session::Session) -> Result<String> {
    let saved = session.session_record();
    let session_id = saved
        .as_ref()
        .and_then(|record| record["sessionId"].as_str())
        .filter(|session_id| !session_id.is_empty());
    session_id
        .map(str::to_owned)
        .ok_or_else(|| Error::new("corrupt-session", 503))
}

/// 一次投影的模型正文,以及实际省略后缀时的生产者关联。
pub(crate) struct Projected {
    pub content: String,
    pub continuation: Option<Continuation>,
}

/// 截断回执所发布的原调用。session id 只在真正截断时读取。
pub(crate) struct ContinuationProducer<'a> {
    pub call_ref: &'a str,
    pub session_id: &'a dyn Fn() -> Result<String>,
}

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

/// 从证据副本派生模型可见文本。没有生产者时不能发布 `p1.` 关联。
///
/// 有 `to_model` 用其返回文本,每个结果只求值一次;否则字符串原样、其余取
/// JSON 文本。放得下的正文保持既有回执,包括旧的 `[truncated; artifactRef=...]`
/// 标记。内联证据被放大时仍物化原值:这条路径没有 call 关联。
#[cfg(test)]
pub(crate) fn project(
    evidence_record: &Value,
    definition: Option<&ToolDefinition>,
    directory: &std::path::Path,
) -> Result<String> {
    let value = value(evidence_record, directory)?;
    let text = display_text(definition, &value)?;
    legacy_receipt(evidence_record, &value, &text, directory)
}

/// 业务成功回执的投影。`to_model` 只求值一次,之后才复查资格;只有正文放不下
/// 时才读取 session id 并准备续读字节。
pub(crate) fn project_qualified(
    session: &crate::session::Session,
    qualification: Option<&dyn crate::core::execution::qualification::Qualification>,
    evidence_record: &Value,
    definition: Option<&ToolDefinition>,
    directory: &std::path::Path,
    producer: ContinuationProducer<'_>,
) -> Result<Projected> {
    let value = value(evidence_record, directory)?;
    let text = display_text(definition, &value)?;
    crate::core::execution::qualification::check(session, qualification)?;
    if text.len() <= PROJECTION_LIMIT {
        return Ok(Projected {
            content: legacy_receipt(evidence_record, &value, &text, directory)?,
            continuation: None,
        });
    }
    continued_receipt(evidence_record, &text, directory, &producer)
}

/// 宿主回调的返回值;缺省时字符串原样,其余是紧凑 JSON。
fn display_text(definition: Option<&ToolDefinition>, value: &Value) -> Result<String> {
    match definition.and_then(|definition| definition.to_model.as_ref()) {
        Some(to_model) => to_model(value).map_err(|_| Error::new("invalid-tool-projection", 400)),
        None => match value {
            Value::String(text) => Ok(text.clone()),
            other => Ok(serde_json::to_string(other).unwrap_or_default()),
        },
    }
}

/// 续读标记出现之前的回执:证据引用行,然后是旧截断标记。
fn legacy_receipt(
    evidence_record: &Value,
    value: &Value,
    text: &str,
    directory: &std::path::Path,
) -> Result<String> {
    let owned;
    let reference = match evidence_record["artifactRef"].as_str() {
        Some(reference) => Some(reference),
        None if text.len() > PROJECTION_LIMIT => {
            owned = evidence::materialize(value, directory)?;
            Some(owned.as_str())
        }
        None => None,
    };
    Ok(bound_text(text, reference))
}

/// 码点前缀加两行续读标记,以及命名这些字节的生产者关联。
///
/// session id 在写任何新文件之前解析,缺失的会话什么都不写。标记里的十进制
/// offset 就是实际保留的前缀字节数;切点迭代到前缀加这个标记放进上限为止。
fn continued_receipt(
    evidence_record: &Value,
    text: &str,
    directory: &std::path::Path,
    producer: &ContinuationProducer<'_>,
) -> Result<Projected> {
    let session_id = (producer.session_id)()?;
    let (kind, digest) = evidence::address_display(directory, evidence_record, text)?;
    let continuation = Continuation {
        p1: evidence::producer_ref(session_id.as_str(), producer.call_ref, kind),
        kind,
        bytes: u64::try_from(text.len()).unwrap_or(u64::MAX),
        digest,
    };
    Ok(Projected {
        content: continued_text(text.as_bytes(), &continuation)?,
        continuation: Some(continuation),
    })
}

/// 一个 LF、来源行和 `read_artifact` 调用。没有末尾换行。
fn continuation_marker(continuation: &Continuation, offset: usize) -> String {
    format!(
        "\n[truncated model text; source={}]\nread_artifact({{\"artifactRef\":\"{}\",\"offset\":{},\"limit\":8192}})",
        continuation.kind.as_str(),
        continuation.p1,
        offset,
    )
}

/// 有界回执。offset 的十进制位数算进标记预算,所以切点反复调整到完全放下。
fn continued_text(bytes: &[u8], continuation: &Continuation) -> Result<String> {
    let mut offset = cut_boundary(bytes, PROJECTION_LIMIT);
    for _ in 0..8 {
        let marker = continuation_marker(continuation, offset);
        if offset < bytes.len() && offset + marker.len() <= PROJECTION_LIMIT {
            let prefix = std::str::from_utf8(&bytes[..offset])
                .map_err(|_| Error::new("invalid-tool-projection", 400))?;
            return Ok(format!("{prefix}{marker}"));
        }
        offset = cut_boundary(bytes, PROJECTION_LIMIT.saturating_sub(marker.len()));
    }
    Err(Error::new("invalid-tool-projection", 400))
}

/// 回退到完整码点边界,不低于零。切点落在末尾时不再向后读一个字节。
fn cut_boundary(bytes: &[u8], limit: usize) -> usize {
    let mut end = limit.min(bytes.len());
    while end > 0 && end < bytes.len() && bytes[end] & 0xC0 == 0x80 {
        end -= 1;
    }
    end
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
    use super::super::evidence::ContinuationKind;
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

    #[test]
    fn continuation_cut_recomputes_offset_digits_and_keeps_code_points() {
        let bytes = "中".repeat(5000);
        let continuation = super::Continuation {
            p1: format!("p1.{}", "a".repeat(7200)),
            kind: ContinuationKind::Projection,
            bytes: bytes.len() as u64,
            digest: "cd".repeat(32),
        };
        let first = super::cut_boundary(bytes.as_bytes(), PROJECTION_LIMIT);
        assert!(first >= 1000, "首刀仍是四位偏移");
        let content = super::continued_text(bytes.as_bytes(), &continuation).unwrap();
        assert!(content.len() <= PROJECTION_LIMIT);
        let marker = "\n[truncated model text; source=projection]\n";
        let start = content.find(marker).unwrap();
        let prefix = &content[..start];
        let offset: usize = content[start + marker.len()..]
            .split("read_artifact(")
            .nth(1)
            .unwrap()
            .split("\"offset\":")
            .nth(1)
            .unwrap()
            .split(',')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        assert!(offset < 1000, "位数变短后按实际数字重切");
        assert_eq!(offset, prefix.len());
        assert_eq!(
            content,
            format!(
                "{prefix}{marker}read_artifact({{\"artifactRef\":\"{}\",\"offset\":{offset},\"limit\":8192}})",
                continuation.p1
            )
        );
        assert_ne!(bytes.as_bytes()[offset] & 0xC0, 0x80);
        assert!(!prefix.starts_with('\u{FEFF}'));
        let bom = format!("\u{FEFF}{bytes}");
        let marked = super::continued_text(bom.as_bytes(), &continuation).unwrap();
        assert_eq!(&marked.as_bytes()[..3], &[0xEF, 0xBB, 0xBF]);
    }

    #[test]
    fn a_missing_session_writes_no_display_file() {
        let directory = tempfile::tempdir().unwrap();
        let producer = super::ContinuationProducer {
            call_ref: "call",
            session_id: &|| Err(crate::errors::Error::new("corrupt-session", 503)),
        };
        let Err(error) = super::continued_receipt(
            &json!({"value": {"n": 1}}),
            &"中".repeat(5000),
            directory.path(),
            &producer,
        ) else {
            panic!("a missing session must not write a continuation");
        };
        assert_eq!(error.code, "corrupt-session");
        assert!(directory.path().read_dir().unwrap().next().is_none());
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
