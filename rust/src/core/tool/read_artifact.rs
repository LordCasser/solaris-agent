//! 系统 read_artifact 工具:按 artifactRef 的授权有界读取。
//!
//! 批次层先从当前路径目标对话的实际调用定位原产出(裸引用沿最早拥有者,
//! `p1.` 沿 `continuation.p1` 精确认领),再分别以原读取参数和产出工具的原
//! prepared 参数完成两道 read 授权(见 batch.rs);这里只负责读取已授权的字节
//! 并编码最终完整有界 JSON 页。

use serde_json::{Value, json};

use super::evidence::{self, Continuation, EncodedArtifactPage};
use crate::errors::{Error, Result};
use crate::session::Session;

/// 单次读取的字节上限。
pub(crate) const READ_LIMIT: i64 = 8192;
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

/// 请求冻结时注入的工具 schema。
pub(crate) fn spec() -> Value {
    json!({
        "name": "read_artifact",
        "description": "Read one bounded UTF-8 byte slice of a saved tool result by artifactRef. When a tool receipt shows the two lines \"[truncated model text; source=...]\" and \"read_artifact({...})\", call this tool with exactly those arguments. Always continue with the returned nextOffset until done is true. Do not call the original tool again to recover omitted bytes. offset is a byte offset into the saved text; JSON string escaping does not change that offset. Parameters: {artifactRef, offset, limit} (limit 1..8192). Returns text, nextOffset and done.",
        "parameters": {
            "type": "object",
            "properties": {
                "artifactRef": {"type": "string"},
                "offset": {"type": "integer"},
                "limit": {"type": "integer"},
            },
            "required": ["artifactRef", "offset", "limit"],
        },
    })
}

/// 执行一次已授权的有界读取:校验字节完整性并编码完整有界 JSON 页。
///
/// 批次层已完成当前路径归属解析与两道 read 授权。`continuation` 存在时按
/// `continuation.digest` 与 `continuation.bytes` 校验(`artifact-unavailable`);
/// 缺省时沿裸内容地址读取(`artifact-not-found`)。
pub(crate) fn run(
    session: &Session,
    prepared: &Value,
    continuation: Option<&Continuation>,
) -> Result<EncodedArtifactPage> {
    let offset = prepared["offset"]
        .as_u64()
        .filter(|value| *value <= MAX_SAFE_INTEGER)
        .and_then(|value| usize::try_from(value).ok())
        .ok_or_else(invalid_arguments)?;
    let limit = prepared["limit"]
        .as_u64()
        .filter(|value| (1..=READ_LIMIT as u64).contains(value))
        .and_then(|value| usize::try_from(value).ok())
        .ok_or_else(invalid_arguments)?;
    let reference = prepared["artifactRef"]
        .as_str()
        .ok_or_else(invalid_arguments)?;
    evidence::read_artifact_page(
        &session.artifacts_dir(),
        reference,
        offset,
        limit,
        continuation,
    )
}

fn invalid_arguments() -> Error {
    Error::new("invalid-arguments", 400)
}
