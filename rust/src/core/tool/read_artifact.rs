//! 系统 read_artifact 工具:按 artifactRef 的授权有界读取。
//!
//! 批次层先从当前路径目标对话的实际调用定位原产出,再分别以原读取参数和
//! 产出工具的原 prepared 参数完成 read 授权(见 batch.rs);这里的每资源
//! 半段把引用解析限制在同一份当前路径产出集合内——知道附件标识或属于同一
//! session 不构成读取授权。

use std::collections::HashMap;

use serde_json::{Value, json};

use super::evidence;
use crate::errors::{Error, Result};
use crate::session::Session;

/// 单次读取的字节上限。
pub(crate) const READ_LIMIT: i64 = 8192;

/// 请求冻结时注入的工具 schema。
pub(crate) fn spec() -> Value {
    json!({
        "name": "read_artifact",
        "description": "Read one bounded UTF-8 byte slice of a saved tool evidence artifact by its artifactRef.",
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

/// 执行一次有界读取:归属核对、按 sha256 复核内容后切出可前进的片段。
///
/// `owned` 是当前路径本对话自己调用的产出集合;不属于自己的引用按不存在处理。
pub(crate) fn run(
    session: &Session,
    prepared: &Value,
    owned: &HashMap<String, String>,
) -> Result<Value> {
    let offset = prepared["offset"].as_i64().unwrap_or(-1);
    let limit = prepared["limit"].as_i64().unwrap_or(-1);
    if offset < 0 || !(1..=READ_LIMIT).contains(&limit) {
        return Err(invalid_arguments());
    }
    let reference = prepared["artifactRef"].as_str().unwrap_or_default();
    if !owned.contains_key(reference) {
        return Err(Error::new("artifact-not-found", 503));
    }
    let data = evidence::read(&session.artifacts_dir(), reference)?;
    let start = boundary_start(&data, offset as usize).ok_or_else(invalid_arguments)?;
    let end = boundary_end(&data, start, limit as usize);
    Ok(json!({
        "artifactRef": reference,
        "text": slice_text(&data, start, end)?,
        "nextOffset": end,
        "done": end == data.len(),
    }))
}

/// 请求下标向前对齐到下一个完整字符起点;越界没有可读位置。
///
/// 落在多字节字符中间的下标是调用方对已取得下标的误用:跳到下一个真正
/// 起始的字符是唯一能前进的读法,一页不能从字符中间开始。
fn boundary_start(data: &[u8], mut offset: usize) -> Option<usize> {
    if offset > data.len() {
        return None;
    }
    while offset < data.len() && data[offset] & 0xC0 == 0x80 {
        offset += 1;
    }
    Some(offset)
}

/// 分片的终点,回退到完整字符边界。
fn boundary_end(data: &[u8], start: usize, limit: usize) -> usize {
    let mut end = (start + limit).min(data.len());
    while end > start && end < data.len() && data[end] & 0xC0 == 0x80 {
        end -= 1;
    }
    end
}

/// 解码一个分片;剩余预算装不下一个完整字符时不产生无法前进的空页。
fn slice_text(data: &[u8], start: usize, end: usize) -> Result<String> {
    if end == start && start < data.len() {
        return Err(invalid_arguments());
    }
    std::str::from_utf8(&data[start..end])
        .map(str::to_owned)
        .map_err(|_| invalid_arguments())
}

fn invalid_arguments() -> Error {
    Error::new("invalid-arguments", 400)
}
