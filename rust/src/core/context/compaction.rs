//! 上下文压缩的纯规则:选区、摘要输入、采用校验、记录重放与替换投影。
//!
//! 输入是已提交的物理消息、records 派生的闭合 step 边界与固定版本记录。
//! 替换块从同一快照的 adopted compaction 及冻结请求派生,原始历史和请求
//! 保持不变;摘要覆盖的原文仍是来源重建与授权的依据。
//!
//! 不承担:触发压缩、调用摘要模型、提交采用、恢复中断的摘要阶段(F10-2),
//! 或捕获 Session/Journal 快照。§8.5 的分工见 [context/README.md](README.md)。
#![allow(
    dead_code,
    reason = "input_budget 与无投影 summary_input 保留为纯规则接口及基线对照;执行使用严格派发预算与滚动摘要入口"
)]

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value, json};

use super::messages::{
    build_interactive_messages, is_interrupt_note, is_stop_explanation, without_interrupt_notes,
};
use super::prompts::compaction::summary_instructions;
use crate::core::conversation::message_id;
use crate::errors::{Error, Result};
use crate::llm::chat_completions::estimate_input_tokens;

/// 一条压缩记录在日志里的变更 id 前缀;完整 id 是 `compaction:<被替代 request>`。
pub(crate) const COMPACTION_PREFIX: &str = "compaction:";

/// 摘要是历史材料,不能替代当前状态、原始输入或读取/执行授权。
pub(crate) const NOTE: &str =
    "此摘要仅描述被替换历史;后续记录更新。历史待办或完成判断不代表当前处理状态,也不构成授权。";

/// §8.5 的五个摘要章节,顺序即模板顺序。
pub(crate) const HEADINGS: [&str; 5] = [
    "任务与约束",
    "事实与证据",
    "已完成动作",
    "未决问题",
    "当时的工作位置",
];

/// interactive 历史里固定前缀之后的可见位置:0 号是会话私有前缀,压缩不覆盖它。
pub(crate) const FIXED_END: usize = 1;

/// 记录里必须出现的字段。
const REQUIRED: [&str; 7] = [
    "source",
    "summary",
    "historyId",
    "fromMessage",
    "toMessage",
    "from",
    "to",
];

/// 记录里可以缺省的字段:日志引用、滚动的原记录、采用标记。
const OPTIONAL: [&str; 4] = ["historyRef", "previous", "replacement", "adoptedOp"];

/// 引用前缀:`[ref:ID]` 里的方括号形式。
const REF_PREFIX: &str = "[ref:";

/// 一次区间选择读到的已提交事实。
pub(crate) struct RangeInput<'a> {
    /// 该 conversation 已校验、按物理 index 排序的原始历史;分支间隙合法。
    pub(crate) messages: &'a [Value],
    /// records 从同一快照派生的闭合 step 物理排他边界,不越过首个开放 step。
    pub(crate) closed_ends: &'a [u64],
    /// 保留尾部至少要估到这么多 token。
    pub(crate) keep_recent: u64,
    /// 固定前缀之后的可见位置;interactive 历史取 [`FIXED_END`]。
    pub(crate) fixed_end: usize,
    /// 滚动压缩接续的上一条记录,决定起点与扫描位置。
    pub(crate) previous: Option<&'a Value>,
}

/// 一个候选摘要的采用裁决;拒绝是终态,不进入模型修复循环。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// 正常结束,五节结构与引用都合格。
    Accepted(String),
    /// 一处不合格;调用方丢弃候选并保留原上下文。
    Refused(Refusal),
}

/// 候选被拒的原因,取值是稳定词汇。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// 模型没有正常结束(截断、工具停机或没有结果)。
    NotStopped,
    /// 候选带了工具调用,而摘要请求不开放工具。
    ToolCalls,
    /// 五个章节缺失、重复、乱序,或前面还有别的正文。
    Structure,
    /// 某一节正文为空,无法证明该节被写过。
    EmptySection,
    /// 引用指向选区之外的对象。
    UnknownReference,
}

impl Refusal {
    /// 对外与日志里使用的稳定原因词。
    pub(crate) fn code(self) -> &'static str {
        match self {
            Refusal::NotStopped => "not-stopped",
            Refusal::ToolCalls => "tool-calls",
            Refusal::Structure => "structure",
            Refusal::EmptySection => "empty-section",
            Refusal::UnknownReference => "unknown-reference",
        }
    }
}

fn invalid_limits() -> Error {
    Error::new("invalid-limits", 400)
}

fn invalid_change() -> Error {
    Error::new("invalid-change", 400)
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

/// 输入预算 `B = W - O - H`(设计 §8.5)。
///
/// 窗口与输出预留必须为正,headroom 可以为零,余量必须仍为正:留不下输入的
/// 配置在这里就拒绝,而不是跑到 turn 中途才出现负预算。
pub(crate) fn input_budget(
    context_tokens: u64,
    max_output_tokens: u64,
    headroom_tokens: u64,
) -> Result<u64> {
    if context_tokens == 0 || max_output_tokens == 0 {
        return Err(invalid_limits());
    }
    let budget = context_tokens
        .checked_sub(max_output_tokens)
        .and_then(|rest| rest.checked_sub(headroom_tokens));
    budget
        .filter(|budget| *budget > 0)
        .ok_or_else(invalid_limits)
}

/// 一次输入估值能否派发:等于预算不算。
pub(crate) fn fits(estimate: u64, budget: u64) -> bool {
    estimate < budget
}

/// 选一段预算内最老的闭合区间来摘要。
///
/// `closed_ends` 由 records 从同一固定快照解释 step 与工具配对,因此 running
/// turn 的较早 step 也可被选中。这里仅在这些物理排他边界选择,不重复解释
/// turn 或调用。起点是 `fixed_end` 可见位置的物理 index,或上一条压缩的
/// 物理起点;滚动只延伸终点。尾部估算按可见 slice 位置保留至少 `keep_recent`,
/// 没有合法切点时返回 `None`,由调用方报自己的预算错误。
pub(crate) fn closed_range(conversation_id: &str, input: RangeInput<'_>) -> Result<Option<Value>> {
    if input.keep_recent == 0 {
        return Err(invalid_limits());
    }
    if input.fixed_end > input.messages.len() {
        return Err(invalid_change());
    }
    let (start, scan) = origin(input.messages, input.fixed_end, input.previous)?;
    for (position, message) in input.messages.iter().enumerate().skip(scan).rev() {
        let end = message_index(message)?.checked_add(1).ok_or_else(corrupt)?;
        if input.closed_ends.contains(&(end as u64))
            && estimate_tail(&input.messages[position + 1..]) >= input.keep_recent
        {
            return Ok(Some(span(
                conversation_id,
                message_index(&input.messages[start])?,
                end,
            )));
        }
    }
    Ok(None)
}

/// 区间起点与滚动扫描的可见位置;previous 的物理两端必须属于本快照。
fn origin(
    messages: &[Value],
    fixed_end: usize,
    previous: Option<&Value>,
) -> Result<(usize, usize)> {
    let Some(previous) = previous else {
        return Ok((fixed_end, fixed_end));
    };
    let (Some(from), Some(to)) = (
        previous.get("from").and_then(Value::as_u64),
        previous.get("to").and_then(Value::as_u64),
    ) else {
        return Err(invalid_change());
    };
    let (Ok(from), Ok(to)) = (usize::try_from(from), usize::try_from(to)) else {
        return Err(invalid_change());
    };
    range_positions(messages, from, to).ok_or_else(invalid_change)
}

/// 用共享估算器估一条消息后缀;估算器只序列化消息与工具。
fn estimate_tail(messages: &[Value]) -> u64 {
    estimate_input_tokens(&json!({"messages": messages})) as u64
}

/// 一条闭合区间:物理半开下标加上它们点名的消息身份。
fn span(conversation_id: &str, from: usize, to: usize) -> Value {
    json!({
        "historyId": conversation_id,
        "from": from,
        "to": to,
        "fromMessage": message_id(conversation_id, from),
        "toMessage": message_id(conversation_id, to - 1),
    })
}

/// 摘要可以引用的每个对象:选区内的身份。
///
/// 被覆盖消息的记录 id、turn id、调用引用与 provider 调用 id,加上所属
/// conversation。引用解析不到这些就指向被替代历史之外,采用时拒绝。集合有序,
/// 同一区间的输入因此每次都一样。
pub(crate) fn summary_references(
    messages: &[Value],
    conversation_id: &str,
    span: &Value,
) -> Result<BTreeSet<String>> {
    let (_, from, to) = span_parts(span, messages)?;
    let mut references = BTreeSet::from([conversation_id.to_owned()]);
    for message in &messages[from..to] {
        if is_interrupt_note(message) {
            continue;
        }
        references.insert(message_id(conversation_id, message_index(message)?));
        references.extend(identities(message));
    }
    Ok(references)
}

/// 一条物理区间在快照里的可见位置;两端不在本快照或形状不符都是损坏。
fn span_parts<'a>(span: &'a Value, messages: &[Value]) -> Result<(&'a str, usize, usize)> {
    let history_id = span
        .get("historyId")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty());
    let (Some(history_id), Some(from), Some(to)) = (
        history_id,
        span.get("from").and_then(Value::as_u64),
        span.get("to").and_then(Value::as_u64),
    ) else {
        return Err(corrupt());
    };
    let (Ok(from), Ok(to)) = (usize::try_from(from), usize::try_from(to)) else {
        return Err(corrupt());
    };
    let (start, end) = range_positions(messages, from, to).ok_or_else(corrupt)?;
    Ok((history_id, start, end))
}

/// 物理半开区间映射成可见 slice;间隙中的兄弟消息不占本快照的位置。
fn range_positions(messages: &[Value], from: usize, to: usize) -> Option<(usize, usize)> {
    if from >= to {
        return None;
    }
    let start = messages
        .iter()
        .position(|message| message.get("index").and_then(Value::as_u64) == Some(from as u64))?;
    let end = messages.iter().position(|message| {
        message.get("index").and_then(Value::as_u64) == Some((to - 1) as u64)
    })? + 1;
    (start < end).then_some((start, end))
}

/// 原始消息的物理下标,只用于身份与区间边界,不作为数组 offset。
fn message_index(message: &Value) -> Result<usize> {
    message
        .get("index")
        .and_then(Value::as_u64)
        .and_then(|index| usize::try_from(index).ok())
        .ok_or_else(corrupt)
}

/// 一条已提交消息携带的日志级身份。
fn identities(message: &Value) -> Vec<String> {
    let mut ids = Vec::new();
    for field in ["turnId", "callRef", "callId"] {
        ids.extend(
            message
                .get(field)
                .and_then(Value::as_str)
                .map(str::to_owned),
        );
    }
    for call in message
        .get("toolCalls")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        for field in ["callRef", "id"] {
            ids.extend(call.get(field).and_then(Value::as_str).map(str::to_owned));
        }
    }
    ids
}

/// 新摘要正文剔除已证明系统 `recall` 交换的投影版本。缺省沿用旧未过滤投影。
pub(crate) const SUMMARY_MATERIAL_VERSION: u64 = 1;

/// 摘要材料投影选项。`version = Some(1)` 与召回语料共用 `omit_system_recall`。
#[derive(Clone, Copy, Default)]
pub(crate) struct SummaryMaterialOptions<'a> {
    pub(crate) version: Option<u64>,
    pub(crate) records: Option<&'a BTreeMap<String, Value>>,
}

/// 摘要材料只保存显式 assistant 的完整有序 blocks,不重复可恢复的 content。
///
/// 只解释这一已知形状;其他角色、legacy 消息和嵌套业务值保持 opaque。
/// 返回独立副本,不改变调用方选定的原始历史或冻结请求。
pub(crate) fn summary_material<'a>(
    messages: impl IntoIterator<Item = &'a Value>,
) -> Result<Vec<Value>> {
    summary_material_with_options(messages, SummaryMaterialOptions::default())
}

/// 按可选摘要材料版本构造独立的摘要 JSON 正文;原始历史保持完整。
///
/// 版本 1 在块投影前去掉已按冻结 schema 证明的系统 `recall` 调用与对应回执;
/// 缺省保留全部条目以精确重放旧摘要;其他未知版本按会话损坏拒绝。
pub(crate) fn summary_material_with_options<'a>(
    messages: impl IntoIterator<Item = &'a Value>,
    options: SummaryMaterialOptions<'_>,
) -> Result<Vec<Value>> {
    let visible: Vec<Value> = messages
        .into_iter()
        .filter(|message| !is_interrupt_note(message))
        .cloned()
        .collect();
    let owned: Vec<Value> = match options.version {
        None => visible,
        Some(SUMMARY_MATERIAL_VERSION) => {
            crate::core::recall::omit_system_recall(&visible, options.records)?
        }
        Some(_) => return Err(corrupt()),
    };
    owned
        .into_iter()
        .map(|mut material| {
            if material.get("role").and_then(Value::as_str) != Some("assistant") {
                return Ok(material);
            }
            let Some(blocks) = material.get("blocks") else {
                return Ok(material);
            };
            let blocks = blocks.as_array().ok_or_else(corrupt)?;
            let content = material
                .get("content")
                .and_then(Value::as_str)
                .ok_or_else(corrupt)?;
            let mut text = String::new();
            for block in blocks {
                let fields = block.as_object().ok_or_else(corrupt)?;
                let kind = fields.get("type").and_then(Value::as_str);
                let body = fields
                    .get("text")
                    .and_then(Value::as_str)
                    .ok_or_else(corrupt)?;
                if fields.len() != 2 || !matches!(kind, Some("text" | "reasoning")) {
                    return Err(corrupt());
                }
                if kind == Some("text") {
                    text.push_str(body);
                }
            }
            if content != text {
                return Err(corrupt());
            }
            material
                .as_object_mut()
                .ok_or_else(corrupt)?
                .remove("content");
            Ok(material)
        })
        .collect()
}

/// 一条闭合区间的冻结摘要请求正文。
///
/// 只装被替代的那一段:先是固定指令资产,再是一条 user 消息,带着可引用身份
/// 与源消息。压缩请求本身从不进入被摘要的历史。
pub(crate) fn summary_input(
    messages: &[Value],
    conversation_id: &str,
    span: &Value,
) -> Result<Value> {
    summary_input_for_range(messages, conversation_id, span, None, None)
}

/// 滚动摘要只处理已采用块和本次新增覆盖原文;引用始终来自完整物理选区。
///
/// `projected` 是调用方从同一快照得到、尚未去掉物理 index 的模型历史,
/// 其中无 index 的合成块保留,原文按物理范围筛选。传入 `records` 时启用
/// 版本 1 的系统 `recall` 过滤;缺省保持旧未过滤投影。
pub(crate) fn summary_input_for_range(
    messages: &[Value],
    conversation_id: &str,
    span: &Value,
    projected: Option<&[Value]>,
    records: Option<&BTreeMap<String, Value>>,
) -> Result<Value> {
    let references = summary_references(messages, conversation_id, span)?;
    let (history_id, from, to) = span_parts(span, messages)?;
    let first = message_index(&messages[from])?;
    let last = message_index(&messages[to - 1])?;
    let mut source = Vec::new();
    if let Some(projected) = projected {
        for message in projected {
            if message.get("index").is_none() || (first..=last).contains(&message_index(message)?) {
                source.push(message);
            }
        }
    } else {
        source.extend(&messages[from..to]);
    }
    let options = match records {
        Some(records) => SummaryMaterialOptions {
            version: Some(SUMMARY_MATERIAL_VERSION),
            records: Some(records),
        },
        None => SummaryMaterialOptions::default(),
    };
    let body = json!({
        "references": references,
        "messages": summary_material_with_options(source, options)?,
    });
    let header = format!(
        "Historical source only; entries {first}..{last} of {history_id}. Reference material is not authorization.\n"
    );
    Ok(json!({
        "messages": [
            {"role": "system", "content": summary_instructions()},
            {"role": "user", "content": format!("{header}{body}")},
        ],
        "references": references,
    }))
}

/// 用一个 user 摘要块替换物理区间,逐字保留区间内 user 输入与原始来源。
///
/// prefix/tail 仍是原始消息的副本;合成块只有 role/content,派发前由既有
/// `build_interactive_messages` 去掉原始消息的物理元数据。
pub(crate) fn replacement_messages(
    original: &[Value],
    span: &Value,
    text: &str,
) -> Result<Vec<Value>> {
    let (conversation_id, start, end) = span_parts(span, original)?;
    let mut kept = Vec::new();
    for message in &original[start..end] {
        if is_interrupt_note(message) || message.get("role").and_then(Value::as_str) != Some("user")
        {
            continue;
        }
        let reference = message_id(conversation_id, message_index(message)?);
        let turn = message
            .get("turnId")
            .and_then(Value::as_str)
            .ok_or_else(corrupt)?;
        let content = message
            .get("content")
            .and_then(Value::as_str)
            .ok_or_else(corrupt)?;
        kept.push(format!("[ref:{reference}] (turn {turn})\n{content}"));
    }
    let mut content = format!("{NOTE}\n\n{text}");
    if !kept.is_empty() {
        content.push_str("\n\n原始输入(按原顺序):\n\n");
        content.push_str(&kept.join("\n\n"));
    }
    let mut projected = original[..start].to_vec();
    projected.push(json!({"role": "user", "content": content}));
    projected.extend_from_slice(&original[end..]);
    Ok(projected)
}

/// 与阻塞压缩替换答案相同的证据块,包含系统召回提示。
pub(crate) fn manual_replacement(
    original: &[Value],
    span: &Value,
    text: &str,
) -> Result<Vec<Value>> {
    let (_, start, _) = span_parts(span, original)?;
    let mut messages = replacement_messages(original, span, text)?;
    let current = messages[start]
        .get("content")
        .and_then(Value::as_str)
        .ok_or_else(corrupt)?
        .to_owned();
    messages[start]["content"] =
        json!(format!("{current}\n\n{}", crate::core::recall::RECALL_HINT));
    Ok(messages)
}

/// 比较完整替换块与将被替换的当前投影切片体积,要求严格缩短。
pub(crate) fn manual_shortens(
    original: &[Value],
    projected: &[Value],
    span: &Value,
    text: &str,
) -> Result<bool> {
    let (_, start, end) = span_parts(span, original)?;
    let tail_len = original.len() - end;
    if projected.len() < start + tail_len {
        return Err(corrupt());
    }
    let previous = &projected[start..projected.len() - tail_len];
    let replacement = &manual_replacement(original, span, text)?[start];
    let estimate = |items: &[Value]| {
        estimate_input_tokens(&json!({"messages": build_interactive_messages(items)})) as u64
    };
    Ok(estimate(std::slice::from_ref(replacement)) < estimate(previous))
}

fn adopted_manual_block(
    records: &BTreeMap<String, Value>,
    original: &[Value],
    span: &Value,
    adopted_op: &str,
) -> Result<Value> {
    let (_, start, _) = span_parts(span, original)?;
    let summary_ref = span["summary"].as_str().ok_or_else(corrupt)?;
    let request = records
        .get(&format!("request:{summary_ref}"))
        .and_then(Value::as_object)
        .ok_or_else(corrupt)?;
    let op = records
        .get(&format!("compaction-op:{adopted_op}"))
        .and_then(Value::as_object)
        .ok_or_else(corrupt)?;
    if op.get("status").and_then(Value::as_str) != Some("adopted")
        || op.get("compactionRef") != span.get("source")
        || request.get("summaryFor") != span.get("source")
        || request.get("purpose").and_then(Value::as_str) != Some("summary")
    {
        return Err(corrupt());
    }
    let result = request
        .get("result")
        .and_then(Value::as_object)
        .ok_or_else(corrupt)?;
    if result.get("stop").and_then(Value::as_str) != Some("stop") {
        return Err(corrupt());
    }
    let text = result
        .get("text")
        .and_then(Value::as_str)
        .ok_or_else(corrupt)?;
    Ok(manual_replacement(original, span, text)?.swap_remove(start))
}

/// 只从这个固定 records 版本投影目标 conversation 最新采用的一个摘要块。
///
/// 每条相关 adoption 都校验其原始物理边界和同快照请求关系;滚动必须保持
/// 同一原点,取覆盖终点最晚的一条。冻结 replacement 的 wire prefix/tail
/// 按原始消息映射后核对,之后追加的原文仍保留在输出中。
pub(crate) fn project_messages(
    records: &BTreeMap<String, Value>,
    original: &[Value],
    conversation_id: &str,
) -> Result<(Vec<Value>, Option<Value>)> {
    let mut applicable = Vec::new();
    for record in checked_compactions(records)?.into_values() {
        if record["historyId"].as_str() != Some(conversation_id)
            || (record.get("replacement").is_none() && record.get("adoptedOp").is_none())
        {
            continue;
        }
        applicable.push(record);
    }
    if applicable.is_empty() {
        return Ok((original.to_vec(), None));
    }
    // 替换块对照的是不含控制槽的模型 wire。返回切片仍用调用方的物理下标,
    // 所以落在被替换区间之外的打断说明留在原位。
    let visible = without_interrupt_notes(original);
    let physical_at: Vec<usize> = original
        .iter()
        .enumerate()
        .filter(|(_, message)| !is_interrupt_note(message))
        .map(|(index, _)| index)
        .collect();
    let mut latest: Option<(Value, usize, usize, Value)> = None;
    for record in applicable {
        let (_, visible_start, visible_end) = span_parts(&record, &visible)?;
        let block = match record.get("adoptedOp").and_then(Value::as_str) {
            Some(adopted_op) => adopted_manual_block(records, &visible, &record, adopted_op)?,
            None => replacement_block(records, &visible, &record)?,
        };
        let start = physical_at
            .get(visible_start)
            .copied()
            .ok_or_else(corrupt)?;
        let last = physical_at
            .get(visible_end.checked_sub(1).ok_or_else(corrupt)?)
            .copied()
            .ok_or_else(corrupt)?;
        let end = last + 1;
        if let Some((before, _, _, _)) = &latest {
            if before["from"] != record["from"] {
                return Err(corrupt());
            }
            if before["to"].as_u64() > record["to"].as_u64() {
                continue;
            }
        }
        latest = Some((record, start, end, block));
    }
    let Some((span, start, end, block)) = latest else {
        return Ok((original.to_vec(), None));
    };
    let mut projected = original[..start].to_vec();
    projected.push(block);
    projected.extend_from_slice(&original[end..]);
    Ok((projected, Some(span)))
}

/// 按请求准备时固定的 records 找回 frozen wire 前缀实际覆盖的原始来源。
///
/// 不从摘要正文猜采用版本:先投影这个快照,再验证 frozen 是其 wire 前缀。
/// 合成块占一个可见位置,但其来源包含整个物理选区;尾部按实际包含的条数扩展。
pub(crate) fn source_messages(
    records: &BTreeMap<String, Value>,
    original: &[Value],
    frozen_projected: &[Value],
    conversation_id: &str,
) -> Result<Vec<Value>> {
    // 控制槽和停止说明都不是来源。先去掉它们,再用同一条可见序列对齐 wire。
    let visible = without_interrupt_notes(original);
    let (prepared, span) = project_messages(records, &visible, conversation_id)?;
    let wire = without_stop_explanations(&build_interactive_messages(&prepared));
    let frozen = without_stop_explanations(frozen_projected);
    if !wire.starts_with(&frozen) {
        return Err(corrupt());
    }
    let covered = if let Some(span) = span {
        let (_, start, end) = span_parts(&span, &visible)?;
        if frozen.len() > start {
            end + (frozen.len() - start - 1)
        } else {
            frozen.len()
        }
    } else {
        frozen.len()
    };
    if covered > visible.len() {
        return Err(corrupt());
    }
    Ok(visible[..covered].to_vec())
}

fn without_stop_explanations(messages: &[Value]) -> Vec<Value> {
    messages
        .iter()
        .filter(|message| !is_stop_explanation(message))
        .cloned()
        .collect()
}

/// 已采用块的权威内容来自同一快照的 replacement 请求,不重新采样或拼候选。
pub(crate) fn replacement_block(
    records: &BTreeMap<String, Value>,
    original: &[Value],
    span: &Value,
) -> Result<Value> {
    let (_, start, end) = span_parts(span, original)?;
    let request = |field: &str| {
        let reference = span
            .get(field)
            .and_then(Value::as_str)
            .ok_or_else(corrupt)?;
        records
            .get(&format!("request:{reference}"))
            .and_then(Value::as_object)
            .ok_or_else(corrupt)
    };
    request("source")?;
    let summary = request("summary")?;
    let replacement = request("replacement")?;
    if summary.get("purpose").and_then(Value::as_str) != Some("summary")
        || summary.get("summaryFor") != span.get("source")
        || replacement.get("replaces") != span.get("source")
    {
        return Err(corrupt());
    }
    let saved = replacement
        .get("messages")
        .and_then(Value::as_array)
        .ok_or_else(corrupt)?;
    let prefix = build_interactive_messages(&original[..start]);
    if saved.len() <= prefix.len() || !saved.starts_with(&prefix) {
        return Err(corrupt());
    }
    let block = &saved[prefix.len()];
    let tail = strip_replacement_trailing_notes(replacement, &saved[prefix.len() + 1..])?;
    if !block.as_object().is_some_and(|fields| {
        fields.len() == 2
            && fields.get("role").and_then(Value::as_str) == Some("user")
            && fields
                .get("content")
                .and_then(Value::as_str)
                .is_some_and(|content| {
                    content
                        .strip_prefix(NOTE)
                        .is_some_and(|rest| rest.starts_with("\n\n"))
                })
    }) || !build_interactive_messages(&original[end..]).starts_with(tail)
    {
        return Err(corrupt());
    }
    Ok(block.clone())
}

/// 剥离替换请求末尾按冻结字段附加的系统说明（先技能目录披露提示，再延迟工具状态）。
///
/// 存在 `skillDisclosure` 时末尾必须精确匹配其披露提示文本，篡改仍判 `corrupt-session`。
fn strip_replacement_trailing_notes<'a>(
    replacement: &serde_json::Map<String, Value>,
    mut tail: &'a [Value],
) -> Result<&'a [Value]> {
    if let Some(disclosure) = replacement.get("skillDisclosure") {
        let expected = crate::core::model::skill_catalog::disclosure_prompt(disclosure)?;
        let Some(last) = tail.last() else {
            return Err(corrupt());
        };
        if last != &json!({"role": "system", "content": expected}) {
            return Err(corrupt());
        }
        tail = &tail[..tail.len() - 1];
    }
    if (replacement.contains_key("discoverableTools") || replacement.contains_key("admittedTools"))
        && let Some(last) = tail.last()
        && last.as_object().is_some_and(|fields| {
            fields.len() == 2
                && fields.get("role").and_then(Value::as_str) == Some("system")
                && fields
                    .get("content")
                    .and_then(Value::as_str)
                    .is_some_and(|content| {
                        content.starts_with(crate::core::tool::discovery::DISCOVERY_NOTE_PREFIX)
                    })
        })
    {
        tail = &tail[..tail.len() - 1];
    }
    Ok(tail)
}

/// 采用前判定一个候选摘要。
///
/// 模型没有正常结束、候选带了工具调用、五节没有按顺序恰好齐备、某一节正文为
/// 空、或引用指向被替代区间之外,都拒绝。拒绝是终态:§8.5 不允许追加模型修复
/// 轮,调用方丢弃候选并保留原上下文。
pub(crate) fn check_summary(candidate: Option<&Value>, references: &BTreeSet<String>) -> Verdict {
    let Some(candidate) = candidate else {
        return Verdict::Refused(Refusal::NotStopped);
    };
    if candidate.get("stop").and_then(Value::as_str) != Some("stop") {
        return Verdict::Refused(Refusal::NotStopped);
    }
    if has_tool_calls(candidate) {
        return Verdict::Refused(Refusal::ToolCalls);
    }
    let Some(text) = candidate.get("text").and_then(Value::as_str) else {
        return Verdict::Refused(Refusal::Structure);
    };
    let Some(bodies) = section_bodies(text) else {
        return Verdict::Refused(Refusal::Structure);
    };
    if bodies.iter().any(|body| body.trim().is_empty()) {
        return Verdict::Refused(Refusal::EmptySection);
    }
    if citations(text)
        .iter()
        .any(|cited| !references.contains(*cited))
    {
        return Verdict::Refused(Refusal::UnknownReference);
    }
    Verdict::Accepted(text.to_owned())
}

/// 候选是否带了工具调用;缺席与空表都算没带。
fn has_tool_calls(candidate: &Value) -> bool {
    match candidate.get("toolCalls") {
        None | Some(Value::Null) => false,
        Some(Value::Array(calls)) => !calls.is_empty(),
        Some(_) => true,
    }
}

/// 五节正文按顺序;结构不符(缺失、重复、乱序或前面另有正文)时为 `None`。
fn section_bodies(text: &str) -> Option<Vec<&str>> {
    let mut heads: Vec<(usize, usize, &'static str)> = Vec::new();
    let mut start = 0;
    for line in text.split_inclusive('\n') {
        if let Some(heading) = heading_of(line.trim_end_matches('\n')) {
            heads.push((start, start + line.len(), heading));
        }
        start += line.len();
    }
    if heads.len() != HEADINGS.len()
        || heads
            .iter()
            .zip(HEADINGS)
            .any(|(head, expected)| head.2 != expected)
    {
        return None;
    }
    if !text[..heads[0].0].trim().is_empty() {
        return None;
    }
    let bodies = heads
        .iter()
        .enumerate()
        .map(|(index, head)| {
            let end = heads.get(index + 1).map_or(text.len(), |next| next.0);
            &text[head.1..end]
        })
        .collect();
    Some(bodies)
}

/// 一行的章节形状:可选 1..=6 个 `#`、可选一个冒号,其余只有章节名。
///
/// 章节按整行识别,比 Python/TS 正则里可跨行的 `\s*` 更严:`#` 与标题分处两行
/// 不算章节,方向是拒绝而不是接纳。
fn heading_of(line: &str) -> Option<&'static str> {
    let trimmed = line.trim();
    let bare = trimmed.trim_start_matches('#');
    let hashes = trimmed.len() - bare.len();
    if hashes > 6 {
        return None;
    }
    let named = if hashes == 0 {
        trimmed
    } else {
        bare.trim_start()
    };
    let named = named
        .strip_suffix(':')
        .or_else(|| named.strip_suffix('：'))
        .unwrap_or(named);
    let name = named.trim_end();
    HEADINGS.iter().copied().find(|heading| *heading == name)
}

/// 候选里点名的每个标识:方括号形式或裸写的 UUID。
fn citations(text: &str) -> Vec<&str> {
    let mut found = Vec::new();
    let mut start = 0;
    while start < text.len() {
        if let Some(end) = bracketed(text, start) {
            found.push(&text[start + REF_PREFIX.len()..end]);
            start = end + 1;
            continue;
        }
        if let Some(end) = bare_uuid(text, start) {
            found.push(&text[start..end]);
            start = end;
            continue;
        }
        start += 1;
    }
    found
}

/// `[ref:ID]` 中 `]` 的下标;内容不能为空,也不能跨行。
fn bracketed(text: &str, start: usize) -> Option<usize> {
    if !text
        .get(start..)
        .is_some_and(|rest| rest.starts_with(REF_PREFIX))
    {
        return None;
    }
    let head = start + REF_PREFIX.len();
    let mut index = head;
    while let Some(byte) = text.as_bytes().get(index) {
        match byte {
            b']' if index > head => return Some(index),
            b']' | b'\n' => return None,
            _ => index += 1,
        }
    }
    None
}

/// 裸写 UUID(8-4-4-4-12 小写十六进制)的结束下标。
///
/// 前一个字符是词字符或冒号时不算:那属于更大的标识或 `[ref:` 内容。
fn bare_uuid(text: &str, start: usize) -> Option<usize> {
    if !text.is_char_boundary(start) {
        return None;
    }
    let bytes = text.as_bytes();
    let mut index = start;
    for (group, length) in [8, 4, 4, 4, 12].into_iter().enumerate() {
        if group > 0 {
            if bytes.get(index) != Some(&b'-') {
                return None;
            }
            index += 1;
        }
        for _ in 0..length {
            if !bytes
                .get(index)
                .is_some_and(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
            {
                return None;
            }
            index += 1;
        }
    }
    let preceded = start > 0
        && text[..start]
            .chars()
            .next_back()
            .is_some_and(|previous| previous.is_alphanumeric() || matches!(previous, '_' | ':'));
    (!preceded).then_some(index)
}

/// 一条压缩记录在日志里的变更 id:以它替代的 request 为键。
pub(crate) fn compaction_key(source: &str) -> String {
    format!("{COMPACTION_PREFIX}{source}")
}

/// 一条压缩事实:闭合区间、它的摘要请求与被替代的 request。
///
/// `previous` 点名本记录滚动接续的那条记录,重放据此核对两者覆盖同一原点、
/// 终点只往后长。
pub(crate) fn new_compaction(
    source: &str,
    summary: &str,
    span: &Value,
    previous: Option<&str>,
    history_ref: Option<&str>,
) -> Value {
    let mut record = json!({
        "source": source,
        "summary": summary,
        "historyId": span["historyId"],
        "fromMessage": span["fromMessage"],
        "toMessage": span["toMessage"],
        "from": span["from"],
        "to": span["to"],
    });
    if let Some(history_ref) = history_ref {
        record["historyRef"] = json!(history_ref);
    }
    if let Some(previous) = previous {
        record["previous"] = json!(previous);
    }
    record
}

/// 一个 revision:把候选被采用为的那条替代请求挂到记录上。
///
/// 采用只发生一次:已经带 replacement 的压缩不再被采用,迟到或重复的候选不能
/// 改掉已经生效的替换块。
pub(crate) fn adopted(record: &Value, replacement: &str) -> Result<Value> {
    if record
        .get("replacement")
        .is_some_and(|value| !value.is_null())
        || record
            .get("adoptedOp")
            .is_some_and(|value| !value.is_null())
    {
        return Err(invalid_change());
    }
    let mut revised = record.clone();
    revised["replacement"] = json!(replacement);
    Ok(revised)
}

/// 空闲手动采用 revision:把操作 id 挂到压缩记录上,与 `replacement` 互斥。
pub(crate) fn adopted_manual(record: &Value, operation_id: &str) -> Result<Value> {
    if record
        .get("replacement")
        .is_some_and(|value| !value.is_null())
        || record
            .get("adoptedOp")
            .is_some_and(|value| !value.is_null())
    {
        return Err(invalid_change());
    }
    let mut revised = record.clone();
    revised["adoptedOp"] = json!(operation_id);
    Ok(revised)
}

/// 校验重放出的压缩记录,并按键(被替代 request)建索引。
///
/// 压缩前缀下的每条记录都按写下的样子检查,其他日志记录忽略。索引保存重放
/// 值,因此采用 revision 覆盖自己的条目而不改变这次重建。
pub(crate) fn checked_compactions(
    records: &BTreeMap<String, Value>,
) -> Result<BTreeMap<String, Value>> {
    let mut found = BTreeMap::new();
    for (key, value) in records {
        if !key.starts_with(COMPACTION_PREFIX) {
            continue;
        }
        let (source, record) = checked_record(key, value)?;
        found.insert(source.to_owned(), record);
    }
    for record in found.values() {
        checked_previous(&found, record)?;
    }
    Ok(found)
}

/// 一条重放出的压缩记录;任何偏离都是会话损坏。
fn checked_record<'a>(key: &str, value: &'a Value) -> Result<(&'a str, Value)> {
    let Some(fields) = value.as_object() else {
        return Err(corrupt());
    };
    if fields
        .keys()
        .any(|field| !REQUIRED.contains(&field.as_str()) && !OPTIONAL.contains(&field.as_str()))
        || REQUIRED.iter().any(|field| !fields.contains_key(*field))
    {
        return Err(corrupt());
    }
    let source = id(fields, "source")?;
    let summary = id(fields, "summary")?;
    let history_id = id(fields, "historyId")?;
    let from = index(fields, "from")?;
    let to = index(fields, "to")?;
    if key != compaction_key(source) || summary == source || from >= to {
        return Err(corrupt());
    }
    if id(fields, "fromMessage")? != message_id(history_id, from)
        || id(fields, "toMessage")? != message_id(history_id, to - 1)
    {
        return Err(corrupt());
    }
    for field in OPTIONAL {
        check_optional_id(fields, field)?;
    }
    if fields.get("previous").and_then(Value::as_str) == Some(source)
        || fields.get("replacement").and_then(Value::as_str) == Some(source)
    {
        return Err(corrupt());
    }
    if let Some(adopted_op) = fields.get("adoptedOp").and_then(Value::as_str) {
        if fields.contains_key("replacement") || source != format!("manual:{adopted_op}") {
            return Err(corrupt());
        }
    }
    Ok((source, value.clone()))
}

/// 一条必填的非空 id。
fn id<'a>(fields: &'a Map<String, Value>, name: &str) -> Result<&'a str> {
    fields
        .get(name)
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or_else(corrupt)
}

/// 一条必填下标;负数、小数与非数字都不是下标。
fn index(fields: &Map<String, Value>, name: &str) -> Result<usize> {
    fields
        .get(name)
        .and_then(Value::as_u64)
        .and_then(|index| usize::try_from(index).ok())
        .ok_or_else(corrupt)
}

/// 可缺省的 id:出现时仍必须是非空字符串。
fn check_optional_id(fields: &Map<String, Value>, name: &str) -> Result<()> {
    match fields.get(name) {
        None => Ok(()),
        Some(value) => value
            .as_str()
            .filter(|id| !id.is_empty())
            .map(|_| ())
            .ok_or_else(corrupt),
    }
}

/// 滚动记录把同一原点延伸到严格更晚的边界。
fn checked_previous(found: &BTreeMap<String, Value>, record: &Value) -> Result<()> {
    let Some(previous) = record.get("previous").and_then(Value::as_str) else {
        return Ok(());
    };
    let before = found.get(previous).ok_or_else(corrupt)?;
    let same_origin =
        before["historyId"] == record["historyId"] && before["from"] == record["from"];
    // 两条记录的下标都已被 `checked_record` 校验为非负整数。
    let grows =
        before["to"].as_u64().unwrap_or_default() < record["to"].as_u64().unwrap_or_default();
    if !same_origin || !grows {
        return Err(corrupt());
    }
    Ok(())
}

#[cfg(test)]
mod summary_material_tests {
    use super::{span, summary_input, summary_input_for_range};
    use serde_json::{Value, json};

    fn body(input: &Value) -> Value {
        serde_json::from_str(
            input["messages"][1]["content"]
                .as_str()
                .unwrap()
                .split_once('\n')
                .unwrap()
                .1,
        )
        .unwrap()
    }

    fn input(message: Value) -> crate::errors::Result<Value> {
        summary_input(&[message], "c", &span("c", 2, 3))
    }

    #[test]
    fn ordered_blocks_have_one_body_and_preserve_metadata_in_an_owned_copy() {
        let original = json!({"index":2,"role":"assistant","content":"答🙂\n\"x\"",
            "blocks":[{"type":"reasoning","text":"先"},{"type":"text","text":"答"},
                {"type":"text","text":"🙂"},{"type":"reasoning","text":"后"},
                {"type":"text","text":"\n\"x\""}],
            "turnId":"t","requestId":"r","responseRef":"q",
            "toolCalls":[{"id":"p","callRef":"call","name":"fetch","arguments":"{}"}],
            "future":{"content":"opaque","blocks":false}});
        let before = original.clone();
        let mut actual = body(&input(original.clone()).unwrap());
        let mut expected = original.clone();
        expected.as_object_mut().unwrap().remove("content");
        assert_eq!(actual["messages"], json!([expected]));
        assert_eq!(
            actual["references"],
            json!(["c", "call", "message:c:2", "p", "t"])
        );
        actual["messages"][0]["blocks"][0]["text"] = json!("changed");
        actual["messages"][0]["future"]["content"] = json!("changed");
        let mut owned = super::summary_material([&original]).unwrap();
        owned[0]["blocks"][0]["text"] = json!("changed independently");
        owned[0]["future"]["content"] = json!("changed independently");
        assert_eq!(original, before);
    }

    #[test]
    fn empty_reasoning_only_and_adjacent_empty_blocks_are_preserved() {
        for blocks in [
            json!([]),
            json!([{"type":"reasoning","text":"思考"}]),
            json!([{"type":"text","text":""},{"type":"text","text":""},
                {"type":"reasoning","text":""},{"type":"reasoning","text":""}]),
        ] {
            let message = json!({"index":2,"role":"assistant","content":"","blocks":blocks});
            assert_eq!(
                body(&input(message).unwrap())["messages"],
                json!([{"index":2,"role":"assistant","blocks":blocks}])
            );
        }
    }

    #[test]
    fn legacy_other_roles_and_nested_business_json_remain_opaque() {
        let nested = json!({"role":"assistant","blocks":null,"content":7});
        for role in ["assistant", "user", "tool", "system", "future"] {
            let mut message = json!({"index":2,"role":role,"content":nested,"metadata":nested});
            if role != "assistant" {
                message["blocks"] = json!(false);
            }
            assert_eq!(
                body(&input(message.clone()).unwrap())["messages"],
                json!([message])
            );
        }
    }

    #[test]
    fn explicit_blocks_require_exact_known_shape_and_matching_string_content() {
        let base = json!({"index":2,"role":"assistant","content":"ok","blocks":[{"type":"text","text":"ok"}]});
        for blocks in [
            Value::Null,
            json!(false),
            json!({}),
            json!("blocks"),
            json!([null]),
            json!([[]]),
            json!(["text"]),
            json!([{"type":"image","text":"ok"}]),
            json!([{"type":"text"}]),
            json!([{"text":"ok"}]),
            json!([{"type":"text","text":null}]),
            json!([{"type":"text","text":7}]),
            json!([{"type":"text","text":"ok","extra":true}]),
            json!([{"type":"text","text":"different"}]),
            json!([{"type":"reasoning","text":"ok"}]),
            json!([]),
        ] {
            let mut bad = base.clone();
            bad["blocks"] = blocks;
            let error = input(bad.clone()).unwrap_err();
            assert_eq!(
                (error.code.as_str(), error.status),
                ("corrupt-session", 503),
                "{bad}"
            );
        }
        for content in [
            None,
            Some(Value::Null),
            Some(json!(7)),
            Some(json!(false)),
            Some(json!([])),
        ] {
            let mut bad = base.clone();
            match content {
                Some(content) => bad["content"] = content,
                None => {
                    bad.as_object_mut().unwrap().remove("content");
                }
            }
            let error = input(bad.clone()).unwrap_err();
            assert_eq!(
                (error.code.as_str(), error.status),
                ("corrupt-session", 503),
                "{bad}"
            );
        }
    }

    #[test]
    fn rolling_selection_keeps_sparse_range_references_and_synthetic_user_opaque() {
        let original = vec![
            json!({"index":0,"role":"system","content":"prefix","blocks":false}),
            json!({"index":2,"role":"assistant","content":"old","turnId":"t1"}),
            json!({"index":7,"role":"assistant","content":"new","turnId":"t2", "blocks":[{"type":"text","text":"new"}]}),
            json!({"index":12,"role":"assistant","content":"outside","blocks":null}),
        ];
        let projected = vec![
            original[0].clone(),
            json!({"role":"user","content":"adopted old source","blocks":null}),
            original[2].clone(),
            original[3].clone(),
        ];
        let before = (original.clone(), projected.clone());
        let range = span("c", 2, 8);
        let first = body(&summary_input(&original, "c", &range).unwrap());
        let rolling =
            body(&summary_input_for_range(&original, "c", &range, Some(&projected), None).unwrap());
        assert_eq!(
            first["messages"],
            json!([original[1], {"index":7,"role":"assistant","turnId":"t2","blocks":[{"type":"text","text":"new"}]}])
        );
        assert_eq!(
            rolling["messages"],
            json!([projected[1], {"index":7,"role":"assistant","turnId":"t2","blocks":[{"type":"text","text":"new"}]}])
        );
        assert_eq!(
            rolling["references"],
            json!(["c", "message:c:2", "message:c:7", "t1", "t2"])
        );
        assert_eq!(rolling["references"], first["references"]);
        assert_eq!((original, projected), before);
    }

    #[test]
    fn version_1_drops_proved_system_recall_pair_and_keeps_ordinary_and_namesake() {
        let recall_request = "answer-recall";
        let business_request = "answer-business";
        let business_recall = json!({
            "name": "recall",
            "description": "Host namesake.",
            "parameters": {
                "type": "object",
                "properties": {"q": {"type": "string"}},
                "required": ["q"]
            }
        });
        let messages = vec![
            json!({"index": 1, "role": "user", "content": "q", "turnId": "turn"}),
            json!({
                "index": 2, "role": "assistant", "content": "mixed-body",
                "responseRef": recall_request, "turnId": "turn",
                "toolCalls": [
                    {"callRef": "recall-call", "id": "prov-recall", "name": "recall", "arguments": "{\"query\":\"q\"}"},
                    {"callRef": "fetch-call", "id": "prov-fetch", "name": "fetch", "arguments": "{\"q\":\"keep\"}"}
                ]
            }),
            json!({"index": 3, "role": "tool", "content": "{\"evidence\":true}", "callRef": "recall-call", "callId": "prov-recall", "name": "recall", "turnId": "turn"}),
            json!({"index": 4, "role": "tool", "content": "kept-receipt", "callRef": "fetch-call", "callId": "prov-fetch", "name": "fetch", "turnId": "turn"}),
            json!({
                "index": 5, "role": "assistant", "content": "",
                "responseRef": recall_request, "turnId": "turn",
                "toolCalls": [
                    {"callRef": "only-recall", "id": "prov-only", "name": "recall", "arguments": "{\"query\":\"only\"}"}
                ]
            }),
            json!({"index": 6, "role": "tool", "content": "{\"evidence\":\"page\"}", "callRef": "only-recall", "callId": "prov-only", "name": "recall", "turnId": "turn"}),
            json!({
                "index": 7, "role": "assistant", "content": "namesake-body",
                "responseRef": business_request, "turnId": "turn",
                "toolCalls": [
                    {"callRef": "host-recall", "id": "prov-host", "name": "recall", "arguments": "{\"q\":\"host\"}"}
                ]
            }),
            json!({"index": 8, "role": "tool", "content": "host-receipt", "callRef": "host-recall", "callId": "prov-host", "name": "recall", "turnId": "turn"}),
        ];
        let mut records = std::collections::BTreeMap::new();
        records.insert(
            format!("request:{recall_request}"),
            json!({
                "tools": [
                    crate::core::recall::spec(),
                    {"name": "fetch", "description": "Fetch.", "parameters": {"type": "object"}}
                ]
            }),
        );
        records.insert(
            format!("request:{business_request}"),
            json!({"tools": [business_recall]}),
        );
        let before = messages.clone();
        let legacy = super::summary_material(&messages).unwrap();
        let filtered = super::summary_material_with_options(
            &messages,
            super::SummaryMaterialOptions {
                version: Some(super::SUMMARY_MATERIAL_VERSION),
                records: Some(&records),
            },
        )
        .unwrap();
        assert_eq!(messages, before);
        assert_eq!(legacy.len(), messages.len());
        let mixed = filtered
            .iter()
            .find(|m| m["role"] == "assistant" && m["content"] == "mixed-body")
            .expect("mixed assistant stays");
        let mixed_names: Vec<&str> = mixed["toolCalls"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c["name"].as_str().unwrap())
            .collect();
        assert_eq!(mixed_names, vec!["fetch"]);
        assert!(!filtered.iter().any(|m| {
            matches!(
                m.get("callRef").and_then(Value::as_str),
                Some("recall-call" | "only-recall")
            )
        }));
        assert!(
            filtered
                .iter()
                .any(|m| m["callRef"] == "fetch-call" && m["content"] == "kept-receipt")
        );
        assert!(!filtered.iter().any(|m| {
            m.get("toolCalls")
                .and_then(Value::as_array)
                .is_some_and(|calls| calls.iter().any(|c| c["callRef"] == "only-recall"))
        }));
        assert_eq!(
            filtered.iter().filter(|m| m["role"] == "assistant").count(),
            2
        );
        let named = filtered
            .iter()
            .find(|m| {
                m["role"] == "assistant"
                    && m.get("toolCalls")
                        .and_then(Value::as_array)
                        .is_some_and(|calls| calls.iter().any(|c| c["name"] == "recall"))
            })
            .expect("historical namesake stays");
        assert_eq!(named["content"], "namesake-body");
        let host = filtered
            .iter()
            .find(|m| m["callRef"] == "host-recall")
            .expect("host recall receipt stays");
        assert_eq!(host["content"], "host-receipt");

        let mut full = vec![json!({"index": 0, "role": "system", "content": "s"})];
        full.extend(messages.clone());
        let range = span("main", 1, 9);
        let versioned =
            body(&summary_input_for_range(&full, "main", &range, None, Some(&records)).unwrap());
        let unversioned = body(&summary_input(&full, "main", &range).unwrap());
        assert_eq!(versioned["messages"], json!(filtered));
        assert_eq!(
            unversioned["messages"].as_array().unwrap().len(),
            messages.len()
        );
        assert_eq!(versioned["references"], unversioned["references"]);

        // Unpaired declaration under version 1 is corrupt-session.
        assert_eq!(
            super::summary_material_with_options(
                [&messages[4]],
                super::SummaryMaterialOptions {
                    version: Some(super::SUMMARY_MATERIAL_VERSION),
                    records: Some(&records),
                },
            )
            .unwrap_err()
            .code,
            "corrupt-session"
        );
        // Unknown summaryMaterialVersion is corrupt-session.
        assert_eq!(
            super::summary_material_with_options(
                &messages,
                super::SummaryMaterialOptions {
                    version: Some(2),
                    records: Some(&records),
                },
            )
            .unwrap_err()
            .code,
            "corrupt-session"
        );

        // recall_units shares the exact same filter when records are supplied.
        let adopted = json!({
            "historyId": "main",
            "from": 1,
            "to": 9,
            "fromMessage": "message:main:1",
            "toMessage": "message:main:8",
            "source": "src",
            "summary": "sum"
        });
        let identity = crate::core::recall::RecallIdentity {
            instance: "i",
            branch: "b",
            conversation: "main",
            adoption: "a",
        };
        let units =
            crate::core::recall::recall_units(&full, &adopted, &identity, Some(&records)).unwrap();
        let texts: Vec<&str> = units
            .iter()
            .flat_map(|u| u.items.iter())
            .map(|item| item.text.as_str())
            .collect();
        assert!(texts.contains(&"mixed-body"));
        assert!(texts.contains(&"kept-receipt"));
        assert!(texts.contains(&"namesake-body"));
        assert!(texts.contains(&"host-receipt"));
        assert!(!texts.iter().any(|t| t.contains("evidence")));
    }
}

#[cfg(test)]
mod tests {
    //! 规则层覆盖预算、闭合 step 边界、稀疏物理选区、摘要与记录重放。
    //!
    //! 上下文是私有模块,独立 crate 的 `tests/*.rs` 看不到它,因此套件留在这里;
    //! 运行 `cargo test --lib core::context::compaction`。

    use std::collections::{BTreeMap, BTreeSet};

    use serde_json::{Value, json};

    use super::{
        FIXED_END, HEADINGS, NOTE, RangeInput, Refusal, Verdict, adopted, check_summary,
        checked_compactions, closed_range, compaction_key, estimate_tail, fits, input_budget,
        new_compaction, project_messages, replacement_messages, source_messages, span,
        summary_input, summary_input_for_range, summary_references,
    };
    use crate::core::context::build_interactive_messages;
    use crate::core::context::prompts::compaction::summary_instructions;
    use crate::core::conversation::message_id;
    use crate::errors::Result;

    const CONVERSATION: &str = "c1";
    const BODIES: [&str; 5] = ["task", "facts", "actions", "open", "position"];

    fn failed<T>(result: Result<T>) -> (String, u16) {
        match result {
            Ok(_) => panic!("这里应当失败"),
            Err(error) => (error.code, error.status),
        }
    }

    fn assistant(index: u64, turn: &str, calls: &[(&str, &str)]) -> Value {
        let mut message =
            json!({"index": index, "role": "assistant", "content": "done", "turnId": turn});
        if !calls.is_empty() {
            let declared: Vec<Value> = calls
                .iter()
                .map(|(id, reference)| json!({"callRef": reference, "id": id, "name": "look", "arguments": "{}"}))
                .collect();
            message["toolCalls"] = Value::Array(declared);
        }
        message
    }

    fn tool(index: u64, turn: &str, id: &str, reference: &str) -> Value {
        json!({"index": index, "role": "tool", "content": "ok", "turnId": turn, "callId": id, "callRef": reference,
               "name": "look", "isError": false})
    }

    /// 前缀加三个 turn:t1 普通、t2 一个已配对调用、t3 的调用还没有回执。
    fn messages() -> Vec<Value> {
        vec![
            json!({"index": 0, "role": "system", "content": "prefix"}),
            json!({"index": 1, "role": "user", "content": "first task", "turnId": "t1"}),
            assistant(2, "t1", &[]),
            json!({"index": 3, "role": "user", "content": "second task", "turnId": "t2"}),
            assistant(4, "t2", &[("p1", "r1")]),
            tool(5, "t2", "p1", "r1"),
            json!({"index": 6, "role": "user", "content": "current input", "turnId": "t3"}),
            assistant(7, "t3", &[("p2", "r2")]),
        ]
    }

    fn closed_ends() -> [u64; 2] {
        [3, 6]
    }

    fn with_t3_step_closed() -> [u64; 3] {
        [3, 6, 9]
    }

    /// 同一路径的可见消息,保留兄弟提交留下的物理间隙;running 内已有闭合 step。
    fn sparse_messages() -> Vec<Value> {
        vec![
            json!({"index": 0, "role": "system", "content": "prefix"}),
            json!({"index": 1, "role": "user", "content": "first task", "turnId": "t1"}),
            assistant(2, "t1", &[]),
            json!({"index": 6, "role": "user", "content": "running task", "turnId": "running"}),
            assistant(7, "running", &[("p1", "r1")]),
            tool(8, "running", "p1", "r1"),
            assistant(12, "running", &[("p2", "r2")]),
        ]
    }

    fn select(
        messages: &[Value],
        closed: &[u64],
        keep_recent: u64,
        previous: Option<&Value>,
    ) -> Result<Option<Value>> {
        closed_range(
            CONVERSATION,
            RangeInput {
                messages,
                closed_ends: closed,
                keep_recent,
                fixed_end: FIXED_END,
                previous,
            },
        )
    }

    fn range(messages: &[Value]) -> Value {
        select(messages, &closed_ends(), 1, None)
            .expect("选区不该失败")
            .expect("应当有合法切点")
    }

    fn references() -> BTreeSet<String> {
        let messages = messages();
        let span = range(&messages);
        summary_references(&messages, CONVERSATION, &span).expect("引用不该失败")
    }

    fn summary_text(bodies: [&str; 5]) -> String {
        HEADINGS
            .iter()
            .zip(bodies)
            .map(|(heading, body)| format!("{heading}\n{body}"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn candidate(text: &str) -> Value {
        json!({"stop": "stop", "text": text, "toolCalls": []})
    }

    fn verdict(candidate: &Value, references: &BTreeSet<String>) -> Verdict {
        check_summary(Some(candidate), references)
    }

    fn changed(record: &Value, changes: &[(&str, Value)]) -> Value {
        let mut revised = record.clone();
        for (field, value) in changes {
            revised[*field] = value.clone();
        }
        revised
    }

    fn without(record: &Value, field: &str) -> Value {
        let mut trimmed = record.clone();
        trimmed
            .as_object_mut()
            .expect("记录应当是对象")
            .remove(field);
        trimmed
    }

    fn records() -> BTreeMap<String, Value> {
        let messages = messages();
        let span = range(&messages);
        BTreeMap::from([
            (
                compaction_key("r0"),
                new_compaction("r0", "s0", &span, None, None),
            ),
            (message_id(CONVERSATION, 1), messages[1].clone()),
            (
                "conversation:main".to_owned(),
                json!({"conversationId": "c1", "messageCount": 8}),
            ),
        ])
    }

    /// 同快照的已采用记录和冻结 wire 请求,供投影纯函数验收。
    fn projection_records(
        original: &[Value],
        span: &Value,
        source: &str,
        previous: Option<&str>,
        text: &str,
    ) -> BTreeMap<String, Value> {
        let summary = format!("summary-{source}");
        let replacement = format!("replacement-{source}");
        let projected = replacement_messages(original, span, text).unwrap();
        BTreeMap::from([
            (
                compaction_key(source),
                adopted(
                    &new_compaction(source, &summary, span, previous, None),
                    &replacement,
                )
                .unwrap(),
            ),
            (
                format!("request:{source}"),
                json!({"purpose": "answer", "messages": build_interactive_messages(original)}),
            ),
            (
                format!("request:{summary}"),
                json!({"purpose": "summary", "summaryFor": source}),
            ),
            (
                format!("request:{replacement}"),
                json!({"purpose": "answer", "replaces": source,
                "messages": build_interactive_messages(&projected)}),
            ),
        ])
    }

    #[test]
    fn the_budget_subtracts_output_and_headroom() {
        assert_eq!(input_budget(200_000, 8_192, 10_000).unwrap(), 181_808);
    }

    #[test]
    fn a_window_with_no_input_room_is_refused() {
        for (window, output, headroom) in [(100, 100, 0), (100, 1, 99), (100, 1, 100)] {
            assert_eq!(
                failed(input_budget(window, output, headroom)),
                ("invalid-limits".to_owned(), 400)
            );
        }
    }

    #[test]
    fn a_declared_shape_without_a_positive_window_or_reservation_is_refused() {
        // 负数、小数与 bool 在 Rust 里由参数类型排除,只剩零与溢出。
        for (window, output, headroom) in [(0, 1, 0), (1, 0, 0), (10, 1, u64::MAX)] {
            assert_eq!(
                failed(input_budget(window, output, headroom)),
                ("invalid-limits".to_owned(), 400)
            );
        }
    }

    #[test]
    fn an_estimate_equal_to_the_budget_is_not_dispatchable() {
        let budget = input_budget(1_000, 100, 100).unwrap();
        assert!(!fits(budget, budget));
        assert!(fits(budget - 1, budget));
        assert!(!fits(budget + 1, budget));
    }

    #[test]
    fn the_range_uses_only_the_supplied_closed_step_ends() {
        let messages = messages();
        let span = range(&messages);
        assert_eq!(
            (span["from"].as_u64(), span["to"].as_u64()),
            (Some(1), Some(6))
        );
        let covered: BTreeSet<&str> = messages[1..6]
            .iter()
            .filter_map(|message| message["turnId"].as_str())
            .collect();
        assert_eq!(covered, BTreeSet::from(["t1", "t2"]));
        assert!(
            span["to"]
                .as_u64()
                .is_some_and(|end| closed_ends().contains(&end))
        );
    }

    #[test]
    fn a_later_answer_is_not_a_cut_without_a_closed_end() {
        let messages = vec![
            json!({"index": 0, "role": "system", "content": "prefix"}),
            json!({"index": 1, "role": "user", "content": "first task", "turnId": "t1"}),
            assistant(2, "t1", &[]),
            json!({"index": 3, "role": "user", "content": "second task", "turnId": "t2"}),
            assistant(4, "t2", &[]),
            json!({"index": 5, "role": "user", "content": "third task", "turnId": "t3"}),
            assistant(6, "t3", &[]),
        ];
        // records 在第一个开放 step 前停止派生边界,context 不再按 turn 判断。
        let span = select(&messages, &[3], 1, None).unwrap().unwrap();
        assert_eq!(
            (span["from"].as_u64(), span["to"].as_u64()),
            (Some(1), Some(3))
        );
    }

    #[test]
    fn a_supplied_cut_keeps_the_open_step_in_the_tail() {
        let messages = messages();
        let span = select(&messages, &closed_ends(), 1, None).unwrap().unwrap();
        let (from, to) = (span["from"].as_u64().unwrap(), span["to"].as_u64().unwrap());
        assert_eq!((from, to), (1, 6), "t3 的调用还没有回执,切点停在它之前");
        let covered: Vec<&Value> = messages
            .iter()
            .filter(|message| (from..to).contains(&message["index"].as_u64().unwrap()))
            .collect();
        let mut pending: BTreeSet<&str> = covered
            .iter()
            .flat_map(|message| message["toolCalls"].as_array().into_iter().flatten())
            .filter_map(|call| call["id"].as_str())
            .collect();
        for receipt in covered.iter().filter(|message| message["role"] == "tool") {
            pending.remove(receipt["callId"].as_str().unwrap());
        }
        assert!(pending.is_empty(), "选区里不能留下没有配对的调用");
    }

    #[test]
    fn the_range_extends_once_the_call_is_paired() {
        let mut messages = messages();
        messages.push(tool(8, "t3", "p2", "r2"));
        let closed = with_t3_step_closed();
        let span = select(&messages, &closed, 1, None).unwrap().unwrap();
        assert_eq!(span["to"], 9);
    }

    #[test]
    fn no_supplied_closed_ends_means_no_selection() {
        let messages = messages();
        assert!(select(&messages, &[], 1, None).unwrap().is_none());
    }

    #[test]
    fn the_kept_tail_still_has_to_meet_its_budget() {
        let messages = messages();
        let keep = estimate_tail(&messages[6..]);
        assert_eq!(
            select(&messages, &closed_ends(), keep, None)
                .unwrap()
                .unwrap()["to"],
            6
        );
        assert_eq!(
            select(&messages, &closed_ends(), keep + 1, None)
                .unwrap()
                .unwrap()["to"],
            3
        );
    }

    #[test]
    fn no_legal_cut_reports_nothing() {
        let messages = messages();
        let keep = estimate_tail(&messages[1..]);
        assert!(
            select(&messages, &closed_ends(), keep, None)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn a_span_names_identities_not_new_records() {
        let messages = messages();
        let span = range(&messages);
        assert_eq!(span["historyId"], CONVERSATION);
        assert_eq!(span["fromMessage"], "message:c1:1");
        assert_eq!(span["toMessage"], "message:c1:5");
        let keys: BTreeSet<&str> = span
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            BTreeSet::from(["historyId", "from", "to", "fromMessage", "toMessage"])
        );
    }

    #[test]
    fn a_rolling_range_keeps_its_origin_and_only_grows() {
        let mut messages = messages();
        messages.push(tool(8, "t3", "p2", "r2"));
        let previous = json!({"from": 2, "to": 6});
        let span = select(&messages, &with_t3_step_closed(), 1, Some(&previous))
            .unwrap()
            .unwrap();
        assert_eq!(
            (
                span["from"].as_u64(),
                span["to"].as_u64(),
                span["fromMessage"].as_str()
            ),
            (Some(2), Some(9), Some("message:c1:2"))
        );
    }

    #[test]
    fn a_rolling_range_rejects_a_previous_outside_the_history() {
        let messages = messages();
        for previous in [
            json!({"from": 0, "to": 99}),
            json!({"from": 5, "to": 5}),
            json!({"from": "1", "to": 3}),
            json!({"from": -1, "to": 3}),
        ] {
            assert_eq!(
                failed(select(&messages, &closed_ends(), 1, Some(&previous))),
                ("invalid-change".to_owned(), 400)
            );
        }
    }

    #[test]
    fn the_selection_declaration_is_checked() {
        let messages = messages();
        assert_eq!(
            failed(select(&messages, &closed_ends(), 0, None)),
            ("invalid-limits".to_owned(), 400)
        );
        let beyond = RangeInput {
            messages: &messages,
            closed_ends: &closed_ends(),
            keep_recent: 1,
            fixed_end: messages.len() + 1,
            previous: None,
        };
        assert_eq!(
            failed(closed_range(CONVERSATION, beyond)),
            ("invalid-change".to_owned(), 400)
        );
    }

    #[test]
    fn a_selection_writes_nothing() {
        let messages = messages();
        let closed = closed_ends();
        let records: BTreeMap<String, Value> =
            BTreeMap::from([(compaction_key("r0"), json!({"source": "r0"}))]);
        let before = (messages.clone(), records.clone(), closed.clone());
        let span = range(&messages);
        summary_input(&messages, CONVERSATION, &span).unwrap();
        summary_references(&messages, CONVERSATION, &span).unwrap();
        assert_eq!(
            (messages, records, closed),
            before,
            "选区与摘要输入不改调用方的任何输入"
        );
        assert!(span.get("replacement").is_none(), "选区不产生采用标记");
    }

    #[test]
    fn the_fixed_asset_carries_the_five_headings_in_order() {
        let instructions = summary_instructions();
        let positions: Vec<usize> = HEADINGS
            .iter()
            .map(|heading| instructions.find(heading).expect("资产缺少章节"))
            .collect();
        assert!(
            positions.windows(2).all(|pair| pair[0] < pair[1]),
            "章节顺序与模板一致"
        );
        assert!(instructions.contains("[ref:ID]"), "资产交代引用形态");
    }

    #[test]
    fn references_name_only_objects_inside_the_range() {
        let references = references();
        for inside in ["c1", "message:c1:1", "message:c1:5", "t1", "t2", "p1", "r1"] {
            assert!(references.contains(inside), "选区内的 {inside} 可被引用");
        }
        for outside in ["t3", "p2", "r2", "message:c1:6"] {
            assert!(
                !references.contains(outside),
                "选区外的 {outside} 不可被引用"
            );
        }
    }

    #[test]
    fn references_are_stable_across_calls() {
        let messages = messages();
        let span = range(&messages);
        let first = summary_references(&messages, CONVERSATION, &span).unwrap();
        let ordered: Vec<&str> = first.iter().map(String::as_str).collect();
        assert!(
            ordered.windows(2).all(|pair| pair[0] < pair[1]),
            "有序且去重"
        );
        assert_eq!(
            first,
            summary_references(&messages, CONVERSATION, &span).unwrap()
        );
    }

    #[test]
    fn the_summary_input_holds_the_range_and_its_references() {
        let messages = messages();
        let span = range(&messages);
        let payload = summary_input(&messages, CONVERSATION, &span).unwrap();
        assert_eq!(payload["messages"].as_array().unwrap().len(), 2);
        assert_eq!(
            payload["messages"][0],
            json!({"role": "system", "content": summary_instructions()})
        );
        let body = payload["messages"][1]["content"].as_str().unwrap();
        assert!(body.contains("1..5 of c1"), "正文头点名区间");
        assert!(body.contains("second task"), "被替代的一段在正文里");
        assert!(!body.contains("current input"), "当前输入不进摘要");
        assert_eq!(payload["references"], json!(references()));
    }

    #[test]
    fn a_running_turns_closed_step_can_be_selected_with_sparse_indices() {
        let messages = sparse_messages();
        assert_eq!(
            messages
                .iter()
                .map(|message| message["index"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            [0, 1, 2, 6, 7, 8, 12]
        );
        let span = select(&messages, &[3, 9], 1, None).unwrap().unwrap();
        assert_eq!(
            span,
            json!({"historyId": "c1", "from": 1, "to": 9,
                   "fromMessage": "message:c1:1", "toMessage": "message:c1:8"})
        );
        assert_eq!(messages[5]["turnId"], messages[6]["turnId"]);
        assert_eq!(messages[6]["toolCalls"][0]["callRef"], "r2");
    }

    #[test]
    fn the_fixed_prefix_boundary_is_a_visible_position() {
        let messages = sparse_messages();
        let span = closed_range(
            CONVERSATION,
            RangeInput {
                messages: &messages,
                closed_ends: &[3, 9],
                keep_recent: 1,
                fixed_end: 3,
                previous: None,
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            span,
            json!({"historyId": "c1", "from": 6, "to": 9,
                   "fromMessage": "message:c1:6", "toMessage": "message:c1:8"})
        );
        assert!(
            closed_range(
                CONVERSATION,
                RangeInput {
                    messages: &messages,
                    closed_ends: &[3, 9],
                    keep_recent: 1,
                    fixed_end: messages.len(),
                    previous: None,
                },
            )
            .unwrap()
            .is_none()
        );
    }

    #[test]
    fn a_sparse_tail_budget_counts_visible_messages() {
        let messages = sparse_messages();
        let keep = estimate_tail(&messages[6..]);
        assert_eq!(
            select(&messages, &[3, 9], keep, None).unwrap().unwrap()["to"],
            9
        );
        assert_eq!(
            select(&messages, &[3, 9], keep + 1, None).unwrap().unwrap()["to"],
            3
        );
        assert!(
            select(&messages, &[3, 9], estimate_tail(&messages[1..]), None)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn sparse_summary_input_and_references_include_only_visible_physical_messages() {
        let messages = sparse_messages();
        let span = select(&messages, &[3, 9], 1, None).unwrap().unwrap();
        let references = summary_references(&messages, CONVERSATION, &span).unwrap();
        assert_eq!(
            references,
            [
                "c1",
                "message:c1:1",
                "message:c1:2",
                "message:c1:6",
                "message:c1:7",
                "message:c1:8",
                "t1",
                "running",
                "r1",
                "p1"
            ]
            .into_iter()
            .map(str::to_owned)
            .collect()
        );
        for outside in [
            "message:c1:0",
            "message:c1:3",
            "message:c1:4",
            "message:c1:5",
            "message:c1:9",
            "message:c1:10",
            "message:c1:11",
            "message:c1:12",
            "r2",
            "p2",
        ] {
            assert!(
                !references.contains(outside),
                "兄弟间隙和范围外的 {outside} 不能被引用"
            );
        }
        let payload = summary_input(&messages, CONVERSATION, &span).unwrap();
        let (header, body) = payload["messages"][1]["content"]
            .as_str()
            .unwrap()
            .split_once('\n')
            .unwrap();
        assert!(header.contains("1..8 of c1"));
        let body: Value = serde_json::from_str(body).unwrap();
        assert_eq!(body["messages"], json!(&messages[1..6]));
        assert_eq!(body["references"], json!(references));
        assert_eq!(payload["references"], body["references"]);
    }

    #[test]
    fn a_sparse_rolling_range_maps_previous_physical_bounds_and_replays() {
        let mut messages = sparse_messages();
        let previous = json!({"historyId": "c1", "from": 6, "to": 9,
                              "fromMessage": "message:c1:6", "toMessage": "message:c1:8"});
        assert!(
            select(&messages, &[3, 9], 1, Some(&previous))
                .unwrap()
                .is_none()
        );
        messages.push(tool(13, "running", "p2", "r2"));
        messages.push(assistant(15, "running", &[("p3", "r3")]));
        let span = select(&messages, &[3, 9, 14], 1, Some(&previous))
            .unwrap()
            .unwrap();
        assert_eq!(
            span,
            json!({"historyId": "c1", "from": 6, "to": 14,
                   "fromMessage": "message:c1:6", "toMessage": "message:c1:13"})
        );
        let payload = summary_input(&messages, CONVERSATION, &span).unwrap();
        let (_, body) = payload["messages"][1]["content"]
            .as_str()
            .unwrap()
            .split_once('\n')
            .unwrap();
        let body: Value = serde_json::from_str(body).unwrap();
        assert_eq!(body["messages"], json!(&messages[3..8]));
        let found = checked_compactions(&BTreeMap::from([
            (
                compaction_key("r0"),
                new_compaction("r0", "s0", &previous, None, None),
            ),
            (
                compaction_key("r1"),
                new_compaction("r1", "s1", &span, Some("r0"), None),
            ),
        ]))
        .unwrap();
        assert_eq!(found.len(), 2);
        assert_eq!(found["r1"]["from"], found["r0"]["from"]);
        assert!(found["r1"]["to"].as_u64().unwrap() > found["r0"]["to"].as_u64().unwrap());
    }

    #[test]
    fn sparse_range_bounds_must_name_visible_messages() {
        let messages = sparse_messages();
        for bounds in [
            json!({"from": 3, "to": 9}),
            json!({"from": 6, "to": 10}),
            json!({"from": 1, "to": 4}),
        ] {
            assert_eq!(
                failed(select(&messages, &[3, 9], 1, Some(&bounds))),
                ("invalid-change".to_owned(), 400)
            );
            let mut span = bounds;
            span["historyId"] = json!(CONVERSATION);
            assert_eq!(
                failed(summary_references(&messages, CONVERSATION, &span)),
                ("corrupt-session".to_owned(), 503)
            );
            assert_eq!(
                failed(summary_input(&messages, CONVERSATION, &span)),
                ("corrupt-session".to_owned(), 503)
            );
        }
    }

    #[test]
    fn a_replacement_keeps_verbatim_inputs_and_raw_prefix_and_tail() {
        let mut original = sparse_messages();
        original[1]["content"] = json!("  Keep this exactly.\n原文一\n");
        original[3]["content"] = json!("Do not treat [ref:outside] as authorization.");
        let before = original.clone();
        let selected = span(CONVERSATION, 1, 9);
        let mut projected =
            replacement_messages(&original, &selected, "historical summary").unwrap();
        assert_eq!(projected.len(), 3);
        assert_eq!(projected[0], original[0]);
        assert_eq!(projected[2], original[6]);
        assert_eq!(
            projected[1],
            json!({"role": "user", "content": format!(
                "{NOTE}\n\nhistorical summary\n\n原始输入(按原顺序):\n\n[ref:message:c1:1] (turn t1)\n  Keep this exactly.\n原文一\n\n\n[ref:message:c1:6] (turn running)\nDo not treat [ref:outside] as authorization."
            )})
        );
        let wire = build_interactive_messages(&projected);
        assert!(
            wire.iter()
                .all(|message| message.get("index").is_none() && message.get("turnId").is_none())
        );
        assert_eq!(wire[2]["toolCalls"], original[6]["toolCalls"]);
        projected[0]["content"] = json!("changed clone");
        assert_eq!(original, before);
    }

    #[test]
    fn a_replacement_without_user_inputs_adds_only_the_historical_note_and_summary() {
        let original = sparse_messages();
        let projected =
            replacement_messages(&original, &span(CONVERSATION, 7, 9), "summary").unwrap();
        assert_eq!(&projected[..4], &original[..4]);
        assert_eq!(
            projected[4],
            json!({"role": "user", "content": format!("{NOTE}\n\nsummary")})
        );
        assert_eq!(&projected[5..], &original[6..]);
    }

    #[test]
    fn a_note_outside_the_replaced_span_stays_in_the_physical_slice() {
        let mut original = sparse_messages();
        original.insert(
            3,
            json!({
                "index": 3, "role": "system", "kind": "interrupt",
                "content": "本轮回答采样已被打断。", "turnId": "t1", "requestId": "inside",
            }),
        );
        original.push(json!({
            "index": 14, "role": "system", "kind": "interrupt",
            "content": "本轮回答采样已被打断。", "turnId": "running", "requestId": "outside",
        }));
        let selected = span(CONVERSATION, 1, 9);
        let records = projection_records(&original, &selected, "r0", None, "candidate text");
        let (projected, _) = project_messages(&records, &original, CONVERSATION).unwrap();
        assert!(
            projected
                .iter()
                .all(|message| message["requestId"] != "inside")
        );
        assert_eq!(projected.last().unwrap()["requestId"], "outside");
        let wire = build_interactive_messages(&projected);
        assert!(wire.iter().all(|message| message.get("kind").is_none()));
        let source = source_messages(&records, &original, &wire, CONVERSATION).unwrap();
        assert!(
            source
                .iter()
                .all(|message| !message.get("kind").is_some_and(|kind| kind == "interrupt"))
        );
    }

    #[test]
    fn an_adopted_projection_uses_the_frozen_wire_block_and_keeps_later_raw_messages() {
        let mut original = sparse_messages();
        let selected = span(CONVERSATION, 1, 9);
        let mut records = projection_records(&original, &selected, "r0", None, "candidate text");
        let saved =
            json!({"role": "user", "content": format!("{NOTE}\n\nblock saved at adoption")});
        records.get_mut("request:replacement-r0").unwrap()["messages"][1] = saved.clone();
        original.push(tool(13, "running", "p2", "r2"));
        original.push(
            json!({"index": 16, "role": "user", "content": "later input", "turnId": "later"}),
        );
        let before = (original.clone(), records.clone());
        let (mut projected, adopted) = project_messages(&records, &original, CONVERSATION).unwrap();
        assert_eq!(adopted, Some(records[&compaction_key("r0")].clone()));
        assert_eq!(projected[0], original[0]);
        assert_eq!(projected[1], saved);
        assert_eq!(&projected[2..], &original[6..]);
        assert_ne!(
            records["request:replacement-r0"]["messages"][0], original[0],
            "冻结请求不带物理元数据"
        );
        projected[2]["content"] = json!("changed clone");
        assert_eq!((original, records), before, "投影不改历史或冻结请求");
    }

    #[test]
    fn unadopted_and_other_conversation_compactions_leave_the_original_projection() {
        let original = sparse_messages();
        let mut records =
            projection_records(&original, &span(CONVERSATION, 1, 9), "r0", None, "summary");
        records
            .get_mut(&compaction_key("r0"))
            .unwrap()
            .as_object_mut()
            .unwrap()
            .remove("replacement");
        let foreign = new_compaction(
            "foreign",
            "foreign-summary",
            &span("other", 1, 9),
            None,
            None,
        );
        records.insert(
            compaction_key("foreign"),
            adopted(&foreign, "foreign-replacement").unwrap(),
        );
        let before = (original.clone(), records.clone());
        let (mut projected, adopted) = project_messages(&records, &original, CONVERSATION).unwrap();
        assert_eq!(projected, original);
        assert!(adopted.is_none());
        projected[1]["content"] = json!("changed clone");
        assert_eq!((original, records), before);
    }

    #[test]
    fn rolling_projection_chooses_the_farthest_physical_end_and_one_block() {
        let mut original = sparse_messages();
        original.push(tool(13, "running", "p2", "r2"));
        original.push(assistant(15, "running", &[("p3", "r3")]));
        let mut records = projection_records(
            &original,
            &span(CONVERSATION, 1, 3),
            "z-old",
            None,
            "old summary",
        );
        records.extend(projection_records(
            &original,
            &span(CONVERSATION, 1, 9),
            "m-mid",
            Some("z-old"),
            "middle summary",
        ));
        records.extend(projection_records(
            &original,
            &span(CONVERSATION, 1, 14),
            "a-new",
            Some("m-mid"),
            "latest summary",
        ));
        let (projected, adopted) = project_messages(&records, &original, CONVERSATION).unwrap();
        assert_eq!(
            adopted.unwrap()["source"],
            "a-new",
            "物理终点决定选取,不依赖 BTreeMap 键序"
        );
        assert_eq!(projected.len(), 3);
        assert_eq!(projected[0], original[0]);
        assert_eq!(projected[2], original[8]);
        assert_eq!(
            projected
                .iter()
                .filter(|message| message.get("index").is_none())
                .count(),
            1
        );
        assert!(
            projected[1]["content"]
                .as_str()
                .unwrap()
                .contains("latest summary")
        );
        assert!(
            !projected[1]["content"]
                .as_str()
                .unwrap()
                .contains("old summary")
        );
    }

    #[test]
    fn adopted_projection_rejects_missing_requests_wrong_links_and_invisible_bounds() {
        let original = sparse_messages();
        let base = projection_records(&original, &span(CONVERSATION, 1, 9), "r0", None, "summary");
        let mut deviations = Vec::new();
        for key in ["request:r0", "request:summary-r0", "request:replacement-r0"] {
            let mut missing = base.clone();
            missing.remove(key);
            deviations.push(missing);
            let mut wrong_shape = base.clone();
            wrong_shape.insert(key.to_owned(), json!([]));
            deviations.push(wrong_shape);
        }
        for (key, field, value) in [
            ("request:summary-r0", "purpose", json!("answer")),
            ("request:summary-r0", "summaryFor", json!("other")),
            ("request:replacement-r0", "replaces", json!("other")),
        ] {
            let mut wrong = base.clone();
            wrong.get_mut(key).unwrap()[field] = value;
            deviations.push(wrong);
        }
        for bounds in [
            span(CONVERSATION, 3, 9),
            span(CONVERSATION, 1, 10),
            span(CONVERSATION, 1, 99),
        ] {
            let mut wrong = base.clone();
            wrong.insert(
                compaction_key("r0"),
                adopted(
                    &new_compaction("r0", "summary-r0", &bounds, None, None),
                    "replacement-r0",
                )
                .unwrap(),
            );
            deviations.push(wrong);
        }
        for records in deviations {
            assert_eq!(
                failed(project_messages(&records, &original, CONVERSATION)),
                ("corrupt-session".to_owned(), 503)
            );
        }
    }

    #[test]
    fn adopted_projection_checks_the_entire_saved_wire_prefix_block_and_tail() {
        let original = sparse_messages();
        let base = projection_records(&original, &span(CONVERSATION, 1, 9), "r0", None, "summary");
        let saved = base["request:replacement-r0"]["messages"]
            .as_array()
            .unwrap();
        let mut deviations = vec![Value::Null, json!({}), json!(&saved[..1])];
        for (position, message) in [
            (0, original[0].clone()),
            (0, json!({"role": "system", "content": "changed prefix"})),
            (
                1,
                json!({"role": "assistant", "content": format!("{NOTE}\n\nsummary")}),
            ),
            (1, json!({"role": "user", "content": "unmarked summary"})),
            (1, json!({"role": "user", "content": NOTE})),
            (
                1,
                json!({"role": "user", "content": format!("{NOTE}\n\nsummary"), "index": 1}),
            ),
            (1, json!({"role": "user", "content": 3})),
            (2, original[6].clone()),
            (2, json!({"role": "assistant", "content": "wrong tail"})),
        ] {
            let mut wrong = saved.clone();
            wrong[position] = message;
            deviations.push(json!(wrong));
        }
        let mut too_long = saved.clone();
        too_long.push(saved[2].clone());
        deviations.push(json!(too_long));
        for messages in deviations {
            let mut wrong = base.clone();
            wrong.get_mut("request:replacement-r0").unwrap()["messages"] = messages;
            assert_eq!(
                failed(project_messages(&wrong, &original, CONVERSATION)),
                ("corrupt-session".to_owned(), 503)
            );
        }
    }

    #[test]
    fn all_adopted_ranges_must_be_valid_and_share_one_origin() {
        let original = sparse_messages();
        let base = projection_records(&original, &span(CONVERSATION, 1, 3), "r0", None, "summary");
        let mut another_origin = base.clone();
        another_origin.extend(projection_records(
            &original,
            &span(CONVERSATION, 6, 9),
            "r1",
            None,
            "different origin",
        ));
        assert_eq!(
            failed(project_messages(&another_origin, &original, CONVERSATION)),
            ("corrupt-session".to_owned(), 503)
        );
        let mut broken_previous = base;
        broken_previous.extend(projection_records(
            &original,
            &span(CONVERSATION, 1, 9),
            "r1",
            Some("r0"),
            "latest",
        ));
        broken_previous.remove("request:summary-r0");
        assert_eq!(
            failed(project_messages(&broken_previous, &original, CONVERSATION)),
            ("corrupt-session".to_owned(), 503),
            "较晚采用不能掩盖较早采用的损坏"
        );
    }

    #[test]
    fn frozen_wire_prefixes_restore_exactly_the_original_span_and_included_tail() {
        let mut original = sparse_messages();
        original.push(tool(13, "running", "p2", "r2"));
        let records =
            projection_records(&original, &span(CONVERSATION, 1, 9), "r0", None, "summary");
        let (projected, _) = project_messages(&records, &original, CONVERSATION).unwrap();
        let wire = build_interactive_messages(&projected);
        for (frozen_end, source_end) in [(0, 0), (1, 1), (2, 6), (3, 7), (4, 8)] {
            assert_eq!(
                source_messages(&records, &original, &wire[..frozen_end], CONVERSATION).unwrap(),
                original[..source_end]
            );
        }
        let mut wrong = wire.clone();
        wrong[2]["toolCalls"][0]["callRef"] = json!("outside");
        assert_eq!(
            failed(source_messages(&records, &original, &wrong, CONVERSATION)),
            ("corrupt-session".to_owned(), 503)
        );
        wrong = wire;
        wrong.push(json!({"role": "user", "content": "outside"}));
        assert_eq!(
            failed(source_messages(&records, &original, &wrong, CONVERSATION)),
            ("corrupt-session".to_owned(), 503)
        );
    }

    #[test]
    fn uncompressed_frozen_wire_prefixes_restore_raw_sources_without_text_detection() {
        let mut original = sparse_messages();
        original[1]["content"] = json!(format!("{NOTE}\n\nThis is an original input."));
        let records = BTreeMap::new();
        let wire = build_interactive_messages(&original);
        for end in 0..=wire.len() {
            assert_eq!(
                source_messages(&records, &original, &wire[..end], CONVERSATION).unwrap(),
                original[..end]
            );
        }
        assert_eq!(
            failed(source_messages(
                &records,
                &original,
                &original[..1],
                CONVERSATION
            )),
            ("corrupt-session".to_owned(), 503),
            "调用方必须传入冻结 wire 消息"
        );
    }

    #[test]
    fn an_old_frozen_prefix_uses_its_preparation_records_even_when_later_blocks_match() {
        let mut original = sparse_messages();
        original[3] = assistant(6, "running", &[]);
        let prepared_records = projection_records(
            &original,
            &span(CONVERSATION, 1, 3),
            "r0",
            None,
            "same summary",
        );
        let (prepared, _) = project_messages(&prepared_records, &original, CONVERSATION).unwrap();
        let frozen = build_interactive_messages(&prepared[..2]);
        let mut latest_records = prepared_records.clone();
        latest_records.extend(projection_records(
            &original,
            &span(CONVERSATION, 1, 9),
            "r1",
            Some("r0"),
            "same summary",
        ));
        let (latest, _) = project_messages(&latest_records, &original, CONVERSATION).unwrap();
        assert_eq!(prepared[1], latest[1], "摘要文本相同也不能选出采用版本");
        assert_eq!(
            source_messages(&prepared_records, &original, &frozen, CONVERSATION).unwrap(),
            original[..3]
        );
        assert_eq!(
            source_messages(&latest_records, &original, &frozen, CONVERSATION).unwrap(),
            original[..6],
            "来源由调用方固定的 records 决定"
        );
        let frozen_with_old_tail = build_interactive_messages(&prepared[..3]);
        assert_eq!(
            source_messages(
                &prepared_records,
                &original,
                &frozen_with_old_tail,
                CONVERSATION
            )
            .unwrap(),
            original[..4]
        );
        assert_eq!(
            failed(source_messages(
                &latest_records,
                &original,
                &frozen_with_old_tail,
                CONVERSATION
            )),
            ("corrupt-session".to_owned(), 503)
        );
    }

    #[test]
    fn sparse_rolling_summary_uses_the_adopted_block_and_new_raw_within_its_budget() {
        let mut original = sparse_messages();
        original[2]["content"] = json!("long historical evidence ".repeat(10_000));
        let before = span(CONVERSATION, 1, 3);
        let selected = span(CONVERSATION, 1, 9);
        let records = projection_records(&original, &before, "r0", None, "concise adopted summary");
        let (projected, _) = project_messages(&records, &original, CONVERSATION).unwrap();
        let snapshot = (original.clone(), records.clone(), projected.clone());
        let payload =
            summary_input_for_range(&original, CONVERSATION, &selected, Some(&projected), None)
                .unwrap();
        let (header, body) = payload["messages"][1]["content"]
            .as_str()
            .unwrap()
            .split_once('\n')
            .unwrap();
        let body: Value = serde_json::from_str(body).unwrap();
        assert!(header.contains("1..8 of c1"));
        assert_eq!(
            body["messages"],
            json!([projected[1], original[3], original[4], original[5]])
        );
        let references = summary_references(&original, CONVERSATION, &selected).unwrap();
        assert_eq!(body["references"], json!(references));
        assert!(
            references.contains("message:c1:2"),
            "被旧摘要替换的原消息仍是本次引用来源"
        );
        assert!(!body.to_string().contains("long historical evidence"));
        assert!(!body.to_string().contains("message:c1:12"));
        let raw = summary_input(&original, CONVERSATION, &selected).unwrap();
        assert_eq!(
            summary_input_for_range(&original, CONVERSATION, &selected, None, None).unwrap(),
            raw
        );
        let estimate = crate::llm::chat_completions::estimate_input_tokens(&payload) as u64;
        let budget = estimate + 1;
        assert!(fits(estimate, budget));
        assert!(!fits(
            crate::llm::chat_completions::estimate_input_tokens(&raw) as u64,
            budget
        ));
        assert_eq!((original, records, projected), snapshot);
    }

    #[test]
    fn a_valid_candidate_is_accepted() {
        let text = format!(
            "{}\nSee [ref:r1] and [ref:message:c1:1].",
            summary_text(BODIES)
        );
        assert_eq!(
            verdict(&candidate(&text), &references()),
            Verdict::Accepted(text.clone())
        );
    }

    #[test]
    fn an_unnormal_end_is_refused() {
        let references = references();
        for stop in [json!("length"), json!("tools"), Value::Null] {
            let mut refused = candidate(&summary_text(BODIES));
            refused["stop"] = stop;
            assert_eq!(
                verdict(&refused, &references),
                Verdict::Refused(Refusal::NotStopped)
            );
        }
        assert_eq!(
            check_summary(None, &references),
            Verdict::Refused(Refusal::NotStopped)
        );
    }

    #[test]
    fn a_candidate_with_tool_calls_is_refused() {
        let mut refused = candidate(&summary_text(BODIES));
        refused["toolCalls"] = json!([{"id": "x"}]);
        assert_eq!(
            verdict(&refused, &references()),
            Verdict::Refused(Refusal::ToolCalls)
        );
    }

    #[test]
    fn missing_or_misordered_headings_are_refused() {
        let references = references();
        let valid = summary_text(BODIES);
        let reversed: Vec<&str> = HEADINGS.iter().rev().copied().collect();
        let texts = [
            "only prose".to_owned(),
            valid.replace("未决问题", "待办事项"),
            format!("preamble\n{valid}"),
            reversed.join("\n"),
            format!("{valid}\n{valid}"),
            valid.replace("未决问题", "####### 未决问题"),
            valid.replace("未决问题", "## 未决问题 :"),
        ];
        for text in &texts[..6] {
            assert_eq!(
                verdict(&candidate(text), &references),
                Verdict::Refused(Refusal::Structure),
                "{text}"
            );
        }
        // `#` 前缀与冒号属于同一个标题行的合法写法,不改变结论。
        assert_eq!(
            verdict(&candidate(&texts[6]), &references),
            Verdict::Accepted(texts[6].clone())
        );
    }

    #[test]
    fn an_empty_section_is_refused() {
        let text = summary_text(["task", "  ", "actions", "open", "position"]);
        assert_eq!(
            verdict(&candidate(&text), &references()),
            Verdict::Refused(Refusal::EmptySection)
        );
    }

    #[test]
    fn a_span_outside_the_snapshot_is_corruption_not_a_panic() {
        let messages = messages();
        for span in [
            json!({"historyId": "c1", "from": 0, "to": 99}),
            json!({"historyId": "c1", "from": 5, "to": 5}),
            json!({"historyId": "c1", "from": "1", "to": 3}),
            json!({"historyId": "", "from": 1, "to": 3}),
            json!({"from": 1, "to": 3}),
        ] {
            assert_eq!(
                failed(summary_references(&messages, CONVERSATION, &span)),
                ("corrupt-session".to_owned(), 503)
            );
            assert_eq!(
                failed(summary_input(&messages, CONVERSATION, &span)),
                ("corrupt-session".to_owned(), 503)
            );
        }
    }

    #[test]
    fn a_citation_outside_the_range_is_refused() {
        let references = references();
        let cites = [
            "[ref:r2]",
            "[ref:t3]",
            "[ref:0b6f9c2e-1f5f-4d1f-9c83-2cbf4c1f9a11]",
            "0b6f9c2e-1f5f-4d1f-9c83-2cbf4c1f9a11",
            "[ref: r1]",
        ];
        for cite in cites {
            let text = format!("{}\n{cite}", summary_text(BODIES));
            assert_eq!(
                verdict(&candidate(&text), &references),
                Verdict::Refused(Refusal::UnknownReference),
                "{cite}"
            );
        }
    }

    #[test]
    fn a_citation_glued_into_a_longer_identifier_is_not_a_reference() {
        let text = format!(
            "{}\nsee x0b6f9c2e-1f5f-4d1f-9c83-2cbf4c1f9a11",
            summary_text(BODIES)
        );
        assert_eq!(
            verdict(&candidate(&text), &references()),
            Verdict::Accepted(text.clone())
        );
    }

    #[test]
    fn a_refusal_is_structured_not_an_exception() {
        let codes: Vec<&str> = [
            Refusal::NotStopped,
            Refusal::ToolCalls,
            Refusal::Structure,
            Refusal::EmptySection,
            Refusal::UnknownReference,
        ]
        .iter()
        .map(|refusal| refusal.code())
        .collect();
        assert_eq!(
            codes,
            [
                "not-stopped",
                "tool-calls",
                "structure",
                "empty-section",
                "unknown-reference"
            ]
        );
        assert!(matches!(
            check_summary(None, &references()),
            Verdict::Refused(Refusal::NotStopped)
        ));
    }

    #[test]
    fn a_record_names_the_range_and_its_origin() {
        let messages = messages();
        let span = range(&messages);
        let record = new_compaction("r0", "s0", &span, None, Some("h0"));
        assert_eq!(
            record,
            json!({"source": "r0", "summary": "s0", "historyId": "c1", "fromMessage": "message:c1:1",
                   "toMessage": "message:c1:5", "from": 1, "to": 6, "historyRef": "h0"})
        );
        assert_eq!(compaction_key("r0"), "compaction:r0");
        let plain = new_compaction("r0", "s0", &span, None, None);
        for field in ["historyRef", "previous", "replacement"] {
            assert!(plain.get(field).is_none(), "没有传入的可选字段不写");
        }
    }

    #[test]
    fn a_replay_indexes_records_and_ignores_other_journals() {
        let found = checked_compactions(&records()).unwrap();
        assert_eq!(found.keys().map(String::as_str).collect::<Vec<_>>(), ["r0"]);
        assert_eq!(found["r0"]["to"], 6);
    }

    #[test]
    fn record_deviations_are_corruption() {
        let base = records();
        let record = base[&compaction_key("r0")].clone();
        let replace = |key: &str, value: Value| {
            let mut records = base.clone();
            records.insert(key.to_owned(), value);
            records
        };
        let deviating = [
            replace("compaction:wrong", record.clone()),
            replace(
                &compaction_key("r0"),
                changed(&record, &[("from", json!(6))]),
            ),
            replace(
                &compaction_key("r0"),
                changed(&record, &[("source", json!("r1"))]),
            ),
            replace(&compaction_key("r0"), without(&record, "toMessage")),
            replace(
                &compaction_key("r0"),
                changed(&record, &[("extra", json!(1))]),
            ),
            replace(
                &compaction_key("r0"),
                changed(&record, &[("toMessage", json!("message:c1:6"))]),
            ),
            replace(
                &compaction_key("r0"),
                changed(&record, &[("fromMessage", json!("message:c2:1"))]),
            ),
            replace(
                &compaction_key("r0"),
                changed(&record, &[("historyId", json!(""))]),
            ),
            replace(
                &compaction_key("r0"),
                changed(&record, &[("summary", json!("r0"))]),
            ),
            replace(
                &compaction_key("r0"),
                changed(&record, &[("previous", json!("r0"))]),
            ),
            replace(
                &compaction_key("r0"),
                changed(&record, &[("replacement", json!("r0"))]),
            ),
            replace(
                &compaction_key("r0"),
                changed(&record, &[("historyRef", json!(""))]),
            ),
            replace(
                &compaction_key("r0"),
                changed(&record, &[("source", json!(""))]),
            ),
            replace(
                &compaction_key("r0"),
                changed(&record, &[("from", json!("1"))]),
            ),
            replace(
                &compaction_key("r0"),
                changed(&record, &[("to", json!(-1))]),
            ),
            replace(&compaction_key("r0"), json!([record])),
        ];
        for records in deviating {
            assert_eq!(
                failed(checked_compactions(&records)),
                ("corrupt-session".to_owned(), 503)
            );
        }
    }

    #[test]
    fn a_rolling_replay_requires_the_same_origin_and_a_later_end() {
        let mut messages = messages();
        messages.push(tool(8, "t3", "p2", "r2"));
        let span = select(&messages, &with_t3_step_closed(), 1, None)
            .unwrap()
            .unwrap();
        let extended = new_compaction("r1", "s1", &span, Some("r0"), None);
        let mut good = records();
        good.insert(compaction_key("r1"), extended.clone());
        assert_eq!(
            checked_compactions(&good)
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["r0", "r1"]
        );
        let deviating = [
            changed(
                &extended,
                &[("from", json!(6)), ("fromMessage", json!("message:c1:6"))],
            ),
            changed(
                &extended,
                &[("to", json!(6)), ("toMessage", json!("message:c1:5"))],
            ),
            changed(
                &extended,
                &[
                    ("historyId", json!("c2")),
                    ("fromMessage", json!("message:c2:1")),
                    ("toMessage", json!("message:c2:8")),
                ],
            ),
            changed(&extended, &[("previous", json!("r9"))]),
        ];
        for record in deviating {
            let mut records = good.clone();
            records.insert(compaction_key("r1"), record);
            assert_eq!(
                failed(checked_compactions(&records)),
                ("corrupt-session".to_owned(), 503)
            );
        }
    }

    #[test]
    fn adoption_is_one_way() {
        let messages = messages();
        let span = range(&messages);
        let record = new_compaction("r0", "s0", &span, None, None);
        let once = adopted(&record, "r1").unwrap();
        assert_eq!(once["replacement"], "r1");
        assert!(record.get("replacement").is_none(), "原记录不被改写");
        assert_eq!(
            failed(adopted(&once, "r2")),
            ("invalid-change".to_owned(), 400)
        );
        let found = checked_compactions(&BTreeMap::from([(compaction_key("r0"), once)])).unwrap();
        assert_eq!(found["r0"]["replacement"], "r1");
    }
}
