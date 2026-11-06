//! 系统 end 工具:工具循环的显式完成信号。
//!
//! 完成只能经 `end` 达成:调查的 system 前缀自动声明这条义务,实际工具定义
//! 提供同一份候选 schema(调查用其声明 schema,interactive turn 用系统默认)。
//! 遗漏 end 的普通文本不算完成,由调查循环回注运行时反馈继续原调查。

use serde_json::{Value, json};

use super::{evidence, projection, receipt};
use crate::errors::{Error, Result};
use crate::session::Session;

/// 系统 end 的工具描述。
const DESCRIPTION: &str =
    "Submit this turn's structured output and complete the turn. Call end alone in its own batch.";

/// 自动声明并冻结的完成义务:随调查 system 前缀提供,不要求宿主手写。
pub(crate) const OBLIGATION: &str = "You must call end to complete this investigation with arguments matching its schema. Plain text does not complete it. Call end alone, never with other calls.";

/// 遗漏 end 的运行时完成协议反馈:不是新的用户输入,不构成回执。
pub(crate) const FEEDBACK: &str = "Runtime feedback: The investigation is not complete because end was not called. Continue using the existing evidence and call end alone with arguments matching its schema when ready. Do not repeat completed tool calls merely to finish.";

/// 系统 end 的参数 schema:接受任意对象。
pub(crate) fn default_parameters() -> Value {
    json!({"type": "object"})
}

/// 在给定候选 schema 上构造 end 工具 schema;缺省用系统默认 schema。
pub(crate) fn spec_for(parameters: Option<&Value>) -> Value {
    let parameters = parameters.cloned().unwrap_or_else(default_parameters);
    json!({"name": "end", "description": DESCRIPTION, "parameters": parameters})
}

/// 已校验的 end 参数成为完成候选(必须是对象)。
pub(crate) fn output(prepared: &Value) -> Result<Value> {
    if !prepared.is_object() {
        return Err(Error::new("invalid-arguments", 400));
    }
    Ok(prepared.clone())
}

/// 为终态批组装 end 调用的成功记录与其回执消息值。
///
/// 已校验的候选保存为调用的证据——结构化值本身,不只是它的投影——因此
/// workflow 的事实读取能像读任何其他工具结果一样读回它;超大快照引用化,
/// 全文唯一存放处是 artifact。返回 (call 记录变更, 回执消息值):终态批负责
/// 把消息值与其他追加一起成组入史(一批只携带一次 conversation 计数递增)。
pub(crate) fn stage(
    session: &Session,
    record: &Value,
    turn: &str,
    call: &Value,
    prepared: &Value,
    qualification: Option<&dyn crate::core::execution::qualification::Qualification>,
) -> Result<(Vec<Value>, Vec<Value>)> {
    crate::core::execution::qualification::qualified(session, qualification, |state| {
        let directory = crate::core::artifacts_dir(state.journal.path());
        let referenced = receipt::reference_prepared(prepared, &directory)?;
        let evidence_record = evidence::shape(prepared, &directory)?;
        let call_ref = call["callRef"].as_str().unwrap_or_default();
        let mut terminal = match state.calls.get(call_ref).cloned() {
            Some(existing) => existing,
            None => receipt::new_call(call, record, turn, &directory)?,
        };
        terminal["status"] = json!("succeeded");
        terminal["prepared"] = referenced;
        terminal["evidence"] = evidence_record;
        let content =
            projection::bound_text(&serde_json::to_string(prepared).unwrap_or_default(), None);
        Ok((
            vec![crate::session::change(receipt::call_id(call), terminal)],
            vec![receipt::tool_value(call, &content, false)],
        ))
    })
}
