//! 输入与内部材料共用的同步投递 staging 和 claim。
//!
//! 本模块只组合调用方的定位、既有授权与记录组装，不持锁、不做 I/O。
//! 最终 append、采用与执行登记仍由原 session 或工具回执提交边界负责。

use serde_json::Value;

use super::append_messages;
use crate::errors::Result;

/// 下一 turn 的输入请求推进；下一 step 的材料等待接收方安全边界消费。
pub(crate) enum TargetKind {
    NextTurn,
    NextStep,
}

/// 尚未提交的原事实批、接纳记录与提交后的推进决定。
pub(crate) struct Delivery<R> {
    pub changes: Vec<Value>,
    pub record: R,
    pub wakeup: bool,
}

/// 顺序执行定位、既有授权和 staging，错误沿原调用链直接传播。
///
/// 已在外层原位置完成授权的入口传入空操作，不再问询宿主。调用方提交
/// 成功后才可按 `wakeup` 推进；幂等、容量、分支资格与句柄登记不属于这里。
pub(crate) fn deliver<L, R>(
    target: TargetKind,
    locate: impl FnOnce() -> Result<L>,
    authorize: impl FnOnce() -> Result<()>,
    stage: impl FnOnce(L) -> Result<(Vec<Value>, R)>,
) -> Result<Delivery<R>> {
    let location = locate()?;
    authorize()?;
    let (changes, record) = stage(location)?;
    Ok(Delivery {
        changes,
        record,
        wakeup: matches!(target, TargetKind::NextTurn),
    })
}

/// 把确定 pending 集的消费修订与消息拼进原批次，不另行提交。
///
/// `conversation` 必须是原提交目标的物理记录，消息编号沿用其末尾。
/// 后接纳的材料不在本次 `marks`/`entries` 内，留到下一安全边界消费。
pub(crate) fn claim(
    changes: &mut Vec<Value>,
    record: &str,
    conversation: &Value,
    marks: Vec<Value>,
    entries: Vec<Value>,
    turn_id: &str,
) -> bool {
    if marks.is_empty() {
        return false;
    }
    changes.extend(marks);
    append_messages(changes, record, conversation, entries, turn_id);
    true
}
