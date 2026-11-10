//! 接纳边界固定选择:把当前的默认层与显式层复制进本批输入记录。
//!
//! 输入记录里的 `selection` 是**接纳那一刻**已解析值的副本,形状与公开配置
//! 视图的 `values` 相同(宿主默认盖上当时的稀疏显式层)。之后的 configure、
//! 清空、rebind 都不会改它;派发只抄这份副本(见 [core/model/selection])。
//! 解析结果为空对象时(未声明 configuration,或默认层与显式层都空)不写这个
//! 字段,记录沿用旧日志形状;派发把缺失的选择当作 channel 绑定,与空对象等价。
//!
//! 本模块不读 channel 的当前声明、不派发、不写第二份账:它只在调用方已经持有
//! 提交锁、且全部宿主 staging 回调已返回之后运行,所以回调里的 configure 决定
//! 的是本批,不是上一批。

use serde_json::{Map, Value, json};

use super::SessionState;
use super::state::input_id;
use crate::definitions::project_values;
use crate::errors::{Error, Result};
use crate::util::deadline_after;

/// 把已解析的 `selection` 复制进即将提交的输入记录。
///
/// 选中的 `limits.timeoutMs` 覆盖本批已经按 channel 上限算好的 `deadlineAt`;
/// 记录没有期限时不新增该键。没有创建快照时,选择就是显式层本身。
///
/// 解析结果为空对象时不写这个字段:保持这类输入的旧日志形状,而消费侧对缺失
/// 选择的处理正是它所解析出的 channel 绑定。
pub(crate) fn stamp(state: &SessionState, record: &mut Value) -> Result<()> {
    let (_, defaults) = super::configuration::surface(state)?;
    let selection = project_values(&defaults, &state.explicit_layer()?)?;
    if let Some(timeout) = selection
        .get("limits")
        .and_then(Value::as_object)
        .and_then(|limits| limits.get("timeoutMs"))
        .and_then(Value::as_u64)
    {
        if record.get("deadlineAt").is_some() {
            record["deadlineAt"] = json!(deadline_after(timeout));
        }
    }
    if !selection.as_object().is_some_and(Map::is_empty) {
        record["selection"] = selection;
    }
    Ok(())
}

/// 盖上同一份 selection,并把本批的 input 变更换成盖好的记录。
///
/// 批次由既有 staging 组装,输入记录可能已经克隆进 `changes`;只有本批自己的
/// requestId 那一条被替换,其它记录、顺序与时间线装饰保持不变。
pub(crate) fn stamp_admitted(
    state: &SessionState,
    changes: &mut [Value],
    record: &mut Value,
) -> Result<()> {
    stamp(state, record)?;
    let request_id = record["requestId"]
        .as_str()
        .filter(|request_id| !request_id.is_empty())
        .ok_or_else(corrupt)?;
    let id = input_id(request_id);
    for change in changes.iter_mut() {
        if change["id"].as_str() == Some(id.as_str()) {
            change["value"] = record.clone();
        }
    }
    Ok(())
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}
