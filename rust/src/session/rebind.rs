//! 显式重绑定:在静止的 turn 边界接受当前部署实现(close-contract-gaps C)。
//!
//! 本文件是 rebind 的 session 侧主体:参数形状校验([`expected_head_of`])、
//! `configure` 三态裁决与提交锁内的业务复核([`Session::rebind_qualified`]
//! / [`Session::commit_rebind`])。server 层(`AgentServer::rebind_session`)
//! 负责 session 解析、kind 门与锁外的授权时序;两者共同固化「kind→格式→
//! 授权→head→hash→静止」的错误优先级。
//!
//! 提交只追加 [`binding`](crate::records::binding) 快照:不经 timeline 装饰
//! (rebind 不建节点、不得移动调用方刚确认的分支头),也不走成功通知边界
//! (绑定记录是协调事实,不是活动,观察者看不到它)。其余一切不变:任何既有
//! input、历史消息、冻结 request、结果与 workflow 检查点都保持原值,只有其后
//! 新接纳的输入用新绑定。

use serde_json::{Value, json};

use super::read::open_work_of;
use super::state::change;
use super::Session;
use crate::errors::{Error, Result};
use crate::records::binding as binding_records;
use crate::records::timeline;
use crate::util::now;

/// 调用方保存的分支头快照,校验为 `(branchId, head)` 整对。
///
/// 必须是恰好携带 `branchId` 与 `head` 两个键的对象,两者都是非空字符串;
/// 其余形状是 `invalid-input` 400,空 branchId/head 沿既有身份校验各自的
/// `invalid-branch-id`/`invalid-head` 400。整对比较归 [`Session::commit_rebind`]。
pub(crate) fn expected_head_of(expected_head: &Value) -> Result<(String, String)> {
    let Some(object) = expected_head.as_object() else {
        return Err(Error::new("invalid-input", 400));
    };
    if object.len() != 2 || object.get("branchId").is_none() || object.get("head").is_none() {
        return Err(Error::new("invalid-input", 400));
    }
    let branch_id = expected_field(object, "branchId", "invalid-branch-id")?;
    let head = expected_field(object, "head", "invalid-head")?;
    Ok((branch_id, head))
}

fn expected_field(
    object: &serde_json::Map<String, Value>,
    key: &str,
    code: &'static str,
) -> Result<String> {
    object[key]
        .as_str()
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| Error::new(code, 400))
}

impl Session {
    /// 在授权裁决之后提交一次重绑(live 路径的唯一 configure 回调点)。
    ///
    /// server 层已完成 kind 门与请求形状门;这里把 `configure` 三态裁决放在
    /// state 锁外发起,随后进入提交锁内的业务复核。拒绝或当前不明零追加、零
    /// 镜像,session 保持原绑定。
    pub(crate) fn rebind_qualified(
        self: &Session,
        branch_id: &str,
        head: &str,
        implementation_hash: &str,
    ) -> Result<()> {
        self.check("configure")?;
        self.commit_rebind(branch_id, head, implementation_hash)
    }

    /// 在静止的 turn 边界接受部署实现,并按需追加绑定快照、清空显式配置层。
    ///
    /// 全部复核与追加共享同一次提交锁,没有接纳、停止或终态能插进来;调用方
    /// 的确认与已提交 `current` 整对比较(只比 head 不够:空分支仍指向它分叉
    /// 的 node,旧 `{branchId, head}` 必须失效),部署标识与部署面比较,静止
    /// 判据复用 rewind 与 delete 读的同一份 open-work 源——interactive 的静止
    /// 正是合同的「初始或 turn 已收尾」边界。漂移存在才追加绑定快照;非空显式
    /// 配置层在同批清为 `{}`(重置公开默认选择,创建快照本身不改写)。两者都
    /// 没有时(已绑定当前部署且层已空)幂等成功且零追加。
    ///
    /// 追加是纯物理的:不装饰 timeline(rebind 不建节点、不推进分支头),不走
    /// 成功通知边界(绑定与默认选择是协调事实,不是活动)。初始记录与更早的
    /// 每一份经 Journal 版本历史保持可寻址;追加失败时镜像保持旧值——被拒写
    /// 的批次不更新绑定,同参重试重新组装。清空不在节点上,由下一次业务提交
    /// 抄进同批([configuration](configuration.rs) 的 `carry_explicit_layer`)。
    pub(crate) fn commit_rebind(
        &self,
        branch_id: &str,
        head: &str,
        implementation_hash: &str,
    ) -> Result<()> {
        let mut state = self.lock();
        let current = state
            .journal
            .records()
            .get(timeline::CURRENT_KEY)
            .ok_or_else(corrupt)?;
        if !current.is_object() {
            return Err(corrupt());
        }
        if current != &json!({"branchId": branch_id, "head": head}) {
            return Err(Error::new("stale-branch", 409));
        }
        if implementation_hash != self.available_hash() {
            return Err(Error::new("implementation-mismatch", 409));
        }
        if open_work_of(&state, self.closing()).has_open_work() {
            return Err(Error::new("session-busy", 409));
        }
        let mut changes = state.explicit_reset_changes()?;
        if state.bound_hash.as_deref() != Some(self.available_hash().as_str()) {
            changes.insert(
                0,
                change(
                    binding_records::BINDING_KEY.to_owned(),
                    binding_records::record(&self.available_hash(), &now()),
                ),
            );
        }
        if changes.is_empty() {
            return Ok(());
        }
        state.journal.append(&changes)?;
        state.bound_hash = Some(self.available_hash().to_owned());
        Ok(())
    }

    /// 持久绑定是否已不再指向部署实现。
    ///
    /// 没有 binding 记录的旧日志保持原行为:日志证明没有漂移,门不得虚构一个。
    pub(crate) fn implementation_drifted(&self) -> bool {
        let bound = self.lock().bound_hash.clone();
        bound.is_some() && bound.as_deref() != Some(self.available_hash().as_str())
    }
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::expected_head_of;

    #[test]
    fn the_expected_head_is_exactly_the_two_field_object() {
        let ok = expected_head_of(&json!({"branchId": "b1", "head": "n1"})).unwrap();
        assert_eq!(ok, ("b1".to_owned(), "n1".to_owned()));
        for bad in [
            json!(null),
            json!("b1"),
            json!(["b1", "n1"]),
            json!({}),
            json!({"branchId": "b1"}),
            json!({"branchId": "b1", "head": "n1", "extra": 1}),
        ] {
            assert_eq!(expected_head_of(&bad).unwrap_err().code, "invalid-input");
        }
        assert_eq!(
            expected_head_of(&json!({"branchId": "", "head": "n1"}))
                .unwrap_err()
                .code,
            "invalid-branch-id"
        );
        assert_eq!(
            expected_head_of(&json!({"branchId": "b1", "head": null}))
                .unwrap_err()
                .code,
            "invalid-head"
        );
    }
}
