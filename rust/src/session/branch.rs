//! rewind 命令:从安全点建立并选中新分支,冻结原当前分支。
//!
//! 这是命令层而不是查询层:safePoints 只回答"哪些点可以分叉",rewind 在**一次
//! 持久提交**里冻结原分支、写下新分支起点、更新 current 并留下回执,提交确认后
//! 才返回。它**只准备起点**——不接纳输入、不派发模型或工具、不复活 input
//! (根 timeline 合同「分支准备与执行接纳分离」)。
//!
//! 先锁内固定目标 point 的 History,锁外复核当前 read 与原工具资源权限;同参回执重试
//! 也走目标授权。随后重取提交锁复核回执幂等、完整 `expectedHead` 与忙态;忙时判据
//! 复用 [read](super::read) 的 [`open_work_of`],只在没有未闭合工作时允许分叉。
//! safePoints 读取已提交点,不按当前忙态隐藏历史;列出一个点不代表 rewind 此刻可成功。
//! `blocked` 与关闭都不是业务收尾。
//!
//! 记录形状与纯规则归 [records/timeline](../../records/timeline/README.md),本文件
//! 只做"读快照 → 复核资格 → 组一批 → 提交",不另造状态机、不持有 current 副本。

use serde_json::{Value, json};

use super::history::{HistorySnapshot, MessageQuery};
use super::read::open_work_of;
use super::state::change;
use super::{Session, SessionKind, SessionState, Target};
use crate::errors::{Error, Result};
use crate::records::{checkpoint, timeline};

/// 一次 rewind 回执在日志里的变更 id 前缀;`operationId` 因此是 session 内唯一的
/// 幂等键,重放从已提交事实读回原回执,不需要第二份幂等表。
const REWIND_PREFIX: &str = "rewind:";

impl Session {
    /// 从安全点 `point_id` 建立并选中新分支,冻结原当前分支。
    ///
    /// `expected_branch`/`expected_head` 是调用方保存的当前分支快照:两者必须与
    /// 已提交的 `current` 整体相等才允许切换。只比 head 不够——从 A3 建出的空 B
    /// 仍以 A3 为 head,旧 `{branchId: A, head: A3}` 必须失效(spec「新旧分支暂时
    /// 共享同一个 head」)。不匹配是 `stale-branch` 409。
    ///
    /// `operation_id` 与 requestId 同形:1–128 个 ASCII 字符,字母数字起始,
    /// 后续允许字母数字及 `_`、`.`、`:`、`-`;非法值为 `invalid-request-id` 400。
    ///
    /// 幂等:同一 `operation_id` 与同一 `point_id`+`expectedHead` 返回**原回执**
    /// (`created=false`),不再切换、不回退新分支的 head、不切走之后的 current;
    /// 同一 ID 换参数是 `rewind-id-conflict` 409。回执表示那次提交的结果,而不是
    /// 此刻的 current。
    ///
    /// 忙时拒绝 `rewind-busy` 409,不隐式取消或等待:在途模型/工具调用、排队输入、
    /// 未终结输入(含 `blocked` 检查点)、未收尾 child、待提交辅助工作、活动 loop
    /// 调度、关闭已开始。调用方先走原取消与查询入口完成收尾再重试。
    ///
    /// 只写这一批时间线记录:冻结原分支、新分支(`head` 与 `baseHead` 都是截点
    /// node,`createdSeq` 是本提交)、`current` 与回执。不写 node、不重构对话、
    /// 不派发。未知点 `rewind-point-not-found` 404;generation/loop 按 kind 拒绝
    /// `unsupported-capability` 400(它们没有四类安全点)。
    pub fn rewind(
        &self,
        operation_id: &str,
        point_id: &str,
        expected_branch: &str,
        expected_head: &str,
    ) -> Result<Value> {
        let kind = SessionKind::of(self.channel());
        if !matches!(kind, SessionKind::Interactive | SessionKind::Workflow) {
            return Err(Error::new("unsupported-capability", 400));
        }
        validate_operation_id(operation_id)?;
        self.check("rewind")?;

        let snapshot = {
            let state = self.lock();
            let index = timeline::checked_timeline(state.journal.records())?;
            if let Some(stored) = state
                .journal
                .records()
                .get(&format!("{REWIND_PREFIX}{operation_id}"))
            {
                // 换参可先拒绝;同参仍须按原目标点复核当前读取权后才能交付回执。
                replay(stored, point_id, expected_branch, expected_head)?;
            }
            let point = index
                .points
                .get(point_id)
                .ok_or_else(|| Error::new("rewind-point-not-found", 404))?;
            if state
                .journal
                .records()
                .get(&format!("{REWIND_PREFIX}{operation_id}"))
                .is_none()
            {
                // 授权回调可能已经重入并推进同一分支。新操作在读目标之前就拒绝忙态。
                refuse_same_branch_or_busy(
                    &state,
                    &index,
                    expected_branch,
                    expected_head,
                    self.closing(),
                )?;
            }
            capture_target(&state, &index, point)?
        };
        if matches!(kind, SessionKind::Interactive) {
            let messages = snapshot.messages(Target::Main)?;
            snapshot.authorize(self, Target::Main, &messages)?;
        } else {
            let workflow = checkpoint::checked(
                snapshot
                    .records
                    .get(checkpoint::WORKFLOW_KEY)
                    .ok_or_else(|| Error::new("corrupt-session", 503))?,
            )?;
            // workflow-start 可以没有调查,但目标读取权仍是必需条件。
            self.check("read")?;
            for entry in workflow["investigations"]
                .as_object()
                .into_iter()
                .flat_map(|entries| entries.values())
            {
                let key = entry["conversationKey"]
                    .as_str()
                    .ok_or_else(|| Error::new("corrupt-session", 503))?;
                let target = Target::Investigation(key);
                let messages = snapshot.messages(target)?;
                snapshot.authorize(self, target, &messages)?;
            }
        }

        // 宿主回调可重入读取、rewind 或接纳;捕获时的索引不能用于最终提交。
        let mut state = self.lock();
        let index = timeline::checked_timeline(state.journal.records())?;
        if let Some(stored) = state
            .journal
            .records()
            .get(&format!("{REWIND_PREFIX}{operation_id}"))
        {
            return replay(stored, point_id, expected_branch, expected_head);
        }
        let (point, frozen, current) = qualify(
            &state,
            &index,
            point_id,
            expected_branch,
            expected_head,
            self.closing(),
        )?;
        let commit_seq = state.journal.seq() + 1;
        let branch = timeline::new_branch(
            &crate::util::new_ref(),
            &point.node_id,
            &point.node_id,
            commit_seq,
        )?;
        let receipt = receipt(operation_id, point_id, &current, &branch, commit_seq);
        let changes = switch(frozen, &branch, operation_id, &receipt);
        // 回绕提交无视阈值，把这一批收进同一代索引。幂等重放在此之前返回，
        // 不会置位。发布失败不回滚已经落下的 canonical 批次。
        state.journal.request_forced_publication();
        state.append_raw(&changes)?;
        state.apply(&changes);
        Ok(created(receipt))
    }
}

/// 公开操作身份由 rewind 命令校验,日志键前缀不占用其 128 字符范围。
pub(super) fn validate_operation_id(operation_id: &str) -> Result<()> {
    let valid = (1..=128).contains(&operation_id.len())
        && operation_id
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        && operation_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b':' | b'-'));
    if !valid {
        return Err(Error::new("invalid-request-id", 400));
    }
    Ok(())
}

/// 只用真实祖先链选择可承载目标 node 的已提交分支,不以物理 seq 窗口推断归属。
fn capture_target(
    state: &SessionState,
    index: &timeline::TimelineIndex,
    point: &timeline::Point,
) -> Result<HistorySnapshot> {
    let preferred = index.current.as_ref().map(|current| &current.branch_id);
    for branch in preferred
        .into_iter()
        .chain(index.branches.keys().filter(|id| Some(*id) != preferred))
    {
        if timeline::visible(index, Some(branch), Some(&point.node_id))?.is_some() {
            return HistorySnapshot::capture(
                state,
                &MessageQuery {
                    branch_id: Some(branch.clone()),
                    head: Some(point.node_id.clone()),
                    until_commit: Some(state.journal.seq()),
                    ..Default::default()
                },
            );
        }
    }
    Err(Error::new("corrupt-session", 503))
}

/// 同分支且仍有未结工作时先报 `rewind-busy`,即使回调把 head 推进了。
///
/// 幂等回执不走这里。换了分支,或同分支没有未结工作但 head 已不是调用方
/// 确认的那个,才是 `stale-branch`。
fn refuse_same_branch_or_busy(
    state: &super::state::SessionState,
    index: &timeline::TimelineIndex,
    expected_branch: &str,
    expected_head: &str,
    closing: bool,
) -> Result<()> {
    let Some(current) = index.current.as_ref() else {
        return Err(Error::new("stale-branch", 409));
    };
    if current.branch_id != expected_branch {
        return Err(Error::new("stale-branch", 409));
    }
    if open_work_of(state, closing).has_open_work() {
        return Err(Error::new("rewind-busy", 409));
    }
    if current.head != expected_head {
        return Err(Error::new("stale-branch", 409));
    }
    Ok(())
}

/// 切换前的资格复核:目标点存在、当前分支仍是调用方确认的那条、当前无未闭合工作。
///
/// 一次锁内的同一份快照,所以分支解析、收尾判定与将要写下的 `current` 说的是同一
/// 时刻的同一份事实。忙时拒绝而不隐式取消或等待——调用方先走原取消与查询入口收尾。
fn qualify<'a>(
    state: &super::state::SessionState,
    index: &'a timeline::TimelineIndex,
    point_id: &str,
    expected_branch: &str,
    expected_head: &str,
    closing: bool,
) -> Result<(&'a timeline::Point, &'a timeline::Branch, timeline::Current)> {
    let Some(point) = index.points.get(point_id) else {
        return Err(Error::new("rewind-point-not-found", 404));
    };
    // 回调返回后的新操作:同分支上的未结工作(含 pending 打断推进 head)先于
    // head 漂移。真正换了分支才是 stale-branch;没有未结工作时 head 不符仍是它。
    refuse_same_branch_or_busy(state, index, expected_branch, expected_head, closing)?;
    let current = index
        .current
        .as_ref()
        .ok_or_else(|| Error::new("stale-branch", 409))?;
    let Some(frozen) = index.branches.get(&current.branch_id) else {
        return Err(Error::new("corrupt-session", 503));
    };
    Ok((
        point,
        frozen,
        timeline::new_current(&current.branch_id, &current.head),
    ))
}

/// 一次切换要提交的那一批:冻结原分支、新分支起点、`current`、回执。
///
/// 四条记录同批追加,因此重放不可能看到"分支已建而 current 仍指旧分支"或半冻结。
/// 不写 node:新分支继承截点,路径由 `baseHead` 与 node 链表达。
fn switch(
    frozen: &timeline::Branch,
    branch: &timeline::Branch,
    operation_id: &str,
    receipt: &Value,
) -> Vec<Value> {
    vec![
        change(
            format!("{}{}", timeline::BRANCH_PREFIX, frozen.branch_id),
            timeline::branch_record(&timeline::freeze(frozen)),
        ),
        change(
            format!("{}{}", timeline::BRANCH_PREFIX, branch.branch_id),
            timeline::branch_record(branch),
        ),
        change(
            timeline::CURRENT_KEY.to_owned(),
            timeline::current_record(&timeline::new_current(&branch.branch_id, &branch.head)),
        ),
        change(format!("{REWIND_PREFIX}{operation_id}"), receipt.clone()),
    ]
}

/// 一次切换的回执;`from` 是原分支,`branch` 是新建的那条。
fn receipt(
    operation_id: &str,
    point_id: &str,
    current: &timeline::Current,
    branch: &timeline::Branch,
    commit_seq: u64,
) -> Value {
    json!({
        "operationId": operation_id,
        "pointId": point_id,
        "from": {"branchId": current.branch_id, "head": current.head},
        "branch": {"branchId": branch.branch_id, "head": branch.head},
        "commitSeq": commit_seq,
    })
}

/// 同键重放:参数一致返回原回执,换参数是冲突。
///
/// 不看此刻的 current:回执表示原提交,重试时 B 可能已推进或已切到 C。
fn replay(
    stored: &Value,
    point_id: &str,
    expected_branch: &str,
    expected_head: &str,
) -> Result<Value> {
    let bound = stored["pointId"].as_str() == Some(point_id)
        && stored["from"]["branchId"].as_str() == Some(expected_branch)
        && stored["from"]["head"].as_str() == Some(expected_head);
    if !bound {
        return Err(Error::new("rewind-id-conflict", 409));
    }
    let mut receipt = stored.clone();
    receipt["created"] = json!(false);
    Ok(receipt)
}

/// 首次成功的回执:`created` 是交付标志,不落盘(持久事实里没有它)。
fn created(mut receipt: Value) -> Value {
    receipt["created"] = json!(true);
    receipt
}
