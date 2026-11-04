//! 只读查询:在 `read` 授权范围内把已提交事实投影成视图,不写任何事实。
//!
//! safePoints 是查询层而不是命令层:它从已提交的时间线记录派生"哪些 node 现在
//! 可安全分叉",一次锁内取到固定快照(记录投影 + 物理提交序号),因此分支解析与
//! 运行态计数说的是同一时刻的同一份事实。宿主回调(授权)一律在锁外发起;判定本身
//! 是 [records/timeline](../records/timeline/README.md) 的纯函数,不读 session。
//!
//! [`open_work_of`] 是 F9-2b 的 rewind 命令做忙时拒绝的同一组计数:查询与命令必须
//! 按同一判据回答"现在有没有未闭合的工作",否则列表会给出点而命令把它拒掉。

use std::collections::BTreeMap;

use serde_json::{Value, json};

use super::Session;
use super::state::{
    CALL_PREFIX, CHILD_PREFIX, FINISHED, INBOX_PREFIX, INPUT_PREFIX, OPEN_TURNS, SessionState,
    TURN_PREFIX,
};
use crate::core::surface::DEFAULT_LIMIT;
use crate::definitions::Channel;
use crate::errors::{Error, Result};
use crate::records::r#loop as schedule;
use crate::records::timeline;

/// 模型 attempt 记录在日志里的变更 id 前缀(与 [session/stop](stop.rs) 的登记同形)。
const ATTEMPT_PREFIX: &str = "attempt:";
/// 有界列表的页大小上限(根 timeline 合同的有界列表规则:默认 50,范围 1–200)。
const MAX_PAGE: u64 = 200;
/// 无 turn 输入仍可能拥有在途派发的状态:`blocked` 是可恢复检查点(宿主仍可
/// 显式取消它),已终结或丢弃的输入不算——那时 attempt 的终态早已先一步写下。
/// 绑定了 turn 的输入由那条 turn 自己说话,不进这个集合。
const LIVE_INPUTS: [&str; 3] = ["accepted", "queued", "blocked"];

impl Session {
    /// 列出可安全分叉的点:给定分支(缺省当前分支)可见路径上、当前没有未闭合工作的 point。
    ///
    /// 一次调用是一个固定快照:分支解析、点记录与运行态计数都取自同一次锁内的投影,
    /// 分页按路径的根在前顺序推进(同一 node 上的点按 pointId 有序),因此同一页重复
    /// 读得到相同内容。任何未闭合工作(在途模型或工具调用、排队输入、未终结输入、
    /// 未收尾 child、待消费的辅助工作、活动 loop 轮次、关闭已开始)都不给出点:
    /// `blocked` 与连接关闭都不是业务已收尾。
    ///
    /// 只读:不追加日志、不恢复、不取消、不切换分支;查询、重连或观察断开都不构成
    /// 收尾。时间线记录本身损坏按 `corrupt-session` 503 拒绝,不降级成空列表。
    /// generation 与 loop 没有分叉能力,按 channel kind 拒绝 `unsupported-capability`
    /// 400(不按"是否已有分支记录");未知的 branchId 是 `invalid-branch-id` 400。
    /// 没写过时间线记录的 session 早于分支:线性默认,没有任何点可列。
    pub fn safe_points(
        &self,
        branch: Option<&str>,
        cursor: Option<u64>,
        limit: Option<u64>,
    ) -> Result<Value> {
        if !supports_branching(self.channel()) {
            return Err(Error::new("unsupported-capability", 400));
        }
        self.check("read")?;
        // 分页形状与 `messages` 同一族规则:无效参数沿用 400,不新造错误码。
        let limit = limit.unwrap_or(DEFAULT_LIMIT);
        if !(1..=MAX_PAGE).contains(&limit) {
            return Err(Error::new("invalid-input", 400));
        }

        let state = self.lock();
        let index = timeline::checked_timeline(state.journal.records())?;
        let range = match timeline::visible(&index, branch, None) {
            Ok(Some(range)) => range,
            // 未知分支与"没有分支可解析"都由读层报自己的公开错误,不当作损坏。
            Ok(None) => return Err(Error::new("invalid-branch-id", 400)),
            // 能走到这里说明校验过的关系之外还有断链:那是写入方违反自己的合同。
            Err(error) => return Err(error),
        };
        let until_commit = state.journal.seq();
        let open = open_work_of(&state, self.closing());
        drop(state);

        // 固定快照上的纯判定,然后在锁外分页。
        let points = points_on_path(&index, &range, &open);
        let cursor = cursor.unwrap_or_default();
        if cursor > points.len() as u64 {
            return Err(Error::new("invalid-cursor", 400));
        }
        let items: Vec<Value> = points
            .iter()
            .skip(cursor as usize)
            .take(limit as usize)
            .cloned()
            .collect();
        let next_cursor = match cursor + items.len() as u64 {
            read_so_far if read_so_far < points.len() as u64 => json!(read_so_far),
            _ => Value::Null,
        };
        let branch_view = match (&range.branch_id, &range.head) {
            (Some(branch_id), Some(node_id)) => json!({"branchId": branch_id, "head": node_id}),
            _ => Value::Null,
        };
        Ok(
            json!({"items": items, "branch": branch_view, "untilCommit": until_commit, "cursor": next_cursor}),
        )
    }
}

/// 路径上此刻可安全分叉的点:按根在前的路径顺序,同一 node 上的点按 pointId 有序。
///
/// 点位按所属 node 归组一次(O(points)),因此整趟只是对点集与路径各一次线性遍历,
/// 不沿链或点集反复扫描;每个 node 交给 [`timeline::safe_point`] 判一次,判据全在
/// 传入的那份 `open` 上,这里不读 session。
fn points_on_path(
    index: &timeline::TimelineIndex,
    range: &timeline::VisibleRange,
    open: &timeline::OpenWork,
) -> Vec<Value> {
    let mut by_node: BTreeMap<&str, Vec<&timeline::Point>> = BTreeMap::new();
    for point in index.points.values() {
        by_node
            .entry(point.node_id.as_str())
            .or_default()
            .push(point);
    }
    let mut points = Vec::new();
    for node_id in &range.nodes {
        for candidate in by_node.get(node_id.as_str()).into_iter().flatten() {
            if let Some(safe) =
                timeline::safe_point(&candidate.point_id, node_id, &candidate.kind, open)
            {
                points.push(timeline::point_record(&safe));
            }
        }
    }
    points
}

/// 该 kind 是否有分叉能力:只有 interactive 与 workflow 声明了四类 point kind。
///
/// 判据是 kind 而不是"日志里是否已有分支记录":generation/loop 从未写过时间线记录时
/// 同样不支持(spec 的 capabilities 也按 kind 给 rewind,见 design-f9 六节)。
fn supports_branching(channel: &Channel) -> bool {
    channel.is_interactive() || channel.is_workflow()
}

/// 一次固定快照上的运行态计数:safePoints 的排除条件与 rewind 的忙时判据共用。
///
/// 逐项取自已提交记录的当前值(`turn:`/`input:`/`call:`/`attempt:`/
/// `conversation:child:`/`inbox:`/`loop`),因此冷重放与实时追加得到同一组数:
/// 日志 records 是全部提交事实的镜像,而状态投影只镜像其中一部分(inbox 与
/// attempt 不在状态里)。
///
/// 未终结的工作由它的所有者计一次:interactive 的开放 turn(running/blocked)
/// 计 `unsettled_inputs`,绑定了 turn 的输入本身不重复计;没有 turn 的输入
/// (generation/workflow/loop,以及排队投递)按自己的状态计。`blocked` 是
/// 可恢复检查点而不是业务收尾,所以它挡住分叉。`queued` 单列,因为它排除的
/// 是"排队输入"这一条。
/// child 未收尾同时表达"父级回调尚未采用其结果":父级仍在执行时它自己的
/// 输入尚未终结。
///
/// 在途模型调用是唯一不能单独成立的来源:一条 `pending` attempt 只由仍活着
/// 的工作(见 [`live_dispatch`])拥有,没有活工作的 `pending` 是孤儿事实——
/// 见该函数的说明。
pub(crate) fn open_work_of(state: &SessionState, closing: bool) -> timeline::OpenWork {
    let mut open = timeline::OpenWork {
        closing,
        ..Default::default()
    };
    let live = live_dispatch(state);
    for (id, record) in state.journal.records() {
        let status = record["status"].as_str().unwrap_or_default();
        if id.starts_with(TURN_PREFIX) {
            if OPEN_TURNS.contains(&status) {
                open.unsettled_inputs += 1;
            }
        } else if id.starts_with(INPUT_PREFIX) {
            if status == "queued" {
                open.queued_inputs += 1;
            } else if !FINISHED.contains(&status) && record["turnId"].is_null() {
                open.unsettled_inputs += 1;
            }
        } else if id.starts_with(CALL_PREFIX) && status == "running" {
            open.unpaired_calls += 1;
        } else if id.starts_with(ATTEMPT_PREFIX) && status == "pending" && live {
            open.unpaired_calls += 1;
        } else if id.starts_with(CHILD_PREFIX) && status == "working" {
            open.open_children += 1;
        } else if id.starts_with(INBOX_PREFIX) && record["delivery"] == "pending" {
            open.pending_auxiliary += 1;
        } else if id == schedule::LOOP_KEY && record["active"].is_string() {
            open.scheduled_rounds += 1;
        }
    }
    open
}

/// 本快照里是否还有工作拥有一次"此刻可能正在跑"的派发。
///
/// 一条 `pending` attempt 只在仍有活工作时算在途:开放 turn(running/blocked),
/// 或一条没有 turn 的活输入(generation/workflow/loop 的处理记录)。每次
/// attempt 的终态都先于它的输入终态写下,所以在没有活工作的日志里留存的
/// `pending` 是孤儿事实——那是一次被停止或崩溃打断的派发,它的本地收尾已经
/// 保存(`cancelled`、`result-unknown`,或关闭保留的可恢复检查点)。把它计成
/// 在途会让被取消过的 session 永久不可分叉,而合同明令禁止:调用方先停止,
/// 之后仍可分叉。
///
/// 归属是全局判定而不是逐条按 `requestRef` 关联:活工作本身已是未终结输入
/// (它抬高 `unsettled_inputs`),因此"有活工作"与"某条 attempt 被它拥有"
/// 在这里是同一条件。
fn live_dispatch(state: &SessionState) -> bool {
    state.journal.records().iter().any(|(id, record)| {
        (id.starts_with(TURN_PREFIX)
            && OPEN_TURNS.contains(&record["status"].as_str().unwrap_or_default()))
            || (id.starts_with(INPUT_PREFIX)
                && LIVE_INPUTS.contains(&record["status"].as_str().unwrap_or_default())
                && record["turnId"].is_null())
    })
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::open_work_of;
    use crate::records::timeline::OpenWork;
    use crate::session::{SessionKind, SessionState};

    /// 一个空日志上的状态投影;返回的 TempDir 由调用方持有到用例结束。
    fn state(kind: SessionKind) -> (SessionState, tempfile::TempDir) {
        let directory = tempfile::tempdir().unwrap();
        let journal =
            crate::storage::Journal::open(directory.path().join("session.jsonl")).unwrap();
        (SessionState::new(journal, kind), directory)
    }

    /// 生产写入顺序:一批先落盘(镜像进日志 records 投影),再镜像进状态。
    fn commit(state: &mut SessionState, changes: &[Value]) {
        state.journal.append(changes).unwrap();
        state.apply(changes);
    }

    fn change(id: &str, value: Value) -> Value {
        json!({"id": id, "value": value})
    }

    /// 一条无 turn 的输入:generation/workflow/loop 的输入即处理记录,
    /// interactive 的排队投递同样没有 turn。
    fn input(request_id: &str, status: &str) -> Value {
        change(
            &format!("input:{request_id}"),
            json!({"requestId": request_id, "status": status, "content": "hi"}),
        )
    }

    /// 一条已纳入输入与它的 turn:未终结的工作由 turn 计数。
    fn included(request_id: &str, input_status: &str, turn_status: &str) -> Vec<Value> {
        vec![
            change(
                &format!("input:{request_id}"),
                json!({"requestId": request_id, "status": input_status, "content": "hi", "turnId": "t1"}),
            ),
            change(
                "turn:t1",
                json!({"turnId": "t1", "requestId": request_id, "status": turn_status}),
            ),
        ]
    }

    /// 七种来源各自单独成立:每个计数只由它那一类事实抬高。
    ///
    /// 在途模型调用是唯一例外:它必须由活工作拥有(见
    /// [`live_dispatch`]),因此那一行同时抬高 `unsettled_inputs`。
    /// interactive 的开放 turn 也计 `unsettled_inputs`——绑定了 turn 的输入
    /// 自己不再计。
    #[test]
    fn each_open_source_is_counted_on_its_own() {
        let cases: Vec<(&str, Vec<Value>, OpenWork)> = vec![
            (
                "unpaired tool call",
                vec![
                    input("r1", "completed"),
                    change(
                        "call:x1",
                        json!({"callRef": "x1", "status": "running", "turnId": "t1"}),
                    ),
                ],
                OpenWork {
                    unpaired_calls: 1,
                    ..Default::default()
                },
            ),
            // 在途模型调用是唯一不能单独成立的来源:拥有它的那条 turn 必须自己
            // 还开着,所以这一行同时抬高 `unsettled_inputs`(与 Python/TS 的
            // 同一行同形)。
            (
                "pending model attempt under an open turn",
                [
                    included("r1", "accepted", "running").as_slice(),
                    &[change("attempt:a1:1", json!({"number": 1, "status": "pending"}))],
                ]
                .concat(),
                OpenWork {
                    unsettled_inputs: 1,
                    unpaired_calls: 1,
                    ..Default::default()
                },
            ),
            (
                "queued input",
                vec![input("r1", "completed"), input("r2", "queued")],
                OpenWork {
                    queued_inputs: 1,
                    ..Default::default()
                },
            ),
            (
                "unsettled input",
                vec![input("r1", "accepted")],
                OpenWork {
                    unsettled_inputs: 1,
                    ..Default::default()
                },
            ),
            (
                "blocked input",
                vec![input("r1", "blocked")],
                OpenWork {
                    unsettled_inputs: 1,
                    ..Default::default()
                },
            ),
            // 开放 turn 是未终结工作的所有者:blocked 检查点同样挡住分叉。
            (
                "open turn",
                included("r1", "accepted", "running"),
                OpenWork {
                    unsettled_inputs: 1,
                    ..Default::default()
                },
            ),
            (
                "blocked turn",
                included("r1", "accepted", "blocked"),
                OpenWork {
                    unsettled_inputs: 1,
                    ..Default::default()
                },
            ),
            // 绑定了 turn 的输入不重复计:等待它 turn 的结论。
            (
                "bound input waits on its turn",
                vec![change(
                    "input:r1",
                    json!({"requestId": "r1", "status": "accepted", "content": "hi", "turnId": "t1"}),
                )],
                OpenWork::default(),
            ),
            (
                "open child",
                vec![
                    input("r1", "completed"),
                    change("conversation:child:t1:k", json!({"status": "working"})),
                ],
                OpenWork {
                    open_children: 1,
                    ..Default::default()
                },
            ),
            (
                "pending auxiliary work",
                vec![
                    input("r1", "completed"),
                    change("inbox:c1", json!({"delivery": "pending"})),
                ],
                OpenWork {
                    pending_auxiliary: 1,
                    ..Default::default()
                },
            ),
            (
                "scheduled round",
                vec![
                    input("r1", "completed"),
                    change("loop", json!({"active": "r1"})),
                ],
                OpenWork {
                    scheduled_rounds: 1,
                    ..Default::default()
                },
            ),
            (
                "closing",
                vec![input("r1", "completed")],
                OpenWork {
                    closing: true,
                    ..Default::default()
                },
            ),
        ];
        for (name, changes, expected) in cases {
            let (mut state, _directory) = state(SessionKind::Interactive);
            commit(&mut state, &changes);
            assert_eq!(open_work_of(&state, expected.closing), expected, "{name}");
        }
    }

    /// 收尾事实与丢弃都不算工作;计数按记录当前值合并多次提交。
    #[test]
    fn closed_and_discarded_inputs_leave_the_timeline_open() {
        let (mut state, _directory) = state(SessionKind::Interactive);
        commit(&mut state, &[input("r1", "accepted")]);
        commit(
            &mut state,
            &[input("r1", "completed"), input("r2", "queued")],
        );
        commit(&mut state, &[input("r2", "discarded")]);
        assert_eq!(open_work_of(&state, false), OpenWork::default());
    }

    /// pending attempt 只在仍有活工作拥有它时算在途;孤儿事实不挡分叉。
    ///
    /// 每次 attempt 的终态都先于它的输入终态写下,所以在已终结输入下留存的
    /// `pending` 是一次本地收尾已保存的派发(被停止或崩溃打断)。计它会令被取消
    /// 过的 session 永久不可分叉。表驱动逐行固定无 turn 输入的活集合
    /// (`accepted`/`queued`/`blocked` 都算拥有)与两个反例
    /// (`completed`/`cancelled`);开放 turn 的拥有路径由上一条表驱动覆盖。
    #[test]
    fn a_pending_attempt_is_in_flight_only_while_a_live_input_owns_it() {
        // 拥有 pending 的活输入自己要么是未终结输入(accepted/blocked),要么在排队。
        let owning = |own| OpenWork {
            unpaired_calls: 1,
            ..own
        };
        let accepted = || owning(OpenWork {
            unsettled_inputs: 1,
            ..Default::default()
        });
        let queued = || owning(OpenWork {
            queued_inputs: 1,
            ..Default::default()
        });
        let cases: Vec<(&str, Vec<Value>, OpenWork)> = vec![
            (
                "orphan under a completed input",
                vec![
                    input("r1", "completed"),
                    change("attempt:a1:1", json!({"number": 1, "status": "pending"})),
                ],
                OpenWork::default(),
            ),
            (
                "orphan under a cancelled input",
                vec![
                    input("r1", "cancelled"),
                    change("attempt:a1:1", json!({"number": 1, "status": "pending"})),
                ],
                OpenWork::default(),
            ),
            (
                "owned by an accepted input",
                vec![
                    input("r1", "accepted"),
                    change("attempt:a1:1", json!({"number": 1, "status": "pending"})),
                ],
                accepted(),
            ),
            (
                "owned by a queued input",
                vec![
                    input("r1", "queued"),
                    change("attempt:a1:1", json!({"number": 1, "status": "pending"})),
                ],
                queued(),
            ),
            (
                "owned by a blocked input",
                vec![
                    input("r1", "blocked"),
                    change("attempt:a1:1", json!({"number": 1, "status": "pending"})),
                ],
                accepted(),
            ),
        ];
        for (name, changes, expected) in cases {
            let (mut state, _directory) = state(SessionKind::Interactive);
            commit(&mut state, &changes);
            assert_eq!(open_work_of(&state, false), expected, "{name}");
        }
    }

    /// 计数跨多批累积,同一记录被后续批次替换后不再计入。
    #[test]
    fn counts_follow_the_latest_value_of_each_record() {
        let (mut state, _directory) = state(SessionKind::Workflow);
        commit(
            &mut state,
            &[
                input("r1", "accepted"),
                change(
                    "call:x1",
                    json!({"callRef": "x1", "status": "running", "turnId": "t1"}),
                ),
                change("conversation:child:t1:k", json!({"status": "working"})),
            ],
        );
        assert_eq!(
            open_work_of(&state, false),
            OpenWork {
                unsettled_inputs: 1,
                unpaired_calls: 1,
                open_children: 1,
                ..Default::default()
            }
        );
        commit(
            &mut state,
            &[
                change(
                    "call:x1",
                    json!({"callRef": "x1", "status": "succeeded", "turnId": "t1"}),
                ),
                change("conversation:child:t1:k", json!({"status": "completed"})),
                input("r1", "completed"),
            ],
        );
        assert_eq!(open_work_of(&state, false), OpenWork::default());
    }

    /// 不是这些 id 的记录不参与计数:时间线记录本身不是工作事实。
    #[test]
    fn timeline_records_are_not_work_facts() {
        let (mut state, _directory) = state(SessionKind::Interactive);
        commit(
            &mut state,
            &[
                change(
                    "node:n1",
                    json!({"nodeId": "n1", "parent": null, "seq": 1, "depth": 1}),
                ),
                change(
                    "branch:b1",
                    json!({"branchId": "b1", "head": "n1", "baseHead": "n1", "createdSeq": 1}),
                ),
                change(
                    "point:p1",
                    json!({"pointId": "p1", "nodeId": "n1", "kind": "interactive-start"}),
                ),
                change("current", json!({"branchId": "b1", "head": "n1"})),
            ],
        );
        assert_eq!(open_work_of(&state, false), OpenWork::default());
    }

    /// 收件箱只数未消费的:`consumed` 与 `discarded` 都是已完成的事实。
    #[test]
    fn consumed_or_discarded_messages_are_not_pending_work() {
        let (mut state, _directory) = state(SessionKind::Interactive);
        commit(
            &mut state,
            &[
                change("inbox:c1", json!({"delivery": "consumed"})),
                change("inbox:c2", json!({"delivery": "discarded"})),
            ],
        );
        assert_eq!(open_work_of(&state, false), OpenWork::default());
        commit(
            &mut state,
            &[change("inbox:c3", json!({"delivery": "pending"}))],
        );
        assert_eq!(
            open_work_of(&state, false),
            OpenWork {
                pending_auxiliary: 1,
                ..Default::default()
            }
        );
    }
}
