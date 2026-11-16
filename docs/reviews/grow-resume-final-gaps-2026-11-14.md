# Grow resume 工作收官后的差距分析：值得参考而 Solaris 未做的

分析日期：2026-11-14。Grow 侧固定证据：`codex/resume-working-state` 分支 `733d2c72e`（v2.6.14 "transformed session recovery"），change 已归档为 `openspec/changes/archive/2026-11-15-resume-from-working-state/`（全部任务勾选、最终 release-profile 验证完毕）与新增 `2026-11-15-index-transformed-session-branches`。Solaris 侧已落地核对：三语言 `journal-read-index`（T1/T4/T5）、TS `loop-input-birth-index`（T2）、`listInputs` 投影记忆化与 `admittedRequestIds`（T3）——热路径闭环完成；`history.ts` 无记忆化（N2 未做）、T6 未启动（触发评估待 B/2B 实测）。

## 1. Grow 收官状态（供参照的终点数字）

- 515.73MB journal（30,000 closed Tool pairs）：输入就绪 5,037→177ms、最近页 4,696→164ms、旧页 1,769→305ms、空闲退出 ~133ms；冷 hydrate 仅 1 条 retained 记录（257–259B）+ 673B 尾部，中位 0.48ms；manifest 替换两侧崩溃恢复 150/26ms，恢复保留 **0 条历史记录**。
- 全部生命周期家族（Tool/Request+记账/receipts/workflow/goal/notice/communication/coordination）均落到"发布 cut + 精确查找 + 有界 retained"；等价性以 Surface/suffix digest 与 dense replay 对比证明。
- v2.6.14 新增：**rewind/投影等转换会话的结果也发布进 working-state generation**——旧版这里会退回 dense 分支重读（`load_light` 2,713ms），补上后 45ms、旧页 RPC 1,259→1.38ms。

## 2. 差距清单（Grow 已做且验证有效、Solaris 未做）

| # | Grow 机制 | Solaris 现状 | 建议 |
| --- | --- | --- | --- |
| G1 | 持久化派生索引 + 写时发布 + manifest（冷开只 hydrate 有界现场 + 重放尾部） | T6 搁置中，冷开仍全量重放（C1） | 维持既定触发条件；本表 G2/G3 应并入 T6 设计输入 |
| **G2** | **转换边界发布**：rewind/投影的验证结果作为新 cut 发布进同一 generation；canonical 事件与所选展示顺序**分别按原坐标寻址**；复用坐标不返回被丢弃前驱；物理去重仍含被丢弃事实；转换提交与 manifest rename 之间停止→一次 canonical 修复 | **无对应物**。rewind 后 B 分支读取每次走 `snapshot({seqs})` 过滤（`history.ts`/`facts.ts` 无记忆化，N2 族）；T1 的 memoized selection 只覆盖 inputs 路径 | **T6 最重要新输入**：Grow 的教训是第一版工作态发布没覆盖 rewind 路径，成了显式遗留反例（v2.6.13→v2.6.14 专门补）。Solaris 索引设计从第一天就要把"分支转换 = 一次发布边界"纳入（rewind 提交四类记录 `branch:`/`current`/回执**不新增 node**，空 B 与 A 同 head 不合并——见双路研判修正），而不是先做线性路径再补 |
| **G3** | 冷开必需集瘦身：published 历史 provider body/采样体移出 indexed 执行折叠，缺失仅在 full load/审计时拒绝；执行必需 blob 保留同步校验 | N1 已确认存在（`newresponse.ts` 冷开读全部 >8KB artifact 正文，实现方佐证 20.8MB journal 冷读 554MB/568ms），判定为 T6 输入决策项但未落地 | 维持判定；G3 的实现形态（digest 过校验、正文消费时读取、两类校验分开）可直接作 T6 change 的机制参照 |
| G4 | 恢复用精确查找 + 有界 retained 替代全量折叠（各执行家族 cut） | N2 未做（`checkedTimeline` 每读重建、`conversationMessages` 全扫、`conversationKey` 线性 find）；另有 N4 观察项 | 已判定单列任务（与冷页读合并重划写权），未落地；Grow 收官证明该族可做到"0 条历史 retained" |
| G5 | 传输有界字节续读：8MB 继承消息按字节续读重组，响应索引按最近 ContextRebuild 分区 + 物理锚 seek | N3 记录形状未做（`messages()` 页只限条数不限字节） | Grow 提供了参照实现；仍按实现方判定为非阻断候选 |
| G6 | 旧数据迁移：背景（取 writer lease 前）建索引、发布时复查 journal+目录、无索引直开路径保留并单独测量（26s 记录在案） | 未涉及；T6 落地时 ori5 隔离目录的存量胖 journal 就是真实迁移对象 | T6 change 须含迁移顺序与"直开未迁移卷"的可见降级。**双路研判修正（2026-11-14）**："取 lease 前建索引"与 Solaris 卷锁冲突（锁先于任何 Journal 打开、第二进程 409）；等价物 = 停服离线预建（§4.6 停服窗口）或持锁首次 dense 打开末尾发布。见 [双路合成](t6-dual-review-synthesis-2026-11-14.md) §1.5 |
| G7 | 对抗面新增：转换提交与展示标记之间停止、ACK 丢失、被丢弃分支不得贡献读量、无关分支损坏不阻塞 | rewind 对抗验收已完成（timeline-branches@0.1.0），但无索引化后的对抗面 | 已采纳的 T6 对抗清单（句柄重开、同长度改写、torn tail、manifest 两侧）基础上，补 G2 的四个新失效面 |
| G8 | 页读取按序号定位组边界（旧页 RPC 1,259→1.38ms，不再逐行走到组边界） | `messageViews` 全扫后切页（实现方在途形状） | 并入 N2 单列任务的目标形态 |

## 3. 结论与传递要点

1. Solaris 热路径（T1–T5）已闭环，与 Grow 的"常驻查询改造"分片对齐；**下一个未覆盖层全部集中在冷开与转换路径**，即 G1–G4/G8 同属一个任务族（实现方已把冷页+N2 合并单列，T6 触发评估待实测）。
2. **G2 是本次新增的最有价值输入**：Solaris 有 rewind/分支而 Grow 的第一版索引发布恰恰漏了它——v2.6.14 用"转换边界发布 + 双坐标寻址 + 一次 canonical 修复"补齐，数字从 2.7s 降到 45ms。T6 若立项，索引的 generation 设计应原生包含分支转换发布，避免重走 Grow 的两步弯路。
3. G3/G5/G6/G7 分别为 T6 的必需集决策、N3 参照实现、迁移顺序与对抗面提供直接机制参照，均已在表中标明落点。
4. 方法论（fresh-executable control、分段计时、digest 等价、生产写入形状 fixture、双侧崩溃恢复）已被实现方采纳，无需重申。

本文为调研结论；G2 并入 T6 设计输入与否由实现 session 独立判定。

## 4. 移交回执（2026-11-14，继任实现 session 确认）

原实现 session（01a1c9fe）已离线，交付由继任 session（01a1dfe2）接收：**G2 认可并入 T6 设计输入**（若立项，generation 设计第一天原生包含分支转换发布），G3/G5/G6/G7 一并归档为 T6 背景材料；触发条件（B/2B 实测）不变。继任 session 当前优先级为用户直接委派的部署任务（将基线 `22d9f6f` 后 62 个 TS 提交重新打包进 macro-observatory 并部署 ori5；勘察发现 wedge 容器自 11/12 起 unhealthy、99% CPU 已 74+h 未处理，随本次部署一并处置），T6 立项评审在部署收尾后以本文为输入单独进行。

## 5. 双路独立研判修正（2026-11-14，后置补充）

sol 与 grok-4.7 两路独立分析（[sol 指南](t6-implementation-guide-sol-2026-11-14.md)、[grok 指南](t6-implementation-guide-grok-2026-11-14.md)、[合成裁决](t6-dual-review-synthesis-2026-11-14.md)）对本表的三处修正：**G2** rewind 提交不新增 node（`branch:`/`current`/回执四类记录，空 B 与 A 同 head 不合并）；**G4** 冷页增量已由 `sharedSnapshot` 落地，N2 剩余主体是分支读 `snapshot({seqs})` 深克隆（B=1351 时约 93%），`checkedTimeline` 仅 0.33ms；**G6** 见上表修正。双路一致裁决：T6 现在不写代码，先跑冷开测量协议（绝对预算门），合并后的唯一下一步是执行 sol E0 = grok 片 0。
