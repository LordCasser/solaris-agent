# session/interactive：interactive 的批次组装与队列协调

`interactive/` 承载 interactive channel 在 session 侧的全部协调：把一次接纳、一次 turn 终态或一次停止组装成一批变更，并在主 conversation 空闲时按 FIFO 推进队列（过期队首直接丢弃，再提升第一个有效项）。每条输入在第一次接纳时固定当时的 `branchId`，排队期间及晋升后都保留该归属。

## 架构位置与职责边界

- 职责参照 [arch_example/core/execution/interactive](../../../../arch_example/core/execution/interactive/README.md)：session 串行接纳输入、锁定每项输入的配置与分支，channel 连接输入队列和主 conversation 推进。
- 这里不维护第二份 transcript：持久消息、turn 记录与队列顺序都来自已提交日志（[`../state.rs`](../state.rs) 的 `order`/`inputs`/`turns`/`messages`）。

关键边界：

- 本模块决定"写什么"和"何时写"，不执行模型调用。执行策略在 [core/execution/interactive](../../core/execution/interactive.rs)。
- 一次接纳、一次终态、一次停止各自是**一批**：
  - 同一批里 input 记录、turn 记录、消息与 conversation 计数一起提交，且同一变更 id 只出现一次（journal 会拒重复 id）。
  - 实际提交委托 `SessionState::append` 同批补 timeline node/head；`close_turn` 显式请求 `interactive-turn`，完整候选仍有队列、开放 turn、未配对调用、pending attempt、child 或收件时不发点。
  - close 与 pump 保留原来的两个物理批，查询仍按当前忙时判据拒绝分叉。
- 队列不复制：FIFO 顺序就是接纳顺序，冷重放按持久化的 `admittedSeq` 重建。
- 停止决定点名输入，所以重启后不波及停止之后才接纳的输入。

上层职责见 [../README.md](../README.md)，记录形状见 [core/conversation](../../core/conversation/README.md)。

## 当前功能

- **接纳**（`batch::admission_on_branch`）：
  - session 的 [`../admission.rs`](../admission.rs) 在最终提交锁内先按 `requestId` 幂等查找，再验证显式 branch 与 current，或捕获 current；接纳批把这一个 `branchId` 写进 input。
  - 空闲时把输入纳入为 `accepted`，并在同一批创建它的 `running` turn、绑定（`turnId`）与用户消息 + 计数递增；忙时只接纳为 `queued`——排队是投递状态，没有 turn，也不触碰历史。
  - `active` 仍由调用方给出，不由本函数从 `state.active` 再推一遍：`state.active` 只是运行期镜像，冷重放不重建它，两处推导会让同一份事实换答案。
  - 输入记录另带自己的接纳时刻 `acceptedAt` 与期限 `deadlineAt`，排队的输入在提升时不重算期限，且 clone 原记录保留 `branchId`；最终提交锁内、全部 staging 之后由 [`../selection.rs`](../selection.rs) 盖上本批 `selection`（排队/next-step 输入同样有），之后 configure 不再改它。
- **队列容量**（`batch::require_capacity`）：在原 state 锁内从已提交 inputs 加本批候选修订计算最终 queued 数。普通接纳计现有队列加1；interrupt 在组批完成后计存活队列（discard 仍保留 steer）与本批新输入；超限为 `queue-full` 429，整批不追加。未声明不限。
- **丢弃**（`batch::stage_discards`）：
  - 把 queued `followUp` 按原原因改成 `discarded`（code 留在输入上）；未绑定 `next-step` 留给终态 fallback，不进入普通丢弃。
  - 排队的输入没有 turn，丢弃不产生 turn 记录。
  - 级联判的是这次提交**留下**的队列：候选是已提交的排队输入加 `pending`（同一批才接纳、投影里还没有的记录），`keep` 点名本批不得丢弃的 id——一个批次里同一个变更 id 只能出现一次。
  - `pending` 与 `keep` 都由知道自己在接纳什么的调用方传入（打断并发送传本批新接纳的输入），而不是让级联去猜迭代来源的时序。
- **停止批**（`batch::stage_cancel`）：
  - `stop` 记录（含 `requestId`，`queue=preserve` 时另带 `"queue": "preserve"`）+ 被点名 turn 的 cancelled 终态（终态唯一在 turn）+ 排队处置 + 该 turn 未配对工具调用的闭合回执（F5，
  - 经 [core/tool receipt](../../core/tool/README.md) 的 `stage_open_closures`）+ 本 turn 全部 working 委派 child 的级联取消闭合（F7，最深在前）。
  - `queue` 是调用方已解析的选择：`Preserve` 跳过整个丢弃级联并把意图写进决定（缺省 `Discard` 不写字段，旧记录天然按它读）；`Discard` 时 `keep`/`pending` 原样转发给 `stage_discards`——取消两者都不传，只有把接纳并进同一批的打断并发送会传。
  - 目标必须绑在一条仍开放（`running`/`blocked`）的 turn 上；没有开放 turn 的排队投递不是取消目标（`nothing-to-cancel` 409）。
- **主 step claim**（[`../steer.rs`](../steer.rs)）：
  - 只消费当前分支主 running turn 的 queued/next-step，按原接纳序同批绑定 accepted/claimed、追加用户消息并收紧 turn.deadlineAt；过期 pending 同批 discarded/deadline，无用户消息。
  - 停止、closing、非 running turn 与有效原期限优先。
  - 原 input 的期限/接纳身份不改写，turn 的 opening `requestId`、driver 与额度沿用。
  - cold open 只还原。
  - 终态路径在闭合事实组装后复用 `stage_fallback`，把本 branch 未 claim `next-step` 同批改成 `next-turn`；不写消息、不建 turn、不改原序/身份/期限，本批已修订输入不重复添加。
- **终态批**（`coord::close_turn`）：
  - 提交 turn 终态与整组追加消息（assistant 文本 / end 回执 `extra` / 失败与取消时未配对调用的闭合回执与本 turn 委派 child 的级联取消——成组追加共享一次 `messageCount` 递增），失败/取消时同批按策略处置 `followUp`，并将未 claim steer 退化为 `next-turn`；
  - 随后唤醒委派等待方并取消其驱动任务；
  - input 记录保持把它纳入的投递态，不复制结果或原因（`output`/`code` 只进 turn）。
  - 失败终态另可在 `code` 旁带一个 `details`：驱动器把实际失败的 `Error` 交给 `fail_turn`，`recover()` 的收尾段交它重放的那份判定（`settle_interrupted_turn`），写入前都经 `public_diagnostics`；停止决定赢下的 `cancelled`、检查点与成功终态都不带它。
  - 已保存的停止决定优先，迟到收尾以 cancelled 结束，并**按决定自己的 `queue` 选择**处置队列——是否读这份决定由收尾来源判定（[`keeps_queue`](../state.rs)）：决定点名本 turn（`stopped_turn(...)` 命中）或这次收尾是崩溃丢掉的结局（`Finalize::Interrupted`，只有 `recover()` 传）才豁免，没有决定的纯业务失败仍是按缺省丢弃。
  - `running` 可收成任何终态；blocked 检查点只接受停止或失败收尾，普通 `completed` 对它是空操作。
  - `reopen_turn` 把 blocked 写回 `running` 并去掉 `code`/`blockedAt`，不新建 turn；这是获准续行的写入，收尾段不调用它。
  - `complete_turn`（文本）与 `complete_turn_with`（end 参数作为结构化 output + end 回执）在最终锁内再次检查 pending；存在有效 steer 时同批 claim 并返回 deferred，原循环继续，end 回执先于用户消息分配物理 index。
  - 无有效 pending 才提交成功并 `pump()` 推进队列；已过期 pending 与成功同批丢弃。
  - `defer_main_end` 为异步完成门已推迟的 end 组合原回执与 claim。
  - 每次终态从已提交 turn 向全部绑定 Submission 发布同一投影，input 不复制终态。
  - 普通文本完成的引用只走 `complete_turn` 的 `Option<(&Value, &str)>` 内部参数（原协议结果与最终派发的 request ref，可为压缩 replacement）：最终 effective 终态在这次收尾里仍是 `completed` 时，终态带私有 `responseRef`，assistant 消息在同一批里带原 content、完整 blocks 与同一引用；
  - 完成门推迟、停止决定先行或收尾成 failed/cancelled 时不写引用，消息退回原正文形状。
  - `fail_turn` 与 `complete_turn_with`（end 结构化候选）传 `None`；`defer_main_end` 只沿原路径提交 end 回执与 claim，不调用 plain 完成入口。
  - provider 自报的同名字段从不作为引用来源。
- **提升**（`coord::pump`/`stage_promotion`/`queue_head`）：
  - 只在主 conversation 空闲时推进 `next-turn`（普通输入未写 delivery 时同义），`next-step` 不由 pump 晋升。
  - 业务失败、取消收尾与显式 recover 后均沿原 pump 推进；recover 若刚把 blocked turn 续成运行中的原 turn，这次不 pump，队列仍排在它后面。
  - 到期的 blocked turn 在收尾段按 `deadline` 关掉，并随这次失败丢弃已过期的排队项，不启动后继。
  - `queue_head` 按接纳顺序扫出队首，它之前已过期的 queued 项由 `pump` 在同一批里改成 `discarded`/`deadline`（与 `batch::stage_discards` 同一记录形状：只改投递状态并留下原因，没有 turn、用户消息或模型调用），有效队首由 `stage_promotion` 同批创建 `running` turn、绑定与用户消息并登记为活动项——
  - 提升保留输入的 `acceptedAt`/`deadlineAt`，不重算期限。
  - 整批 append 成功后才 apply、发布被丢弃项的 Submission 结果并启动新 turn；队列全部过期时只提交丢弃批，每个等待方仍拿到 discarded。
  - 更早的 `running` 或 blocked 检查点仍挡住队列（`head: None`），它后面的过期项不当场处置，阻塞解除后才逐条判定。
- **取消目标**（`coord::cancel_target`）：正在执行的主 turn，否则最近的开放 turn（含 blocked 检查点），再否则最近的已纳入输入——turn 已收尾的目标由调用方原样返回原结果；排队投递没有 turn，没有开放 turn 时它不是取消目标。
- **turn 级取消目标**（`coord::turn_target`）：
  - 按"有输入绑定这条 turn"解析，是主 conversation 归属的唯一判据。
  - child 与调查的 turn 同样记在 `turns` 表里且 `requestId` 是父输入的 `requestId`，所以按 turn 表解析会把父输入当目标；解析不出输入的（未知 id、child、调查、非 interactive）由 `Session::cancel_turn` 统一报 `nothing-to-cancel` 409。
  - 已收尾的 turn 仍解析成功，交给已收尾只读路径返回原终态。

## 文件

文件 | 当前功能

- [`../interactive.rs`](../interactive.rs)
  - 父模块声明：
  - `mod batch; mod coord;` 与对外可见的重导出（`Discarded`/`admission`/`admission_on_branch`/`publish_discards`/`require_capacity`/`stage_cancel`/`cancel_target`/`reopen_turn`/`turn_target`）。
- [`batch.rs`](batch.rs)
  - 批次组装：
  - `Admission`/`Discarded` 类型、`PRESERVE`（停止决定里保留队列的唯一字面值，定义在 [`../state.rs`](../state.rs)）、
  - `require_capacity`（原输入与本批修订派生的最终 queued 容量）、
  - `admission`（`active` 由调用方给出；`admission` 为既有 generation/interrupt 接纳捕获 branch 默认值，`admission_on_branch` 接收统一 admission 模块已验证的目标）、
  - `stage_message`、`stage_discards`（`keep`/`pending` 描述本批留下的队列）、
  - `stage_cancel`、`publish_discards`（含接纳/容量/停止批的单元测试）。
- [`coord.rs`](coord.rs)
  - `impl Session` 的 interactive 部分：
  - `close_turn`（终态唯一在 turn，含 end `extra` 与闭合回执成组入史；失败/取消的队列处置按 [`keeps_queue`](../state.rs)，是否读决定里的 `queue` 由 `finalize` 与 `stopped_turn` 命中共同判定；`finalize` 由调用方给出，只有 `recover()` 传 `Finalize::Interrupted`）、
  - `reopen_turn`（blocked 写回 running）、
  - `fail_turn`（失败提交后推进 fallback FIFO）、
  - `settle_interrupted_turn`（恢复收尾段的中断收尾：与执行链失败同批但零晋升，携带该轮已判定的 `code` 与它的诊断或是没人判过的 `result-unknown`）、
  - `complete_turn`、`complete_turn_with`（成功提交前同锁复查 claim，返回 deferred）、
  - `defer_main_end`（先配 end 回执再 claim）、
  - `pump`（同批丢弃过期队首并晋升第一个有效项，append 后才发布/启动）、
  - `stage_promotion`（纳入批建 turn）、
  - `queue_head`（返回有效队首与它之前的过期前缀；更早的开放 turn 挡住时 `head` 为空，它之后的排队项不当场处置）、
  - `cancel_target`（会话级目标）、`turn_target`（turn 级目标，按输入绑定核归属；含队首遮挡的单元测试）。

## 共同合同

- [根 openspec](../../../../openspec/) · [interactive-channel](../../../../openspec/specs/interactive-channel/spec.md)

[上一级](../README.md)