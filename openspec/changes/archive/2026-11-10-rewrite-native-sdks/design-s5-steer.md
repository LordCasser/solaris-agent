# S5：主 conversation 的 steer 投递与 step 纳入

2026-11-05 用户要求完成 S5/S7，每阶段验收后提交。S5 落实既有 steer 无 turn 绑定裁决，不增加独立 inject API；inject 指已接纳外部输入在安全边界进入主历史的内部动作。基线为已验收 S4/S6 的 `e6f4baf`，首次发布前包和 schema 仍为0.1.0。

## 公开操作与记录

TypeScript `Session.submit(requestId, content, {branchId?, mode?: 'followUp'|'steer'})`；Python `await session.submit(request_id=..., content=..., branch_id=None, mode='followUp')`。Rust 保留 `submit` / `submit_on_branch`，增加 `steer(request_id, content)` / `steer_on_branch(request_id, content, branch_id)`，复用同一接纳所有者，不建第二控制入口。steer 只支持 interactive，其余 kind 返回 unsupported-capability；TS/Python 未知 mode 为 invalid-input。全 session 已接纳 requestId 仍优先按当前 read 返回原句柄，不重新解释 mode/branch/content，不发生停止。

外部 steer 与 followUp 都是原 `input:<requestId>` 记录。未绑定输入仍用本语言既有 queued 状态，内部 `delivery:'next-step'` 表示等待主 step；不保存 targetTurnId。普通 followUp 的缺省 delivery 为 next-turn。没有开放主 turn 时 steer 按普通 next-turn 接纳并推进；有 running/blocked 主 turn 时只持久 queued/next-step，不取消模型/工具/child、不提前写用户消息。容量计全部 queued/unbound 输入（包括 next-step），同一次原提交最终复查；fallback 无新增输入，不重新消耗容量。接纳冻结原 branch 与绝对期限，原幂等/当前 read/branch 重查和真实拒写原子性不变。通用 inbox.deliver 仍由调用方决定 wake，不把已有内部 send 无唤醒合同改成所有 next-step 自动驱动。

## 唯一状态与消费所有者

Session 继续持有 Journal、inputs/turns/messages、submission 句柄和原 driver。新增或就近放置 session/steer 的同步 staging/claim helper，不建 Task、StepRecord、队列副本或调度器。core 只通过当前主 conversation 的既有端口调用；child、workflow、loop 不消费外部 steer。内部 inbox send 仍用原 inbox 记录和当前材料授权，不能成为新的外部输入。

主 before_round 在上一个工具批完整配对后、冻结新请求前 claim；完成门在普通回答或 standalone end 的实际成功提交前再次 claim，并在 child join 等待后复查。pending 按原接纳顺序一次全量纳入同一主 turn，marks（delivery:claimed、turnId）、用户消息和 conversation 物理消息数在原单批提交；expired 项同批 discarded/deadline、无用户消息、不终止仍有效的 turn。claim 后输入保留自己的 requestId/原接纳时间与期限，只绑定原 turn，不另建 turn；原 turn 的 requestId 仍为最初 owner，模型/工具额度不能重置。所有绑定输入按同一 turn 的结果投影及 settle，取消任何该 turn 的身份仍以 canonical turn owner 写 stop/驱动有限收尾。

有效 pending 使旧完成候选失效并继续原 turn 的下一模型，不能先完成再另开 turn。完成门的异步检查与真正终态提交之间仍可能接纳新 steer；最终同步提交片段（Rust 同一 state 锁）必须再次检查/claim，并把 deferred 结果返回原循环，不能只有一个异步 hook。TypeScript 的 settle/private completion、Rust complete_turn* 与 Python close_turn 的内部结果可加 deferred 指示并适配主循环；不改变公开 Submission 结果。standalone end 的 assistant/工具回执须先按原序配齐，claim 的用户消息不能占用预先分配的回执 index：提供者接受原 end extra/staged facts，在同一最终提交中先配对再 claim，或调用方先完成原配对后调用 claim；禁止先独立追加用户消息再 flush 旧 index。已过期 pending 不阻止当前候选完成。

纳入后有效期限为原 turn 与各已纳入输入期限的最早值。原输入的接纳期限不改写；turn 可持久保存收紧后的 deadlineAt，执行消费者在每个安全边界从当前 turn 派生 effective record，继续给原 round/tool/child join 端口传该期限，不重建旧冻结请求。无期限不扩大有期限值。当前持久停止、closing、turn 已终态、原期限已到均先于 claim；所有宿主回调后复查当前资格，拒写不发布成员/消息/句柄结果。

## 终态、恢复与唤醒

未 claim next-step 在主 turn 失败/取消终态同一提交中改为 next-turn（保持原接纳序、branch、deadline），不受 queue=discard 丢弃。followUp 仍按原 queue 策略处理。正常完成前有效 pending 已被完成门纳入；遇停止/恢复或最终竞态的剩余 pending 也由该终态批退化，绝不绑到已闭合 turn。下一 FIFO 推进只处理 next-turn，blocked turn 不因 steer 被自动恢复。

终态组批中的时钟、工具闭合与 child 收尾也可能同步重入接纳。所有这些回调结束后，再从当前 inputs 选择本 branch 的未绑定 next-step，纯同步生成 fallback 修订并提交；普通队列丢弃不能先覆盖这些输入。同批每个 input 只写一个修订，采用 queued 的修订不重复添加 FIFO 位置。事务化打断的 `queue=discard` 仍须把存活 steer 算入本批留下的容量：若 steer 加新输入超限，零停止、零新接纳、零 fallback 写入，原工作继续。这个复查属于原停止/接纳事务，不新增容量所有者。

冷开只还原，不 claim、不派发；显式 recover 沿原 admitted wait/中断收尾策略，pending 与 claimed 身份由持久事实决定，claim 前崩溃可纳入或随原失败 fallback，claim 后不重复追加。openWork/rewind 忙时判据包括未消费 next-step，当前分支隔离和固定历史不变。

steer 接纳后可 notify 原 waiter，但不启动第二 driver。外部 steer 不解除尚未完成的工具批或改写已接纳 observe(wait) 工具：其 claim 点仍须等该原批配齐；notify 只使原等待者复查提交事实。完成前 child join 的安全门须能发现主 pending 并返回继续原模型，不能永久等旧候选的 join，也不能把有活动 child 的旧候选提交为成功。

## 增量与验收

1. 接纳模块：公开入口→原投递→queued/next-step（或空闲 next-turn），独立 Tier3 验收幂等、容量、branch/权限重入、真实拒写；不实现 claim。
2. 主 step 消费：before_round/完成门→原序单批 claim→共享 turn 结果、有效期限；验证采样中/工具中/普通答案/end/child join、过期与冷开前后，保留S6配对索引及原预算。
3. 终态投递处置：原失败/取消/recover同批 fallback 与 FIFO、N:1 stop目标/结果及忙时查询；失败提交零部分变更，停止优先。

每项 coder 只承担一个模块的一项上述行为及必要调用方/测试/就近README，三语言同一合同；父代负责根合同、接口裁决、最终集成及每项交付 review。里程碑从公开包入口验证一轮输入+steer共用turn、fallback新turn、cold零派发，完成三语言全量、实际分发消费与独立 review 后提交S5；S7另立并行调查合同，不混入本提交。
