# workflow 期限声明入口

## Why

下游 skynet 的 AI 研判场景要求接纳起 45s 内向告警系统交付结论。现状是"期限机器在、声明入口缺"：

- 期限机器已交付：`deadline_of(&record)` 在 workflow 的 sample/save/finish 各门生效（`session/state.rs:928`），recover 时过期中断在 execute 门前按 `failed/deadline` 收尾且不驱动（`session/workflow.rs:452-464`），blocked 到期由 `settle_blocked` 收尾。
- 四类 channel 中 generation/interactive/loop 均有 `timeout_ms: Option<u64>` 声明并在接纳/轮记录写 `deadlineAt`；workflow 是唯一例外（`Channel::timeout_ms()` 对 `Workflow` 硬编码 `None`，接纳与续行记录均不写 `deadlineAt`），期限机器对 workflow 输入恒空转。设计文档 `docs/design/service/03-channels.md` 本就要求四类 channel 原期限且恢复不重新计时。
- 宿主替代方案（进程内计时器 + `cancel()`）无法表达"同输入恢复沿用原期限"：崩溃重启后计时器消失，恢复的输入获得完整预算重新执行，跨重启硬上限无法承诺。`investigate`/`request` 无 deadline 参数，宿主无法把期限注入冻结请求。

三模型接纳裁定（grok-4.7 接纳、gpt-6.2-sol 有条件接纳、架构师接纳，2026-11-18）认定这是既有共享期限面的写点缺口而非新机制；下游需求为实测现状而非假设。详细裁定与备选方案否决记录见 [design.md](design.md)。

## What Changes

- `WorkflowChannel` 增加 `timeout_ms: Option<u64>` 声明（`valid_limit` 校验：正整数、`SAFE_INTEGER` 上界、0 拒绝），与 generation/interactive/loop 同形；`Channel::timeout_ms()` 的 Workflow 分支改为读取它。
- 两处写点按既有同形模式（`timeout_ms().map(deadline_after)`，参照 loop 的 `round_record`）：workflow 接纳记录与 rewind 后显式续行记录。续行期限按**新接纳时刻重算**，不继承原输入——这是根 timeline-branches 合同（「身份与实际消耗不回退」）的既有规定，零合同改动。
- 配置面：workflow 的 `limits()` 限额集合纳入 `timeoutMs`（ceiling = channel 声明值），与 loop 同形。channel 未声明 `timeout_ms` 时无该限额项，配置面拒绝该键——channel 默认是配置面覆盖的前置（既有 `selection`/`stamp` 守卫语义）。
- 不改 `deadline_of`、不碰 `settle_blocked`、不新增"只收紧"机制（`bounds`/`ranged` 已结构性保证配置值 ≤ channel 声明值）、不引入新一致性机制。
- 默认 `None` = 现行为，存量声明与数据卷零影响。

## Impact

- 公开行为变化：声明了 `timeout_ms` 的 workflow channel，其输入（含续行）获得持久 `deadlineAt`；过期成功被各门拒绝，同输入 recover 不刷新期限（跨重启硬上限：能拒绝逾期成功，不承诺停机期间按时送达）。
- 版本：随下次正式发布统一 `0.2.0`（与 request 同 key 唯一同一批次）。
- schema：`workflow-channel` 与 `session-configuration` 随 0.2.0 发布升 `0.2.0`（声明面新增结构 + 可观察语义变化 + 配置面按 kind 开放变化；其余 schema 不受影响）。**更正（2026-11-19 发布评审）**：design「schema 评估」中"维持 `0.1.0`"的初步裁定被评审推翻——版本合同明文"共同结构或语义变化 SHALL 更新受影响的 schema 版本"，以该合同为准。
- 受影响文档：根 workflow-channel spec、三语言 workflow/definitions 模块 README、实现矩阵。
- 验证：Tier 2 + 强制停止/期限竞争与恢复组合场景（清单见 design.md），时钟注入确定性验证；真实杀进程与源码外分发消费归 0.2.0 发布门禁。
