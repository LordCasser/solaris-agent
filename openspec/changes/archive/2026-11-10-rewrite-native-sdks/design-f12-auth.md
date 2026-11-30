# F12：权限完整化——authorize 全动作面与恢复三分流

这是实施设计。共同合同锚：[session-service](../../../specs/session-service/spec.md) 的「可信归属与当前授权」（创建、提交、读取、观察、取消时检查相应当前权限；授权不明 blocked、撤权有限收尾、重新授权不自动重做）、「有限取消与关闭」五条优先序与「进程恢复与版本固定」（resume 显式入口负责完整恢复检查；读取、重新登录及重复提交不触发恢复；恢复检查期间关闭不能重新启用执行）。目标树参照早先 `arch_example/session/resume.md` 的设计边界：宿主显式恢复入口从持久 stop/检查点开始复核 deadline、原 binding、剩余额度、实现和当前授权再恢复原工作（查询与登录不隐式唤醒执行；模型结果已持久化而 workflow 尚未采用时重启，沿原结果进入采用阶段而不重复调用模型）。

## 现状盘点结论（2026-11-09 三语言审计）

- 授权原语三语言齐备（action 级 `check`、tool+sources 材料级、metadata read），`create/read/execute/cancel/rewind` 动作面一致（Python `session/branches.py:308`、TS `timeline.ts:301`、Rust `branch.rs:66` 均为独立 `rewind` 动作）。
- **共性缺口一**：新 ID 的 submit/steer 接纳路径零授权检查（三语言同；Rust steer 连幂等 replay 的 `read` 也缺）。幂等 replay 已有 `read`。
- **共性缺口二**：`recover()` 入口零授权检查；恢复续行是无条件 `_drive`，仅靠派发期 `execute` 间接覆盖，入口层无三态裁决。
- **by-design 分工（非缺口，在此固定）**：模型派发的 `execute` 是动作级门；所用材料的当前读取权由 History 逐轮授权（读历史时逐 call 走 prepared/artifact 的 tool+sources）与交付边界（facts/value/response/watch 材料、压缩采用前复查、ask 冻结来源）承担。工具批派发自身携带 tool+sources。
- 恢复期复核现状：停止决定优先（优先序 1/2）已实现；期限在排队/轮内有检查；binding 无 rebind 特性无需复核；实现存在性由装配期 channel 绑定结构性保证；额度由恢复后每次派发的原身份累计覆盖。入口缺的是**当前授权**这一项。

## 决策

### D1 提交授权（新动作 `submit`）

新 ID 的普通接纳与 steer 接纳在**幂等查找与 requestId 格式校验之后、任何宿主 staging 回调与业务校验之前**执行 `check("submit")` 三态裁决：`True` 继续，`False` → `forbidden/403`，其他 → `authorization-unavailable/503`，两者零追加、零宿主回调触发。replay 路径维持既有 `read`。动作词汇表固化为 `{create, submit, read, execute, cancel, rewind}`，三语言一致。

**门覆盖全部新输入入口**（sol 审视 B2 采纳）：普通 `submit`、`steer`、`continue_workflow` 的新 ID 接纳、忙时 `interrupt_and_send` 的新输入接纳——四处共用同一门位（幂等查找后、staging 前）。`interrupt_and_send` 的既有 `cancel`/`read` 检查保持不变，`submit` 门只作用于它接纳的新输入部分；拒绝时**零接纳、零停止**（不触发它携带的打断）。

**根合同登记**（sol 审视 B1 采纳）：`submit` 进入宿主授权回调的公开动作面，属公开行为变化；动作词汇表 `{create, submit, read, execute, cancel, rewind}` 已登记进 [session-service](../../../specs/session-service/spec.md)「可信归属与当前授权」，三语言 README 的 Access 类型说明随实现同步，验收按三语言同步安排。

**校验顺序的可观察后果**（Python 实现确认）：门位于格式校验之后、业务校验（branch/current/容量）之前，多错误输入的错误优先级因此固化为"格式→授权→业务"；TS/Rust 镜像必须复现同一顺序（如 deny 宿主下 branch 非法的新 ID 报 forbidden 而非 invalid-branch-id）。两个入口级特例（Python 实现裁定，三语言一致）：`interrupt_and_send` 的非法 ID 在幂等查找边界即视为新输入，先过 `submit` 门再依次经 cancel/格式校验拒绝（该入口天然为"查找→门→业务"序）；其空闲退化走 `submit` 时入口门与接纳门各记一次 `submit`（双记为固化的可观察序列，不加内部跳过参数）。

拒绝先于业务校验的理由：授权拒绝不是输入形状错误；宿主在 deny/unknown 下不应收到任何 staging 回调（workflow initial/progress、inbox 定位），与 cancel 入口一次检查的既有模式同构。

### D2 whenIdle 读取检查

`whenIdle` 是公开等待入口且向调用方暴露忙/闲事实，属「另一主体查询 session 不得泄露」的范围：入口执行一次 `check("read")` 三态裁决（deny→forbidden，unknown→authorization-unavailable），不改变"不写记录、不触发执行"的既有语义。close 不加检查：spec 动作面未列 close，宿主装配层自持卷锁；维持现状并在此记录。

### D3 恢复三分流与入口门（`recover` 检查 `execute`）

`recover()` 入口在任何恢复动作前执行一次 `check("execute")` 三态门。**门裁决的是续行资格，不是清理资格**（sol 审视 B3 采纳）：已保存决定的必要收尾（优先序 1–3：终态所属未收尾工作的清理、已保存停止决定的收尾、已到期限的 deadline 处置，含中断在途 attempt 的 result-unknown 闭合）在 deny/unknown 下**照常执行**——这些是原决定的后延，不是新执行；被拒绝的只有重驱动、复活与 blocked 解除。

- **allow** → 进入既有恢复三分流（行为零变化）。
- **deny** → `forbidden/403`：执行优先序 1–3 收尾，**零新派发、零续行**。
- **unknown** → `authorization-unavailable/503`：同 deny 的收尾边界；本可续行的工作保持既有 blocked/中断状态，宿主获准后再次调用即恢复信号。

「恢复检查期间关闭」由既有 closing 门承担。binding/额度/实现存在性不在入口重复检查（见现状盘点），本设计不新增恢复期复核项。

### D4 材料来源分工与派发前窗口（sol 审视 B4 采纳，本项为新增增量）

分工维持：模型派发的 `execute` 是动作级门，材料当前读取权由 History 逐轮授权承担。**补一个派发前窗口复核**：round 在 History 授权与请求冻结之后还会运行 `execute` 授权、凭证解析与（适用时的）压缩，这些回调可重入业务并撤销来源权限；派发前（最后一次宿主回调之后、`register_attempt`/发送之前）对同一冻结 History 复核一次材料当前读取权（复用压缩采用前的 History 复查机制），复核拒绝沿既有失败路径（撤权→failed/有限收尾，不明→blocked）处理且 provider 零调用。三语言同序镜像。

## 验收

- 三语言各自：新 ID submit/steer 的 allow/deny/unknown 三态（deny/unknown 零追加、宿主回调零触发）、replay 保持 `read`、whenIdle 三态、recover 三态门（deny/unknown 零写入——旧内存态与 Journal 字节不变）、allow 路径既有恢复行为回归（停止序、result-unknown、重驱动、防并行）、`submit` 进入各语言 Access 文档。
- 跨语言：动作词汇表一致；已有授权回归（create/read/execute/cancel/rewind、材料、观察）不回退。
- 阶段门沿用既有：三语言全量、源码外分发消费、交叉独立 review、文档同步与独立提交。Python 先行定结构，TS/Rust 镜像。
