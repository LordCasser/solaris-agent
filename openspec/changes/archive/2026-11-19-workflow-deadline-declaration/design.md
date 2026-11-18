# 设计：workflow 期限声明入口

## 裁定记录（三模型，2026-11-18）

grok-4.7（接纳）、gpt-6.2-sol（有条件接纳）、架构师（接纳）三票同向。关键裁定与依据：

1. **定性：既有共享面的写点缺口。** `docs/design/service/03-channels.md:14` 要求四类 channel 原期限且恢复不重新计时；消费端机器已接（`run.rs` 停止优先序、`context.rs` 各门、`workflow.rs:453-465` 过期收尾）。缺的只是声明入口（`channel.rs:196-203`）与两处写入。
2. **更小替代否决。** "只扩 `selection.rs` 让配置面在无 `deadlineAt` 时也能写入"破坏"channel 默认 + 配置覆盖"惯例，且三语言配置面现状（键集合与限额集合不一致）会制造新的不一致。
3. **续行语义：重算。** 根 `openspec/specs/timeline-branches/spec.md`「身份与实际消耗不回退」明文规定新续行使用自己的接纳时间、期限和有限预算（场景「从已过期的原流程建立新续行」）。继承需先改根合同，提案动机不需要。
4. **恢复三分流无不受控交互。** 过期中断在 execute 门前收尾（`workflow.rs:452-464`），停止决定优先序不变（`run.rs` biased 分支 cancelled 先于 deadline）。
5. **诚实边界。** 绝对期限拒绝逾期成功，不承诺停机期间按时送达；下游告警系统的降级分支仍是必要的。

## 实现设计

### 声明面

- Rust `definitions/workflow_channel.rs`：`WorkflowChannel` 增加 `timeout_ms: Option<u64>`，`define_workflow_channel` 校验用既有 `valid_limit`（与 `loop_channel.rs:144` 同形）。
- TS `definitions/workflowChannel.ts`：workflow limits 声明增加 `timeoutMs?: number`，校验与 loop 一致；删除"deadline belongs to a loop round"类过时注释。
- Python `definitions/workflow_channel.py`：`_limits` 在声明时纳入 `timeoutMs`，校验同 loop。
- `Channel::timeout_ms()`（Rust `definitions/channel.rs:198-205`）Workflow 分支改为 `channel.timeout_ms`。实现者须审计 `timeout_ms()` 的全部调用点，确认 workflow 返回 `Some` 不改变其他 kinds 的行为（现调用点为 loop 轮与 interactive/generation 接纳构造）。
- 实现描述符（`server/implementation.rs`）对 workflow `timeout_ms` 的取舍与 loop 分支的既有处理保持一致，不单独设计。

### 写点（两处，同形模式）

- workflow 接纳：Rust `session/workflow.rs::admission`、TS `session/workflow.ts::stageAdmission`、Python `session/workflow.py` 的接纳记录构造——`channel.timeout_ms()` 为 `Some` 时写 `deadlineAt = deadline_after(timeout)`。
- 续行：Rust `session/continuation.rs:108-116`、TS/Python 对应续行记录构造——同形写入，按**续行自己的接纳时刻**起算（`now()`/`acceptedAt` 时钟），不读原输入的 `deadlineAt`。

写点时序保持与既有 kinds 一致：接纳构造读一次钟、同批的配置覆盖（`selection.rs`/`session.ts` stamp/`selection.py`）再读一次钟。精度口径：`selected ≤ channel` ⇒ 同一时钟下覆盖不晚于原期限；两次读钟存在微秒级步进，不引入传时间戳的新机制（skynet 裁定记录采纳的表述）。

### 配置面

- Rust `definitions/configuration.rs::limits()` Workflow 分支增加 `declared.timeout_ms.map(|v| ("timeoutMs", v))`（与 loop 233-234 行同形）；TS/Python 的限额键集合同形对齐。
- 只收紧由既有链条结构性保证，不加 `min()`、不加新校验：`limits()` 的 ceiling 即 channel 声明值 → `bounds()` 强制声明范围 `max == ceiling` → `ranged()` 拒绝越界值 → `stamp` 覆盖只在记录已有 `deadlineAt` 时生效。channel 未声明时无该限额项，配置面拒绝该键。

### 不做

不改 `deadline_of`；不碰 `settle_blocked`；不改 timeline-branches 合同（重算是现行规定）；不为 workflow 引入独立的期限机制或新的提交门；loop 轮路径零改动（已有自己的写点）。

## 必须保持的不变量

- 默认 `None` 时所有行为与现状逐字节一致（无 `deadlineAt` 字段、各门不判期限）。
- 同输入 recover 沿用原记录的 `deadlineAt`（静态字段，恢复不刷新）；已过期中断在 execute 门之前收尾为 `failed/deadline` 且零派发。
- 停止决定优先于期限收尾（`run.rs` biased 顺序）。
- 续行是新记录新期限，按新接纳时刻起算；原输入终态与调用计数不变。
- 配置面选取值 ≤ channel 声明值（结构性只收紧）。

## schema 评估

`workflow-channel` schema 维持 `0.1.0`：`deadlineAt` 已是 session-service 既有输入字段（generation/interactive/loop 已写），workflow 只是开始为其赋值，持久数据契约零新增；`timeout_ms` 是各语言公开 API 声明面字段（根 README 明言 schema 不统一三语言的类与函数形态），公开能力由包版本 `0.2.0` 承载；spec 只增行为条款。与 `2026-11-18-unique-direct-request-key` 的 schema 评估口径一致。

## 验证计划（Tier 2 + 强制恢复/停止竞争场景）

时钟注入（Rust `use_clock`、TS/Python 各自注入点）确定性覆盖，经真实接纳/advance/recover 入口：

1. 声明后接纳写 `deadlineAt`；live expire：跨过期限后 `save`/`finish`/采样按 `deadline` 拒绝。
2. 未声明缺省：记录无 `deadlineAt`，现行为不变（回归）。
3. 崩溃跨期限：中断输入在期限过后 recover → 收尾 `failed/deadline`（外部 `result-unknown` 语义不变），零派发、不刷新期限。
4. blocked 到期/未到期：到期 blocked 按 deadline 收尾；未到期 blocked 获准后续行。
5. 续行重算：从已过期父流程的安全点续行 → 新记录取新窗口（自己的 `acceptedAt` 起算），原输入终态不变。
6. 配置只收紧：声明 `timeoutMs` 限额（max=channel 值），配置选取生效且不晚于 channel 期限；channel 未声明时配置面拒绝该键。
7. 停止优先序：停止决定与期限同时到期，停止胜出。
8. 旧卷回归：无 `deadlineAt` 的既有 workflow 卷冷开行为不变。
