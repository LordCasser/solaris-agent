# 设计：直接请求同 key 在途唯一

## 决策依据（三模型交叉审查，2026-11-18）

主持架构师、grok-4.7、gpt-6.1-sol 三方独立核验后一致裁定落此变更。关键事实均经源码复核：

- 缓存与成功 attempt 同批提交（Rust `session/handle.rs::commit_sample`、TS `workflow/request.ts::sampleDirect`、Python `_sample`），在途期间缓存必然缺失。
- 三语言 `request()` 均无同 key 在途防护；`investigate()` 自 S7 起有（根 spec「同一 advance 显式组合不同调查」：同 key 在途唯一、第二次外部动作前拒绝）。
- 顺序重试语义已闭合：已判定失败按原身份重放（`judged_sample` / `replayedFailure`，`stop-unknown` 不算判定）；协议成功但正文不可用记 `succeeded` attempt、不缓存，顺序重试重采——既有语义，本 change 不动。
- 双计费真实可达而非假想：并行 key 列表里的重复 key 是一次重构的距离，且失败完全静默（两条 attempt 都如实记账，缓存被后者覆盖，无错误表面化）。

更小方案被逐一否决：只写使用约束仍双计费；提交期 CAS/比对已晚于外部动作（钱已花）；单飞合并（第二条等待第一条结果）需定义 configuration/material 不同时的串结果语义且改变返回形状，成本高于拒绝。**派发前在途集合拒绝是最小且与 `investigate` 同语义的做法。**

## 设计

### 在途集合的归属与形态

每次 `advance` 的 invocation 持有一个**直接请求在途 key 集合**，与调查在途集合并列且互不读取：

- **Rust**：`core/execution/workflow/invocation.rs` 的 `Gate` 增加 `active_requests: HashSet<String>`；`request()` 在 `stable_key` 校验后经同一 gate 锁登记（gate 下检查 closed 与 input live，与 `investigate` 的 register 同序），RAII guard 在成功、错误、panic 展开与 future drop 的所有退出释放。锁序沿用 gate→SessionState，登记不持锁跨 await。
- **TypeScript**：`WorkflowContext` 增加 `activeRequests: Set<string>`；`requestOnce` 在 `validKey` 后同步 check-then-add（单线程，中间无 await），`finally` 释放；不进 `admissible`/`qualifyPhase` 的 `active` 检查。
- **Python**：`WorkflowContext` 增加 `self._active_requests: set[str]`；`request` 在 `valid_key` 后 check-then-add，`finally` 与既有 `_release(task)` 一并释放；不进 `_active_investigations` 相关的门。

### 拒绝点与顺序

登记位于稳定 key 校验之后、命名配置解析与缓存查找之前（镜像 `investigate`：重复拒绝优先于坏配置名与缓存命中；配置名先于缓存捷径的既有顺序不变）。拒绝码 `invalid-workflow-call`（400），与 `investigate` 同码。被拒调用零外部动作：不冻结请求、不登记 attempt、provider 零调用、不触发宿主回调。

### 必须保持的不变量（S7 决定保留）

- 直接请求在途**不**阻塞 `save`/`finish`：三语言的阶段提交门只检查调查在途集合（Rust `phase_gate` 的 `active_keys`、TS `admissible`/`qualifyPhase` 的 `active`、Python `_active_investigations`）。
- advance 返回时仍在途的裁决与 close 记账只数调查；在途请求由其自身资格检查（`check`/cancelled/dispatch 取消）终止。
- 恢复的新 invocation 不继承在途集合（集合是 invocation 内存态，不进 Journal、不进 checkpoint）。
- 不同 key 并发行为不变；`request` 与 `investigate` 同名 key 互不干涉（`requests` 与 `investigations` 是不同持久存储）。
- 缓存/重放/同批提交等持久语义零改动。

## schema 评估（分歧裁定）

grok-4.7 主张 `workflow-channel` schema 随执行语义变化升 `0.2.0`；gpt-6.1-sol 建议独立评估；主持架构师裁定**不升**：

schema 版本标识共同数据结构及其字段语义（README「版本与兼容性」）。本变更不改变任何持久结构、字段含义、记录编码或卷可读性——0.1.0 与变更后的卷逐字节同构、互读无碍；新规则是 invocation 级准入行为，无数据表示。README 的升版条件（"结构或语义变化"）指数据契约的构成，若执行语义新增一律升 schema，则任一行为收紧都会使 schema 版本失去标识数据兼容性的作用。依据「按需递增最小版本号」，`workflow-channel` schema 保持 `0.1.0`，spec 文本按本 change delta 更新；包版本 `0.2.0` 已完整承载该公开行为变化。

## 验证方式（Tier 2）

每语言经真实 `advance` 入口覆盖：

1. 同 key 第二次在途调用被拒（第一条阻塞模型时并发第二条）→ `invalid-workflow-call`，provider 恰一次调用；释放后第三条顺序调用返回缓存正文，provider 调用数不变。
2. 在途直接请求期间 `save` 仍可提交（S7 决定的显式回归）。
3. 不同 key 并发请求各自派发、缓存独立（既有行为的保留验证）。
4. 重复调用零外部动作：无第二条冻结请求/attempt 记录。

## 失败后果与边界

- 若实现把请求在途并入调查集合，将破坏 S7「等待中的直接请求不阻塞 save」——验收场景 2 防回归。
- 若登记点放在配置解析之后，坏配置名的重复调用会报配置错误而非重复拒绝——与 `investigate` 语义分叉；按上述顺序实现。
- 本变更不改变顺序重试、缓存重放、stop-unknown 重发的既有语义；那些是已交付行为，不在本 change 范围。
