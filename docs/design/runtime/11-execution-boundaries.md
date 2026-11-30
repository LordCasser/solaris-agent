# 11. 执行边界、分层配额预算与活性看门狗

> **架构演进说明**：本章梳理运行时内部各执行标识的职责边界、采样器（`Sampler`）信号量短锁契约，以及**三层解耦的配额与期限模型（单轮自治软配额 + 单步与 HITL 活性看门狗 + 可热扩容会话成本水位）**——既根除长周期对话因累计计数器触顶被迫销毁重启的缺陷，又通过 HITL 强制默认超时彻底消除永久阻塞。

## 11.1 执行实体与持久标识边界

运行时按实际持久化与追踪粒度命名各执行边界，不同实体的生命周期相互独立：

| 实体或标识 | 职责定位与生命周期边界 |
|---|---|
| `Session` | 持久工作区与协作边界；跨多天、数百轮对话长期存续，直至宿主显式删除 |
| `Conversation` | 独立的上下文与执行载体；在 `persistent` 存续模式下可跨任意多轮 `Turn` 反复从 `Idle` 唤醒复用 |
| `Turn` | 单次活跃推理与行动周期（由 `followUp` 或收件箱来信唤醒启动，满足 `CompletionPolicy` 回到 `Idle` 结束） |
| `Directive` | 一次经持久接纳的外部控制与正交行为事务，按 `requestId` 幂等去重 |
| `interactionId` | 统一 `InteractionChannel` 上的单条 HITL 请求标识（`ask_user` 或 `tool_approval`），绑定独立有限截止时间 `expiresAt` |
| `SidebandRun` | 针对某个 `Conversation` 闭合上下文快照发起的一次隔离旁路采样实例 |
| `requestRef` / `attempt` | 单份冻结的模型请求载荷（`requestRef`）及针对该请求发起的第 $n$ 次实际网络尝试（`attempt`） |
| `callRef` | 模型声明的单个工具调用身份，串联参数准备、关联 `interactionId`、宿主执行、原始证据与模型有界投影 |
| `invocation` | 当前服务进程内某次活跃异步驱动循环持有的内存令牌；`close()` 或存储熔断时立即失效，不写入磁盘 |

## 11.2 `Sampler` 短锁与无阻塞挂起契约

主轮推理采样与 `conversation.sideband` 旁路采样共用同一条受控 `Sampler` 通道，严格遵守**信号量仅包围网络流**原则：

1. **先落盘冻结请求，后申请并发许可**：调用方先将 `request:<requestRef>` 与 `attempt` 写入日志，再进入 `Sampler`。
2. **信号量获取后复核活跃有效性**：申请到服务级模型并发信号量后、发出 HTTP 请求前，复核当前 `invocation` 有效且对话未被 `interrupt`/`cancel` 中止，并动态解析 BYOK 凭证。
3. **`finally` 边界立即释放许可**：一旦流正常闭合或异常中止，在 `finally` 块立即归还模型并发信号量。对话处于工具执行等待（`Coalescing`）、挂起等待子对话或 `ask_user` 用户回复（`SuspendedWait`）以及受控暂停（`Paused`）期间，**占用的模型并发许可恒为 `0`**，彻底杜绝并发配额死锁。

## 11.3 为什么必须解耦长期对话的预算与期限模型

早期架构将 `maxModelCalls`、`maxToolCalls` 与绝对截止时间 `deadlineAt` 绑定在“整棵输入树 / 会话累计计数器”上，导致两类严重故障：

1. **压缩机制与累计配额自相矛盾**：一个设计为依靠 `ContextManager` 异步压缩持续运行数周的长期分析对话（或跨轮反复被唤醒复用的专家子对话），尽管每次请求的实际上下文窗口占用稳定保持在安全范围内，却在累计调用达到硬上限后直接报配额耗尽失败，迫使业务销毁会话丢失全部沉淀上下文。
2. **单一定时器既误杀人工交互、又防不住无期限挂起**：粗暴的总时长定时器会在用户思考回复时误杀整轮工作；而若完全取消超时又会导致外部通知遗漏时对话永久僵死。

## 11.4 三层正交配额与活性看门狗架构

最终架构将资源与时限控制拆解为三个职责正交的层次（在 `Profile.limits`、`Profile.humanInteraction` 与会话配置中声明）：

```mermaid
flowchart TB
    subgraph T1["第一层：单轮自治软配额（Per-Turn Autonomy Budget — 每轮重置）"]
      B_Turn["maxTurnSteps · maxTurnModelCalls · maxTurnToolCalls · turnDurationMs\n仅防单轮无人值守死循环；Turn 正常回到 Idle 即刻清零"]
    end

    subgraph T2["第二层：单步与 HITL 有限超时看门狗（Step & HITL Bounded Watchdogs — 零永久阻塞）"]
      B_Dog["streamIdleTimeoutMs (SSE 吐字停滞超时)\ntoolExecutionTimeoutMs (单工具执行超时，支持心跳续期)\naskTimeoutMs / approvalTimeoutMs (HITL 强制有限超时 + 默认回退回执)"]
    end

    subgraph T3["第三层：会话级可选成本水位（Session Cost Watermark — 可暂停热扩容）"]
      B_Sess["默认无累计次数硬顶（依托 ContextManager 无限长周期运行）\n可选 maxSessionTokens：触顶转入可恢复 Paused(quota_paused) 而非销毁"]
    end

    T1 --> T2 --> T3
```

### 第一层：单轮自治软配额（每轮 `Turn` 独立清零）

- **约束范围**：仅计量当前活跃 `Turn` 自启动以来的前台推理步数（`maxTurnSteps`）、前台模型请求数（`maxTurnModelCalls`）、实际派发的业务工具调用数（`maxTurnToolCalls`）及单轮纯活跃计算时长（`turnDurationMs`）。
- **完结即清零**：一旦该对话满足 `CompletionPolicy` 闭合当前 `Turn` 回到 `Idle`，上述单轮计数器全部归零；下一轮重新享有完整单轮预算，保证 `persistent` 对话可跨数百轮长期服役。
- **合成与维护动作豁免**：带 `synthetic: true` 标记的跨对话问答/收件箱回插记录，以及 `ContextManager` 后台压缩 `sideband` 采样，均**不扣减**当前 `Turn` 的步数与采样配额。

### 第二层：单步与 HITL 有限超时看门狗（精准防假死、零永久阻塞）

- **模型流式空闲超时（`streamIdleTimeoutMs`）**：监控单次 HTTP SSE 流相邻数据包的最大静默间隔；只要远端持续吐出 `reasoning` 或 `text` 增量即视为健康活跃。
- **单工具执行看门狗（`toolExecutionTimeoutMs`）**：限制单个领域工具 `execute()` 的运行时长（支持 `ToolContext.heartbeat()` 续期），超时仅使该 `callRef` 返回超时错误回执供模型降级补救。
- **HITL 交互通道强制有限超时与默认回退（`askTimeoutMs` / `approvalTimeoutMs`，详见 [第 20.4 节](20-human-interaction-channel.md#204-防永久阻塞强制有限超时与默认回退语义)）**：
  - 对话在 `InteractionChannel` 上等待用户回复或审批期间，暂停累计第一层的 `turnDurationMs`，转由该交互单独立的 `expiresAt` 严格计时；
  - 到期未获宿主 `resolve` 回填时，**绝不无限挂死，也不直接炸毁整个会话**：`ask_user` 默认向 LLM 返回“用户超时未回复”提示回执，驱动模型继续完成力所能及的工作；`tool_approval` 默认拒绝并使该次工具调用失败返回错误回执。

### 第三层：会话级可选成本水位（软挂起而非硬销毁）

- 默认情况下，`Session` **不设累计模型调用次数上限**。
- 若业务配置了可选总 Token 上限 `maxSessionTokens`，累计触顶时对话在 `BoundaryCommit` 平滑转入 **`Paused(reason: 'quota_paused')`** 保留全部上下文；宿主通过 `session.directive` 调高水位后原地解冻继续执行。

## 11.5 并发与停止裁决核心不变量

1. **步前汇合原子性**：中途到达的 `steer`、收件箱 `conversation_send` 与旁路 `stagedBackfills` 绝不篡改已冻结发出的在途 `requestRef` 载荷，统一在 `BoundaryCommit` 单行落盘生效。
2. **停止决定优先锁定**：一旦当前 `Turn` 的 `cancel` 决定先于模型响应、工具结果或 `interactions.resolve` 落盘，该轮即锁定为取消收尾方向，关联未决 HITL 交互单同批标为 `cancelled`。
3. **旁路与前台配额隔离**：`conversation.sideband` 与主对话共享服务级网络并发信号量，但与前台 `Turn` 步数计数完全隔离。
