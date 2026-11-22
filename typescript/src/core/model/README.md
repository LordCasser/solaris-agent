# `core/model/` — 逻辑模型请求冻结、Attempt 执行与计量观察

`core/model/` 管理单次逻辑模型请求（`requestRef`）的构建与冻结、输入级配置选择（`selection`）与技能正文注入、单次网络尝试（`attempt`）的生命周期与流式预览观察，以及上游模型失败诊断的脱敏过滤。

## 架构位置与职责边界

本模块位于 [core/execution/](../execution/README.md) 之下、[llm/](../../llm/README.md) 之上：

- **逻辑请求与网络尝试分离**：`buildRequest` 生成不可变的逻辑模型请求记录（固定完整目录身份 `providerId/modelId`、`wireModel`、私有 `modelBindingHash`、三轴归属 `origin`/`purpose`/`owner`、窗口预算快照 `contextBudget` 与冻结消息/工具 Schema）；每次实际发送由 `runAttempt` 在该 `requestRef` 下创建带递增序号的 `AttemptRecord`。
- **单向脱敏闸门（`publicDiagnostics`）**：上游流内错误帧可能回显用户提示词片段。`publicDiagnostics` 作为写入持久 `AttemptRecord` 与公开错误详情的唯一过滤门，仅放行形如 `{upstream: {type: "<合规token>"}}` 的受控标识，彻底剥离自由文本 `message`。

## 核心能力

1. **请求冻结与三轴归属（`request.ts`）**：
   - `requestAttribution` 为每个请求计算正交的三轴归属：`origin`（`generation` / `interactive-turn` / `investigation` / `loop-round` / `child-<kind>`）、`purpose`（`answer` / `summary` / `ask` / `recall`）与 `owner`（`{submissionId, turnId?, conversationKey?}`），供 `surface/usage.ts` 精确分区统计。空闲摘要单独冻结 `origin=manual-compaction`、`purpose=summary`、`owner={operationId, conversationKey:'conversation'}`，按操作冻结的技能选择构造出向副本。
   - `buildRequest` 克隆消息与工具 Schema，调用 `llm/protocol.estimateInputTokens` 计算静态输入估值并写入 `contextBudget`（含 `contextTokens`、`estimatedInputTokens`、`reservedOutputTokens`）。`buildRequest` 按所选目录项及 Provider 持久化 `modelBindingHash`。工具型 answer 可另存私有 `discoverableTools`（本轮隐藏的普通注册名）；它不是工具 schema。`providerRequest` 从发往协议的出向副本去掉该名单、技能目录（`skillDisclosure`、`catalogSkills`）、绑定指纹、交互主请求可能附带的 `submitterInputId`、私有召回字段（`recallSynthesis`、`recallFor`）以及摘要材料版本 `summaryMaterialVersion`。`parseRecallLink` 严格校验 `purpose: 'recall'` 请求上的 `recallFor` 关联与全部候选定位集合。
2. **输入级配置换算与技能注入（`selection.ts`、`skillText.ts`）**：
   - `selection.ts` 将输入接纳时固定的 `selection` 换算为本次请求的 Provider 与模型目录项、输出限额、收窄后的用户工具列表、预设指令前缀及选中的 `skill:<id>` 来源。`frozenBinding` 按完整 key 核验冻结 wire 和绑定指纹，缺少指纹时要求匹配原执行位置的 Provider。
   - `skillText.ts` 在派发前通过 `authorizeRequestRead` 复核冻结请求的完整 `sources`（含 `skill:<id>` 与已消费内部消息来源），并在发往协议层的出向请求副本末尾附加该输入预选的 `SKILL.md` 正文（不回写污染持久化的对话历史）。目录披露、搜索回执和中转带来的 `skill:<id>` 只复核读取权，不注入正文；`catalogSkills` 即使暂时无法解析输入也不展开。`estimateOutboundTokens` 与 `estimateProjectedTokens` 对同一出向副本估算输入。新请求附齐来源后保存此估值，派发与恢复按实际投影复算，已存在的历史估值原样保留。
   - `skillCatalog.ts` 只在 interactive 主轮、workflow/loop 调查和受监督子对话的 answer 上披露目录。预选 knowledge 不进入目录。小目录一次列全并只给 `load_skill`；放不下时给固定搜索提示和 `search_skills`，命中要等下一次 answer 才能 `load_skill`。授权不可确认则整次披露不落请求。生成、direct、ask 和摘要不走这里。
3. **流式预览与累计用量观察（`observation.ts`）**：
   - `AttemptObservation` 在单次 `attempt` 运行期间实时接收协议流产出的 `delta` 与 `usage` 事件：按字段更新累计 Token 用量与已确认字段并集 `finalFields`，同时维护有序的流式预览块（`preview`）与带递增 `sequence` 的最新增量片段（`lastDelta`），通过绑定回调实时唤醒 `session.watch` 观察流。
   - 采样入口设置 `started` 并绑定本次传输的控制器。交互主轮打断只取消这个控制器，`started` 在传输返回后仍可用于提交裁决。已纳入输入的更早期限可收紧活动子采样的定时器。
4. **单次 Attempt 发送与记录构造（`attempt.ts`）**：
   - `runAttempt` 结合取消信号与剩余截止时间调用 `protocol.stream`，校验流正常结束并提取完整结果；提供 `pendingAttempt`、`succeededAttempt`、`failedAttempt`、`stoppedUnknownAttempt` 记录构造器以及供恢复重放读取已判定失败的 `judgedFailure`。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [request.ts](request.ts) | 定义 `FrozenRequest`、`RequestContextBudget` 与归属类型，实现 `requestAttribution`、`buildRequest` 和协议出向投影 `providerRequest` |
| [selection.ts](selection.ts) | `applySelection` 换算接纳时的选择，`frozenBinding` 校验 Provider 与目录项，`selectedTools`、`skillSources` 与 `attachSources` 处理选定工具和材料来源 |
| [skillText.ts](skillText.ts) | 从会话快照投影预选技能正文，复核请求来源，估算出向输入并更新新请求的冻结估值，读取请求的输入余量。目录来源不展开正文 |
| [skillCatalog.ts](skillCatalog.ts) | 按输入上限、当前 `read` 和两道预算决定 answer 的目录模式、可加载 id，并给 W-05 替换请求重放已冻结的提示 |
| [observation.ts](observation.ts) | 实现 `AttemptObservation` 与 `ObservationPort`：管理单次 `attempt` 的流式 `delta` 预览草稿、累计 `usage` 折叠与终态封存（`seal`/`discard`） |
| [attempt.ts](attempt.ts) | 定义 `AttemptRecord`、`PendingAttempt`、`AttemptAborted`，实现 `runAttempt`、四类 `Attempt` 记录构造器、`publicDiagnostics` 脱敏闸门与 `judgedFailure` |
